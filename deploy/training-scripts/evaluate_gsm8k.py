#!/usr/bin/env python3
"""GSM8K 评估脚本 - 对比训练前后模型性能

用途：评估 GRPO 训练对模型数学推理能力的提升
数据集：GSM8K test split（1319 道数学题）
评估方式：生成答案 → 提取数字 → 对比 ground truth

输出：
- 训练前模型准确率
- 训练后模型准确率
- 提升百分比
- 详细评估结果
"""

import argparse
import json
import re
from datetime import datetime
from pathlib import Path

import torch
from datasets import load_dataset
from transformers import AutoModelForCausalLM, AutoTokenizer


def parse_args():
    parser = argparse.ArgumentParser(description="Evaluate GSM8K accuracy")
    parser.add_argument("--base_model", type=str, required=True, help="Base model path")
    parser.add_argument("--trained_model", type=str, required=True, help="Trained model path (merged)")
    parser.add_argument("--output_dir", type=str, required=True, help="Output directory for results")
    parser.add_argument("--max_samples", type=int, default=100, help="Max samples to evaluate (0=all)")
    parser.add_argument("--max_new_tokens", type=int, default=256, help="Max new tokens to generate")
    return parser.parse_args()


def extract_number(text):
    """从文本中提取最后一个数字"""
    cleaned = text.replace(",", "").replace(" ", "")
    numbers = re.findall(r'-?\d+\.?\d*', cleaned)
    if numbers:
        try:
            return float(numbers[-1])
        except:
            return None
    return None


def load_test_dataset(max_samples=0):
    """加载 GSM8K 测试数据集"""
    dataset = load_dataset("openai/gsm8k", "main", split="test")

    if max_samples > 0 and max_samples < len(dataset):
        dataset = dataset.select(range(max_samples))

    def format_example(example):
        question = example["question"]
        answer = example["answer"]
        if "####" in answer:
            final_answer = answer.split("####")[-1].strip()
        else:
            final_answer = answer

        return {
            "question": question,
            "ground_truth": final_answer,
        }

    dataset = dataset.map(format_example)
    return dataset


def evaluate_model(model, tokenizer, dataset, max_new_tokens=256):
    """评估模型在 GSM8K 上的准确率"""
    correct = 0
    total = 0
    results = []

    print(f"Evaluating on {len(dataset)} samples...")

    for i, example in enumerate(dataset):
        question = example["question"]
        ground_truth = example["ground_truth"]

        # 生成答案
        messages = [
            {"role": "system", "content": "你是一个数学助手。请解答下面的数学问题，只给出最终答案。"},
            {"role": "user", "content": question}
        ]
        text = tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=True)
        inputs = tokenizer(text, return_tensors="pt").to(model.device)

        with torch.no_grad():
            outputs = model.generate(
                **inputs,
                max_new_tokens=max_new_tokens,
                do_sample=False,
                temperature=1.0,
            )

        response = tokenizer.decode(outputs[0][inputs.input_ids.shape[1]:], skip_special_tokens=True)

        # 提取预测答案
        pred = extract_number(response)
        gt = extract_number(ground_truth)

        # 判断正确性
        is_correct = False
        if pred is not None and gt is not None:
            # 相对误差 < 1% 视为正确
            is_correct = abs(pred - gt) < 0.01 * abs(gt) + 1e-6

        if is_correct:
            correct += 1
        total += 1

        # 记录详细结果
        results.append({
            "question": question,
            "ground_truth": ground_truth,
            "prediction": response.strip()[:200],  # 截断长文本
            "extracted_number": pred,
            "correct": is_correct,
        })

        if (i + 1) % 10 == 0:
            print(f"Progress: {i + 1}/{len(dataset)}, Accuracy: {correct}/{total} = {correct/total*100:.2f}%")

    accuracy = correct / total if total > 0 else 0.0
    print(f"\nFinal Accuracy: {correct}/{total} = {accuracy*100:.2f}%")

    return {
        "accuracy": accuracy,
        "correct": correct,
        "total": total,
        "results": results,
    }


def main():
    args = parse_args()

    print(f"[{datetime.now()}] Starting GSM8K evaluation")
    print(f"Base model: {args.base_model}")
    print(f"Trained model: {args.trained_model}")
    print(f"Output: {args.output_dir}")

    # 创建输出目录
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # 加载测试数据集
    print(f"\n[{datetime.now()}] Loading test dataset...")
    test_dataset = load_test_dataset(args.max_samples)
    print(f"Test samples: {len(test_dataset)}")

    # 加载 tokenizer
    print(f"\n[{datetime.now()}] Loading tokenizer...")
    tokenizer = AutoTokenizer.from_pretrained(args.base_model, trust_remote_code=True)
    if tokenizer.pad_token is None:
        tokenizer.pad_token = tokenizer.eos_token

    # 评估基础模型
    print(f"\n[{datetime.now()}] Evaluating base model...")
    base_model = AutoModelForCausalLM.from_pretrained(
        args.base_model,
        torch_dtype=torch.bfloat16,
        device_map="auto",
        trust_remote_code=True,
    )
    base_results = evaluate_model(base_model, tokenizer, test_dataset, args.max_new_tokens)

    # 评估训练后模型
    print(f"\n[{datetime.now()}] Evaluating trained model...")
    trained_model = AutoModelForCausalLM.from_pretrained(
        args.trained_model,
        torch_dtype=torch.bfloat16,
        device_map="auto",
        trust_remote_code=True,
    )
    trained_results = evaluate_model(trained_model, tokenizer, test_dataset, args.max_new_tokens)

    # 计算提升
    improvement = trained_results["accuracy"] - base_results["accuracy"]
    improvement_pct = improvement * 100

    print(f"\n[{datetime.now()}] Evaluation complete!")
    print(f"Base model accuracy: {base_results['accuracy']*100:.2f}%")
    print(f"Trained model accuracy: {trained_results['accuracy']*100:.2f}%")
    print(f"Improvement: {improvement_pct:+.2f}%")

    # 保存结果
    evaluation_report = {
        "timestamp": datetime.now().isoformat(),
        "base_model": {
            "path": args.base_model,
            "accuracy": base_results["accuracy"],
            "correct": base_results["correct"],
            "total": base_results["total"],
        },
        "trained_model": {
            "path": args.trained_model,
            "accuracy": trained_results["accuracy"],
            "correct": trained_results["correct"],
            "total": trained_results["total"],
        },
        "improvement": {
            "absolute": improvement,
            "percentage": improvement_pct,
        },
        "dataset": {
            "name": "gsm8k",
            "split": "test",
            "samples": len(test_dataset),
        },
        "detailed_results": {
            "base": base_results["results"],
            "trained": trained_results["results"],
        },
    }

    report_path = output_dir / "evaluation_report.json"
    with open(report_path, "w") as f:
        json.dump(evaluation_report, f, indent=2, ensure_ascii=False)

    print(f"\nEvaluation report saved to: {report_path}")


if __name__ == "__main__":
    main()