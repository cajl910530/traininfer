#!/usr/bin/env python3
"""GRPO 训练脚本 - Qwen3-0.6B + GSM8K

用途：训推一体化验证 - 训练模式
框架：TRL GRPOTrainer + PEFT LoRA + 4-bit 量化

增强功能：
- 保存完整训练日志（loss/reward/entropy 历史）
- 训练后自动合并 LoRA 权重到基础模型
- 改进奖励函数：基于 GSM8K ground truth 的准确率评估
"""

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import torch
from datasets import load_dataset
from peft import LoraConfig, PeftModel, get_peft_model, prepare_model_for_kbit_training
from transformers import (
    AutoModelForCausalLM,
    AutoTokenizer,
    BitsAndBytesConfig,
)
from trl import GRPOConfig, GRPOTrainer


def parse_args():
    parser = argparse.ArgumentParser(description="GRPO training for Qwen3-0.6B")
    parser.add_argument("--model_path", type=str, required=True, help="Model path")
    parser.add_argument("--output_dir", type=str, required=True, help="Output directory")
    parser.add_argument("--dataset", type=str, default="gsm8k", help="Dataset name")
    parser.add_argument("--num_train_epochs", type=int, default=1)
    parser.add_argument("--max_steps", type=int, default=10, help="Max training steps (0 = unlimited)")
    parser.add_argument("--use_4bit", action="store_true", help="Use 4-bit quantization")
    parser.add_argument("--lora_rank", type=int, default=16)
    parser.add_argument("--lora_alpha", type=int, default=32)
    parser.add_argument("--batch_size", type=int, default=4)
    parser.add_argument("--learning_rate", type=float, default=2e-5)
    parser.add_argument("--max_new_tokens", type=int, default=256, help="Max tokens to generate")
    return parser.parse_args()


def load_gsm8k_dataset():
    """加载 GSM8K 数据集（数学题）"""
    # 使用正确的 HuggingFace 数据集名称（openai/gsm8k）
    dataset = load_dataset("openai/gsm8k", "main", split="train")

    def format_example(example):
        # GSM8K 格式：问题 + 答案
        question = example["question"]
        answer = example["answer"]
        # 提取最终答案（#### 后面的数字）
        if "####" in answer:
            final_answer = answer.split("####")[-1].strip()
        else:
            final_answer = answer

        return {
            "prompt": question,
            "completion": final_answer,
            "ground_truth": final_answer,  # 保存 ground truth 用于奖励计算
        }

    dataset = dataset.map(format_example)
    return dataset


def extract_number(text):
    """从文本中提取最后一个数字"""
    # 移除逗号和空格
    cleaned = text.replace(",", "").replace(" ", "")
    # 提取数字部分（支持负数和小数）
    numbers = re.findall(r'-?\d+\.?\d*', cleaned)
    if numbers:
        try:
            return float(numbers[-1])
        except:
            return None
    return None


def load_gsm8k_test_dataset():
    """加载 GSM8K 测试数据集用于评估"""
    dataset = load_dataset("openai/gsm8k", "main", split="test")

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


def reward_function(completions, **kwargs):
    """奖励函数：基于 ground truth 的答案准确性

    TRL GRPOTrainer 调用方式：
    - completions: List[str] - 扁平的 completion 列表（batch_size * num_generations）
    - kwargs 中包含 ground_truth: List[str] - 对应的标准答案（重复 num_generations 次）

    例如：batch_size=4, num_generations=4
    - completions: [c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16]
    - ground_truth: [gt1, gt1, gt1, gt1, gt2, gt2, gt2, gt2, gt3, gt3, gt3, gt3, gt4, gt4, gt4, gt4]

    GSM8K 答案格式：数字（可能带逗号分隔符）
    奖励策略：
    - 答案正确：1.0
    - 答案接近（误差 < 1%）：0.5
    - 有数字但错误：0.1
    - 无数字：0.0
    """
    # 从 kwargs 中获取 ground_truth（TRL 会自动传递）
    ground_truths = kwargs.get('ground_truth', None)

    rewards = []

    # 如果没有 ground_truth，使用简单启发式（fallback）
    if ground_truths is None:
        print("[WARNING] reward_function: ground_truth not found in kwargs, using fallback")
        for completion in completions:
            num = extract_number(completion)
            rewards.append(0.5 if num is not None else 0.0)
        return rewards

    # 有 ground truth 时，计算准确性
    # completions 和 ground_truths 都是一维列表，长度相同
    for i, completion in enumerate(completions):
        gt = ground_truths[i] if i < len(ground_truths) else None
        gt_num = extract_number(gt) if gt else None
        pred = extract_number(completion)

        if pred is None:
            rewards.append(0.0)
        elif gt_num is None:
            rewards.append(0.1)  # 有预测但无 ground truth
        elif abs(pred - gt_num) < 0.01 * abs(gt_num) + 1e-6:  # 相对误差 < 1%
            rewards.append(1.0)  # 正确
        elif abs(pred - gt_num) < 0.05 * abs(gt_num) + 1e-6:  # 相对误差 < 5%
            rewards.append(0.5)  # 接近
        else:
            rewards.append(0.1)  # 有数字但错误

    return rewards


def main():
    args = parse_args()

    print(f"[{datetime.now()}] Starting GRPO training")
    print(f"Model: {args.model_path}")
    print(f"Output: {args.output_dir}")
    print(f"Dataset: {args.dataset}")

    # 创建输出目录
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # 加载数据集
    print(f"[{datetime.now()}] Loading dataset...")
    dataset = load_gsm8k_dataset()
    print(f"Dataset size: {len(dataset)}")

    # 加载 tokenizer
    print(f"[{datetime.now()}] Loading tokenizer...")
    tokenizer = AutoTokenizer.from_pretrained(args.model_path, trust_remote_code=True)
    if tokenizer.pad_token is None:
        tokenizer.pad_token = tokenizer.eos_token

    # 加载模型
    print(f"[{datetime.now()}] Loading model...")
    if args.use_4bit:
        bnb_config = BitsAndBytesConfig(
            load_in_4bit=True,
            bnb_4bit_quant_type="nf4",
            bnb_4bit_compute_dtype=torch.bfloat16,
            bnb_4bit_use_double_quant=True,
        )
        model = AutoModelForCausalLM.from_pretrained(
            args.model_path,
            quantization_config=bnb_config,
            device_map="auto",
            trust_remote_code=True,
        )
    else:
        model = AutoModelForCausalLM.from_pretrained(
            args.model_path,
            torch_dtype=torch.bfloat16,
            device_map="auto",
            trust_remote_code=True,
        )

    # 准备模型进行 kbit 训练
    if args.use_4bit:
        model = prepare_model_for_kbit_training(model)

    # 配置 LoRA
    lora_config = LoraConfig(
        r=args.lora_rank,
        lora_alpha=args.lora_alpha,
        target_modules=["q_proj", "v_proj", "k_proj", "o_proj"],
        lora_dropout=0.05,
        bias="none",
        task_type="CAUSAL_LM",
    )

    # 应用 LoRA
    model = get_peft_model(model, lora_config)
    model.print_trainable_parameters()

    # GRPO 配置
    # batch_size=4, num_generations=4（减少计算量以加速训练）
    training_args = GRPOConfig(
        output_dir=str(output_dir),
        num_train_epochs=args.num_train_epochs,
        max_steps=args.max_steps,
        per_device_train_batch_size=args.batch_size,
        num_generations=4,  # 从 8 减少到 4，加速训练
        learning_rate=args.learning_rate,
        logging_steps=1,
        save_strategy="steps",
        save_steps=10,
        save_total_limit=2,
        bf16=True,
        remove_unused_columns=False,
        report_to="none",  # 不上报
    )

    # 训练
    print(f"[{datetime.now()}] Starting training...")
    trainer = GRPOTrainer(
        model=model,
        reward_funcs=[reward_function],
        args=training_args,
        train_dataset=dataset,
    )

    train_result = trainer.train()

    # 保存训练日志历史（loss/reward/entropy 等）
    # 注意：TRL 的 TrainOutput 对象使用 state.log_history
    print(f"[{datetime.now()}] Saving training log history...")
    log_history = trainer.state.log_history
    with open(output_dir / "log_history.json", "w") as f:
        json.dump(log_history, f, indent=2)
    print(f"Saved {len(log_history)} log entries")

    # 保存 LoRA adapter 模型
    print(f"[{datetime.now()}] Saving LoRA adapter...")
    trainer.save_model(str(output_dir / "final"))
    tokenizer.save_pretrained(str(output_dir / "final"))

    # 合并 LoRA 权重到基础模型（用于推理）
    print(f"[{datetime.now()}] Merging LoRA weights into base model...")
    try:
        # 重新加载基础模型（不使用量化，以便合并）
        base_model = AutoModelForCausalLM.from_pretrained(
            args.model_path,
            torch_dtype=torch.bfloat16,
            device_map="auto",
            trust_remote_code=True,
        )
        # 加载 LoRA adapter
        peft_model = PeftModel.from_pretrained(base_model, str(output_dir / "final"))
        # 合并并卸载 LoRA
        merged_model = peft_model.merge_and_unload()
        # 保存合并后的模型
        merged_model.save_pretrained(str(output_dir / "merged"))
        tokenizer.save_pretrained(str(output_dir / "merged"))
        print(f"Merged model saved to: {output_dir / 'merged'}")
    except Exception as e:
        print(f"Warning: Failed to merge LoRA weights: {e}")
        print("Inference will use LoRA adapter with base model")

    # 保存训练指标
    metrics = {
        "train_runtime": train_result.metrics.get("train_runtime", 0),
        "train_samples_per_second": train_result.metrics.get("train_samples_per_second", 0),
        "train_loss": train_result.metrics.get("train_loss", 0),
        "timestamp": datetime.now().isoformat(),
        "num_log_entries": len(log_history),
        "merged_model_path": str(output_dir / "merged"),
    }
    with open(output_dir / "metrics.json", "w") as f:
        json.dump(metrics, f, indent=2)

    print(f"[{datetime.now()}] Training complete!")
    print(f"LoRA adapter saved to: {output_dir / 'final'}")
    print(f"Merged model saved to: {output_dir / 'merged'}")
    print(f"Metrics: {metrics}")


if __name__ == "__main__":
    main()