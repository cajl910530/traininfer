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
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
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
    # ---- P5-3 版本一致性上报（可选，不配就完全不上报，也不会伪造版本号）----
    parser.add_argument(
        "--console_url",
        type=str,
        default=os.environ.get("TRAININFER_CONSOLE_URL"),
        help="console 地址，例如 http://127.0.0.1:8080；不填则不上报",
    )
    parser.add_argument("--run_id", type=str, default=os.environ.get("TRAININFER_GRPO_RUN_ID"))
    parser.add_argument("--session_id", type=str, default=os.environ.get("TRAININFER_GRPO_SESSION_ID"))
    parser.add_argument(
        "--inference_url",
        type=str,
        default=os.environ.get("TRAININFER_INFERENCE_URL"),
        help="推理服务地址；只有它能报出实际加载的版本，版本一致性才有据可查",
    )
    parser.add_argument(
        "--console_token",
        type=str,
        default=os.environ.get("TRAININFER_CONSOLE_TOKEN"),
        help="console 开启 token/rbac 鉴权时的 Bearer token",
    )
    parser.add_argument(
        "--console_origin",
        type=str,
        default=os.environ.get("TRAININFER_CONSOLE_ORIGIN"),
        help="console 未开鉴权时需声明一个白名单内的 Origin（默认取 console_url 的源）",
    )
    parser.add_argument("--weight_sync_timeout", type=float, default=180.0)
    return parser.parse_args()


# ---------------------------------------------------------------------------
# P5-3: 采样 / 训练 / 推理三方版本指纹
# ---------------------------------------------------------------------------

def fingerprint_of(model) -> str:
    """对可训练参数做真实指纹（不是时间戳、不是自增计数）。

    GRPO 的采样和训练在同一个进程里轮转，唯一能证明"这一步采样用的是哪个
    策略"的东西就是权重本身。LoRA 参数只有几 MB，逐步哈希的代价可以接受。
    """
    digest = hashlib.sha256()
    params = [(name, p) for name, p in model.named_parameters() if p.requires_grad]
    for name, param in sorted(params, key=lambda item: item[0]):
        digest.update(name.encode("utf-8"))
        digest.update(str(tuple(param.shape)).encode("utf-8"))
        tensor = param.detach().to("cpu", torch.float32).contiguous()
        digest.update(tensor.numpy().tobytes())
    return "sha256:" + digest.hexdigest()[:16]


class VersionReporter:
    """把每步的三方版本发给 console；发不出去就落本地账本，不假装成功。

    三条硬规则：
    1. 采样版本 = 本步开始前的权重指纹，训练版本 = 本步结束后的权重指纹；
    2. 推理版本只能来自推理服务自己报告，拿不到就是 ``None``（未知），
       绝不用训练侧的数字顶替；
    3. 权重同步耗时是"步结束 → 推理服务报告新指纹"的实测墙钟时间，
       超时未同步就是 ``None`` + ``weightSyncTimedOut``。
    """

    def __init__(
        self,
        console_url,
        run_id,
        ledger_path=None,
        inference_url=None,
        weight_sync_timeout=180.0,
        console_token=None,
        console_origin=None,
        slog=print,
        clock=time.monotonic,
        sleep=time.sleep,
    ):
        self.console_url = (console_url or "").rstrip("/")
        self.run_id = run_id
        self.inference_url = (inference_url or "").rstrip("/")
        self.weight_sync_timeout = float(weight_sync_timeout)
        self.console_token = console_token or None
        # 训练作业不是浏览器，console 在无鉴权模式下按 Origin 白名单放行，
        # 所以必须显式声明一个 console 认可的来源；默认取 console 自身的源。
        self.console_origin = (
            console_origin
            or (
                "{scheme}://{netloc}".format(
                    scheme=self.console_url.split("://", 1)[0],
                    netloc=self.console_url.split("://", 1)[-1].split("/")[0],
                )
                if "://" in self.console_url
                else None
            )
        )
        self.ledger_path = Path(ledger_path) if ledger_path else None
        self._slog = slog
        self._clock = clock
        self._sleep = sleep
        self._pending = {}

    # -- 状态 --------------------------------------------------------------
    def begin_step(self, step: int, sampling_version: str) -> None:
        self._pending[int(step)] = {
            "samplingVersion": sampling_version,
            "startedAt": self._clock(),
        }

    def finish_step(self, step: int, training_version: str, metrics=None) -> dict:
        step = int(step)
        state = self._pending.pop(step, None) or {}
        started = state.get("startedAt", self._clock())

        inference_version = self._inference_version()
        weight_sync_seconds, timed_out = self._wait_weight_sync(
            training_version, inference_version
        )
        if weight_sync_seconds is None and not timed_out:
            # 没有推理服务可查 → 同步耗时无从测量
            weight_sync_seconds = None

        payload = {
            "runId": self.run_id,
            "step": step,
            "samplingVersion": state.get("samplingVersion"),
            "trainingVersion": training_version,
            "inferenceVersion": inference_version,
            "weightSyncSeconds": weight_sync_seconds,
        }
        if timed_out:
            payload["weightSyncTimedOut"] = True
        payload.update({k: v for k, v in (metrics or {}).items() if v is not None})
        payload["stepWallSeconds"] = round(self._clock() - started, 3)

        self._post("/api/v2/grpo/step", payload)
        return payload

    # -- 推理侧 ------------------------------------------------------------
    def _inference_version(self):
        if not self.inference_url:
            return None
        try:
            with urllib.request.urlopen(
                f"{self.inference_url}/version", timeout=5
            ) as resp:
                body = json.loads(resp.read() or b"{}")
        except (urllib.error.URLError, OSError, ValueError):
            return None
        for key in ("policyFingerprint", "version", "modelVersion"):
            value = body.get(key)
            if isinstance(value, str) and value:
                return value
        return None

    def _wait_weight_sync(self, training_version, inference_version):
        """返回 (实测秒数, 是否超时)。没有推理服务时返回 (None, False)。"""
        if not self.inference_url or not inference_version:
            return None, False
        if inference_version == training_version:
            return 0.0, False
        started = self._clock()
        deadline = started + self.weight_sync_timeout
        while self._clock() < deadline:
            self._sleep(2.0)
            current = self._inference_version()
            if current == training_version:
                return round(self._clock() - started, 3), False
        return None, True

    # -- 传输 --------------------------------------------------------------
    def _post(self, path: str, payload: dict) -> bool:
        data = json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if self.console_token:
            headers["Authorization"] = f"Bearer {self.console_token}"
        if self.console_origin:
            headers["Origin"] = self.console_origin
        request = urllib.request.Request(
            self.console_url + path,
            data=data,
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=10):
                pass
            return True
        except urllib.error.HTTPError as exc:
            if exc.code == 409:
                # run/step 已存在：幂等重放，不算失败
                return True
            self._slog(
                f"[ERROR] 版本上报失败 step={payload.get('step')}: HTTP {exc.code}；"
                f"已写入本地账本 {self.ledger_path}"
            )
            self._append_ledger(
                {"path": path, "payload": payload, "error": f"HTTP {exc.code}"}
            )
            return False
        except (urllib.error.URLError, OSError) as exc:
            # 训练不能因为报表失败而中断，但账本要留底、日志要出声
            self._slog(
                f"[ERROR] 版本上报失败 step={payload.get('step')}: {exc}；"
                f"已写入本地账本 {self.ledger_path}"
            )
            self._append_ledger({"path": path, "payload": payload, "error": str(exc)})
            return False

    def _append_ledger(self, record: dict) -> None:
        if self.ledger_path is None:
            return
        try:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
            entry = {"at": datetime.now(timezone.utc).isoformat(), **record}
            with open(self.ledger_path, "a", encoding="utf-8") as stream:
                stream.write(json.dumps(entry, ensure_ascii=False) + "\n")
        except OSError as exc:
            self._slog(f"[ERROR] 本地账本写入失败: {exc}")


def make_version_callback(reporter):
    """transformers 回调：每步前后各取一次权重指纹。"""
    from transformers import TrainerCallback

    class VersionCallback(TrainerCallback):
        def _model(self, kwargs):
            return kwargs.get("model")

        def on_step_begin(self, args, state, control, **kwargs):
            model = self._model(kwargs)
            if model is None:
                return control
            reporter.begin_step(int(state.global_step) + 1, fingerprint_of(model))
            return control

        def on_step_end(self, args, state, control, **kwargs):
            model = self._model(kwargs)
            if model is None:
                return control
            logs = (state.log_history or [{}])[-1] or {}
            metrics = {
                "loss": logs.get("loss"),
                "reward": logs.get("reward"),
                "entropy": logs.get("entropy"),
                "klDivergence": logs.get("kl"),
                "gradientNorm": logs.get("grad_norm"),
                "learningRate": logs.get("learning_rate"),
                "batchSize": getattr(args, "per_device_train_batch_size", None),
            }
            reporter.finish_step(int(state.global_step), fingerprint_of(model), metrics)
            return control

    return VersionCallback()


def build_version_reporter(args):
    """没配置 console 就完全不上报；配置不全则直接报错而不是生成假版本号。"""
    if not args.console_url:
        return None
    if not args.run_id:
        raise SystemExit(
            "--console_url 已配置，但缺少 --run_id（或 TRAININFER_GRPO_RUN_ID）；"
            "没有 run 就无法把步骤归到某次训练上"
        )
    ledger = Path(args.output_dir) / "version_report_ledger.jsonl"
    return VersionReporter(
        console_url=args.console_url,
        run_id=args.run_id,
        ledger_path=ledger,
        inference_url=args.inference_url,
        weight_sync_timeout=args.weight_sync_timeout,
        console_token=getattr(args, "console_token", None),
        console_origin=getattr(args, "console_origin", None),
    )


def register_run(reporter: VersionReporter, args) -> None:
    """先在 console 建 run，再上报步骤；已存在则视为幂等通过。"""
    reporter._post(
        "/api/v2/grpo/runs",
        {
            "runId": reporter.run_id,
            "sessionId": args.session_id or reporter.run_id,
            "modelName": Path(args.model_path).name or args.model_path,
            "totalSteps": args.max_steps or None,
            "config": {
                "loraRank": args.lora_rank,
                "loraAlpha": args.lora_alpha,
                "batchSize": args.batch_size,
                "learningRate": args.learning_rate,
                "use4bit": bool(args.use_4bit),
            },
        },
    )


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
    奖励策略（P5 修正）：
    - 答案正确（相对误差 < 1%）：1.0
    - 答案接近（相对误差 < 5%）：0.5
    - 有数字但错误：**0.0**（旧版给 0.1，等于奖励"随便吐一个数"）
    - 无数字：0.0
    - 没有 ground truth：拒绝打分（fail fast），不再用"有数字就给 0.5"的启发式
      制造虚假正样本 —— 那种奖励会把模型训成只会输出数字。
    """
    # 从 kwargs 中获取 ground_truth（TRL 会自动传递）
    ground_truths = kwargs.get('ground_truth', None)

    rewards = []

    # 没有 ground_truth 时无法评分。旧实现给"有数字"的 completion 0.5 分，
    # 这会把"随便输出一个数"训成正确行为。现在默认直接失败，只有显式设置
    # TRAININFER_ALLOW_UNGRADED_REWARD=1 才退化为全 0（无信号，不产生假梯度）。
    if ground_truths is None:
        if os.environ.get("TRAININFER_ALLOW_UNGRADED_REWARD") == "1":
            print(
                "[ERROR] reward_function: 没有 ground_truth，全部奖励置 0（无学习信号）。"
                "这不是正常训练路径，请检查数据集字段。",
                flush=True,
            )
            return [0.0 for _ in completions]
        raise RuntimeError(
            "reward_function 缺少 ground_truth，拒绝用启发式奖励继续训练。"
            "请确认数据集包含 ground_truth 字段，或显式设置 "
            "TRAININFER_ALLOW_UNGRADED_REWARD=1（全部奖励为 0）。"
        )

    # 有 ground truth 时，计算准确性
    # completions 和 ground_truths 都是一维列表，长度相同
    for i, completion in enumerate(completions):
        gt = ground_truths[i] if i < len(ground_truths) else None
        gt_num = extract_number(gt) if gt else None
        pred = extract_number(completion)

        if pred is None:
            rewards.append(0.0)
        elif gt_num is None:
            rewards.append(0.0)  # 无法评分：不给分，避免奖励"有数字"
        elif abs(pred - gt_num) < 0.01 * abs(gt_num) + 1e-6:  # 相对误差 < 1%
            rewards.append(1.0)  # 正确
        elif abs(pred - gt_num) < 0.05 * abs(gt_num) + 1e-6:  # 相对误差 < 5%
            rewards.append(0.5)  # 接近
        else:
            rewards.append(0.0)  # 有数字但错误：0 分，不再给 0.1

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
    reporter = build_version_reporter(args)
    if reporter is not None:
        register_run(reporter, args)
        print(
            f"[{datetime.now()}] 版本上报已启用: console={args.console_url} "
            f"run={reporter.run_id} inference={args.inference_url or '未配置（推理版本将为未知）'}"
        )
    trainer = GRPOTrainer(
        model=model,
        reward_funcs=[reward_function],
        args=training_args,
        train_dataset=dataset,
        callbacks=[make_version_callback(reporter)] if reporter else None,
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
        "versionReportingEnabled": reporter is not None,
        "grpoRunId": reporter.run_id if reporter else None,
    }
    with open(output_dir / "metrics.json", "w") as f:
        json.dump(metrics, f, indent=2)

    print(f"[{datetime.now()}] Training complete!")
    print(f"LoRA adapter saved to: {output_dir / 'final'}")
    print(f"Merged model saved to: {output_dir / 'merged'}")
    print(f"Metrics: {metrics}")


if __name__ == "__main__":
    main()