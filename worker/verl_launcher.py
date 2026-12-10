"""Opt-in single-node verl 0.5.0 GRPO/FSDP/vLLM launcher for Linux CUDA workers."""

import argparse
import importlib.metadata
import json
import math
import os
import stat
import sys
from pathlib import Path

VERL_VERSION = "0.5.0"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--train-data", type=Path, required=True)
    parser.add_argument("--validation-data", type=Path, required=True)
    parser.add_argument("--checkpoint-dir", type=Path, required=True)
    parser.add_argument("--gpus", type=int, required=True)
    parser.add_argument("--tensor-parallel", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--group-size", type=int, default=4)
    parser.add_argument("--epochs", type=int, default=1)
    parser.add_argument("--checkpoint-every", type=int, default=10)
    parser.add_argument("--kl-coef", type=float, default=0.0)
    parser.add_argument("--reward-script", type=Path)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    if not args.model.is_dir():
        parser.error("--model must be a mounted local model directory")
    if any(
        not path.is_file() or path.suffix != ".parquet"
        for path in (args.train_data, args.validation_data)
    ):
        parser.error("training and validation data must be local Parquet files")
    if args.reward_script and (
        not args.reward_script.is_file() or args.reward_script.suffix != ".py"
    ):
        parser.error(
            "--reward-script must be a trusted local Python file defining compute_score"
        )
    if args.gpus < 1 or args.tensor_parallel < 1 or args.gpus % args.tensor_parallel:
        parser.error("--tensor-parallel must divide --gpus")
    if (
        args.batch_size < args.gpus
        or args.batch_size % args.gpus
        or args.group_size < 2
    ):
        parser.error(
            "batch size must be a positive multiple of GPUs and group size must be at least two"
        )
    if (
        min(args.epochs, args.checkpoint_every) < 1
        or not math.isfinite(args.kl_coef)
        or args.kl_coef < 0
    ):
        parser.error(
            "epochs and checkpoint frequency must be positive and KL coefficient finite and nonnegative"
        )

    def path_value(path):
        return json.dumps(path.resolve().as_posix(), ensure_ascii=False)

    resume_path = None
    if args.resume:
        pointer = args.checkpoint_dir / "latest_checkpointed_iteration.txt"
        try:
            step = int(pointer.read_text(encoding="ascii").strip())
        except (OSError, ValueError):
            parser.error(
                "--resume requires a readable verl checkpoint pointer containing a positive step"
            )
        if step < 1:
            parser.error("--resume requires a positive checkpoint step")
        resume_path = args.checkpoint_dir / f"global_step_{step}"
        required = [resume_path / "data.pt"]
        required.extend(
            resume_path / "actor" / f"{component}_world_size_{args.gpus}_rank_{rank}.pt"
            for rank in range(args.gpus)
            for component in ("model", "optim", "extra_state")
        )
        for path in required:
            try:
                info = path.stat()
            except OSError as error:
                parser.error(
                    f"incomplete verl checkpoint: cannot read {path}: {error.strerror}"
                )
            if not stat.S_ISREG(info.st_mode) or info.st_size == 0:
                parser.error(
                    f"incomplete verl checkpoint: {path} must be a nonempty file"
                )

    overrides = [
        "algorithm.adv_estimator=grpo",
        "algorithm.use_kl_in_reward=False",
        f"data.train_files={path_value(args.train_data)}",
        f"data.val_files={path_value(args.validation_data)}",
        f"data.train_batch_size={args.batch_size}",
        "actor_rollout_ref.hybrid_engine=True",
        f"actor_rollout_ref.model.path={path_value(args.model)}",
        "actor_rollout_ref.model.trust_remote_code=False",
        "actor_rollout_ref.actor.strategy=fsdp",
        f"actor_rollout_ref.actor.ppo_mini_batch_size={args.batch_size}",
        "actor_rollout_ref.actor.ppo_micro_batch_size_per_gpu=1",
        f"actor_rollout_ref.actor.use_kl_loss={args.kl_coef > 0}",
        f"actor_rollout_ref.actor.kl_loss_coef={args.kl_coef}",
        "actor_rollout_ref.actor.kl_loss_type=low_var_kl",
        "actor_rollout_ref.ref.log_prob_micro_batch_size_per_gpu=1",
        "actor_rollout_ref.rollout.name=vllm",
        "actor_rollout_ref.rollout.free_cache_engine=True",
        "actor_rollout_ref.rollout.log_prob_micro_batch_size_per_gpu=1",
        f"actor_rollout_ref.rollout.tensor_model_parallel_size={args.tensor_parallel}",
        f"actor_rollout_ref.rollout.n={args.group_size}",
        "trainer.nnodes=1",
        f"trainer.n_gpus_per_node={args.gpus}",
        f"trainer.total_epochs={args.epochs}",
        f"trainer.save_freq={args.checkpoint_every}",
        f"trainer.default_local_dir={path_value(args.checkpoint_dir)}",
        f"trainer.resume_mode={'resume_path' if resume_path else 'disable'}",
        "trainer.logger=[console]",
    ]
    if resume_path:
        overrides.append(f"trainer.resume_from_path={path_value(resume_path)}")
    if args.reward_script:
        overrides.append(
            f"custom_reward_function.path={path_value(args.reward_script)}"
        )
    command = [sys.executable, "-m", "verl.trainer.main_ppo", *overrides]
    if args.dry_run:
        print(json.dumps(command, ensure_ascii=False))
        return 0

    if sys.platform != "linux":
        parser.error("verl execution requires a Linux CUDA worker")
    try:
        installed = importlib.metadata.version("verl")
    except importlib.metadata.PackageNotFoundError:
        parser.error(f"install verl=={VERL_VERSION} in the training image")
    if installed != VERL_VERSION:
        parser.error(f"expected verl=={VERL_VERSION}, found {installed}")
    import torch

    if not torch.cuda.is_available() or torch.cuda.device_count() != args.gpus:
        parser.error("visible CUDA devices must match the requested allocation exactly")
    if args.checkpoint_dir.exists():
        if not args.checkpoint_dir.is_dir():
            parser.error("--checkpoint-dir must be a directory")
        if any(args.checkpoint_dir.iterdir()) and not args.resume:
            parser.error(
                "checkpoint directory is not empty; use --resume explicitly or provide a new directory"
            )
    os.execve(sys.executable, command, {**os.environ, "PYTHONUNBUFFERED": "1"})


if __name__ == "__main__":
    raise SystemExit(main())
