"""M1 单机闭环入口（走完整契约路径）。

与原型 scripts/single_gpu_loop.py 的区别：原型是最小闭环回归入口（保留可独立
运行），本入口经 PhaseCommand/PhaseAck 契约、阶段门禁、版本门禁、
同步计划与检查点执行同一闭环，并输出切换开销比例与逐轮校验结果。

用法：
  python -m worker.run_loop --device cpu --steps 5
  python -m worker.run_loop --device cuda --steps 5   # GPU 冒烟（需硬件）
  python -m worker.run_loop --device cpu --steps 5 --checkpoint-every 2
  python -m worker.run_loop --device cpu --workload OfflineTrain --steps 5

SIGTERM/SIGINT 处理：收到信号后不中断正在执行的一步，等其完成；
若该步已提交检查点则正常退出（退出码 0），否则在检查点目录落
``shutdown_requested`` 可恢复标记后退出（退出码 130）。宽限期内
当前步仍未完成则强制退出（退出码 143）。
"""

from __future__ import annotations

import argparse
import json
import math
import signal
import statistics
import tempfile
import threading
import time
from pathlib import Path

# 宽限期（秒）：收到信号后当前步仍未完成的强制退出阈值。
SHUTDOWN_GRACE_S = 30.0
# 检查点目录内的可恢复标记文件名。
SHUTDOWN_MARKER_NAME = "shutdown_requested"
# 退出码约定。
EXIT_OK = 0
EXIT_INTERRUPTED = 130
EXIT_FORCE = 143


def _install_signal_handler(shutdown: threading.Event) -> None:
    """捕获 SIGTERM/SIGINT：handler 仅置位 ``shutdown``，不在此中断训练。"""

    def _handler(signum, frame) -> None:  # noqa: ARG001 - 信号回调签名固定
        print(
            "worker shutting down, waiting for current step to complete",
            flush=True,
        )
        shutdown.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):
            # 非主线程或平台不支持时无法注册，跳过（行为退化为原样）。
            pass


def _write_shutdown_marker(store, job_id: str, step: int | None) -> None:
    """在检查点 job 目录落 ``shutdown_requested`` 可恢复标记（幂等）。"""
    if store is None:
        return
    try:
        job_dir = store._job_dir(job_id)  # noqa: SLF001
        job_dir.mkdir(parents=True, exist_ok=True)
        marker = job_dir / SHUTDOWN_MARKER_NAME
        payload = {
            "requested_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "last_completed_step": step,
        }
        marker.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    except OSError:
        pass


def run_supervised(
    run_fn,
    shutdown: threading.Event,
    *,
    store=None,
    job_id: str = "local-job",
) -> tuple[int, list[dict]]:
    """受信号监管的循环驱动。

    装 handler → 跑 ``run_fn`` → 按信号/检查点状态收尾。宽限期的强制
    退出由 ``run_fn``（循环）内部的 ``on_step`` 钩子负责（每步完成后
    检查，超时则抛 ``SystemExit`` 143），此处只处理"循环已返回"后的
    收尾一致性。

    返回 ``(exit_code, stats_list)``：

    - 循环自然跑完（无信号）：``(0, stats)``
    - 收到信号且循环在宽限期内返回：检查点已提交→0；未提交→写
      ``shutdown_requested`` 标记后 130
    """
    _install_signal_handler(shutdown)
    stats = run_fn()

    if not shutdown.is_set():
        return EXIT_OK, stats

    last_step = stats[-1].get("step") if stats else None
    if store is not None:
        committed = store.latest_committed(job_id)
        if committed is not None and committed >= (last_step or 0):
            return EXIT_OK, stats

    # 当前步未提交检查点：落可恢复标记后退出。
    _write_shutdown_marker(store, job_id, last_step)
    return EXIT_INTERRUPTED, stats


def _supervise(
    coord,
    steps: int,
    on_step,
    *,
    store,
    job_id: str,
    workload: str,
    grace_seconds: float = SHUTDOWN_GRACE_S,
    shutdown: threading.Event | None = None,
) -> tuple[int, list[dict]]:
    """把 ``coord.run`` / ``coord.run_offline`` 包进信号监管。

    在同一主线程内：先装 handler，再跑循环，循环结束后按信号与检查点
    状态收尾。宽限期由包装后的 ``on_step`` 钩子在循环内部检查（每步
    完成后判断，超时则抛 ``SystemExit`` 143 强制退出）。

    ``shutdown`` 可注入（测试用），缺省新建。``on_step`` 返回 ``False``
    表示请求停止循环（不中断正在跑的步）。
    """
    if shutdown is None:
        shutdown = threading.Event()
    deadline = {"t": None}

    def _hook(stats: dict):
        base = on_step(stats) if on_step is not None else True
        if not shutdown.is_set():
            return base
        # 收到信号：先记宽限起点，若已有步完成且已超时则强制退出；
        # 否则请求循环停下，交给 run_supervised 按检查点状态收尾。
        if deadline["t"] is None:
            deadline["t"] = time.monotonic() + grace_seconds
        if deadline["t"] - time.monotonic() < 0:
            _write_shutdown_marker(store, job_id, stats.get("step"))
            print("grace period exceeded, forcing shutdown", flush=True)
            raise SystemExit(EXIT_FORCE)
        return False  # 请求循环停下（不中断正在跑的步），等收尾

    def _driver() -> list[dict]:
        if workload == "RL":
            return coord.run(steps, on_step=_hook)
        return coord.run_offline(steps, on_step=_hook)

    return run_supervised(_driver, shutdown, store=store, job_id=job_id)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--device", choices=("auto", "cpu", "cuda", "cuda-split"), default="auto"
    )
    parser.add_argument("--steps", type=int, default=5)
    parser.add_argument("--job-id", default="local-job")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--kl-coef",
        type=float,
        default=0.0,
        help="KL penalty against the frozen initial policy",
    )
    parser.add_argument("--workload", choices=("RL", "OfflineTrain"), default="RL")
    parser.add_argument("--checkpoint-every", type=int, default=0)
    parser.add_argument("--store-dir", default="")
    parser.add_argument("--resume-step", type=int)
    parser.add_argument("--checkpoint-request", type=Path)
    parser.add_argument("--attempt")
    parser.add_argument("--checkpoint-termination-log", type=Path)
    parser.add_argument("--bucket-max-mib", type=int, default=512)
    args = parser.parse_args(argv)

    import torch

    if args.steps < 1:
        parser.error("--steps must be positive")
    if args.checkpoint_termination_log and not args.checkpoint_request:
        parser.error("--checkpoint-termination-log requires --checkpoint-request")
    if args.checkpoint_request and (
        args.workload != "OfflineTrain" or not args.attempt or not args.store_dir
    ):
        parser.error(
            "--checkpoint-request requires OfflineTrain, --attempt and an explicit --store-dir"
        )
    if (
        not math.isfinite(args.kl_coef)
        or args.kl_coef < 0
        or (args.kl_coef and args.workload != "RL")
    ):
        parser.error(
            "--kl-coef must be finite and nonnegative; nonzero is only supported for RL"
        )
    device_name = args.device
    if device_name == "auto":
        device_name = "cuda" if torch.cuda.is_available() else "cpu"
    if device_name == "cuda" and not torch.cuda.is_available():
        parser.error(
            "CUDA unavailable. Use a CUDA-enabled PyTorch build on a GPU host."
        )
    split = device_name == "cuda-split"
    if split and (not torch.cuda.is_available() or torch.cuda.device_count() < 2):
        parser.error("--device cuda-split requires two CUDA devices")
    if split and args.workload != "RL":
        parser.error("--device cuda-split is only supported for RL")
    device = torch.device("cuda:0" if device_name in ("cuda", "cuda-split") else "cpu")
    rollout_device = torch.device("cuda:1") if split else device
    if device.type == "cpu":
        # 与原型一致：单线程保证参考数值可复现。
        torch.set_num_threads(1)

    from worker.checkpoint.snapshot import CheckpointStore
    from worker.coordinator import Coordinator
    from worker.phase import JobConfig

    store = None
    store_dir = args.store_dir or (
        str(Path(tempfile.gettempdir()) / "traininfer-ckpt" / args.job_id)
    )
    store = CheckpointStore(store_dir)

    config = JobConfig(
        workload_kind=args.workload,
        seed=args.seed,
        kl_coef=args.kl_coef,
        checkpoint_every_steps=args.checkpoint_every,
        bucket_max_bytes=args.bucket_max_mib * 1024 * 1024,
    )
    coord = Coordinator(
        job_uid=args.job_id,
        epoch=1,
        config=config,
        device=device,
        rollout_device=rollout_device,
        store=store,
    )

    initial_version = 0
    if args.resume_step is not None:
        recovered = coord.restore_from_checkpoint(args.resume_step)
        initial_version = recovered["weight_version"]

    preemption = None
    executed = 0

    def print_step(stats: dict) -> bool:
        nonlocal preemption, executed
        print(json.dumps(stats, ensure_ascii=False), flush=True)
        executed += 1
        if not args.checkpoint_request or executed == args.steps:
            return True
        try:
            request = json.loads(args.checkpoint_request.read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            return True
        if (
            not isinstance(request, dict)
            or request.get("attempt") != args.attempt
            or not isinstance(request.get("id"), str)
            or not request["id"]
            or type(request.get("deadline")) is not int
            or request["deadline"] <= time.time()
        ):
            return True
        step = stats["step"]
        if store.latest_committed(args.job_id) != step:
            raise RuntimeError(
                "checkpoint request reached a step without a committed checkpoint"
            )
        store.restore(args.job_id, step)
        if request["deadline"] <= time.time():
            return True
        preemption = {
            "requestId": request["id"],
            "attempt": args.attempt,
            "step": step,
            "confirmedAt": int(time.time()),
        }
        return False

    exit_code, stats_list = _supervise(
        coord,
        args.steps,
        print_step,
        store=store,
        job_id=args.job_id,
        workload=args.workload,
        grace_seconds=SHUTDOWN_GRACE_S,
    )

    if not stats_list:
        # 信号在第一步开始前到达（或循环未产出）：检查点状态需一致。
        if store is not None and store.latest_committed(args.job_id) is None:
            _write_shutdown_marker(store, args.job_id, None)
        return exit_code

    ratios = [
        s["overhead_ratio"] for s in stats_list if s.get("overhead_ratio") is not None
    ]
    summary = {
        "job_id": args.job_id,
        "device": device_name,
        "training_device": str(device),
        "rollout_device": str(rollout_device),
        "allocated_device_seconds": sum(stat["wall_ms"] or 0 for stat in stats_list)
        * (2 if split else int(device.type == "cuda"))
        / 1000,
        "workload": args.workload,
        "steps": args.steps,
        "final_published_version": stats_list[-1].get("published_version"),
        "final_checkpoint_step": (
            store.latest_committed(args.job_id) if store else None
        ),
        "overhead_ratio_p50": statistics.median(ratios) if ratios else None,
        "overhead_ratio_p95": _pct(ratios, 95) if ratios else None,
        "weights_changed_rounds": sum(
            1 for s in stats_list if s.get("weights_changed")
        ),
        "store_dir": store_dir if store else None,
        "shutdown_requested": exit_code in (EXIT_INTERRUPTED, EXIT_FORCE),
    }
    print(json.dumps({"summary": summary}, ensure_ascii=False), flush=True)
    if preemption is not None:
        report = json.dumps({"checkpoint_ready": preemption})
        if args.checkpoint_termination_log:
            args.checkpoint_termination_log.write_text(report, encoding="utf-8")
        print(report, flush=True)
        return 75

    # 验收断言：版本递增（RL）+ 每轮逐张量交接校验（门禁内强制执行）。
    if args.workload == "RL" and exit_code == EXIT_OK:
        versions = [s["published_version"] for s in stats_list]
        if versions != list(
            range(initial_version + 1, initial_version + len(versions) + 1)
        ):
            print(
                json.dumps({"error": "version sequence broken", "versions": versions})
            )
            return 1
    return exit_code


def _pct(values: list[float], p: int) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    lo, hi = int(k), min(int(k) + 1, len(s) - 1)
    frac = k - lo
    return s[lo] + (s[hi] - s[lo]) * frac


if __name__ == "__main__":
    raise SystemExit(main())
