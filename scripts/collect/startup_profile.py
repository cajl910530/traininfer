#!/usr/bin/env python3
"""CLI: measure a workload's cold-start cost (P5-4).

    TRAININFER_STARTUP_EXECUTION=1 python scripts/collect/startup_profile.py \
        --workload text --arm cold --confirm

Refuses without both gates.  Restores the previous replica count in a
``finally`` block, and prints the phase breakdown so the cost is attributable.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Optional, Sequence

_CONSOLE = Path(__file__).resolve().parents[2] / "console"
if str(_CONSOLE) not in sys.path:
    sys.path.insert(0, str(_CONSOLE))

import handoff_driver  # noqa: E402
import startup_profile  # noqa: E402


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="工作负载启动成本测量")
    parser.add_argument("--workload", default="text", help="text 或 Deployment 名")
    parser.add_argument("--arm", choices=startup_profile.ARMS, default="cold")
    parser.add_argument("--requests", type=int, default=6, help="稳态采样数（不含首次请求）")
    parser.add_argument("--max-tokens", type=int, default=16)
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--first-request-timeout", type=float, default=300.0)
    parser.add_argument("--ready-timeout", type=float, default=900.0)
    parser.add_argument("--model", default=None)
    parser.add_argument("--note", default="")
    parser.add_argument("--data-dir", default=os.environ.get("TRAININFER_DATA_DIR", "console/data"))
    parser.add_argument(
        "--sidecar-url", default=os.environ.get("TRAININFER_SIDECAR_URL", "http://127.0.0.1:8090")
    )
    parser.add_argument("--confirm", action="store_true", help="确认执行（会真实停止再启动工作负载）")
    parser.add_argument(
        "--observe",
        action="store_true",
        help="被动观测：只读集群、锚定正在发生的冷启动，不缩容（无需门禁）",
    )
    parser.add_argument("--no-record", action="store_true", help="只打印，不写库")
    parser.add_argument("--dry-run", action="store_true", help="只做门禁与预检")
    args = parser.parse_args(argv)

    workloads = handoff_driver.default_workloads()
    uid = args.workload
    if uid not in workloads:
        for candidate, spec in workloads.items():
            if spec.kind == args.workload:
                uid = candidate
                break
    if uid not in workloads:
        print(json.dumps({"error": f"未知工作负载 {args.workload}；可用: {list(workloads)}"}, ensure_ascii=False))
        return 2

    config = startup_profile.StartupConfig(
        workload_uid=uid,
        data_dir=Path(args.data_dir),
        arm=args.arm,
        requests=args.requests,
        max_tokens=args.max_tokens,
        timeout_s=args.timeout,
        first_request_timeout_s=args.first_request_timeout,
        ready_timeout_s=args.ready_timeout,
        model=args.model,
        note=args.note,
    )

    backend = handoff_driver.KubernetesBackend(args.sidecar_url, workloads)

    if args.dry_run:
        replicas = backend.deployment(uid)
        payload = {
            "dryRun": True,
            "gateEnabled": startup_profile.gate_enabled(),
            "workload": uid,
            "endpoint": workloads[uid].endpoint,
            "replicas": replicas,
            "cacheEvidence": startup_profile.cache_evidence(backend, uid),
        }
        if args.observe:
            payload["mode"] = "passive-observe"
            payload["pods"] = [startup_profile._pod_summary(p) for p in (backend.pods(uid) or [])]
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    recorder = None
    if not args.no_record:
        recorder = lambda report: startup_profile.record_profile(  # noqa: E731
            report, Path(args.data_dir) / "profiling.db"
        )

    try:
        if args.observe:
            # Read-only against the cluster: no gate, no confirm, no scale.
            report = startup_profile.observe_startup_profile(
                config, backend, workloads, recorder=recorder
            )
        else:
            report = startup_profile.run_startup_profile(
                config, backend, workloads, confirm=args.confirm, recorder=recorder
            )
    except startup_profile.StartupProfileBlocked as exc:
        print(json.dumps({"error": str(exc), "blocked": True}, ensure_ascii=False))
        return 3
    except startup_profile.StartupProfileError as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False))
        return 4

    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report.get("status") == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
