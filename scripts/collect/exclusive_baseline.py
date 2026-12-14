#!/usr/bin/env python3
"""CLI for the exclusive-deployment baseline.

Runs one standardised measurement against the live cluster, records it as
``source='measured'`` in ``card_comparison``, and restores the previous replica
counts.  It refuses to do anything unless both gates are open:

    TRAININFER_BASELINE_EXECUTION=1 python scripts/collect/exclusive_baseline.py \
        --mode exclusive --workload text --confirm

Examples::

    # text alone on the card (video must already be at 0, or it will be stopped
    # and restarted afterwards)
    ... --mode exclusive --workload text --confirm

    # shared deployment, left untouched — the tidal-side control
    ... --mode tidal --workload text --confirm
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

import exclusive_baseline  # noqa: E402
import handoff_driver  # noqa: E402


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="独占部署基线测量")
    parser.add_argument("--mode", choices=exclusive_baseline.MODES, required=True)
    parser.add_argument("--workload", default="text", help="text 或 video（Deployment 名也可）")
    parser.add_argument("--requests", type=int, default=8)
    parser.add_argument("--max-tokens", type=int, default=32)
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument("--model", default=None)
    parser.add_argument("--note", default="")
    parser.add_argument("--data-dir", default=os.environ.get("TRAININFER_DATA_DIR", "console/data"))
    parser.add_argument("--sidecar-url", default=os.environ.get("TRAININFER_SIDECAR_URL", "http://127.0.0.1:8090"))
    parser.add_argument("--confirm", action="store_true", help="确认执行（会真实改动副本数）")
    parser.add_argument("--dry-run", action="store_true", help="只做门禁与预检，不改动集群")
    args = parser.parse_args(argv)

    workloads = handoff_driver.default_workloads()
    # Allow --workload text|video as shorthand for the deployment uid.
    uid = args.workload
    if uid not in workloads:
        for candidate, spec in workloads.items():
            if spec.kind == args.workload:
                uid = candidate
                break
    if uid not in workloads:
        print(json.dumps({"error": f"未知工作负载 {args.workload}；可用: {list(workloads)}"}, ensure_ascii=False))
        return 2

    config = exclusive_baseline.BaselineConfig(
        mode=args.mode,
        workload_uid=uid,
        data_dir=Path(args.data_dir),
        requests=args.requests,
        max_tokens=args.max_tokens,
        timeout_s=args.timeout,
        model=args.model,
        note=args.note,
    )

    if args.dry_run:
        print(
            json.dumps(
                {
                    "dryRun": True,
                    "gateEnabled": exclusive_baseline.gate_enabled(),
                    "config": {
                        "mode": config.mode,
                        "workload": config.workload_uid,
                        "requests": config.requests,
                        "maxTokens": config.max_tokens,
                    },
                    "workloads": {
                        name: {"kind": spec.kind, "endpoint": spec.endpoint}
                        for name, spec in workloads.items()
                    },
                },
                ensure_ascii=False,
            )
        )
        return 0

    backend = handoff_driver.KubernetesBackend(args.sidecar_url, workloads)
    try:
        report = exclusive_baseline.run_baseline(
            config, backend, workloads, confirm=args.confirm
        )
    except exclusive_baseline.BaselineBlocked as exc:
        print(json.dumps({"error": str(exc), "blocked": True}, ensure_ascii=False))
        return 3
    except exclusive_baseline.BaselineError as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False))
        return 4

    print(json.dumps(report, ensure_ascii=False))
    return 0 if report.get("status") == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
