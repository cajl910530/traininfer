#!/usr/bin/env python3
"""CLI: video exclusive baseline and tidal-text co-residency probe.

    TRAININFER_BASELINE_EXECUTION=1 python scripts/collect/video_baseline.py \
        --mode video --confirm

    TRAININFER_BASELINE_EXECUTION=1 python scripts/collect/video_baseline.py \
        --mode tidal-text --confirm

Video runs through an in-cluster Job because ComfyUI's service is ClusterIP
only; the tidal-text probe brings both workloads up and refuses to report a
"shared" number unless both are actually Ready.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Optional, Sequence

_ROOT = Path(__file__).resolve().parents[2]
_CONSOLE = _ROOT / "console"
if str(_CONSOLE) not in sys.path:
    sys.path.insert(0, str(_CONSOLE))

import handoff_driver  # noqa: E402
import incluster_measure  # noqa: E402
import video_baseline  # noqa: E402

DEFAULT_WORKFLOW = _ROOT / "deploy" / "local" / "sdmai-wan22-smoke.json"


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="视频独占基线 / tidal-text 共存探测")
    parser.add_argument("--mode", choices=("video", "tidal-text"), required=True)
    parser.add_argument("--workflow", default=str(DEFAULT_WORKFLOW))
    parser.add_argument("--requests", type=int, default=1, help="视频任务数（每个都很贵）")
    parser.add_argument("--text-requests", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=1500.0)
    parser.add_argument("--ready-timeout", type=float, default=900.0)
    parser.add_argument("--namespace", default="gpu-lab")
    parser.add_argument("--image", default=incluster_measure.DEFAULT_IMAGE)
    parser.add_argument("--job-name", default="")
    parser.add_argument("--note", default="")
    parser.add_argument("--data-dir", default=os.environ.get("TRAININFER_DATA_DIR", "console/data"))
    parser.add_argument(
        "--sidecar-url", default=os.environ.get("TRAININFER_SIDECAR_URL", "http://127.0.0.1:8090")
    )
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    workflow_path = Path(args.workflow)
    if args.mode == "video":
        if not workflow_path.exists():
            print(json.dumps({"error": f"工作流文件不存在: {workflow_path}"}, ensure_ascii=False))
            return 2
        workflow = json.loads(workflow_path.read_text(encoding="utf-8"))
    else:
        workflow = {"placeholder": "tidal-text 不使用视频工作流"}

    workloads = handoff_driver.default_workloads()
    video_uid = next((u for u, s in workloads.items() if s.kind == "video"), None)
    text_uid = next((u for u, s in workloads.items() if s.kind == "text"), None)

    config = video_baseline.VideoBaselineConfig(
        data_dir=Path(args.data_dir),
        video_uid=video_uid,
        text_uid=text_uid,
        workflow=workflow,
        requests=args.requests,
        timeout_s=args.timeout,
        namespace=args.namespace,
        image=args.image,
        ready_timeout_s=args.ready_timeout,
        note=args.note,
        job_name=args.job_name,
    )

    backend = handoff_driver.KubernetesBackend(args.sidecar_url, workloads)
    job_client = incluster_measure.KubeJobClient(args.sidecar_url)

    if args.dry_run:
        print(
            json.dumps(
                {
                    "dryRun": True,
                    "mode": args.mode,
                    "gateEnabled": video_baseline.gate_enabled(),
                    "video": {"uid": video_uid, "endpoint": workloads[video_uid].endpoint},
                    "text": {"uid": text_uid, "endpoint": workloads[text_uid].endpoint},
                    "replicas": {
                        video_uid: backend.deployment(video_uid),
                        text_uid: backend.deployment(text_uid),
                    },
                    "workflowNodes": len(workflow.get("prompt", {})) if args.mode == "video" else 0,
                    "jobImage": args.image,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    try:
        if args.mode == "video":
            report = video_baseline.run_video_baseline(
                config, backend, job_client, confirm=args.confirm
            )
        else:
            tidal = video_baseline.TidalTextConfig(
                **{**config.__dict__, "text_requests": args.text_requests}
            )
            # "Both Ready" is not "both working": ask the companion whether it
            # would actually take a job before letting a co-residency number be
            # persisted.
            probe = lambda: incluster_measure.probe_admission(  # noqa: E731
                workloads[video_uid].endpoint,
                job_client,
                namespace=args.namespace,
                image=args.image,
            )
            report = video_baseline.run_tidal_text(
                tidal, backend, workloads, confirm=args.confirm, companion_probe=probe
            )
    except video_baseline.BaselineBlocked as exc:
        print(json.dumps({"error": str(exc), "blocked": True}, ensure_ascii=False))
        return 3
    except video_baseline.BaselineError as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False))
        return 4

    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report.get("status") == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
