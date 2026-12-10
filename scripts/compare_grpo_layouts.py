"""Collect same-host CUDA reference measurements for colocated and split GRPO."""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.steps < 2:
        parser.error("--steps must be at least 2")
    import torch

    if torch.cuda.device_count() < 2:
        print("Comparison requires two visible CUDA devices.", file=sys.stderr)
        return 2
    root = Path(__file__).resolve().parents[1]
    report = {
        "workload": "reference-grpo",
        "steps": args.steps,
        "seed": args.seed,
        "torchVersion": str(torch.__version__),
        "cudaVersion": torch.version.cuda,
        "deviceNames": [torch.cuda.get_device_name(i) for i in range(2)],
        "layouts": {},
    }
    with tempfile.TemporaryDirectory(prefix="traininfer-layouts-") as directory:
        for layout in ("cuda", "cuda-split"):
            run = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "worker.run_loop",
                    "--device",
                    layout,
                    "--seed",
                    str(args.seed),
                    "--steps",
                    str(args.steps),
                    "--store-dir",
                    str(Path(directory) / layout),
                ],
                cwd=root,
                stdout=subprocess.PIPE,
                encoding="utf-8",
                check=True,
            )
            records = [
                json.loads(line) for line in run.stdout.splitlines() if line.strip()
            ]
            steps, summary = records[:-1], records[-1]["summary"]
            if (
                summary["device"] != layout
                or len(steps) != args.steps
                or any(
                    step["rollout_version"] != i
                    or step["published_version"] != i + 1
                    or not step["weights_changed"]
                    or not step["device_memory"]
                    or (
                        layout == "cuda-split" and not step.get("rollout_device_memory")
                    )
                    for i, step in enumerate(steps)
                )
            ):
                raise RuntimeError(
                    f"{layout} did not produce complete CUDA reference measurements"
                )
            summary.pop("store_dir", None)
            report["layouts"][layout] = {"summary": summary, "steps": steps}
    args.output.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(args.output.resolve())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
