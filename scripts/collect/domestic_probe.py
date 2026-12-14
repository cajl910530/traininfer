#!/usr/bin/env python
"""在目标节点上探测国产加速卡适配状态（P3-6）。

只回答"能不能跑"，不回答"有多快"。必须在该节点上运行，否则探测的是控制台
主机，结论无意义。

    python scripts/collect/domestic_probe.py --adapter ascend-910b --data-dir /var/lib/traininfer/data
"""

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "console"))

import domestic_gpu  # noqa: E402


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="国产加速卡可运行性探测")
    parser.add_argument("--adapter", required=True, help="ascend-910b / hygon-dcu")
    parser.add_argument("--model", default=None)
    parser.add_argument("--node", default=None)
    parser.add_argument("--data-dir", default="console/data")
    parser.add_argument(
        "--smoke-passed",
        action="store_true",
        help="已在该设备上真实生成过一次输出时使用；这是达到 ready 的唯一途径",
    )
    parser.add_argument("--smoke-detail", default=None)
    parser.add_argument("--no-record", action="store_true", help="只打印，不写库")
    args = parser.parse_args(argv)

    try:
        result = domestic_gpu.probe(
            args.adapter,
            model=args.model,
            node=args.node,
            smoke_passed=args.smoke_passed,
            smoke_detail=args.smoke_detail,
        )
    except domestic_gpu.DomesticProbeError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return 2

    if not args.no_record:
        data_dir = Path(args.data_dir)
        if not data_dir.is_absolute():
            data_dir = REPO_ROOT / data_dir
        domestic_gpu.record_probe(result, data_dir)
        result["recorded"] = str(data_dir / "profiling.db")

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["status"] in ("ready", "not_found") else 3


if __name__ == "__main__":
    sys.exit(main())
