#!/usr/bin/env python
"""Seed DEMO device profiles (source='demo').

These numbers are illustrative only — they were never measured.  Every row is
written with ``source='demo'`` so that:

* the UI watermarks them,
* ``DeviceProfiler.recommend_capacity`` refuses to use them for auto-selection.

Run with ``--demo``; without the flag the script refuses to write anything.
The database path follows ``TRAININFER_DATA_DIR`` unless ``--data-dir`` is given.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import device_profiling  # noqa: E402
import profiling_store  # noqa: E402

DEMO_PROFILES = [
    {
        "profile_id": "demo-nvidia-rtx-pro-6000",
        "device_model": "DEMO NVIDIA RTX PRO 6000",
        "vendor": "NVIDIA",
        "vram_gb": 96.0,
        "compute_capability": "Blackwell",
        "peak_rps": 150.0,
        "qualified_rps": 120.0,
        "latency_p50_ms": 45.0,
        "latency_p99_ms": 120.0,
        "power_watts": 300.0,
    },
    {
        "profile_id": "demo-nvidia-a100-80gb",
        "device_model": "DEMO NVIDIA A100 80GB",
        "vendor": "NVIDIA",
        "vram_gb": 80.0,
        "compute_capability": "Ampere",
        "peak_rps": 100.0,
        "qualified_rps": 85.0,
        "latency_p50_ms": 55.0,
        "latency_p99_ms": 140.0,
        "power_watts": 400.0,
    },
    {
        "profile_id": "demo-hygon-dcu-z100",
        "device_model": "DEMO Hygon DCU Z100 (未实测)",
        "vendor": "Hygon",
        "vram_gb": 32.0,
        "compute_capability": "DCU",
        "peak_rps": 60.0,
        "qualified_rps": 45.0,
        "latency_p50_ms": 80.0,
        "latency_p99_ms": 200.0,
        "power_watts": 250.0,
    },
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true", help="确认写入演示画像")
    parser.add_argument("--data-dir", help="override TRAININFER_DATA_DIR")
    args = parser.parse_args()

    if not args.demo:
        print("拒绝写入：这些画像是演示数据，未经过实测。确认请加 --demo。")
        return 1

    db_path = (
        Path(args.data_dir) / "profiling.db"
        if args.data_dir
        else profiling_store.default_db_path()
    )
    profiler = device_profiling.get_device_profiler(db_path)

    for profile in DEMO_PROFILES:
        profiler.register_device_profile(
            benchmark_data={"note": "demo seed, not measured"},
            source="demo",
            **profile,
        )

    print(f"✓ 已写入 {len(DEMO_PROFILES)} 条演示画像 (source='demo') → {db_path}")
    for profile in profiler.list_device_profiles():
        print(
            f"  - {profile['device_model']} ({profile['vendor']}) "
            f"source={profile.get('source')}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
