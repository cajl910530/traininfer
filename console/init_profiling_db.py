#!/usr/bin/env python3
"""Create (and optionally demo-seed) the authoritative profiling database.

Historical behaviour — **removed on purpose**: this script used to insert random
revenue / GPU-utilisation / engine-comparison / training-job rows into
``console/data/profiling.db`` unconditionally, and the console rendered them as
if they were measurements.

New behaviour:

* ``python init_profiling_db.py``              → create schema only (no rows).
* ``python init_profiling_db.py --status``     → print row counts per ``source``.
* ``python init_profiling_db.py --demo``       → insert rows labelled ``source='demo'``.
* ``python init_profiling_db.py --purge-demo`` → delete all demo rows.

The database path follows ``TRAININFER_DATA_DIR`` (the console ``--data``
directory); ``--data-dir`` overrides it.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import profiling_store  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", help="override TRAININFER_DATA_DIR")
    parser.add_argument("--demo", action="store_true", help="insert demo rows (source='demo')")
    parser.add_argument("--purge-demo", action="store_true", help="delete all demo rows")
    parser.add_argument("--status", action="store_true", help="print row counts per source")
    parser.add_argument("--days", type=int, default=30, help="demo revenue days (default 30)")
    args = parser.parse_args()

    db_path = (
        Path(args.data_dir) / "profiling.db"
        if args.data_dir
        else profiling_store.default_db_path()
    )
    profiling_store.ensure_schema(db_path)
    print(f"schema ready: {db_path}")

    if args.purge_demo:
        removed = profiling_store.purge_demo(db_path)
        print("purged demo rows:", json.dumps(removed, ensure_ascii=False))

    if args.demo:
        inserted = profiling_store.seed_demo(db_path, days=args.days)
        print(
            "inserted DEMO rows (source='demo', watermarked in the UI):",
            json.dumps(inserted, ensure_ascii=False),
        )

    if args.status or not (args.demo or args.purge_demo):
        print(
            "rows per source:",
            json.dumps(profiling_store.count_by_source(db_path), ensure_ascii=False),
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
