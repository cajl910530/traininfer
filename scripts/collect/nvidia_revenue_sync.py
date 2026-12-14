#!/usr/bin/env python3
"""Sync daily revenue / request volume from the NVIDIA billing system.

The console refuses to invent revenue: ``daily_report.read_measured_revenue``
only accepts rows whose ``source`` is ``measured``. This script is the only
allowed writer of those rows for the NVIDIA system.

It never guesses a payload shape. You must supply a mapping config, so a schema
change upstream fails loudly instead of silently writing wrong money.

Config (``--config`` or ``TRAININFER_NVIDIA_CONFIG``), JSON:

    {
      "source": "nvidia",
      "endpoint": "https://nvidia.example.internal/api/usage",
      "auth": {"header": "Authorization", "env": "NVIDIA_API_TOKEN"},
      "query": {"days": 7},
      "mapping": {
        "date": "usage_date",
        "totalRevenue": "charge_amount",
        "inferenceRevenue": "inference_amount",
        "trainingRevenue": "training_amount",
        "requestsCount": "request_count",
        "currency": "CNY"
      },
      "currency": "CNY"
    }

Or use a local export instead of an endpoint:

    {"source": "nvidia", "file": "/path/to/export.json", "mapping": {...}}

Exit codes: 0 = rows written, 1 = config/transport error, 2 = mapping incomplete
(nothing written).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "console"))

import profiling_store  # noqa: E402

REQUIRED_MAPPING = ("date", "totalRevenue")
OPTIONAL_MAPPING = (
    "inferenceRevenue",
    "trainingRevenue",
    "requestsCount",
    "totalCost",
    "gpuHours",
)

# config key -> revenue_data column
FIELD_COLUMNS = {
    "totalRevenue": "total_revenue",
    "inferenceRevenue": "inference_revenue",
    "trainingRevenue": "training_revenue",
    "requestsCount": "requests_count",
    "totalCost": "total_cost",
    "gpuHours": "gpu_hours",
}


class SyncError(RuntimeError):
    pass


def load_config(path: Optional[str]) -> Dict[str, Any]:
    raw = path or os.environ.get("TRAININFER_NVIDIA_CONFIG")
    if not raw:
        raise SyncError(
            "缺少 NVIDIA 接入配置：请用 --config 或 TRAININFER_NVIDIA_CONFIG 指定 JSON 配置"
        )
    config_path = Path(raw)
    if not config_path.exists():
        raise SyncError(f"配置文件不存在: {config_path}")
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise SyncError(f"配置读取失败: {exc}") from exc
    if not isinstance(config, dict):
        raise SyncError("配置必须是 JSON 对象")
    return config


def _records_from_endpoint(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    endpoint = config.get("endpoint")
    if not endpoint:
        raise SyncError("配置缺少 endpoint（或改用 file 导入导出文件）")
    headers = {"Accept": "application/json"}
    auth = config.get("auth") or {}
    if auth:
        env_name = auth.get("env")
        token = os.environ.get(env_name, "") if env_name else auth.get("value", "")
        if env_name and not token:
            raise SyncError(f"环境变量 {env_name} 未设置，无法访问 NVIDIA 系统")
        if token:
            headers[auth.get("header", "Authorization")] = token
    body = None
    query = config.get("query")
    if query:
        from urllib.parse import urlencode

        endpoint = f"{endpoint}?{urlencode(query)}"
    request = urllib.request.Request(endpoint, headers=headers, data=body)
    try:
        with urllib.request.urlopen(request, timeout=30) as resp:
            payload = json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        raise SyncError(f"NVIDIA 接口返回 {exc.code}: {exc.read()[:200]!r}") from exc
    except (urllib.error.URLError, ValueError) as exc:
        raise SyncError(f"NVIDIA 接口不可用: {exc}") from exc

    records = payload.get("data") or payload.get("records") if isinstance(payload, dict) else payload
    if not isinstance(records, list):
        raise SyncError("NVIDIA 接口返回结构不是记录数组，请在配置中明确 mapping")
    return records


def _records_from_file(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    raw_path = config.get("file")
    if not raw_path:
        raise SyncError("配置缺少 file")
    path = Path(raw_path)
    if not path.exists():
        raise SyncError(f"导出文件不存在: {path}")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        records = payload.get("data") or payload.get("records")
        if isinstance(records, list):
            return records
    raise SyncError("导出文件结构不是记录数组")


def map_records(
    records: List[Dict[str, Any]], mapping: Dict[str, str]
) -> tuple[List[Dict[str, Any]], List[str]]:
    """Map upstream fields to the console schema.

    Missing optional fields stay ``None``; missing required fields abort the sync
    so partial/wrong money is never written.
    """
    missing_required = [key for key in REQUIRED_MAPPING if not mapping.get(key)]
    if missing_required:
        return [], missing_required

    rows: List[Dict[str, Any]] = []
    skipped: List[str] = []
    for index, record in enumerate(records):
        date_value = record.get(mapping["date"])
        if not date_value:
            skipped.append(f"record[{index}]:{mapping['date']}")
            continue
        row: Dict[str, Any] = {
            "date": str(date_value)[:10],
            "source": "measured",
        }
        for key in REQUIRED_MAPPING[1:] + OPTIONAL_MAPPING:
            column = FIELD_COLUMNS[key]
            field = mapping.get(key)
            value = record.get(field) if field else None
            if value is None:
                row[column] = None
            elif key == "requestsCount":
                row[column] = int(value)
            else:
                row[column] = float(value)
        rows.append(row)
    return rows, skipped


def sync(config: Dict[str, Any], db_path: Optional[Path]) -> Dict[str, Any]:
    mapping = config.get("mapping") or {}
    missing = [key for key in REQUIRED_MAPPING if not mapping.get(key)]
    if missing:
        raise SyncError(f"mapping 缺少必填字段: {missing}（拒绝写入半可信收入数据）")

    records = (
        _records_from_endpoint(config)
        if config.get("endpoint")
        else _records_from_file(config)
    )
    if not records:
        raise SyncError("上游返回 0 条记录：可能是时间窗口不对，不做任何写入")

    rows, skipped = map_records(records, mapping)
    if not rows:
        raise SyncError("所有记录都缺日期字段，未写入任何数据")

    target = db_path or Path(os.environ.get("TRAININFER_DATA_DIR", "data")) / "profiling.db"
    for row in rows:
        profiling_store.record_revenue_day(row, target)

    return {
        "status": "ok",
        "written": len(rows),
        "skipped": skipped,
        "db": str(target),
        "currency": config.get("currency") or mapping.get("currency"),
        "dates": [row["date"] for row in rows],
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", help="NVIDIA 接入配置 JSON 路径")
    parser.add_argument("--db", help="profiling.db 路径（默认 TRAININFER_DATA_DIR/profiling.db）")
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)
        result = sync(config, Path(args.db) if args.db else None)
    except SyncError as exc:
        print(json.dumps({"status": "failed", "error": str(exc)}, ensure_ascii=False))
        return 2 if "mapping" in str(exc) else 1
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"status": "failed", "error": str(exc)}, ensure_ascii=False))
        return 1

    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
