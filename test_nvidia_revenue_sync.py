#!/usr/bin/env python3
"""Tests for the NVIDIA revenue sync.

The point of these tests: no config, no mapping, or an empty upstream response
must never produce revenue numbers in ``revenue_data``.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))
sys.path.insert(0, str(ROOT / "scripts" / "collect"))

import daily_report  # noqa: E402
import nvidia_revenue_sync as sync  # noqa: E402
import profiling_store  # noqa: E402

MAPPING = {
    "date": "usage_date",
    "totalRevenue": "charge_amount",
    "requestsCount": "request_count",
    "currency": "CNY",
}


def write_config(tmp_path: Path, mapping=None, records=None) -> Path:
    export = tmp_path / "export.json"
    export.write_text(
        json.dumps({"data": records if records is not None else []}), encoding="utf-8"
    )
    config = tmp_path / "nvidia.json"
    config.write_text(
        json.dumps({"source": "nvidia", "file": str(export), "mapping": mapping or {}}),
        encoding="utf-8",
    )
    return config


def test_missing_config_is_an_error(tmp_path, monkeypatch):
    monkeypatch.delenv("TRAININFER_NVIDIA_CONFIG", raising=False)
    with pytest.raises(sync.SyncError):
        sync.load_config(None)


def test_mapping_without_required_fields_writes_nothing(tmp_path):
    db = tmp_path / "profiling.db"
    config = {
        "file": str(tmp_path / "missing.json"),
        "mapping": {"requestsCount": "request_count"},
    }
    with pytest.raises(sync.SyncError) as excinfo:
        sync.sync(config, db)
    assert "mapping" in str(excinfo.value)
    assert not db.exists() or not profiling_store.read_revenue_series(db)


def test_empty_upstream_response_is_an_error(tmp_path):
    export = tmp_path / "empty.json"
    export.write_text(json.dumps({"data": []}), encoding="utf-8")
    config = {"file": str(export), "mapping": MAPPING}
    with pytest.raises(sync.SyncError):
        sync.sync(config, tmp_path / "profiling.db")


def test_records_without_date_are_skipped(tmp_path):
    rows, skipped = sync.map_records(
        [{"charge_amount": 12.0}, {"usage_date": "2026-12-13", "charge_amount": 9.5}],
        MAPPING,
    )
    assert len(rows) == 1
    assert rows[0]["date"] == "2026-12-13"
    assert skipped == ["record[0]:usage_date"]


def test_optional_fields_stay_none(tmp_path):
    rows, _ = sync.map_records(
        [{"usage_date": "2026-12-13", "charge_amount": 9.5}], MAPPING
    )
    # 行以 revenue_data 列名落库，缺失的可选字段保持 NULL
    assert rows[0]["requests_count"] is None
    assert rows[0]["inference_revenue"] is None
    assert rows[0]["total_cost"] is None


def test_successful_sync_feeds_daily_report(tmp_path):
    db = tmp_path / "profiling.db"
    config = {
        "file": str(tmp_path / "export.json"),
        "mapping": MAPPING,
        "currency": "CNY",
    }
    (tmp_path / "export.json").write_text(
        json.dumps(
            {
                "data": [
                    {
                        "usage_date": "2026-12-13",
                        "charge_amount": 1234.5,
                        "request_count": 98765,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    result = sync.sync(config, db)
    assert result["status"] == "ok"
    assert result["written"] == 1

    revenue = daily_report.read_measured_revenue(db, "2026-12-13")
    assert revenue["status"] == "ok"
    assert revenue["value"] == pytest.approx(1234.5)
    assert revenue["requestsCount"] == 98765


def test_sync_is_idempotent_per_day(tmp_path):
    db = tmp_path / "profiling.db"
    (tmp_path / "export.json").write_text(
        json.dumps({"data": [{"usage_date": "2026-12-13", "charge_amount": 10.0}]}),
        encoding="utf-8",
    )
    config = {"file": str(tmp_path / "export.json"), "mapping": MAPPING}
    sync.sync(config, db)
    sync.sync(config, db)
    rows = [
        row
        for row in profiling_store.read_revenue_series(db)
        if row["date"] == "2026-12-13"
    ]
    assert len(rows) == 1


def test_cli_reports_failure_without_config(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("TRAININFER_NVIDIA_CONFIG", raising=False)
    code = sync.main([])
    out = capsys.readouterr().out
    assert code == 1
    assert json.loads(out)["status"] == "failed"


def test_cli_writes_rows(tmp_path):
    db = tmp_path / "profiling.db"
    config_path = write_config(
        tmp_path,
        mapping=MAPPING,
        records=[{"usage_date": "2026-12-12", "charge_amount": 55.0}],
    )
    code = sync.main(["--config", str(config_path), "--db", str(db)])
    assert code == 0
    assert daily_report.read_measured_revenue(db, "2026-12-12")["value"] == pytest.approx(55.0)
