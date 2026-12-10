"""Unit tests for console/store.py — the SQLite-backed ConsoleStore.

Covers: per-table put/get roundtrips, the one-time JSON → SQLite migration
(data + idempotency + not-deleting source files), WAL mode, thread safety,
delete/exists, and the empty (fresh-install) case.

Run:  python -m pytest tests/unit/test_store.py -v
"""

from __future__ import annotations

import json
import sys
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CONSOLE = ROOT / "console"
if str(CONSOLE) not in sys.path:
    sys.path.insert(0, str(CONSOLE))

from server_store_integration import create_store  # noqa: E402
from store import ConsoleStore  # noqa: E402

JOB_ID = "a" * 32
RUN_ID = "b" * 32
CAP_ID = "0123456789ab"


@pytest.fixture
def data_dir(tmp_path) -> Path:
    return tmp_path / "console"


@pytest.fixture
def store(data_dir) -> ConsoleStore:
    return ConsoleStore(data_dir)


# ---------------------------------------------------------------------------
# WAL mode
# ---------------------------------------------------------------------------
def test_wal_mode_active(store, data_dir):
    assert store.journal_mode() == "wal"
    # The DB file itself exists; WAL/SHM sidecars appear once there is traffic.
    assert (data_dir / "console.db").exists()


def test_factory_creates_wal_store(data_dir):
    s = create_store(data_dir)
    assert s.journal_mode() == "wal"
    assert s.user_version() == 1


# ---------------------------------------------------------------------------
# Empty / fresh install
# ---------------------------------------------------------------------------
def test_fresh_store_empty_and_versioned(store):
    assert store.user_version() == 1
    assert store.list_jobs() == []
    assert store.list_idempotency() == []
    assert store.list_capacity() == []
    assert store.list_benchmarks() == []
    assert store.list_models() == []
    assert store.list_templates() == []
    assert store.get_cluster_config() == {}
    assert store.get_job("nonexistent") is None
    assert store.get_capacity("nonexistent") is None


# ---------------------------------------------------------------------------
# put/get roundtrips per table
# ---------------------------------------------------------------------------
def test_job_roundtrip(store):
    job = {
        "id": JOB_ID,
        "name": "demo",
        "steps": 3,
        "status": "已提交",
        "createdAt": "2026-01-01T00:00:00+00:00",
    }
    store.save_job(job)
    assert store.get_job(JOB_ID) == job
    assert [j["id"] for j in store.list_jobs()] == [JOB_ID]
    # Overwrite replaces (same id), does not duplicate.
    job["status"] = "完成"
    store.save_job(job)
    assert store.get_job(JOB_ID)["status"] == "完成"
    assert len(store.list_jobs()) == 1


def test_idempotency_roundtrip(store):
    entry = {"status": 202, "body": {"id": JOB_ID}, "timestamp": 1700000000}
    store.set_idempotency("key-1", entry)
    assert store.get_idempotency("key-1") == entry
    assert len(store.list_idempotency()) == 1
    assert store.get_idempotency("missing") is None


def test_capacity_roundtrip(store):
    record = {
        "id": CAP_ID,
        "model_version": "m",
        "device": "cuda",
        "created_at": "2026-01-01T00:00:00+00:00",
        "qualified_rps": 12.5,
    }
    store.save_capacity(record)
    assert store.get_capacity(CAP_ID) == record
    assert [r["id"] for r in store.list_capacity()] == [CAP_ID]


def test_benchmark_roundtrip(store):
    record = {
        "runId": RUN_ID,
        "createdAt": "2026-01-01T00:00:00+00:00",
        "model": "x",
        "result": {"requests": 10, "succeeded": 9},
    }
    store.save_benchmark(RUN_ID, record)
    assert store.get_benchmark(RUN_ID) == record
    assert [r["runId"] for r in store.list_benchmarks()] == [RUN_ID]


def test_model_roundtrip(store):
    manifest = {
        "name": "my-model",
        "createdAt": "2026-01-01T00:00:00+00:00",
        "versions": [{"version": "v1", "revision": "r1", "status": "candidate"}],
    }
    store.save_model("my-model", manifest)
    assert store.get_model("my-model") == manifest
    assert [m["name"] for m in store.list_models()] == ["my-model"]


def test_template_roundtrip(store):
    data = {"name": "my-tmpl", "description": "d", "builtin": False, "body": {"a": 1}}
    store.save_template("my-tmpl", data)
    assert store.get_template("my-tmpl") == data
    assert [t["name"] for t in store.list_templates()] == ["my-tmpl"]


def test_cluster_config_roundtrip(store):
    cfg = {"context": "ctx", "namespace": "ns", "kubeconfig": None}
    store.set_cluster_config(cfg)
    assert store.get_cluster_config() == cfg


# ---------------------------------------------------------------------------
# delete / exists
# ---------------------------------------------------------------------------
def test_delete_capacity(store):
    store.save_capacity({"id": CAP_ID, "created_at": "2026-01-01T00:00:00+00:00"})
    assert store.delete_capacity(CAP_ID) is True
    assert store.get_capacity(CAP_ID) is None
    # Second delete finds nothing.
    assert store.delete_capacity(CAP_ID) is False


def test_delete_template(store):
    store.save_template("t", {"name": "t"})
    assert store.delete_template("t") is True
    assert store.get_template("t") is None
    assert store.delete_template("t") is False


def test_exists(store):
    assert store.exists("jobs", JOB_ID) is False
    store.save_job({"id": JOB_ID, "createdAt": "2026-01-01T00:00:00+00:00"})
    assert store.exists("jobs", JOB_ID) is True
    assert store.exists("jobs", "c" * 32) is False


def test_generic_delete_missing(store):
    assert store.delete("templates", "never-existed") is False


def test_generic_put_get_delete(store):
    store.put("model_versions", "m1", {"name": "m1", "versions": []})
    assert store.get("model_versions", "m1") == {"name": "m1", "versions": []}
    assert store.delete("model_versions", "m1") is True
    assert store.get("model_versions", "m1") is None


# ---------------------------------------------------------------------------
# Migration from JSON files
# ---------------------------------------------------------------------------
def _seed_all_json(data_dir: Path):
    """Populate a fresh data dir with the same layout the old JSON server used."""
    job_folder = data_dir / JOB_ID
    job_folder.mkdir(parents=True)
    (job_folder / "job.json").write_text(
        json.dumps(
            {
                "id": JOB_ID,
                "name": "migrated",
                "createdAt": "2026-01-01T00:00:00+00:00",
                "status": "完成",
            }
        ),
        encoding="utf-8",
    )
    (data_dir / "idempotency.json").write_text(
        json.dumps(
            {"k1": {"status": 202, "body": {"id": JOB_ID}, "timestamp": 1700000000}}
        ),
        encoding="utf-8",
    )
    (data_dir / "capacity.json").write_text(
        json.dumps(
            [
                {
                    "id": CAP_ID,
                    "model_version": "m",
                    "device": "cuda",
                    "created_at": "2026-01-01T00:00:00+00:00",
                }
            ]
        ),
        encoding="utf-8",
    )
    bench = data_dir / "benchmarks"
    bench.mkdir(parents=True)
    (bench / ("20260101T000000-" + RUN_ID + ".json")).write_text(
        json.dumps(
            {
                "runId": RUN_ID,
                "createdAt": "2026-01-01T00:00:00+00:00",
                "model": "x",
                "result": {"requests": 10},
            }
        ),
        encoding="utf-8",
    )
    model_dir = data_dir / "models" / "my-model"
    model_dir.mkdir(parents=True)
    (model_dir / "manifest.json").write_text(
        json.dumps(
            {
                "name": "my-model",
                "createdAt": "2026-01-01T00:00:00+00:00",
                "versions": [{"version": "v1", "revision": "r1"}],
            }
        ),
        encoding="utf-8",
    )
    tmpl = data_dir / "templates"
    tmpl.mkdir(parents=True)
    (tmpl / "my-tmpl.json").write_text(
        json.dumps({"name": "my-tmpl", "description": "d", "body": {"a": 1}}),
        encoding="utf-8",
    )
    (data_dir / "cluster.json").write_text(
        json.dumps({"context": "ctx", "namespace": "ns"}), encoding="utf-8"
    )


def test_migration_imports_all_types(tmp_path):
    data_dir = tmp_path / "console"
    data_dir.mkdir(parents=True)
    _seed_all_json(data_dir)
    s = ConsoleStore(data_dir)
    assert s.user_version() == 1
    assert s.get_job(JOB_ID)["name"] == "migrated"
    assert s.get_idempotency("k1")["status"] == 202
    assert s.get_capacity(CAP_ID)["model_version"] == "m"
    assert s.get_benchmark(RUN_ID)["result"]["requests"] == 10
    assert s.get_model("my-model")["versions"][0]["version"] == "v1"
    assert s.get_template("my-tmpl")["description"] == "d"
    assert s.get_cluster_config() == {"context": "ctx", "namespace": "ns"}


def test_migration_idempotent_no_duplicates(tmp_path):
    data_dir = tmp_path / "console"
    data_dir.mkdir(parents=True)
    _seed_all_json(data_dir)
    ConsoleStore(data_dir)
    # Re-opening the same dir must NOT re-import (guarded by user_version).
    s2 = ConsoleStore(data_dir)
    assert len(s2.list_jobs()) == 1
    assert len(s2.list_idempotency()) == 1
    assert len(s2.list_capacity()) == 1
    assert len(s2.list_benchmarks()) == 1
    assert len(s2.list_models()) == 1
    assert len(s2.list_templates()) == 1


def test_migration_does_not_delete_json_files(tmp_path):
    data_dir = tmp_path / "console"
    data_dir.mkdir(parents=True)
    _seed_all_json(data_dir)
    ConsoleStore(data_dir)
    # Rollback safety: every source file must still be present after migration.
    assert (data_dir / JOB_ID / "job.json").exists()
    assert (data_dir / "idempotency.json").exists()
    assert (data_dir / "capacity.json").exists()
    assert (data_dir / "cluster.json").exists()
    assert (data_dir / "models" / "my-model" / "manifest.json").exists()
    assert (data_dir / "templates" / "my-tmpl.json").exists()
    assert list((data_dir / "benchmarks").glob("*.json"))


def test_fresh_install_no_json_still_versioned(tmp_path):
    data_dir = tmp_path / "console"
    data_dir.mkdir(parents=True)
    s = ConsoleStore(data_dir)
    assert s.user_version() == 1
    assert s.list_jobs() == []


def test_migration_skips_malformed_json(tmp_path):
    data_dir = tmp_path / "console"
    data_dir.mkdir(parents=True)
    # A corrupt job.json must be skipped without failing the store.
    bad_job = data_dir / ("f" * 32)
    bad_job.mkdir(parents=True)
    (bad_job / "job.json").write_text("{not valid json", encoding="utf-8")
    # One good job that must still be imported.
    good_job = data_dir / JOB_ID
    good_job.mkdir(parents=True)
    (good_job / "job.json").write_text(
        json.dumps(
            {"id": JOB_ID, "name": "ok", "createdAt": "2026-01-01T00:00:00+00:00"}
        ),
        encoding="utf-8",
    )
    (data_dir / "capacity.json").write_text("not a list", encoding="utf-8")
    s = ConsoleStore(data_dir)
    assert s.user_version() == 1
    assert [j["id"] for j in s.list_jobs()] == [JOB_ID]
    assert s.list_capacity() == []


# ---------------------------------------------------------------------------
# Thread safety
# ---------------------------------------------------------------------------
def test_concurrent_put_get_is_safe(store):
    n_threads = 8
    n_keys = 25

    def worker(t_index):
        for i in range(n_keys):
            key = f"job-{t_index}-{i:03d}"
            job = {
                "id": key,
                "name": f"t{t_index}",
                "n": i,
                "createdAt": "2026-01-01T00:00:00+00:00",
            }
            store.save_job(job)
            got = store.get_job(key)
            assert got == job

    errors = []
    threads = []
    for t in range(n_threads):
        th = threading.Thread(target=lambda t=t: _guarded(worker, t, errors))
        th.start()
        threads.append(th)
    for th in threads:
        th.join()
    assert not errors, errors
    # All distinct keys must be present (8 * 25 = 200).
    assert len(store.list_jobs()) == n_threads * n_keys


def _guarded(fn, t, errors):
    try:
        fn(t)
    except Exception as exc:  # noqa: BLE001 - collected for the assertion
        errors.append(exc)


def _guarded_noarg(fn, errors):
    try:
        fn()
    except Exception as exc:  # noqa: BLE001 - collected for the assertion
        errors.append(exc)


def test_concurrent_mixed_table_ops(store):
    """Several threads hammering different tables at once (WAL allows
    concurrent readers + a single writer without lock errors)."""
    errors = []

    def jobs():
        for i in range(30):
            store.save_job(
                {"id": f"j{i:03d}", "createdAt": "2026-01-01T00:00:00+00:00"}
            )
            store.get_job(f"j{i:03d}")

    def capacity():
        for i in range(30):
            store.save_capacity(
                {"id": f"cap{i:03d}", "created_at": "2026-01-01T00:00:00+00:00"}
            )
            store.list_capacity()

    def templates():
        for i in range(30):
            store.save_template(f"t{i:03d}", {"name": f"t{i:03d}"})
            store.get_template(f"t{i:03d}")

    threads = []
    for fn in (jobs, capacity, templates):
        th = threading.Thread(target=lambda f=fn: _guarded_noarg(f, errors))
        th.start()
        threads.append(th)
    for th in threads:
        th.join()
    assert not errors, errors
    assert len(store.list_jobs()) == 30
    assert len(store.list_capacity()) == 30
    assert len(store.list_templates()) == 30


def test_same_thread_reuses_connection(store):
    """Two calls from one thread must share a single connection (thread-local)."""
    c1 = store._conn()
    c2 = store._conn()
    assert c1 is c2


def test_different_threads_get_distinct_connections(store):
    """Each thread must own its own connection."""
    holder = {}

    def grab():
        holder["conn"] = store._conn()

    th = threading.Thread(target=grab)
    th.start()
    th.join()
    assert holder["conn"] is not store._conn()
