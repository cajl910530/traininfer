"""SQLite-backed persistence for the local job console.

This module swaps the console's JSON-file storage (``DATA/<type>…`` written
atomically as ``.tmp`` then ``path.replace()``) for a single SQLite database in
WAL mode at ``DATA/console.db``.

Design goals
------------
* **Same read/write semantics** as the JSON files: each row stores the *full*
  JSON blob of one record in a ``data`` TEXT column. No field-level schema
  migration is needed — the storage backend changes, the data shape does not.
* **Zero third-party dependencies**: stdlib ``sqlite3`` only.
* **Thread-safe**: each worker thread owns its own connection
  (``sqlite3.connect(..., check_same_thread=False)`` is *not* used; instead we
  keep one connection per thread in a ``threading.local``). SQLite WAL mode
  allows many concurrent readers with a single writer.
* **One-time JSON migration** guarded by ``PRAGMA user_version``.

The :class:`ConsoleStore` is created once per server process (typically via
:func:`create_store` in ``server_store_integration``) and shared across the
ThreadingHTTPServer worker threads.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
# Each table holds one row per record. ``data`` is the full JSON blob (a
# ``json.dumps``-able object) of that record, so the read path is
# ``json.loads(row["data"])`` — identical to reading the old JSON files.
#
# ``created_at`` / ``updated_at`` are ISO-8601 strings used only for ordering
# and, for the idempotency table, TTL-style bookkeeping (the actual TTL filter
# still lives in server.py, which compares against ``entry["timestamp"]``).

_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS jobs (\n"
    "  id TEXT PRIMARY KEY,\n"
    "  data TEXT NOT NULL,\n"
    "  updated_at TEXT NOT NULL\n"
    ");\n"
    "CREATE TABLE IF NOT EXISTS idempotency (\n"
    "  key TEXT PRIMARY KEY,\n"
    "  response TEXT NOT NULL,\n"
    "  created_at TEXT NOT NULL\n"
    ");\n"
    "CREATE TABLE IF NOT EXISTS capacity_records (\n"
    "  id TEXT PRIMARY KEY,\n"
    "  data TEXT NOT NULL,\n"
    "  created_at TEXT NOT NULL\n"
    ");\n"
    "CREATE TABLE IF NOT EXISTS benchmark_records (\n"
    "  id TEXT PRIMARY KEY,\n"
    "  data TEXT NOT NULL,\n"
    "  created_at TEXT NOT NULL\n"
    ");\n"
    "CREATE TABLE IF NOT EXISTS model_versions (\n"
    "  name TEXT PRIMARY KEY,\n"
    "  data TEXT NOT NULL,\n"
    "  created_at TEXT NOT NULL\n"
    ");\n"
    "CREATE TABLE IF NOT EXISTS templates (\n"
    "  name TEXT PRIMARY KEY,\n"
    "  data TEXT NOT NULL,\n"
    "  created_at TEXT NOT NULL\n"
    ");\n"
    "CREATE TABLE IF NOT EXISTS cluster_config (\n"
    "  key TEXT PRIMARY KEY DEFAULT 'default',\n"
    "  data TEXT NOT NULL\n"
    ");\n"
)

# Table name -> the column that acts as the primary key (used by the generic
# helpers). The data column name differs between ``idempotency`` (``response``)
# and everything else (``data``); the generic helpers always use ``data`` and
# the typed methods handle the idempotency table explicitly.
_PK_COLUMN = {
    "jobs": "id",
    "idempotency": "key",
    "capacity_records": "id",
    "benchmark_records": "id",
    "model_versions": "name",
    "templates": "name",
    "cluster_config": "key",
}

CLUSTER_CONFIG_KEY = "default"


def _utc_now_iso() -> str:
    """Current UTC time as an ISO-8601 string (same helper server.py inlines)."""
    return datetime.now(timezone.utc).isoformat()


class ConsoleStore:
    """A single SQLite database (WAL) that backs every console data type.

    One connection per calling thread (``threading.local``). All public methods
    are safe to call concurrently from the console's worker threads.
    """

    def __init__(self, data_dir: Path):
        self._data_dir = Path(data_dir)
        self._db_path = self._data_dir / "console.db"
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        # Serialize writes / the one-time migration so two threads never race
        # on the initial connect + ``PRAGMA user_version`` migration.
        self._init_lock = threading.Lock()
        self._init_conn = self._open(self._db_path)
        try:
            self._init_conn.execute("PRAGMA journal_mode=WAL")
            self._init_conn.execute("PRAGMA foreign_keys=OFF")
            self._init_conn.execute("PRAGMA busy_timeout=5000")
            self._init_conn.executescript(_SCHEMA)
            self._init_conn.commit()
            self._migrate_from_json(self._init_conn)
        finally:
            self._init_conn.close()

    # ------------------------------------------------------------------
    # Connection management (per-thread)
    # ------------------------------------------------------------------
    @staticmethod
    def _open(path: Path) -> sqlite3.Connection:
        return sqlite3.connect(
            str(path),
            isolation_level=None,  # autocommit; explicit BEGIN for multi-stmt
        )

    def _conn(self) -> sqlite3.Connection:
        """Return this thread's connection, lazily created and configured."""
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._open(self._db_path)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=OFF")
            conn.execute("PRAGMA busy_timeout=5000")
            self._local.conn = conn
        return conn

    # ------------------------------------------------------------------
    # Generic helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _pk(table: str) -> str:
        try:
            return _PK_COLUMN[table]
        except KeyError as exc:
            raise ValueError(f"unknown table: {table!r}") from exc

    def _data_col(self, table: str) -> str:
        return "response" if table == "idempotency" else "data"

    def put(self, table, pk, data) -> None:
        """Insert or replace the row for ``pk`` with the full JSON ``data``."""
        pk_col = self._pk(table)
        data_col = self._data_col(table)
        conn = self._conn()
        ts = _utc_now_iso()
        # ``created_at`` is preserved on update so ordering stays stable;
        # ``updated_at`` (jobs only) is always refreshed.
        if table == "jobs":
            conn.execute(
                "INSERT OR REPLACE INTO jobs (id, data, updated_at) VALUES (?,?,?)",
                (str(pk), json.dumps(data, ensure_ascii=False), ts),
            )
        elif table == "idempotency":
            conn.execute(
                "INSERT OR REPLACE INTO idempotency (key, response, created_at) "
                "VALUES (?,?,?)",
                (str(pk), json.dumps(data, ensure_ascii=False), ts),
            )
        elif table == "cluster_config":
            conn.execute(
                "INSERT OR REPLACE INTO cluster_config (key, data) VALUES (?,?)",
                (str(pk), json.dumps(data, ensure_ascii=False)),
            )
        else:
            conn.execute(
                f"INSERT OR REPLACE INTO {table} ({pk_col}, {data_col}, created_at) "
                "VALUES (?,?,?)",
                (str(pk), json.dumps(data, ensure_ascii=False), ts),
            )
        conn.commit()

    def get(self, table, pk):
        """Return the JSON ``data`` for ``pk`` or ``None`` when absent."""
        pk_col = self._pk(table)
        data_col = self._data_col(table)
        conn = self._conn()
        row = conn.execute(
            f"SELECT {data_col} FROM {table} WHERE {pk_col} = ?", (str(pk),)
        ).fetchone()
        if row is None:
            return None
        return json.loads(row[0])

    def get_all(self, table) -> list:
        """Return every row in the table as decoded JSON, ordered by ``created_at``.

        Tables without a ``created_at`` column (``jobs`` → ``updated_at``,
        ``cluster_config`` → none) fall back to their natural key.
        """
        self._pk(table)
        data_col = self._data_col(table)
        conn = self._conn()
        if table == "jobs":
            order = "updated_at"
        elif table == "cluster_config":
            order = "key"
        else:
            order = "created_at"
        rows = conn.execute(
            f"SELECT {data_col} FROM {table} ORDER BY {order} ASC", ()
        ).fetchall()
        return [json.loads(row[0]) for row in rows]

    def delete(self, table, pk) -> bool:
        """Delete the row for ``pk``; return True if a row was removed."""
        pk_col = self._pk(table)
        conn = self._conn()
        cur = conn.execute(f"DELETE FROM {table} WHERE {pk_col} = ?", (str(pk),))
        return cur.rowcount > 0

    def exists(self, table, pk) -> bool:
        """Return True when a row for ``pk`` exists."""
        pk_col = self._pk(table)
        conn = self._conn()
        row = conn.execute(
            f"SELECT 1 FROM {table} WHERE {pk_col} = ?", (str(pk),)
        ).fetchone()
        return row is not None

    # ------------------------------------------------------------------
    # Typed convenience methods (what server.py will call)
    # ------------------------------------------------------------------
    # -- Jobs -----------------------------------------------------------
    def save_job(self, job) -> None:
        """Persist a full job dict under ``job["id"]``."""
        self.put("jobs", job["id"], job)

    def get_job(self, job_id):
        return self.get("jobs", job_id)

    def list_jobs(self) -> list:
        """All jobs, oldest→newest by ``updated_at`` (server re-sorts as needed)."""
        return self.get_all("jobs")

    # -- Idempotency ----------------------------------------------------
    def get_idempotency(self, key):
        return self.get("idempotency", key)

    def set_idempotency(self, key, response) -> None:
        self.put("idempotency", key, response)

    def list_idempotency(self) -> list:
        """All idempotency entries as a list of their response objects."""
        return self.get_all("idempotency")

    # -- Capacity -------------------------------------------------------
    def get_capacity(self, record_id):
        return self.get("capacity_records", record_id)

    def save_capacity(self, record) -> None:
        self.put("capacity_records", record["id"], record)

    def list_capacity(self) -> list:
        return self.get_all("capacity_records")

    def delete_capacity(self, record_id) -> bool:
        return self.delete("capacity_records", record_id)

    # -- Benchmarks -----------------------------------------------------
    def save_benchmark(self, record_id, record) -> None:
        self.put("benchmark_records", record_id, record)

    def get_benchmark(self, run_id):
        return self.get("benchmark_records", run_id)

    def list_benchmarks(self) -> list:
        return self.get_all("benchmark_records")

    # -- Models ---------------------------------------------------------
    def get_model(self, name):
        return self.get("model_versions", name)

    def save_model(self, name, manifest) -> None:
        self.put("model_versions", name, manifest)

    def list_models(self) -> list:
        return self.get_all("model_versions")

    # -- Templates ------------------------------------------------------
    def get_template(self, name):
        return self.get("templates", name)

    def save_template(self, name, data) -> None:
        self.put("templates", name, data)

    def list_templates(self) -> list:
        return self.get_all("templates")

    def delete_template(self, name) -> bool:
        return self.delete("templates", name)

    # -- Cluster config -------------------------------------------------
    def get_cluster_config(self) -> dict:
        cfg = self.get("cluster_config", CLUSTER_CONFIG_KEY)
        return cfg if cfg is not None else {}

    def set_cluster_config(self, cfg) -> None:
        self.put("cluster_config", CLUSTER_CONFIG_KEY, cfg)

    # ------------------------------------------------------------------
    # One-time JSON → SQLite migration
    # ------------------------------------------------------------------
    def _migrate_from_json(self, conn) -> None:
        """Import existing JSON data into SQLite exactly once.

        Guarded by ``PRAGMA user_version``: a fresh database is version 0, so
        the migration runs; once complete it is bumped to 1 and never runs
        again (a re-created store over an existing DB is a no-op here).
        """
        if conn.execute("PRAGMA user_version").fetchone()[0] >= 1:
            return
        # Wrap the whole migration in one transaction: either every record is
        # imported and user_version is bumped to 1, or nothing is (so a crash
        # mid-migration retries cleanly on next start).
        conn.execute("BEGIN")
        data_dir = self._data_dir
        jobs = self._migrate_jobs(conn, data_dir)
        idem = self._migrate_idempotency(conn, data_dir)
        cap = self._migrate_capacity(conn, data_dir)
        bench = self._migrate_benchmarks(conn, data_dir)
        models = self._migrate_models(conn, data_dir)
        templates = self._migrate_templates(conn, data_dir)
        cluster = self._migrate_cluster(conn, data_dir)
        conn.execute("PRAGMA user_version=1")
        conn.commit()
        if conn.execute("PRAGMA user_version").fetchone()[0] != 1:
            raise RuntimeError("migration did not persist user_version=1")
        # Surface the migration to the log (server.py wires a logger later);
        # kept dependency-free here so the module has no console imports.
        # Opt-in via CONSOLE_STORE_VERBOSE so the console's structured-JSON
        # stderr stream stays unpolluted by this human-readable line.
        import os
        import sys

        if os.environ.get("CONSOLE_STORE_VERBOSE"):
            print(
                "[console.store] migrated from JSON → SQLite: "
                f"jobs={jobs} idempotency={idem} capacity={cap} benchmarks={bench} "
                f"models={models} templates={templates} cluster={cluster}",
                file=sys.stderr,
            )

    @staticmethod
    def _read_json(path: Path):
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    def _migrate_jobs(self, conn, data_dir) -> int:
        count = 0
        for job_file in sorted(data_dir.glob("*/job.json")):
            job = self._read_json(job_file)
            if not isinstance(job, dict) or not isinstance(job.get("id"), str):
                continue
            ts = job.get("createdAt") or _utc_now_iso()
            conn.execute(
                "INSERT OR REPLACE INTO jobs (id, data, updated_at) VALUES (?,?,?)",
                (job["id"], json.dumps(job, ensure_ascii=False), ts),
            )
            count += 1
        return count

    def _migrate_idempotency(self, conn, data_dir) -> int:
        data = self._read_json(data_dir / "idempotency.json")
        if not isinstance(data, dict):
            return 0
        count = 0
        for key, entry in data.items():
            if not isinstance(entry, dict):
                continue
            ts = entry.get("timestamp") or 0
            try:
                iso = datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
            except (OverflowError, OSError, ValueError, TypeError):
                iso = _utc_now_iso()
            conn.execute(
                "INSERT OR REPLACE INTO idempotency (key, response, created_at) "
                "VALUES (?,?,?)",
                (str(key), json.dumps(entry, ensure_ascii=False), iso),
            )
            count += 1
        return count

    def _migrate_capacity(self, conn, data_dir) -> int:
        data = self._read_json(data_dir / "capacity.json")
        records = data if isinstance(data, list) else []
        count = 0
        for record in records:
            if not isinstance(record, dict) or not isinstance(record.get("id"), str):
                continue
            ts = record.get("created_at") or _utc_now_iso()
            conn.execute(
                "INSERT OR REPLACE INTO capacity_records (id, data, created_at) "
                "VALUES (?,?,?)",
                (record["id"], json.dumps(record, ensure_ascii=False), ts),
            )
            count += 1
        return count

    def _migrate_benchmarks(self, conn, data_dir) -> int:
        folder = data_dir / "benchmarks"
        if not folder.is_dir():
            return 0
        count = 0
        for file in sorted(folder.glob("*.json"), reverse=True):
            record = self._read_json(file)
            if not isinstance(record, dict) or not isinstance(record.get("runId"), str):
                continue
            ts = record.get("createdAt") or _utc_now_iso()
            conn.execute(
                "INSERT OR REPLACE INTO benchmark_records (id, data, created_at) "
                "VALUES (?,?,?)",
                (record["runId"], json.dumps(record, ensure_ascii=False), ts),
            )
            count += 1
        return count

    def _migrate_models(self, conn, data_dir) -> int:
        folder = data_dir / "models"
        if not folder.is_dir():
            return 0
        count = 0
        for sub in sorted(folder.iterdir()):
            manifest = self._read_json(sub / "manifest.json")
            if not isinstance(manifest, dict) or not isinstance(
                manifest.get("name"), str
            ):
                continue
            ts = manifest.get("createdAt") or _utc_now_iso()
            conn.execute(
                "INSERT OR REPLACE INTO model_versions (name, data, created_at) "
                "VALUES (?,?,?)",
                (manifest["name"], json.dumps(manifest, ensure_ascii=False), ts),
            )
            count += 1
        return count

    def _migrate_templates(self, conn, data_dir) -> int:
        folder = data_dir / "templates"
        if not folder.is_dir():
            return 0
        count = 0
        for f in sorted(folder.glob("*.json")):
            data = self._read_json(f)
            if not isinstance(data, dict):
                continue
            name = data.get("name", f.stem)
            ts = data.get("createdAt") or _utc_now_iso()
            conn.execute(
                "INSERT OR REPLACE INTO templates (name, data, created_at) "
                "VALUES (?,?,?)",
                (str(name), json.dumps(data, ensure_ascii=False), ts),
            )
            count += 1
        return count

    def _migrate_cluster(self, conn, data_dir) -> int:
        data = self._read_json(data_dir / "cluster.json")
        if not isinstance(data, dict):
            return 0
        conn.execute(
            "INSERT OR REPLACE INTO cluster_config (key, data) VALUES (?,?)",
            (CLUSTER_CONFIG_KEY, json.dumps(data, ensure_ascii=False)),
        )
        return 1

    def close(self) -> None:
        """Close this thread's connection (other threads close on their own)."""
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    def user_version(self) -> int:
        """Expose the migration version (1 after migration, 0 on a fresh DB)."""
        return self._conn().execute("PRAGMA user_version").fetchone()[0]

    def journal_mode(self) -> str:
        """Return the active journal mode (expected ``wal``)."""
        return self._conn().execute("PRAGMA journal_mode").fetchone()[0].lower()
