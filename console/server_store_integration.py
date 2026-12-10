"""Integration guide: wiring ``ConsoleStore`` into ``server.py``.

This module is *not* imported by ``server.py`` yet. It documents, and provides
a factory for, the swap from JSON-file persistence to the SQLite-backed
:class:`~console.store.ConsoleStore`. A separate integration pass will apply the
mappings below to ``server.py`` itself.

Why this is safe to do incrementally
------------------------------------
Every ``ConsoleStore`` method returns *the same Python object* the old JSON
functions returned (``json.loads`` of the stored blob), so each call site can be
replaced one-for-one without touching the surrounding handler logic. The store
is created once at startup and shared across the ThreadingHTTPServer worker
threads (it is thread-safe: one SQLite connection per thread, WAL journal).

Creating the store
------------------
In ``server.py``'s ``__main__`` block (after ``DATA`` is bound from ``--data``)
call::

    from server_store_integration import create_store
    from store import ConsoleStore

    STORE = create_store(DATA)  # opens DATA/console.db, runs JSON migration

Then thread ``STORE`` through the handlers. ``server.py``'s handlers currently
are methods on ``ConsoleHandler``; the cleanest seam is a module-level ``STORE``
global (set in ``__main__``, exactly like ``DATA``) that the methods reference.
For tests that import ``server`` as a module (not via ``__main__``), set
``server.STORE`` in the fixture before exercising endpoints.
"""

from __future__ import annotations

from pathlib import Path

from store import ConsoleStore


def create_store(data_dir: Path) -> ConsoleStore:
    """Create a :class:`ConsoleStore` rooted at ``data_dir/console.db``.

    * Opens SQLite in WAL mode (foreign keys off, ``busy_timeout=5000``).
    * Creates all tables if absent.
    * Runs the one-time JSON → SQLite migration (guarded by
      ``PRAGMA user_version``); on a fresh ``data_dir`` it simply stamps
      ``user_version=1``.
    * Never deletes the source JSON files (rollback safety).

    Returns a ready-to-use, thread-safe store shared by all request threads.
    """
    return ConsoleStore(data_dir)


# ---------------------------------------------------------------------------
# INTEGRATION GUIDE — server.py call-site mapping
# ---------------------------------------------------------------------------
#
# Line references are to the current server.py (≈2980 lines). Each entry shows
# the existing JSON-based code and the exact ConsoleStore call that replaces it.
# `STORE` is the module-level ConsoleStore global described above.
#
# A. Job persistence
# ---------------------------------------------------------------------------
#   def save(job):                                   # server.py:79
#       path = DATA / job["id"] / "job.json"
#       pending = path.with_suffix(".tmp")
#       pending.write_text(json.dumps(job, ...)); pending.replace(path)
#   ->  STORE.save_job(job)
#       (server.py:254, 265, 272, 2456, 2324, 2397 call save(job))
#
#   /api/jobs listing  server.py:1840-1845
#       with LOCK:
#           jobs = [json.loads(f.read_text()) for f in DATA.glob("*/job.json")]
#       jobs.sort(key=lambda job: job["createdAt"], reverse=True)
#   ->  jobs = STORE.list_jobs()
#       jobs.sort(key=lambda job: job["createdAt"], reverse=True)   # unchanged
#
#   /api/jobs/<id> detail  server.py:1846-1855
#       folder = DATA / parts[3]
#       if (folder / "job.json").is_file():
#           job = json.loads((folder/"job.json").read_text())
#           job["resumeStep"] = resumable_step(job)
#           log = folder / "worker.log"
#           job["log"] = log.read_text(errors="replace") if log.is_file() else ""
#   ->  job = STORE.get_job(parts[3])
#       if job is not None:
#           job["resumeStep"] = resumable_step(job)
#           log = DATA / parts[3] / "worker.log"        # worker.log stays a file
#           job["log"] = log.read_text(...) if log.is_file() else ""
#       NOTE: the per-job checkpoint folder (DATA/<id>/checkpoints/) and
#       worker.log are NOT in SQLite; they remain on disk keyed by job id.
#
#   resume_job  server.py:2310-2328
#       folder = DATA / job_id; path = folder / "job.json"
#       if not path.is_file(): return 404
#       job = json.loads(path.read_text())
#   ->  job = STORE.get_job(job_id)
#       if job is None: return 404
#       (the (DATA / job["id"]).mkdir() at submit time, server.py:2455, is still
#        needed so the worker has a checkpoint dir on disk.)
#
# B. Idempotency  (server.py:216-240)
#   def load_idempotency():    ->  {e["key"]: e for e in STORE.list_idempotency() if TTL}
#       NOTE: store.list_idempotency() returns a LIST of the response dicts; the
#       old load_idempotency() returns a DICT keyed by key. Two options:
#         1) keep a small adapter:  entries = {}; for e in STORE.list_idempotency():
#              entries[<key>] = e  — but the store only stores the response, not
#              the key. So the idempotency table should store the *entry* and the
#              key is the primary key. Cleanest: add get/list that expose (key, entry).
#       Recommendation for the integrator: change the idempotency row to store
#       {"key": key, **entry} OR add ConsoleStore.list_idempotency_pairs().
#       With the current store, use:
#           STORE.get_idempotency(idem_key)   # -> entry dict or None
#           STORE.set_idempotency(idem_key, entry)
#       server.py:2443-2448 read path:
#           entries = load_idempotency(); cached = entries.get(idem_key)
#       ->  cached = STORE.get_idempotency(idem_key)
#       server.py:2461-2465 write path:
#           entries = load_idempotency(); entries[idem_key] = {...}; save_idempotency(entries)
#       ->  STORE.set_idempotency(idem_key, {"status": 202, "body": response,
#                                            "timestamp": time.time()})
#
# C. Capacity  (server.py:1612-1629, methods _capacity_path/_load/_save)
#   self._load_capacity()            ->  STORE.list_capacity()
#   self._save_capacity(records)     ->  for r in STORE.list_capacity(): pass  # see note
#   NOTE: server.py loads the whole list, appends, and re-saves the whole list
#   under a single LOCK. With SQLite replace that with single-row ops:
#       capacity_create_handler (server.py:1700-1708):
#           with LOCK:
#               records = self._load_capacity()
#               if any(item.get("id")==record.id for item in records): return 409
#               records.append(record.to_json())
#               self._save_capacity(records)
#           ->  if STORE.get_capacity(record.id) is not None: return 409
#               STORE.save_capacity(record.to_json())
#       capacity_list_handler (server.py:1715):  records = STORE.list_capacity()
#       capacity_get_handler  (server.py:1726-1727):  record = STORE.get_capacity(record_id)
#       capacity_delete_handler (server.py:1735-1740):
#           deleted = STORE.delete_capacity(record_id);  if not deleted: return 404
#
# D. Benchmarks  (server.py:2261-2282 save; 1806-1827 & 1543-1565 read)
#   save (benchmark(), server.py:2277-2282):
#       folder.mkdir; path=folder/f"{ts}-{run_id}.json"; atomic write
#   ->  STORE.save_benchmark(run_id, record)        # pk = runId
#
#   read by run_id (/api/benchmark/<runId>, server.py:1804-1815):
#       for record_path in folder.glob(f"*-{run_id}.json", ...): ...
#   ->  record = STORE.get_benchmark(run_id)
#       if record is None: return 404
#
#   history (/api/benchmark, server.py:1816-1827):
#       for file in sorted(folder.glob("*.json"), reverse=True): ...
#   ->  history = STORE.list_benchmarks()           # ordered by created_at asc
#       history = [r for r in history if isinstance(r.get("createdAt"), str)
#                                    and isinstance(r.get("result"), dict)]
#       history.reverse()                            # newest first, as before
#
#   report (benchmark_report, server.py:1543-1559):
#       for file in sorted(folder.glob("*.json"), reverse=True):
#           if candidate.get("runId")==run_id: record=candidate; break
#   ->  record = STORE.get_benchmark(run_id)
#       if record is None: return 404
#
# E. Model repo  (server.py:2583-2669)
#   _model_repo_dir() / _model_manifest_path(name)  ->  removed (data now in SQLite)
#   model_repo_list()   (server.py:2591-2612)
#   ->  return [{"name": m.get("name", name), "versionCount": len(m.get("versions",[])),
#                "createdAt": m.get("createdAt")}
#               for name, m in
#               ( (n, STORE.get_model(n)) for n in ... ) ]
#       Simpler:  return [ {"name": m.get("name"),
#                           "versionCount": len(m.get("versions", [])),
#                           "createdAt": m.get("createdAt")}
#                          for m in STORE.list_models() ]
#   model_repo_get(name)  (server.py:2615-2623)  ->  STORE.get_model(name)
#   model_repo_register(name, revision, source_job, notes)  (server.py:2626-2652)
#   ->  manifest = STORE.get_model(name) or {"name": name, "createdAt": now, "versions": []}
#       if any(v.get("revision")==revision for v in manifest.get("versions", [])): return None
#       manifest["versions"].append({ ... "version": f"v{len(manifest['versions'])+1}" ... })
#       manifest["updatedAt"] = now
#       STORE.save_model(name, manifest)
#       return manifest
#   model_repo_set_status(name, version, status)  (server.py:2655-2669)
#   ->  manifest = STORE.get_model(name); if manifest is None: return None
#       for v in manifest.get("versions", []):
#           if v.get("version")==version:
#               v["status"]=status; manifest["updatedAt"]=now
#               STORE.save_model(name, manifest); return manifest
#       return None
#
# F. Templates  (server.py:2828-2885)
#   NOTE: user templates live in SQLite, but BUILTIN_TEMPLATES stay in code
#   (they are defined as a module constant, not in DATA). The handlers keep the
#   builtin merge.
#   template_list()  (server.py:2832-2848)
#   ->  user = {t.get("name", name): t for name, t in
#               ((n, STORE.get_template(n)) for n in ...)}
#       Simpler:  user_templates = STORE.list_templates()
#                 templates = {t["name"]: {"name": t["name"],
#                                          "description": t.get("description",""),
#                                          "builtin": False} for t in user_templates}
#                 for name, tmpl in BUILTIN_TEMPLATES.items():
#                     templates.setdefault(name, {...builtin...})
#                 return sorted(...)
#   template_get(name)  (server.py:2851-2861)
#   ->  if name in BUILTIN_TEMPLATES: return BUILTIN_TEMPLATES[name]
#       return STORE.get_template(name)
#   template_save(name, body, description)  (server.py:2864-2874)
#   ->  STORE.save_template(name, {"name": name, "description": description,
#                                  "builtin": False, "body": body,
#                                  "createdAt": now}); return True
#   template_delete(name)  (server.py:2877-2885)
#   ->  if name in BUILTIN_TEMPLATES: return False
#       return STORE.delete_template(name)
#
# G. Cluster config  (server.py:541-555)
#   load_cluster_config()   ->  STORE.get_cluster_config()
#   save_cluster_config(cfg) ->  STORE.set_cluster_config(cfg)
#
# H. NOT migrated (stays on disk / unchanged)
#   * worker.log, checkpoints/, worker PID files, and the per-job folder layout
#     (DATA/<id>/) are worker-facing and remain on disk.
#   * decisions.json (server.py:2531-2572) is written by the Go operator and is
#     read-only here — deliberately NOT moved to SQLite.
#   * audit log (AUDIT_PATH) and device profiles (static) are unchanged.
#
# I. Ordering / semantics notes for the integrator
#   * list_jobs() / list_*() return rows ordered by created_at ASC (updated_at
#     for jobs). Handlers that need newest-first reverse() or sort as today.
#   * get_all()/typed listers return a fresh list per call (decoded JSON), so
#     mutating the returned list does not corrupt the DB — same as the old
#     "load whole file, mutate, re-save" model, but now writes are single-row.
#   * The store does NOT replicate the idempotency TTL filter (server.py
#     load_idempotency drops entries older than IDEMPOTENCY_TTL_SECONDS). Keep
#     that filter in the adapter, or prune opportunistically when writing.
