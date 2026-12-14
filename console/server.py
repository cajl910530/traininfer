"""Local job console. Run from the repository with python console/server.py."""

import argparse
import hashlib
import hmac
import json
import os
import queue
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import urlopen

from capacity import CapacityRecord, utc_now_iso
from capacity import validate as capacity_validate
from store import ConsoleStore

ROOT = Path(__file__).resolve().parents[1]
VERSION = "1.0.0"
LOCK = threading.RLock()
# DATA is reassigned in __main__ (``--data`` arg). A module-level default keeps
# the name always defined so helper functions and tests can reference it.
DATA = ROOT / "tmp" / "console"
STORE = None  # ConsoleStore instance, set in __main__
ACTIVE = {}
BENCHMARK_PROGRESS = {}
BENCHMARK_CANCEL = threading.Event()
CLUSTER_CONFIG = {}  # {"context": str, "namespace": str, "kubeconfig": str|None}
# Base URL of the Go kube-api-server sidecar. None (module default) keeps the
# HTTP path disabled so tests that import ``server`` and monkeypatch
# ``subprocess`` transparently exercise the kubectl fallback. ``__main__``
# resolves this from ``--kube-api-url`` / ``CONSOLE_KUBE_API_URL`` (default
# http://127.0.0.1:8090) for real deployments.
KUBE_API_URL = None
DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 500
IDEMPOTENCY_TTL_SECONDS = 24 * 3600
IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
ERROR_CODES = {
    400: "VALIDATION_ERROR",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    409: "CONFLICT",
    415: "VALIDATION_ERROR",
    500: "INTERNAL",
    502: "SERVICE_UNAVAILABLE",
    503: "SERVICE_UNAVAILABLE",
}
AUDIT_LOCK = threading.Lock()
AUDIT_PATH = None
AUTH_MODE = "none"
ADMIN_TOKEN = None
VIEWER_TOKEN = None
ALLOWED_ORIGINS: set = set()
STARTED_AT = time.monotonic()
LOG_LEVEL = "info"
VERL_CONFIG_FLAGS = {
    "tensorParallel": "--tensor-parallel",
    "batchSize": "--batch-size",
    "groupSize": "--group-size",
    "checkpointEvery": "--checkpoint-every",
    "epochs": "--epochs",
    "klCoef": "--kl-coef",
}


def origin_allowed(request_origin):
    """True when a POST's Origin header passes the origin gate.

    When token/rbac auth is enabled the token is the authentication mechanism,
    so the Origin check is skipped (lets a console behind an Ingress/domain
    work). When auth is off, the Origin must be present and in
    ``ALLOWED_ORIGINS``.
    """
    if AUTH_MODE != "none":
        return True
    return request_origin is not None and request_origin in ALLOWED_ORIGINS


def _set_store(store):
    """Install the shared ConsoleStore (called from ``__main__``)."""
    global STORE
    STORE = store


def _get_store():
    """Return the shared ConsoleStore, creating one lazily if needed.

    ``__main__`` sets :data:`STORE` from ``--data``. Tests that import ``server``
    as a module (and set ``server.DATA`` to a temp dir) never reach ``__main__``;
    the lazy fallback builds a store rooted at the *current* ``DATA`` so they
    transparently get a fresh SQLite-backed store.
    """
    global STORE
    if STORE is None:
        STORE = ConsoleStore(DATA)
    return STORE


def save(job):
    _get_store().save_job(job)


def pid_path(job_id):
    """Return the path of the worker PID file for a job."""
    return DATA / f"{job_id}.pid"


# POSIX-only signal constants, safe to reference on Windows too (where SIGKILL
# is undefined). Used by the POSIX branch of kill_process().
_SIGTERM = getattr(signal, "SIGTERM", 15)
_SIGKILL = getattr(signal, "SIGKILL", 9)


def _is_zombie(pid):
    """Return True if ``pid`` is a zombie (terminated but not yet reaped).

    A zombie still answers ``os.kill(pid, 0)`` — the PID slot exists until the
    parent reaps it — so a liveness probe built only on that call reports a
    dead process as alive. That breaks two things here: ``kill_process`` would
    spin its whole grace period waiting for a process that is already gone, and
    orphan-recovery would refuse to clean up a finished worker.

    Reads ``/proc/<pid>/stat`` and checks the state field. Returns False when
    the file is absent (non-Linux, or the process is already fully gone).
    """
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            # The comm field is parenthesized and may contain spaces, so scan
            # for the LAST ')' and read the state that follows it.
            data = fh.read()
        state = data.rsplit(b")", 1)[1].split()[0]
    except (OSError, IndexError):
        return False
    return state == b"Z"


def process_running(pid):
    """Return True if a process with this PID exists on the local host.

    Cross-platform, zero third-party deps:
      - POSIX:  os.kill(pid, 0) raises if the process does not exist (or if
        we lack permission to signal it; PermissionError still means it exists).
        A terminated-but-unreaped child is a zombie: the PID slot is still
        occupied, but the process is functionally dead, so it is reported as
        not running (see ``_is_zombie``).
      - Windows: ``taskkill /PID <pid>`` returns 0 only when the process is found.
    """
    if pid <= 0:
        return False
    if os.name == "nt":
        # ``tasklist`` is a pure read-only probe: when the PID exists its
        # output contains the process name and PID (e.g. ``"python.exe","123"``),
        # otherwise a locale-dependent "no tasks" message. Matching the quoted
        # PID string is deterministic across locales.
        try:
            result = subprocess.run(
                ["tasklist", "/FI", f"PID eq {pid}", "/NH", "/FO", "CSV"],
                capture_output=True,
                timeout=5,
            )
            return f'"{pid}"' in result.stdout.decode("utf-8", errors="replace")
        except (OSError, subprocess.SubprocessError):
            return False
    else:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            # Process exists but we cannot signal it.
            return True
        except OSError:
            return False
        # Signallable, but is it still running? A zombie answers signal 0.
        return not _is_zombie(pid)


def kill_process(pid, grace_seconds=10):
    """Terminate a process by PID with a grace period, then force-kill.

    Returns True if a signal was sent (the process existed), False if the
    PID was already gone. Safe to call for an already-dead PID.

    For our own ``subprocess.Popen`` children the caller should prefer
    ``process.terminate()`` / ``process.kill()``; this helper exists for
    orphans whose Popen object has been lost (only the PID survives in a
    ``.pid`` file).
    """
    if pid <= 0:
        return False
    if not process_running(pid):
        return False
    if os.name == "nt":
        # taskkill without /F is the graceful (WM_CLOSE / CTRL_CLOSE) signal.
        subprocess.run(
            ["taskkill", "/PID", str(pid)],
            capture_output=True,
            timeout=grace_seconds + 5,
        )
        deadline = time.monotonic() + grace_seconds
        while time.monotonic() < deadline:
            if not process_running(pid):
                return True
            time.sleep(0.2)
        # Still alive after grace: force-kill.
        subprocess.run(
            ["taskkill", "/F", "/PID", str(pid)], capture_output=True, timeout=10
        )
    else:
        try:
            os.kill(pid, _SIGTERM)
        except ProcessLookupError:
            return False
        deadline = time.monotonic() + grace_seconds
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            except PermissionError:
                # Still exists but we lost permission mid-grace; treat as gone.
                return True
            time.sleep(0.2)
        try:
            os.kill(pid, _SIGKILL)
        except ProcessLookupError:
            pass
    return True


def recover_orphan_workers():
    """On console startup, kill any worker still running from a previous life.

    Scans ``DATA/*.pid``. For each live PID, sends SIGTERM (grace 5 s) then
    SIGKILL, marks the matching ``job.json`` as 已中断, and removes the
    ``.pid`` file. Dead PIDs are silently cleaned up.
    """
    if not DATA.is_dir():
        return
    for pid_file in sorted(DATA.glob("*.pid")):
        job_id = pid_file.stem
        try:
            pid = int(pid_file.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            pid_file.unlink(missing_ok=True)
            continue
        name = job_id
        job_path = DATA / job_id / "job.json"
        if job_path.is_file():
            try:
                job = json.loads(job_path.read_text(encoding="utf-8"))
                name = job.get("name", job_id)
                if job["status"] in ("已提交", "运行中", "取消中"):
                    job["status"] = "已中断"
                    # Write back to the on-disk worker-facing job.json (the
                    # per-job checkpoint dir is not in SQLite). Also mirror to
                    # the store so /api/jobs reflects the interrupted state.
                    job_path.write_text(
                        json.dumps(job, ensure_ascii=False), encoding="utf-8"
                    )
                    _get_store().save_job(job)
            except (OSError, ValueError, KeyError):
                pass
        was_killed = kill_process(pid, grace_seconds=5)
        if was_killed:
            log(
                "info",
                f"orphan worker {pid} for job {name} killed",
                job_id=job_id,
                name=name,
                pid=pid,
            )
        pid_file.unlink(missing_ok=True)


def _idempotency_alive(entry):
    """True when an idempotency entry is still within its TTL."""
    return (
        isinstance(entry, dict)
        and time.time() - entry.get("timestamp", 0) < IDEMPOTENCY_TTL_SECONDS
    )


def load_idempotency():
    """Load the idempotency store, dropping entries older than the TTL."""
    time.time()
    return {
        e["key"]: e["response"]
        for e in _get_store().list_idempotency()
        if isinstance(e, dict) and _idempotency_alive(e["response"])
    }


def save_idempotency(entries):
    """Persist each key→response pair individually (single-row writes)."""
    for key, entry in entries.items():
        _get_store().set_idempotency(key, entry)


def run(job, checkpoint=None):
    folder = DATA / job["id"]
    command = [
        sys.executable,
        "-u",
        "-m",
        "worker.run_loop",
        "--job-id",
        job["id"],
        "--device",
        job["device"],
        "--workload",
        job["workload"],
        "--steps",
        str(job["steps"] - (checkpoint or 0)),
        "--checkpoint-every",
        "1",
        "--store-dir",
        str(folder / "checkpoints"),
    ]
    if checkpoint is not None:
        command += ["--resume-step", str(checkpoint)]
    with LOCK:
        if job["status"] == "取消中":
            job["status"] = "已取消"
            save(job)
            ACTIVE.pop(job["id"])
            update_job_gauges()
            log("info", "job cancelled", job_id=job["id"], name=job["name"])
            return
        try:
            with (folder / "worker.log").open(
                "ab" if checkpoint is not None else "wb"
            ) as log_file:
                process = subprocess.Popen(
                    command, cwd=ROOT, stdout=log_file, stderr=subprocess.STDOUT
                )
        except OSError as error:
            (folder / "worker.log").write_text(str(error), encoding="utf-8")
            job["status"] = "失败"
            save(job)
            ACTIVE.pop(job["id"])
            update_job_gauges()
            log(
                "error",
                "job failed to start",
                job_id=job["id"],
                name=job["name"],
                error=str(error),
            )
            return
        ACTIVE[job["id"]] = (job, process)
        job["status"] = "运行中"
        save(job)
        update_job_gauges()
        # A. Record the worker PID so a future console start can recover orphans.
        try:
            pid_path(job["id"]).write_text(str(process.pid), encoding="utf-8")
        except OSError:
            log(
                "warn",
                "failed to write worker pid file",
                job_id=job["id"],
                name=job["name"],
            )
    log(
        "debug",
        "job worker started",
        job_id=job["id"],
        name=job["name"],
        device=job["device"],
        pid=process.pid,
    )
    code = process.wait()
    with LOCK:
        job["status"] = (
            "已取消" if job["status"] == "取消中" else ("完成" if code == 0 else "失败")
        )
        job["exitCode"] = code
        save(job)
        ACTIVE.pop(job["id"])
        update_job_gauges()
        # D. Worker exited (normally or via cancel): drop the PID file.
        pid_path(job["id"]).unlink(missing_ok=True)
        log(
            "info" if code == 0 else "warn",
            "job finished" if code == 0 else "job failed",
            job_id=job["id"],
            name=job["name"],
            status=job["status"],
            exit_code=code,
        )


AUDIT_MAX_BYTES = 10 * 1024 * 1024


def rotate_audit():
    """Roll audit.log over to audit.log.1 once it exceeds AUDIT_MAX_BYTES."""
    path = AUDIT_PATH
    if path is None or not path.is_file() or path.stat().st_size <= AUDIT_MAX_BYTES:
        return
    backup = path.with_name(path.name + ".1")
    if backup.exists():
        backup.unlink()
    path.replace(backup)


def write_audit(record):
    if AUDIT_PATH is None:
        return
    with AUDIT_LOCK:
        rotate_audit()
        with AUDIT_PATH.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False) + "\n")


# ---------------------------------------------------------------------------
# 结构化 JSON 日志（写入 stderr，手写 JSON，不依赖 logging 模块）
# ---------------------------------------------------------------------------
_LEVEL_RANK = {"debug": 10, "info": 20, "warn": 30, "error": 40}
LOG_LOCK = threading.Lock()


def log(level, msg, **fields):
    if _LEVEL_RANK.get(level, 20) < _LEVEL_RANK.get(LOG_LEVEL, 20):
        return
    now = datetime.now(timezone.utc)
    record = {
        "ts": now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z",
        "level": level,
        "msg": msg,
    }
    record.update(fields)
    with LOG_LOCK:
        print(json.dumps(record, ensure_ascii=False), file=sys.stderr, flush=True)


# ---------------------------------------------------------------------------
# 指标（纯 Python，线程安全，Prometheus text 格式）
# ---------------------------------------------------------------------------
def _escape(value):
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


class _Metric:
    def __init__(self, name, help_text, label_names=()):
        self.name, self.help, self.labels = name, help_text, tuple(label_names)
        self._lock = threading.Lock()


class Counter(_Metric):
    def __init__(self, name, help_text, label_names=()):
        super().__init__(name, help_text, label_names)
        self._values = {}

    def inc(self, amount=1, **labels):
        key = tuple(labels.get(name, "") for name in self.labels)
        with self._lock:
            self._values[key] = self._values.get(key, 0) + amount

    def render(self):
        with self._lock:
            lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} counter"]
            if self.labels:
                for key, value in sorted(self._values.items()):
                    tag = ",".join(
                        f'{n}="{_escape(v)}"' for n, v in zip(self.labels, key)
                    )
                    lines.append(f"{self.name}{{{tag}}} {value:g}")
            else:
                lines.append(f"{self.name} {sum(self._values.values()):g}")
        return lines


class Gauge(_Metric):
    def __init__(self, name, help_text, label_names=()):
        super().__init__(name, help_text, label_names)
        self._values = {}

    def set(self, value, **labels):
        key = tuple(labels.get(name, "") for name in self.labels)
        with self._lock:
            self._values[key] = value

    def render(self):
        with self._lock:
            lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} gauge"]
            if self.labels:
                for key, value in sorted(self._values.items()):
                    tag = ",".join(
                        f'{n}="{_escape(v)}"' for n, v in zip(self.labels, key)
                    )
                    lines.append(f"{self.name}{{{tag}}} {value:g}")
            else:
                lines.append(f"{self.name} {sum(self._values.values()):g}")
        return lines


class Histogram(_Metric):
    DEFAULT_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)

    def __init__(self, name, help_text, label_names=(), buckets=DEFAULT_BUCKETS):
        super().__init__(name, help_text, label_names)
        self.buckets = tuple(buckets)
        self._buckets = {}
        self._sum = {}
        self._count = {}

    def observe(self, value, **labels):
        key = tuple(labels.get(name, "") for name in self.labels)
        with self._lock:
            counts = self._buckets.setdefault(key, [0] * len(self.buckets))
            for index, boundary in enumerate(self.buckets):
                if value <= boundary:
                    counts[index] += 1
            self._sum[key] = self._sum.get(key, 0.0) + value
            self._count[key] = self._count.get(key, 0) + 1

    def render(self):
        with self._lock:
            lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} histogram"]
            for key in sorted(self._buckets):
                base = [f'{n}="{_escape(v)}"' for n, v in zip(self.labels, key)]
                for boundary, count in zip(self.buckets, self._buckets[key]):
                    lines.append(
                        f"{self.name}_bucket{{"
                        + ",".join(base + [f'le="{boundary}"'])
                        + f"}} {count}"
                    )
                lines.append(
                    f"{self.name}_bucket{{" + ",".join(base + ['le="+inf"']) + "}"
                    f" {self._count.get(key, 0)}"
                )
            for key in sorted(self._sum):
                base = [f'{n}="{_escape(v)}"' for n, v in zip(self.labels, key)]
                lines.append(
                    f"{self.name}_sum{{" + ",".join(base) + f"}} {self._sum[key]:g}"
                )
            for key in sorted(self._count):
                base = [f'{n}="{_escape(v)}"' for n, v in zip(self.labels, key)]
                lines.append(
                    f"{self.name}_count{{" + ",".join(base) + f"}} {self._count[key]}"
                )
        return lines


HTTP_REQUESTS = Counter(
    "platform_http_requests_total",
    "Total HTTP requests by method, path pattern, status.",
    ("method", "path", "status"),
)
HTTP_DURATION = Histogram(
    "platform_http_request_duration_seconds",
    "HTTP request duration histogram.",
    ("path",),
)
JOBS_ACTIVE = Gauge("platform_jobs_active", "Active training jobs.")
JOBS_TOTAL = Gauge("platform_jobs_total", "Total jobs by status.", ("status",))
BENCHMARKS_TOTAL = Counter("platform_benchmarks_total", "Total benchmark runs.")
UPTIME = Gauge("platform_uptime_seconds", "Process uptime.")
BUILD_INFO = Gauge("platform_build_info", "Build information.", ("version",))

_NAME_PLACEHOLDER = re.compile(r"[a-z0-9](?:[a-z0-9.-]{0,252}[a-z0-9])?")


def update_job_gauges():
    counts = {}
    with LOCK:
        for job, _ in ACTIVE.values():
            counts[job["status"]] = counts.get(job["status"], 0) + 1
    JOBS_ACTIVE.set(len(ACTIVE))
    # JOBS_TOTAL._values is keyed by label tuples (e.g. ("运行中",)); extract the
    # status string so it can be unioned with the string-keyed ``counts``.
    with JOBS_TOTAL._lock:
        known = {key[0] for key in JOBS_TOTAL._values if key}
    for status in sorted(set(counts) | known):
        JOBS_TOTAL.set(counts.get(status, 0), status=status)


# Static path components that must never be collapsed into a placeholder.
# (Some contain hyphens, e.g. ``verl-jobs`` / ``model-services``.)
_STATIC_PATH_PARTS = {
    "api",
    "jobs",
    "benchmark",
    "progress",
    "cancel",
    "resume",
    "stop",
    "scale",
    "expose",
    "create",
    "log",
    "workers",
    "cluster",
    "verl-jobs",
    "model-services",
    "tidal-admission",
    "tidal-preview",
    "static",
    "job-template",
    "models",
    "templates",
    "report",
    "versions",
    "capacity",
    "decisions",
}


def normalize_path(path):
    """Collapse high-cardinality path segments into placeholders.

    ``/api/jobs/<32-hex>``           -> ``/api/jobs/{id}``
    ``/api/cluster/jobs/<name>``     -> ``/api/cluster/jobs/{name}``
    ``/api/model-services/<name>``   -> ``/api/model-services/{name}``

    A segment is collapsed to ``{name}`` only when it is not a known static
    component, is lowercase, contains at least one hyphen, and matches the
    Kubernetes/DNS name shape.
    """
    parts = path.split("/")
    normalized = []
    for part in parts:
        if not part:
            normalized.append(part)
        elif re.fullmatch(r"[a-f0-9]{32}", part):
            normalized.append("{id}")
        elif part in _STATIC_PATH_PARTS:
            normalized.append(part)
        elif (
            len(part) > 4
            and part == part.lower()
            and "-" in part
            and not part[0].isdigit()
            and _NAME_PLACEHOLDER.fullmatch(part)
        ):
            normalized.append("{name}")
        else:
            normalized.append(part)
    return "/".join(normalized)


def render_metrics():
    lines = []
    for metric in (
        HTTP_REQUESTS,
        HTTP_DURATION,
        JOBS_ACTIVE,
        JOBS_TOTAL,
        BENCHMARKS_TOTAL,
        UPTIME,
        BUILD_INFO,
    ):
        lines.extend(metric.render())
    return "\n".join(lines) + "\n"


def _kube_env():
    """Build env for kubectl: inject KUBECONFIG if configured."""
    with LOCK:
        kc = CLUSTER_CONFIG.get("kubeconfig")
    env = dict(os.environ)
    if kc:
        env["KUBECONFIG"] = kc
    return env


# ---------------------------------------------------------------------------
# kube-api-server sidecar (HTTP client)
#
# The Go sidecar performs Kubernetes operations natively (client-go) and exposes
# them over HTTP. It is an optimization: when ``KUBE_API_URL`` is set and the
# sidecar is reachable we use it, otherwise every call site falls back to the
# existing kubectl subprocess path. The sidecar wraps results in single-key
# envelopes ({"jobs": [...]}, {"deployment": {...}}, ...) that the per-resource
# ``kube_http_*`` helpers unwrap to the same shape the kubectl JSON returns.
# ---------------------------------------------------------------------------


def kube_http_available():
    """True when a kube-api-server sidecar is configured and reachable."""
    if not KUBE_API_URL:
        return False
    try:
        with urlopen(KUBE_API_URL + "/api/kube/reachable", timeout=2) as r:
            return r.status == 200
    except Exception:
        return False


def _kube_http_request(method, path, params=None, body=None, json_body=True):
    """Low-level sidecar call. Returns parsed JSON (or raw text for logs).

    ``params`` is a dict of query params (None values dropped); ``body`` is a
    dict serialized as a JSON request body. Raises :class:`KubeHTTPError` on a
    non-2xx status or connection problem so callers can decide whether to fall
    back to kubectl or surface the error.
    """
    query = ""
    if params:
        query = "?" + urlencode({k: v for k, v in params.items() if v is not None})
    data = json.dumps(body).encode("utf-8") if json_body and body is not None else None
    request = urlopen(KUBE_API_URL + path + query, data=data, timeout=15)
    if data is not None:
        request.add_header("Content-Type", "application/json")
    payload = request.read()
    # The log endpoints return plain text, not JSON.
    content_type = request.headers.get("Content-Type", "")
    if request.status >= 400 or content_type.startswith("text/"):
        if request.status >= 400:
            raise KubeHTTPError(
                request.status, payload.decode("utf-8", errors="replace")
            )
        return payload.decode("utf-8", errors="replace")
    return json.loads(payload)


class KubeHTTPError(Exception):
    """Sidecar returned a non-2xx status (carries status and body)."""

    def __init__(self, status, body):
        super().__init__(f"kube-api-server {status}: {body}")
        self.status = status
        self.body = body


def kube_http_get(path, params=None):
    """GET the sidecar and return the parsed JSON body."""
    return _kube_http_request("GET", path, params=params)


def kube_http_get_text(path, params=None):
    """GET a sidecar text endpoint (pod logs) and return the raw text."""
    return _kube_http_request("GET", path, params=params)


def kube_http_post(path, body=None):
    """POST a JSON body to the sidecar and return the parsed JSON response."""
    return _kube_http_request("POST", path, body=body)


def kube_http_delete(path, params=None):
    """DELETE on the sidecar and return the parsed JSON response."""
    return _kube_http_request("DELETE", path, params=params)


# --- Per-resource helpers: unwrap the sidecar envelope to kubectl-equivalent
# --- shapes so call sites stay a simple ``data = kube_http_x(...)`` swap.


def kube_http_jobs(label=None):
    return kube_http_get("/api/kube/jobs", {"label": label})["jobs"]


def kube_http_job(name):
    return kube_http_get(f"/api/kube/jobs/{name}")["job"]


def kube_http_suspend_job(name):
    return kube_http_post(f"/api/kube/jobs/{name}/suspend")


def kube_http_create_job(manifest):
    return kube_http_post("/api/kube/jobs", manifest)["job"]


def kube_http_pods(label=None, controller_uid=None):
    params = {"label": label} if label else {"controller-uid": controller_uid}
    return {"items": kube_http_get("/api/kube/pods", params)["pods"]}


def kube_http_pod_logs(pod, container="trainer", tail=200):
    return kube_http_get_text(
        f"/api/kube/pods/{pod}/logs", {"container": container, "tail": tail}
    )


def kube_http_pvc(claims):
    """Return an object-list shape ({"items": [...]}) for the given PVC names.

    The sidecar skips PVCs that are missing (not an error), so a missing claim
    simply does not appear in ``items`` — matching the ``--ignore-not-found``
    kubectl semantics the PVC check relies on.
    """
    return {
        "items": kube_http_get("/api/kube/pvcs", {"names": ",".join(claims)})["pvcs"]
    }


def kube_http_traininferjobs():
    return {"items": kube_http_get("/api/kube/traininferjobs")["trainInferJobs"]}


def kube_http_traininferjob(name):
    return kube_http_get(f"/api/kube/traininferjobs/{name}")["trainInferJob"]


def kube_http_create_traininferjob(manifest):
    return kube_http_post("/api/kube/traininferjobs", manifest)["trainInferJob"]


def kube_http_delete_traininferjob(name):
    return kube_http_delete(f"/api/kube/traininferjobs/{name}")


def kube_http_configmap(name):
    """Get a configmap; returns {} when it does not exist (ignore-not-found)."""
    data = kube_http_get(f"/api/kube/configmaps/{name}")
    return data.get("configMap") or {}


def kube_http_node(name):
    return kube_http_get(f"/api/kube/nodes/{name}")["node"]


def kube_http_deployments(label=None):
    return {
        "items": kube_http_get("/api/kube/deployments", {"label": label})["deployments"]
    }


def kube_http_deployment(name):
    return kube_http_get(f"/api/kube/deployments/{name}")["deployment"]


def kube_http_create_deployment(manifest):
    return kube_http_post("/api/kube/deployments", manifest)["deployment"]


def kube_http_scale_deployment(name, replicas, current_replicas, resource_version):
    return kube_http_post(
        f"/api/kube/deployments/{name}/scale",
        {
            "replicas": replicas,
            "currentReplicas": str(current_replicas),
            "resourceVersion": resource_version,
        },
    )


def kube_http_delete_deployments(label):
    return kube_http_delete("/api/kube/deployments", {"label": label})


def kube_http_services():
    return {"items": kube_http_get("/api/kube/services")["services"]}


def kube_http_service(name, ignore_not_found=False):
    """Get a service; returns None when missing and ``ignore_not_found`` is set."""
    try:
        data = kube_http_get(f"/api/kube/services/{name}")
    except KubeHTTPError as error:
        if ignore_not_found and error.status == 404:
            return None
        raise
    return data.get("service")


def kube_http_create_service(manifest):
    return kube_http_post("/api/kube/services", manifest)["service"]


def kube_http_replicasets(label=None):
    return kube_http_get("/api/kube/replicasets", {"label": label})["replicaSets"]


def kube_http_reachable():
    """Cluster reachability via the sidecar (True only on 200)."""
    try:
        return bool(kube_http_get("/api/kube/reachable").get("reachable"))
    except KubeHTTPError:
        return False


def kube_http_contexts():
    return kube_http_get("/api/kube/contexts")["contexts"]


def kube_http_connect(context, namespace, kubeconfig=None):
    """Hot-swap the sidecar's active client (best effort)."""
    return kube_http_post(
        "/api/kube/connect",
        {"context": context, "namespace": namespace, "kubeconfig": kubeconfig or ""},
    )


def kube_reachable():
    if CLUSTER is None:
        return False
    if kube_http_available():
        try:
            return kube_http_reachable()
        except Exception:
            return False
    command = [
        "kubectl",
        "--context",
        CLUSTER[0],
        "-n",
        CLUSTER[1],
        "--request-timeout=2s",
        "get",
        "ns",
    ]
    try:
        return (
            subprocess.run(
                command, capture_output=True, timeout=4, env=_kube_env()
            ).returncode
            == 0
        )
    except (OSError, subprocess.SubprocessError):
        return False


def list_kube_contexts():
    """Return available kube contexts (sidecar first, then kubectl)."""
    if kube_http_available():
        try:
            return kube_http_contexts()
        except Exception:
            return []
    env = _kube_env()
    try:
        result = subprocess.run(
            ["kubectl", "config", "get-contexts", "-o", "json"],
            capture_output=True,
            timeout=4,
            env=env,
        )
        if result.returncode != 0:
            return []
        data = json.loads(result.stdout)
        return [item["name"] for item in data.get("contexts", [])]
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
        return []


def load_cluster_config():
    """Load cluster config from the store (empty dict when unset)."""
    return _get_store().get_cluster_config()


def save_cluster_config(cfg):
    """Persist cluster config to the store."""
    _get_store().set_cluster_config(cfg)


def inference_reachable():
    try:
        with urlopen(INFERENCE_URL, timeout=2):
            return True
    except Exception:
        return False


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Suppress BaseHTTPRequestHandler's default stderr access log. Request
        # metrics and structured logs are emitted by _record_request / log()
        # instead, so the default line would pollute the JSON log stream.
        pass

    def send(
        self,
        status,
        body,
        content_type="application/json; charset=utf-8",
        headers=None,
        _audit=None,
    ):
        payload = (
            json.dumps(body, ensure_ascii=False).encode()
            if content_type.startswith("application/json")
            else body
        )
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(payload)
        self._last_status = status
        if _audit is not None and self.command == "POST":
            self.audit(status, _audit)

    def send_error(self, status, message, details=None, code=None, _audit=None):
        """Send a unified error response.

        The body carries both a machine-readable ``error`` object and a
        backward-compatible top-level ``error`` string for existing clients.
        """
        code = code or ERROR_CODES.get(status, "INTERNAL")
        # Unified error format: "error" is a machine-readable object.
        # Old-format errors (top-level "error" string) still work because the
        # frontend falls back to data.error when it is a string.
        if status >= 500:
            log(
                "error",
                "http internal error",
                status=status,
                path=urlsplit(self.path).path,
                method=self.command,
                code=code,
            )
        self.send(
            status,
            {
                "error": {
                    "code": code,
                    "message": message,
                    "details": details,
                }
            },
            _audit=_audit,
        )

    def _handoff_error(
        self, status, code, message, retryable=False, details=None
    ):
        """Issue 11: SOLUTION.md 统一错误体。

        错误体统一含 code、message、requestId、retryable、details。
        """
        return self.send(
            status,
            {
                "error": {
                    "code": code,
                    "message": message,
                    "requestId": f"req-{uuid.uuid4().hex[:12]}",
                    "retryable": retryable,
                    "details": details,
                }
            },
            _audit="/api/v2/handoffs",
        )

    def page(self):
        """Parse ?page=&pageSize= query params. Returns (page, pageSize)."""
        query = parse_qs(urlsplit(self.path).query)
        try:
            page = int(query.get("page", ["1"])[0])
            page_size = int(query.get("pageSize", [str(DEFAULT_PAGE_SIZE)])[0])
        except (ValueError, IndexError):
            return 1, DEFAULT_PAGE_SIZE
        if page < 1:
            page = 1
        if page_size < 1:
            page_size = 1
        if page_size > MAX_PAGE_SIZE:
            page_size = MAX_PAGE_SIZE
        return page, page_size

    def paginate(self, items, page, page_size):
        """Wrap a list in the standard pagination envelope."""
        total = len(items)
        start = (page - 1) * page_size
        return {
            "items": items[start : start + page_size],
            "total": total,
            "page": page,
            "pageSize": page_size,
            "pages": (total + page_size - 1) // page_size if total else 0,
        }

    def auth(self):
        """Return (role, error). role is "admin"/"viewer"/"any"/None; error is an
        (status, body) tuple to send when the request must be rejected."""
        if AUTH_MODE == "none":
            return "any", None
        header = self.headers.get("Authorization", "")
        token = (
            header.removeprefix("Bearer ").strip()
            if header.startswith("Bearer ")
            else None
        )
        if not token:
            return None, (
                401,
                {
                    "error": {
                        "code": "UNAUTHORIZED",
                        "message": "Authentication required",
                    }
                },
            )
        if AUTH_MODE == "token":
            if hmac.compare_digest(token, ADMIN_TOKEN):
                return "admin", None
        else:
            if hmac.compare_digest(token, ADMIN_TOKEN):
                return "admin", None
            if hmac.compare_digest(token, VIEWER_TOKEN):
                return "viewer", None
        return None, (
            401,
            {"error": {"code": "UNAUTHORIZED", "message": "Authentication required"}},
        )

    def guard(self):
        """Enforce auth on the current request; returns True when allowed."""
        role, error = self.auth()
        if error is not None:
            log(
                "warn",
                "auth rejected",
                status=error[0],
                path=urlsplit(self.path).path,
                method=self.command,
            )
            self.send(*error)
            return False
        if role == "viewer" and self.command == "POST":
            log(
                "warn",
                "auth rejected",
                status=403,
                path=urlsplit(self.path).path,
                method=self.command,
                reason="read-only role",
            )
            self.send_error(403, "Read-only role")
            return False
        self.role = role
        return True

    def audit(self, status, path):
        """Record a completed POST request to the audit log.

        ``path`` may be a plain path string or a (path, detail) tuple.
        """
        if isinstance(path, tuple):
            path, detail = path
        else:
            detail = getattr(self, "_audit_detail", None)
        record = {
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "role": getattr(self, "role", None),
            "method": self.command,
            "path": path,
            "status": status,
            "idempotency_key": self.headers.get("Idempotency-Key"),
            "detail": detail,
        }
        write_audit(record)

    # ------------------------------------------------------------------
    # 推理节点池：代理到 Go gateway 管理 API
    # ------------------------------------------------------------------
    def proxy_to_gateway(self, method, gateway_path):
        """Forward a request to the Go inference-gateway admin API."""
        import urllib.error
        import urllib.request

        url = KUBE_API_URL.rstrip("/") + gateway_path
        try:
            body = None
            if method == "POST":
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else b"{}"
            req = urllib.request.Request(url, data=body, method=method)
            req.add_header("Content-Type", "application/json")
            with urllib.request.urlopen(req, timeout=5) as resp:
                data = resp.read()
                return self.send(resp.status, json.loads(data) if data else {})
        except urllib.error.HTTPError as e:
            data = e.read()
            try:
                parsed = json.loads(data)
            except Exception:
                parsed = {"error": data.decode("utf-8", errors="replace")}
            return self.send(e.code, parsed)
        except Exception as e:
            return self.send_error(502, f"网关不可达: {e}")

    def proxy_inference(self, gateway_path):
        """Proxy POST /v1/chat/completions or /v1/completions to gateway with SSE streaming."""
        import urllib.error
        import urllib.request

        url = KUBE_API_URL.rstrip("/") + gateway_path
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length else b"{}"

        req = urllib.request.Request(url, data=body, method="POST")
        req.add_header("Content-Type", "application/json")
        # Forward routing hints if present
        for hdr in ("X-TrainInfer-SLA", "X-TrainInfer-Require-FP8"):
            val = self.headers.get(hdr)
            if val:
                req.add_header(hdr, val)

        try:
            resp = urllib.request.urlopen(req, timeout=180)
        except urllib.error.HTTPError as e:
            data = e.read()
            try:
                parsed = json.loads(data)
            except Exception:
                parsed = {"error": data.decode("utf-8", errors="replace")}
            return self.send(e.code, parsed)
        except Exception as e:
            return self.send_error(502, f"网关不可达: {e}")

        # Check if response is SSE (streaming)
        content_type = resp.headers.get("Content-Type", "")
        node_id = resp.headers.get("X-TrainInfer-Node", "")

        if "text/event-stream" in content_type:
            # SSE streaming passthrough
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            if node_id:
                self.send_header("X-TrainInfer-Node", node_id)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            done = False
            try:
                buf = b""
                while not done:
                    chunk = resp.read(256)
                    if not chunk:
                        break
                    buf += chunk
                    while b"\n" in buf:
                        line, buf = buf.split(b"\n", 1)
                        self.wfile.write(line + b"\n")
                        self.wfile.flush()
                        if b"data: [DONE]" in line:
                            done = True
                            break
                if buf and not done:
                    self.wfile.write(buf)
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                resp.close()
        else:
            # Non-streaming: read full response and return
            data = resp.read()
            resp.close()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            if node_id:
                self.send_header("X-TrainInfer-Node", node_id)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    def verl_manifest(self, data, namespace):
        from model_service import NAME

        name, image, pool, cards = (
            data[key] for key in ("name", "image", "pool", "gpus")
        )
        claims = {key: data[key] for key in ("models", "datasets", "checkpoints")}
        if (
            not all(
                isinstance(value, str) and NAME.fullmatch(value)
                for value in (name, pool, *claims.values())
            )
            or not isinstance(image, str)
            or not re.fullmatch(r"[^\s@]+@sha256:[a-f0-9]{64}", image)
            or type(cards) is not int
            or not 1 <= cards <= 16
            or claims["checkpoints"] in {claims["models"], claims["datasets"]}
        ):
            raise ValueError("请检查名称、GPU 数、PVC 和镜像 SHA-256")
        tensor_parallel = data.get("tensorParallel", 1)
        batch_size = data.get("batchSize", 32)
        group_size = data.get("groupSize", 4)
        checkpoint_every = data.get("checkpointEvery", 10)
        epochs = data.get("epochs", 1)
        kl_coef = data.get("klCoef", 0)
        if type(kl_coef) not in (int, float) or not 0 <= kl_coef <= sys.float_info.max:
            raise ValueError("KL 系数须为有限非负数")
        if type(epochs) is not int or epochs < 1:
            raise ValueError("训练轮数须为正整数")
        memory_gib = data.get("memoryGi", 16)
        if type(memory_gib) is not int or memory_gib < 16:
            raise ValueError("训练容器内存至少为 16 GiB")
        if (
            any(
                type(value) is not int
                for value in (tensor_parallel, batch_size, group_size, checkpoint_every)
            )
            or not 1 <= tensor_parallel <= cards
            or cards % tensor_parallel
            or batch_size < cards
            or batch_size % cards
            or group_size < 2
            or checkpoint_every < 1
        ):
            raise ValueError(
                "张量并行度须整除 GPU 数，批大小须为 GPU 数的倍数，采样组至少为 2，检查点间隔须为正整数"
            )
        job = json.loads(
            Path(__file__).with_name("verl-template.json").read_text(encoding="utf-8")
        )
        job["metadata"].update(name=name, namespace=namespace)
        job["metadata"]["labels"]["traininfer.io/managed-verl"] = "true"
        job["metadata"].setdefault("annotations", {})["traininfer.io/memory-gib"] = str(
            memory_gib
        )
        pod = job["spec"]["template"]["spec"]
        pod["nodeSelector"]["traininfer.io/accelerator"] = pool
        for volume in pod["volumes"]:
            if volume["name"] in claims:
                volume["persistentVolumeClaim"]["claimName"] = claims[volume["name"]]
        trainer = pod["containers"][0]
        trainer["image"] = image
        trainer["args"][trainer["args"].index("--checkpoint-dir") + 1] = (
            f"/checkpoints/{name}"
        )
        trainer["args"][-1] = str(cards)
        for key, flag in VERL_CONFIG_FLAGS.items():
            if key in data:
                trainer["args"].extend([flag, str(data[key])])
        for key in ("requests", "limits"):
            trainer["resources"][key]["nvidia.com/gpu"] = str(cards)
            trainer["resources"][key]["memory"] = f"{memory_gib}Gi"
        return job

    def list_verl(self):
        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        try:
            if kube_http_available():
                jobs = kube_http_jobs("traininfer.io/runtime=verl")
            else:
                response = subprocess.run(
                    self.kube_command()
                    + [
                        "get",
                        "jobs.batch",
                        "-l",
                        "traininfer.io/runtime=verl",
                        "-o",
                        "json",
                    ],
                    capture_output=True,
                    check=True,
                    timeout=15,
                )
                jobs = json.loads(response.stdout)["items"]
            items = []
            for job in jobs:
                metadata = job["metadata"]
                status = job.get("status", {})
                conditions = {
                    item["type"]: item
                    for item in status.get("conditions", [])
                    if item.get("status") == "True"
                }
                terminal = conditions.get("Failed") or conditions.get("Complete")
                phase = (
                    terminal["type"]
                    if terminal
                    else ("Running" if status.get("active") else "Pending")
                )
                if not terminal and job.get("spec", {}).get("suspend"):
                    phase = (
                        "Suspending"
                        if status.get("active") or status.get("terminating")
                        else "Suspended"
                    )
                if metadata.get("deletionTimestamp"):
                    phase = "Terminating"
                managed = (
                    metadata.get("labels", {}).get("traininfer.io/managed-verl")
                    == "true"
                )
                item = {
                    "name": metadata["name"],
                    "uid": metadata.get("uid"),
                    "phase": phase,
                    "reason": terminal.get("reason") if terminal else None,
                    "message": terminal.get("message") if terminal else None,
                    "finishedAt": terminal.get("lastTransitionTime")
                    if terminal
                    else None,
                    "canResume": managed and phase in {"Failed", "Suspended"},
                    "createdAt": metadata.get("creationTimestamp"),
                }
                if managed:
                    pod = job.get("spec", {}).get("template", {}).get("spec", {})
                    trainer = next(
                        (
                            c
                            for c in pod.get("containers", [])
                            if c.get("name") == "trainer"
                        ),
                        {},
                    )
                    args = trainer.get("args", [])
                    checkpoint_claim = next(
                        (
                            v.get("persistentVolumeClaim", {}).get("claimName")
                            for v in pod.get("volumes", [])
                            if v.get("name") == "checkpoints"
                        ),
                        None,
                    )
                    checkpoint_path = None
                    if "--checkpoint-dir" in args:
                        checkpoint_path = next(
                            iter(args[args.index("--checkpoint-dir") + 1 :]), None
                        )
                    item.update(
                        pool=pod.get("nodeSelector", {}).get(
                            "traininfer.io/accelerator"
                        ),
                        checkpointClaim=checkpoint_claim,
                        checkpointPath=checkpoint_path,
                        resumedFrom=metadata.get("annotations", {}).get(
                            "traininfer.io/resumed-from"
                        ),
                    )
                items.append(item)
            return self.send(
                200,
                {
                    "items": sorted(
                        items, key=lambda item: item["createdAt"] or "", reverse=True
                    )
                },
            )
        except subprocess.CalledProcessError as error:
            return self.send_error(
                502, error.stderr.decode("utf-8", errors="replace").strip()
            )
        except (
            OSError,
            subprocess.TimeoutExpired,
            ValueError,
            KeyError,
            KubeHTTPError,
        ) as error:
            return self.send_error(502, str(error))

    def verl_logs(self, name):
        from model_service import NAME

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        if not NAME.fullmatch(name):
            return self.send_error(400, "作业名称无效")

        command = self.kube_command()
        http = kube_http_available()
        try:
            if http:
                meta = kube_http_job(name)["metadata"]
            else:
                job = subprocess.run(
                    command + ["get", "jobs.batch", name, "-o", "json"],
                    capture_output=True,
                    check=True,
                    timeout=15,
                )
                meta = json.loads(job.stdout)["metadata"]
            if meta.get("labels", {}).get("traininfer.io/runtime") != "verl":
                return self.send_error(404, "找不到 verl 作业")
            if http:
                pods = kube_http_pods(label=f"batch.kubernetes.io/job-name={name}")[
                    "items"
                ]
            else:
                pods = subprocess.run(
                    command
                    + [
                        "get",
                        "pods",
                        "-l",
                        f"batch.kubernetes.io/job-name={name}",
                        "-o",
                        "json",
                    ],
                    capture_output=True,
                    check=True,
                    timeout=15,
                )
                pods = json.loads(pods.stdout)["items"]
            owned = [
                item
                for item in pods
                if any(
                    ref.get("kind") == "Job"
                    and ref.get("controller")
                    and ref.get("uid") == meta["uid"]
                    for ref in item["metadata"].get("ownerReferences", [])
                )
            ]
            if not owned:
                return self.send_error(409, "该作业还没有可读取日志的 Pod")
            selected = max(
                owned, key=lambda item: item["metadata"].get("creationTimestamp", "")
            )
            pod = selected["metadata"]["name"]
            status = selected.get("status", {})
            if status.get("phase") == "Pending":
                unscheduled = next(
                    (
                        condition
                        for condition in status.get("conditions", [])
                        if condition.get("type") == "PodScheduled"
                        and condition.get("status") == "False"
                    ),
                    None,
                )
                waiting = next(
                    (
                        container.get("state", {}).get("waiting")
                        for container in status.get("containerStatuses", [])
                        if container.get("name") == "trainer"
                    ),
                    None,
                )
                detail = unscheduled or waiting or {}
                return self.send(
                    200,
                    {
                        "pod": pod,
                        "log": "",
                        "diagnostic": " · ".join(
                            detail[key]
                            for key in ("reason", "message")
                            if detail.get(key)
                        )
                        or "训练容器尚未启动",
                    },
                )
            payload = {"pod": pod, "log": ""}
            for container in status.get("containerStatuses", []):
                if container.get("name") != "trainer":
                    continue
                terminated = container.get("state", {}).get("terminated", {})
                if terminated.get("exitCode"):
                    payload["diagnostic"] = " · ".join(
                        filter(
                            None,
                            (
                                terminated.get("reason"),
                                f"退出码 {terminated['exitCode']}",
                                terminated.get("message"),
                            ),
                        )
                    )
                break
            try:
                if http:
                    payload["log"] = kube_http_pod_logs(pod)
                else:
                    result = subprocess.run(
                        command
                        + [
                            "logs",
                            pod,
                            "-c",
                            "trainer",
                            "--tail=200",
                            "--limit-bytes=65536",
                            "--pod-running-timeout=1s",
                        ],
                        capture_output=True,
                        check=True,
                        timeout=15,
                    )
                    payload["log"] = result.stdout.decode("utf-8", errors="replace")
            except (
                subprocess.CalledProcessError,
                subprocess.TimeoutExpired,
                KubeHTTPError,
            ):
                if "diagnostic" not in payload:
                    raise
            return self.send(200, payload)
        except subprocess.CalledProcessError as error:
            return self.send_error(
                502, error.stderr.decode("utf-8", errors="replace").strip()
            )
        except (
            OSError,
            subprocess.TimeoutExpired,
            ValueError,
            KeyError,
            KubeHTTPError,
        ) as error:
            return self.send_error(502, str(error))

    def stop_verl(self, name):
        from model_service import NAME

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not NAME.fullmatch(name) or not 0 < size <= 1024:
                raise ValueError
            uid = json.loads(self.rfile.read(size))["uid"]
            if not isinstance(uid, str) or not uid:
                raise ValueError
        except (ValueError, KeyError, TypeError):
            return self.send_error(400, "作业名称或 UID 无效")
        command = self.kube_command()
        http = kube_http_available()
        try:
            if http:
                job = kube_http_job(name)
            else:
                result = subprocess.run(
                    command + ["get", "jobs.batch", name, "-o", "json"],
                    capture_output=True,
                    check=True,
                    timeout=15,
                )
                job = json.loads(result.stdout)
            meta = job["metadata"]
            if (
                meta.get("uid") != uid
                or meta.get("labels", {}).get("traininfer.io/runtime") != "verl"
            ):
                return self.send_error(409, "作业身份已变化，请刷新")
            if meta.get("deletionTimestamp") or any(
                item.get("status") == "True"
                and item.get("type")
                in {"Complete", "Failed", "FailureTarget", "SuccessCriteriaMet"}
                for item in job.get("status", {}).get("conditions", [])
            ):
                return self.send_error(409, "作业正在结束或已结束")
            if not job["spec"].get("suspend"):
                if http:
                    kube_http_suspend_job(name)
                else:
                    patch = [
                        {"op": "test", "path": "/metadata/uid", "value": uid},
                        {
                            "op": "test",
                            "path": "/metadata/resourceVersion",
                            "value": meta["resourceVersion"],
                        },
                        {"op": "add", "path": "/spec/suspend", "value": True},
                    ]
                    subprocess.run(
                        command
                        + [
                            "patch",
                            "jobs.batch",
                            name,
                            "--type=json",
                            "-p",
                            json.dumps(patch),
                        ],
                        capture_output=True,
                        check=True,
                        timeout=15,
                    )
            return self.send(202, {"accepted": True})
        except subprocess.CalledProcessError as error:
            return self.send_error(
                502, error.stderr.decode("utf-8", errors="replace").strip()
            )
        except (
            OSError,
            subprocess.TimeoutExpired,
            ValueError,
            KeyError,
            KubeHTTPError,
        ) as error:
            return self.send_error(502, str(error))

    def verl_resume_manifest(self, source, namespace):
        from model_service import NAME

        meta = source["metadata"]
        if meta.get("labels", {}).get("traininfer.io/managed-verl") != "true":
            raise ValueError("当前作业不支持通过控制台续训")
        pod = source["spec"]["template"]["spec"]
        trainer = pod["containers"][0]
        claims = {
            volume["name"]: volume["persistentVolumeClaim"]["claimName"]
            for volume in pod["volumes"]
            if "persistentVolumeClaim" in volume
        }
        args = trainer["args"]
        checkpoint = args[args.index("--checkpoint-dir") + 1]
        directory = checkpoint.removeprefix("/checkpoints/")
        if checkpoint != f"/checkpoints/{directory}" or not NAME.fullmatch(directory):
            raise ValueError("作业检查点目录无效")
        suffix = "-r-" + hashlib.sha256(meta["uid"].encode()).hexdigest()[:10]
        name = meta["name"][: 63 - len(suffix)].rstrip("-") + suffix
        config = {
            key: (float if key == "klCoef" else int)(args[args.index(flag) + 1])
            for key, flag in VERL_CONFIG_FLAGS.items()
            if flag in args
        }
        memory = meta.get("annotations", {}).get("traininfer.io/memory-gib")
        if memory:
            config["memoryGi"] = int(memory)
        job = self.verl_manifest(
            {
                "name": name,
                "image": trainer["image"],
                "pool": pod["nodeSelector"]["traininfer.io/accelerator"],
                "gpus": int(trainer["resources"]["limits"]["nvidia.com/gpu"]),
                **{key: claims[key] for key in ("models", "datasets", "checkpoints")},
                **config,
            },
            namespace,
        )
        resumed = job["spec"]["template"]["spec"]["containers"][0]["args"]
        if not memory:
            # Legacy managed Jobs requested memory without imposing a container limit.
            resources = job["spec"]["template"]["spec"]["containers"][0]["resources"]
            for kind in ("requests", "limits"):
                original_memory = trainer["resources"][kind].get("memory")
                if original_memory is None:
                    resources[kind].pop("memory", None)
                else:
                    resources[kind]["memory"] = original_memory
            job["metadata"]["annotations"].pop("traininfer.io/memory-gib")
        resumed[resumed.index("--checkpoint-dir") + 1] = checkpoint
        resumed.append("--resume")
        job["metadata"]["annotations"]["traininfer.io/resumed-from"] = meta["uid"]
        return job

    def resume_verl(self, name):
        from model_service import NAME

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not NAME.fullmatch(name) or not 0 < size <= 1024:
                raise ValueError
            uid = json.loads(self.rfile.read(size))["uid"]
            if not isinstance(uid, str) or not uid:
                raise ValueError
        except (ValueError, KeyError, TypeError):
            return self.send_error(400, "作业名称或 UID 无效")
        command = self.kube_command()
        http = kube_http_available()
        try:
            if http:
                source = kube_http_job(name)
            else:
                result = subprocess.run(
                    command + ["get", "jobs.batch", name, "-o", "json"],
                    capture_output=True,
                    check=True,
                    timeout=15,
                )
                source = json.loads(result.stdout)
            meta, status = source["metadata"], source.get("status", {})
            if meta.get("uid") != uid or meta.get("deletionTimestamp"):
                return self.send_error(409, "作业身份已变化，请刷新")
            failed = any(
                item.get("status") == "True" and item.get("type") == "Failed"
                for item in status.get("conditions", [])
            )
            if (
                not (failed or source["spec"].get("suspend"))
                or status.get("active")
                or status.get("terminating")
            ):
                return self.send_error(409, "请等待旧作业停止")
            manifest = self.verl_resume_manifest(source, CLUSTER[1])
            if http:
                old_pods = kube_http_pods(controller_uid=uid)
            else:
                result = subprocess.run(
                    command
                    + [
                        "get",
                        "pods",
                        "-l",
                        "batch.kubernetes.io/controller-uid=" + uid,
                        "-o",
                        "json",
                    ],
                    capture_output=True,
                    check=True,
                    timeout=15,
                )
                old_pods = json.loads(result.stdout)
            if any(
                item["metadata"].get("deletionTimestamp")
                or item.get("status", {}).get("phase") not in {"Succeeded", "Failed"}
                for item in old_pods["items"]
            ):
                return self.send_error(409, "旧作业的训练 Pod 尚未回收")
            pvc_error = self.verl_pvc_error(manifest)
            if pvc_error:
                return self.send_error(409, pvc_error)
            try:
                if http:
                    created = kube_http_create_job(manifest)
                else:
                    created = subprocess.run(
                        command + ["create", "-f", "-", "-o", "json"],
                        input=json.dumps(manifest).encode(),
                        capture_output=True,
                        check=True,
                        timeout=15,
                    )
                    created = json.loads(created.stdout)
            except (
                subprocess.CalledProcessError,
                subprocess.TimeoutExpired,
                KubeHTTPError,
            ):
                resumed_name = manifest["metadata"]["name"]
                if http:
                    try:
                        existing = kube_http_job(resumed_name)["metadata"]
                    except KubeHTTPError as not_found:
                        if not_found.status != 404:
                            raise
                        existing = None
                else:
                    lookup = subprocess.run(
                        command
                        + [
                            "get",
                            "jobs.batch",
                            resumed_name,
                            "--ignore-not-found",
                            "-o",
                            "json",
                        ],
                        capture_output=True,
                        check=True,
                        timeout=15,
                    )
                    if not lookup.stdout.strip():
                        raise
                    existing = json.loads(lookup.stdout)["metadata"]
                if existing is None or (
                    existing.get("deletionTimestamp")
                    or existing.get("labels", {}).get("traininfer.io/managed-verl")
                    != "true"
                    or existing.get("annotations", {}).get("traininfer.io/resumed-from")
                    != uid
                ):
                    return self.send_error(409, "续训作业名称已被占用或正在删除")
                return self.send(200, {"name": resumed_name, "reused": True})
            return self.send(201, {"name": created["metadata"]["name"]})
        except subprocess.CalledProcessError as error:
            return self.send_error(
                502, error.stderr.decode("utf-8", errors="replace").strip()
            )
        except ValueError as error:
            return self.send_error(400, str(error))
        except (OSError, subprocess.TimeoutExpired, KeyError, KubeHTTPError) as error:
            return self.send_error(502, str(error))

    def verl_pvc_error(self, manifest):
        volumes = manifest["spec"]["template"]["spec"]["volumes"]
        claims = sorted(
            {
                volume["persistentVolumeClaim"]["claimName"]
                for volume in volumes
                if "persistentVolumeClaim" in volume
            }
        )
        if kube_http_available():
            found = kube_http_pvc(claims)
        else:
            lookup = subprocess.run(
                self.kube_command()
                + [
                    "get",
                    "pvc",
                    *claims,
                    "--ignore-not-found",
                    "-o",
                    "json",
                ],
                capture_output=True,
                timeout=15,
                check=True,
            )
            found = json.loads(lookup.stdout or b"{}")
        available = {
            item["metadata"]["name"]
            for item in found.get("items", [found])
            if item.get("metadata", {}).get("name")
            and not item["metadata"].get("deletionTimestamp")
            and item.get("status", {}).get("phase") != "Lost"
        }
        unavailable = sorted(set(claims) - available)
        if unavailable:
            return "以下 PVC 不存在、正在删除或已丢失：" + "、".join(unavailable)
        return None

    def submit_verl(self):
        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                raise ValueError("作业配置过大或为空")
            manifest = self.verl_manifest(json.loads(self.rfile.read(size)), CLUSTER[1])
        except (KeyError, TypeError, ValueError) as error:
            return self.send_error(400, str(error))
        try:
            pvc_error = self.verl_pvc_error(manifest)
            if pvc_error:
                return self.send_error(409, pvc_error)
            if kube_http_available():
                job = kube_http_create_job(manifest)
            else:
                result = subprocess.run(
                    self.kube_command() + ["create", "-f", "-", "-o", "json"],
                    input=json.dumps(manifest).encode(),
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
                job = json.loads(result.stdout)
            return self.send(
                201, {"name": job["metadata"]["name"], "namespace": CLUSTER[1]}
            )
        except subprocess.CalledProcessError as error:
            return self.send_error(
                502, error.stderr.decode("utf-8", errors="replace").strip()
            )
        except (
            OSError,
            subprocess.TimeoutExpired,
            ValueError,
            KeyError,
            KubeHTTPError,
        ) as error:
            return self.send_error(502, str(error))

    def cluster(self, path, submit=False):
        if not CLUSTER:
            return self.send_error(
                503, "启动控制台时请配置 Kubernetes context 和命名空间"
            )
        context, namespace = CLUSTER
        resource = "traininferjobs.traininfer.io"
        command = [
            "kubectl",
            "--context",
            context,
            "-n",
            namespace,
            "--request-timeout=10s",
        ]
        body = None
        if submit:
            if self.headers.get_content_type() != "application/json":
                return self.send_error(415, "需要 JSON 请求")
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 65536:
                    raise ValueError
                document = json.loads(self.rfile.read(size))
                meta = document["metadata"]
                spec = document["spec"]
                if (
                    document["kind"] != "TrainInferJob"
                    or document["apiVersion"] != "traininfer.io/v1"
                    or meta.get("namespace", namespace) != namespace
                    or spec["workloadKind"] != "OfflineTrain"
                    or not isinstance(spec["distributedTraining"], dict)
                ):
                    raise ValueError
                clean = {
                    "apiVersion": document["apiVersion"],
                    "kind": document["kind"],
                    "metadata": {"name": meta["name"], "namespace": namespace},
                    "spec": spec,
                }
                source_labels = meta.get("labels", {})
                allowed = (
                    "traininfer.io/checkpoint-capable",
                    "traininfer.io/tidal-auto-resume",
                )
                labels = {
                    key: "true" for key in allowed if source_labels.get(key) == "true"
                }
                if labels:
                    if (
                        spec.get("qosClass") != "Silver"
                        or spec.get("resources", {}).get("nodes") != 1
                        or allowed[0] not in labels
                    ):
                        return self.send_error(
                            400, "潮汐协作需要单节点 Silver 作业和支持检查点的训练镜像"
                        )
                    clean["metadata"]["labels"] = labels
                body = json.dumps(clean).encode()
                cluster_job_name = meta["name"]
            except (KeyError, TypeError, ValueError, AttributeError):
                return self.send_error(
                    400, "需要当前命名空间的分布式 OfflineTrain TrainInferJob JSON"
                )
            command += ["create", "-f", "-", "-o", "json"]
        elif path == "/api/cluster/jobs":
            command += ["get", resource, "-o", "json"]
        else:
            match = re.fullmatch(
                r"/api/cluster/jobs/([a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?)/cancel",
                path,
            )
            if not match:
                return self.send_error(404, "找不到集群接口")
            cluster_job_name = match[1]
            command += [
                "delete",
                resource,
                match[1],
                "--cascade=foreground",
                "--wait=false",
            ]
        if kube_http_available():
            action = (
                "submit"
                if submit
                else ("cancel" if path.endswith("/cancel") else "list")
            )
            try:
                if submit:
                    created = kube_http_create_traininferjob(json.loads(body))
                    log("info", "cluster job submitted", name=cluster_job_name)
                    return self.send(201, created)
                if path.endswith("/cancel"):
                    kube_http_delete_traininferjob(cluster_job_name)
                    log("info", "cluster job cancel requested", name=cluster_job_name)
                    return self.send(202, {"accepted": True})
                data = kube_http_traininferjobs()
                return self.send(
                    200,
                    {
                        "namespace": namespace,
                        "context": context,
                        "items": [
                            item
                            for item in data.get("items", [])
                            if item.get("spec", {}).get("distributedTraining")
                            is not None
                        ],
                    },
                )
            except KubeHTTPError as error:
                log("error", f"cluster job {action} failed", name=cluster_job_name)
                return self.send_error(502, str(error))
        try:
            result = subprocess.run(
                command, input=body, capture_output=True, timeout=15
            )
            if result.returncode:
                action = (
                    "submit"
                    if submit
                    else ("cancel" if command[6] == "delete" else "list")
                )
                log("error", f"cluster job {action} failed", name=cluster_job_name)
                return self.send_error(
                    502, result.stderr.decode("utf-8", errors="replace").strip()
                )
            if command[6] == "delete":
                log("info", "cluster job cancel requested", name=cluster_job_name)
                return self.send(202, {"accepted": True})
            data = json.loads(result.stdout)
            if not submit:
                data = {
                    "namespace": namespace,
                    "context": context,
                    "items": [
                        item
                        for item in data.get("items", [])
                        if item.get("spec", {}).get("distributedTraining") is not None
                    ],
                }
            if submit:
                log("info", "cluster job submitted", name=cluster_job_name)
            return self.send(201 if submit else 200, data)
        except (OSError, subprocess.TimeoutExpired, ValueError) as error:
            return self.send_error(502, str(error))

    def cluster_jobs_list(self):
        """List TrainInferJobs wrapped in the pagination envelope."""
        if not CLUSTER:
            return self.send_error(
                503, "启动控制台时请配置 Kubernetes context 和命名空间"
            )
        context, namespace = CLUSTER
        command = [
            "kubectl",
            "--context",
            context,
            "-n",
            namespace,
            "--request-timeout=10s",
            "get",
            "traininferjobs.traininfer.io",
            "-o",
            "json",
        ]
        try:
            if kube_http_available():
                data = kube_http_traininferjobs()
            else:
                result = subprocess.run(command, capture_output=True, timeout=15)
                if result.returncode:
                    return self.send_error(
                        502, result.stderr.decode("utf-8", errors="replace").strip()
                    )
                data = json.loads(result.stdout)
            items = [
                item
                for item in data.get("items", [])
                if item.get("spec", {}).get("distributedTraining") is not None
            ]
            page, page_size = self.page()
            envelope = self.paginate(items, page, page_size)
            envelope["context"] = context
            envelope["namespace"] = namespace
            return self.send(200, envelope)
        except (OSError, subprocess.TimeoutExpired, ValueError, KubeHTTPError) as error:
            return self.send_error(502, str(error))

    def cluster_workers(self, name, log_pod=None):
        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        http = kube_http_available()
        try:

            def get(*args):
                response = subprocess.run(
                    self.kube_command() + ["get", *args, "-o", "json"],
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
                return json.loads(response.stdout)

            if http:
                job = kube_http_traininferjob(name)
            else:
                job = get("traininferjobs.traininfer.io", name)
            training = job["spec"].get("distributedTraining")
            if not training:
                return self.send_error(404, "找不到分布式训练作业")
            status = job.get("status", {})
            attempt = f"ti-{job['metadata']['uid']}-{status.get('retries', 0)}"
            if status.get("resumeCount"):
                attempt += f"-r{status['resumeCount']}"
            if http:
                pods = kube_http_pods(label=f"traininfer.io/attempt={attempt}")
            else:
                pods = get("pods", "-l", f"traininfer.io/attempt={attempt}")
            if log_pod:
                pod = next(
                    (
                        item
                        for item in pods.get("items", [])
                        if item["metadata"]["name"] == log_pod
                    ),
                    None,
                )
                if pod is None:
                    return self.send_error(404, "当前执行批次中没有该训练 Pod")
                if pod.get("status", {}).get("phase") != "Running":
                    return self.send_error(409, "Pod 未运行，请从日志 PVC 读取归档")
                output = subprocess.run(
                    self.kube_command()
                    + [
                        "exec",
                        log_pod,
                        "-c",
                        "trainer",
                        "--",
                        "tail",
                        "-c",
                        "65536",
                        f"/traininfer-logs/{log_pod}.log",
                    ],
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
                return self.send(
                    200, {"log": output.stdout.decode("utf-8", errors="replace")}
                )
            workers = []
            for pod in pods.get("items", []):
                metadata = pod["metadata"]
                spec = pod.get("spec", {})
                status = pod.get("status", {})
                container = next(
                    (
                        item
                        for item in status.get("containerStatuses", [])
                        if item["name"] == "trainer"
                    ),
                    {},
                )
                state = container.get("state", {})
                reason = (state.get("waiting") or state.get("terminated") or {}).get(
                    "reason"
                )
                workers.append(
                    {
                        "pod": metadata["name"],
                        "node": spec.get("nodeName"),
                        "phase": status.get("phase"),
                        "reason": reason or status.get("reason"),
                        "logFile": metadata["name"] + ".log",
                    }
                )
            return self.send(
                200,
                {
                    "claim": training["logClaimName"],
                    "attempt": attempt,
                    "workers": sorted(workers, key=lambda worker: worker["pod"]),
                },
            )
        except (
            OSError,
            subprocess.SubprocessError,
            ValueError,
            KeyError,
            KubeHTTPError,
        ) as error:
            stderr = getattr(error, "stderr", None)
            return self.send_error(
                502, stderr.decode(errors="replace").strip() if stderr else str(error)
            )

    # ------------------------------------------------------------------
    # 潮汐编排（K8s 训推切换）
    # ------------------------------------------------------------------

    def tidal_orchestrate(self):
        """一键完整潮汐周期：部署推理 → 停止 → 训练 → 恢复推理。"""
        import tidal_orchestrator

        body = self._read_json_body(16384)
        if body is None:
            return
        max_steps = int(body.get("max_steps", 10))
        timeout_s = int(body.get("timeout_s", 1800))

        # 后台执行，避免 HTTP 超时
        def run():
            tidal_orchestrator.run_full_cycle(max_steps=max_steps, timeout_s=timeout_s)

        threading.Thread(target=run, daemon=True).start()
        return self.send(
            202, {"accepted": True, "message": "潮汐周期已启动（后台执行）"}
        )

    def tidal_inference_deploy(self):
        """部署推理 Pod。"""
        import tidal_orchestrator

        body = self._read_json_body(16384)
        if body is None:
            return
        ok, msg = tidal_orchestrator.deploy_inference(**body)
        return self.send(200 if ok else 502, {"ok": ok, "message": msg})

    def tidal_inference_stop(self):
        """停止推理 Pod（释放 GPU）。"""
        import tidal_orchestrator

        ok, msg = tidal_orchestrator.stop_inference()
        return self.send(200 if ok else 502, {"ok": ok, "message": msg})

    def tidal_training_start(self):
        """启动训练 Job。"""
        import tidal_orchestrator

        body = self._read_json_body(16384) or {}
        ok, msg = tidal_orchestrator.start_training(**body)
        return self.send(200 if ok else 502, {"ok": ok, "message": msg})

    def tidal_evaluate(self):
        """启动模型评估任务。"""
        import tidal_orchestrator

        body = self._read_json_body(16384) or {}
        max_samples = body.get("max_samples", 50)
        ok, msg = tidal_orchestrator.run_evaluation(max_samples=max_samples)
        return self.send(200 if ok else 502, {"ok": ok, "message": msg})

    def _read_json_body(self, max_size):
        """读取并校验 JSON body。失败返回 None（已发送错误响应）。"""
        if self.headers.get_content_type() != "application/json":
            self.send_error(415, "需要 JSON 请求")
            return None
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= max_size:
                raise ValueError
            body = self.rfile.read(size)
            data = json.loads(body)
            if not isinstance(data, dict):
                raise ValueError
            return data
        except (ValueError, json.JSONDecodeError):
            self.send_error(400, f"请提供不超过 {max_size // 1024} KiB 的 JSON")
            return None

    def tidal_preview(self):
        if not TIDAL_DECISION:
            return self.send_error(503, "控制台未配置潮汐决策执行文件")
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 16384:
                raise ValueError
            body = self.rfile.read(size)
            if not isinstance(json.loads(body), dict):
                raise ValueError
        except ValueError:
            return self.send_error(400, "请提供不超过 16 KiB 的决策 JSON")
        try:
            result = subprocess.run(
                [TIDAL_DECISION], input=body, capture_output=True, timeout=5, check=True
            )
            return self.send(200, json.loads(result.stdout))
        except subprocess.CalledProcessError as error:
            return self.send_error(
                400, error.stderr.decode("utf-8", errors="replace").strip()
            )
        except (OSError, subprocess.TimeoutExpired, ValueError) as error:
            return self.send_error(502, str(error))

    def tidal_admission(self):
        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        try:
            if kube_http_available():
                config = kube_http_configmap("traininfer-tidal-admission")
            else:
                result = subprocess.run(
                    self.kube_command()
                    + [
                        "get",
                        "configmap",
                        "traininfer-tidal-admission",
                        "--ignore-not-found",
                        "-o",
                        "json",
                    ],
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
                config = json.loads(result.stdout) if result.stdout.strip() else {}
            pools = sorted(
                pool
                for pool, state in (config.get("data") or {}).items()
                if state == "frozen"
            )
            annotations = config.get("metadata", {}).get("annotations") or {}
            restorations = {}
            prefix = "tidal-restoration.traininfer.io/"
            for key, value in annotations.items():
                if key.startswith(prefix):
                    try:
                        record = json.loads(value)
                    except ValueError:
                        continue
                    if isinstance(record, dict) and (
                        isinstance(record.get("restoration"), dict)
                        or record.get("failedStage")
                        in (
                            "checkpoint-request",
                            "training-release",
                            "inference-recovery",
                        )
                    ):
                        restorations[key.removeprefix(prefix)] = record
            return self.send(
                200,
                {
                    "published": bool(config),
                    "frozenPools": pools,
                    "restorations": restorations,
                    "frozenSince": {
                        pool: start
                        for pool in pools
                        if (
                            start := annotations.get(
                                "tidal-freeze-epoch.traininfer.io/" + pool
                            )
                            or annotations.get("tidal-freeze.traininfer.io/" + pool)
                        )
                    },
                    "lastFreezeAssertion": {
                        pool: annotations["tidal-freeze.traininfer.io/" + pool]
                        for pool in pools
                        if "tidal-freeze.traininfer.io/" + pool in annotations
                    },
                },
            )
        except (
            OSError,
            subprocess.SubprocessError,
            ValueError,
            KubeHTTPError,
        ) as error:
            return self.send_error(502, str(error))

    def serve_static(self, path):
        """Serve files under console/static/ with correct content type."""
        name = path[len("/static/") :]
        if "/" in name or "\\" in name or name in ("", ".", ".."):
            return self.send_error(404, "找不到静态资源")
        file = Path(__file__).with_name("static") / name
        if not file.is_file():
            return self.send_error(404, "找不到静态资源")
        content_type = {
            ".css": "text/css; charset=utf-8",
            ".js": "application/javascript; charset=utf-8",
        }.get(file.suffix, "application/octet-stream")
        return self.send(200, file.read_bytes(), content_type)

    def handoff_status(self):
        """List in-progress tidal handoff checkpoints (read-only).

        Reads ``data/handoff_checkpoints/*.json`` written by the operator.
        Returns ``{"handoffs": []}`` when the directory is missing or empty.
        """
        folder = DATA / "handoff_checkpoints"
        handoffs = []
        if folder.is_dir():
            for file in sorted(folder.glob("*.json")):
                try:
                    record = json.loads(file.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if not isinstance(record, dict):
                    continue
                handoffs.append(
                    {
                        "decisionId": record.get("decisionId") or file.stem,
                        "direction": record.get("direction"),
                        "phase": record.get("phase"),
                        "phaseIndex": record.get("phaseIndex"),
                        "totalPhases": record.get("totalPhases"),
                        "attempt": record.get("attempt"),
                        "updatedAt": record.get("updatedAt"),
                        "lastError": record.get("lastError"),
                    }
                )
        self.send(200, {"handoffs": handoffs})

    def serve_env(self):
        if AUTH_MODE != "none":
            header = self.headers.get("Authorization", "")
            token = (
                header.removeprefix("Bearer ").strip()
                if header.startswith("Bearer ")
                else None
            )
            if not token or not any(
                t is not None and hmac.compare_digest(token, t)
                for t in (ADMIN_TOKEN, VIEWER_TOKEN)
            ):
                return self.send_error(401, "Authentication required")
        return self.send(
            200,
            {
                "cluster": CLUSTER is not None,
                "namespace": CLUSTER[1] if CLUSTER else None,
                "inference": INFERENCE_URL is not None,
                "tidal": TIDAL_DECISION is not None,
            },
        )

    def cluster_config_get(self):
        """Return current cluster config + available contexts + connectivity."""
        reachable = kube_reachable()
        contexts = list_kube_contexts() if reachable else []
        with LOCK:
            cfg = dict(CLUSTER_CONFIG)
        return self.send(
            200,
            {
                "connected": reachable,
                "context": CLUSTER[0] if CLUSTER else None,
                "namespace": CLUSTER[1] if CLUSTER else None,
                "kubeconfig": cfg.get("kubeconfig"),
                "contexts": contexts,
            },
        )

    def cluster_config_post(self):
        """Set or clear cluster connection. Body: {context, namespace, kubeconfig?} or {} to disconnect."""
        global CLUSTER
        try:
            size = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(size)) if size else {}
        except (ValueError, OSError):
            return self.send_error(400, "无效的 JSON 请求体")
        if not isinstance(body, dict):
            return self.send_error(400, "请求体必须是 JSON 对象")

        with LOCK:
            # Disconnect: empty body or explicit null
            if not body or body.get("context") is None:
                CLUSTER = None
                CLUSTER_CONFIG["context"] = None
                CLUSTER_CONFIG["namespace"] = None
                save_cluster_config(CLUSTER_CONFIG)
                return self.send(200, {"connected": False, "message": "已断开集群连接"})

            context = body.get("context")
            namespace = body.get("namespace")
            if not context or not namespace:
                return self.send_error(400, "context 和 namespace 均为必填")
            if not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?", namespace):
                return self.send_error(400, "namespace 格式不合法")

            # Update KUBECONFIG if provided
            if body.get("kubeconfig") is not None:
                kc = body["kubeconfig"]
                if kc:
                    kc_path = Path(kc).expanduser()
                    if not kc_path.is_file():
                        return self.send_error(400, f"KUBECONFIG 文件不存在: {kc}")
                CLUSTER_CONFIG["kubeconfig"] = kc or None
                if kc:
                    os.environ["KUBECONFIG"] = kc

            CLUSTER = (context, namespace)
            CLUSTER_CONFIG["context"] = context
            CLUSTER_CONFIG["namespace"] = namespace
            save_cluster_config(CLUSTER_CONFIG)
            kubeconfig = CLUSTER_CONFIG.get("kubeconfig")

        # Hot-swap the sidecar's active client so it tracks the new context.
        # Best effort: a failed connect is harmless (the fallback path still
        # works), and we never fail the request on a sidecar error.
        if kube_http_available():
            try:
                kube_http_connect(context, namespace, kubeconfig)
            except Exception:
                pass

        # Test connectivity after applying
        reachable = kube_reachable()
        self.audit(200, "cluster config updated", context=context, namespace=namespace)
        return self.send(
            200,
            {
                "connected": reachable,
                "context": context,
                "namespace": namespace,
                "message": "连接成功"
                if reachable
                else "已保存，但集群不可达（请检查 context 和网络）",
            },
        )

    def _record_request(self, started, path):
        """Record one completed request in the HTTP metrics.

        ``started`` is a ``time.perf_counter()`` timestamp taken at the entry
        of ``do_GET``/``do_POST``; ``path`` is the raw request path. The HTTP
        status code is read from ``self._last_status`` (set by ``send``).
        """
        duration = time.perf_counter() - started
        pattern = normalize_path(path)
        status = int(getattr(self, "_last_status", 0) or 0)
        HTTP_REQUESTS.inc(method=self.command, path=pattern, status=str(status))
        HTTP_DURATION.observe(duration, path=pattern)
        log(
            "debug",
            "http request",
            method=self.command,
            path=pattern,
            status=status,
            duration_seconds=round(duration, 6),
        )

    def serve_metrics(self):
        UPTIME.set(time.monotonic() - STARTED_AT)
        BUILD_INFO.set(1, version=VERSION)
        update_job_gauges()
        self.send(
            200,
            render_metrics().encode("utf-8"),
            "text/plain; version=0.0.4; charset=utf-8",
        )

    def serve_healthz(self):
        self.send(200, {"status": "ok"})

    def serve_readyz(self):
        checks = {"jobs": "ok"}
        if CLUSTER is None:
            checks["cluster"] = "skip"
        else:
            checks["cluster"] = "ok" if kube_reachable() else "error"
        if INFERENCE_URL is None:
            checks["inference"] = "skip"
        else:
            checks["inference"] = "ok" if inference_reachable() else "error"
        ready = all(state in ("ok", "skip") for state in checks.values())
        self.send(
            200 if ready else 503,
            {"status": "ready" if ready else "not_ready", "checks": checks},
        )

    # ------------------------------------------------------------------
    # 异构设备抽象层（profile / 拓扑，数据来源为 Helm 注入的环境变量或
    # DATA/device_profiles.json）
    # ------------------------------------------------------------------
    def load_device_profiles(self):
        """Return the configured device profiles as a list of dicts.

        Resolution order (first non-empty wins):
        1. ``DEVICE_PROFILES_JSON`` env var (Helm ``device.profiles`` serialized)
        2. ``DATA/device_profiles.json`` (mounted / persisted)
        Returns ``[]`` when neither is present.
        """
        raw = os.environ.get("DEVICE_PROFILES_JSON")
        source = raw
        if not raw:
            path = DATA / "device_profiles.json"
            try:
                source = path.read_text(encoding="utf-8")
            except (OSError, ValueError):
                return []
        try:
            data = json.loads(source)
        except (OSError, ValueError):
            return []
        if isinstance(data, dict):
            profiles = data.get("profiles", [])
        elif isinstance(data, list):
            profiles = data
        else:
            return []
        return [p for p in profiles if isinstance(p, dict)]

    def device_profiles_handler(self):
        """GET /api/devices/profiles — 返回配置的设备 profile 列表。"""
        profiles = self.load_device_profiles()
        default_resource = os.environ.get("DEVICE_DEFAULT_RESOURCE", "nvidia.com/gpu")
        self.send(
            200,
            {
                "defaultResource": default_resource,
                "items": profiles,
                "total": len(profiles),
            },
        )

    def device_topology_handler(self):
        """GET /api/devices/topology?node=X — 返回节点拓扑。

        Topology is read from the node's ``traininfer.io/topology`` annotation
        (annotation key from ``DEVICE_TOPOLOGY_ANNOTATION`` env var, defaulting to
        the Helm value). Returns an empty topology when no node is requested, the
        node annotation is absent, or the cluster is unreachable.
        """
        query = parse_qs(urlsplit(self.path).query)
        node = (query.get("node", [""])[0] or "").strip()
        annotation = os.environ.get(
            "DEVICE_TOPOLOGY_ANNOTATION", "traininfer.io/topology"
        )
        topology = {"node": node or None, "nodes": [], "links": []}
        if not node:
            return self.send(200, topology)
        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        try:
            if kube_http_available():
                payload = kube_http_node(node)
            else:
                command = self.kube_command() + ["get", "node", node, "-o", "json"]
                result = subprocess.run(
                    command, capture_output=True, timeout=15, check=True
                )
                payload = json.loads(result.stdout)
        except (
            OSError,
            subprocess.SubprocessError,
            subprocess.TimeoutExpired,
            ValueError,
            KubeHTTPError,
        ) as error:
            return self.send_error(502, str(error))
        raw = (payload.get("metadata", {}).get("annotations") or {}).get(annotation)
        if not raw:
            return self.send(200, topology)
        try:
            topo = json.loads(raw)
        except ValueError:
            return self.send_error(400, "节点拓扑 annotation 不是合法 JSON")
        if not isinstance(topo, dict):
            return self.send_error(400, "节点拓扑 annotation 须为 JSON 对象")
        topology.update(topo)
        topology["node"] = node
        self.send(200, topology)

    # ------------------------------------------------------------------
    # 模型版本仓库
    # ------------------------------------------------------------------
    def model_repo_list_handler(self):
        models = model_repo_list()
        self.send(200, {"items": models, "total": len(models)})

    def model_repo_detail(self, name):
        manifest = model_repo_get(name)
        if manifest is None:
            return self.send_error(404, "找不到模型")
        self.send(200, manifest)

    def model_repo_register(self):
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            name = data["name"]
            revision = data["revision"]
            source_job = data.get("sourceJob")
            notes = data.get("notes", "")
            if (
                not isinstance(name, str)
                or not MODEL_NAME_RE.fullmatch(name)
                or not isinstance(revision, str)
                or not revision.strip()
            ):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.send_error(
                400, "请提供有效的模型名称（小写字母数字和连字符）和非空 revision"
            )
        manifest = model_repo_register(name, revision.strip(), source_job, notes)
        if manifest is None:
            return self.send_error(409, "该 revision 已存在")
        self.send(201, manifest)

    def model_repo_update_status(self, name, version):
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 256:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            status = data["status"]
            if status not in VALID_MODEL_STATUSES:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.send_error(
                400, f"status 须为 {'/'.join(sorted(VALID_MODEL_STATUSES))}"
            )
        manifest = model_repo_set_status(name, version, status)
        if manifest is None:
            return self.send_error(404, "找不到该模型或版本")
        self.send(200, manifest)

    # ------------------------------------------------------------------
    # 压测报告
    # ------------------------------------------------------------------
    def benchmark_report(self, run_id):
        record = _get_store().get_benchmark(run_id)
        if record is None:
            return self.send_error(404, "找不到压测记录")
        result = record.get("result", {})
        meta = {
            k: record.get(k)
            for k in (
                "runId",
                "model",
                "service",
                "pool",
                "runtimeImage",
                "createdAt",
                "concurrency",
                "maxTokens",
            )
        }
        report = generate_report(result, meta)
        query = parse_qs(urlsplit(self.path).query)
        if query.get("format", ["json"])[0] == "text":
            text = format_report_text(report)
            self.send(200, text.encode("utf-8"), "text/markdown; charset=utf-8")
        else:
            self.send(200, report)

    # ------------------------------------------------------------------
    # 作业模板库
    # ------------------------------------------------------------------
    def template_list_handler(self):
        templates = template_list()
        self.send(200, {"items": templates, "total": len(templates)})

    def template_get_handler(self, name):
        tmpl = template_get(name)
        if tmpl is None:
            return self.send_error(404, "找不到模板")
        self.send(200, tmpl)

    def template_save_handler(self):
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 16384:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            name = data["name"]
            body = data["body"]
            description = data.get("description", "")
            if (
                not isinstance(name, str)
                or not TEMPLATE_NAME_RE.fullmatch(name)
                or not isinstance(body, dict)
            ):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.send_error(
                400, "请提供有效的模板名称（小写字母数字和连字符，2-64 位）和 body 对象"
            )
        template_save(name, body, description)
        self.send(201, template_get(name))

    def template_delete_handler(self, name):
        if not template_delete(name):
            if name in BUILTIN_TEMPLATES:
                return self.send_error(409, "内置模板不可删除")
            return self.send_error(404, "找不到模板")
        self.send_response(204)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self._last_status = 204

    # ------------------------------------------------------------------
    # 容量记录
    # ------------------------------------------------------------------
    def _load_capacity(self):
        records = _get_store().list_capacity()
        return [r for r in records if isinstance(r, dict)]

    def _save_capacity(self, records):
        # Writes are single-row upserts (the caller loads once, appends, and the
        # row already exists is simply replaced).
        for record in records:
            _get_store().save_capacity(record)

    def capacity_create_handler(self):
        if getattr(self, "role", "any") == "viewer":
            return self.send_error(403, "Read-only role", _audit="/api/capacity")
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求", _audit="/api/capacity")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 16384:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.send_error(
                400, "请提供有效的 JSON 请求体", _audit="/api/capacity"
            )

        result = data.get("benchmark", data)
        if not isinstance(result, dict):
            return self.send_error(
                400, "benchmark 结果须为对象", _audit="/api/capacity"
            )

        def number(value):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                return None
            return float(value)

        def percentile(container, name):
            if not isinstance(container, dict):
                return None
            return number(container.get(name))

        ttft = result.get("ttftMs")
        latency = result.get("latencyMs")
        requests = result.get("requests")
        failed = result.get("failed")
        cancelled = result.get("cancelled")
        dropped = result.get("dropped")
        error_total = (failed or 0) + (cancelled or 0) + (dropped or 0)
        error_rate = (
            (error_total / requests)
            if (isinstance(requests, int) and requests)
            else None
        )

        # Go 潮汐决策契约字段：同一份请求数据同时驱动 snake 字段与 camel 字段，
        # 使新建记录既能被 console 现有消费者（snake）读取，也能被 operator
        # tidal-decision（camel, /api/capacity）匹配并通过 Validate()/Match()。
        def _as_int(value, default=0):
            if isinstance(value, bool):
                return default
            if isinstance(value, int):
                return value
            if isinstance(value, float) and value.is_integer():
                return int(value)
            return default

        run_id = result.get("runId", data.get("benchmarkRunId", data.get("runId", "")))
        model_name = (
            data.get("model_name")
            or data.get("modelName")
            or data.get("model_version")
            or ""
        )
        if isinstance(requests, int):
            succeeded = _as_int(
                result.get("succeeded"), requests - _as_int(error_total)
            )
        else:
            succeeded = 0
        # Issue 9 fix: sloGoodputRps must come from the benchmark itself.
        # Falling back to requestsPerSecond let an ordinary (non-SLO)
        # throughput masquerade as SLO-qualified goodput, which then fed
        # capacity selection and tidal decisions. Missing SLO data now stays
        # missing (None) instead of being silently substituted.
        slo_goodput = number(result.get("sloGoodputRps"))
        qualified = slo_goodput if slo_goodput is not None else None

        raw = {
            "model_version": data.get("model_version"),
            "device": data.get("device"),
            "image_digest": data.get("image_digest"),
            "request_set": data.get("request_set"),
            "max_concurrency": data.get("concurrency", result.get("concurrency")),
            "target_rps": number(result.get("targetRps", data.get("targetRps"))),
            "qualified_rps": qualified,
            "ttft_p50_ms": percentile(ttft, "p50"),
            "ttft_p95_ms": percentile(ttft, "p95"),
            "ttft_p99_ms": percentile(ttft, "p99"),
            "latency_p50_ms": percentile(latency, "p50"),
            "latency_p95_ms": percentile(latency, "p95"),
            "latency_p99_ms": percentile(latency, "p99"),
            "error_rate": error_rate,
            "slo_ttft_limit_ms": number(
                result.get("ttftLimitMs", data.get("ttftLimitMs"))
            ),
            "slo_pass_rate": number(result.get("sloPassRate")),
            "benchmark_run_id": result.get(
                "runId", data.get("benchmarkRunId", data.get("runId"))
            ),
            "created_at": utc_now_iso(),
            "expires_at": data.get("expires_at"),
            "metadata": data.get("metadata") or {},
        }
        # Go camelCase 契约字段（与上方 snake 字段并存）。
        raw["schema_version"] = 1
        raw["record_source"] = data.get(
            "record_source", data.get("recordSource", "benchmark")
        )
        raw["status"] = data.get("status", "active")
        raw["pool"] = data.get("pool", data.get("device", ""))
        raw["gpus_per_replica"] = _as_int(
            data.get("gpusPerReplica", data.get("gpus_per_replica", 1)), 1
        )
        raw["model_name"] = model_name
        raw["runtime_image"] = data.get(
            "runtime_image", data.get("runtimeImage", data.get("image_digest", ""))
        )
        raw["runtime_image_id"] = data.get(
            "runtime_image_id", data.get("runtimeImageId", data.get("image_digest", ""))
        )
        raw["accelerator_model"] = data.get(
            "accelerator_model", data.get("acceleratorModel", data.get("device", ""))
        )
        raw["runtime_args_sha256"] = data.get(
            "runtime_args_sha256", data.get("runtimeArgsSha256", "")
        )
        raw["request_sha256"] = data.get(
            "request_sha256", data.get("requestSha256", data.get("request_set", ""))
        )
        raw["observed_rps"] = number(result.get("requestsPerSecond")) or 0.0
        raw["succeeded"] = succeeded
        raw["requests"] = _as_int(requests)
        raw["run_id"] = run_id
        raw["recorded_at"] = data.get(
            "recorded_at", data.get("recordedAt", utc_now_iso())
        )
        raw["max_age_hours"] = _as_int(
            data.get("max_age_hours", data.get("maxAgeHours", 336)), 336
        )
        raw["id"] = uuid.uuid4().hex[:12]
        record = CapacityRecord.from_json(raw)
        errors = capacity_validate(record)
        if errors:
            return self.send_error(
                400, "容量记录校验失败", details=errors, _audit="/api/capacity"
            )
        with LOCK:
            if _get_store().get_capacity(record.id) is not None:
                return self.send_error(409, "容量记录已存在", _audit="/api/capacity")
            _get_store().save_capacity(record.to_json())
        log(
            "info",
            "capacity record created",
            record_id=record.id,
            model_version=record.model_version,
            device=record.device,
        )
        self.send(
            201, record.to_json(), _audit=("/api/capacity", "capacity=" + record.id)
        )

    def capacity_list_handler(self):
        query = parse_qs(urlsplit(self.path).query)
        model_version = query.get("model_version", [None])[0]
        device = query.get("device", [None])[0]

        # ---- Go 潮汐决策"匹配"模式 ----
        # operator tidal-decision 的 fetchCapacity 发送
        # ?model=&pool=&modelRevision=&gpusPerReplica= 四个键，期望 HTTP 200 +
        # 单条 camelCase 记录（json.Unmarshal 到 tidal.CapacityRecord），或 404 +
        # reasonCode。只要这四个键中任意一个出现，即视为 Go 匹配请求。
        go_model = query.get("model", [None])[0]
        go_pool = query.get("pool", [None])[0]
        go_revision = query.get("modelRevision", [None])[0]
        go_gpus = query.get("gpusPerReplica", [None])[0]
        go_requested = any(
            v is not None for v in (go_model, go_pool, go_revision, go_gpus)
        )

        with LOCK:
            records = self._load_capacity()

        if go_requested:
            return self._capacity_go_match(
                records, go_model, go_pool, go_revision, go_gpus
            )

        # ---- 既有 console 列表行为（snake 过滤 + 分页信封）----
        if model_version is not None:
            records = [r for r in records if r.get("model_version") == model_version]
        if device is not None:
            records = [r for r in records if r.get("device") == device]
        records.sort(key=lambda r: r.get("created_at") or "", reverse=True)
        page, page_size = self.page()
        return self.send(200, self.paginate(records, page, page_size))

    def _capacity_go_match(self, records, model, pool, revision, gpus):
        """匹配 Go 潮汐决策请求：返回单条 camelCase 记录（200）或 404 + reasonCode。

        匹配规则（宽松地落在持有该值的 snake 字段上）：
          - model：记录的 ``model_name`` 或 ``model_version`` == model；
          - modelRevision：记录的 ``model_version`` == revision；
          - pool：记录的 ``pool`` 或 ``device`` == pool；
          - gpusPerReplica：记录的 ``gpus_per_replica`` == gpus。
        仅对请求中实际出现的键施加约束。命中多条时取最近 created_at 的一条。
        """

        def norm(value):
            return str(value) if value is not None else ""

        gpus_int = None
        if gpus is not None:
            try:
                gpus_int = int(gpus)
            except (TypeError, ValueError):
                gpus_int = None

        matched = []
        for record in records:
            if model is not None:
                if not (
                    norm(record.get("model_name")) == model
                    or norm(record.get("model_version")) == model
                ):
                    continue
            if revision is not None:
                if norm(record.get("model_version")) != revision:
                    continue
            if pool is not None:
                if not (
                    norm(record.get("pool")) == pool
                    or norm(record.get("device")) == pool
                ):
                    continue
            if gpus is not None:
                rec_gpus = record.get("gpus_per_replica")
                if rec_gpus is None:
                    rec_gpus = record.get("gpusPerReplica")
                try:
                    rec_gpus = int(rec_gpus) if rec_gpus is not None else 1
                except (TypeError, ValueError):
                    rec_gpus = 1
                if rec_gpus != gpus_int:
                    continue
            matched.append(record)

        if not matched:
            return self.send(
                404,
                {
                    "error": {
                        "code": "capacity_not_found",
                        "reasonCode": "capacity_not_found",
                        "message": "no matching capacity record",
                    },
                },
            )

        # 多条命中：取最近 created_at 的一条（created_at 为 ISO 字符串，直接比较）。
        matched.sort(key=lambda r: r.get("created_at") or "", reverse=True)
        record = CapacityRecord.from_json(matched[0])
        return self.send(200, record.to_go_json())

    def capacity_get_handler(self, record_id):
        record = _get_store().get_capacity(record_id)
        if record is None:
            return self.send_error(404, "找不到容量记录")
        self.send(200, record)

    def capacity_delete_handler(self, record_id):
        if getattr(self, "role", "any") == "viewer":
            return self.send_error(
                403, "Read-only role", _audit=f"/api/capacity/{record_id}"
            )
        with LOCK:
            if not _get_store().delete_capacity(record_id):
                return self.send_error(404, "找不到容量记录")
        log("info", "capacity record deleted", record_id=record_id)
        self.send_response(204)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self._last_status = 204

    # ------------------------------------------------------------------
    # GET / POST 路由入口
    # ------------------------------------------------------------------
    def do_GET(self):
        started = time.perf_counter()
        path = urlsplit(self.path).path
        try:
            self._do_get_inner()
        finally:
            self._record_request(started, path)

    def _do_get_inner(self):
        if not self.guard():
            return
        from urllib.parse import urlsplit
        path = urlsplit(self.path).path
        if path == "/metrics":
            return self.serve_metrics()
        if path == "/healthz":
            return self.serve_healthz()
        if path == "/readyz":
            return self.serve_readyz()
        if path == "/api/cluster/config":
            return self.cluster_config_get()
        if path == "/api/devices/profiles":
            return self.device_profiles_handler()
        if path == "/api/devices/topology":
            return self.device_topology_handler()
        if path == "/api/cluster/verl-jobs":
            return self.list_verl()
        verl_log = re.fullmatch(r"/api/cluster/verl-jobs/([^/]+)/log", path)
        if verl_log:
            return self.verl_logs(verl_log[1])
        if path == "/api/env":
            return self.serve_env()
        if path.startswith("/static/"):
            return self.serve_static(path)
        if path == "/api/cluster/tidal-admission":
            return self.tidal_admission()
        if path == "/api/handoff-status":
            return self.handoff_status()
        if path == "/api/tidal/status":
            import tidal_orchestrator

            try:
                return self.send(200, tidal_orchestrator.tidal_status())
            except Exception as e:
                return self.send_error(502, f"潮汐状态查询失败: {e}")
        if path == "/api/tidal/training/status":
            import tidal_orchestrator

            status, detail = tidal_orchestrator.get_training_status()
            return self.send(200, {"status": status, "detail": detail})
        if path == "/api/tidal/inference/logs":
            import tidal_orchestrator

            return self.send(
                200,
                {
                    "logs": tidal_orchestrator.pod_logs(
                        tidal_orchestrator.INFERENCE_POD_NAME
                    )
                },
            )
        if path == "/api/tidal/probe":
            import tidal_orchestrator

            return self.send(200, tidal_orchestrator.probe_node_env())
        if path == "/api/tidal/metrics":
            import tidal_orchestrator

            try:
                metrics = tidal_orchestrator.get_training_metrics()
                # 调试：打印 log_history 长度
                log_len = len(metrics.get("log_history", []))
                print(f"[DEBUG] /api/tidal/metrics: log_history length = {log_len}")
                return self.send(200, metrics)
            except Exception as e:
                return self.send_error(502, f"训练指标查询失败: {e}")
        if path == "/api/tidal/evaluation":
            import tidal_orchestrator

            try:
                results = tidal_orchestrator.get_evaluation_results()
                if results is None:
                    return self.send(200, {"error": "No evaluation results found"})
                return self.send(200, results)
            except Exception as e:
                return self.send_error(502, f"评估结果查询失败: {e}")
        # Intent inbox API: GET /api/intents (list with filters)
        if path == "/api/intents":
            import intent_store
            from urllib.parse import parse_qs

            store = intent_store.get_intent_store(DATA / "intents.db")

            try:
                query = parse_qs(urlsplit(self.path).query)
                tenant = query.get("tenant", [None])[0]
                pool = query.get("pool", [None])[0]
                status = query.get("status", [None])[0]
                limit = int(query.get("limit", ["100"])[0])
                offset = int(query.get("offset", ["0"])[0])

                intents = store.list_intents(
                    tenant=tenant,
                    pool=pool,
                    status=status,
                    limit=limit,
                    offset=offset,
                )

                return self.send(200, {"intents": intents, "count": len(intents)})

            except Exception as e:
                return self.send_error(500, f"意图查询失败: {e}")

        # Single intent query
        intent_match = re.fullmatch(r"/api/intents/([a-f0-9-]{36})", path)
        if intent_match:
            import intent_store

            store = intent_store.get_intent_store(DATA / "intents.db")
            intent_id = intent_match.group(1)

            try:
                intent = store.get_intent(intent_id)
                if not intent:
                    return self.send_error(404, "意图不存在")
                return self.send(200, intent)
            except Exception as e:
                return self.send_error(500, f"意图查询失败: {e}")

        # K3s-based tidal scheduling APIs (text/video GPU switching)
        if path == "/api/tidal/scheduler/test":
            return self.send(200, {"message": "test endpoint works"})
        if path == "/api/tidal/scheduler/state":
            print("[SERVER] Handling /api/tidal/scheduler/state")
            try:
                print("[SERVER] Importing tidal_scheduler...")
                import tidal_scheduler
                print("[SERVER] Import successful, calling get_tidal_state()...")
                state = tidal_scheduler.get_tidal_state()
                print("[SERVER] get_tidal_state() returned successfully")
                return self.send(200, state)
            except ImportError as e:
                print(f"[ERROR] Failed to import tidal_scheduler: {e}")
                import traceback
                traceback.print_exc()
                return self.send_error(500, f"模块导入失败: {e}")
            except Exception as e:
                print(f"[ERROR] Tidal scheduler error: {type(e).__name__}: {e}")
                import traceback
                traceback.print_exc()
                return self.send_error(502, f"潮汐调度状态查询失败: {e}")
        if path == "/api/tidal/scheduler/handoffs":
            import tidal_scheduler

            try:
                query = parse_qs(urlsplit(self.path).query)
                limit = int(query.get("limit", ["20"])[0])
                events = tidal_scheduler.get_handoff_log(limit=limit)
                return self.send(200, {"events": events, "count": len(events)})
            except Exception as e:
                return self.send_error(502, f"交接日志查询失败: {e}")
        if path == "/api/tidal/scheduler/cronjob":
            import tidal_scheduler

            try:
                status = tidal_scheduler.get_cronjob_status()
                return self.send(200, status)
            except Exception as e:
                return self.send_error(502, f"CronJob 状态查询失败: {e}")
        if path == "/api/tidal/scheduler/verify":
            import tidal_scheduler

            try:
                query = parse_qs(urlsplit(self.path).query)
                night_date = query.get("night", [""])[0]
                if not night_date:
                    return self.send_error(400, "缺少 night 参数 (YYYY-MM-DD)")
                result = tidal_scheduler.verify_night_cycle(night_date)
                return self.send(200, result)
            except Exception as e:
                return self.send_error(502, f"夜间周期验证失败: {e}")
        # Pod resource monitoring API
        if path == "/api/tidal/scheduler/pods-resources":
            import tidal_scheduler
            try:
                resources = tidal_scheduler.get_pod_resources()
                return self.send(200, resources)
            except Exception as e:
                return self.send_error(502, f"Pod 资源查询失败: {e}")
        # HandoffPolicy validation and time window API
        if path == "/api/tidal/policy/validate":
            import handoff_policy
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))
                is_valid, errors = handoff_policy.validate_handoff_policy(body)
                return self.send(200, {"valid": is_valid, "errors": errors})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"策略验证失败: {e}")

        # v2.1 HandoffPolicy management API
        if path == "/api/v2/handoff-policies":
            print(f"[DEBUG] Handling /api/v2/handoff-policies")
            import handoff_policy
            try:
                store = handoff_policy.get_handoff_policy_store()
                policies = store.list_policies()
                print(f"[DEBUG] Found {len(policies)} policies")
                return self.send(200, {"policies": policies, "count": len(policies)})
            except Exception as e:
                print(f"[ERROR] Handoff policy error: {e}")
                return self.send_error(500, f"策略列表查询失败: {e}")

        # v2.1 Handoff operations API
        if path == "/api/v2/handoffs":
            import handoff_executor
            try:
                executor = handoff_executor.get_handoff_executor()
                from urllib.parse import parse_qs, urlsplit

                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]
                night = query.get("night", [None])[0]
                operations = executor.get_operations(pool_id=pool_id, night=night)
                return self.send(200, {"operations": [op.to_dict() for op in operations], "count": len(operations)})
            except Exception as e:
                return self.send_error(500, f"交接操作查询失败: {e}")

        # Issue 11: GET /api/v2/handoffs/{id} — 当前阶段、最新观测、截止时间、
        # 可重试性、events、nextSeq（SOLUTION.md 契约）。
        handoff_detail_match = re.fullmatch(r"/api/v2/handoffs/([a-z0-9-]+)", path)
        if handoff_detail_match:
            import handoff_executor
            operation_id = handoff_detail_match.group(1)
            try:
                from urllib.parse import parse_qs, urlsplit

                executor = handoff_executor.get_handoff_executor()
                operation = executor.get_operation(operation_id)
                if not operation:
                    return self.send_error(404, "交接操作不存在")

                query = parse_qs(urlsplit(self.path).query)
                after_seq = int(query.get("afterSeq", ["0"])[0])
                limit = max(1, min(int(query.get("limit", ["100"])[0]), 100))
                events = executor.get_events(
                    operation_id, after_seq=after_seq, limit=limit
                )

                terminal = operation.phase in (
                    handoff_executor.HandoffPhase.SUCCEEDED,
                    handoff_executor.HandoffPhase.FAILED,
                    handoff_executor.HandoffPhase.ROLLED_BACK,
                    handoff_executor.HandoffPhase.CANCELLED,
                )
                return self.send(200, {
                    "operationId": operation.operation_id,
                    "phase": operation.phase.value,
                    "phaseStartedAt": operation.started_at,
                    "deadline": operation.deadline,
                    "outcome": operation.outcome.value if operation.outcome else None,
                    "lastError": operation.last_error,
                    "retryable": not terminal,
                    "lastSeq": operation.last_seq,
                    "nextSeq": operation.last_seq + 1,
                    "events": [e.to_dict() for e in events],
                })
            except Exception as e:
                return self.send_error(500, f"交接操作详情查询失败: {e}")

        # v2.1 Device sampling API
        if path == "/api/v2/devices/samples":
            # Issue #8 fix: GET 必须返回 samples 字段，包含真实样本记录
            import device_sampler
            try:
                sampler = device_sampler.get_device_sampler()
                samples = sampler.get_latest_samples(limit=100)
                sample_dicts = [s.to_dict() for s in samples if hasattr(s, "to_dict")]
                return self.send(200, {"samples": sample_dicts, "count": len(sample_dicts)})
            except Exception as e:
                return self.send_error(500, f"样本查询失败: {e}")

        # v2.1 Cost calculation API
        if path == "/api/v2/cost/reports":
            import cost_calculator
            from urllib.parse import parse_qs, urlsplit
            try:
                calculator = cost_calculator.get_cost_calculator()

                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]
                night = query.get("night", [None])[0]

                reports = calculator.get_value_reports(pool_id=pool_id, night=night)
                return self.send(200, {"reports": [r.to_dict() for r in reports], "count": len(reports)})
            except Exception as e:
                return self.send_error(500, f"成本报告查询失败: {e}")

        # v2.1 Video workflow API
        if path == "/api/v2/video/jobs":
            import video_workflow
            from urllib.parse import parse_qs, urlsplit
            try:
                manager = video_workflow.get_video_workflow_manager()

                query = parse_qs(urlsplit(self.path).query)
                tenant_id = query.get("tenantId", [None])[0]
                status = query.get("status", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                job_status = video_workflow.JobStatus(status) if status else None
                jobs = manager.get_jobs(tenant_id=tenant_id, status=job_status, limit=limit)
                return self.send(200, {"jobs": [j.to_dict() for j in jobs], "count": len(jobs)})
            except Exception as e:
                return self.send_error(500, f"视频作业查询失败: {e}")

        # v2.1 Policy evaluation API
        if path == "/api/v2/policies/evaluations":
            import policy_evaluator
            from urllib.parse import parse_qs, urlsplit
            try:
                evaluator = policy_evaluator.get_policy_evaluator()

                query = parse_qs(urlsplit(self.path).query)
                policy_id = query.get("policyId", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                evaluations = evaluator.get_evaluations(policy_id=policy_id, limit=limit)
                return self.send(200, {"evaluations": [e.to_dict() for e in evaluations], "count": len(evaluations)})
            except Exception as e:
                return self.send_error(500, f"策略评估查询失败: {e}")

        # v2.1 Shadow mode API
        if path == "/api/v2/shadow/sessions":
            import shadow_mode
            from urllib.parse import parse_qs, urlsplit
            try:
                shadow = shadow_mode.get_shadow_mode()

                query = parse_qs(urlsplit(self.path).query)
                policy_id = query.get("policyId", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                sessions = shadow.get_sessions(policy_id=policy_id, limit=limit)
                return self.send(200, {"sessions": [s.to_dict() for s in sessions], "count": len(sessions)})
            except Exception as e:
                return self.send_error(500, f"影子会话查询失败: {e}")

        # v2.1 Version management API
        if path == "/api/v2/versions/models":
            import version_manager
            from urllib.parse import parse_qs, urlsplit
            try:
                manager = version_manager.get_version_manager()

                query = parse_qs(urlsplit(self.path).query)
                model_name = query.get("modelName", [None])[0]
                status = query.get("status", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                version_status = version_manager.VersionStatus(status) if status else None
                versions = manager.get_model_versions(model_name=model_name, status=version_status, limit=limit)
                return self.send(200, {"versions": [v.to_dict() for v in versions], "count": len(versions)})
            except Exception as e:
                return self.send_error(500, f"模型版本查询失败: {e}")

        # v2.1 Monitoring API
        if path == "/api/v2/monitoring/health":
            import monitoring_alerts
            try:
                monitoring = monitoring_alerts.get_monitoring_alerts()
                health = monitoring.check_system_health()
                return self.send(200, health)
            except Exception as e:
                return self.send_error(500, f"系统健康检查失败: {e}")

        if path == "/api/v2/monitoring/alerts":
            import monitoring_alerts
            from urllib.parse import parse_qs, urlsplit
            try:
                monitoring = monitoring_alerts.get_monitoring_alerts()

                query = parse_qs(urlsplit(self.path).query)
                status = query.get("status", [None])[0]
                severity = query.get("severity", [None])[0]
                pool_id = query.get("poolId", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                alert_status = monitoring_alerts.AlertStatus(status) if status else None
                alert_severity = monitoring_alerts.AlertSeverity(severity) if severity else None

                alerts = monitoring.get_alerts(
                    status=alert_status,
                    severity=alert_severity,
                    pool_id=pool_id,
                    limit=limit
                )
                return self.send(200, {"alerts": [a.to_dict() for a in alerts], "count": len(alerts)})
            except Exception as e:
                return self.send_error(500, f"告警查询失败: {e}")
                return self.send_error(500, f"策略验证失败: {e}")
        if path == "/api/tidal/policy/time-window":
            import handoff_policy
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))
                result = handoff_policy.check_time_window(body)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"时间窗口计算失败: {e}")
        # Event store APIs (v2.0 B02)
        if path == "/api/v2/events":
            import event_store
            from urllib.parse import parse_qs

            store = event_store.get_event_store(DATA / "events.db")

            try:
                query = parse_qs(urlsplit(self.path).query)
                operation_id = query.get("operationId", [None])[0]
                pool_id = query.get("poolId", [None])[0]
                phase = query.get("phase", [None])[0]
                after_seq = query.get("afterSeq", [None])[0]
                if after_seq:
                    after_seq = int(after_seq)
                limit = int(query.get("limit", ["100"])[0])
                offset = int(query.get("offset", ["0"])[0])

                events = store.list_events(
                    operation_id=operation_id,
                    pool_id=pool_id,
                    phase=phase,
                    after_seq=after_seq,
                    limit=limit,
                    offset=offset,
                )

                return self.send(200, {"events": events, "count": len(events)})

            except Exception as e:
                return self.send_error(500, f"事件查询失败: {e}")

        # Operation store APIs
        operation_match = re.fullmatch(r"/api/v2/operations/([a-z0-9-]+)", path)
        if operation_match:
            import event_store

            store = event_store.get_event_store(DATA / "events.db")
            operation_id = operation_match.group(1)

            try:
                operation = store.get_operation(operation_id)
                if not operation:
                    return self.send_error(404, "操作不存在")
                return self.send(200, operation)
            except Exception as e:
                return self.send_error(500, f"操作查询失败: {e}")

        if path == "/api/v2/operations":
            import event_store
            from urllib.parse import parse_qs

            store = event_store.get_event_store(DATA / "events.db")

            try:
                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]
                status = query.get("status", [None])[0]
                limit = int(query.get("limit", ["100"])[0])
                offset = int(query.get("offset", ["0"])[0])

                operations = store.list_operations(
                    pool_id=pool_id,
                    status=status,
                    limit=limit,
                    offset=offset,
                )

                return self.send(200, {"operations": operations, "count": len(operations)})

            except Exception as e:
                return self.send_error(500, f"操作查询失败: {e}")

        # Pool state APIs (v2.0 B03)
        if path == "/api/v2/pools":
            import pool_state

            manager = pool_state.get_pool_state_manager(DATA / "pool_state.db")

            try:
                pools = manager.list_pools()
                return self.send(200, {"pools": pools, "count": len(pools)})
            except Exception as e:
                return self.send_error(500, f"池列表查询失败: {e}")

        pool_match = re.fullmatch(r"/api/v2/pools/([a-z0-9-]+)", path)
        if pool_match:
            import pool_state

            manager = pool_state.get_pool_state_manager(DATA / "pool_state.db")
            pool_id = pool_match.group(1)

            try:
                state = manager.get_pool_state(pool_id)
                if not state:
                    return self.send_error(404, "池不存在")
                return self.send(200, state)
            except Exception as e:
                return self.send_error(500, f"池状态查询失败: {e}")

        # Device telemetry APIs (v2.0 B04)
        if path == "/api/v2/devices":
            import device_telemetry

            store = device_telemetry.get_telemetry_store(DATA / "devices.db")

            try:
                devices = store.list_devices(active_only=True)
                return self.send(200, {"devices": devices, "count": len(devices)})
            except Exception as e:
                return self.send_error(500, f"设备列表查询失败: {e}")

        device_match = re.fullmatch(r"/api/v2/devices/([a-f0-9-]+)", path)
        if device_match:
            import device_telemetry

            store = device_telemetry.get_telemetry_store(DATA / "devices.db")
            device_uuid = device_match.group(1)

            try:
                device = store.get_device(device_uuid)
                if not device:
                    return self.send_error(404, "设备不存在")
                return self.send(200, device)
            except Exception as e:
                return self.send_error(500, f"设备查询失败: {e}")

        # Admission control APIs (v2.0 B05)
        if path == "/api/v2/admission/gates":
            import admission_controller

            controller = admission_controller.get_admission_controller(DATA / "admission.db")

            try:
                # Return gate states for common workloads
                gates = []
                for ref in ["sdmai-vllm", "sdmai-wan22"]:
                    gate = controller.get_gate(ref)
                    if gate:
                        gates.append(gate.to_dict())
                return self.send(200, {"gates": gates, "count": len(gates)})
            except Exception as e:
                return self.send_error(500, f"门禁查询失败: {e}")

        if path == "/api/v2/admission/drain":
            import admission_controller

            controller = admission_controller.get_admission_controller(DATA / "admission.db")

            try:
                # Return drain status for common workloads
                drain_statuses = []
                for ref in ["sdmai-vllm", "sdmai-wan22"]:
                    status = controller.get_drain_status(ref)
                    if status:
                        drain_statuses.append(status.to_dict())
                return self.send(200, {"drainStatuses": drain_statuses, "count": len(drain_statuses)})
            except Exception as e:
                return self.send_error(500, f"排空状态查询失败: {e}")

        if path == "/api/v2/admission/dual-active-check":
            import admission_controller

            controller = admission_controller.get_admission_controller(DATA / "admission.db")

            try:
                result = controller.check_dual_active("sdmai-vllm", "sdmai-wan22")
                return self.send(200, result)
            except Exception as e:
                return self.send_error(500, f"双活检查失败: {e}")

        # Unified trigger APIs (v2.0 B06)
        if path == "/api/v2/triggers":
            import unified_trigger

            trigger = unified_trigger.get_unified_trigger(DATA / "triggers.db")

            try:
                triggers = trigger.list_triggers()
                return self.send(200, {"triggers": triggers, "count": len(triggers)})
            except Exception as e:
                return self.send_error(500, f"触发器查询失败: {e}")

        if path == "/api/v2/triggers/migration-readiness":
            import unified_trigger

            trigger = unified_trigger.get_unified_trigger(DATA / "triggers.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]

                if not pool_id:
                    raise ValueError("poolId 参数必填")

                readiness = trigger.check_migration_readiness(pool_id)
                return self.send(200, readiness)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"迁移准备检查失败: {e}")

        if path == "/api/v2/triggers/fallback-plan":
            import unified_trigger

            trigger = unified_trigger.get_unified_trigger(DATA / "triggers.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]

                if not pool_id:
                    raise ValueError("poolId 参数必填")

                plan = trigger.get_fallback_plan(pool_id)
                return self.send(200, plan)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"回退计划查询失败: {e}")

        # Throughput metrics APIs (v2.0 B08) - GET methods
        if path == "/api/v2/throughput/runs":
            import throughput_metrics

            metrics = throughput_metrics.get_throughput_metrics(DATA / "throughput.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]
                model = query.get("model", [None])[0]
                device = query.get("device", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                runs = metrics.list_benchmark_runs(
                    pool_id=pool_id,
                    model=model,
                    device=device,
                    limit=limit,
                )
                return self.send(200, {"runs": runs, "count": len(runs)})
            except Exception as e:
                return self.send_error(500, f"基准列表查询失败: {e}")

        if path == "/api/v2/throughput/historical":
            import throughput_metrics

            metrics = throughput_metrics.get_throughput_metrics(DATA / "throughput.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                run_id = query.get("runId", [None])[0]
                is_legacy = query.get("isLegacy", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                if is_legacy is not None:
                    is_legacy = is_legacy.lower() in ("true", "1", "yes")

                records = metrics.get_historical_records(
                    run_id=run_id,
                    is_legacy=is_legacy,
                    limit=limit,
                )
                return self.send(200, {"records": records, "count": len(records)})
            except Exception as e:
                return self.send_error(500, f"历史记录查询失败: {e}")

        # Device profiling APIs (v2.0 B09) - GET methods
        if path == "/api/v2/profiling/devices":
            import device_profiling

            profiler = device_profiling.get_device_profiler(DATA / "profiling.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                vendor = query.get("vendor", [None])[0]

                profiles = profiler.list_device_profiles(vendor=vendor)
                return self.send(200, {"profiles": profiles, "count": len(profiles)})
            except Exception as e:
                return self.send_error(500, f"设备画像查询失败: {e}")

        if path == "/api/v2/profiling/baseline":
            import device_profiling

            profiler = device_profiling.get_device_profiler(DATA / "profiling.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                model = query.get("model", [None])[0]
                device_model = query.get("deviceModel", [None])[0]

                if not model or not device_model:
                    raise ValueError("model 和 deviceModel 参数必填")

                baseline = profiler.get_baseline(model, device_model)
                if not baseline:
                    return self.send_error(404, "基线不存在")

                return self.send(200, baseline)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"基线查询失败: {e}")

        # Persistent queue APIs (v2.0 B10) - GET methods
        if path == "/api/v2/queue/list":
            import persistent_queue

            queue = persistent_queue.get_persistent_queue(DATA / "queue.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                tenant = query.get("tenant", [None])[0]
                pool_id = query.get("poolId", [None])[0]
                status = query.get("status", [None])[0]
                limit = int(query.get("limit", ["100"])[0])

                work_items = queue.list_work(
                    tenant=tenant,
                    pool_id=pool_id,
                    status=status,
                    limit=limit,
                )
                return self.send(200, {"workItems": work_items, "count": len(work_items)})
            except Exception as e:
                return self.send_error(500, f"工作列表查询失败: {e}")

        if path == "/api/v2/queue/stats":
            import persistent_queue

            queue = persistent_queue.get_persistent_queue(DATA / "queue.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]

                stats = queue.get_queue_stats(pool_id=pool_id)
                return self.send(200, stats)
            except Exception as e:
                return self.send_error(500, f"队列统计查询失败: {e}")

        # Historical replay APIs (v2.0 B11) - GET methods
        if path == "/api/v2/replay/sessions":
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                limit = int(query.get("limit", ["50"])[0])

                sessions = replay.list_sessions(limit=limit)
                return self.send(200, {"sessions": sessions, "count": len(sessions)})
            except Exception as e:
                return self.send_error(500, f"回放会话列表查询失败: {e}")

        session_match = re.fullmatch(r"/api/v2/replay/sessions/([a-zA-Z0-9-]+)", path)
        if session_match:
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")
            session_id = session_match.group(1)

            try:
                session = replay.get_session(session_id)
                if not session:
                    return self.send_error(404, "回放会话不存在")
                return self.send(200, session)
            except Exception as e:
                return self.send_error(500, f"回放会话查询失败: {e}")

        if path == "/api/v2/replay/divergence-report":
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                session_id = query.get("sessionId", [None])[0]

                if not session_id:
                    raise ValueError("sessionId 参数必填")

                report = replay.get_divergence_report(session_id)
                return self.send(200, report)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"分歧报告查询失败: {e}")

        # Training checkpoint APIs (v2.0 B12) - GET methods
        if path == "/api/v2/training/sessions":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                status = query.get("status", [None])[0]
                limit = int(query.get("limit", ["50"])[0])

                sessions = ckpt.list_sessions(status=status, limit=limit)
                return self.send(200, {"sessions": sessions, "count": len(sessions)})
            except Exception as e:
                return self.send_error(500, f"训练会话列表查询失败: {e}")

        session_match = re.fullmatch(r"/api/v2/training/sessions/([a-zA-Z0-9-]+)", path)
        if session_match:
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")
            session_id = session_match.group(1)

            try:
                session = ckpt.get_session(session_id)
                if not session:
                    return self.send_error(404, "训练会话不存在")
                return self.send(200, session)
            except Exception as e:
                return self.send_error(500, f"训练会话查询失败: {e}")

        if path == "/api/v2/training/checkpoints":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                session_id = query.get("sessionId", [None])[0]

                if not session_id:
                    raise ValueError("sessionId 参数必填")

                checkpoints = ckpt.list_checkpoints(session_id)
                return self.send(200, {"checkpoints": checkpoints, "count": len(checkpoints)})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"检查点列表查询失败: {e}")

        if path == "/api/v2/training/pause-history":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                session_id = query.get("sessionId", [None])[0]

                if not session_id:
                    raise ValueError("sessionId 参数必填")

                history = ckpt.get_pause_history(session_id)
                return self.send(200, {"history": history, "count": len(history)})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"暂停历史查询失败: {e}")

        # GRPO trajectory APIs (v2.0 B13) - GET methods
        if path == "/api/v2/grpo/runs":
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                limit = int(query.get("limit", ["50"])[0])

                runs = traj.list_runs(limit=limit)
                return self.send(200, {"runs": runs, "count": len(runs)})
            except Exception as e:
                return self.send_error(500, f"GRPO 运行列表查询失败: {e}")

        run_match = re.fullmatch(r"/api/v2/grpo/runs/([a-zA-Z0-9-]+)", path)
        if run_match:
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")
            run_id = run_match.group(1)

            try:
                run = traj.get_run(run_id)
                if not run:
                    return self.send_error(404, "GRPO 运行不存在")
                return self.send(200, run)
            except Exception as e:
                return self.send_error(500, f"GRPO 运行查询失败: {e}")

        if path == "/api/v2/grpo/trajectory":
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                run_id = query.get("runId", [None])[0]

                if not run_id:
                    raise ValueError("runId 参数必填")

                trajectory = traj.get_trajectory(run_id)
                return self.send(200, {"trajectory": trajectory, "count": len(trajectory)})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"轨迹查询失败: {e}")

        # Memory profiling APIs (v2.0 B14) - GET methods
        if path == "/api/v2/memory/experiments":
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                limit = int(query.get("limit", ["50"])[0])

                experiments = profiler.list_experiments(limit=limit)
                return self.send(200, {"experiments": experiments, "count": len(experiments)})
            except Exception as e:
                return self.send_error(500, f"实验列表查询失败: {e}")

        experiment_match = re.fullmatch(r"/api/v2/memory/experiments/([a-zA-Z0-9-]+)", path)
        if experiment_match:
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")
            experiment_id = experiment_match.group(1)

            try:
                experiment = profiler.get_experiment(experiment_id)
                if not experiment:
                    return self.send_error(404, "实验不存在")
                return self.send(200, experiment)
            except Exception as e:
                return self.send_error(500, f"实验查询失败: {e}")

        if path == "/api/v2/memory/time-series":
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                profile_id = query.get("profileId", [None])[0]
                limit = int(query.get("limit", ["1000"])[0])

                if not profile_id:
                    raise ValueError("profileId 参数必填")

                samples = profiler.get_memory_time_series(profile_id, limit=limit)
                return self.send(200, {"samples": samples, "count": len(samples)})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"时间序列查询失败: {e}")

        # Go-live rehearsal APIs (v2.0 B15) - GET methods
        if path == "/api/v2/rehearsal/plans":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                limit = int(query.get("limit", ["50"])[0])

                plans = rehearsal.list_plans(limit=limit)
                return self.send(200, {"plans": plans, "count": len(plans)})
            except Exception as e:
                return self.send_error(500, f"演练计划列表查询失败: {e}")

        plan_match = re.fullmatch(r"/api/v2/rehearsal/plans/([a-zA-Z0-9-]+)", path)
        if plan_match:
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")
            plan_id = plan_match.group(1)

            try:
                plan = rehearsal.get_plan(plan_id)
                if not plan:
                    return self.send_error(404, "演练计划不存在")
                return self.send(200, plan)
            except Exception as e:
                return self.send_error(500, f"演练计划查询失败: {e}")

        if path == "/api/v2/rehearsal/steps":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                plan_id = query.get("planId", [None])[0]

                if not plan_id:
                    raise ValueError("planId 参数必填")

                steps = rehearsal.get_steps(plan_id)
                return self.send(200, {"steps": steps, "count": len(steps)})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"步骤查询失败: {e}")

        if path == "/api/v2/rehearsal/readiness-summary":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                plan_id = query.get("planId", [None])[0]

                if not plan_id:
                    raise ValueError("planId 参数必填")

                summary = rehearsal.get_readiness_summary(plan_id)
                return self.send(200, summary)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"就绪摘要查询失败: {e}")

        # Nightly verification APIs (v2.0 B07)
        if path == "/api/v2/nightly/reports":
            import nightly_verification

            verifier = nightly_verification.get_nightly_verification(DATA / "nightly.db")

            try:
                from urllib.parse import parse_qs
                query = parse_qs(urlsplit(self.path).query)
                pool_id = query.get("poolId", [None])[0]
                limit = int(query.get("limit", ["30"])[0])

                reports = verifier.list_nightly_reports(pool_id=pool_id, limit=limit)
                return self.send(200, {"reports": reports, "count": len(reports)})
            except Exception as e:
                return self.send_error(500, f"夜间报告查询失败: {e}")

        nightly_report_match = re.fullmatch(
            r"/api/v2/nightly/reports/([a-z0-9-]+)/(\d{4}-\d{2}-\d{2})", path
        )
        if nightly_report_match:
            import nightly_verification

            verifier = nightly_verification.get_nightly_verification(DATA / "nightly.db")
            pool_id = nightly_report_match.group(1)
            night_date = nightly_report_match.group(2)

            try:
                report = verifier.get_nightly_report(pool_id, night_date)
                if not report:
                    return self.send_error(404, "夜间报告不存在")
                return self.send(200, report)
            except Exception as e:
                return self.send_error(500, f"夜间报告查询失败: {e}")

        if path == "/api/v2/nightly/verify":
            import nightly_verification

            verifier = nightly_verification.get_nightly_verification(DATA / "nightly.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                night_date = body.get("nightDate")

                if not pool_id or not night_date:
                    raise ValueError("poolId 和 nightDate 必填")

                result = verifier.verify_night_cycle(pool_id, night_date)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"夜间验证失败: {e}")

        if path == "/api/v2/nightly/generate-report":
            import nightly_verification

            verifier = nightly_verification.get_nightly_verification(DATA / "nightly.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                night_date = body.get("nightDate")

                if not pool_id or not night_date:
                    raise ValueError("poolId 和 nightDate 必填")

                report = verifier.generate_nightly_report(pool_id, night_date)
                return self.send(200, report)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"报告生成失败: {e}")

        if path == "/api/cluster/jobs":
            return self.cluster_jobs_list()
        if path == "/api/cluster/job-template":
            template = json.loads(
                Path(__file__)
                .with_name("training-template.json")
                .read_text(encoding="utf-8")
            )
            if CLUSTER:
                template["metadata"]["namespace"] = CLUSTER[1]
            return self.send(200, template)
        workers = re.fullmatch(
            r"/api/cluster/jobs/([a-z0-9][a-z0-9.-]{0,252)/workers"
            r"(?:/([a-z0-9][a-z0-9.-]{0,252})/log)?",
            path,
        )
        if workers:
            return self.cluster_workers(workers[1], workers[2])
        if path == "/api/benchmark/progress":
            with LOCK:
                progress = {"active": bool(BENCHMARK_PROGRESS), **BENCHMARK_PROGRESS}
            return self.send(200, progress)
        benchmark_run = re.fullmatch(r"/api/benchmark/([a-f0-9]{32})", path)
        if benchmark_run:
            record = _get_store().get_benchmark(benchmark_run[1])
            if record is None:
                return self.send_error(404, "找不到已保存的压测结果")
            return self.send(200, record)
        if path == "/api/benchmark":
            history = [
                r
                for r in _get_store().list_benchmarks()
                if isinstance(r.get("createdAt"), str)
                and isinstance(r.get("result"), dict)
            ]
            history.reverse()  # list_benchmarks() is created_at asc; newest first as before
            page, page_size = self.page()
            return self.send(200, self.paginate(history, page, page_size))
        if path == "/api/model-services":
            return self.model_services_list()
        if path == "/models":
            return self.send(
                200,
                Path(__file__).with_name("models.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/benchmark":
            return self.send(
                200,
                Path(__file__).with_name("benchmark.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/cluster":
            return self.send(
                200,
                Path(__file__).with_name("cluster.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/tidal":
            return self.send(
                200,
                Path(__file__).with_name("tidal.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/tidal-scheduler":
            return self.send(
                200,
                Path(__file__).with_name("tidal-scheduler.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/pod-resources":
            return self.send(
                200,
                Path(__file__).with_name("pod-resources.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/intents":
            return self.send(
                200,
                Path(__file__).with_name("intents.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/v21":
            return self.send(
                200,
                Path(__file__).with_name("v21.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/evaluation":
            return self.send(
                200,
                Path(__file__).with_name("evaluation.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/monitoring":
            return self.send(
                200,
                Path(__file__).with_name("monitoring.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/nodes":
            return self.send(
                200,
                (Path(__file__).with_name("static") / "nodes.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/model-chain":
            return self.send(
                200,
                (Path(__file__).with_name("static") / "model-chain.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/":
            return self.send(
                200,
                Path(__file__).with_name("index.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/api/jobs":
            jobs = _get_store().list_jobs()
            jobs.sort(key=lambda job: job["createdAt"], reverse=True)
            page, page_size = self.page()
            return self.send(200, self.paginate(jobs, page, page_size))
        parts = path.split("/")
        if len(parts) == 4 and parts[1:3] == ["api", "jobs"] and valid_id(parts[3]):
            job = _get_store().get_job(parts[3])
            if job is not None:
                job["resumeStep"] = resumable_step(job)
                log = DATA / parts[3] / "worker.log"  # worker.log stays a file
                job["log"] = (
                    log.read_text(encoding="utf-8", errors="replace")
                    if log.is_file()
                    else ""
                )
                return self.send(200, job)
        # 模型版本仓库
        if path == "/api/models":
            return self.model_repo_list_handler()
        model_detail = re.fullmatch(
            r"/api/models/([a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?)", path
        )
        if model_detail:
            return self.model_repo_detail(model_detail[1])
        # 压测报告
        benchmark_report = re.fullmatch(r"/api/benchmark/([a-f0-9]{32})/report", path)
        if benchmark_report:
            return self.benchmark_report(benchmark_report[1])
        # 作业模板库
        if path == "/api/templates":
            return self.template_list_handler()
        template_detail = re.fullmatch(
            r"/api/templates/([a-z0-9][a-z0-9-]{0,62}[a-z0-9])", path
        )
        if template_detail:
            return self.template_get_handler(template_detail[1])
        # 容量记录
        if path == "/api/capacity":
            return self.capacity_list_handler()
        capacity_detail = re.fullmatch(r"/api/capacity/([0-9a-f]{12})", path)
        if capacity_detail:
            return self.capacity_get_handler(capacity_detail[1])
        # 推理节点池（代理到 Go gateway 管理 API）
        if path == "/api/inference-nodes":
            return self.proxy_to_gateway("GET", "/api/inference-nodes")
        node_detail = re.fullmatch(
            r"/api/inference-nodes/([a-zA-Z0-9_-]+)(?:/(probe))?", path
        )
        if node_detail:
            suffix = "/probe" if node_detail[2] else ""
            return self.proxy_to_gateway(
                "GET", f"/api/inference-nodes/{node_detail[1]}{suffix}"
            )
        if path == "/api/route-decisions":
            return self.proxy_to_gateway("GET", "/api/route-decisions")
        # 推理模型列表代理（SSE 不需要，普通 JSON）
        if path == "/v1/models":
            return self.proxy_to_gateway("GET", "/v1/models")
        # 算子兼容性矩阵（M2）
        if path == "/api/compat/matrix":
            return self.proxy_to_gateway("GET", "/api/compat/matrix")
        if path == "/nodes":
            return self.send(
                200,
                (Path(__file__).with_name("static") / "nodes.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        if path == "/inference":
            data = (Path(__file__).with_name("static") / "inference.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        if path == "/trace":
            return self.send(
                200,
                (Path(__file__).with_name("static") / "trace.html").read_bytes(),
                "text/html; charset=utf-8",
            )
        # 潮汐决策追溯（只读，数据来源为 Go 侧写入的 data/decisions.json）
        if path == "/api/decisions":
            return self.decisions_list_handler()
        decision_detail = re.fullmatch(r"/api/decisions/([0-9a-f]{16,64})", path)
        if decision_detail:
            return self.decision_detail_handler(decision_detail[1])
        self.send_error(404, "找不到作业或接口")

    # ------------------------------------------------------------------
    # 潮汐决策追溯（只读 data/decisions.json，由 Go 侧写入）
    # ------------------------------------------------------------------
    def decisions_list_handler(self):
        """List decision records with optional filters and pagination."""
        query = parse_qs(urlsplit(self.path).query)
        items = load_decisions()
        trigger = query.get("trigger", [None])[0]
        status = query.get("status", [None])[0]
        frm = query.get("from", [None])[0]
        to = query.get("to", [None])[0]
        if trigger:
            items = [d for d in items if d.get("trigger") == trigger]
        if status:
            items = [d for d in items if d.get("status") == status]
        if frm:
            from_ts = parse_decision_ts(frm)
            if from_ts is not None:
                items = [
                    d
                    for d in items
                    if (parse_decision_ts(d.get("timestamp")) or 0) >= from_ts
                ]
        if to:
            to_ts = parse_decision_ts(to)
            if to_ts is not None:
                items = [
                    d
                    for d in items
                    if (parse_decision_ts(d.get("timestamp")) or 0) <= to_ts
                ]
        items.sort(key=lambda d: d.get("timestamp") or "", reverse=True)
        page, page_size = self.page()
        return self.send(200, self.paginate(items, page, page_size))

    def decision_detail_handler(self, decision_id):
        """Return a single decision record by id, or 404."""
        record = find_decision(decision_id)
        if record is None:
            return self.send_error(404, "找不到决策记录")
        return self.send(200, record)

    def model_services(self, submit=False):
        from model_service import (
            LABEL,
            cluster_service,
            deployment,
            service_matches_deployment,
        )

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        command = self.kube_command()
        http = kube_http_available()
        try:
            body = None
            if submit:
                size = int(self.headers.get("Content-Length", "0"))
                if (
                    self.headers.get_content_type() != "application/json"
                    or not 0 < size <= 16384
                ):
                    raise ValueError("需要部署 JSON")
                manifest = deployment(json.loads(self.rfile.read(size)), CLUSTER[1])
                body = json.dumps(manifest).encode()
                if http:
                    payload = kube_http_create_deployment(manifest)
                    log("info", "deploy created", name=manifest["metadata"]["name"])
                    return self.send(201, payload)
                command += ["create", "-f", "-", "-o", "json"]
            else:
                if http:
                    payload = kube_http_deployments(LABEL)
                else:
                    command += ["get", "deployments", "-l", LABEL, "-o", "json"]
            if not http:
                result = subprocess.run(
                    command, input=body, capture_output=True, timeout=15
                )
                if result.returncode:
                    if submit:
                        log(
                            "error",
                            "deploy create failed",
                            name=manifest["metadata"]["name"],
                        )
                    return self.send_error(
                        502, result.stderr.decode(errors="replace").strip()
                    )
                payload = json.loads(result.stdout)
            if submit:
                log("info", "deploy created", name=manifest["metadata"]["name"])
            if not submit and payload.get("items"):
                if http:
                    by_name = {
                        item["metadata"]["name"]: item
                        for item in kube_http_services()["items"]
                    }
                    payload["serviceDiscoveryAvailable"] = True
                else:
                    services = subprocess.run(
                        self.kube_command() + ["get", "services", "-o", "json"],
                        capture_output=True,
                        timeout=15,
                    )
                    payload["serviceDiscoveryAvailable"] = services.returncode == 0
                    if services.returncode == 0:
                        by_name = {
                            item["metadata"]["name"]: item
                            for item in json.loads(services.stdout).get("items", [])
                        }
                if payload.get("serviceDiscoveryAvailable"):
                    for item in payload["items"]:
                        name = item["metadata"]["name"]
                        service = by_name.get(name)
                        if service and service_matches_deployment(
                            service, cluster_service(item)
                        ):
                            item["clusterAddress"] = f"{name}.{CLUSTER[1]}.svc:8000"
            return self.send(201 if submit else 200, payload)
        except (KeyError, TypeError, ValueError) as error:
            return self.send_error(400, str(error))
        except (OSError, subprocess.TimeoutExpired, KubeHTTPError) as error:
            return self.send_error(502, str(error))

    def model_services_list(self):
        """List deployments wrapped in the pagination envelope."""
        from model_service import LABEL, cluster_service, service_matches_deployment

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        command = self.kube_command() + [
            "get",
            "deployments",
            "-l",
            LABEL,
            "-o",
            "json",
        ]
        http = kube_http_available()
        try:
            if http:
                payload = kube_http_deployments(LABEL)
            else:
                result = subprocess.run(command, capture_output=True, timeout=15)
                if result.returncode:
                    return self.send_error(
                        502, result.stderr.decode(errors="replace").strip()
                    )
                payload = json.loads(result.stdout)
            items = payload.get("items", [])
            if items:
                if http:
                    by_name = {
                        item["metadata"]["name"]: item
                        for item in kube_http_services()["items"]
                    }
                else:
                    services = subprocess.run(
                        self.kube_command() + ["get", "services", "-o", "json"],
                        capture_output=True,
                        timeout=15,
                    )
                    by_name = {}
                    if services.returncode == 0:
                        by_name = {
                            item["metadata"]["name"]: item
                            for item in json.loads(services.stdout).get("items", [])
                        }
                for item in items:
                    name = item["metadata"]["name"]
                    service = by_name.get(name)
                    if service and service_matches_deployment(
                        service, cluster_service(item)
                    ):
                        item["clusterAddress"] = f"{name}.{CLUSTER[1]}.svc:8000"
            page, page_size = self.page()
            return self.send(200, self.paginate(items, page, page_size))
        except (OSError, subprocess.TimeoutExpired, KubeHTTPError) as error:
            return self.send_error(502, str(error))

    def expose_model(self, name):
        from model_service import (
            LABEL,
            NAME,
            cluster_service,
            service_matches_deployment,
        )

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        if not NAME.fullmatch(name):
            return self.send_error(400, "部署名称无效")
        command = self.kube_command()
        http = kube_http_available()
        try:
            if http:
                deployed = kube_http_deployment(name)
            else:
                result = subprocess.run(
                    command + ["get", "deployment", name, "-o", "json"],
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
                deployed = json.loads(result.stdout)
            metadata = deployed["metadata"]
            if metadata.get("labels", {}).get(LABEL) != name or metadata.get(
                "deletionTimestamp"
            ):
                return self.send_error(409, "仅可为有效的平台部署创建服务")
            manifest = cluster_service(deployed)
            address = f"{name}.{CLUSTER[1]}.svc:8000"

            def get_existing():
                if http:
                    return kube_http_service(name, ignore_not_found=True)
                result = subprocess.run(
                    command
                    + ["get", "service", name, "--ignore-not-found", "-o", "json"],
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
                return json.loads(result.stdout) if result.stdout.strip() else None

            existing = get_existing()
            if existing is None:
                if http:
                    try:
                        kube_http_create_service(manifest)
                    except KubeHTTPError:
                        existing = get_existing()
                        if existing is None:
                            raise
                else:
                    try:
                        subprocess.run(
                            command + ["create", "-f", "-", "-o", "json"],
                            input=json.dumps(manifest).encode(),
                            capture_output=True,
                            timeout=15,
                            check=True,
                        )
                    except subprocess.CalledProcessError:
                        existing = get_existing()
                        if existing is None:
                            raise
                    else:
                        return self.send(201, {"address": address})
            if not service_matches_deployment(existing, manifest):
                return self.send_error(
                    409, "同名服务已存在，但归属或路由配置与当前部署不匹配"
                )
            return self.send(200, {"address": address})
        except (
            OSError,
            subprocess.SubprocessError,
            ValueError,
            KeyError,
            KubeHTTPError,
        ) as error:
            stderr = getattr(error, "stderr", None)
            return self.send_error(
                502, stderr.decode(errors="replace").strip() if stderr else str(error)
            )

    def scale_model(self, name):
        from model_service import LABEL, NAME

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not NAME.fullmatch(name) or not 0 < size <= 1024:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            current, target = data["current"], data["target"]
            if any(
                type(value) is not int or not 1 <= value <= 16
                for value in (current, target)
            ):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.send_error(400, "当前和目标副本数必须是 1–16 的整数")

        command = self.kube_command()
        http = kube_http_available()
        try:
            if http:
                deployment = kube_http_deployment(name)
            else:
                result = subprocess.run(
                    command + ["get", "deployment", name, "-o", "json"],
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
                deployment = json.loads(result.stdout)
            meta = deployment["metadata"]
            if (
                meta.get("labels", {}).get(LABEL) != name
                or meta.get("deletionTimestamp")
                or deployment["spec"]["replicas"] != current
            ):
                return self.send_error(409, "部署状态已变化，请刷新后重试")
            if http:
                kube_http_scale_deployment(
                    name, target, current, meta.get("resourceVersion", "")
                )
            else:
                subprocess.run(
                    command
                    + [
                        "scale",
                        "deployment",
                        name,
                        f"--current-replicas={current}",
                        f"--resource-version={meta['resourceVersion']}",
                        f"--replicas={target}",
                    ],
                    capture_output=True,
                    timeout=15,
                    check=True,
                )
            log(
                "info",
                "deploy scaled",
                name=name,
                from_replicas=current,
                to_replicas=target,
            )
            return self.send(202, {"desiredReplicas": target})
        except (
            OSError,
            subprocess.SubprocessError,
            ValueError,
            KeyError,
            KubeHTTPError,
        ) as error:
            stderr = getattr(error, "stderr", None)
            return self.send_error(
                502, stderr.decode(errors="replace").strip() if stderr else str(error)
            )

    def stop_model(self, name):
        from model_service import LABEL, NAME

        if not CLUSTER:
            return self.send_error(503, "请先配置 Kubernetes context 和命名空间")
        if not NAME.fullmatch(name):
            return self.send_error(400, "部署名称无效")
        command = self.kube_command() + [
            "delete",
            "deployments",
            "-l",
            f"{LABEL}={name}",
            "--field-selector",
            f"metadata.name={name}",
            "--cascade=foreground",
            "--wait=false",
        ]
        try:
            if kube_http_available():
                kube_http_delete_deployments(f"{LABEL}={name}")
            else:
                result = subprocess.run(command, capture_output=True, timeout=15)
                if result.returncode:
                    log("error", "deploy delete failed", name=name)
                    return self.send_error(
                        502, result.stderr.decode(errors="replace").strip()
                    )
            log("info", "deploy delete requested", name=name)
            return self.send(202, {"accepted": True})
        except (OSError, subprocess.TimeoutExpired, KubeHTTPError) as error:
            return self.send_error(502, str(error))

    def kube_command(self):
        # Inject KUBECONFIG into process env so all kubectl subprocesses pick it up.
        with LOCK:
            kc = CLUSTER_CONFIG.get("kubeconfig")
        if kc:
            os.environ["KUBECONFIG"] = kc
        return [
            "kubectl",
            "--context",
            CLUSTER[0],
            "-n",
            CLUSTER[1],
            "--request-timeout=10s",
        ]

    def benchmark(self):
        from benchmark import measure

        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求")
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 8192:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            ttft_limit_ms = data.get("ttftLimitMs")
            if ttft_limit_ms is not None and (
                type(ttft_limit_ms) not in (int, float)
                or not 1 <= ttft_limit_ms <= 60000
            ):
                raise ValueError
            target_rps = data.get("targetRps")
            if target_rps is not None and (
                type(target_rps) not in (int, float) or not 1 <= target_rps <= 100
            ):
                raise ValueError
            service = data.get("service", "")
            from model_service import NAME

            if not isinstance(service, str) or (
                service and not NAME.fullmatch(service)
            ):
                raise ValueError
            model, prompt, count, concurrency, max_tokens = (
                data[key]
                for key in ("model", "prompt", "count", "concurrency", "maxTokens")
            )
            prompts = [prompt] if isinstance(prompt, str) else prompt
            if (
                not isinstance(prompts, list)
                or not 1 <= len(prompts) <= 64
                or any(
                    not isinstance(text, str) or not text.strip() for text in prompts
                )
            ):
                raise ValueError
            if (
                not isinstance(model, str)
                or not model.strip()
                or type(count) is not int
                or type(concurrency) is not int
                or type(max_tokens) is not int
                or not len(prompts) <= count <= 64
                or not 1 <= concurrency <= min(count, 16)
                or not 1 <= max_tokens <= 1024
            ):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.send_error(400, "请检查模型、提示词、请求数、并发和生成长度")
        if not (CLUSTER if service else INFERENCE_URL):
            return self.send_error(503, "未配置目标集群或推理 URL")
        if not BENCHMARK_LOCK.acquire(blocking=False):
            return self.send_error(409, "已有推理测试正在执行")
        run_id = uuid.uuid4().hex
        log(
            "info",
            "benchmark started",
            run_id=run_id,
            model=model,
            service=service or None,
            count=count,
            concurrency=concurrency,
        )
        with LOCK:
            BENCHMARK_CANCEL.clear()
            BENCHMARK_PROGRESS.update(
                runId=run_id,
                model=model,
                service=service or None,
                total=count,
                succeeded=0,
                failed=0,
                dropped=0,
                cancelled=0,
                cancelling=False,
            )

        def progress(outcome):
            with LOCK:
                BENCHMARK_PROGRESS[outcome] += 1

        forward = None
        try:
            url = INFERENCE_URL
            pool = None
            revision = None
            runtime_image = None
            runtime_args_sha256 = None
            accelerator_limits = None
            target_pod = None
            target_node = None
            accelerator_model = None
            runtime_image_id = None
            verified_manifest = False
            if service:
                from model_service import LABEL, VERIFY

                http = kube_http_available()
                if http:
                    deployed = kube_http_deployment(service)
                else:
                    config = subprocess.run(
                        self.kube_command()
                        + ["get", "deployment", service, "-o", "json"],
                        capture_output=True,
                        timeout=15,
                        check=True,
                    )
                    deployed = json.loads(config.stdout)
                pool = (
                    deployed.get("spec", {})
                    .get("template", {})
                    .get("spec", {})
                    .get("nodeSelector", {})
                    .get("traininfer.io/accelerator")
                )
                revision = (
                    deployed["metadata"]
                    .get("annotations", {})
                    .get("traininfer.io/model-revision")
                )
                containers = (
                    deployed.get("spec", {})
                    .get("template", {})
                    .get("spec", {})
                    .get("containers", [])
                )
                runtime = next(
                    (item for item in containers if item.get("name") == "inference"), {}
                )
                runtime_image = runtime.get("image")
                if runtime:
                    limits = runtime.get("resources", {}).get("limits", {})
                    accelerator_limits = {
                        name: str(quantity)
                        for name, quantity in sorted(limits.items())
                        if "/" in name
                    }
                    runtime_args_sha256 = hashlib.sha256(
                        json.dumps(
                            [runtime.get("command") or [], runtime.get("args") or []],
                            ensure_ascii=False,
                            separators=(",", ":"),
                        ).encode("utf-8")
                    ).hexdigest()
                if (
                    deployed["metadata"].get("labels", {}).get(LABEL) != service
                    or deployed.get("status", {}).get("readyReplicas", 0) < 1
                ):
                    return self.send_error(409, "模型部署未就绪")
                if (
                    deployed["metadata"]
                    .get("annotations", {})
                    .get("traininfer.io/served-model")
                    != model
                ):
                    return self.send_error(409, "压测模型名与部署记录不一致")
                deployment_meta = deployed["metadata"]
                revision_id = deployment_meta.get("annotations", {}).get(
                    "deployment.kubernetes.io/revision"
                )
                if http:
                    sets = [
                        {"kind": "ReplicaSet", **rs}
                        for rs in kube_http_replicasets(f"{LABEL}={service}")
                    ]
                    pods = [
                        {"kind": "Pod", **pod}
                        for pod in kube_http_pods(label=f"{LABEL}={service}")["items"]
                    ]
                    items = sets + pods
                else:
                    members = subprocess.run(
                        self.kube_command()
                        + [
                            "get",
                            "replicasets,pods",
                            "-l",
                            f"{LABEL}={service}",
                            "-o",
                            "json",
                        ],
                        capture_output=True,
                        timeout=15,
                        check=True,
                    )
                    items = json.loads(members.stdout)["items"]
                current_sets = {
                    item["metadata"]["uid"]
                    for item in items
                    if item["kind"] == "ReplicaSet"
                    and revision_id
                    and item["metadata"]
                    .get("annotations", {})
                    .get("deployment.kubernetes.io/revision")
                    == revision_id
                    and any(
                        owner.get("controller")
                        and owner.get("uid") == deployment_meta["uid"]
                        for owner in item["metadata"].get("ownerReferences", [])
                    )
                }
                ready_pods = [
                    item
                    for item in items
                    if item["kind"] == "Pod"
                    and not item["metadata"].get("deletionTimestamp")
                    and any(
                        owner.get("controller") and owner.get("uid") in current_sets
                        for owner in item["metadata"].get("ownerReferences", [])
                    )
                    and any(
                        condition.get("type") == "Ready"
                        and condition.get("status") == "True"
                        for condition in item.get("status", {}).get("conditions", [])
                    )
                ]
                if not ready_pods:
                    return self.send_error(409, "当前部署版本没有可压测的就绪 Pod")
                selected = min(ready_pods, key=lambda item: item["metadata"]["name"])
                verified_manifest = (
                    bool(revision)
                    and deployment_meta.get("annotations", {}).get(
                        "traininfer.io/verified-manifest"
                    )
                    == "true"
                    and any(
                        status.get("name") == "verify-model"
                        and status.get("state", {})
                        .get("terminated", {})
                        .get("exitCode")
                        == 0
                        for status in selected.get("status", {}).get(
                            "initContainerStatuses", []
                        )
                    )
                    and any(
                        container.get("name") == "verify-model"
                        and container.get("command")
                        == ["python", "-c", VERIFY, revision]
                        for container in selected.get("spec", {}).get(
                            "initContainers", []
                        )
                    )
                )
                target_pod = selected["metadata"]["name"]
                target_node = selected.get("spec", {}).get("nodeName")
                if target_node:
                    try:
                        if http:
                            node = kube_http_node(target_node)
                            accelerator_model = (
                                node.get("metadata", {}).get("labels") or {}
                            ).get("traininfer.io/accelerator-model") or None
                        else:
                            node_model = subprocess.run(
                                self.kube_command()
                                + [
                                    "get",
                                    "node",
                                    target_node,
                                    "-o",
                                    r"jsonpath={.metadata.labels.traininfer\.io/accelerator-model}",
                                ],
                                capture_output=True,
                                timeout=3,
                                check=True,
                            )
                            accelerator_model = (
                                node_model.stdout.decode("utf-8").strip() or None
                            )
                    except (OSError, subprocess.SubprocessError, KubeHTTPError):
                        pass  # Node inventory is optional for namespace-scoped operators.
                runtime_image_id = next(
                    (
                        container.get("imageID")
                        for container in selected.get("status", {}).get(
                            "containerStatuses", []
                        )
                        if container.get("name") == "inference"
                    ),
                    None,
                )
                forward = subprocess.Popen(
                    self.kube_command()
                    + [
                        "port-forward",
                        "--address",
                        "127.0.0.1",
                        f"pod/{target_pod}",
                        ":8000",
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                output = queue.Queue()

                def read_output():
                    for line in forward.stdout:
                        match = re.match(
                            r"Forwarding from 127\.0\.0\.1:(\d+) -> 8000", line
                        )
                        if match:
                            output.put(match[1])
                    output.put(None)

                reader = threading.Thread(target=read_output, daemon=True)
                reader.start()
                port = output.get(timeout=15)
                if port is None:
                    return self.send_error(502, "无法建立模型端口转发")
                url = f"http://127.0.0.1:{port}/v1/chat/completions"
            options = {"target_rps": target_rps} if target_rps is not None else {}
            if ttft_limit_ms is not None:
                options["ttft_limit_ms"] = ttft_limit_ms
            result = measure(
                url,
                model,
                prompt,
                count,
                concurrency,
                max_tokens,
                on_progress=progress,
                cancel_event=BENCHMARK_CANCEL,
                **options,
            )
            now = datetime.now(timezone.utc)
            record = {
                "runId": run_id,
                "createdAt": now.isoformat(),
                "model": model,
                "service": service or None,
                "pool": pool,
                "modelRevision": revision,
                "runtimeImage": runtime_image,
                "verifiedManifest": verified_manifest,
                "concurrency": concurrency,
                "maxTokens": max_tokens,
                "runtimeArgsSha256": runtime_args_sha256,
                "acceleratorLimits": accelerator_limits,
                "targetPod": target_pod,
                "targetNode": target_node,
                "acceleratorModel": accelerator_model,
                "runtimeImageId": runtime_image_id,
                "modelVerificationSource": "pod-init-container"
                if verified_manifest
                else None,
                "requestSha256": hashlib.sha256(
                    (
                        prompts[0]
                        if len(prompts) == 1
                        else json.dumps(prompts, ensure_ascii=False)
                    ).encode()
                ).hexdigest(),
                "promptCount": len(prompts),
                "result": result,
            }
            with LOCK:
                _get_store().save_benchmark(run_id, record)
        except (
            OSError,
            subprocess.SubprocessError,
            queue.Empty,
            KeyError,
            ValueError,
            KubeHTTPError,
        ) as error:
            return self.send_error(502, str(error) or "模型端口转发超时")
        finally:
            try:
                if forward is not None:
                    if forward.poll() is None:
                        forward.kill()
                    forward.wait()
                    reader.join()
                    forward.stdout.close()
            finally:
                with LOCK:
                    BENCHMARK_PROGRESS.clear()
                BENCHMARK_LOCK.release()
        self.send(
            200,
            {
                **result,
                "runId": run_id,
                "service": service or None,
                "pool": pool,
                "modelRevision": revision,
                "runtimeImage": runtime_image,
                "runtimeArgsSha256": runtime_args_sha256,
                "acceleratorLimits": accelerator_limits,
                "targetPod": target_pod,
                "targetNode": target_node,
                "acceleratorModel": accelerator_model,
                "runtimeImageId": runtime_image_id,
                "modelVerificationSource": record["modelVerificationSource"],
                "verifiedManifest": verified_manifest,
            },
        )
        BENCHMARKS_TOTAL.inc()
        log(
            "info",
            "benchmark completed",
            run_id=run_id,
            model=model,
            service=service or None,
            count=count,
        )

    def resume_job(self, job_id):
        with LOCK:
            if ACTIVE:
                return self.send_error(409, "当前已有运行中的本地作业")
            job = _get_store().get_job(job_id)
            if job is None:
                return self.send_error(404, "找不到作业")
            checkpoint = resumable_step(job)
            if checkpoint is None:
                return self.send_error(409, "没有可续跑的检查点或已达到目标步数")
            job["status"] = "已提交"
            job.pop("exitCode", None)
            save(job)
            ACTIVE[job_id] = (job, None)
            response = job.copy()
            threading.Thread(target=run, args=(job, checkpoint), daemon=True).start()
        return self.send(202, response)

    def do_POST(self):
        started = time.perf_counter()
        path = urlsplit(self.path).path
        try:
            self._do_post_inner()
        finally:
            self._record_request(started, path)

    def _do_post_inner(self):
        if not self.guard():
            return
        path = urlsplit(self.path).path
        if not origin_allowed(self.headers.get("Origin")):
            return self.send_error(403, "仅限本机控制台提交", _audit=path)
        if path == "/api/cluster/config":
            return self.cluster_config_post()
        if path == "/api/cluster/verl-jobs":
            return self.submit_verl()
        verl_stop = re.fullmatch(r"/api/cluster/verl-jobs/([^/]+)/stop", path)
        if verl_stop:
            return self.stop_verl(verl_stop[1])
        if path == "/api/cluster/tidal-preview":
            return self.tidal_preview()
        if path == "/api/model-services":
            return self.model_services(submit=True)
        verl_resume = re.fullmatch(r"/api/cluster/verl-jobs/([^/]+)/resume", path)
        if verl_resume:
            return self.resume_verl(verl_resume[1])
        model_stop = re.fullmatch(r"/api/model-services/([^/]+)/stop", path)
        if model_stop:
            return self.stop_model(model_stop[1])
        model_expose = re.fullmatch(r"/api/model-services/([^/]+)/expose", path)
        if model_expose:
            return self.expose_model(model_expose[1])
        model_scale = re.fullmatch(r"/api/model-services/([^/]+)/scale", path)
        if model_scale:
            return self.scale_model(model_scale[1])
        if path == "/api/benchmark":
            return self.benchmark()
        # 推理节点池 POST（注册节点 / 路由预览 / 探活）
        if path == "/api/inference-nodes":
            return self.proxy_to_gateway("POST", "/api/inference-nodes")
        node_probe = re.fullmatch(r"/api/inference-nodes/([a-zA-Z0-9_-]+)/probe", path)
        if node_probe:
            return self.proxy_to_gateway(
                "POST", f"/api/inference-nodes/{node_probe[1]}/probe"
            )
        if path == "/api/route/preview":
            return self.proxy_to_gateway("POST", "/api/route/preview")
        if path == "/api/compat/check":
            return self.proxy_to_gateway("POST", "/api/compat/check")
        # 潮汐编排（K8s 训推切换）
        if path == "/api/tidal/orchestrate":
            return self.tidal_orchestrate()
        if path == "/api/tidal/inference/deploy":
            return self.tidal_inference_deploy()
        if path == "/api/tidal/inference/stop":
            return self.tidal_inference_stop()
        if path == "/api/tidal/training/start":
            return self.tidal_training_start()
        if path == "/api/tidal/evaluate":
            return self.tidal_evaluate()
        # HandoffPolicy validation and time window API (POST methods)
        if path == "/api/tidal/policy/validate":
            import handoff_policy
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))
                is_valid, errors = handoff_policy.validate_handoff_policy(body)
                return self.send(200, {"valid": is_valid, "errors": errors})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"策略验证失败: {e}")
        if path == "/api/tidal/policy/time-window":
            import handoff_policy
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))
                result = handoff_policy.check_time_window(body)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"时间窗口计算失败: {e}")

        # v2.1 HandoffPolicy management API (POST)
        if path == "/api/v2/handoff-policies":
            import handoff_policy
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 65536:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Create policy from request
                policy = handoff_policy.HandoffPolicy.from_dict(body)

                # Validate policy
                if not policy.is_valid():
                    errors = policy.get_validation_errors()
                    return self.send_error(400, f"策略验证失败: {', '.join(errors)}")

                # Save policy
                store = handoff_policy.get_handoff_policy_store()
                success = store.save_policy(policy)

                if success:
                    return self.send(201, {"message": "策略创建成功", "policy": policy.to_dict()})
                else:
                    return self.send_error(409, "策略版本已存在")

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"策略创建失败: {e}")

        # v2.1 Handoff operations API (POST)
        if path == "/api/v2/handoffs":
            # Issue 11: 对齐 SOLUTION.md 契约。
            #   输入: {poolId, target, expectedPolicyRevision, reason, expiresAt}
            #         （sourceUid/targetUid/policyHash/night 可选，缺省时由
            #           target 推导或按当前时间生成）
            #   输出: 202 {operationId, phase: "ACCEPTED", poolId, requestId, statusUrl}
            #         （终态重放 200；受理型写入统一 202 + Location 指向查询地址）
            #   错误: 409 ACTIVE_OPERATION / STALE_POLICY / KEY_REUSED /
            #         OWNER_CONFLICT；422 WINDOW_CLOSED / INSUFFICIENT_BUDGET；
            #         503 OBSERVATION_STALE
            #   Idempotency-Key 必填；同键重试返回同一操作，禁止生成新键盲试。
            import handoff_executor
            import handoff_policy
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                target = body.get("target")
                expected_revision = body.get("expectedPolicyRevision")
                reason = body.get("reason", "")
                expires_at = body.get("expiresAt")

                if not pool_id:
                    raise ValueError("poolId 必填")
                if not target:
                    raise ValueError("target 必填")

                # Issue #3 fix: 验证 target 必须是合法值（video 或 text）
                if target not in ("video", "text"):
                    raise ValueError(f"target 必须是 'video' 或 'text'，收到: {target}")

                # Issue #3 fix: 验证 expiresAt 不能是过去时间（防止提交已过期的意图）
                if expires_at:
                    try:
                        # 使用全局导入的 datetime 和 timezone，避免局部导入遮蔽
                        expires_dt = datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
                        if expires_dt.tzinfo is None:
                            expires_dt = expires_dt.replace(tzinfo=timezone.utc)
                        now = datetime.now(timezone.utc)
                        if expires_dt < now:
                            raise ValueError(f"expiresAt 不能是过去时间: {expires_at}")
                    except ValueError as e:
                        if "过去时间" in str(e):
                            raise
                        raise ValueError(f"expiresAt 格式无效: {expires_at}")

                idempotency_key = self.headers.get("Idempotency-Key")
                if not idempotency_key:
                    return self._handoff_error(
                        400, "MISSING_IDEMPOTENCY_KEY",
                        "缺少 Idempotency-Key 头；受理型写入必须幂等",
                        retryable=False,
                    )

                # 解析策略：expectedPolicyRevision 乐观锁 + 策略存在性/版本校验。
                store = handoff_policy.get_handoff_policy_store()
                policies = store.list_policies()
                policy = None
                for item in policies:
                    candidate = store.get_policy(
                        item["name"], item["namespace"], item["revision"]
                    )
                    if candidate and candidate.spec.pool_ref == pool_id:
                        policy = candidate
                        break
                if policy is None:
                    return self._handoff_error(
                        422, "WINDOW_CLOSED",
                        f"池 {pool_id} 无可用交接策略（策略缺失或 poolRef 不匹配）",
                        retryable=False,
                    )
                if expected_revision is not None and policy.revision != expected_revision:
                    return self._handoff_error(
                        409, "STALE_POLICY",
                        f"策略版本不一致：期望 {expected_revision}，当前 {policy.revision}",
                        retryable=True,
                    )

                # 兼容字段：允许旧字段直接提交（sourceUid/targetUid/policyHash）。
                source_uid = body.get("sourceUid") or f"src-{pool_id}"
                target_uid = body.get("targetUid") or f"tgt-{pool_id}"
                policy_hash = body.get("policyHash") or f"sha256:{policy.revision}"
                night = body.get("night") or datetime.now().strftime("%Y-%m-%d")
                deadline = expires_at or body.get("deadline") or (
                    datetime.now() + timedelta(hours=2)
                ).isoformat() + "Z"

                request_id = f"req-{uuid.uuid4().hex[:12]}"

                # Create handoff operation
                executor = handoff_executor.get_handoff_executor()
                operation = executor.create_operation(
                    pool_id=pool_id,
                    night=night,
                    mode=policy.spec.mode,
                    source_uid=source_uid,
                    target_uid=target_uid,
                    policy_hash=policy_hash,
                    deadline=deadline,
                    expected_policy_revision=expected_revision,
                    request_id=request_id,
                    target=target,
                    reason=reason,
                    expires_at=expires_at,
                    idempotency_key=idempotency_key,
                )

                status_url = f"/api/v2/handoffs/{operation.operation_id}"
                # 终态重放 200（同键重试返回已存在操作）。
                if operation.phase in (
                    handoff_executor.HandoffPhase.SUCCEEDED,
                    handoff_executor.HandoffPhase.FAILED,
                    handoff_executor.HandoffPhase.ROLLED_BACK,
                    handoff_executor.HandoffPhase.CANCELLED,
                ):
                    return self.send(
                        200,
                        {
                            "operationId": operation.operation_id,
                            "phase": operation.phase.value,
                            "poolId": operation.pool_id,
                            "requestId": operation.request_id or request_id,
                            "statusUrl": status_url,
                        },
                        headers={"Location": status_url},
                    )
                return self.send(
                    202,
                    {
                        "operationId": operation.operation_id,
                        "phase": "ACCEPTED",
                        "poolId": operation.pool_id,
                        "requestId": operation.request_id or request_id,
                        "statusUrl": status_url,
                    },
                    headers={"Location": status_url},
                )

            except ValueError as e:
                # Issue #3 fix: KEY_REUSED 必须返回 409 Conflict，不是 400
                if "KEY_REUSED" in str(e):
                    return self._handoff_error(
                        409, "KEY_REUSED", str(e), retryable=False
                    )
                # ACTIVE_OPERATION: 同池同晚重复提交
                if "ACTIVE_OPERATION" in str(e):
                    return self._handoff_error(
                        409, "ACTIVE_OPERATION", str(e), retryable=True
                    )
                # 输入验证错误：target/expiresAt 等参数错误
                if any(keyword in str(e) for keyword in ["target", "expiresAt", "过去时间", "格式无效"]):
                    return self._handoff_error(400, "BAD_REQUEST", str(e), retryable=False)
                return self._handoff_error(400, "BAD_REQUEST", str(e), retryable=False)
            except Exception as e:
                return self.send_error(500, f"交接操作创建失败: {e}")

        # v2.1 Device sampling API (POST)
        if path == "/api/v2/devices/samples":
            import device_sampler
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 16384:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract sample data
                device_uuid = body.get("deviceUuid")
                node_uid = body.get("nodeUid")
                busy_pct = body.get("busyPct")
                memory_bytes = body.get("memoryBytes")
                power_w = body.get("powerW")
                temperature_c = body.get("temperatureC")
                owner = body.get("owner")
                quality = body.get("quality", "good")

                if not all([device_uuid, node_uid, busy_pct is not None, memory_bytes is not None, power_w is not None]):
                    raise ValueError("缺少必需字段")

                # Create and record sample
                sampler = device_sampler.get_device_sampler()
                sample = device_sampler.DeviceSample(
                    sample_id=f"sample-{uuid.uuid4().hex[:12]}",
                    device_uuid=device_uuid,
                    node_uid=node_uid,
                    sample_at=datetime.utcnow().isoformat() + "Z",
                    collector_id="api",
                    busy_pct=float(busy_pct),
                    memory_bytes=int(memory_bytes),
                    power_w=float(power_w),
                    temperature_c=float(temperature_c) if temperature_c is not None else 0.0,
                    owner=owner,
                    quality=quality,
                    metadata=body.get("metadata", {}),
                )

                success = sampler.record_sample(sample)

                if success:
                    return self.send(201, {"message": "设备样本记录成功", "sample": sample.to_dict()})
                else:
                    return self.send(200, {"message": "重复样本，已忽略"})

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"设备样本记录失败: {e}")

        # v2.1 Cost calculation API (POST)
        if path == "/api/v2/cost/calculate":
            import cost_calculator
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                pool_id = body.get("poolId")
                night = body.get("night")
                baseline_id = body.get("baselineId")

                if not all([pool_id, night]):
                    raise ValueError("缺少必需字段")

                # Calculate value report
                calculator = cost_calculator.get_cost_calculator()
                report = calculator.calculate_value_report(
                    pool_id=pool_id,
                    night=night,
                    baseline_id=baseline_id,
                )

                return self.send(200, {"report": report.to_dict()})

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"成本计算失败: {e}")

        # v2.1 Video workflow registration API (POST)
        if path == "/api/v2/video/workflows":
            import video_workflow
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 16384:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                workflow_id = body.get("workflowId")
                name = body.get("name")
                description = body.get("description", "")
                estimated_duration = body.get("estimatedDuration", 3600)
                resource_requirements = body.get("resourceRequirements", {})

                if not all([workflow_id, name]):
                    raise ValueError("缺少必需字段")

                # Create workflow spec
                # Note: Using default values for required fields
                spec = video_workflow.WorkflowSpec(
                    workflow_id=workflow_id,
                    workflow_hash=f"sha256:{workflow_id}",  # Generate hash
                    name=name,
                    description=description,
                    workflow_class=video_workflow.WorkflowClass.STANDARD,  # Default class
                    estimated_duration_seconds=estimated_duration,
                    required_vram_mb=resource_requirements.get("memoryGB", 16) * 1024,
                    required_gpu_model=resource_requirements.get("gpuModel"),
                    resolution=resource_requirements.get("resolution", "1920x1080"),
                    frame_count=resource_requirements.get("frameCount", 24),
                    fps=resource_requirements.get("fps", 24),
                    sampling_steps=resource_requirements.get("samplingSteps", 20),
                    model_digest=resource_requirements.get("modelDigest"),
                    plugin_versions=resource_requirements.get("pluginVersions", {}),
                )

                # Register workflow
                manager = video_workflow.get_video_workflow_manager()
                success = manager.register_workflow(spec)

                if success:
                    return self.send(201, {"message": "工作流注册成功", "workflowId": workflow_id})
                else:
                    return self.send(409, {"message": "工作流已存在"})

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"工作流注册失败: {e}")

        # v2.1 Video workflow API (POST)
        if path == "/api/v2/video/jobs":
            import video_workflow
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 16384:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                tenant_id = body.get("tenantId")
                workflow_id = body.get("workflowId")
                deadline = body.get("deadline")
                allow_defer = body.get("allowDefer", True)
                priority = body.get("priority", 0)
                is_probe = body.get("isProbe", False)

                if not all([tenant_id, workflow_id, deadline]):
                    raise ValueError("缺少必需字段")

                # Submit job
                manager = video_workflow.get_video_workflow_manager()
                job, decision = manager.submit_job(
                    tenant_id=tenant_id,
                    workflow_id=workflow_id,
                    deadline=deadline,
                    allow_defer=allow_defer,
                    priority=priority,
                    is_probe=is_probe,
                )

                if job:
                    return self.send(202, {
                        "message": "视频作业已提交",
                        "job": job.to_dict(),
                        "admissionDecision": decision.to_dict() if decision else None,
                    })
                else:
                    return self.send(422, {
                        "message": "作业未被接受",
                        "admissionDecision": decision.to_dict() if decision else None,
                    })

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"视频作业提交失败: {e}")

        # v2.1 Policy configuration API (POST)
        if path == "/api/v2/policies/config":
            import policy_evaluator
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 32768:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                policy_id = body.get("policyId")
                policy_type = body.get("policyType")
                name = body.get("name")
                description = body.get("description", "")
                enabled = body.get("enabled", True)
                config = body.get("config", {})

                if not all([policy_id, policy_type, name]):
                    raise ValueError("缺少必需字段")

                # Save policy config
                evaluator = policy_evaluator.get_policy_evaluator()
                ptype = policy_evaluator.PolicyType(policy_type)

                evaluator.save_policy_config(
                    policy_id=policy_id,
                    policy_type=ptype,
                    config=config,
                    is_active=enabled,
                )

                return self.send(200, {"policyId": policy_id, "status": "saved"})

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"策略配置保存失败: {e}")

        # v2.1 Policy evaluation API (POST)
        if path == "/api/v2/policies/evaluate":
            import policy_evaluator
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 32768:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                policy_id = body.get("policyId")
                start_time = body.get("startTime")
                end_time = body.get("endTime")
                evaluation_mode = body.get("evaluationMode", "observe")
                current_state = body.get("currentState")

                if not all([policy_id, start_time, end_time]):
                    raise ValueError("缺少必需字段")

                # Evaluate policy
                evaluator = policy_evaluator.get_policy_evaluator()
                mode = policy_evaluator.EvaluationMode(evaluation_mode)

                evaluation = evaluator.evaluate_policy(
                    policy_id=policy_id,
                    start_time=start_time,
                    end_time=end_time,
                    evaluation_mode=mode,
                    current_state=current_state,
                )

                return self.send(200, {"evaluation": evaluation.to_dict()})

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"策略评估失败: {e}")

        # v2.1 Shadow mode API (POST)
        if path == "/api/v2/shadow/sessions":
            import shadow_mode
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                policy_id = body.get("policyId")
                baseline_policy_id = body.get("baselinePolicyId")
                start_time = body.get("startTime")
                end_time = body.get("endTime")
                comparison_mode = body.get("comparisonMode", "parallel")
                sample_rate = body.get("sampleRate", 1.0)

                if not all([policy_id, start_time, end_time]):
                    raise ValueError("缺少必需字段")

                # Create shadow session
                shadow = shadow_mode.get_shadow_mode()
                session = shadow.create_session(
                    policy_id=policy_id,
                    baseline_policy_id=baseline_policy_id,
                    start_time=start_time,
                    end_time=end_time,
                    comparison_mode=comparison_mode,
                    sample_rate=sample_rate,
                )

                return self.send(201, {"session": session.to_dict()})

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"影子会话创建失败: {e}")

        # v2.1 Version management API (POST)
        if path == "/api/v2/versions/models":
            import version_manager
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 16384:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                version_id = body.get("versionId")
                model_name = body.get("modelName")
                base_weight_digest = body.get("baseWeightDigest")
                tokenizer_digest = body.get("tokenizerDigest")
                template_digest = body.get("templateDigest")
                precision = body.get("precision")
                format_type = body.get("format")

                if not all([version_id, model_name, base_weight_digest, tokenizer_digest, template_digest, precision, format_type]):
                    raise ValueError("缺少必需字段")

                # Create model version
                version = version_manager.ModelVersion(
                    version_id=version_id,
                    model_name=model_name,
                    base_weight_digest=base_weight_digest,
                    fine_tune_delta_digest=body.get("fineTuneDeltaDigest"),
                    tokenizer_digest=tokenizer_digest,
                    template_digest=template_digest,
                    precision=precision,
                    format=format_type,
                    conversion_manifest_ref=body.get("conversionManifestRef"),
                    conversion_digest=body.get("conversionDigest"),
                    base_weight_path=body.get("baseWeightPath"),
                    fine_tune_delta_path=body.get("fineTuneDeltaPath"),
                    tokenizer_path=body.get("tokenizerPath"),
                    template_path=body.get("templatePath"),
                    parent_version=body.get("parentVersion"),
                    created_at=datetime.utcnow().isoformat() + "Z",
                )

                # Register version
                manager = version_manager.get_version_manager()
                success, error = manager.register_model_version(version)

                if success:
                    return self.send(201, {"message": "模型版本注册成功", "version": version.to_dict()})
                else:
                    status = 409 if error == "VERSION_ALREADY_EXISTS" else 422
                    return self.send_error(status, error)

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"模型版本注册失败: {e}")

        # v2.1 Monitoring API (POST)
        if path == "/api/v2/monitoring/alerts":
            import monitoring_alerts
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                # Extract parameters
                name = body.get("name")
                severity = body.get("severity")
                summary = body.get("summary")
                description = body.get("description", "")
                pool_id = body.get("poolId")
                device_uuid = body.get("deviceUuid")
                operation_id = body.get("operationId")
                labels = body.get("labels", {})

                if not all([name, severity, summary]):
                    raise ValueError("缺少必需字段")

                # Create alert
                monitoring = monitoring_alerts.get_monitoring_alerts()
                alert_severity = monitoring_alerts.AlertSeverity(severity)

                alert, is_new = monitoring.create_alert(
                    name=name,
                    severity=alert_severity,
                    summary=summary,
                    description=description,
                    pool_id=pool_id,
                    device_uuid=device_uuid,
                    operation_id=operation_id,
                    labels=labels,
                )

                status_code = 201 if is_new else 200
                message = "告警创建成功" if is_new else "告警已更新"

                return self.send(status_code, {"message": message, "alert": alert.to_dict()})

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"告警创建失败: {e}")

        # Nightly verification APIs (v2.0 B07) - POST methods
        if path == "/api/v2/nightly/verify":
            import nightly_verification

            verifier = nightly_verification.get_nightly_verification(DATA / "nightly.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                night_date = body.get("nightDate")

                if not pool_id or not night_date:
                    raise ValueError("poolId 和 nightDate 必填")

                result = verifier.verify_night_cycle(pool_id, night_date)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"夜间验证失败: {e}")

        if path == "/api/v2/nightly/generate-report":
            import nightly_verification

            verifier = nightly_verification.get_nightly_verification(DATA / "nightly.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                night_date = body.get("nightDate")

                if not pool_id or not night_date:
                    raise ValueError("poolId 和 nightDate 必填")

                report = verifier.generate_nightly_report(pool_id, night_date)
                return self.send(200, report)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"报告生成失败: {e}")

        # Event store APIs (v2.0 B02) - POST methods
        if path == "/api/v2/events":
            import event_store

            store = event_store.get_event_store(DATA / "events.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 16384:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                event = store.commit_event(body)
                log("info", "event committed", event_id=event["id"], operation_id=event["operation_id"])
                return self.send(201, event, _audit=path)

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"事件提交失败: {e}")

        if path == "/api/v2/operations":
            import event_store

            store = event_store.get_event_store(DATA / "events.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                operation = store.create_operation(body)
                log("info", "operation created", operation_id=operation["operation_id"])
                return self.send(201, operation, _audit=path)

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"操作创建失败: {e}")

        # Pool state APIs (v2.0 B03) - POST methods
        if path == "/api/v2/pools":
            import pool_state

            manager = pool_state.get_pool_state_manager(DATA / "pool_state.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                if not pool_id:
                    raise ValueError("poolId 必填")

                desired_replicas = body.get("desiredReplicas", 0)
                state = manager.initialize_pool(pool_id, desired_replicas)
                log("info", "pool initialized", pool_id=pool_id)
                return self.send(201, state, _audit=path)

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"池初始化失败: {e}")

        # Device profiling APIs (v2.0 B09) - POST methods
        if path == "/api/v2/profiling/register":
            import device_profiling

            profiler = device_profiling.get_device_profiler(DATA / "profiling.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                required = ["profileId", "deviceModel", "vendor", "vramGb"]
                if not all(body.get(k) is not None for k in required):
                    raise ValueError(f"必填字段: {', '.join(required)}")

                result = profiler.register_device_profile(
                    profile_id=body["profileId"],
                    device_model=body["deviceModel"],
                    vendor=body["vendor"],
                    vram_gb=body["vramGb"],
                    compute_capability=body.get("computeCapability"),
                    peak_rps=body.get("peakRps"),
                    qualified_rps=body.get("qualifiedRps"),
                    latency_p50_ms=body.get("latencyP50Ms"),
                    latency_p99_ms=body.get("latencyP99Ms"),
                    power_watts=body.get("powerWatts"),
                    benchmark_data=body.get("benchmarkData"),
                )
                log("info", "device profile registered", profile_id=body["profileId"])
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"设备画像注册失败: {e}")

        if path == "/api/v2/profiling/baseline":
            import device_profiling

            profiler = device_profiling.get_device_profiler(DATA / "profiling.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                required = ["baselineId", "model", "deviceModel", "configHash", "qualifiedRps"]
                if not all(body.get(k) is not None for k in required):
                    raise ValueError(f"必填字段: {', '.join(required)}")

                result = profiler.record_baseline(
                    baseline_id=body["baselineId"],
                    model=body["model"],
                    device_model=body["deviceModel"],
                    config_hash=body["configHash"],
                    qualified_rps=body["qualifiedRps"],
                    sample_count=body.get("sampleCount", 1),
                    confidence_interval=body.get("confidenceInterval"),
                )
                log("info", "baseline recorded", baseline_id=body["baselineId"])
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"基线记录失败: {e}")

        if path == "/api/v2/profiling/recommend":
            import device_profiling

            profiler = device_profiling.get_device_profiler(DATA / "profiling.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                target_rps = body.get("targetRps")
                model = body.get("model")
                device_pool = body.get("devicePool")

                if not all([target_rps, model, device_pool]):
                    raise ValueError("targetRps, model, devicePool 必填")

                result = profiler.recommend_capacity(
                    target_rps=target_rps,
                    model=model,
                    device_pool=device_pool,
                    reserve_ratio=body.get("reserveRatio", 0.7),
                )
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"容量推荐失败: {e}")

        if path == "/api/v2/profiling/compare":
            import device_profiling

            profiler = device_profiling.get_device_profiler(DATA / "profiling.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 2048:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                model = body.get("model")
                device_models = body.get("deviceModels")

                if not model or not device_models:
                    raise ValueError("model 和 deviceModels 必填")

                result = profiler.compare_devices(model, device_models)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"设备对比失败: {e}")

        # Persistent queue APIs (v2.0 B10) - POST methods
        if path == "/api/v2/queue/submit":
            import persistent_queue

            queue = persistent_queue.get_persistent_queue(DATA / "queue.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 16384:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                required = ["tenant", "poolId", "workType", "payload"]
                if not all(body.get(k) is not None for k in required):
                    raise ValueError(f"必填字段: {', '.join(required)}")

                result = queue.submit_work(
                    tenant=body["tenant"],
                    pool_id=body["poolId"],
                    work_type=body["workType"],
                    payload=body["payload"],
                    priority=body.get("priority", 5),
                    deadline_at=body.get("deadlineAt"),
                    idempotency_key=body.get("idempotencyKey"),
                    max_retries=body.get("maxRetries", 3),
                )
                log("info", "work submitted", work_id=result["workId"], status=result["status"])
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"工作提交失败: {e}")

        if path == "/api/v2/queue/dequeue":
            import persistent_queue

            queue = persistent_queue.get_persistent_queue(DATA / "queue.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                if not pool_id:
                    raise ValueError("poolId 必填")

                limit = body.get("limit", 10)
                work_items = queue.dequeue_work(pool_id, limit=limit)
                log("info", "work dequeued", pool_id=pool_id, count=len(work_items))
                return self.send(200, {"workItems": work_items, "count": len(work_items)})
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"工作出队失败: {e}")

        if path == "/api/v2/queue/complete":
            import persistent_queue

            queue = persistent_queue.get_persistent_queue(DATA / "queue.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                work_id = body.get("workId")
                if not work_id:
                    raise ValueError("workId 必填")

                result = queue.complete_work(work_id, result=body.get("result"))
                log("info", "work completed", work_id=work_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"工作完成失败: {e}")

        if path == "/api/v2/queue/fail":
            import persistent_queue

            queue = persistent_queue.get_persistent_queue(DATA / "queue.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                work_id = body.get("workId")
                error_message = body.get("errorMessage")

                if not work_id or not error_message:
                    raise ValueError("workId 和 errorMessage 必填")

                result = queue.fail_work(work_id, error_message)
                log("info", "work failed", work_id=work_id, status=result["status"])
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"工作失败处理失败: {e}")

        if path == "/api/v2/queue/capacity":
            import persistent_queue

            queue = persistent_queue.get_persistent_queue(DATA / "queue.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 2048:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                pool_id = body.get("poolId")
                available_replicas = body.get("availableReplicas")
                total_replicas = body.get("totalReplicas")
                utilization = body.get("utilization")

                if not all([pool_id, available_replicas is not None,
                           total_replicas is not None, utilization is not None]):
                    raise ValueError("poolId, availableReplicas, totalReplicas, utilization 必填")

                result = queue.record_capacity_snapshot(
                    pool_id=pool_id,
                    available_replicas=available_replicas,
                    total_replicas=total_replicas,
                    utilization=utilization,
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"容量快照记录失败: {e}")

        # Historical replay APIs (v2.0 B11) - POST methods
        if path == "/api/v2/replay/sessions":
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                name = body.get("name")

                if not session_id or not name:
                    raise ValueError("sessionId 和 name 必填")

                result = replay.create_replay_session(
                    session_id=session_id,
                    name=name,
                    description=body.get("description"),
                    config=body.get("config"),
                )
                log("info", "replay session created", session_id=session_id)
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"回放会话创建失败: {e}")

        if path == "/api/v2/replay/start":
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                if not session_id:
                    raise ValueError("sessionId 必填")

                result = replay.start_replay(session_id)
                log("info", "replay started", session_id=session_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"回放启动失败: {e}")

        if path == "/api/v2/replay/import":
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 65536:  # 64KB for event lists
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                events = body.get("events")

                if not session_id or not events:
                    raise ValueError("sessionId 和 events 必填")

                result = replay.import_events(session_id, events)
                log("info", "events imported", session_id=session_id, count=len(events))
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"事件导入失败: {e}")

        if path == "/api/v2/replay/shadow":
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                event_id = body.get("eventId")
                decision_type = body.get("decisionType")
                primary_decision = body.get("primaryDecision")
                shadow_decision = body.get("shadowDecision")

                if not all([session_id, event_id, decision_type,
                           primary_decision, shadow_decision]):
                    raise ValueError("sessionId, eventId, decisionType, primaryDecision, shadowDecision 必填")

                result = replay.record_shadow_decision(
                    session_id=session_id,
                    event_id=event_id,
                    decision_type=decision_type,
                    primary_decision=primary_decision,
                    shadow_decision=shadow_decision,
                    context=body.get("context"),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"影子决策记录失败: {e}")

        if path == "/api/v2/replay/complete":
            import historical_replay

            replay = historical_replay.get_historical_replay(DATA / "replay.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                if not session_id:
                    raise ValueError("sessionId 必填")

                result = replay.complete_replay(session_id)
                log("info", "replay completed", session_id=session_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"回放完成失败: {e}")

        # Training checkpoint APIs (v2.0 B12) - POST methods
        if path == "/api/v2/training/sessions":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                job_id = body.get("jobId")
                model_name = body.get("modelName")

                if not all([session_id, job_id, model_name]):
                    raise ValueError("sessionId, jobId, modelName 必填")

                result = ckpt.create_session(
                    session_id=session_id,
                    job_id=job_id,
                    model_name=model_name,
                    total_steps=body.get("totalSteps"),
                    config=body.get("config"),
                )
                log("info", "training session created", session_id=session_id)
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"训练会话创建失败: {e}")

        if path == "/api/v2/training/checkpoint":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                step = body.get("step")
                checkpoint_path = body.get("checkpointPath")

                if not all([session_id, step is not None, checkpoint_path]):
                    raise ValueError("sessionId, step, checkpointPath 必填")

                result = ckpt.save_checkpoint(
                    session_id=session_id,
                    step=step,
                    checkpoint_path=checkpoint_path,
                    epoch=body.get("epoch"),
                    metadata=body.get("metadata"),
                    size_bytes=body.get("sizeBytes"),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"检查点保存失败: {e}")

        if path == "/api/v2/training/pause":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 2048:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                reason = body.get("reason", "manual_pause")

                if not session_id:
                    raise ValueError("sessionId 必填")

                result = ckpt.pause_training(
                    session_id=session_id,
                    reason=reason,
                    current_step=body.get("currentStep"),
                    details=body.get("details"),
                )
                log("info", "training paused", session_id=session_id, reason=reason)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"训练暂停失败: {e}")

        if path == "/api/v2/training/resume":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 2048:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                session_id = body.get("sessionId")
                if not session_id:
                    raise ValueError("sessionId 必填")

                result = ckpt.resume_training(
                    session_id=session_id,
                    checkpoint_id=body.get("checkpointId"),
                    reason=body.get("reason", "manual_resume"),
                )
                log("info", "training resumed", session_id=session_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"训练恢复失败: {e}")

        if path == "/api/v2/training/validate-checkpoint":
            import training_checkpoint

            ckpt = training_checkpoint.get_training_checkpoint(DATA / "checkpoints.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                checkpoint_id = body.get("checkpointId")
                if not checkpoint_id:
                    raise ValueError("checkpointId 必填")

                result = ckpt.validate_checkpoint(checkpoint_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"检查点验证失败: {e}")

        # GRPO trajectory APIs (v2.0 B13) - POST methods
        if path == "/api/v2/grpo/runs":
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                run_id = body.get("runId")
                session_id = body.get("sessionId")
                model_name = body.get("modelName")

                if not all([run_id, session_id, model_name]):
                    raise ValueError("runId, sessionId, modelName 必填")

                result = traj.create_run(
                    run_id=run_id,
                    session_id=session_id,
                    model_name=model_name,
                    base_model_version=body.get("baseModelVersion"),
                    training_version=body.get("trainingVersion"),
                    total_steps=body.get("totalSteps"),
                    config=body.get("config"),
                )
                log("info", "GRPO run created", run_id=run_id)
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"GRPO 运行创建失败: {e}")

        if path == "/api/v2/grpo/step":
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                run_id = body.get("runId")
                step = body.get("step")

                if not run_id or step is None:
                    raise ValueError("runId 和 step 必填")

                result = traj.record_step(
                    run_id=run_id,
                    step=step,
                    loss=body.get("loss"),
                    reward=body.get("reward"),
                    entropy=body.get("entropy"),
                    kl_divergence=body.get("klDivergence"),
                    gradient_norm=body.get("gradientNorm"),
                    learning_rate=body.get("learningRate"),
                    batch_size=body.get("batchSize"),
                    generation_stats=body.get("generationStats"),
                    metadata=body.get("metadata"),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"步骤记录失败: {e}")

        if path == "/api/v2/grpo/version":
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                version_id = body.get("versionId")
                run_id = body.get("runId")
                model_path = body.get("modelPath")

                if not all([version_id, run_id, model_path]):
                    raise ValueError("versionId, runId, modelPath 必填")

                result = traj.record_model_version(
                    version_id=version_id,
                    run_id=run_id,
                    model_path=model_path,
                    base_model_version=body.get("baseModelVersion"),
                    training_version=body.get("trainingVersion"),
                    step=body.get("step"),
                    lora_config=body.get("loraConfig"),
                    merged=body.get("merged", False),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"版本记录失败: {e}")

        if path == "/api/v2/grpo/check-consistency":
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                version_id = body.get("versionId")
                if not version_id:
                    raise ValueError("versionId 必填")

                result = traj.check_version_consistency(version_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"一致性检查失败: {e}")

        if path == "/api/v2/grpo/check-alignment":
            import grpo_trajectory

            traj = grpo_trajectory.get_grpo_trajectory(DATA / "grpo.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 2048:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                inference_version = body.get("inferenceVersion")
                training_version = body.get("trainingVersion")

                if not all([inference_version, training_version]):
                    raise ValueError("inferenceVersion 和 trainingVersion 必填")

                result = traj.check_inference_training_alignment(
                    inference_version=inference_version,
                    training_version=training_version,
                )
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"对齐检查失败: {e}")

        # Memory profiling APIs (v2.0 B14) - POST methods
        if path == "/api/v2/memory/experiments":
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                experiment_id = body.get("experimentId")
                name = body.get("name")

                if not experiment_id or not name:
                    raise ValueError("experimentId 和 name 必填")

                result = profiler.create_experiment(
                    experiment_id=experiment_id,
                    name=name,
                    description=body.get("description"),
                    config=body.get("config"),
                )
                log("info", "memory experiment created", experiment_id=experiment_id)
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"实验创建失败: {e}")

        if path == "/api/v2/memory/profile":
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                required = ["profileId", "experimentId", "workloadType",
                           "modelName", "deviceModel"]
                if not all(body.get(k) is not None for k in required):
                    raise ValueError(f"必填字段: {', '.join(required)}")

                result = profiler.record_memory_profile(
                    profile_id=body["profileId"],
                    experiment_id=body["experimentId"],
                    workload_type=body["workloadType"],
                    model_name=body["modelName"],
                    device_model=body["deviceModel"],
                    vram_allocated_mb=body.get("vramAllocatedMb"),
                    vram_reserved_mb=body.get("vramReservedMb"),
                    vram_peak_mb=body.get("vramPeakMb"),
                    cpu_memory_mb=body.get("cpuMemoryMb"),
                    gpu_utilization=body.get("gpuUtilization"),
                    batch_size=body.get("batchSize"),
                    sequence_length=body.get("sequenceLength"),
                    metadata=body.get("metadata"),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"内存画像记录失败: {e}")

        if path == "/api/v2/memory/sample":
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 2048:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                sample_id = body.get("sampleId")
                profile_id = body.get("profileId")
                vram_mb = body.get("vramMb")

                if not all([sample_id, profile_id, vram_mb is not None]):
                    raise ValueError("sampleId, profileId, vramMb 必填")

                result = profiler.record_memory_sample(
                    sample_id=sample_id,
                    profile_id=profile_id,
                    vram_mb=vram_mb,
                    cpu_mb=body.get("cpuMb"),
                    gpu_util=body.get("gpuUtil"),
                    allocated_bytes=body.get("allocatedBytes"),
                    reserved_bytes=body.get("reservedBytes"),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"内存样本记录失败: {e}")

        if path == "/api/v2/memory/compare":
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                experiment_id = body.get("experimentId")
                if not experiment_id:
                    raise ValueError("experimentId 必填")

                result = profiler.compare_workloads(experiment_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"负载对比失败: {e}")

        if path == "/api/v2/memory/complete":
            import memory_profiling

            profiler = memory_profiling.get_memory_profiler(DATA / "memory.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                experiment_id = body.get("experimentId")
                if not experiment_id:
                    raise ValueError("experimentId 必填")

                result = profiler.complete_experiment(experiment_id)
                log("info", "memory experiment completed", experiment_id=experiment_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"实验完成失败: {e}")

        # Go-live rehearsal APIs (v2.0 B15) - POST methods
        if path == "/api/v2/rehearsal/plans":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                plan_id = body.get("planId")
                name = body.get("name")
                version = body.get("version")

                if not all([plan_id, name, version]):
                    raise ValueError("planId, name, version 必填")

                result = rehearsal.create_plan(
                    plan_id=plan_id,
                    name=name,
                    version=version,
                    description=body.get("description"),
                    checklist=body.get("checklist"),
                )
                log("info", "rehearsal plan created", plan_id=plan_id)
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"演练计划创建失败: {e}")

        if path == "/api/v2/rehearsal/start":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                plan_id = body.get("planId")
                if not plan_id:
                    raise ValueError("planId 必填")

                result = rehearsal.start_rehearsal(plan_id)
                log("info", "rehearsal started", plan_id=plan_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"演练启动失败: {e}")

        if path == "/api/v2/rehearsal/step":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                step_id = body.get("stepId")
                plan_id = body.get("planId")
                step_number = body.get("stepNumber")
                name = body.get("name")

                if not all([step_id, plan_id, step_number, name]):
                    raise ValueError("stepId, planId, stepNumber, name 必填")

                result = rehearsal.add_step(
                    step_id=step_id,
                    plan_id=plan_id,
                    step_number=step_number,
                    name=name,
                    description=body.get("description"),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"步骤添加失败: {e}")

        if path == "/api/v2/rehearsal/execute-step":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                step_id = body.get("stepId")
                if not step_id:
                    raise ValueError("stepId 必填")

                result = rehearsal.execute_step(
                    step_id=step_id,
                    result=body.get("result"),
                    evidence=body.get("evidence"),
                    error_message=body.get("errorMessage"),
                )
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"步骤执行失败: {e}")

        if path == "/api/v2/rehearsal/rollback":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                execution_id = body.get("executionId")
                procedure_id = body.get("procedureId")
                plan_id = body.get("planId")

                if not all([execution_id, procedure_id, plan_id]):
                    raise ValueError("executionId, procedureId, planId 必填")

                result = rehearsal.execute_rollback(
                    execution_id=execution_id,
                    procedure_id=procedure_id,
                    plan_id=plan_id,
                )
                log("info", "rollback executed", execution_id=execution_id)
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"回退执行失败: {e}")

        if path == "/api/v2/rehearsal/readiness":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                check_id = body.get("checkId")
                plan_id = body.get("planId")
                category = body.get("category")
                name = body.get("name")
                status = body.get("status")

                if not all([check_id, plan_id, category, name, status]):
                    raise ValueError("checkId, planId, category, name, status 必填")

                result = rehearsal.record_readiness_check(
                    check_id=check_id,
                    plan_id=plan_id,
                    category=category,
                    name=name,
                    status=status,
                    details=body.get("details"),
                )
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"就绪检查记录失败: {e}")

        if path == "/api/v2/rehearsal/complete":
            import go_live_rehearsal

            rehearsal = go_live_rehearsal.get_go_live_rehearsal(DATA / "rehearsal.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                plan_id = body.get("planId")
                if not plan_id:
                    raise ValueError("planId 必填")

                result = rehearsal.complete_rehearsal(
                    plan_id=plan_id,
                    evidence=body.get("evidence"),
                )
                log("info", "rehearsal completed", plan_id=plan_id)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"演练完成失败: {e}")

        # Throughput metrics APIs (v2.0 B08) - POST methods
        if path == "/api/v2/throughput/calculate":
            import throughput_metrics

            metrics = throughput_metrics.get_throughput_metrics(DATA / "throughput.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                total_requests = body.get("totalRequests")
                successful_requests = body.get("successfulRequests")
                qualified_requests = body.get("qualifiedRequests")
                window_seconds = body.get("windowSeconds")

                if not all([total_requests is not None, successful_requests is not None,
                           qualified_requests is not None, window_seconds is not None]):
                    raise ValueError("totalRequests, successfulRequests, qualifiedRequests, windowSeconds 必填")

                result = metrics.calculate_throughput(
                    total_requests, successful_requests, qualified_requests, window_seconds
                )
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"吞吐计算失败: {e}")

        if path == "/api/v2/throughput/record":
            import throughput_metrics

            metrics = throughput_metrics.get_throughput_metrics(DATA / "throughput.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                required = ["runId", "poolId", "model", "device", "configHash",
                           "totalRequests", "successfulRequests", "qualifiedRequests", "windowSeconds"]
                if not all(body.get(k) is not None for k in required):
                    raise ValueError(f"必填字段: {', '.join(required)}")

                result = metrics.record_benchmark(
                    run_id=body["runId"],
                    pool_id=body["poolId"],
                    model=body["model"],
                    device=body["device"],
                    config_hash=body["configHash"],
                    total_requests=body["totalRequests"],
                    successful_requests=body["successfulRequests"],
                    qualified_requests=body["qualifiedRequests"],
                    window_seconds=body["windowSeconds"],
                    slo_id=body.get("sloId"),
                    source_marking=body.get("sourceMarking", "measured"),
                )
                log("info", "benchmark recorded", run_id=body["runId"])
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"基准记录失败: {e}")

        if path == "/api/v2/throughput/comparability":
            import throughput_metrics

            metrics = throughput_metrics.get_throughput_metrics(DATA / "throughput.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                run_id_1 = body.get("runId1")
                run_id_2 = body.get("runId2")

                if not run_id_1 or not run_id_2:
                    raise ValueError("runId1 和 runId2 必填")

                result = metrics.check_comparability(run_id_1, run_id_2)
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"可比性检查失败: {e}")

        if path == "/api/v2/throughput/recommend":
            import throughput_metrics

            metrics = throughput_metrics.get_throughput_metrics(DATA / "throughput.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 2048:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                target_rps = body.get("targetRps")
                if target_rps is None:
                    raise ValueError("targetRps 必填")

                result = metrics.recommend(
                    target_rps=target_rps,
                    slo_id=body.get("sloId"),
                    quality_constraint=body.get("qualityConstraint"),
                )
                return self.send(200, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"推荐失败: {e}")

        if path == "/api/v2/throughput/slo":
            import throughput_metrics

            metrics = throughput_metrics.get_throughput_metrics(DATA / "throughput.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                slo_id = body.get("sloId")
                name = body.get("name")
                criteria = body.get("criteria")

                if not all([slo_id, name, criteria]):
                    raise ValueError("sloId, name, criteria 必填")

                result = metrics.register_slo(slo_id, name, criteria)
                log("info", "SLO registered", slo_id=slo_id)
                return self.send(201, result)
            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"SLO 注册失败: {e}")

        # Intent inbox API: POST /api/intents (submit intent)
        if path == "/api/intents":
            import intent_store

            store = intent_store.get_intent_store(DATA / "intents.db")

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 4096:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))

                tenant = body.get("tenant", "default")
                pool = body.get("pool", "sdmai-physical-0")
                intent_type = body.get("intent_type", "handoff")
                target = body.get("target", "")
                idempotency_key = body.get("idempotency_key")
                metadata = body.get("metadata")

                if not target:
                    raise ValueError("target 字段必填")

                intent = store.submit_intent(
                    tenant=tenant,
                    pool=pool,
                    intent_type=intent_type,
                    target=target,
                    idempotency_key=idempotency_key,
                    metadata=metadata,
                )

                log("info", "intent submitted", intent_id=intent['id'], type=intent_type, target=target)
                return self.send(201, intent, _audit=path)

            except ValueError as e:
                return self.send_error(400, str(e))
            except Exception as e:
                return self.send_error(500, f"意图提交失败: {e}")

        # K3s-based tidal scheduling (text/video GPU switching)
        if path == "/api/tidal/scheduler/handoff":
            import tidal_scheduler

            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024:
                    raise ValueError("请求体过大或为空")
                body = json.loads(self.rfile.read(size))
                target = body.get("target", "video")
                result = tidal_scheduler.trigger_manual_handoff(target)
                if "error" in result:
                    return self.send_error(400, result["error"])
                return self.send(200, result, _audit=path)
            except Exception as e:
                return self.send_error(502, f"手动切换失败: {e}")
        # 推理转发代理（SSE 流式透传，页面同源访问）
        if path in ("/v1/chat/completions", "/v1/completions"):
            return self.proxy_inference(path)
        cancel_benchmark = re.fullmatch(r"/api/benchmark/([a-f0-9]{32})/cancel", path)
        if cancel_benchmark:
            with LOCK:
                active = (
                    BENCHMARK_PROGRESS.get("runId") == cancel_benchmark[1]
                    and sum(
                        BENCHMARK_PROGRESS[key]
                        for key in ("succeeded", "failed", "dropped", "cancelled")
                    )
                    < BENCHMARK_PROGRESS["total"]
                )
                if active:
                    BENCHMARK_PROGRESS["cancelling"] = True
                    BENCHMARK_CANCEL.set()
            if active:
                return self.send(202, {"cancelling": True}, _audit=path)
            return self.send_error(409, "该压测已结束或已切换", _audit=path)
        if path.startswith("/api/cluster/"):
            self._audit = path
            return self.cluster(path, submit=path == "/api/cluster/jobs")
        parts = path.split("/")
        if (
            len(parts) == 5
            and parts[1:3] == ["api", "jobs"]
            and valid_id(parts[3])
            and parts[4] == "resume"
        ):
            return self.resume_job(parts[3])
        if len(parts) == 5 and parts[1:3] == ["api", "jobs"] and parts[4] == "cancel":
            with LOCK:
                item = ACTIVE.get(parts[3])
                if item is None:
                    return self.send_error(409, "作业已结束或已中断", _audit=path)
                job, process = item
                if process is not None and process.poll() is not None:
                    return self.send_error(409, "Worker 已退出", _audit=path)
                job["status"] = "取消中"
                save(job)
                if process is not None:
                    # C. Graceful cancel: SIGTERM first, SIGKILL only after a
                    # grace period. Runs off the request thread so the API
                    # returns 202 immediately; the monitor finalizes the
                    # "已取消" status when the process actually exits.
                    threading.Thread(
                        target=self._cancel_worker,
                        args=(job, process),
                        daemon=True,
                    ).start()
                log("info", "job cancel requested", job_id=parts[3], name=job["name"])
                return self.send(202, job, _audit=path)
        # 模型版本仓库
        if path == "/api/models":
            return self.model_repo_register()
        model_status = re.fullmatch(
            r"/api/models/([a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?)/versions/([a-z0-9]+)",
            path,
        )
        if model_status:
            return self.model_repo_update_status(model_status[1], model_status[2])
        # 作业模板库
        if path == "/api/templates":
            return self.template_save_handler()
        # 容量记录
        if path == "/api/capacity":
            return self.capacity_create_handler()
        if path != "/api/jobs":
            return self.send_error(404, "找不到接口", _audit=path)
        if self.headers.get_content_type() != "application/json":
            return self.send_error(415, "需要 JSON 请求", _audit=path)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            name, steps, device, workload = (
                data[key] for key in ("name", "steps", "device", "workload")
            )
            if not (
                isinstance(name, str)
                and 1 <= len(name.strip()) <= 80
                and type(steps) is int
                and 1 <= steps <= 200
                and device in ("cpu", "cuda", "cuda-split")
                and workload in ("RL", "OfflineTrain")
                and (device != "cuda-split" or workload == "RL")
            ):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.send_error(
                400, "请检查名称、设备、运行类型和步数（1–200）", _audit=path
            )
        idem_key = self.headers.get("Idempotency-Key")
        if idem_key and not IDEMPOTENCY_KEY_RE.fullmatch(idem_key):
            return self.send_error(
                400, "Idempotency-Key 无效（1–128 位，字母数字开头）", _audit=path
            )
        if idem_key:
            with LOCK:
                cached = _get_store().get_idempotency(idem_key)
                if cached is not None and not _idempotency_alive(cached):
                    cached = None
            if cached is not None:
                return self.send(
                    200,
                    cached["body"],
                    headers={"Idempotent-Replayed": "true"},
                    _audit=(path, "job=" + idem_key + " replayed"),
                )
        with LOCK:
            if ACTIVE:
                return self.send_error(409, "当前已有运行中的本地作业", _audit=path)
            job = {
                "id": uuid.uuid4().hex,
                "name": name.strip(),
                "steps": steps,
                "device": device,
                "workload": workload,
                "status": "已提交",
                "createdAt": datetime.now(timezone.utc).isoformat(),
            }
            (DATA / job["id"]).mkdir()
            save(job)
            ACTIVE[job["id"]] = (job, None)
            update_job_gauges()
            response = job.copy()
            threading.Thread(target=run, args=(job,), daemon=True).start()
            if idem_key:
                _get_store().set_idempotency(
                    idem_key,
                    {"status": 202, "body": response, "timestamp": time.time()},
                )
        log(
            "info",
            "job submitted",
            job_id=job["id"],
            name=name.strip(),
            device=device,
            workload=workload,
            steps=steps,
        )
        self.send(202, response, _audit=(path, "job=" + job["name"]))

    def _cancel_worker(self, job, process):
        """SIGTERM the worker, wait up to 10 s, then SIGKILL if still alive.

        Only performs the signal/wait. The worker's ``run()`` thread is the
        single source of truth for the final status: it observes the status is
        still ``取消中`` when the process exits and finalizes it to ``已取消``
        (plus PID cleanup and gauge updates) in one place, avoiding a
        status-write race between this thread and ``run()``.
        """
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            log(
                "warn",
                "worker did not exit after SIGTERM, sending SIGKILL",
                job_id=job["id"],
                name=job["name"],
            )
            process.kill()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass

    def do_PUT(self):
        started = time.perf_counter()
        path = urlsplit(self.path).path
        try:
            self._do_put_inner()
        finally:
            self._record_request(started, path)

    def _do_put_inner(self):
        if not self.guard():
            return
        path = urlsplit(self.path).path
        if not origin_allowed(self.headers.get("Origin")):
            return self.send_error(403, "仅限本机控制台提交", _audit=path)
        # 推理节点更新（下线/上线/修改配置）
        node_update = re.fullmatch(r"/api/inference-nodes/([a-zA-Z0-9_-]+)", path)
        if node_update:
            return self.proxy_to_gateway(
                "PUT", f"/api/inference-nodes/{node_update[1]}"
            )
        self.send_error(404, "找不到接口")

    def do_DELETE(self):
        started = time.perf_counter()
        path = urlsplit(self.path).path
        try:
            self._do_delete_inner()
        finally:
            self._record_request(started, path)

    def _do_delete_inner(self):
        if not self.guard():
            return
        path = urlsplit(self.path).path
        template_delete_route = re.fullmatch(
            r"/api/templates/([a-z0-9][a-z0-9-]{0,62}[a-z0-9])", path
        )
        if template_delete_route:
            return self.template_delete_handler(template_delete_route[1])
        # 容量记录
        capacity_delete_route = re.fullmatch(r"/api/capacity/([0-9a-f]{12})", path)
        if capacity_delete_route:
            return self.capacity_delete_handler(capacity_delete_route[1])
        # 推理节点移除
        node_delete = re.fullmatch(r"/api/inference-nodes/([a-zA-Z0-9_-]+)", path)
        if node_delete:
            return self.proxy_to_gateway(
                "DELETE", f"/api/inference-nodes/{node_delete[1]}"
            )
        self.send_error(404, "找不到接口")


def resumable_step(job):
    if job["status"] not in {"已取消", "已中断", "失败"}:
        return None
    folder = DATA / job["id"] / "checkpoints" / job["id"]
    steps = [
        int(path.name[5:])
        for path in folder.glob("step-*")
        if path.name[5:].isdigit()
        and (path / "committed").is_file()
        and (path / "manifest.json").is_file()
    ]
    latest = max(steps, default=0)
    return latest if 0 < latest < job["steps"] else None


def valid_id(value):
    return len(value) == 32 and all(char in "0123456789abcdef" for char in value)


# ---------------------------------------------------------------------------
# 潮汐决策追溯 (data/decisions.json，由 Go operator 写入，本侧只读)
# ---------------------------------------------------------------------------
def _decisions_path():
    return DATA / "decisions.json"


def parse_decision_ts(value):
    """Parse an ISO-8601 timestamp to epoch seconds; None when unparseable."""
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def load_decisions():
    """Read all decision records from data/decisions.json.

    Accepts either a JSON array or an object with an "items"/"records" list.
    Returns [] when the file is missing or malformed (the Go side writes it).
    """
    path = _decisions_path()
    if not path.is_file():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if isinstance(data, list):
        records = data
    elif isinstance(data, dict):
        records = data.get("items") or data.get("records") or []
    else:
        records = []
    return [record for record in records if isinstance(record, dict)]


def find_decision(decision_id):
    """Return the decision record with the given id, or None."""
    for record in load_decisions():
        if record.get("id") == decision_id:
            return record
    return None


# ---------------------------------------------------------------------------
# 模型版本仓库 (DATA/models/<name>/manifest.json)
# ---------------------------------------------------------------------------
MODEL_NAME_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$")
VALID_MODEL_STATUSES = {"candidate", "verified", "deprecated"}


def model_repo_list():
    """Return all models with version counts."""
    return [
        {
            "name": manifest.get("name"),
            "versionCount": len(manifest.get("versions", [])),
            "createdAt": manifest.get("createdAt"),
        }
        for manifest in _get_store().list_models()
        if isinstance(manifest, dict)
    ]


def model_repo_get(name):
    """Return the manifest + version list for a model, or None."""
    return _get_store().get_model(name)


def model_repo_register(name, revision, source_job, notes):
    """Register a new model version. Returns the updated manifest."""
    now = datetime.now(timezone.utc).isoformat()
    manifest = _get_store().get_model(name)
    if manifest is None:
        manifest = {"name": name, "createdAt": now, "versions": []}
    # Check for duplicate revision
    for v in manifest.get("versions", []):
        if v.get("revision") == revision:
            return None  # duplicate
    manifest["versions"].append(
        {
            "version": f"v{len(manifest['versions']) + 1}",
            "revision": revision,
            "sourceJob": source_job,
            "status": "candidate",
            "notes": notes,
            "createdAt": now,
        }
    )
    manifest["updatedAt"] = now
    _get_store().save_model(name, manifest)
    return manifest


def model_repo_set_status(name, version, status):
    """Update a version's status. Returns updated manifest or None."""
    manifest = _get_store().get_model(name)
    if manifest is None:
        return None
    for v in manifest.get("versions", []):
        if v.get("version") == version:
            v["status"] = status
            manifest["updatedAt"] = datetime.now(timezone.utc).isoformat()
            _get_store().save_model(name, manifest)
            return manifest
    return None


# ---------------------------------------------------------------------------
# 压测报告生成
# ---------------------------------------------------------------------------
def generate_report(result, meta):
    """Generate a benchmark report dict from a result + metadata."""
    now = datetime.now(timezone.utc).isoformat()
    metrics = {}
    for key in ("ttftMs", "latencyMs", "tpotMs"):
        vals = result.get(key)
        if isinstance(vals, dict):
            metrics[key] = {p: vals.get(p) for p in ("p50", "p95", "p99")}
        else:
            metrics[key] = None
    metrics["requestsPerSecond"] = result.get("requestsPerSecond")
    metrics["outputTokensPerSecond"] = result.get("outputTokensPerSecond")
    metrics["sloGoodputRps"] = result.get("sloGoodputRps")
    metrics["succeeded"] = result.get("succeeded")
    metrics["failed"] = result.get("failed")
    metrics["dropped"] = result.get("dropped")
    metrics["cancelled"] = result.get("cancelled")

    # SLO assessment
    slo_met = None
    if result.get("ttftLimitMs") is not None and result.get("withinSlo") is not None:
        slo_met = (
            result["withinSlo"] >= result.get("requests", 0)
            and result.get("requests", 0) > 0
        )

    # Conclusion + suggestions
    suggestions = []
    if result.get("cancelled", 0) > 0:
        suggestions.append("压测被取消，结果仅覆盖部分请求")
    if slo_met is False:
        suggestions.append("TTFT SLO 未达标，建议降低并发或增加副本")
    if result.get("failed", 0) > 0:
        suggestions.append(f"有 {result['failed']} 个请求失败，请检查推理服务日志")
    lat_p99 = (result.get("latencyMs") or {}).get("p99")
    if lat_p99 and lat_p99 > 5000:
        suggestions.append("P99 延迟偏高，建议增加副本或优化模型加载")
    ttft_p99 = (result.get("ttftMs") or {}).get("p99")
    if ttft_p99 and ttft_p99 > 3000:
        suggestions.append("TTFT P99 偏高，建议检查排队延迟或预热")

    report = {
        "meta": {
            "generatedAt": now,
            "runId": result.get("runId") or (meta or {}).get("runId"),
            "model": (meta or {}).get("model") or result.get("model"),
            "service": (meta or {}).get("service"),
            "pool": (meta or {}).get("pool"),
            "runtimeImage": (meta or {}).get("runtimeImage"),
            "createdAt": (meta or {}).get("createdAt"),
            "concurrency": (meta or {}).get("concurrency"),
            "maxTokens": (meta or {}).get("maxTokens"),
        },
        "metrics": metrics,
        "slo": {
            "limitMs": result.get("ttftLimitMs"),
            "met": slo_met,
            "withinSlo": result.get("withinSlo"),
        },
        "conclusion": {
            "status": "cancelled"
            if result.get("cancelled", 0) > 0
            else ("pass" if slo_met is not False else "fail"),
            "suggestions": suggestions,
        },
    }
    return report


def format_report_text(report):
    """Format a report dict as human-readable markdown text."""
    lines = []
    meta = report.get("meta", {})
    metrics = report.get("metrics", {})
    slo = report.get("slo", {})
    conclusion = report.get("conclusion", {})

    lines.append("# 压测报告")
    lines.append("")
    lines.append("## 元信息")
    lines.append(f"- 运行 ID: {meta.get('runId', '—')}")
    lines.append(f"- 模型: {meta.get('model', '—')}")
    lines.append(f"- 部署: {meta.get('service') or '外部端点'}")
    lines.append(f"- 设备池: {meta.get('pool') or '—'}")
    lines.append(f"- 镜像: {meta.get('runtimeImage') or '—'}")
    lines.append(f"- 压测时间: {meta.get('createdAt') or '—'}")
    lines.append(f"- 报告生成: {meta.get('generatedAt', '—')}")
    lines.append(f"- 并发: {meta.get('concurrency', '—')}")
    lines.append(f"- 最大生成 token: {meta.get('maxTokens', '—')}")
    lines.append("")
    lines.append("## 指标")
    lines.append("")
    lines.append("| 指标 | P50 | P95 | P99 |")
    lines.append("|------|-----|-----|-----|")
    for label, key in [
        ("TTFT (ms)", "ttftMs"),
        ("延迟 (ms)", "latencyMs"),
        ("TPOT (ms)", "tpotMs"),
    ]:
        vals = metrics.get(key)
        if vals:
            lines.append(
                f"| {label} | {vals.get('p50', '—')} | {vals.get('p95', '—')} | {vals.get('p99', '—')} |"
            )
        else:
            lines.append(f"| {label} | — | — | — |")
    lines.append("")
    lines.append(f"- 请求吞吐: {metrics.get('requestsPerSecond', '—')} req/s")
    lines.append(f"- 输出吞吐: {metrics.get('outputTokensPerSecond', '—')} tok/s")
    lines.append(f"- SLO Goodput: {metrics.get('sloGoodputRps', '—')} req/s")
    lines.append(
        f"- 成功: {metrics.get('succeeded', '—')} / 失败: {metrics.get('failed', '—')} / "
        f"丢弃: {metrics.get('dropped', '—')} / 取消: {metrics.get('cancelled', '—')}"
    )
    lines.append("")
    lines.append("## SLO 判定")
    if slo.get("limitMs") is not None:
        status_text = "达标" if slo.get("met") else "未达标"
        lines.append(f"- TTFT 上限: {slo['limitMs']} ms → **{status_text}**")
    else:
        lines.append("- 未设置 SLO 上限")
    lines.append("")
    lines.append("## 结论")
    status_map = {"pass": "达标", "fail": "未达标", "cancelled": "已取消"}
    lines.append(
        f"- 状态: **{status_map.get(conclusion.get('status'), conclusion.get('status'))}**"
    )
    suggestions = conclusion.get("suggestions", [])
    if suggestions:
        lines.append("- 建议:")
        for s in suggestions:
            lines.append(f"  - {s}")
    else:
        lines.append("- 无额外建议")
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 作业模板库 (DATA/templates/<name>.json)
# ---------------------------------------------------------------------------
TEMPLATE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}[a-z0-9]$")

BUILTIN_TEMPLATES = {
    "cpu-rl-5steps": {
        "description": "CPU RL 5 步参考作业",
        "builtin": True,
        "body": {"name": "cpu-rl-ref", "steps": 5, "device": "cpu", "workload": "RL"},
    },
    "cpu-offline-10steps": {
        "description": "CPU 离线训练 10 步",
        "builtin": True,
        "body": {
            "name": "cpu-offline-ref",
            "steps": 10,
            "device": "cpu",
            "workload": "OfflineTrain",
        },
    },
    "cuda-grpo-samecard": {
        "description": "CUDA 同卡 GRPO（需 GPU）",
        "builtin": True,
        "body": {
            "name": "cuda-grpo-same",
            "steps": 5,
            "device": "cuda",
            "workload": "RL",
        },
    },
    "cuda-grpo-split": {
        "description": "CUDA 双卡对照（需 GPU）",
        "builtin": True,
        "body": {
            "name": "cuda-grpo-split",
            "steps": 5,
            "device": "cuda-split",
            "workload": "RL",
        },
    },
}


def template_list():
    """Return all templates (builtin + user)."""
    templates = {}
    for name, tmpl in BUILTIN_TEMPLATES.items():
        templates[name] = {
            "name": name,
            "description": tmpl["description"],
            "builtin": True,
        }
    for data in _get_store().list_templates():
        if not isinstance(data, dict):
            continue
        name = data.get("name")
        if not name:
            continue
        templates[name] = {
            "name": name,
            "description": data.get("description", ""),
            "builtin": False,
        }
    return sorted(templates.values(), key=lambda t: (not t["builtin"], t["name"]))


def template_get(name):
    """Return a template's full content, or None."""
    if name in BUILTIN_TEMPLATES:
        return BUILTIN_TEMPLATES[name]
    return _get_store().get_template(name)


def template_save(name, body, description):
    """Save a user template. Returns True on success."""
    record = {
        "name": name,
        "description": description,
        "builtin": False,
        "body": body,
        "createdAt": datetime.now(timezone.utc).isoformat(),
    }
    _get_store().save_template(name, record)
    return True


def template_delete(name):
    """Delete a user template. Returns True if deleted, False if not found/builtin."""
    if name in BUILTIN_TEMPLATES:
        return False
    return _get_store().delete_template(name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--data", type=Path, default=ROOT / "tmp" / "console")
    parser.add_argument("--kube-context")
    parser.add_argument("--namespace")
    parser.add_argument(
        "--inference-url", help="OpenAI-compatible chat completions URL"
    )
    parser.add_argument(
        "--kube-api-url",
        help="Base URL of the kube-api-server sidecar (default: "
        "http://127.0.0.1:8090). When unset/empty and the "
        "CONSOLE_KUBE_API_URL env var is also unset, kubectl "
        "subprocess is used exclusively. Also settable via "
        "CONSOLE_KUBE_API_URL.",
    )
    parser.add_argument("--tidal-decision", type=Path)
    parser.add_argument(
        "--auth-mode",
        choices=("none", "token", "rbac"),
        default=os.environ.get("TRAININFER_AUTH_MODE", "none"),
        help="Authentication mode: none (default), token (single admin), rbac (admin+viewer). "
        "Also settable via TRAININFER_AUTH_MODE.",
    )
    parser.add_argument(
        "--admin-token", help="Admin role token (required for token/rbac modes)"
    )
    parser.add_argument(
        "--viewer-token", help="Viewer role token (required for rbac mode)"
    )
    parser.add_argument(
        "--allowed-origins",
        help="Comma-separated list of allowed Origin headers (used when "
        "--auth-mode none). Default: http://127.0.0.1:{port}. Also settable "
        "via CONSOLE_ALLOWED_ORIGINS.",
    )
    parser.add_argument(
        "--log-level",
        choices=("debug", "info", "warn", "error"),
        default="info",
        help="Structured log level (default: info)",
    )
    args = parser.parse_args()
    LOG_LEVEL = args.log_level
    TIDAL_DECISION = str(args.tidal_decision.resolve()) if args.tidal_decision else None
    INFERENCE_URL = args.inference_url
    # Sidecar URL: explicit --kube-api-url wins, then CONSOLE_KUBE_API_URL, then
    # the local default. Pass an empty value to disable the sidecar entirely
    # (kubectl-only mode).
    KUBE_API_URL = (
        args.kube_api_url
        or os.environ.get("CONSOLE_KUBE_API_URL")
        or "http://127.0.0.1:8090"
    )
    BENCHMARK_LOCK = threading.Lock()
    if INFERENCE_URL:
        target = urlsplit(INFERENCE_URL)
        if (
            target.scheme not in {"http", "https"}
            or not target.hostname
            or target.username
        ):
            parser.error("--inference-url must be an HTTP(S) URL without credentials")
    if bool(args.kube_context) != bool(args.namespace):
        parser.error("--kube-context and --namespace must be set together")
    DATA = args.data.resolve()
    DATA.mkdir(parents=True, exist_ok=True)
    # 统一 v2 模块 DB 路径：模块单例默认读 TRAININFER_DATA_DIR（缺省 data/），
    # 必须在模块导入前指向 --data 目录，否则测试与生产数据会混写到 data/。
    os.environ["TRAININFER_DATA_DIR"] = str(DATA)
    _set_store(ConsoleStore(DATA))
    # Origin allowlist: CLI > env > default localhost. Used only when auth is off.
    # When nothing is configured we use a sentinel and resolve the default to the
    # actually-bound port below (matters for --port 0 / random-port tests).
    # Use a mutable set so reassignment in __main__ is visible to functions
    # that closed over the module-level name.
    _origin_source = args.allowed_origins or os.environ.get("CONSOLE_ALLOWED_ORIGINS")
    print(f"[DEBUG] _origin_source: {_origin_source!r}")
    if _origin_source:
        ALLOWED_ORIGINS.update(
            o.strip() for o in _origin_source.split(",") if o.strip()
        )
        print(f"[DEBUG] ALLOWED_ORIGINS after update: {ALLOWED_ORIGINS}")
    else:
        ALLOWED_ORIGINS.clear()  # empty = fill in from bound port below
        print(f"[DEBUG] ALLOWED_ORIGINS cleared, will be set after bind")
    # Cluster: CLI args take priority, then persisted cluster.json
    saved_cfg = load_cluster_config()
    if args.kube_context:
        CLUSTER = (args.kube_context, args.namespace)
        CLUSTER_CONFIG = {
            "context": args.kube_context,
            "namespace": args.namespace,
            "kubeconfig": saved_cfg.get("kubeconfig"),
        }
    elif saved_cfg.get("context"):
        CLUSTER = (saved_cfg["context"], saved_cfg["namespace"])
        CLUSTER_CONFIG = dict(saved_cfg)
    else:
        CLUSTER = None
        CLUSTER_CONFIG = {"kubeconfig": saved_cfg.get("kubeconfig")}
    AUTH_MODE = args.auth_mode
    # Tokens: CLI flags win, then environment (TRAININFER_ADMIN_TOKEN /
    # TRAININFER_VIEWER_TOKEN). This lets a Helm chart inject the values from a
    # Kubernetes Secret via env instead of embedding them in the container args.
    admin_token = args.admin_token or os.environ.get("TRAININFER_ADMIN_TOKEN")
    viewer_token = args.viewer_token or os.environ.get("TRAININFER_VIEWER_TOKEN")
    if AUTH_MODE in ("token", "rbac"):
        if not admin_token:
            parser.error(
                "--admin-token (or TRAININFER_ADMIN_TOKEN) is required when --auth-mode is token or rbac"
            )
        ADMIN_TOKEN = admin_token
    if AUTH_MODE == "rbac":
        if not viewer_token:
            parser.error(
                "--viewer-token (or TRAININFER_VIEWER_TOKEN) is required when --auth-mode is rbac"
            )
        VIEWER_TOKEN = viewer_token
    AUDIT_PATH = DATA / "audit.log" if AUTH_MODE != "none" else None
    UPTIME.set(time.monotonic() - STARTED_AT)
    BUILD_INFO.set(1, version=VERSION)
    with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        if not ALLOWED_ORIGINS:
            ALLOWED_ORIGINS.add(f"http://127.0.0.1:{server.server_port}")
        print(f"[DEBUG] Final ALLOWED_ORIGINS: {ALLOWED_ORIGINS}")
        save_idempotency(load_idempotency())
        # B. Kill any worker that survived the previous console lifetime
        # (its PID is recorded in DATA/*.pid). This must run BEFORE the
        # 已中断 sweep so the worker is actually gone before its job.json is
        # marked interrupted.
        recover_orphan_workers()
        for job in STORE.list_jobs():
            if job.get("status") in ("已提交", "运行中", "取消中"):
                job["status"] = "已中断"
                STORE.save_job(job)
        log(
            "info",
            "console started",
            port=server.server_port,
            version=VERSION,
            auth_mode=AUTH_MODE,
            cluster=bool(CLUSTER),
            inference=bool(INFERENCE_URL),
        )
        if AUTH_MODE == "none":
            log(
                "warn",
                "console running without authentication (--auth-mode none). "
                "Set --auth-mode rbac for production.",
            )
        print(f"http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            log("info", "console stopping", version=VERSION)
            with LOCK:
                for _, process in ACTIVE.values():
                    if process is not None and process.poll() is None:
                        process.kill()
