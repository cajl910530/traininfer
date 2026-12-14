#!/usr/bin/env python3
"""In-cluster measurement job — for workloads the host cannot reach.

``sdmai-wan22`` (ComfyUI) is a ClusterIP service with no hostPort, so the video
baseline can only be measured from a pod *inside* the cluster.  Rather than
punching a hole into the deployment (a hostPort change that would leak into
production), this module starts a short-lived Job that speaks HTTP to the
service, prints one ``@@RESULT@@`` JSON line, and exits.

Rules:

* **The Job is the only thing created.** Nothing is patched in place, so a
  failed measurement cannot leave production manifests modified.
* **No result line means no number.** A timeout, a failed Job or a missing
  marker all produce ``status`` codes instead of an empty measurement that would
  later average into something.
* **Logs are kept in the report** (last 40 lines) so a "failed" verdict can be
  inspected instead of trusted.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

RESULT_MARKER = "@@RESULT@@"
DEFAULT_IMAGE = "docker.io/library/python:3.12-slim-bookworm"

# Runs inside the cluster: no dependencies beyond the stdlib, HTTP only.
MEASURE_SCRIPT = r"""
import json, sys, time, urllib.error, urllib.request

endpoint, body_json, requests, timeout_s, poll_s = (
    sys.argv[1], sys.argv[2], int(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5])
)

def http(url, payload, timeout):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else {}

server_ready = False
deadline = time.time() + 120
while time.time() < deadline:
    try:
        http(endpoint + "/system_stats", None, 10)
        server_ready = True
        break
    except Exception:
        time.sleep(3)

latencies, failures, queue_wait = [], [], []
if not server_ready:
    failures.append("server not reachable within 120s")
else:
    body = json.loads(body_json)
    for index in range(requests):
        started = time.perf_counter()
        try:
            submitted = http(endpoint + "/prompt", body, 60)
            prompt_id = submitted.get("prompt_id")
            if not prompt_id:
                failures.append("request %d: no prompt_id" % index)
                continue
            submitted_ms = (time.perf_counter() - started) * 1000.0
            stop = time.monotonic() + max(timeout_s, 600)
            status_str = None
            while time.monotonic() < stop:
                time.sleep(poll_s)
                try:
                    record = http(endpoint + "/history/" + prompt_id, None, 60)
                except Exception:
                    continue
                payload = record.get(prompt_id) if isinstance(record, dict) else None
                if payload:
                    status_str = (payload.get("status") or {}).get("status_str")
                    break
            if status_str == "success":
                latencies.append((time.perf_counter() - started) * 1000.0)
                queue_wait.append(submitted_ms)
            else:
                failures.append("request %d: status=%s" % (index, status_str or "timeout"))
        except Exception as exc:
            failures.append("request %d: %s" % (index, exc))

print("@@RESULT@@" + json.dumps({
    "serverReady": server_ready,
    "latenciesMs": latencies,
    "submitMs": queue_wait,
    "failures": failures,
}))
"""


ADMISSION_SCRIPT = r"""
import json, sys, urllib.error, urllib.request

endpoint = sys.argv[1]

def post(url, payload, timeout):
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")[:300]
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")[:300]

# An empty prompt has no nodes, so ComfyUI's validator rejects it (400) and
# nothing is ever queued: this asks "would the gate let a job in right now?"
# without submitting real work.  A submission gate in front of the server
# answers 503 instead.
status, detail = post(endpoint + "/prompt", {}, 30)
print("@@RESULT@@" + json.dumps({"status": status, "detail": detail}))
"""


class JobError(RuntimeError):
    """Raised when the measurement Job cannot be created or read."""


@dataclass
class JobSpec:
    name: str
    namespace: str
    endpoint: str
    body: Dict[str, Any]
    requests: int = 1
    timeout_s: float = 900.0
    poll_interval_s: float = 5.0
    image: str = DEFAULT_IMAGE
    active_deadline_s: int = 3600
    script: str = MEASURE_SCRIPT
    script_args: Optional[List[str]] = None

    def manifest(self) -> Dict[str, Any]:
        return {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": self.name,
                "namespace": self.namespace,
                "labels": {"app": "traininfer-baseline", "workload": "video"},
            },
            "spec": {
                "backoffLimit": 0,
                "activeDeadlineSeconds": self.active_deadline_s,
                "ttlSecondsAfterFinished": 7200,
                "template": {
                    "metadata": {"labels": {"app": "traininfer-baseline"}},
                    "spec": {
                        "restartPolicy": "Never",
                        "automountServiceAccountToken": False,
                        "containers": [
                            {
                                "name": "measure",
                                "image": self.image,
                                "imagePullPolicy": "IfNotPresent",
                                "command": [
                                    "/usr/local/bin/python",
                                    "-B",
                                    "-c",
                                    self.script,
                                ]
                                + (
                                    list(self.script_args)
                                    if self.script_args is not None
                                    else [
                                        self.endpoint,
                                        json.dumps(self.body),
                                        str(self.requests),
                                        str(self.timeout_s),
                                        str(self.poll_interval_s),
                                    ]
                                ),
                            }
                        ],
                    },
                },
            },
        }


class KubeJobClient:
    """Thin wrapper over the sidecar's job routes."""

    def __init__(self, sidecar_url: str, timeout: int = 30):
        self.sidecar_url = sidecar_url.rstrip("/")
        self.timeout = timeout

    def _request(self, method: str, path: str, params=None, body=None) -> Any:
        query = ""
        if params:
            query = "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            self.sidecar_url + path + query, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:400]
            except Exception:  # noqa: BLE001
                pass
            raise JobError(f"{method} {path} -> HTTP {exc.code} {detail}") from exc
        except (urllib.error.URLError, OSError) as exc:
            raise JobError(f"{method} {path} -> {exc}") from exc
        return json.loads(raw) if raw else {}

    def create(self, manifest: Dict[str, Any]) -> Dict[str, Any]:
        return self._request("POST", "/api/kube/jobs", body=manifest).get("job") or {}

    def status(self, name: str) -> Dict[str, Any]:
        payload = self._request("GET", f"/api/kube/jobs/{name}")
        job = payload.get("job") or payload
        st = job.get("status") or {}
        return {
            "active": st.get("active"),
            "succeeded": st.get("succeeded"),
            "failed": st.get("failed"),
            "conditions": st.get("conditions") or [],
        }

    def _get_text(self, path: str, params=None) -> str:
        query = ""
        if params:
            query = "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        req = urllib.request.Request(self.sidecar_url + path + query, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:300]
            except Exception:  # noqa: BLE001
                pass
            raise JobError(f"GET {path} -> HTTP {exc.code} {detail}") from exc
        except (urllib.error.URLError, OSError) as exc:
            raise JobError(f"GET {path} -> {exc}") from exc

    def pods(self, label: str) -> List[Dict[str, Any]]:
        payload = self._request("GET", "/api/kube/pods", params={"label": label})
        return payload.get("pods") or []

    def logs(self, name: str) -> str:
        """Log text for a Job.

        The sidecar's ``/api/kube/jobs/{name}/logs`` routes the path segment as a
        *pod* name, so a Job name returns 404.  The Job controller labels its
        pods ``job-name=<job>``, which is the reliable way to find the pod that
        actually produced the output — and the pod, not the Job, owns the logs.
        """
        try:
            pods = self.pods(f"job-name={name}")
        except JobError:
            pods = []
        pod_names = [
            (pod.get("metadata") or {}).get("name")
            for pod in pods
            if (pod.get("metadata") or {}).get("name")
        ]
        for pod_name in pod_names:
            try:
                return self._get_text(f"/api/kube/pods/{pod_name}/logs", {"tailLines": 200})
            except JobError:
                continue
        if pod_names:
            raise JobError(f"Job {name} 的 Pod 日志读取失败（已尝试 {pod_names}）")
        raise JobError(f"找不到 Job {name} 的 Pod（job-name 标签为空）")



def parse_result(logs: str) -> Optional[Dict[str, Any]]:
    """Pull the last ``@@RESULT@@`` line out of the Job logs."""
    found: Optional[Dict[str, Any]] = None
    for line in logs.splitlines():
        if RESULT_MARKER in line:
            payload = line.split(RESULT_MARKER, 1)[1].strip()
            try:
                found = json.loads(payload)
            except json.JSONDecodeError:
                continue
    return found


def run_job(
    spec: JobSpec,
    client: Any,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> Dict[str, Any]:
    """Create the Job, wait for it to finish, and return its parsed result."""
    created = client.create(spec.manifest())
    report: Dict[str, Any] = {
        "jobName": spec.name,
        "namespace": spec.namespace,
        "endpoint": spec.endpoint,
        "requests": spec.requests,
        "createdAt": created.get("metadata", {}).get("creationTimestamp"),
        "status": "running",
    }
    deadline = clock() + spec.active_deadline_s
    final: Dict[str, Any] = {}
    while clock() < deadline:
        final = client.status(spec.name)
        if final.get("succeeded"):
            report["status"] = "succeeded"
            break
        if final.get("failed"):
            report["status"] = "job_failed"
            break
        sleep(5.0)
    else:
        report["status"] = "job_timeout"

    logs = client.logs(spec.name)
    report["logsTail"] = "\n".join(logs.splitlines()[-40:])
    parsed = parse_result(logs)
    if parsed is None:
        if report["status"] == "succeeded":
            report["status"] = "no_result_marker"
            report["message"] = "Job 成功但没有输出 @@RESULT@@，拒绝用空测量补齐"
        return report

    report["measurement"] = parsed
    if report["status"] == "succeeded" and not parsed.get("latenciesMs"):
        report["status"] = "no_successful_requests"
        report["message"] = "没有成功的视频任务，不写入任何性能数字"
    return report


def probe_admission(
    endpoint: str,
    client: Any,
    namespace: str = "gpu-lab",
    image: str = DEFAULT_IMAGE,
    name: Optional[str] = None,
) -> Dict[str, Any]:
    """Ask a ComfyUI service whether it would accept a job *now*, queueing none.

    Returns ``accepting`` as ``True`` / ``False`` / ``None``:

    * ``False`` — the submission gate answered 503 (e.g. outside the nightly
      window), so the workload is resident but cannot take work;
    * ``True``  — the request reached the validator, which rejected the empty
      prompt with 400, so a real job would have been admitted;
    * ``None``  — the probe itself failed; the caller must not assume either.

    A co-residency measurement that cannot tell these apart would let "the
    companion held a card" masquerade as "the companion was doing work".
    """
    stamp = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    spec = JobSpec(
        name=name or f"traininfer-admission-{stamp}",
        namespace=namespace,
        endpoint=endpoint,
        body={},
        image=image,
        script=ADMISSION_SCRIPT,
        script_args=[endpoint],
    )
    report = run_job(spec, client)
    parsed = report.get("measurement") or {}
    status = parsed.get("status")
    if not isinstance(status, int):
        return {
            "accepting": None,
            "reason": f"admission_probe_no_status: job={report.get('status')}",
            "jobName": spec.name,
        }
    if status == 503:
        accepting = False
        reason = "submission_gate_rejected"
    elif status in (400, 422):
        accepting = True
        reason = "reached_validator_empty_prompt_rejected"
    else:
        accepting = None
        reason = f"unexpected_status_{status}"
    return {
        "accepting": accepting,
        "reason": reason,
        "status": status,
        "detail": parsed.get("detail"),
        "jobName": spec.name,
    }
