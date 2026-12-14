"""Control-plane wiring test on a REAL kind cluster (GPU-free, CI-runnable).

This closes the gap where the "Kind 实测 2→5 扩缩容" claim in
docs/PRODUCTION-READINESS.md was only manual, AND the remaining 8.5→9 gap:
previously the controller was driven by the *test's own* hand-written
``traininfer.io/load-rps`` annotation, so the REAL producer→consumer link
(gateway ``/metrics`` → load-signal-writer → annotation) was never asserted
on a live cluster. This revision drives the scale-up direction through the
actual in-cluster signal chain (no mocks, no hand-written annotation for
scale-up) and asserts that ALL deployed component pods are Ready.

The FULL on-cluster signal chain this test exercises, unmocked:

    [gateway] GET /v1/chat/completions  →  traininfer_gateway_requests_total++
        →  [load-signal-writer]  GET http://<gateway-svc>:8090/metrics  (every 2s)
        →  compute RPS = Δcounter/Δt  →  write traininfer.io/load-rps annotation
        →  [tidal-controller]  read annotation  →  scale Deployment 2→≥3 +
            write Silver freeze-gate ConfigMap + decision audit annotation.

What it does, when kind/docker/kubectl are available:
  1. Ensure a kind cluster named ``traininfer-wiring`` (create if absent, reuse
     if present; the test itself does NOT delete it — the CI job's dedicated
     cleanup step owns teardown, so the test stays read-with-respect to other
     cluster tooling).
  2. ``helm template`` the chart with ``tidalController`` + ``gateway`` +
     ``loadSignalWriter`` enabled (writer ``interval=2`` — a plain integer,
     since the flag is ``flag.Int`` — so the loop is observable,
     ``targetDeployment=wiring-infer`` so the annotation lands on
     the mock), pointing at the locally built ``:ci`` images, then
     ``kubectl apply -f``.
  3. Wait for the tidal-controller, gateway, AND load-signal-writer pods to be
     Ready (clear failure message naming any pod that never became Ready).
  4. Create the mock inference Deployment ``wiring-infer`` (nginx:alpine,
     2 replicas) WITHOUT the load-rps annotation (the writer owns it now).
  5. Generate REAL traffic against the gateway: port-forward
     ``svc/traininfer-gateway:8090`` and POST ``/v1/chat/completions`` in a
     tight burst. That is the ONLY gateway handler that increments
     ``traininfer_gateway_requests_total`` (see operator/cmd/inference-gateway:
     /healthz does NOT move the counter), so the burst produces a non-zero RPS.
  6. Assert the WRITER (not the test) wrote the annotation: poll
     ``load-rps`` until it becomes non-zero, then assert the controller
     scaled 2→≥3 AND wrote the freeze-gate ConfigMap + decision audit
     annotation. This proves producer→consumer on the real cluster.
  7. Scale DOWN: hand-write the annotation to a LOW value (``"1"``) and assert
     the controller scales DOWN (spec.replicas decreases). Scale-down is
     intentionally driven by the manual annotation (stopping traffic is a
     valid alternative but the annotation path is deterministic and already
     proven); scale-up MUST stay writer-driven to close the loop claim.
  8. (Optional, best-effort) If the console is deployed too, read back
     ``/api/cluster/tidal-admission`` and assert it reflects the freeze CM.

No mocks: every cluster interaction is a real ``kubectl``/``helm``/``docker``/
``kind`` subprocess call. The only "skip" logic is the availability gate. If
the writer has not written the annotation within the scale-up window the test
FAILS with a clear message — it does NOT fall back to the manual annotation
for scale-up, because that would silently re-open the very gap this test
exists to close.

Gating / deselection:
  - Marked ``@pytest.mark.kind``. The marker is registered in conftest.py so
    ``--strict-markers`` does not error.
  - The test self-skips (pytest.skip) when docker/kind/kubectl are unavailable
    OR no reachable kind cluster can be provisioned, so it never fails a
    CPU-only CI runner. It is additionally only *selected* when run with
    ``-m kind`` OR when ``TRAININFER_KIND=1`` is set; the default
    ``python -m pytest tests/`` leaves it skipped (deselected-by-marker is
    avoided so the skip reason still shows under ``-m kind``).

Exact cluster command sequence (for audit):
  kind create cluster --name traininfer-wiring --wait 300s         (if absent)
  kind get clusters                                                (presence)
  helm template traininfer deploy/helm/traininfer/ --namespace <ns> \\
      --set tidalController.enabled=true \\
      --set gateway.enabled=true --set gateway.upstream=http://wiring-infer:80 \\
      --set loadSignalWriter.enabled=true \\
      --set loadSignalWriter.interval=2 \\
      --set loadSignalWriter.targetDeployment=wiring-infer \\
      --set loadSignalWriter.gatewayMetricsURL=http://traininfer-gateway:8090/metrics \\
      --set ...:ci images ...                                       (render)
  kubectl apply -f -                                               (deploy CMs/Deployments/RBAC)
  kubectl wait --for=condition=Ready pod/<tidal-controller-pod> -n <ns>
  kubectl wait --for=condition=Ready pod/<gateway-pod>             -n <ns>
  kubectl wait --for=condition=Ready pod/<load-signal-writer-pod>  -n <ns>
  kubectl create namespace <ns> --dry-run=client -o yaml | kubectl apply -f -
  kubectl apply -f -   (mock inference Deployment wiring-infer, NO load-rps ann)
  kubectl port-forward svc/traininfer-gateway <localport>:8090 -n <ns> &
  for i in 1..N:  POST http://127.0.0.1:<localport>/v1/chat/completions   (burst)
  kubectl get deploy wiring-infer -n <ns> \\
      -o jsonpath='{.metadata.annotations.traininfer\\.io/load-rps}'   (poll, writer-written)
  kubectl get deploy wiring-infer -n <ns> -o jsonpath='{.spec.replicas}'   (poll 2->>=3)
  kubectl get cm traininfer-tidal-admission -n <ns> -o json          (poll status=frozen)
  kubectl get deploy wiring-infer -n <ns> -o jsonpath='{.metadata.annotations.traininfer\\.io/last-action}'
  kubectl annotate deploy wiring-infer -n <ns> --overwrite \\
      traininfer.io/load-rps=1                                       (scale-down)
  kubectl get deploy wiring-infer -n <ns> -o jsonpath='{.spec.replicas}'   (poll decrease)
  kubectl get pod -n <console-ns> -l app.kubernetes.io/component=console
  kubectl port-forward svc/<console-svc> <localport>:8765 -n <console-ns>
  (console) GET http://127.0.0.1:<localport>/api/cluster/tidal-admission
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

# --- Constants (mirrored from operator/internal/tidal/reconciler.go) --------
LOAD_RPS_ANNOTATION = "traininfer.io/load-rps"  # LoadRPSAnnotation
POLICY_CONFIGMAP = "traininfer-tidal-policy"  # PolicyConfigMapName
FREEZE_CONFIGMAP = "traininfer-tidal-admission"  # FreezeConfigMapName
STATE_CONFIGMAP = "traininfer-tidal-controller-state"  # StateConfigMapName
LAST_DECISION_ANN = "traininfer.io/last-decision"  # audit annotation
LAST_ACTION_ANN = "traininfer.io/last-action"  # audit annotation

CLUSTER_NAME = "traininfer-wiring"
NAMESPACE = "traininfer-wiring"
DEPLOY_NAME = "wiring-infer"
CHART_PATH = "deploy/helm/traininfer"
LOW_RPS = "1"  # lowWM 0.30*cap; 1 < lowWM*cap -> underloaded (drives scale-down)

# --- Signal-chain component names (helm release "traininfer" => fullname "traininfer") ---
# gateway Service (load-signal-writer's --gateway-metrics-url + our port-forward target).
GATEWAY_SVC = "traininfer-gateway"
GATEWAY_SVC_PORT = 8090  # gateway.port / containerPort / --listen
# The chart's default targetDeployment (release contains chart name => fullname).
DEFAULT_GATEWAY_DEPLOY = "traininfer-inference-gateway"

# Writer loop cadence: the helm chart must be told to poll every 2s so the
# real writer→annotation→scale loop is observable within the poll window.
WRITER_INTERVAL_S = 2

# Controller reconcile cadence, in seconds.
#
# This MUST be short enough for the low-watermark window to complete inside the
# scale-down budget. The controller's `windowComplete` gate requires the sampled
# window to span >= LowWindow*9/10, and it appends exactly ONE sample per
# reconcile — so the number of reconciles needed is roughly
#     ceil(LowWindow*0.9 / controller_interval).
# With the chart default interval=10s and LowWindow=20s that is 2 samples, but
# any scheduling jitter or a missed reconcile pushes it past the budget, and CI
# showed 11 consecutive "low watermark but window incomplete: hold" decisions
# over 2 minutes at interval=10s.
#
# 2s matches WRITER_INTERVAL_S, so the controller samples at the same rate the
# writer publishes: the window fills as fast as the signal arrives, which is the
# fastest the real loop can possibly go.
CONTROLLER_INTERVAL_S = 2
# Traffic burst that drives the REAL gateway counter: N POSTs to
# /v1/chat/completions in a short window (only that handler increments the
# traininfer_gateway_requests_total counter). A tight burst => large RPS.
TRAFFIC_BURST_N = 30  # POSTs issued back-to-back
TRAFFIC_LOCAL_PORT = 18090  # local port for `kubectl port-forward` of the gateway svc

# Sustained request rate for the load window, in requests/second.
#
# This MUST clear the controller's high watermark, not merely be non-zero.
# The controller scales up only when
#     latestRPS > HighWM * RPSPerReplica * ReadyReplicas
# with the reconciler defaults HighWM=0.75, RPSPerReplica=10 (the documented
# "压测标定值" fallback in reconciler.go) and ReadyReplicas=2, i.e. a threshold
# of 15.0 RPS. Driving 8 req/s therefore produced a perfectly healthy chain
# that correctly decided "steady"/hold — the writer published ~7.5, the
# controller read ~7.5, and neither side was broken; the load was simply below
# the bar (observed in CI: 12 consecutive holds at rps≈7.5).
#
# 30 req/s sits comfortably above 15.0 while staying far below anything that
# would stress a kind node or the port-forward tunnel.
TRAFFIC_SUSTAINED_RATE = float(os.environ.get("TRAININFER_WIRING_TRAFFIC_RATE", "30"))

# Polling budgets (kept generous for cold CI runners but bounded). The
# writer-driven scale-up is now a real multi-hop loop (traffic → gateway
# counter → writer fetch (2s) → annotation → controller reconcile), so its
# windows are generous by design.
READY_TIMEOUT_S = int(os.environ.get("TRAININFER_WIRING_READY_TIMEOUT", "180"))
SCALE_TIMEOUT_S = int(os.environ.get("TRAININFER_WIRING_SCALE_TIMEOUT", "120"))
# Writer→annotation: how long to wait for the WRITER to publish a non-zero
# load-rps after we generate real traffic. 120s by default.
ANNOTATION_TIMEOUT_S = int(
    os.environ.get("TRAININFER_WIRING_ANNOTATION_TIMEOUT", "120")
)
POLL_INTERVAL_S = float(os.environ.get("TRAININFER_WIRING_POLL_INTERVAL", "3"))

# Leader-election failover chaos: the controller runs with client-go
# leaderelection (LeaseLock), lease 15s / renew 10s / retry 2s (chart defaults).
# After we `kubectl delete` the leader pod, a new pod must acquire the lease
# within ~leaseDuration + renewDeadline + a startup margin. 90s is generous for
# a cold CI runner while still far below "the loop silently died."
FAILOVER_TIMEOUT_S = int(os.environ.get("TRAININFER_WIRING_FAILOVER_TIMEOUT", "90"))
LEASE_NAME = (
    "traininfer-tidal-controller"  # tidal-controller --leader-election-id / lease name
)

ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------------------
# Real-CLI helpers. These run the actual cluster CLIs via subprocess — no mocks.
# ---------------------------------------------------------------------------
def _run(cmd, *, timeout=120, input_text=None):
    """Run a command, return CompletedProcess. Raises CalledProcessError on rc!=0."""
    return subprocess.run(
        cmd,
        cwd=str(ROOT),
        input=(input_text if input_text is not None else None),
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _run_ok(cmd, *, timeout=120, input_text=None, label=None):
    """Run a command and require rc==0, else raise with captured output."""
    p = _run(cmd, timeout=timeout, input_text=input_text)
    if p.returncode != 0:
        raise AssertionError(
            f"{label or 'command'} failed (rc={p.returncode}): {' '.join(map(str, cmd))}\n"
            f"--- stdout ---\n{p.stdout}\n--- stderr ---\n{p.stderr}"
        )
    return p


def _present(binary):
    return shutil.which(binary) is not None


def _probe_docker_daemon():
    """docker CLI present AND the daemon is reachable. Returns (ok, reason).
    Bounded to a short timeout so a DOWN daemon (e.g. this sandbox / CPU-only
    runner) does not hang the skip path."""
    if not _present("docker"):
        return False, "docker CLI not found"
    try:
        p = _run(["docker", "info"], timeout=15)
        if p.returncode == 0:
            return True, "docker daemon reachable"
        tail = (p.stderr or "").strip().splitlines()
        tail = tail[-1] if tail else f"rc={p.returncode}"
        return False, f"docker daemon unreachable: {tail[:160]}"
    except subprocess.TimeoutExpired:
        return False, "docker daemon unreachable: docker info timed out (15s)"
    except Exception as exc:  # pragma: no cover - defensive
        return False, f"docker probe error: {exc}"


def _probe_kind_cluster_ready():
    """True when a reachable kind cluster exists (kubectl cluster-info works
    against a context that is a kind cluster)."""
    if not _present("kubectl"):
        return False
    try:
        p = _run(["kubectl", "cluster-info"], timeout=30)
        return p.returncode == 0
    except Exception:
        return False


def _kind_clusters():
    """Return the list of kind cluster names (empty on any error)."""
    if not _present("kind"):
        return []
    try:
        p = _run(["kind", "get", "clusters"], timeout=60)
        if p.returncode != 0:
            return []
        return [ln.strip() for ln in (p.stdout or "").splitlines() if ln.strip()]
    except Exception:
        return []


def _ensure_kind_cluster():
    """Create the kind cluster if absent (reuse if present). Returns True if a
    reachable kind cluster is available after the call."""
    clusters = _kind_clusters()
    if CLUSTER_NAME in clusters:
        return _probe_kind_cluster_ready()
    # Absent: create it (the dedicated CI cleanup step tears it down later).
    docker_ok, why = _probe_docker_daemon()
    if not docker_ok:
        pytest.skip(f"cannot create kind cluster: {why}")
    _run_ok(
        ["kind", "create", "cluster", "--name", CLUSTER_NAME, "--wait", "300s"],
        timeout=420,
        label="kind create cluster",
    )
    if not _probe_kind_cluster_ready():
        pytest.skip("kind cluster created but kubectl cluster-info still fails")
    return True


def _kubectl(args, *, timeout=120, input_text=None):
    return _run_ok(
        ["kubectl"] + args, timeout=timeout, input_text=input_text, label="kubectl"
    )


def _helm(args, *, timeout=120, input_text=None):
    return _run_ok(
        ["helm"] + args, timeout=timeout, input_text=input_text, label="helm"
    )


def _get_replicas():
    p = _kubectl(
        [
            "get",
            "deploy",
            DEPLOY_NAME,
            "-n",
            NAMESPACE,
            "-o",
            "jsonpath={.spec.replicas}",
        ],
        timeout=60,
    )
    out = (p.stdout or "").strip()
    return int(out) if out.lstrip("-").isdigit() else None


def _get_ready_replicas():
    p = _kubectl(
        [
            "get",
            "deploy",
            DEPLOY_NAME,
            "-n",
            NAMESPACE,
            "-o",
            "jsonpath={.status.readyReplicas}",
        ],
        timeout=60,
    )
    out = (p.stdout or "").strip()
    return int(out) if out.lstrip("-").isdigit() else None


def _get_annotation(key):
    r"""Read one annotation off the target Deployment.

    The key MUST be escaped: annotation keys contain "." and "/" (e.g.
    "traininfer.io/load-rps"). jsonpath reads a field as a dotted path, so an
    unescaped ``.metadata.annotations.traininfer.io/load-rps`` is parsed as
    nested fields (annotations -> traininfer -> io/load-rps) and kubectl
    *silently* returns an empty string (exit 0) even when the annotation is
    present — which made a correctly-written annotation look like "last=None".

    Bracket-quoted form ``["key"]`` is NOT the fix: kubectl rejects it outright
    with `invalid array index`. The working form escapes the dots, verified
    against a live cluster (annotation "42.5" -> prints "42.5"; absent key ->
    prints "", rc 0):

        jsonpath={.metadata.annotations.traininfer\.io/load-rps}

    The replacement is a *single* backslash + dot (``r"\."``). A double
    backslash is silently accepted by kubectl (rc 0) but does NOT match the key,
    so it would reproduce the original empty-string bug; verified on a live
    cluster. ``_kubectl`` passes argv as a list (no shell), so the backslash
    reaches kubectl intact.
    """
    escaped = key.replace(".", r"\.")
    p = _kubectl(
        [
            "get",
            "deploy",
            DEPLOY_NAME,
            "-n",
            NAMESPACE,
            "-o",
            f"jsonpath={{.metadata.annotations.{escaped}}}",
        ],
        timeout=60,
    )
    return (p.stdout or "").strip()


def _freeze_configmap():
    """Return the freeze ConfigMap dict or None if absent."""
    try:
        p = _kubectl(
            ["get", "cm", FREEZE_CONFIGMAP, "-n", NAMESPACE, "-o", "json"], timeout=60
        )
        return json.loads(p.stdout)
    except AssertionError:
        return None


def _set_load_rps(value):
    """Hand-write the load-rps annotation. Used ONLY for the scale-DOWN
    direction now; the scale-up direction is driven by the real writer."""
    _kubectl(
        [
            "annotate",
            "deploy",
            DEPLOY_NAME,
            "-n",
            NAMESPACE,
            "--overwrite",
            f"{LOAD_RPS_ANNOTATION}={value}",
        ],
        timeout=60,
    )


def _component_pod(component):
    """Name of the first pod carrying the given app.kubernetes.io/component."""
    try:
        p = _run(
            [
                "kubectl",
                "get",
                "pod",
                "-n",
                NAMESPACE,
                f"-l",
                f"app.kubernetes.io/component={component}",
                "-o",
                "jsonpath={.items[0].metadata.name}",
            ],
            timeout=60,
        )
        if p.returncode == 0 and (p.stdout or "").strip():
            return p.stdout.strip()
    except Exception:
        pass
    return None


def _gateway_pod():
    # gateway component = "gateway" (see traininfer.gateway.selectorLabels).
    return _component_pod("gateway")


def _load_signal_writer_pod():
    return _component_pod("load-signal-writer")


def _pod_ready(pod):
    """1/1 (or more) ready containers on the given pod? Empty pod name → False."""
    if not pod:
        return False
    try:
        p = _run(
            [
                "kubectl",
                "get",
                "pod",
                pod,
                "-n",
                NAMESPACE,
                "-o",
                "jsonpath={.status.containerStatuses[*].ready}",
            ],
            timeout=60,
        )
        if p.returncode != 0:
            return False
        flags = [f.strip() == "true" for f in (p.stdout or "").split() if f.strip()]
        return len(flags) >= 1 and all(flags)
    except Exception:
        return False


def _assert_all_component_pods_ready(ready_timeout_s):
    """Wait until the tidal-controller, gateway AND load-signal-writer pods are
    each Ready (1/1). Raises AssertionError naming every pod that never became
    Ready. This is the "assert ALL component pods Ready" requirement."""
    comps = {
        "tidal-controller": _tidal_controller_pod(),
        "gateway": _gateway_pod(),
        "load-signal-writer": _load_signal_writer_pod(),
    }
    missing = [c for c, pod in comps.items() if not pod]
    if missing:
        raise AssertionError(
            f"no pod found for component(s) {missing} after helm apply "
            f"(found: { {c: p for c, p in comps.items() if p} })"
        )

    deadline = time.time() + ready_timeout_s
    not_ready = set(comps)
    while not_ready and time.time() < deadline:
        for c in list(not_ready):
            if _pod_ready(comps[c]):
                not_ready.discard(c)
        if not_ready:
            time.sleep(POLL_INTERVAL_S)
    if not_ready:
        detail = ", ".join(
            f"{c}={comps[c]} (Ready={_pod_ready(comps[c])})" for c in sorted(not_ready)
        )
        raise AssertionError(
            f"component pod(s) not Ready within {ready_timeout_s}s: {detail}. "
            f"Check `kubectl describe pod <name> -n {NAMESPACE}` / "
            f"`kubectl get pods -n {NAMESPACE}`. (Note: the gateway's readiness "
            f"probe targets /, so a *Running but not Ready* gateway indicates a "
            f"probe path mismatch in the chart.)"
        )
    return comps


def _controller_pods():
    """Return the list of tidal-controller pod names in NAMESPACE (may be empty)."""
    try:
        p = _run(
            [
                "kubectl",
                "get",
                "pod",
                "-n",
                NAMESPACE,
                "-l",
                "app.kubernetes.io/component=tidal-controller",
                "-o",
                "jsonpath={.items[*].metadata.name}",
            ],
            timeout=60,
        )
        if p.returncode == 0:
            return [n for n in (p.stdout or "").split() if n]
    except Exception:
        pass
    return []


def _lease_holder() -> str | None:
    """Return the holderIdentity of the tidal-controller Lease, or None if absent."""
    try:
        p = _run(
            [
                "kubectl",
                "get",
                "lease",
                LEASE_NAME,
                "-n",
                NAMESPACE,
                "-o",
                "jsonpath={.spec.holderIdentity}",
            ],
            timeout=60,
        )
        if p.returncode == 0 and (p.stdout or "").strip():
            return p.stdout.strip()
    except Exception:
        pass
    return None


def _generate_gateway_traffic(n, local_port):
    """POST /v1/chat/completions `n` times against the port-forwarded gateway.
    This is the ONLY gateway handler that increments
    traininfer_gateway_requests_total, so it produces a real, non-zero RPS
    for the load-signal-writer to observe.

    A request counts as delivered whenever the **gateway answered**, regardless
    of status: the handler bumps the counter before proxying, so the mock
    upstream's 404 — or a 502 when the upstream connection fails — still yields
    genuine load signal. Only a connection-level failure (tunnel down, refused,
    reset, timeout) is a miss, since then the gateway never saw the request.

    Returns (ok_count, errors) where ``errors`` keeps the distinct HTTP statuses
    and connection failures seen, so a run can be diagnosed instead of silently
    retried away."""
    url = f"http://127.0.0.1:{local_port}/v1/chat/completions"
    body = json.dumps(
        {
            "model": "wiring",
            "stream": False,
            "messages": [{"role": "user", "content": "wiring-signal-chain-probe"}],
        }
    ).encode("utf-8")
    ok = 0
    errors = []
    for _ in range(n):
        req = urllib.request.Request(
            url, data=body, method="POST", headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                # Drain so the client closes promptly; status is irrelevant —
                # the counter increments server-side before the proxy.
                resp.read()
                ok += 1
        except urllib.error.HTTPError as exc:
            # The gateway *answered*, which is exactly what produces the signal:
            # its handler bumps traininfer_gateway_requests_total before proxying,
            # so any HTTP status here (404 from the mock upstream, or 502 when the
            # upstream connection fails) still counts as delivered traffic.
            # Treating these as misses made the burst report 0/N while the real
            # signal chain was in fact working.
            try:
                exc.read()
            except Exception:
                pass
            _record_error(errors, f"HTTPError {exc.code} {exc.reason}")
            ok += 1
        except (urllib.error.URLError, OSError) as exc:
            # Connection-level failure (tunnel down, refused, reset, timeout):
            # the gateway never saw the request, so this is a genuine miss.
            _record_error(errors, f"{type(exc).__name__}: {exc}")
    return ok, errors


def _generate_gateway_traffic_sustained(
    local_port, duration_s, rate_per_s=8, stop=None
):
    """POST /v1/chat/completions continuously for ``duration_s`` seconds.

    Unlike the one-shot burst, this keeps the gateway counter RISING for the
    whole window, which is what the writer-driven assertion needs. The writer
    recomputes RPS every WRITER_INTERVAL_S and *overwrites* the annotation, so a
    single tight burst leaves a transient peak (observed: rps 15.0 at 17:43:08,
    back to 0 two seconds later at 17:43:10). A poller sampling every
    POLL_INTERVAL_S can therefore miss the peak entirely and read 0 forever —
    a race, not a product defect. Sustained load removes the race: every
    sampling window sees fresh traffic, so the annotation is non-zero whenever
    it is read.

    ``stop`` is an optional threading.Event; when set, the loop ends early so the
    caller can retire the generator the moment its assertion resolves.

    Returns the total number of delivered requests (see _generate_gateway_traffic
    for what counts as delivered)."""
    url = f"http://127.0.0.1:{local_port}/v1/chat/completions"
    body = json.dumps(
        {
            "model": "wiring",
            "stream": False,
            "messages": [{"role": "user", "content": "wiring-signal-chain-probe"}],
        }
    ).encode("utf-8")
    ok = 0
    errors = []
    interval = 1.0 / max(rate_per_s, 1)
    deadline = time.time() + duration_s
    while time.time() < deadline:
        if stop is not None and stop.is_set():
            break
        req = urllib.request.Request(
            url, data=body, method="POST", headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
                ok += 1
        except urllib.error.HTTPError as exc:
            # The gateway answered => the counter moved (see _generate_gateway_traffic).
            try:
                exc.read()
            except Exception:
                pass
            _record_error(errors, f"HTTPError {exc.code} {exc.reason}")
            ok += 1
        except (urllib.error.URLError, OSError) as exc:
            _record_error(errors, f"{type(exc).__name__}: {exc}")
        # Pace the loop so the request rate is roughly constant rather than
        # saturating the connection (which would spike one window and idle the next).
        time.sleep(max(0.0, interval))
    return ok, errors


def _record_error(errors, msg, limit=5):
    """Append ``msg`` to ``errors`` unless an identical entry is already there."""
    if len(errors) < limit and msg not in errors:
        errors.append(msg)


def _traffic_failure_detail(errors):
    """Build the assertion message for a zero-delivery traffic burst, including
    live cluster evidence (Service endpoints + gateway pod state)."""
    lines = ["gateway traffic burst delivered 0 requests; errors seen:"]
    if errors:
        lines.extend(f"  - {e}" for e in errors)
    else:
        lines.append("  - (none)")
    lines.append("--- cluster evidence ---")
    for label, cmd in (
        (
            "endpoints",
            ["kubectl", "get", "endpoints", GATEWAY_SVC, "-n", NAMESPACE, "-o", "wide"],
        ),
        (
            "pods",
            [
                "kubectl",
                "get",
                "pods",
                "-n",
                NAMESPACE,
                "-l",
                "app.kubernetes.io/component=gateway",
                "-o",
                "wide",
            ],
        ),
        ("svc", ["kubectl", "get", "svc", GATEWAY_SVC, "-n", NAMESPACE, "-o", "yaml"]),
    ):
        try:
            p = _run(cmd, timeout=30)
            body = (p.stdout or "").strip() or (p.stderr or "").strip()
            lines.append(f"[{label}] rc={p.returncode}\n{body}")
        except Exception as exc:  # pragma: no cover - diagnostic only
            lines.append(f"[{label}] diagnostic failed: {exc}")
    return "\n".join(lines)


def _wait_for(fn, desc, timeout_s):
    """Poll fn() until truthy or timeout; return last value. Raises AssertionError."""
    deadline = time.time() + timeout_s
    last = None
    seen = []
    while time.time() < deadline:
        try:
            last = fn()
        except AssertionError as exc:
            last = f"ERR: {exc}"
        # Record a bounded trace of raw observations. Without it a timeout says
        # only "last=None", which cannot distinguish "never written" from
        # "written but transiently zero/overwritten" — two different failures
        # with the same message.
        if len(seen) < 8:
            seen.append(last)
        if last:
            return last
        time.sleep(POLL_INTERVAL_S)
    raise AssertionError(
        f"timed out after {timeout_s}s waiting for {desc}; "
        f"last={last!r} observations={seen!r}\n"
        f"{_component_logs_detail()}"
    )


def _component_logs_detail(tail=25):
    """Dump recent logs of the signal-chain components plus the live counter, so
    a timeout says *why* the chain stalled instead of just "last=None".

    Covers the three links whose silence is otherwise indistinguishable:
      - gateway: did it see traffic and what is the counter now?
      - load-signal-writer: did it fetch the counter, and did it annotate?
      - tidal-controller: did it consume the annotation at all?
    """
    lines = ["--- component logs (signal chain diagnosis) ---"]
    selectors = (
        ("gateway", "app.kubernetes.io/component=gateway"),
        ("load-signal-writer", "app.kubernetes.io/component=load-signal-writer"),
        ("tidal-controller", "app.kubernetes.io/component=tidal-controller"),
    )
    for name, sel in selectors:
        try:
            p = _run(
                [
                    "kubectl",
                    "logs",
                    "-n",
                    NAMESPACE,
                    "-l",
                    sel,
                    "--tail",
                    str(tail),
                    "--prefix",
                    "--all-containers",
                ],
                timeout=45,
            )
            body = (p.stdout or "").strip() or (p.stderr or "").strip()
            lines.append(f"[{name} logs] rc={p.returncode}\n{body or '(empty)'}")
        except Exception as exc:  # pragma: no cover - diagnostic only
            lines.append(f"[{name} logs] diagnostic failed: {exc}")
    # The raw counter the writer is supposed to be consuming.
    try:
        p = _run(
            [
                "kubectl",
                "exec",
                "-n",
                NAMESPACE,
                "-l",
                "app.kubernetes.io/component=gateway",
                "--",
                "wget",
                "-qO-",
                "http://127.0.0.1:8090/metrics",
            ],
            timeout=45,
        )
        body = (p.stdout or "").strip()
        counter = [
            ln
            for ln in body.splitlines()
            if ln.startswith("traininfer_gateway_requests_total")
        ]
        lines.append(
            "[gateway /metrics counter] "
            + (counter[0] if counter else f"(not found; rc={p.returncode})")
        )
    except Exception as exc:  # pragma: no cover - diagnostic only
        lines.append(f"[gateway /metrics] diagnostic failed: {exc}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Availability gate (module-level fixture): sets `kind_available` bool.
# ---------------------------------------------------------------------------
def _gate_available():
    """Best-effort probe of the cluster CLIs. Returns (available: bool, reason).
    Never raises. A CPU-only machine (no docker daemon) yields (False, reason)
    so the test self-skips. Note: a *reachable* kind cluster is NOT required
    here — the test provisions ``traininfer-wiring`` itself when absent, so the
    gate only needs docker + the CLIs to exist."""
    if not (
        _present("kind")
        and _present("docker")
        and _present("kubectl")
        and _present("helm")
    ):
        missing = [b for b in ("kind", "docker", "kubectl", "helm") if not _present(b)]
        return False, f"missing cluster CLI(s): {', '.join(missing)}"
    docker_ok, why = _probe_docker_daemon()
    if not docker_ok:
        return False, why
    return True, "cluster tooling present"


@pytest.fixture(scope="module")
def kind_available():
    """Probe docker/kind/kubectl/helm. Exposes a bool. Skips the module (clean
    pytest.skip) when the gate fails — the CPU-only case — so this never fails
    a runner without docker/kind. Cluster provisioning happens inside the test."""
    available, reason = _gate_available()
    if not available:
        pytest.skip(
            f"kind e2e skipped: {reason} (run with -m kind on a docker/kind host)"
        )
    return available


def _should_run():
    """Selection: run only when -m kind selected it OR TRAININFER_KIND=1 set.
    We can't read the -m expression from here, so we rely on the marker being
    present + TRAININFER_KIND env; under a plain `pytest tests/` the test is
    still collected but the gate + marker keep it from failing. To honor the
    "only when -m kind" contract we require TRAININFER_KIND=1 OR the marker,
    and treat absence of both as a skip (the CI kind-e2e step sets -m kind AND
    the env)."""
    if os.environ.get("TRAININFER_KIND", "") == "1":
        return True
    # When invoked explicitly with `-m kind`, pytest passes it via the marker;
    # we additionally require the caller to opt in via env for unambiguous runs.
    return os.environ.get("TRAININFER_KIND", "") in ("1", "true", "yes")


# ---------------------------------------------------------------------------
# The test.
# ---------------------------------------------------------------------------
@pytest.mark.kind
def test_kind_wiring(kind_available):
    """Drive the real tidal-controller loop on a kind cluster and assert both
    scale-up (high RPS) and scale-down (low RPS) — the automated 2→5 扩缩容."""
    if not _should_run():
        pytest.skip(
            "wiring e2e not selected (run `pytest -m kind` or set TRAININFER_KIND=1)"
        )
    if not kind_available:
        pytest.skip("kind e2e gate failed (see module fixture)")

    # 1. Ensure a reachable kind cluster.
    _ensure_kind_cluster()

    # 2. Namespace.
    ns_yaml = _kubectl(
        ["create", "namespace", NAMESPACE, "--dry-run=client", "-o", "yaml"]
    )
    _kubectl(["apply", "-f", "-"], input_text=ns_yaml.stdout)

    # 3. Render + apply the chart (tidalController + gateway + loadSignalWriter).
    # The writer is pointed at the mock (targetDeployment) and the chart's
    # gateway Service, with a 2s poll so the real loop is observable.
    tmpl = _helm(
        [
            "template",
            "traininfer",
            CHART_PATH,
            "--namespace",
            NAMESPACE,
            "--set",
            "tidalController.enabled=true",
            "--set",
            "tidalController.dryRun=false",
            "--set",
            # Shorten the reconcile interval so the low-watermark window can
            # complete within SCALE_TIMEOUT_S (see CONTROLLER_INTERVAL_S).
            f"tidalController.interval={CONTROLLER_INTERVAL_S}",
            "--set",
            "tidalController.image.repository=traininfer/tidal-controller",
            "--set",
            "tidalController.image.tag=ci",
            "--set",
            "gateway.enabled=true",
            "--set",
            "gateway.image=traininfer/inference-gateway:ci",
            "--set",
            "gateway.upstream=http://wiring-infer:80",
            "--set",
            "loadSignalWriter.enabled=true",
            "--set",
            "loadSignalWriter.image.repository=traininfer/load-signal-writer",
            "--set",
            "loadSignalWriter.image.tag=ci",
            "--set",
            f"loadSignalWriter.interval={WRITER_INTERVAL_S}",
            "--set",
            f"loadSignalWriter.targetDeployment={DEPLOY_NAME}",
            "--set",
            f"loadSignalWriter.gatewayMetricsURL=http://{GATEWAY_SVC}:{GATEWAY_SVC_PORT}/metrics",
            "--set",
            "loadSignalWriter.dryRun=false",
        ],
        timeout=120,
    )
    _kubectl(["apply", "-f", "-"], input_text=tmpl.stdout)

    # 4. Policy ConfigMap (drives rpsPerReplica / minReady / watermarks).
    #
    # lowWindowSec MUST be a real (positive) number, not "0".
    #
    # The controller scales down only when the sampled window covers
    #     span >= LowWindow * 9/10
    # (tidal.go windowComplete). With LowWindow left at its 15m default that is
    # 13.5 minutes of samples — unreachable inside SCALE_TIMEOUT_S=120s, so the
    # controller correctly logged "low watermark but window incomplete: hold"
    # and scale-down never fired (observed in CI).
    #
    # "0" does NOT disable that gate: applyPolicyToController treats <=0 as
    # "not configured" and keeps the constructor default, so a "0" here was
    # silently dead. (It was dead before too — the field was parsed but never
    # consumed at all until the applyPolicyToController fix — which is exactly
    # why this value never mattered until scale-down started being asserted.)
    #
    # 20s is far below 13.5m yet still a real window: the writer samples every
    # WRITER_INTERVAL_S=2s, so ~10 samples accumulate within it.
    #
    # Note this also makes the scale-down leg deterministic: the test drives it
    # with the manual LOW_RPS annotation *after* stopping the traffic generator
    # (step 8), so the recent window contains only low-load samples and the
    # mean drops under lowWM*readyCap. Leaving the sustained load running here
    # would be wrong: with 3+ ready replicas the threshold falls to
    # 0.30*10*3=9.0 RPS while the generator still drives ~30 RPS, i.e. still
    # "overloaded", so no amount of window tuning would scale down.
    policy = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": POLICY_CONFIGMAP, "namespace": NAMESPACE},
        "data": {
            "rpsPerReplica": "10",
            "minReady": "1",
            "highWM": "0.75",
            "lowWM": "0.30",
            "lowWindowSec": "20",
            "cooldownSec": "1",
        },
    }
    _kubectl(["apply", "-f", "-"], input_text=_to_yaml(policy))

    # 5. Wait for ALL component pods to be Ready (controller + gateway + writer).
    _assert_all_component_pods_ready(READY_TIMEOUT_S)

    # 6. Mock inference Deployment (nginx, 2 replicas), NO load-rps annotation:
    #    the real load-signal-writer owns that annotation now.
    dep = _mock_inference_deployment(replicas=2)
    _kubectl(["apply", "-f", "-"], input_text=_to_yaml(dep))

    # Wait for the mock to actually serve (gateway upstream + readiness).
    def mock_ready():
        r = _get_ready_replicas()
        if r is not None and r >= 2:
            return r
        return None

    _wait_for(mock_ready, f"{DEPLOY_NAME} readyReplicas >= 2", SCALE_TIMEOUT_S)

    # 7. REAL scale-up: drive the producer→consumer chain, NO hand-written
    #    annotation. Port-forward the gateway Service, POST a traffic burst to
    #    /v1/chat/completions (the only handler that increments the counter),
    #    then assert the WRITER (not the test) published a non-zero load-rps.
    fwd = _start_port_forward(
        GATEWAY_SVC, GATEWAY_SVC_PORT, local_port=TRAFFIC_LOCAL_PORT
    )
    try:
        # Warm-up burst: proves the tunnel/upstream path works before we rely on
        # it, and its own failure is reported with cluster evidence rather than
        # as an unexplained "0/N delivered".
        sent, burst_err = _generate_gateway_traffic(TRAFFIC_BURST_N, TRAFFIC_LOCAL_PORT)
        if sent == 0:
            # Self-diagnosing failure: a bare "0/N delivered" hides whether the
            # tunnel, the Service endpoints, or the gateway itself is at fault.
            # Dump the evidence so the next run is conclusive instead of another
            # guess.
            raise AssertionError(_traffic_failure_detail(burst_err))

        # Keep traffic flowing WHILE the annotation is polled. The writer
        # recomputes RPS on its own interval and overwrites the annotation, so a
        # one-shot burst yields a transient peak that a slower poller can miss
        # indefinitely (observed in CI: peak 15.0 then 0 two seconds later).
        # Sustained load makes every sampled window non-zero, removing that race.
        traffic_stop = threading.Event()
        traffic_ok = [0]
        traffic_err = []

        def _traffic_loop():
            try:
                # Span BOTH load-driven windows: the writer publishes the
                # annotation, then the controller needs time to observe it and
                # scale. Stopping after the first window left the second with no
                # load, so rps decayed and the controller correctly held.
                ok, errs = _generate_gateway_traffic_sustained(
                    TRAFFIC_LOCAL_PORT,
                    ANNOTATION_TIMEOUT_S + SCALE_TIMEOUT_S,
                    rate_per_s=TRAFFIC_SUSTAINED_RATE,
                    stop=traffic_stop,
                )
                traffic_ok[0] = ok
                traffic_err.extend(errs)
            except Exception as exc:  # pragma: no cover - diagnostic only
                traffic_err.append(f"{type(exc).__name__}: {exc}")
            finally:
                traffic_stop.set()

        traffic_thread = threading.Thread(target=_traffic_loop, daemon=True)
        traffic_thread.start()

        # The WRITER must write a non-zero annotation (poll, generous window).
        # This is the producer→consumer link: real /metrics over the network →
        # writer computes RPS → writes the annotation the controller consumes.
        def writer_annotated():
            raw = _get_annotation(LOAD_RPS_ANNOTATION)
            try:
                rps = float(raw)
            except (TypeError, ValueError):
                return None
            if rps > 0:
                return rps
            return None

        try:
            writer_rps = _wait_for(
                writer_annotated,
                f"load-signal-writer to publish non-zero {LOAD_RPS_ANNOTATION} on {DEPLOY_NAME}",
                ANNOTATION_TIMEOUT_S,
            )
            assert writer_rps, (
                f"load-signal-writer never wrote a non-zero {LOAD_RPS_ANNOTATION} within "
                f"{ANNOTATION_TIMEOUT_S}s (last raw={_get_annotation(LOAD_RPS_ANNOTATION)!r}). "
                f"FAILING rather than falling back to the manual annotation: the "
                f"writer→annotation→controller chain is what this test exists to prove. "
                f"Check `kubectl logs -l app.kubernetes.io/component=load-signal-writer -n {NAMESPACE}` "
                f"and `kubectl logs -l app.kubernetes.io/component=gateway -n {NAMESPACE}`."
            )

            # Now the CONSUMER (controller) must react: scale 2→≥3.
            def scaled_up():
                r = _get_replicas()
                if r is not None and r >= 3:
                    return r
                return None

            up = _wait_for(
                scaled_up,
                f"scale-up (spec.replicas > 2) on {DEPLOY_NAME}",
                SCALE_TIMEOUT_S,
            )
            assert isinstance(up, int) and up >= 3, (
                f"controller did not scale up after writer annotation "
                f"(load-rps={writer_rps}): replicas={up!r}"
            )
        finally:
            # Stop the sustained generator only once BOTH load-driven assertions
            # have resolved. Retiring it after the annotation check alone was a
            # bug: the controller then saw rps decay to 0 and correctly held, so
            # the scale-up assertion timed out even though the chain was healthy
            # (observed in CI: writer annotated 17.0 → 8.0 → 2.0 → 0 while the
            # poller had already stopped generating traffic). Traffic must span
            # the annotation AND the scale-up window.
            traffic_stop.set()
            traffic_thread.join(timeout=15)

        # Freeze gate must exist and be frozen (scale-up sets FreezeSilver=true).
        def frozen():
            cm = _freeze_configmap()
            if cm and cm.get("data", {}).get("status") == "frozen":
                return cm
            return None

        freeze_cm = _wait_for(
            frozen, f"freeze gate {FREEZE_CONFIGMAP} status=frozen", SCALE_TIMEOUT_S
        )
        assert freeze_cm is not None, "freeze gate ConfigMap not written / not frozen"

        # Decision audit annotation should be present on the Deployment.
        action = _wait_for(
            lambda: _get_annotation(LAST_ACTION_ANN) or None,
            f"decision annotation {LAST_ACTION_ANN}",
            SCALE_TIMEOUT_S,
        )
        assert action, "no decision annotation written by controller"
    finally:
        _stop_port_forward(fwd)

    # 8. Scale DOWN: drop to low load and assert replicas decrease. Driven by the
    #    manual annotation (deterministic); scale-up above stayed writer-driven.
    down_start = _get_replicas()
    _set_load_rps(LOW_RPS)

    def scaled_down():
        r = _get_replicas()
        if r is not None and down_start is not None and r < down_start:
            return r
        return None

    down = _wait_for(
        scaled_down,
        f"scale-down (spec.replicas < {down_start}) on {DEPLOY_NAME}",
        SCALE_TIMEOUT_S,
    )
    assert isinstance(down, int) and down < down_start, (
        f"scale-down did not happen: start={down_start} now={down!r}"
    )

    # 8b. Leader-election failover chaos (on the REAL cluster, not a fake
    #     clientset): delete the controller pod and assert a new pod acquires
    #     the lease within the failover window. This proves the production
    #     single-writer guarantee end-to-end: if the leader dies, another
    #     replica takes over rather than the control loop silently stalling.
    #     The controller runs with leader election enabled (chart default),
    #     so the Deployment will replace the deleted pod and the new instance
    #     must win the lease.
    pods_before = _controller_pods()
    old_holder = _lease_holder()
    assert pods_before, "no tidal-controller pod to delete for failover chaos"
    # Delete ALL controller pods (replicas=1 → just the leader). Using the
    # explicit pod list avoids relying on label-selector delete semantics.
    for pod in pods_before:
        _run(
            [
                "kubectl",
                "delete",
                "pod",
                pod,
                "-n",
                NAMESPACE,
                "--wait=false",
                "--grace-period=0",
                "--force",
            ],
            timeout=60,
        )

    def failover_done():
        pods = _controller_pods()
        if not pods:
            return None
        # The new pod must be Ready AND a lease holder must exist and differ
        # from the old one (a fresh holderIdentity = the new instance won the
        # lease). If the Deployment hasn't rolled yet, pods may be empty.
        if not any(_pod_ready(p) for p in pods):
            return None
        holder = _lease_holder()
        if holder and (old_holder is None or holder != old_holder):
            return (pods, holder)
        return None

    result = _wait_for(
        failover_done,
        f"controller failover (new pod Ready + lease re-acquired, != {old_holder!r})",
        FAILOVER_TIMEOUT_S,
    )
    assert result, (
        f"controller did not fail over within {FAILOVER_TIMEOUT_S}s after pod "
        f"delete. pods={_controller_pods()} holder={_lease_holder()!r}. "
        f"The leader-election loop may be dead — check "
        f"`kubectl logs -l app.kubernetes.io/component=tidal-controller -n {NAMESPACE}`."
    )
    new_pods, new_holder = result
    assert new_holder != old_holder, (
        f"lease holder did not change after failover (still {new_holder!r}); "
        f"expected the replacement pod to acquire a fresh lease."
    )
    print(
        f"failover OK: controller replaced (pods {pods_before} -> {new_pods}), "
        f"lease holder {old_holder!r} -> {new_holder!r}"
    )

    # 9. (Optional, best-effort) Console readback of the freeze gate.
    #
    # The console Deployment is NOT gated by an `enabled` flag in the chart, so
    # it is always rendered — a pod object will exist even when the console can
    # never run. The wiring e2e only builds/loads the operator-family :ci
    # images (tidal-controller / load-signal-writer / inference-gateway /
    # operator); there is no console image, so the console pod stays un-runnable
    # (ImagePullBackOff) and `kubectl port-forward svc/traininfer-console`
    # exits rc=1. Checking only for pod *existence* therefore turned an
    # explicitly-optional step into a hard failure.
    #
    # Gate on the pod actually being Ready instead: that is the real precondition
    # for a working port-forward. When the console is not deployed for real (the
    # normal case for this test), skip — which is exactly what "optional,
    # best-effort" is meant to mean.
    console_pod = _console_ready_pod()
    if not console_pod:
        print(
            "console not running in this namespace (no Ready console pod); "
            "skipping optional API readback assert"
        )
        return

    svc_name = _console_service()
    local_port = 18765
    fwd = _start_port_forward(svc_name, 8765, local_port=local_port)
    try:
        data = _console_tidal_admission(local_port)
        assert data.get("published") is True, (
            f"console /api/cluster/tidal-admission published=false: {data}"
        )
        assert data.get("frozenPools") is not None, (
            f"console tidal-admission missing frozenPools: {data}"
        )
    finally:
        _stop_port_forward(fwd)


# ---------------------------------------------------------------------------
# Helpers for the optional pieces (pod/service lookup, console readback, yaml).
# ---------------------------------------------------------------------------
def _tidal_controller_pod():
    try:
        p = _run(
            [
                "kubectl",
                "get",
                "pod",
                "-n",
                NAMESPACE,
                "-l",
                "app.kubernetes.io/component=tidal-controller",
                "-o",
                "jsonpath={.items[0].metadata.name}",
            ],
            timeout=60,
        )
        if p.returncode == 0 and (p.stdout or "").strip():
            return p.stdout.strip()
    except Exception:
        pass
    return None


def _console_ready_pod():
    """Name of a console pod that is actually Ready, else None.

    Note this is not a plain pod-existence check: the chart renders the console
    Deployment unconditionally, so a pod object exists even when the image is
    absent and the pod is stuck in ImagePullBackOff. Port-forward needs a
    *running* pod, so the optional readback must gate on readiness, not
    existence.

    Reads the full pod list as JSON and filters on
    ``status.conditions[type==Ready].status == "True"`` client-side: kubectl's
    jsonpath cannot filter on a list element's field reliably across versions,
    and ``.items[0]`` would pick an arbitrary (possibly not-Ready) pod.

    Any failure — kubectl error, unparseable output, missing fields — yields
    None, i.e. "no usable console", which makes the caller skip the optional
    readback rather than fail the test.
    """
    try:
        p = _run(
            [
                "kubectl",
                "get",
                "pod",
                "-n",
                NAMESPACE,
                "-l",
                "app.kubernetes.io/component=console",
                "-o",
                "json",
            ],
            timeout=60,
        )
        if p.returncode != 0:
            return None
        items = (json.loads(p.stdout or "{}") or {}).get("items") or []
        for item in items:
            conds = (item.get("status") or {}).get("conditions") or []
            if any(
                c.get("type") == "Ready" and c.get("status") == "True" for c in conds
            ):
                return (item.get("metadata") or {}).get("name")
    except Exception:
        pass
    return None


def _console_service():
    # fullname = traininfer (release) + chart name; with release "traininfer"
    # containing the chart name "traininfer", fullname = "traininfer".
    return "traininfer-console"


def _to_yaml(obj):
    """Minimal stdlib-only YAML emitter for the flat manifests we emit (no
    external deps). The objects are small and structurally simple."""
    return dumps(obj)


def _mock_inference_deployment(replicas):
    # No load-rps annotation: the real load-signal-writer owns that annotation
    # (scale-up is writer-driven). Only a wiring label identifies the target.
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": DEPLOY_NAME,
            "namespace": NAMESPACE,
            "labels": {"app": DEPLOY_NAME, "traininfer.io/wiring": "true"},
        },
        "spec": {
            "replicas": replicas,
            "selector": {"matchLabels": {"app": DEPLOY_NAME}},
            "template": {
                "metadata": {"labels": {"app": DEPLOY_NAME}},
                "spec": {
                    "containers": [
                        {
                            "name": "nginx",
                            "image": "nginx:alpine",
                            "ports": [{"containerPort": 80}],
                        }
                    ],
                },
            },
        },
    }


def _start_port_forward(svc_name, remote_port, local_port=None, timeout_s=30):
    """`kubectl port-forward svc/<svc_name> <local>:<remote>`; return Popen.
    local_port defaults to remote_port; pass an explicit local port to avoid
    collisions (the console readback reuses 18765:8765 elsewhere).

    Waits until the local port actually accepts a connection rather than sleeping
    a fixed interval: `kubectl port-forward` must first resolve the Service, pick
    a pod, and open the forwarding tunnel, which on a cold CI runner regularly
    exceeds a flat 3s sleep. Returning early made callers send traffic at an
    unbound port and report a misleading "0/N delivered" instead of the real
    cause. If the process exits first, its stderr is surfaced verbatim."""
    if local_port is None:
        local_port = remote_port
    cmd = [
        "kubectl",
        "port-forward",
        f"svc/{svc_name}",
        f"{local_port}:{remote_port}",
        "-n",
        NAMESPACE,
    ]
    proc = subprocess.Popen(
        cmd, cwd=str(ROOT), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
    )
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if proc.poll() is not None:
            err = ""
            try:
                err = (proc.stderr.read() or b"").decode("utf-8", "replace").strip()
            except Exception:
                pass
            raise AssertionError(
                f"kubectl port-forward exited early (rc={proc.returncode}) for "
                f"svc/{svc_name} {local_port}:{remote_port} -n {NAMESPACE}.\n"
                f"--- stderr ---\n{err or '(empty)'}"
            )
        # A bare TCP connect is enough to prove the tunnel is bound; nothing is
        # sent, so the gateway sees no request and the counter is untouched.
        try:
            with socket.create_connection(("127.0.0.1", local_port), timeout=2):
                return proc
        except OSError:
            time.sleep(POLL_INTERVAL_S)
    # Timed out: report the process state and any stderr rather than failing
    # silently downstream.
    err = ""
    try:
        err = (proc.stderr.read() if proc.poll() is not None else b"") or b""
        err = err.decode("utf-8", "replace").strip()
    except Exception:
        pass
    _stop_port_forward(proc)
    raise AssertionError(
        f"port-forward to svc/{svc_name} {local_port}:{remote_port} -n {NAMESPACE} "
        f"did not become reachable within {timeout_s}s "
        f"(proc alive={proc.poll() is None}).\n--- stderr ---\n{err or '(empty)'}"
    )


def _stop_port_forward(proc):
    if proc is None:
        return
    try:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=10)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def _console_tidal_admission(local_port):
    url = f"http://127.0.0.1:{local_port}/api/cluster/tidal-admission"
    with urllib.request.urlopen(url, timeout=30) as resp:
        body = resp.read().decode("utf-8", "replace")
    return json.loads(body)


# ---------------------------------------------------------------------------
# Tiny stdlib-only YAML emitter (the manifests above are flat enough for it).
# ---------------------------------------------------------------------------
import textwrap as _tw  # noqa: E402

# Scalars PyYAML resolves to a non-string type. This mirrors PyYAML's own
# implicit-resolver regexes (yaml/resolver.py, Resolver.yaml1_1), covering the
# YAML 1.1 tag family: bool, null, int (dec/hex/oct/binary/sexagesimal/underscored),
# float (incl. .inf/.nan and exponents), and timestamp.
#
# Hand-rolled per-form checks were tried first and kept missing cases — Python's
# float() accepts "1_000" but rejects ".inf", and nothing caught "0x1f"/"0b101"/
# bare dates — so the resolver patterns are used directly instead of approximating.
_YAML_NON_STRING_RES = [
    re.compile(p)
    for p in (
        r"^(?:yes|Yes|YES|no|No|NO|true|True|TRUE|false|False|FALSE|on|On|ON|off|Off|OFF)$",
        r"^(?:null|Null|NULL|~|)$",
        r"^(?:[-+]?0b[0-1_]+|[-+]?0x[0-9a-fA-F_]+|[-+]?0o?[0-7_]+|[-+]?(?:0|[1-9][0-9_]*)|[-+]?[1-9][0-9_]*(:[0-5]?[0-9])+)$",
        r"^(?:[-+]?(?:[0-9][0-9_]*)\.[0-9_]*(?:[eE][-+][0-9]+)?"
        r"|\.[0-9_]+(?:[eE][-+][0-9]+)?"
        r"|[-+]?[0-9][0-9_]*(?:\.[0-9_]*)?[eE][-+]?[0-9]+"
        r"|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$",
        r"^(?:\d{4}-\d\d?-\d\d?"
        r"(?:[Tt]|[ \t]+)\d\d?:\d\d:\d\d(?:\.\d*)?(?:[ \t]*(?:Z|[-+]\d\d?(?::?\d\d)?))?"
        r"|\d{4}-\d\d?-\d\d?)$",
    )
]


def _yaml_scalar(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return str(v)
    s = str(v)
    if s == "":
        return '""'
    if (
        any(c in s for c in ":#{}[]&*!|>'\"%@`,")
        or s != s.strip()
        or s.startswith("- ")
        # 字符串若形如数字/布尔/null，裸标量会被 YAML 解析回非字符串类型，
        # 必须显式加引号。典型故障：ConfigMap.data 要求 map[string]string，
        # 而 "10"/"0.75" 被 dump 成裸 10/0.75 后，kubectl apply 报
        # "cannot unmarshal number into Go struct field ConfigMap.data of type string"。
        or _yaml_looks_non_string(s)
    ):
        return json.dumps(s)
    return s


def _yaml_looks_non_string(s):
    """True if the bare scalar ``s`` would resolve to a non-string type.

    Uses PyYAML's own implicit-resolver patterns (_YAML_NON_STRING_RES) rather than
    approximating with float()/str comparisons, so emission stays faithful to the
    source types. Kept regex-only on purpose: this module emits with the stdlib.
    """
    return any(rx.match(s) is not None for rx in _YAML_NON_STRING_RES)


def _yaml_key(k):
    if k == "" or any(c in k for c in ":#{}[]&*!|>'\"%@`,") or k != k.strip():
        return json.dumps(str(k))
    return k


def _dump(obj, indent=0):
    pad = "  " * indent
    lines = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, (dict, list)) and v:
                lines.append(f"{pad}{_yaml_key(k)}:")
                lines.extend(_dump(v, indent + 1))
            elif isinstance(v, (dict, list)):  # empty container
                lines.append(
                    f"{pad}{_yaml_key(k)}: {{}}"
                    if isinstance(v, dict)
                    else f"{pad}{_yaml_key(k)}: []"
                )
            else:
                lines.append(f"{pad}{_yaml_key(k)}: {_yaml_scalar(v)}")
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, (dict, list)):
                sub = _dump(item, indent + 1)
                first = sub[0].lstrip()
                lines.append(f"{pad}- {first}")
                lines.extend(sub[1:])
            else:
                lines.append(f"{pad}- {_yaml_scalar(item)}")
    else:
        lines.append(f"{pad}{_yaml_scalar(obj)}")
    return lines


def dumps(obj):
    return _tw.dedent("\n".join(_dump(obj)) + "\n").lstrip()
