"""Tidal CronJob thin shell — submit an intent, let the console execute it.

This used to be a second, independent handoff executor: it scaled Deployments
itself, waited for pods, probed the apps, verified real business traffic,
rolled back on failure and wrote its own audit JSONL on the host.  That made
two writers for the same GPU: the console state machine and this script could
disagree about who owns the replicas.

Now there is exactly one writer — ``console/handoff_driver.HandoffDriver``.
This script only:

1. decides the target for the current time (read-only),
2. submits a handoff intent to the console (idempotent),
3. asks the console to execute it,
4. polls the operation until it reaches a terminal phase,
5. exits non-zero when the handoff did not succeed, so the CronJob status
   (and the alerting built on it) reflects reality.

The legacy implementation is kept as ``sdmai-tidal-legacy.py``.  It is an
emergency channel that bypasses the state machine; use it only when the
console is unavailable and a human is watching.
"""

import datetime
import json
import os
import sys
import time
import urllib.error
import urllib.request
from zoneinfo import ZoneInfo

ZONE = ZoneInfo("Asia/Shanghai")
TEXT = "sdmai-vllm"
VIDEO = "sdmai-wan22"

CONSOLE_URL = os.environ.get("CONSOLE_URL", "http://console.gpu-lab.svc.cluster.local:8081").rstrip("/")
CONSOLE_TOKEN = os.environ.get("CONSOLE_TOKEN", "")
POOL_ID = os.environ.get("POOL_ID", "default")
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "10"))
TIMEOUT_SECONDS = int(os.environ.get("TIMEOUT_SECONDS", "1500"))
COOLDOWN_MINUTES = int(os.environ.get("COOLDOWN_MINUTES", "15"))
MAX_ATTEMPTS_PER_NIGHT = int(os.environ.get("MAX_ATTEMPTS_PER_NIGHT", "2"))

TERMINAL = {"SUCCEEDED", "FAILED", "ROLLED_BACK", "CANCELLED"}


def emit(event, **fields):
    print(json.dumps({"at": datetime.datetime.now(ZONE).isoformat(), "event": event, **fields},
                     ensure_ascii=False), flush=True)


def call(method, path, body=None, headers=None, timeout=20):
    data = None if body is None else json.dumps(body).encode()
    request_headers = {"Content-Type": "application/json"}
    if CONSOLE_TOKEN:
        request_headers["Authorization"] = f"Bearer {CONSOLE_TOKEN}"
    request_headers.update(headers or {})
    req = urllib.request.Request(CONSOLE_URL + path, data, request_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            payload = response.read()
            return response.status, (json.loads(payload) if payload else {})
    except urllib.error.HTTPError as error:
        payload = error.read()
        try:
            return error.code, json.loads(payload)
        except ValueError:
            return error.code, {"error": payload.decode("utf-8", "replace")}


def target_at(now):
    # Begin the reverse handoff before the 08:00 service deadline.
    return "video" if now.hour == 23 or (now.hour, now.minute) < (7, 40) else "text"


def already_serving(target):
    """Read-only check so a steady state does not create an operation per minute."""
    status, state = call("GET", "/api/tidal/scheduler/state")
    if status != 200:
        emit("state_unavailable", status=status, detail=state)
        return False
    if state.get("current_workload") != target:
        return False
    served = state.get(target) or {}
    other = state.get("text" if target == "video" else "video") or {}
    return served.get("availableReplicas", 0) >= 1 and other.get("replicas", 0) == 0


def recent_failure(now):
    """True when a failed attempt for this pool is still inside the cooldown."""
    status, payload = call("GET", f"/api/v2/handoffs?poolId={POOL_ID}")
    if status != 200:
        emit("attempt_history_unavailable", status=status, detail=payload)
        return False, 0
    operations = payload.get("operations", [])
    cutoff = now - datetime.timedelta(minutes=COOLDOWN_MINUTES)
    attempts = 0
    for operation in operations:
        if operation.get("night") != now.strftime("%Y-%m-%d"):
            continue
        attempts += 1
        if operation.get("phase") not in TERMINAL or operation.get("phase") == "SUCCEEDED":
            continue
        finished = operation.get("finishedAt") or operation.get("startedAt")
        if not finished:
            continue
        try:
            when = datetime.datetime.fromisoformat(finished.replace("Z", "+00:00"))
        except ValueError:
            continue
        if when.astimezone(ZONE) > cutoff:
            return True, attempts
    return False, attempts


def main():
    now = datetime.datetime.now(ZONE)
    target = target_at(now)
    night = now.strftime("%Y-%m-%d")
    emit("tick", target=target, night=night, pool=POOL_ID, console=CONSOLE_URL)

    if already_serving(target):
        emit("already_serving", target=target)
        return 0

    cooling, attempts = recent_failure(now)
    if cooling:
        emit("cooldown", target=target, cooldownMinutes=COOLDOWN_MINUTES)
        return 0
    if attempts >= MAX_ATTEMPTS_PER_NIGHT:
        emit("attempt_limit_reached", target=target, attempts=attempts,
             limit=MAX_ATTEMPTS_PER_NIGHT)
        return 1

    status, accepted = call(
        "POST",
        "/api/tidal/scheduler/handoff",
        {
            "target": target,
            "poolId": POOL_ID,
            "reason": "cron",
            "idempotencyKey": f"cron-{night}-{target}",
        },
    )
    if status not in (200, 202):
        emit("intent_rejected", status=status, detail=accepted)
        return 1
    operation_id = accepted.get("operationId")
    if not operation_id:
        emit("intent_rejected", status=status, detail=accepted)
        return 1
    emit("intent_accepted", operationId=operation_id, phase=accepted.get("phase"))

    if accepted.get("phase") in TERMINAL:
        emit("terminal_on_arrival", operationId=operation_id, phase=accepted["phase"])
        return 0 if accepted["phase"] == "SUCCEEDED" else 1

    status, started = call("POST", f"/api/v2/handoffs/{operation_id}/run", {})
    if status not in (200, 202, 409):
        emit("run_rejected", operationId=operation_id, status=status, detail=started)
        return 1
    emit("execution_requested", operationId=operation_id, status=status,
         execution=started.get("execution"))

    deadline = time.monotonic() + TIMEOUT_SECONDS
    last_phase = None
    while time.monotonic() < deadline:
        status, detail = call("GET", f"/api/v2/handoffs/{operation_id}")
        if status != 200:
            emit("poll_failed", operationId=operation_id, status=status, detail=detail)
            time.sleep(POLL_SECONDS)
            continue
        phase = detail.get("phase")
        if phase != last_phase:
            emit("phase", operationId=operation_id, phase=phase, lastError=detail.get("lastError"))
            last_phase = phase
        if phase in TERMINAL:
            emit("finished", operationId=operation_id, phase=phase,
                 outcome=detail.get("outcome"), lastError=detail.get("lastError"))
            return 0 if phase == "SUCCEEDED" else 1
        time.sleep(POLL_SECONDS)

    emit("poll_timeout", operationId=operation_id, phase=last_phase, timeoutSeconds=TIMEOUT_SECONDS)
    return 1


if __name__ == "__main__":
    sys.exit(main())
