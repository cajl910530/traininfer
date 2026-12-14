"""EMERGENCY CHANNEL — legacy tidal handoff executor. Does NOT use the state machine.

This is the previous ``sdmai-tidal.py``, kept verbatim.  It scales Deployments
directly, writes its own audit JSONL on the host and knows nothing about
``HandoffExecutor`` / ``HandoffDriver``.  Running it while the console executor
is healthy creates two writers for the same GPU.

Use it only when the console is unavailable and a human is watching.  For every
normal path use ``sdmai-tidal.py`` (thin shell) or ``POST /api/v2/handoffs``.
"""

import datetime
import json
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from zoneinfo import ZoneInfo


TOKEN_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")
TEXT = "sdmai-vllm"
VIDEO = "sdmai-wan22"
BASE = "https://kubernetes.default.svc"
APPS = "/apis/apps/v1/namespaces/gpu-lab/deployments/"
CORE = "/api/v1/namespaces/gpu-lab"
ENDPOINTS = {TEXT: "http://192.168.110.186:11434", VIDEO: "http://sdmai-wan22:8188"}
AUDIT = Path("/audit/handoffs.jsonl")
ZONE = ZoneInfo("Asia/Shanghai")


def audit(phase, workload, **details):
    event = {"at": datetime.datetime.now(ZONE).isoformat(), "phase": phase,
             "workload": workload, **details}
    line = json.dumps(event)
    with AUDIT.open("a", encoding="utf-8") as stream:
        stream.write(line + "\n")
    print(line, flush=True)


def request(url, body=None, method=None, headers=None, context=None, timeout=10):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data, headers or {}, method=method)
    with urllib.request.urlopen(req, context=context, timeout=timeout) as response:
        payload = response.read()
        return json.loads(payload) if payload else None


def kube(path, body=None):
    token = (TOKEN_DIR / "token").read_text().strip()
    context = ssl.create_default_context(cafile=str(TOKEN_DIR / "ca.crt"))
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/merge-patch+json"}
    return request(BASE + path, body, "PATCH" if body is not None else "GET", headers, context)


def wait_for(predicate, seconds, description):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (urllib.error.URLError, TimeoutError):
            pass
        time.sleep(3)
    raise TimeoutError(description)


def replicas(name):
    return kube(APPS + name + "/scale")["spec"].get("replicas", 0)


def scale(name, count):
    kube(APPS + name + "/scale", {"spec": {"replicas": count}})


def pods(name):
    return kube(CORE + "/pods?labelSelector=app%3D" + name)["items"]


def queue_empty():
    queue = request(ENDPOINTS[VIDEO] + "/queue")
    return not queue["queue_running"] and not queue["queue_pending"]


def health(name):
    if name == VIDEO:
        return bool(request(ENDPOINTS[VIDEO] + "/system_stats"))
    try:
        result = request(
            ENDPOINTS[TEXT] + "/v1/chat/completions",
            {"model": "qwen3-coder:30b", "messages": [{"role": "user", "content": "Say hello."}],
             "max_tokens": 8},
            headers={"Content-Type": "application/json"}, timeout=25,
        )
        return bool(result["choices"])
    except urllib.error.URLError:
        return False


def stop(name):
    scale(name, 0)
    wait_for(lambda: not pods(name), 100, f"{name} Pod did not release")
    audit("released", name)


def verify_video():
    endpoint = ENDPOINTS[VIDEO]
    workflow = json.loads(Path("/controller/sdmai-wan22-smoke.json").read_text())
    result = request(endpoint + "/prompt", workflow, headers={"Content-Type": "application/json"})
    prompt_id = result["prompt_id"]
    audit("video_submitted", VIDEO, prompt_id=prompt_id)

    def completed():
        record = request(endpoint + "/history/" + prompt_id).get(prompt_id)
        if not record:
            return False
        if record["status"]["status_str"] != "success":
            raise RuntimeError(f"video smoke failed: {prompt_id}: {record['status']}")
        files = [item["filename"] for output in record["outputs"].values()
                 for item in output.get("images", []) if item["filename"].endswith(".mp4")]
        if not files:
            raise RuntimeError(f"no MP4 recorded for {prompt_id}")
        audit("video_generated", VIDEO, prompt_id=prompt_id, files=files)
        return True

    wait_for(completed, 150, f"video smoke timed out: {prompt_id}")


def start(name, *, smoke=True):
    scale(name, 1)
    wait_for(lambda: kube(APPS + name)["status"].get("availableReplicas") == 1,
             480, f"{name} did not become available")
    wait_for(lambda: health(name), 90, f"{name} application probe failed")
    if name == VIDEO and smoke:
        verify_video()
    audit("verified" if smoke else "rollback_ready", name)


def target_at(now):
    # Begin the reverse handoff before the 08:00 service deadline.
    return VIDEO if now.hour == 23 or (now.hour, now.minute) < (7, 40) else TEXT


def main():
    now = datetime.datetime.now(ZONE)
    if now.hour == 8 and now.minute >= 1:
        night = now.date() - datetime.timedelta(days=1)
        previous = AUDIT.read_text().splitlines() if AUDIT.exists() else []
        if not any(event.get("phase") == "nightly_validation" and event.get("night") == str(night)
                   for event in map(json.loads, previous)):
            result = subprocess.run(
                [sys.executable, "-B", "/controller/sdmai-tidal-verify.py", str(night), "--audit", str(AUDIT)],
                capture_output=True, text=True, check=False,
            )
            audit("nightly_validation", TEXT, night=str(night), passed=result.returncode == 0,
                  report=json.loads(result.stdout) if result.stdout else result.stderr)
    target = target_at(now)
    source = VIDEO if target == TEXT else TEXT
    desired = replicas(target)
    current = replicas(source)
    print(f"{now.isoformat()} target={target} desired={desired} source={source} current={current}", flush=True)
    if target == VIDEO and current == 1 and desired == 0 and AUDIT.exists():
        retry_after = now - datetime.timedelta(minutes=15)
        events = map(json.loads, AUDIT.read_text().splitlines())
        if any(event.get("phase") == "handoff_failed" and event.get("workload") == VIDEO
               and datetime.datetime.fromisoformat(event["at"]) > retry_after for event in events):
            print("Retaining text service during video retry cooldown", flush=True)
            return
    if desired == 1 and current == 0 and not pods(source):
        if kube(APPS + target)["status"].get("availableReplicas") == 1:
            print(f"already serving {target}", flush=True)
            return
        start(target)
        return
    audit("handoff_started", target, source=source)
    if current and source == VIDEO:
        wait_for(queue_empty, 420, "video queue is still busy")
    stop(source)
    try:
        start(target)
    except Exception as error:
        audit("handoff_failed", target, source=source, error=str(error))
        stop(target)
        start(source, smoke=source != VIDEO)
        raise


if __name__ == "__main__":
    main()
