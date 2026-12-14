#!/usr/bin/env python3
"""集群内测量 Job：清单形态、结果解析、失败不留空数字。"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "console"))

import incluster_measure as im  # noqa: E402


def spec(**kwargs):
    params = dict(
        name="traininfer-video-baseline-test",
        namespace="gpu-lab",
        endpoint="http://sdmai-wan22:8188",
        body={"prompt": {"1": {"class_type": "UNETLoader", "inputs": {}}}},
        requests=1,
        timeout_s=600.0,
        poll_interval_s=1.0,
    )
    params.update(kwargs)
    return im.JobSpec(**params)


def test_manifest_is_minimal_and_restart_never():
    manifest = spec().manifest()
    assert manifest["kind"] == "Job"
    assert manifest["metadata"]["namespace"] == "gpu-lab"
    pod = manifest["spec"]["template"]["spec"]
    assert pod["restartPolicy"] == "Never"
    assert manifest["spec"]["backoffLimit"] == 0
    container = pod["containers"][0]
    assert container["image"].startswith("docker.io/library/python")
    # 端点/请求数/超时都从 argv 传，脚本本身不硬编码集群地址
    assert container["command"][3] == im.MEASURE_SCRIPT
    assert container["command"][4] == "http://sdmai-wan22:8188"
    assert container["command"][6] == "1"


def test_manifest_body_is_serialised_not_interpolated():
    body = {"prompt": {"1": {"inputs": {"text": "a \"quoted\" prompt"}}}}
    manifest = spec(body=body).manifest()
    arg = manifest["spec"]["template"]["spec"]["containers"][0]["command"][5]
    assert json.loads(arg) == body


def test_parse_result_takes_last_marker():
    logs = "\n".join(
        [
            "starting",
            '@@RESULT@@{"latenciesMs": [1.0], "failures": []}',
            "noise",
            '@@RESULT@@{"latenciesMs": [620000.0], "failures": []}',
        ]
    )
    parsed = im.parse_result(logs)
    assert parsed["latenciesMs"] == [620000.0]


def test_parse_result_ignores_malformed_marker():
    assert im.parse_result('@@RESULT@@{"latenciesMs": [') is None
    assert im.parse_result("no marker here") is None


class FakeJobClient:
    def __init__(self, statuses, logs):
        self.statuses = list(statuses)
        self.logs_text = logs
        self.created = []

    def create(self, manifest):
        self.created.append(manifest)
        return manifest

    def status(self, name):
        return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]

    def logs(self, name):
        return self.logs_text


def test_run_job_success_parses_measurement():
    client = FakeJobClient(
        [{"active": 1}, {"succeeded": 1}],
        '@@RESULT@@{"latenciesMs": [610000.0], "submitMs": [12.0], "failures": []}',
    )
    report = im.run_job(spec(), client, clock=lambda: 0.0, sleep=lambda _s: None)
    assert report["status"] == "succeeded"
    assert report["measurement"]["latenciesMs"] == [610000.0]
    assert client.created


def test_run_job_without_marker_is_not_a_measurement():
    client = FakeJobClient([{"succeeded": 1}], "all good, nothing measured")
    report = im.run_job(spec(), client, clock=lambda: 0.0, sleep=lambda _s: None)
    assert report["status"] == "no_result_marker"
    assert "measurement" not in report


def test_run_job_with_zero_success_is_refused():
    client = FakeJobClient(
        [{"succeeded": 1}],
        '@@RESULT@@{"latenciesMs": [], "failures": ["request 0: status=error"]}',
    )
    report = im.run_job(spec(), client, clock=lambda: 0.0, sleep=lambda _s: None)
    assert report["status"] == "no_successful_requests"
    assert "request 0" in json.dumps(report["measurement"])


def test_run_job_failure_keeps_logs_for_inspection():
    client = FakeJobClient([{"failed": 1}], "Traceback: CUDA out of memory")
    report = im.run_job(spec(), client, clock=lambda: 0.0, sleep=lambda _s: None)
    assert report["status"] == "job_failed"
    assert "out of memory" in report["logsTail"]


def test_run_job_timeout_does_not_invent_a_result():
    ticks = iter([0.0, 0.0, 10.0, 5000.0])
    client = FakeJobClient([{"active": 1}], "still running")
    report = im.run_job(
        spec(active_deadline_s=100),
        client,
        clock=lambda: next(ticks, 5000.0),
        sleep=lambda _s: None,
    )
    assert report["status"] == "job_timeout"
    assert "measurement" not in report


def test_logs_resolves_job_pod_by_label():
    """sidecar 的 /jobs/{name}/logs 会把 name 当 Pod 名，必须按 job-name 标签找 Pod。"""
    client = im.KubeJobClient("http://sidecar:8090")
    asked = {}

    def fake_pods(label):
        asked["label"] = label
        return [{"metadata": {"name": "job-pod-abc"}}]

    def fake_text(path, params=None):
        asked["path"] = path
        return 'hello\n@@RESULT@@{"latenciesMs": [2.0], "failures": []}'

    client.pods = fake_pods
    client._get_text = fake_text
    logs = client.logs("traininfer-video-baseline-x")
    assert asked["label"] == "job-name=traininfer-video-baseline-x"
    assert asked["path"] == "/api/kube/pods/job-pod-abc/logs"
    assert im.parse_result(logs)["latenciesMs"] == [2.0]


def test_logs_without_pod_is_an_error_not_empty_output():
    client = im.KubeJobClient("http://sidecar:8090")
    client.pods = lambda label: []
    try:
        client.logs("missing")
    except im.JobError as exc:
        assert "找不到" in str(exc)
    else:
        raise AssertionError("no pod must raise instead of returning empty logs")


# --- admission probe ------------------------------------------------------
#
# "Both pods Ready" does not mean the companion would take work: a submission
# gate answers 503 before the validator ever sees the request.  The probe asks
# that question without queueing anything, by sending a prompt with no nodes.


def _admission_client(status_code):
    return FakeJobClient(
        [{"succeeded": 1}],
        "@@RESULT@@" + json.dumps({"status": status_code, "detail": "body"}),
    )


def test_probe_admission_detects_closed_gate():
    result = im.probe_admission("http://sdmai-wan22:8188", _admission_client(503))
    assert result["accepting"] is False
    assert result["reason"] == "submission_gate_rejected"


def test_probe_admission_detects_open_gate():
    result = im.probe_admission("http://sdmai-wan22:8188", _admission_client(400))
    assert result["accepting"] is True
    assert result["reason"] == "reached_validator_empty_prompt_rejected"


def test_probe_admission_unexpected_status_is_not_assumed():
    result = im.probe_admission("http://sdmai-wan22:8188", _admission_client(200))
    assert result["accepting"] is None
    assert "unexpected_status_200" in result["reason"]


def test_probe_admission_without_marker_is_unknown():
    client = FakeJobClient([{"succeeded": 1}], "job ran, printed nothing useful")
    result = im.probe_admission("http://sdmai-wan22:8188", client)
    assert result["accepting"] is None
    assert "admission_probe_no_status" in result["reason"]


def test_probe_admission_submits_no_real_work():
    client = _admission_client(400)
    im.probe_admission("http://sdmai-wan22:8188", client, name="adm-test")
    command = client.created[0]["spec"]["template"]["spec"]["containers"][0]["command"]
    assert command[3] == im.ADMISSION_SCRIPT
    assert command[4] == "http://sdmai-wan22:8188"
    # endpoint only: no workflow body, no request count — nothing can be queued
    assert len(command) == 5
