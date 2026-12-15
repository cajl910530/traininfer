"""E2E tests for the kube-api-server sidecar (HTTP) code path.

These tests exercise the *sidecar* branch of each K8s handler by monkeypatching
``console.KUBE_API_URL`` to a truthy value and patching ``console.kube_http_available``
to return True, then mocking the per-resource ``kube_http_*`` helpers. The kubectl
subprocess path (covered by the sibling tests) is left untouched.
"""

import io
import json
import sys
from pathlib import Path
from unittest.mock import Mock

# Ensure console/ is importable (server.py imports sibling modules by name).
_CONSOLE_DIR = str(Path(__file__).resolve().parents[2] / "console")
if _CONSOLE_DIR not in sys.path:
    sys.path.insert(0, _CONSOLE_DIR)

from test_cluster_console import console  # noqa: E402


def _handler(**attrs):
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.path = attrs.pop("path", "/")  # page()/paginate() read self.path
    for key, value in attrs.items():
        setattr(handler, key, value)
    return handler


def _json_body(data):
    body = json.dumps(data).encode()
    headers = Mock()
    headers.get.return_value = str(len(body))
    headers.get_content_type.return_value = "application/json"
    rfile = io.BytesIO(body)
    return body, headers, rfile


def test_list_verl_uses_sidecar(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    job = {
        "metadata": {"name": "run-1", "creationTimestamp": "2026-11-28T14:00:00Z"},
        "status": {"conditions": []},
    }
    jobs = Mock(return_value=[job])
    monkeypatch.setattr(console, "kube_http_jobs", jobs)
    handler = _handler()
    handler.list_verl()
    jobs.assert_called_once_with("traininfer.io/runtime=verl")
    handler.send.assert_called_once_with(
        200,
        {
            "items": [
                {
                    "name": "run-1",
                    "uid": None,
                    "phase": "Pending",
                    "reason": None,
                    "message": None,
                    "finishedAt": None,
                    "canResume": False,
                    "createdAt": "2026-11-28T14:00:00Z",
                }
            ]
        },
    )


def test_verl_logs_uses_sidecar(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    job = {"metadata": {"uid": "u1", "labels": {"traininfer.io/runtime": "verl"}}}
    pods = {
        "items": [
            {
                "metadata": {
                    "name": "p1",
                    "ownerReferences": [
                        {"kind": "Job", "uid": "u1", "controller": True}
                    ],
                },
                "status": {"phase": "Running"},
            }
        ]
    }
    monkeypatch.setattr(console, "kube_http_job", Mock(return_value=job))
    monkeypatch.setattr(console, "kube_http_pods", Mock(return_value=pods))
    monkeypatch.setattr(console, "kube_http_pod_logs", Mock(return_value="line1"))
    handler = _handler()
    handler.verl_logs("run-1")
    handler.send.assert_called_once_with(200, {"pod": "p1", "log": "line1"})


def test_stop_verl_uses_sidecar(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    job = {
        "metadata": {
            "uid": "u1",
            "resourceVersion": "5",
            "labels": {"traininfer.io/runtime": "verl"},
        },
        "spec": {},
        "status": {},
    }
    monkeypatch.setattr(console, "kube_http_job", Mock(return_value=job))
    suspend = Mock(return_value={"suspended": True})
    monkeypatch.setattr(console, "kube_http_suspend_job", suspend)
    body, headers, rfile = _json_body({"uid": "u1"})
    handler = _handler(headers=headers, rfile=rfile)
    handler.stop_verl("run-1")
    suspend.assert_called_once_with("run-1")
    handler.send.assert_called_once_with(202, {"accepted": True})


def test_submit_verl_uses_sidecar(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    manifest = {
        "name": "grpo",
        "image": "registry.local/verl@sha256:" + "a" * 64,
        "pool": "cuda",
        "gpus": 1,
        "models": "models",
        "datasets": "data",
        "checkpoints": "outputs",
    }
    body, headers, rfile = _json_body(manifest)
    # PVC check passes (all three claims reported healthy).
    monkeypatch.setattr(
        console,
        "kube_http_pvc",
        Mock(
            return_value={
                "items": [
                    {"metadata": {"name": n}, "status": {"phase": "Bound"}}
                    for n in ("models", "data", "outputs")
                ]
            }
        ),
    )
    created = {"metadata": {"name": "grpo"}}
    create = Mock(return_value=created)
    monkeypatch.setattr(console, "kube_http_create_job", create)
    handler = _handler(headers=headers, rfile=rfile)
    handler.submit_verl()
    create.assert_called_once()
    assert create.call_args.args[0]["metadata"]["name"] == "grpo"
    handler.send.assert_called_once_with(201, {"name": "grpo", "namespace": "ns"})


def test_cluster_jobs_list_uses_sidecar(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    monkeypatch.setattr(
        console,
        "kube_http_traininferjobs",
        Mock(
            return_value={
                "items": [{"spec": {"distributedTraining": {}}}, {"spec": {}}]
            }
        ),
    )
    handler = _handler()
    handler.cluster_jobs_list()
    handler.send.assert_called_once()
    code, payload = handler.send.call_args.args
    assert code == 200
    assert payload["context"] == "ctx" and payload["namespace"] == "ns"
    assert (
        payload["total"] == 1
    )  # only the distributedTraining item survives the filter


def test_tidal_admission_uses_sidecar(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    monkeypatch.setattr(
        console,
        "kube_http_configmap",
        Mock(
            return_value={
                "data": {"nvidia": "frozen"},
                "metadata": {
                    "annotations": {
                        "tidal-freeze.traininfer.io/nvidia": "2026-11-28T00:00:00Z"
                    }
                },
            }
        ),
    )
    handler = _handler()
    handler.tidal_admission()
    handler.send.assert_called_once_with(
        200,
        {
            "published": True,
            "frozenPools": ["nvidia"],
            "restorations": {},
            "frozenSince": {"nvidia": "2026-11-28T00:00:00Z"},
            "lastFreezeAssertion": {"nvidia": "2026-11-28T00:00:00Z"},
        },
    )


def test_model_services_list_uses_sidecar(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    from model_service import LABEL, cluster_service

    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    deployed = {
        "metadata": {
            "name": "model",
            "namespace": "ns",
            "uid": "u1",
            "labels": {LABEL: "model"},
        }
    }
    monkeypatch.setattr(
        console, "kube_http_deployments", Mock(return_value={"items": [deployed]})
    )
    monkeypatch.setattr(
        console,
        "kube_http_services",
        Mock(return_value={"items": [cluster_service(deployed)]}),
    )
    handler = _handler()
    handler.model_services_list()
    handler.send.assert_called_once()
    payload = handler.send.call_args.args[1]
    assert payload["items"][0]["clusterAddress"] == "model.ns.svc:8000"


def test_scale_model_uses_sidecar(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("ctx", "ns"), raising=False)
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    from model_service import LABEL

    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    monkeypatch.setattr(
        console,
        "kube_http_deployment",
        Mock(
            return_value={
                "metadata": {"labels": {LABEL: "model"}, "resourceVersion": "42"},
                "spec": {"replicas": 1},
            }
        ),
    )
    scale = Mock(return_value={"scaled": True})
    monkeypatch.setattr(console, "kube_http_scale_deployment", scale)
    body, headers, rfile = _json_body({"current": 1, "target": 3})
    handler = _handler(headers=headers, rfile=rfile)
    handler.scale_model("model")
    scale.assert_called_once_with("model", 3, 1, "42")
    handler.send.assert_called_once_with(202, {"desiredReplicas": 3})


def test_kube_http_available_false_when_url_unset(monkeypatch):
    monkeypatch.setattr(console, "KUBE_API_URL", None, raising=False)
    # With no URL configured the sidecar branch is never taken.
    assert console.kube_http_available() is False


def test_cluster_config_post_calls_sidecar_connect(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("old", "old-ns"), raising=False)
    monkeypatch.setattr(console, "KUBE_API_URL", "http://127.0.0.1:8090", raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    monkeypatch.setattr(console, "kube_reachable", lambda: True)
    monkeypatch.setattr(console, "save_cluster_config", Mock())
    connect = Mock(return_value={"connected": True})
    monkeypatch.setattr(console, "kube_http_connect", connect)
    body = json.dumps({"context": "newctx", "namespace": "newns"}).encode()
    headers = Mock()
    headers.get.return_value = str(len(body))
    handler = _handler(headers=headers, rfile=io.BytesIO(body))
    handler.audit = Mock()
    handler.cluster_config_post()
    connect.assert_called_once_with("newctx", "newns", None)
    handler.send.assert_called_once()
    assert handler.send.call_args.args[0] == 200
    assert handler.send.call_args.args[1]["connected"] is True


def test_cluster_jobs_missing_route_falls_back_only_for_404(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    monkeypatch.setattr(console, "kube_http_available", lambda: True)
    sidecar = Mock(side_effect=console.KubeHTTPError(404, "route missing"))
    monkeypatch.setattr(console, "kube_http_traininferjobs", sidecar)
    items = [{"metadata": {"uid": "a"}, "spec": {"distributedTraining": {}}}]
    runner = Mock(return_value=Mock(returncode=0, stdout=json.dumps({"items": items})))
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = _handler(path="/api/cluster/jobs", send_error=Mock())
    handler.cluster_jobs_list()
    assert handler.send.call_args.args[0] == 200
    assert handler.send.call_args.args[1]["items"] == items
    assert runner.call_args.args[0] == [
        "kubectl", "--context", "staging", "-n", "training", "--request-timeout=10s",
        "get", "traininferjobs.traininfer.io", "-o", "json",
    ]
    runner.reset_mock()
    sidecar.side_effect = console.KubeHTTPError(403, "forbidden")
    handler.cluster_jobs_list()
    runner.assert_not_called()
    assert handler.send_error.call_args.args[0] == 502
