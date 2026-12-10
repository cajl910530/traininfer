import importlib.util
import io
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

spec = importlib.util.spec_from_file_location(
    "console_server", Path(__file__).parents[2] / "console/server.py"
)
console = importlib.util.module_from_spec(spec)
spec.loader.exec_module(console)


def test_cluster_submit_list_and_cancel_are_namespace_scoped(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    runner = Mock(
        return_value=SimpleNamespace(returncode=0, stdout=b'{"items":[]}', stderr=b"")
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    path = "/api/cluster/jobs"

    handler.cluster(path)
    assert runner.call_args.args[0][1:5] == ["--context", "staging", "-n", "training"]
    handler.send.assert_called_with(
        200, {"namespace": "training", "context": "staging", "items": []}
    )

    manifest = {
        "kind": "TrainInferJob",
        "apiVersion": "traininfer.io/v1",
        "metadata": {"name": "training-job", "namespace": "training"},
        "spec": {"workloadKind": "OfflineTrain", "distributedTraining": {}},
    }
    body = json.dumps(manifest).encode()
    handler.rfile = io.BytesIO(body)
    handler.headers = Mock()
    handler.headers.get.return_value = str(len(body))
    handler.headers.get_content_type.return_value = "application/json"
    handler.cluster(path, submit=True)
    assert runner.call_args.args[0][-5:] == ["create", "-f", "-", "-o", "json"]
    assert json.loads(runner.call_args.kwargs["input"]) == manifest
    assert handler.send.call_args.args[0] == 201

    manifest["metadata"]["labels"] = {
        "traininfer.io/checkpoint-capable": "true",
        "traininfer.io/tidal-auto-resume": "true",
        "unrelated": "ignored",
    }
    manifest["spec"].update(qosClass="Silver", resources={"nodes": 1})
    body = json.dumps(manifest).encode()
    handler.headers.get.return_value = str(len(body))
    handler.rfile = io.BytesIO(body)
    handler.cluster(path, submit=True)
    sent = json.loads(runner.call_args.kwargs["input"])
    assert sent["metadata"]["labels"] == {
        "traininfer.io/checkpoint-capable": "true",
        "traininfer.io/tidal-auto-resume": "true",
    }

    handler.cluster(path + "/training-job/cancel")
    assert runner.call_args.args[0][-2:] == ["--cascade=foreground", "--wait=false"]
    handler.send.assert_called_with(202, {"accepted": True})


def test_cluster_benchmark_forwards_ready_deployment_and_cleans_up(
    monkeypatch, tmp_path
):
    import threading

    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    import benchmark
    import model_service

    model_revision = "a" * 64

    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    monkeypatch.setattr(console, "INFERENCE_URL", None, raising=False)
    monkeypatch.setattr(console, "BENCHMARK_LOCK", threading.Lock(), raising=False)
    monkeypatch.setattr(console, "DATA", tmp_path, raising=False)
    config = {
        "metadata": {
            "uid": "deployment-uid",
            "labels": {model_service.LABEL: "model-test"},
            "annotations": {
                "traininfer.io/served-model": "example",
                "traininfer.io/model-revision": model_revision,
                "traininfer.io/verified-manifest": "true",
                "deployment.kubernetes.io/revision": "2",
            },
        },
        "status": {"readyReplicas": 1},
        "spec": {
            "template": {
                "spec": {
                    "containers": [
                        {
                            "name": "inference",
                            "image": "runtime:test",
                            "command": ["serve"],
                            "args": ["--tensor-parallel-size", "2"],
                            "resources": {"limits": {"nvidia.com/gpu": 2, "cpu": "4"}},
                        }
                    ]
                }
            }
        },
    }
    command = Mock(
        return_value=SimpleNamespace(stdout=json.dumps(config).encode(), returncode=0)
    )
    members = {
        "items": [
            {
                "kind": "ReplicaSet",
                "metadata": {
                    "uid": "rs-current",
                    "annotations": {"deployment.kubernetes.io/revision": "2"},
                    "ownerReferences": [{"uid": "deployment-uid", "controller": True}],
                },
            },
            *[
                {
                    "kind": "Pod",
                    "metadata": {
                        "name": name,
                        "ownerReferences": [{"uid": owner, "controller": True}],
                    },
                    "spec": {
                        "nodeName": "worker-1",
                        "initContainers": [
                            {
                                "name": "verify-model",
                                "command": [
                                    "python",
                                    "-c",
                                    model_service.VERIFY,
                                    model_revision,
                                ],
                            }
                        ],
                    },
                    "status": {
                        "conditions": [{"type": "Ready", "status": "True"}],
                        "initContainerStatuses": [
                            {
                                "name": "verify-model",
                                "state": {"terminated": {"exitCode": 0}},
                            }
                        ],
                        "containerStatuses": [
                            {"name": "inference", "imageID": "sha256:" + owner}
                        ],
                    },
                }
                for name, owner in [
                    ("a-old-pod", "rs-old"),
                    ("z-current-pod", "rs-current"),
                ]
            ],
        ]
    }
    command.side_effect = [
        command.return_value,
        SimpleNamespace(stdout=json.dumps(members).encode(), returncode=0),
        SimpleNamespace(stdout=b"QA-accelerator", returncode=0),
        command.return_value,
    ]
    monkeypatch.setattr(console.subprocess, "run", command)
    forward = Mock()
    forward.stdout = io.StringIO("Forwarding from 127.0.0.1:45678 -> 8000\n")
    forward.poll.return_value = None
    launch = Mock(return_value=forward)
    monkeypatch.setattr(console.subprocess, "Popen", launch)
    measure = Mock(return_value={"succeeded": 4})
    monkeypatch.setattr(benchmark, "measure", measure)

    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.headers = Mock()
    handler.headers.get_content_type.return_value = "application/json"
    body = json.dumps(
        dict(
            service="model-test",
            model="example",
            prompt="hello",
            count=4,
            concurrency=2,
            maxTokens=16,
        )
    ).encode()
    handler.headers.get.return_value = str(len(body))
    handler.rfile = io.BytesIO(body)
    handler.benchmark()
    launch.assert_called_once()
    assert launch.call_args.args[0][-2:] == ["pod/z-current-pod", ":8000"]
    assert measure.call_args.args == (
        "http://127.0.0.1:45678/v1/chat/completions",
        "example",
        "hello",
        4,
        2,
        16,
    )
    assert callable(measure.call_args.kwargs["on_progress"])
    forward.kill.assert_called_once()
    forward.wait.assert_called_once()
    import hashlib

    fingerprint = hashlib.sha256(
        b'[["serve"],["--tensor-parallel-size","2"]]'
    ).hexdigest()
    run_id = handler.send.call_args.args[1]["runId"]
    handler.send.assert_called_with(
        200,
        {
            "succeeded": 4,
            "runId": run_id,
            "service": "model-test",
            "pool": None,
            "modelRevision": model_revision,
            "runtimeImage": "runtime:test",
            "runtimeArgsSha256": fingerprint,
            "acceleratorLimits": {"nvidia.com/gpu": "2"},
            "targetPod": "z-current-pod",
            "targetNode": "worker-1",
            "acceleratorModel": "QA-accelerator",
            "runtimeImageId": "sha256:rs-current",
            "verifiedManifest": True,
            "modelVerificationSource": "pod-init-container",
        },
    )
    record = console._get_store().get_benchmark(run_id)
    assert record is not None
    assert record["runtimeArgsSha256"] == fingerprint
    assert record["acceleratorLimits"] == {"nvidia.com/gpu": "2"}
    assert record["targetPod"] == "z-current-pod"
    assert record["acceleratorModel"] == "QA-accelerator"
    assert record["runtimeImageId"] == "sha256:rs-current"
    assert record["modelVerificationSource"] == "pod-init-container"

    handler.stop_model("model-test")
    assert command.call_args.args[0][-6:] == [
        "-l",
        f"{model_service.LABEL}=model-test",
        "--field-selector",
        "metadata.name=model-test",
        "--cascade=foreground",
        "--wait=false",
    ]
    handler.send.assert_called_with(202, {"accepted": True})


def test_cluster_workers_maps_current_attempt_to_pvc_logs(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    responses = [
        {
            "metadata": {"uid": "job-uid"},
            "status": {"retries": 2},
            "spec": {"distributedTraining": {"logClaimName": "logs"}},
        },
        {
            "items": [
                {
                    "metadata": {"name": "worker-0"},
                    "spec": {"nodeName": "node-a"},
                    "status": {
                        "phase": "Pending",
                        "containerStatuses": [
                            {
                                "name": "trainer",
                                "state": {"waiting": {"reason": "ImagePullBackOff"}},
                            }
                        ],
                    },
                }
            ]
        },
    ]
    runner = Mock(
        side_effect=[
            SimpleNamespace(stdout=json.dumps(item).encode()) for item in responses
        ]
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.cluster_workers("training-job")
    assert runner.call_args.args[0][-4:] == [
        "-l",
        "traininfer.io/attempt=ti-job-uid-2",
        "-o",
        "json",
    ]
    handler.send.assert_called_with(
        200,
        {
            "claim": "logs",
            "attempt": "ti-job-uid-2",
            "workers": [
                {
                    "pod": "worker-0",
                    "node": "node-a",
                    "phase": "Pending",
                    "reason": "ImagePullBackOff",
                    "logFile": "worker-0.log",
                }
            ],
        },
    )


def test_cluster_worker_log_only_executes_member_pods(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    job = {
        "metadata": {"uid": "job-uid"},
        "spec": {"distributedTraining": {"logClaimName": "logs"}},
    }
    pods = {
        "items": [{"metadata": {"name": "worker-0"}, "status": {"phase": "Running"}}]
    }
    runner = Mock(
        side_effect=[
            SimpleNamespace(stdout=json.dumps(job).encode()),
            SimpleNamespace(stdout=json.dumps(pods).encode()),
            SimpleNamespace(stdout=b"training step 1"),
            SimpleNamespace(stdout=json.dumps(job).encode()),
            SimpleNamespace(stdout=json.dumps(pods).encode()),
        ]
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.cluster_workers("training-job", "worker-0")
    assert runner.call_args.args[0][-9:] == [
        "exec",
        "worker-0",
        "-c",
        "trainer",
        "--",
        "tail",
        "-c",
        "65536",
        "/traininfer-logs/worker-0.log",
    ]
    handler.send.assert_called_with(200, {"log": "training step 1"})
    handler.cluster_workers("training-job", "unrelated-pod")
    assert handler.send.call_args.args[0] == 404
    assert runner.call_count == 5


def test_console_training_template_matches_example():
    import yaml

    root = Path(console.__file__).parents[1]
    sample = yaml.safe_load(
        (root / "deploy/distributed-training/job.example.yaml").read_text(
            encoding="utf-8"
        )
    )
    sample["metadata"].pop("namespace")
    template = json.loads(
        (root / "console/training-template.json").read_text(encoding="utf-8")
    )
    assert template == sample


def test_scale_checks_current_replicas_and_resource_version(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    manifest = {
        "metadata": {
            "labels": {"traininfer.io/model-service": "model"},
            "resourceVersion": "42",
        },
        "spec": {"replicas": 1},
    }
    runner = Mock(return_value=SimpleNamespace(stdout=json.dumps(manifest).encode()))
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.headers = Mock()
    handler.headers.get_content_type.return_value = "application/json"

    def scale(current):
        body = json.dumps({"current": current, "target": 3}).encode()
        handler.headers.get.return_value = str(len(body))
        handler.rfile = io.BytesIO(body)
        handler.scale_model("model")

    scale(2)
    assert runner.call_count == 1
    assert handler.send.call_args.args[0] == 409
    scale(1)
    assert runner.call_args.args[0][-6:] == [
        "scale",
        "deployment",
        "model",
        "--current-replicas=1",
        "--resource-version=42",
        "--replicas=3",
    ]
    handler.send.assert_called_with(202, {"desiredReplicas": 3})


def test_tidal_admission_reads_frozen_pools_in_selected_namespace(monkeypatch):
    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    restoration = {
        "deployment": "model",
        "restoration": {"totalMs": 1200, "withinBudget": True},
    }
    failed = {"deployment": "model", "failedStage": "inference-recovery"}
    state = {
        "data": {"nvidia": "frozen", "ascend": "open"},
        "metadata": {
            "annotations": {
                "tidal-freeze.traininfer.io/nvidia": "2026-11-28T00:00:00Z",
                "tidal-freeze-epoch.traininfer.io/nvidia": "2026-11-27T23:59:00Z",
                "tidal-freeze.traininfer.io/ascend": "2026-11-27T00:00:00Z",
                "tidal-restoration.traininfer.io/ascend": json.dumps(restoration),
                "tidal-restoration.traininfer.io/nvidia": json.dumps(failed),
                "tidal-restoration.traininfer.io/invalid": "{",
            }
        },
    }
    runner = Mock(
        return_value=SimpleNamespace(stdout=json.dumps(state).encode(), returncode=0)
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.tidal_admission()
    assert runner.call_args.args[0][1:5] == ["--context", "staging", "-n", "training"]
    handler.send.assert_called_with(
        200,
        {
            "published": True,
            "frozenPools": ["nvidia"],
            "restorations": {"ascend": restoration, "nvidia": failed},
            "frozenSince": {"nvidia": "2026-11-27T23:59:00Z"},
            "lastFreezeAssertion": {"nvidia": "2026-11-28T00:00:00Z"},
        },
    )
    runner.return_value.stdout = b""
    handler.tidal_admission()
    handler.send.assert_called_with(
        200,
        {
            "published": False,
            "frozenPools": [],
            "frozenSince": {},
            "lastFreezeAssertion": {},
            "restorations": {},
        },
    )


def test_tidal_preview_invokes_decision_binary_without_mutation_flags(monkeypatch):
    monkeypatch.setattr(console, "TIDAL_DECISION", "tidal-decision.exe", raising=False)
    result = {"Decision": {"Action": "scale-up", "Replicas": 2}}
    runner = Mock(return_value=SimpleNamespace(stdout=json.dumps(result).encode()))
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.headers = Mock()
    handler.headers.get_content_type.return_value = "application/json"
    body = b'{"context":{"now":"2026-11-26T07:00:00Z"}}'
    handler.headers.get.return_value = str(len(body))
    handler.rfile = io.BytesIO(body)
    handler.tidal_preview()
    assert runner.call_args.args[0] == ["tidal-decision.exe"]
    assert runner.call_args.kwargs["input"] == body
    handler.send.assert_called_with(200, result)


def test_exposing_owned_service_is_idempotent(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    from model_service import LABEL, cluster_service

    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    deployed = {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": "model",
            "namespace": "training",
            "uid": "model-uid",
            "labels": {LABEL: "model"},
        },
    }
    owned = cluster_service(deployed)
    valid = SimpleNamespace(stdout=json.dumps(owned).encode())
    runner = Mock(
        side_effect=[SimpleNamespace(stdout=json.dumps(deployed).encode()), valid]
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.expose_model("model")
    assert runner.call_count == 2
    assert runner.call_args.args[0][-5:] == [
        "service",
        "model",
        "--ignore-not-found",
        "-o",
        "json",
    ]
    handler.send.assert_called_with(200, {"address": "model.training.svc:8000"})


def test_model_list_reports_address_only_for_current_deployment_owner(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    from model_service import LABEL, cluster_service

    monkeypatch.setattr(console, "CLUSTER", ("staging", "training"), raising=False)
    deployed = {
        "metadata": {
            "name": "model",
            "namespace": "training",
            "uid": "new",
            "labels": {LABEL: "model"},
        }
    }
    service = cluster_service(
        {"apiVersion": "apps/v1", "kind": "Deployment", **deployed}
    )
    stale = json.loads(json.dumps(service))
    stale["metadata"]["ownerReferences"][0]["uid"] = "old"
    runner = Mock(
        side_effect=[
            SimpleNamespace(
                returncode=0, stdout=json.dumps({"items": [deployed]}).encode()
            ),
            SimpleNamespace(
                returncode=0, stdout=json.dumps({"items": [stale]}).encode()
            ),
            SimpleNamespace(
                returncode=0, stdout=json.dumps({"items": [deployed]}).encode()
            ),
            SimpleNamespace(
                returncode=0, stdout=json.dumps({"items": [service]}).encode()
            ),
        ]
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.model_services()
    assert "clusterAddress" not in handler.send.call_args.args[1]["items"][0]
    handler.model_services()
    assert (
        handler.send.call_args.args[1]["items"][0]["clusterAddress"]
        == "model.training.svc:8000"
    )
