import json
from pathlib import Path

from test_cluster_console import console


def test_verl_resume_returns_existing_job_after_create_timeout(monkeypatch):
    import io
    import subprocess
    from types import SimpleNamespace
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    monkeypatch.setattr(console, "CLUSTER", ("qa", "training"), raising=False)
    handler = object.__new__(console.Handler)
    source = handler.verl_manifest(
        dict(
            name="grpo",
            image="registry.local/verl@sha256:" + "a" * 64,
            pool="cuda",
            gpus=1,
            models="models",
            datasets="data",
            checkpoints="outputs",
        ),
        "training",
    )
    source["metadata"]["uid"] = "source-uid"
    source["spec"]["suspend"] = True
    resumed = handler.verl_resume_manifest(source, "training")
    body = b'{"uid":"source-uid"}'
    handler.headers = Mock()
    handler.headers.get_content_type.return_value = "application/json"
    handler.headers.get.return_value = str(len(body))
    handler.rfile = io.BytesIO(body)
    handler.send = Mock()

    def result(data):
        return SimpleNamespace(stdout=json.dumps(data).encode())

    runner = Mock(
        side_effect=[
            result(source),
            result({"items": []}),
            result(
                {
                    "items": [
                        {"metadata": {"name": name}}
                        for name in ("models", "data", "outputs")
                    ]
                }
            ),
            subprocess.TimeoutExpired("kubectl create", 15),
            result(resumed),
        ]
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler.resume_verl("grpo")
    handler.send.assert_called_once_with(
        200, {"name": resumed["metadata"]["name"], "reused": True}
    )
    assert sum("create" in call.args[0] for call in runner.call_args_list) == 1


def test_verl_submission_reports_missing_pvc_before_creating_job(monkeypatch):
    import io
    from types import SimpleNamespace
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    monkeypatch.setattr(console, "CLUSTER", ("qa", "training"), raising=False)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    body = json.dumps(
        dict(
            name="grpo",
            image="registry.local/verl@sha256:" + "a" * 64,
            pool="cuda",
            gpus=1,
            models="models",
            datasets="data",
            checkpoints="outputs",
        )
    ).encode()
    handler.headers = Mock()
    handler.headers.get_content_type.return_value = "application/json"
    handler.headers.get.return_value = str(len(body))
    handler.rfile = io.BytesIO(body)
    response = {
        "items": [
            {"metadata": {"name": name}, "status": {"phase": "Pending"}}
            for name in ("models", "outputs")
        ]
    }
    runner = Mock(return_value=SimpleNamespace(stdout=json.dumps(response).encode()))
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler.submit_verl()
    runner.assert_called_once()
    handler.send.assert_called_once_with(
        409,
        {
            "error": {
                "code": "CONFLICT",
                "message": "以下 PVC 不存在、正在删除或已丢失：data",
                "details": None,
            }
        },
        _audit=None,
    )


def test_verl_manifest_keeps_device_and_checkpoint_contract(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    handler = object.__new__(console.Handler)
    job = handler.verl_manifest(
        {
            "name": "run-1",
            "image": "registry.local/verl@sha256:" + "a" * 64,
            "pool": "cuda",
            "gpus": 2,
            "models": "models",
            "datasets": "data",
            "checkpoints": "outputs",
        },
        "test",
    )
    pod = job["spec"]["template"]["spec"]
    trainer = pod["containers"][0]
    assert job["metadata"]["namespace"] == "test"
    assert trainer["args"][-2:] == ["--gpus", "2"]
    assert trainer["resources"]["limits"]["nvidia.com/gpu"] == "2"
    assert [m.get("readOnly", False) for m in trainer["volumeMounts"]][:3] == [
        True,
        True,
        False,
    ]


def test_verl_console_template_matches_deployment_example():
    import yaml

    root = Path(console.__file__).resolve().parents[1]
    assert json.loads(
        (root / "console/verl-template.json").read_text()
    ) == yaml.safe_load(
        (root / "deploy/verl/job.example.yaml").read_text(encoding="utf-8-sig")
    )


def test_verl_list_reports_terminal_condition_and_scopes_selector(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    monkeypatch.setattr(
        console, "CLUSTER", ("test-context", "test-namespace"), raising=False
    )
    job = {
        "metadata": {"name": "run-1", "creationTimestamp": "2026-11-28T14:00:00Z"},
        "status": {
            "conditions": [
                {
                    "type": "Failed",
                    "status": "True",
                    "reason": "BackoffLimitExceeded",
                    "message": "Trainer failed",
                    "lastTransitionTime": "2026-11-28T14:01:00Z",
                }
            ]
        },
    }
    runner = Mock(
        return_value=SimpleNamespace(stdout=json.dumps({"items": [job]}).encode())
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.list_verl()
    assert runner.call_args.args[0][-4:] == [
        "-l",
        "traininfer.io/runtime=verl",
        "-o",
        "json",
    ]
    handler.send.assert_called_with(
        200,
        {
            "items": [
                {
                    "name": "run-1",
                    "uid": None,
                    "phase": "Failed",
                    "reason": "BackoffLimitExceeded",
                    "canResume": False,
                    "message": "Trainer failed",
                    "finishedAt": "2026-11-28T14:01:00Z",
                    "createdAt": "2026-11-28T14:00:00Z",
                }
            ]
        },
    )


def test_verl_list_reports_resumed_job_checkpoint_configuration(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    monkeypatch.setattr(
        console, "CLUSTER", ("test-context", "test-namespace"), raising=False
    )
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    handler = object.__new__(console.Handler)
    source = handler.verl_manifest(
        {
            "name": "run-1",
            "image": "registry.local/verl@sha256:" + "a" * 64,
            "pool": "cuda",
            "gpus": 1,
            "models": "models",
            "datasets": "data",
            "checkpoints": "outputs",
        },
        "test-namespace",
    )
    source["metadata"]["uid"] = "3e2e33eb-a755-4dcb-83a5-58d54a99fd61"
    resumed = handler.verl_resume_manifest(source, "test-namespace")
    monkeypatch.setattr(
        console.subprocess,
        "run",
        Mock(
            return_value=SimpleNamespace(
                stdout=json.dumps({"items": [resumed]}).encode()
            )
        ),
    )
    handler.send = Mock()
    handler.list_verl()
    code, payload = handler.send.call_args.args
    assert code == 200
    (item,) = payload["items"]
    assert item["pool"] == "cuda"
    assert item["checkpointClaim"] == "outputs"
    assert item["checkpointPath"] == "/checkpoints/run-1"
    assert item["resumedFrom"] == source["metadata"]["uid"]


def test_verl_logs_ignore_pods_owned_by_previous_job(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    monkeypatch.setattr(
        console, "CLUSTER", ("test-context", "test-namespace"), raising=False
    )
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    job = {"metadata": {"uid": "new", "labels": {"traininfer.io/runtime": "verl"}}}
    pods = {
        "items": [
            {
                "metadata": {
                    "name": "old-pod",
                    "ownerReferences": [{"kind": "Job", "uid": "old"}],
                }
            },
            {
                "metadata": {
                    "name": "new-pod",
                    "ownerReferences": [
                        {"kind": "Job", "uid": "new", "controller": True}
                    ],
                }
            },
        ]
    }
    runner = Mock(
        side_effect=[
            SimpleNamespace(stdout=json.dumps(job).encode()),
            SimpleNamespace(stdout=json.dumps(pods).encode()),
            SimpleNamespace(stdout=b"step 1"),
        ]
    )
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.verl_logs("run-1")
    assert runner.call_args.args[0][-7:] == [
        "logs",
        "new-pod",
        "-c",
        "trainer",
        "--tail=200",
        "--limit-bytes=65536",
        "--pod-running-timeout=1s",
    ]
    handler.send.assert_called_with(200, {"pod": "new-pod", "log": "step 1"})
    pods["items"][1]["status"] = {
        "phase": "Pending",
        "conditions": [
            {
                "type": "PodScheduled",
                "status": "False",
                "reason": "Unschedulable",
                "message": "Insufficient nvidia.com/gpu",
            }
        ],
    }
    runner.reset_mock()
    runner.side_effect = [
        SimpleNamespace(stdout=json.dumps(job).encode()),
        SimpleNamespace(stdout=json.dumps(pods).encode()),
    ]
    handler.verl_logs("run-1")
    assert runner.call_count == 2
    handler.send.assert_called_with(
        200,
        {
            "pod": "new-pod",
            "log": "",
            "diagnostic": "Unschedulable · Insufficient nvidia.com/gpu",
        },
    )
    pods["items"][1]["status"] = {
        "phase": "Failed",
        "containerStatuses": [
            {
                "name": "trainer",
                "state": {
                    "terminated": {"reason": "OOMKilled", "exitCode": 137},
                },
            }
        ],
    }
    runner.reset_mock()
    runner.side_effect = [
        SimpleNamespace(stdout=json.dumps(job).encode()),
        SimpleNamespace(stdout=json.dumps(pods).encode()),
        console.subprocess.CalledProcessError(1, "kubectl logs", stderr=b"log gone"),
    ]
    handler.verl_logs("run-1")
    assert runner.call_count == 3
    handler.send.assert_called_with(
        200,
        {
            "pod": "new-pod",
            "log": "",
            "diagnostic": "OOMKilled · 退出码 137",
        },
    )


def test_verl_stop_preserves_job_and_tests_resource_identity(monkeypatch):
    import io
    from types import SimpleNamespace
    from unittest.mock import Mock

    monkeypatch.setattr(
        console, "CLUSTER", ("test-context", "test-namespace"), raising=False
    )
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    job = {
        "metadata": {
            "uid": "uid-new",
            "resourceVersion": "42",
            "labels": {"traininfer.io/runtime": "verl"},
        },
        "spec": {},
    }
    runner = Mock(return_value=SimpleNamespace(stdout=json.dumps(job).encode()))
    monkeypatch.setattr(console.subprocess, "run", runner)
    handler = object.__new__(console.Handler)
    handler.send = Mock()
    handler.headers = Mock()
    handler.headers.get_content_type.return_value = "application/json"

    def stop(uid):
        body = json.dumps({"uid": uid}).encode()
        handler.headers.get.return_value = str(len(body))
        handler.rfile = io.BytesIO(body)
        handler.stop_verl("run-1")

    stop("uid-old")
    assert runner.call_count == 1 and handler.send.call_args.args[0] == 409
    stop("uid-new")
    assert runner.call_args.args[0][-6:-2] == [
        "patch",
        "jobs.batch",
        "run-1",
        "--type=json",
    ]
    operations = json.loads(runner.call_args.args[0][-1])
    assert operations == [
        {"op": "test", "path": "/metadata/uid", "value": "uid-new"},
        {"op": "test", "path": "/metadata/resourceVersion", "value": "42"},
        {"op": "add", "path": "/spec/suspend", "value": True},
    ]
    handler.send.assert_called_with(202, {"accepted": True})


def test_verl_resume_preserves_checkpoint_path_and_uses_deterministic_name(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(console.__file__).parent))
    handler = object.__new__(console.Handler)
    first = handler.verl_manifest(
        {
            "name": "run-1",
            "image": "registry.local/verl@sha256:" + "a" * 64,
            "pool": "cuda",
            "gpus": 2,
            "models": "models",
            "datasets": "data",
            "checkpoints": "outputs",
            "tensorParallel": 2,
            "batchSize": 24,
            "groupSize": 6,
            "checkpointEvery": 5,
            "epochs": 3,
            "klCoef": 0.05,
        },
        "test",
    )
    first["metadata"]["uid"] = "source-uid"
    resumed = handler.verl_resume_manifest(first, "test")
    args = resumed["spec"]["template"]["spec"]["containers"][0]["args"]
    assert args[args.index("--checkpoint-dir") + 1] == "/checkpoints/run-1"
    assert args.count("--resume") == 1
    for flag, value in (
        ("--tensor-parallel", "2"),
        ("--batch-size", "24"),
        ("--group-size", "6"),
        ("--checkpoint-every", "5"),
        ("--epochs", "3"),
        ("--kl-coef", "0.05"),
    ):
        assert args[args.index(flag) + 1] == value
    assert (
        resumed["metadata"]["name"]
        == handler.verl_resume_manifest(first, "test")["metadata"]["name"]
    )
    assert resumed["metadata"]["name"] != first["metadata"]["name"]
    first["metadata"]["annotations"].pop("traininfer.io/memory-gib")
    del first["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"][
        "memory"
    ]
    legacy = handler.verl_resume_manifest(first, "test")
    resources = legacy["spec"]["template"]["spec"]["containers"][0]["resources"]
    assert resources["requests"]["memory"] == "16Gi"
    assert "memory" not in resources["limits"]
