import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "model_service", Path(__file__).parents[2] / "console/model_service.py"
)
models = importlib.util.module_from_spec(spec)
spec.loader.exec_module(models)


def test_model_deployment_targets_device_pool():
    spec = dict(
        name="model-test",
        image="registry.local/model:v1",
        model="example",
        pool="ascend-dev",
        resource="huawei.com/Ascend910",
        cards=2,
        args=["--served-model-name", "example"],
    )
    deployment = models.deployment(spec, "training")
    assert deployment["metadata"]["namespace"] == "training"
    assert (
        deployment["metadata"]["annotations"]["traininfer.io/served-model"] == "example"
    )
    pod = deployment["spec"]["template"]["spec"]
    assert pod["nodeSelector"] == {"traininfer.io/accelerator": "ascend-dev"}
    assert pod["containers"][0]["resources"] == {"limits": {"huawei.com/Ascend910": 2}}
    assert pod["containers"][0]["readinessProbe"]["httpGet"]["path"] == "/health"
    with pytest.raises(ValueError):
        models.deployment({**spec, "resource": "cpu"}, "training")


def test_deployment_can_mount_exported_model_read_only():
    config = dict(
        name="model",
        image="local/inference",
        model="example",
        pool="gpu-pool",
        resource="nvidia.com/gpu",
        cards=1,
        args=["--model", "/models/export"],
        modelClaim="training-logs",
        modelRevision="a" * 64,
    )
    manifest = models.deployment(config, "training")
    assert (
        manifest["metadata"]["annotations"]["traininfer.io/model-revision"] == "a" * 64
    )
    pod = manifest["spec"]["template"]["spec"]
    assert pod["volumes"][0]["persistentVolumeClaim"] == {
        "claimName": "training-logs",
        "readOnly": True,
    }
    assert pod["containers"][0]["volumeMounts"] == [
        {"name": "model-artifacts", "mountPath": "/models", "readOnly": True},
    ]


def test_verified_model_mount_has_init_gate():
    config = dict(
        name="model",
        image="local/inference",
        model="example",
        pool="gpu-pool",
        resource="nvidia.com/gpu",
        cards=1,
        args=[],
        verifyArtifacts=True,
    )
    with pytest.raises(ValueError, match="SHA-256"):
        models.deployment(config, "training")
    manifest = models.deployment(
        dict(config, modelClaim="models", modelRevision="b" * 64), "training"
    )
    pod = manifest["spec"]["template"]["spec"]
    verifier = pod["initContainers"][0]
    assert verifier["command"][-1] == "b" * 64
    assert verifier["volumeMounts"][0]["readOnly"]
    assert (
        manifest["metadata"]["annotations"]["traininfer.io/verified-manifest"] == "true"
    )


def test_artifact_verifier_rejects_changed_file(tmp_path):
    import hashlib
    import json
    import subprocess
    import sys

    data = b"weights"
    manifest = json.dumps({"weights.bin": hashlib.sha256(data).hexdigest()}).encode()
    (tmp_path / "model-manifest.json").write_bytes(manifest)
    weight = tmp_path / "weights.bin"
    weight.write_bytes(data)
    code = models.VERIFY.replace('"/models"', repr(str(tmp_path)))
    command = [sys.executable, "-c", code, hashlib.sha256(manifest).hexdigest()]
    assert subprocess.run(command, capture_output=True).returncode == 0
    extra = tmp_path / "extra.bin"
    extra.write_bytes(b"unexpected")
    failure = subprocess.run(command, capture_output=True)
    assert (
        failure.returncode != 0
        and b"unlisted or unsupported artifact" in failure.stderr
    )
    extra.unlink()
    weight.write_bytes(b"changed")
    failure = subprocess.run(command, capture_output=True)
    assert failure.returncode != 0 and b"artifact digest mismatch" in failure.stderr


def test_inference_service_selects_ready_model_pods_and_follows_deployment():
    deployment = {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "model", "namespace": "training", "uid": "deployment-uid"},
    }
    service = models.cluster_service(deployment)
    assert service["spec"]["type"] == "ClusterIP"
    assert service["spec"]["selector"] == {models.LABEL: "model"}
    assert not service["spec"].get("publishNotReadyAddresses")
    assert service["metadata"]["ownerReferences"] == [
        {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "name": "model",
            "uid": "deployment-uid",
        }
    ]
