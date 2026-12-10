"""Kubernetes deployment manifest for the console's model-serving workload."""

import re

NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
LABEL = "traininfer.io/model-service"


VERIFY = """
import hashlib, json, sys
from pathlib import Path

root = Path("/models").resolve()
manifest = (root / "model-manifest.json").read_bytes()
if hashlib.sha256(manifest).hexdigest() != sys.argv[1]:
    raise SystemExit("model manifest digest mismatch")
files = json.loads(manifest)
if not isinstance(files, dict) or not files:
    raise SystemExit("model manifest must list artifact files")
actual = set()
for path in root.rglob("*"):
    name = path.relative_to(root).as_posix()
    if path.is_symlink():
        raise SystemExit("symbolic links are not supported: " + name)
    if path.is_dir() or name == "model-manifest.json":
        continue
    if not path.is_file() or name not in files:
        raise SystemExit("unlisted or unsupported artifact: " + name)
    actual.add(name)
if actual != files.keys():
    raise SystemExit("model manifest lists missing or noncanonical artifact paths")
for name, expected in files.items():
    path = (root / name).resolve()
    if not path.is_relative_to(root) or not path.is_file():
        raise SystemExit("invalid artifact path: " + name)
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
            raise SystemExit("artifact digest mismatch: " + name)
"""


def deployment(data, namespace):
    name, image, model, pool, resource, cards, args = (
        data[key]
        for key in ("name", "image", "model", "pool", "resource", "cards", "args")
    )
    if not (
        NAME.fullmatch(name)
        and NAME.fullmatch(pool)
        and isinstance(image, str)
        and image.strip()
        and isinstance(model, str)
        and model.strip()
        and re.fullmatch(r"[a-z0-9][a-z0-9.-]+/[A-Za-z0-9_.-]+", resource)
        and type(cards) is int
        and 1 <= cards <= 16
        and isinstance(args, list)
        and all(isinstance(arg, str) for arg in args)
    ):
        raise ValueError("请检查部署参数")
    claim = data.get("modelClaim", "")
    if not isinstance(claim, str) or (claim and not NAME.fullmatch(claim)):
        raise ValueError("模型 PVC 名称无效")
    revision = data.get("modelRevision", "")
    if not isinstance(revision, str) or (
        revision and not re.fullmatch(r"[a-f0-9]{64}", revision)
    ):
        raise ValueError("模型摘要应为 64 位小写 SHA-256")
    verify = data.get("verifyArtifacts", False)
    if type(verify) is not bool or (verify and not (claim and revision)):
        raise ValueError("校验模型文件需要 PVC 和模型清单的 SHA-256")
    labels = {LABEL: name}
    annotations = {"traininfer.io/served-model": model}
    if revision:
        annotations["traininfer.io/model-revision"] = revision
    manifest = {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": labels,
            "annotations": annotations,
        },
        "spec": {
            "replicas": 1,
            "strategy": {"type": "Recreate"},
            "selector": {"matchLabels": labels},
            "template": {
                "metadata": {"labels": labels},
                "spec": {
                    "automountServiceAccountToken": False,
                    "nodeSelector": {"traininfer.io/accelerator": pool},
                    "containers": [
                        {
                            "name": "inference",
                            "image": image,
                            "args": args,
                            "ports": [{"containerPort": 8000}],
                            "resources": {"limits": {resource: cards}},
                            "readinessProbe": {
                                "httpGet": {"path": "/health", "port": 8000},
                                "periodSeconds": 5,
                            },
                        }
                    ],
                },
            },
        },
    }
    if claim:
        pod = manifest["spec"]["template"]["spec"]
        pod["volumes"] = [
            {
                "name": "model-artifacts",
                "persistentVolumeClaim": {
                    "claimName": claim,
                    "readOnly": True,
                },
            }
        ]
        pod["containers"][0]["volumeMounts"] = [
            {"name": "model-artifacts", "mountPath": "/models", "readOnly": True}
        ]
    if verify:
        annotations["traininfer.io/verified-manifest"] = "true"
        pod["initContainers"] = [
            {
                "name": "verify-model",
                "image": image,
                "command": ["python", "-c", VERIFY, revision],
                "volumeMounts": pod["containers"][0]["volumeMounts"],
            }
        ]
    return manifest


def cluster_service(deployed):
    meta = deployed["metadata"]
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": meta["name"],
            "namespace": meta["namespace"],
            "ownerReferences": [
                {
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "name": meta["name"],
                    "uid": meta["uid"],
                }
            ],
        },
        "spec": {
            "type": "ClusterIP",
            "selector": {LABEL: meta["name"]},
            "ports": [{"name": "http", "port": 8000, "targetPort": 8000}],
        },
    }


def service_matches_deployment(service, manifest):
    metadata = service.get("metadata", {})
    spec = service.get("spec", {})
    expected = manifest["spec"]
    return (
        not metadata.get("deletionTimestamp")
        and metadata.get("name") == manifest["metadata"]["name"]
        and metadata.get("namespace") == manifest["metadata"]["namespace"]
        and any(
            all(owner.get(key) == value for key, value in ref.items())
            for owner in metadata.get("ownerReferences", [])
            for ref in manifest["metadata"]["ownerReferences"]
        )
        and spec.get("type") == expected["type"]
        and spec.get("selector") == expected["selector"]
        and not spec.get("publishNotReadyAddresses")
        and any(
            port.get("port") == 8000
            and port.get("targetPort") == 8000
            and port.get("protocol", "TCP") == "TCP"
            for port in spec.get("ports", [])
        )
    )
