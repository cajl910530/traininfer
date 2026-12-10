"""部署清单契约测试：deploy/ 下 YAML 可解析且与准入规则一致。

kind/kubectl 环境缺失时（见 docs/HARDWARE_BLOCKERS.md B2），
本测试保证清单在部署方环境 `kubectl apply` 前结构正确：
- CRD 清单三类齐备且 v1 served/storage；
- 有效 RL 作业满足 Go 准入（api/v1.Validate）的全部关键规则；
- 无效作业确实违反准入（CRD schema 或控制器准入必拒其一）。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
DEPLOY = ROOT / "deploy"
DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


def load_yaml(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


@pytest.fixture(scope="module")
def crds() -> dict:
    out = {}
    for p in sorted((DEPLOY / "crd").glob("*.yaml")):
        out[p.stem] = load_yaml(p)
    return out


@pytest.fixture(scope="module")
def local_jobs() -> dict:
    out = {}
    for p in sorted((DEPLOY / "local").glob("*.yaml")):
        out[p.stem] = load_yaml(p)
    return out


def test_crd_manifests_well_formed(crds):
    assert set(crds) == {"traininferjobs", "inferenceservices", "tidalpolicies"}
    expected_kind = {
        "traininferjobs": "TrainInferJob",
        "inferenceservices": "InferenceService",
        "tidalpolicies": "TidalPolicy",
    }
    for stem, doc in crds.items():
        assert doc["apiVersion"] == "apiextensions.k8s.io/v1"
        assert doc["kind"] == "CustomResourceDefinition"
        spec = doc["spec"]
        assert spec["group"] == "traininfer.io"
        assert spec["names"]["kind"] == expected_kind[stem]
        v1 = spec["versions"][0]
        assert v1["name"] == "v1"
        assert v1["served"] and v1["storage"]
        assert "status" in v1["subresources"]
        # 准入关键字段进入结构性 schema。
        props = v1["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
        if stem == "traininferjobs":
            assert "workloadKind" in props
            assert props["workloadKind"]["enum"] == ["RL", "OfflineTrain"]
            assert (
                props["modelRef"]["properties"]["digest"]["pattern"] == "^[0-9a-f]{64}$"
            )
        elif stem == "tidalpolicies":
            assert props["lowWatermark"]["default"] == 0.30
            assert props["highWatermark"]["default"] == 0.75


def test_valid_rl_job_passes_admission_rules(local_jobs):
    j = local_jobs["train_infer_job.rl"]
    assert j["apiVersion"] == "traininfer.io/v1"
    assert j["kind"] == "TrainInferJob"
    assert j["metadata"]["name"]
    s = j["spec"]
    # 与 Go api/v1.Validate 对齐的关键规则。
    assert s["workloadKind"] == "RL"
    assert s["queue"] and s["qosClass"] in {"Gold", "Silver"}
    assert DIGEST_RE.match(s["modelRef"]["digest"])
    assert s["engineMatrixRef"]["name"] and s["engineMatrixRef"]["version"]
    assert s["checkpointStoreRef"]
    # RL 必须三引擎齐备且为受支持引擎。
    supported = {"reference-torch", "vllm", "sglang", "fsdp2", "megatron-lm"}
    assert s["trainer"]["engine"] in supported
    assert s["rollout"]["engine"] in supported
    assert s["reward"]["type"]
    r = s["resources"]
    assert r["nodes"] >= 1 and r["gpusPerNode"] >= 1 and r["gpuClass"]
    p = s.get("parallelism", {})
    if p.get("tp", 0) > 0:
        assert p["tp"] <= r["gpusPerNode"], "tp must not exceed gpusPerNode"
    run = s["run"]
    assert run["maxSteps"] >= 1 and run["globalBatchSize"] >= 1
    assert run["rolloutGroupSize"] >= 2, "RL requires group size >= 2"
    ck = s["checkpoint"]
    assert ck["everySteps"] >= 1 and ck["maxAgeSeconds"] >= 1 and ck["retention"] >= 1


def test_invalid_job_violates_admission(local_jobs):
    j = local_jobs["train_infer_job.invalid"]
    s = j["spec"]
    violations = 0
    if not DIGEST_RE.match(s["modelRef"]["digest"]):
        violations += 1  # CRD schema 直接拒绝
    if s["workloadKind"] == "RL":
        if "rollout" not in s or "reward" not in s:
            violations += 1  # 控制器准入拒绝
    assert violations >= 1, "invalid manifest must violate at least one admission rule"
