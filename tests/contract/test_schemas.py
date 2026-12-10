"""CRD JSON Schema 契约测试：合法/非法声明的准入校验。

对应规格 3 节：API 校验及准入逻辑拒绝不支持的引擎组合、
非法拓扑、缺少保底容量和越权引用。
"""

import json
import pathlib

import pytest

try:
    import jsonschema
except ImportError:  # pragma: no cover
    jsonschema = None

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCHEMAS = ROOT / "contracts" / "schemas"


@pytest.fixture(scope="module")
def schemas():
    return {
        name: json.loads((SCHEMAS / f"{name}.schema.json").read_text(encoding="utf-8"))
        for name in ("train_infer_job", "inference_service", "tidal_policy")
    }


DIGEST = "a" * 64


def _rl_job():
    return {
        "apiVersion": "traininfer.io/v1",
        "kind": "TrainInferJob",
        "metadata": {"name": "rl-job", "namespace": "default"},
        "spec": {
            "workloadKind": "RL",
            "queue": "gold-queue",
            "qosClass": "Gold",
            "modelRef": {"name": "qwen-0.5b", "digest": DIGEST},
            "engineMatrixRef": {"name": "matrix-cpu-ref", "version": "1"},
            "checkpointStoreRef": {"name": "shared-nfs"},
            "trainer": {"engine": "reference-torch"},
            "rollout": {"engine": "reference-torch"},
            "reward": {"type": "rule"},
            "resources": {
                "nodes": 1,
                "gpusPerNode": 1,
                "gpuClass": "cpu",
                "cpu": "8",
                "memory": "32Gi",
            },
            "run": {
                "maxSteps": 100,
                "seed": 42,
                "globalBatchSize": 32,
                "rolloutGroupSize": 16,
                "maxResponseTokens": 64,
            },
            "checkpoint": {
                "everySteps": 10,
                "maxAgeSeconds": 60,
                "retention": 5,
                "expectedMaxLostSteps": 2,
            },
            "policy": {
                "maxRetries": 3,
                "checkpointOnPreempt": True,
                "allowedTransferModes": ["CPU_HANDOFF"],
                "acceptCpuWeightHandoff": True,
            },
        },
    }


@pytest.mark.skipif(jsonschema is None, reason="jsonschema not installed")
class TestSchemas:
    def test_rl_job_valid(self, schemas):
        jsonschema.validate(_rl_job(), schemas["train_infer_job"])

    def test_rl_job_requires_trainer_rollout_reward(self, schemas):
        job = _rl_job()
        del job["spec"]["rollout"]
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(job, schemas["train_infer_job"])

    def test_offline_train_may_omit_engines(self, schemas):
        job = _rl_job()
        job["spec"]["workloadKind"] = "OfflineTrain"
        for k in ("trainer", "rollout", "reward"):
            job["spec"].pop(k, None)
        job["spec"]["qosClass"] = "Silver"
        jsonschema.validate(job, schemas["train_infer_job"])

    def test_invalid_digest_rejected(self, schemas):
        job = _rl_job()
        job["spec"]["modelRef"]["digest"] = "not-a-digest"
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(job, schemas["train_infer_job"])

    def test_invalid_qos_rejected(self, schemas):
        job = _rl_job()
        job["spec"]["qosClass"] = "Bronze"
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(job, schemas["train_infer_job"])

    def test_inference_service_requires_min_ready(self, schemas):
        svc = {
            "apiVersion": "traininfer.io/v1",
            "kind": "InferenceService",
            "metadata": {"name": "svc"},
            "spec": {
                "modelRef": {"name": "m", "digest": DIGEST},
                "engineMatrixRef": {"name": "e", "version": "1"},
                "gpuClass": "a100",
                "minReadyReplicas": 2,
                "maxReplicas": 8,
                "ttftLimitMs": 500,
            },
        }
        jsonschema.validate(svc, schemas["inference_service"])
        del svc["spec"]["minReadyReplicas"]
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(svc, schemas["inference_service"])

    def test_tidal_policy_defaults(self, schemas):
        pol = {
            "apiVersion": "traininfer.io/v1",
            "kind": "TidalPolicy",
            "metadata": {"name": "tidal"},
            "spec": {
                "inferenceServiceRef": "svc",
                "silverQueueRef": "silver-queue",
            },
        }
        jsonschema.validate(pol, schemas["tidal_policy"])

    def test_tidal_policy_watermark_range(self, schemas):
        pol = {
            "apiVersion": "traininfer.io/v1",
            "kind": "TidalPolicy",
            "metadata": {"name": "tidal"},
            "spec": {
                "inferenceServiceRef": "svc",
                "silverQueueRef": "silver-queue",
                "lowWatermark": 1.5,  # 超出 (0,1]
            },
        }
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(pol, schemas["tidal_policy"])
