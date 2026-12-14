#!/usr/bin/env python3
"""P5-3 的唯一缺口：训练脚本侧上报版本三元组。

锁定的行为：
- 采样版本 / 训练版本来自**权重指纹**，不是时间戳或自增计数；
- 推理版本只能来自推理服务，拿不到就是 None（未知），不许用训练侧顶替；
- 权重同步耗时是实测的"步结束 → 推理侧报告新指纹"，超时给 None + 标记；
- 上报失败不中断训练，但必须写本地账本并打 ERROR，不能静默丢数据。
"""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
SCRIPT = ROOT / "deploy" / "training-scripts" / "grpo_train.py"


def _load_module():
    for name in ("torch", "transformers", "trl", "datasets", "peft"):
        if name not in sys.modules:
            module = types.ModuleType(name)
            module.__getattr__ = lambda attr: types.SimpleNamespace()  # noqa: ARG005
            sys.modules[name] = module
    spec = importlib.util.spec_from_file_location("grpo_train_versions", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def grpo():
    return _load_module()


# ---------------------------------------------------------------------------
# 权重指纹
# ---------------------------------------------------------------------------

class _Numpy:
    def __init__(self, data):
        self._data = data

    def tobytes(self):
        return self._data


class _Tensor:
    def __init__(self, data):
        self._data = data

    def detach(self):
        return self

    def to(self, *args, **kwargs):
        return self

    def float(self):
        return self

    def cpu(self):
        return self

    def contiguous(self):
        return self

    def numpy(self):
        return _Numpy(self._data)


class _Param:
    def __init__(self, data, shape=(2,), requires_grad=True):
        self._tensor = _Tensor(data)
        self.shape = shape
        self.requires_grad = requires_grad

    def detach(self):
        return self._tensor


class _Model:
    def __init__(self, params):
        self._params = params

    def named_parameters(self):
        return list(self._params.items())


def _model(payload=b"\x01\x02", frozen_payload=b"\x09\x09"):
    return _Model(
        {
            "base.weight": _Param(b"\x00\x00", requires_grad=False),
            "lora_A": _Param(payload),
            "frozen_bias": _Param(frozen_payload, requires_grad=False),
        }
    )


def test_fingerprint_is_deterministic(grpo):
    assert grpo.fingerprint_of(_model()) == grpo.fingerprint_of(_model())
    assert grpo.fingerprint_of(_model()).startswith("sha256:")


def test_fingerprint_changes_when_trainable_weights_change(grpo):
    before = grpo.fingerprint_of(_model(b"\x01\x02"))
    after = grpo.fingerprint_of(_model(b"\x03\x04"))
    assert before != after


def test_fingerprint_ignores_frozen_parameters(grpo):
    one = grpo.fingerprint_of(_model(frozen_payload=b"\x09\x09"))
    two = grpo.fingerprint_of(_model(frozen_payload=b"\xff\xff"))
    assert one == two


# ---------------------------------------------------------------------------
# 上报器
# ---------------------------------------------------------------------------

class _Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        self.now += 0.5
        return self.now


def make_reporter(grpo, **kwargs):
    posted = []

    def fake_post(path, payload):
        posted.append((path, payload))
        return True

    reporter = grpo.VersionReporter(
        console_url="http://127.0.0.1:9",
        run_id="run-1",
        weight_sync_timeout=kwargs.pop("weight_sync_timeout", 10.0),
        inference_url=kwargs.pop("inference_url", None),
        slog=lambda *_a, **_k: None,
        clock=_Clock(),
        sleep=lambda _s: None,
        **kwargs,
    )
    reporter._post = fake_post
    return reporter, posted


def test_step_payload_carries_all_three_versions(grpo):
    reporter, posted = make_reporter(grpo)
    reporter.begin_step(1, "sha256:aaaa")
    payload = reporter.finish_step(1, "sha256:bbbb", {"loss": 0.5})

    assert len(posted) == 1
    path, body = posted[0]
    assert path == "/api/v2/grpo/step"
    assert body["runId"] == "run-1"
    assert body["step"] == 1
    assert body["samplingVersion"] == "sha256:aaaa"
    assert body["trainingVersion"] == "sha256:bbbb"
    # 没有推理服务 → 推理版本未知，且不编造同步耗时
    assert body["inferenceVersion"] is None
    assert body["weightSyncSeconds"] is None
    assert body["loss"] == 0.5
    assert payload["stepWallSeconds"] >= 0


def test_unreported_sampling_version_stays_null(grpo):
    """没走 begin_step 就结束（例如被跳过的一步）时不许拿训练版本冒充采样版本。"""
    reporter, posted = make_reporter(grpo)
    reporter.finish_step(3, "sha256:cccc")
    assert posted[0][1]["samplingVersion"] is None


class _Response:
    def __init__(self, payload):
        self._payload = json.dumps(payload).encode("utf-8")

    def read(self):
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def _stub_inference(monkeypatch, grpo, versions):
    """versions 依次返回给每次 /version 调用。"""
    state = {"i": 0}

    def fake_urlopen(request, timeout=None):
        assert str(getattr(request, "full_url", request)).endswith("/version")
        index = min(state["i"], len(versions) - 1)
        state["i"] += 1
        return _Response(versions[index])

    monkeypatch.setattr(grpo.urllib.request, "urlopen", fake_urlopen)


def test_inference_version_missing_field_is_unknown(grpo, monkeypatch):
    _stub_inference(monkeypatch, grpo, [{"status": "ok"}])
    reporter, posted = make_reporter(grpo, inference_url="http://infer:8000")
    reporter.begin_step(1, "sha256:aaaa")
    reporter.finish_step(1, "sha256:bbbb")
    assert posted[0][1]["inferenceVersion"] is None
    assert posted[0][1]["weightSyncSeconds"] is None


def test_weight_sync_is_measured_from_server_report(grpo, monkeypatch):
    # 第一次是旧版本，说明还没同步；之后推理侧报出训练侧的新指纹
    _stub_inference(monkeypatch, grpo, [{"version": "sha256:old"}, {"version": "sha256:new"}])
    reporter, posted = make_reporter(grpo, inference_url="http://infer:8000")
    reporter.begin_step(1, "sha256:aaaa")
    reporter.finish_step(1, "sha256:new")

    body = posted[0][1]
    assert body["inferenceVersion"] == "sha256:old"
    assert body["weightSyncSeconds"] > 0
    assert "weightSyncTimedOut" not in body


def test_weight_sync_timeout_reports_null_with_flag(grpo, monkeypatch):
    _stub_inference(monkeypatch, grpo, [{"version": "sha256:old"}])
    reporter, posted = make_reporter(
        grpo, inference_url="http://infer:8000", weight_sync_timeout=2.0
    )
    reporter.begin_step(1, "sha256:aaaa")
    reporter.finish_step(1, "sha256:new")

    body = posted[0][1]
    assert body["weightSyncSeconds"] is None
    assert body["weightSyncTimedOut"] is True


def test_already_synced_costs_zero_not_null(grpo, monkeypatch):
    _stub_inference(monkeypatch, grpo, [{"version": "sha256:new"}])
    reporter, posted = make_reporter(grpo, inference_url="http://infer:8000")
    reporter.begin_step(1, "sha256:aaaa")
    reporter.finish_step(1, "sha256:new")
    assert posted[0][1]["weightSyncSeconds"] == 0.0


# ---------------------------------------------------------------------------
# 传输失败：不中断训练，但必须留底
# ---------------------------------------------------------------------------

def test_post_failure_writes_local_ledger(grpo, tmp_path):
    ledger = tmp_path / "ledger.jsonl"
    errors = []
    reporter = grpo.VersionReporter(
        console_url="http://127.0.0.1:1",
        run_id="run-1",
        ledger_path=ledger,
        slog=lambda message, *_a, **_k: errors.append(message),
    )
    reporter.begin_step(1, "sha256:aaaa")
    reporter.finish_step(1, "sha256:bbbb")

    assert ledger.exists()
    lines = ledger.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["payload"]["trainingVersion"] == "sha256:bbbb"
    assert record["error"]
    assert any("ERROR" in message for message in errors)


def test_conflict_is_treated_as_idempotent(grpo):
    reporter = grpo.VersionReporter(console_url="http://127.0.0.1:9", run_id="run-1")
    import urllib.error

    def raise_409(request, timeout=None):
        raise urllib.error.HTTPError(request.full_url, 409, "conflict", {}, None)

    original = grpo.urllib.request.urlopen
    grpo.urllib.request.urlopen = raise_409
    try:
        assert reporter._post("/api/v2/grpo/step", {"step": 1}) is True
    finally:
        grpo.urllib.request.urlopen = original


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

class _Args:
    def __init__(self, **kwargs):
        self.console_url = None
        self.run_id = None
        self.session_id = None
        self.inference_url = None
        self.weight_sync_timeout = 30.0
        self.model_path = "Qwen3-0.6B"
        self.output_dir = "."
        self.max_steps = 10
        self.lora_rank = 16
        self.lora_alpha = 32
        self.batch_size = 4
        self.learning_rate = 2e-5
        self.use_4bit = False
        for key, value in kwargs.items():
            setattr(self, key, value)


def test_no_console_url_means_no_reporting(grpo):
    assert grpo.build_version_reporter(_Args()) is None


def test_console_without_run_id_fails_fast(grpo):
    with pytest.raises(SystemExit):
        grpo.build_version_reporter(_Args(console_url="http://console"))


def test_ledger_path_lives_next_to_output(grpo, tmp_path):
    reporter = grpo.build_version_reporter(
        _Args(console_url="http://console", run_id="run-9", output_dir=str(tmp_path))
    )
    assert reporter.run_id == "run-9"
    assert reporter.ledger_path == tmp_path / "version_report_ledger.jsonl"
