"""Tests for the GRPO reward function (P5 修正).

The defect being locked out: giving 0.1 to a wrong-but-numeric answer and 0.5 to
"any number" when no ground truth exists trains the model to emit digits rather
than to be correct.
"""

import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
SCRIPT = ROOT / "deploy" / "training-scripts" / "grpo_train.py"


def _load_module():
    """Import the training script with heavy deps stubbed out."""
    stubs = {}
    for name in ("torch", "transformers", "trl", "datasets", "peft"):
        if name not in sys.modules:
            module = types.ModuleType(name)
            module.__getattr__ = lambda attr: types.SimpleNamespace()  # noqa: ARG005
            sys.modules[name] = module
            stubs[name] = module
    spec = importlib.util.spec_from_file_location("grpo_train_probe", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
    except (ImportError, AttributeError, SystemExit):
        pass
    return module


@pytest.fixture(scope="module")
def grpo():
    return _load_module()


def test_correct_answer_scores_one(grpo):
    assert grpo.reward_function(["#### 42"], ground_truth=["## 42"]) == [1.0]


def test_near_answer_gets_partial_credit(grpo):
    assert grpo.reward_function(["#### 43"], ground_truth=["## 42"]) == [0.5]


def test_wrong_number_scores_zero(grpo):
    # The old implementation returned 0.1 here, rewarding confident nonsense.
    assert grpo.reward_function(["#### 999"], ground_truth=["## 42"]) == [0.0]


def test_missing_number_scores_zero(grpo):
    assert grpo.reward_function(["no idea"], ground_truth=["## 42"]) == [0.0]


def test_missing_ground_truth_fails_fast(grpo, monkeypatch):
    monkeypatch.delenv("TRAININFER_ALLOW_UNGRADED_REWARD", raising=False)
    with pytest.raises(RuntimeError) as exc:
        grpo.reward_function(["#### 42"])
    assert "ground_truth" in str(exc.value)


def test_ungraded_mode_gives_zero_not_half(grpo, monkeypatch):
    monkeypatch.setenv("TRAININFER_ALLOW_UNGRADED_REWARD", "1")
    assert grpo.reward_function(["#### 42", "text"]) == [0.0, 0.0]
