import hashlib
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_model_manifest_is_deterministic_and_covers_nested_weights(tmp_path):
    (tmp_path / "weights").mkdir()
    (tmp_path / "weights" / "rank-0.bin").write_bytes(b"weight")
    (tmp_path / "config.json").write_bytes(b"{}")
    command = [sys.executable, str(ROOT / "scripts/model_manifest.py"), str(tmp_path)]
    first = subprocess.check_output(command, text=True).strip()
    second = subprocess.check_output(command, text=True).strip()
    payload = (tmp_path / "model-manifest.json").read_bytes()
    assert first == second == hashlib.sha256(payload).hexdigest()
    assert json.loads(payload) == {
        "config.json": hashlib.sha256(b"{}").hexdigest(),
        "weights/rank-0.bin": hashlib.sha256(b"weight").hexdigest(),
    }
