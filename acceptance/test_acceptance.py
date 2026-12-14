"""Independent acceptance tests. Run from repository root, never against production."""

import socket
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path.cwd() / "console"))


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("TRAININFER_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("KUBECONFIG", str(tmp_path / "absent"))

    def offline(*a, **kw):
        raise AssertionError("network disabled")

    monkeypatch.setattr(socket.socket, "connect", offline)
    monkeypatch.chdir(tmp_path)


def submit(h, night="2026-12-13", target="video", key=None):
    return h.create_operation(
        "pool",
        night,
        "active",
        "src",
        "dst",
        "hash",
        "2030-01-01T00:00:00Z",
        target=target,
        idempotency_key=key,
    )


def test_migrate_previous_schema(tmp_path):
    from handoff_executor import HandoffExecutor

    db = tmp_path / "old.db"
    with sqlite3.connect(db) as c:
        c.execute(
            "CREATE TABLE handoff_idempotency(idempotency_key TEXT PRIMARY KEY,pool_id TEXT NOT NULL,operation_id TEXT NOT NULL,created_at TEXT NOT NULL)"
        )
    h = HandoffExecutor(str(db))
    a = submit(h, key="one")
    assert submit(h, key="one").operation_id == a.operation_id


def test_pool_lock_spans_midnight(tmp_path):
    from handoff_executor import HandoffExecutor

    h = HandoffExecutor(str(tmp_path / "test.db"))
    submit(h)
    with pytest.raises(ValueError, match="ACTIVE_OPERATION"):
        submit(h, night="2026-12-14")


def test_target_change_is_conflict(tmp_path):
    from handoff_executor import HandoffExecutor

    h = HandoffExecutor(str(tmp_path / "test.db"))
    submit(h, key="a")
    with pytest.raises(ValueError, match="CONFLICT|KEY_REUSED"):
        submit(h, target="text", key="a")


def test_manual_never_scales_inline(monkeypatch):
    import tidal_scheduler as t

    calls = []
    monkeypatch.setattr(t, "_log", lambda *args: None)
    monkeypatch.setattr(
        t, "_k8s_patch", lambda path, body: calls.append(path) or {}, raising=False
    )
    result = t.trigger_manual_handoff("video", pool_id="repro")
    assert not calls and result.get("phase") != "SUCCEEDED", (calls, result)


@pytest.mark.parametrize("value", [False, None, {"passed": False}])
def test_probe_requires_positive_evidence(tmp_path, value):
    from admission_controller import AdmissionController

    a = AdmissionController(tmp_path / "gate.db")
    with sqlite3.connect(tmp_path / "gate.db") as c:
        c.execute(
            "INSERT INTO gate_state(workload_ref,gate_version,updated_at) VALUES ('test','v1','2026-12-14T00:00:00Z')"
        )
    ok, obs = a.verify_startup("test", "wrong-uid", 1, lambda ref: value)
    assert not ok, obs


def test_failure_is_not_success(tmp_path):
    from handoff_executor import HandoffExecutor, HandoffPhase

    h = HandoffExecutor(str(tmp_path / "h.db"))
    op = submit(h)
    for phase in ["QUIESCE", "DRAIN", "RELEASE", "START", "VERIFY", "OPEN"]:
        if not h.transition_phase(op.operation_id, HandoffPhase[phase], {}):
            return
    assert not h.transition_phase(
        op.operation_id, HandoffPhase.SUCCEEDED, {"failed": True}
    )


def test_grpo_consistency_after_overwrite(tmp_path):
    from grpo_trajectory import GRPOTrajectory

    g = GRPOTrajectory(tmp_path / "g.db")
    g.create_run("r", "s", "m")
    f = tmp_path / "model.bin"
    f.write_bytes(b"version1")
    g.record_model_version("v", "r", str(f))
    f.write_bytes(b"version2")
    assert not g.check_version_consistency("v")["consistent"]


def test_single_noon_event_not_night(tmp_path):
    from event_store import EventStore
    from nightly_verification import NightlyVerification

    EventStore(tmp_path / "events.db")
    n = NightlyVerification(tmp_path / "nightly.db")
    with sqlite3.connect(tmp_path / "events.db") as c:
        c.execute("""INSERT INTO events(id,operation_id,seq,pool_id,epoch,phase,outcome,at,source_uid,target_uid,evidence,event_hash,created_at)
        VALUES('e','op',1,'pool',1,'RELEASE','completed','2026-12-13T03:00:00Z','text','video','{"released":true}','hash','2026-12-13T03:00:00Z')""")
    results = [
        f("pool", "2026-12-13")["passed"]
        for f in (n._check_text_release, n._check_video_release)
    ]
    assert results == [False, False]


def test_other_pool_cannot_be_billed(tmp_path):
    from device_sampler import DeviceSample, DeviceSampler
    from nightly_verification import NightlyVerification

    ds = DeviceSampler(str(tmp_path / "device_sampler.db"))
    ds.record_sample(
        DeviceSample(
            "1",
            "a-gpu",
            "node-a",
            "2026-12-13T00:00:10Z",
            "agent",
            60,
            123,
            30,
            30,
            "text",
            "good",
            {"poolId": "pool-A"},
        )
    )
    result = NightlyVerification(tmp_path / "nightly.db").calculate_card_hours(
        "pool-B", "2026-12-13T00:00:00Z", "2026-12-13T00:01:00Z"
    )
    assert result["cardHours"] in (None, 0), result


def test_checkpoint_validation_is_stable(tmp_path):
    from training_checkpoint import TrainingCheckpoint

    tr = TrainingCheckpoint(tmp_path / "training.db")
    tr.create_session("s", "j", "dummy")
    bad = tmp_path / "bad.bin"
    bad.write_bytes(b"wrong")
    ck = tr.save_checkpoint("s", 23, str(bad), size_bytes=100)["checkpointId"]
    for _ in range(100):
        assert not tr.validate_checkpoint(ck)["valid"]
