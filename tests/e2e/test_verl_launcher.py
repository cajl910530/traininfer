import json

import pytest

from worker import verl_launcher


def arguments(tmp_path):
    model = tmp_path / "model files"
    model.mkdir()
    train = tmp_path / "train.parquet"
    val = tmp_path / "val.parquet"
    train.touch()
    val.touch()
    return [
        "--model",
        str(model),
        "--train-data",
        str(train),
        "--validation-data",
        str(val),
        "--checkpoint-dir",
        str(tmp_path / "checkpoint"),
        "--gpus",
        "2",
    ]


def test_dry_run_emits_real_hybrid_grpo_command(tmp_path, capsys):
    args = arguments(tmp_path)
    assert verl_launcher.main(args + ["--dry-run"]) == 0
    command = json.loads(capsys.readouterr().out)
    assert command[1:3] == ["-m", "verl.trainer.main_ppo"]
    assert "algorithm.adv_estimator=grpo" in command
    assert "actor_rollout_ref.hybrid_engine=True" in command
    assert "actor_rollout_ref.rollout.name=vllm" in command
    assert "trainer.resume_mode=disable" in command
    assert "trainer.n_gpus_per_node=2" in command
    assert any("model files" in arg for arg in command)


def test_tp_must_divide_visible_gpu_allocation(tmp_path):
    with pytest.raises(SystemExit):
        verl_launcher.main(
            arguments(tmp_path) + ["--tensor-parallel", "3", "--dry-run"]
        )


def test_resume_rejects_invalid_checkpoints_and_pins_resolved_step(tmp_path, capsys):
    args = arguments(tmp_path) + ["--resume", "--dry-run"]
    root = tmp_path / "checkpoint"
    root.mkdir()
    pointer = root / "latest_checkpointed_iteration.txt"
    pointer.write_text("invalid", encoding="ascii")
    with pytest.raises(SystemExit):
        verl_launcher.main(args)
    pointer.write_text("12\n", encoding="ascii")
    step = root / "global_step_12"
    (step / "actor").mkdir(parents=True)
    with pytest.raises(SystemExit):
        verl_launcher.main(args)
    (step / "data.pt").write_bytes(b"sampler state")
    for rank in range(2):
        for component in ("model", "optim", "extra_state"):
            (step / "actor" / f"{component}_world_size_2_rank_{rank}.pt").write_bytes(
                b"shard"
            )
    shard = step / "actor" / "optim_world_size_2_rank_1.pt"
    shard.write_bytes(b"")
    with pytest.raises(SystemExit):
        verl_launcher.main(args)
    assert shard.name in capsys.readouterr().err
    shard.write_bytes(b"optimizer shard")
    assert verl_launcher.main(args) == 0
    command = json.loads(capsys.readouterr().out)
    assert "trainer.resume_mode=resume_path" in command
    assert (
        "trainer.resume_from_path=" + json.dumps(step.resolve().as_posix()) in command
    )


def test_launch_checks_allocation_and_replaces_worker_process(tmp_path, monkeypatch):
    import torch

    args = arguments(tmp_path)
    captured = {}
    with monkeypatch.context() as patch:
        patch.setattr(verl_launcher.sys, "platform", "linux")
        patch.setattr(verl_launcher.importlib.metadata, "version", lambda _: "0.5.0")
        patch.setattr(torch.cuda, "is_available", lambda: True)
        patch.setattr(torch.cuda, "device_count", lambda: 1)
        with pytest.raises(SystemExit):
            verl_launcher.main(args)
        patch.setattr(torch.cuda, "device_count", lambda: 2)
        patch.setattr(
            verl_launcher.os,
            "execve",
            lambda program, argv, env: captured.update(
                program=program, argv=argv, env=env
            ),
        )
        verl_launcher.main(args)
    assert captured["argv"][:3] == [captured["program"], "-m", "verl.trainer.main_ppo"]
    assert "trainer.resume_mode=disable" in captured["argv"]
    assert captured["env"]["PYTHONUNBUFFERED"] == "1"
