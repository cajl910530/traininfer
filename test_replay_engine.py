"""Tests for the discrete-event replay engine."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import replay_engine as re  # noqa: E402


def jobs(n, arrival=0.0, duration=600.0, gap=0.0):
    return [
        re.VideoJob(job_id=f"v{i}", arrival_seconds=arrival + i * gap, duration_seconds=duration)
        for i in range(n)
    ]


TEXT_ALL_DAY = [1.0] * 1440


def _profile(by_hour):
    return [by_hour[i // 60] for i in range(1440)]


# 夜间 0–5 点文本负载为 0（真正空闲），白天 8–21 点满载。
TEXT_IDLE_NIGHT = _profile(
    [0.0] * 8 + [1.0] * 14 + [0.1] * 2
)


def test_zero_switch_cost_still_counts_switches():
    result = re.simulate(
        jobs(3, duration=3600),
        TEXT_IDLE_NIGHT,
        re.fixed_window_policy(text_hours=list(range(8)) + list(range(22, 24)), video_hours=list(range(8, 22))),
        re.ReplayConfig(switch_cost_seconds=0.0),
    )
    assert result.switch_count >= 1
    assert result.switch_loss_seconds == 0.0


def test_switch_cost_is_charged_as_loss():
    free = re.simulate(
        jobs(2, duration=600),
        TEXT_IDLE_NIGHT,
        re.fixed_window_policy(text_hours=[0], video_hours=list(range(1, 24))),
        re.ReplayConfig(switch_cost_seconds=0.0),
    )
    costly = re.simulate(
        jobs(2, duration=600),
        TEXT_IDLE_NIGHT,
        re.fixed_window_policy(text_hours=[0], video_hours=list(range(1, 24))),
        re.ReplayConfig(switch_cost_seconds=300.0),
    )
    assert costly.switch_loss_seconds > 0
    assert free.video_completed == costly.video_completed


def test_text_unavailable_counts_when_video_runs_under_full_text_demand():
    result = re.simulate(
        jobs(1, duration=3600),
        TEXT_ALL_DAY,
        re.fixed_window_policy(text_hours=[], video_hours=list(range(24))),
        re.ReplayConfig(switch_cost_seconds=0.0),
    )
    assert result.text_unavailable_seconds > 0
    assert result.text_demand_seconds > 0


def test_idle_at_night_has_no_availability_loss():
    result = re.simulate(
        [],
        TEXT_IDLE_NIGHT,
        re.fixed_window_policy(text_hours=list(range(8, 22)), video_hours=list(range(0, 8))),
        re.ReplayConfig(switch_cost_seconds=0.0),
    )
    assert result.text_unavailable_seconds == 0


def test_policy_completes_more_video_than_doing_nothing():
    def never_switch(now, state):
        return state["current"]

    results = re.compare_policies(
        jobs(6, duration=1800, gap=600),
        TEXT_IDLE_NIGHT,
        {
            "do_nothing": never_switch,
            # 视频跑在真正空闲的夜间（文本 0–7 点无负载），这是合法窗口
            "night_only": re.fixed_window_policy(
                text_hours=list(range(8, 22)),
                video_hours=list(range(0, 8)),
            ),
        },
        re.ReplayConfig(switch_cost_seconds=120.0),
    )
    assert results["status"] == "ok"
    assert results["results"]["night_only"]["videoCompleted"] > 0
    assert results["best"] == "night_only"
    assert results["comparison"]["extraVideoJobs"] > 0
    assert results["comparison"]["verdict"] == "IMPROVED_WITHIN_SLA"
    assert results["rejected"] == []


def test_policy_that_starves_text_is_rejected_not_crowned():
    """白天空闲时段切视频能多出活，但会把文本可用性打穿——不能当选优。"""
    never_switch = lambda now, state: "text"
    day_video = re.fixed_window_policy(
        text_hours=list(range(0, 8)) + [22, 23],
        video_hours=list(range(8, 22)),
    )
    out = re.compare_policies(
        jobs(6, duration=1800, gap=600),
        TEXT_IDLE_NIGHT,
        {"do_nothing": never_switch, "day_video": day_video},
        re.ReplayConfig(switch_cost_seconds=120.0),
    )
    assert out["status"] == "ok"
    assert out["results"]["day_video"]["videoCompleted"] > 0
    assert out["best"] == "do_nothing"
    assert out["comparison"]["verdict"] == "NO_IMPROVEMENT"
    rejected = {row["policy"]: row for row in out["rejected"]}
    assert rejected["day_video"]["reason"] == "TEXT_AVAILABILITY_DROP"
    assert rejected["day_video"]["slaFloorPct"] > rejected["day_video"]["textAvailabilityPct"]


def test_threshold_policy_respects_high_load():
    result = re.simulate(
        jobs(3, duration=600),
        TEXT_ALL_DAY,
        re.threshold_policy(low=0.2, high=0.8, text_demand=TEXT_ALL_DAY),
        re.ReplayConfig(switch_cost_seconds=60.0),
    )
    # Text is saturated all day, so the policy must stay on text.
    assert result.video_completed == []


def test_backlog_drives_threshold_policy_to_video():
    result = re.simulate(
        jobs(4, duration=600, gap=300),
        TEXT_IDLE_NIGHT,
        re.threshold_policy(low=0.5, high=0.9, text_demand=TEXT_IDLE_NIGHT),
        re.ReplayConfig(switch_cost_seconds=60.0),
    )
    assert len(result.video_completed) > 0


def test_simulation_is_deterministic():
    args = (
        jobs(4, duration=900, gap=900),
        TEXT_IDLE_NIGHT,
        re.fixed_window_policy(text_hours=[0, 1], video_hours=[2, 3]),
        re.ReplayConfig(switch_cost_seconds=90.0),
    )
    first = re.simulate(*args).to_dict()
    second = re.simulate(*args).to_dict()
    assert first == second


def test_missing_text_demand_defaults_to_no_loss():
    result = re.simulate([], [], re.fixed_window_policy([], [1]), re.ReplayConfig(switch_cost_seconds=0.0))
    assert result.text_demand_seconds == 0
    assert result.to_dict()["textAvailabilityPct"] is None


def test_compare_requires_two_policies():
    try:
        re.compare_policies([], TEXT_ALL_DAY, {"only": lambda now, s: s["current"]}, re.ReplayConfig(0.0))
    except ValueError as exc:
        assert "两个策略" in str(exc)
    else:
        raise AssertionError("expected ValueError")


def test_negative_switch_cost_rejected():
    try:
        re.simulate([], TEXT_ALL_DAY, lambda now, s: s["current"], re.ReplayConfig(switch_cost_seconds=-1))
    except ValueError:
        pass
    else:
        raise AssertionError("expected ValueError")


def test_cost_uses_card_hour_rate_only_when_given():
    base = re.simulate([], TEXT_ALL_DAY, lambda now, s: s["current"], re.ReplayConfig(0.0))
    assert base.to_dict()["costCny"] is None
    priced = base.to_dict(re.ReplayConfig(switch_cost_seconds=0.0, card_hour_rate=2.5))
    assert priced["costCny"] == 60.0
