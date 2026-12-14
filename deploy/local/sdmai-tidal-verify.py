"""Check one real nightly handoff against the text-service deadline."""

import argparse
import datetime as dt
import json
from pathlib import Path
from zoneinfo import ZoneInfo


def verify(events, night):
    zone = ZoneInfo("Asia/Shanghai")
    start = dt.datetime.combine(night, dt.time(23), zone)
    first_trigger_deadline = start + dt.timedelta(minutes=2)
    morning = night + dt.timedelta(days=1)
    cutoff = dt.datetime.combine(morning, dt.time(7, 40), zone)
    deadline = dt.datetime.combine(morning, dt.time(8), zone)
    rows = sorted(
        ((dt.datetime.fromisoformat(event["at"]), event) for event in events),
        key=lambda row: row[0],
    )
    results = {}
    checks = [
        ("video_handoff", "handoff_started", "sdmai-wan22", start, first_trigger_deadline),
        ("text_release", "released", "sdmai-vllm", start, cutoff),
        ("video_generation", "video_generated", "sdmai-wan22", start, cutoff),
        ("text_handoff", "handoff_started", "sdmai-vllm", cutoff, deadline),
        ("video_release", "released", "sdmai-wan22", cutoff, deadline),
        ("text_generation", "verified", "sdmai-vllm", cutoff, deadline),
    ]
    previous = start
    for key, phase, workload, first, last in checks:
        row = next(((at, event) for at, event in rows
                    if max(first, previous) <= at <= last and event["phase"] == phase
                    and event["workload"] == workload
                    and (phase != "video_generated" or any(
                        name.endswith(".mp4") for name in event.get("files", [])
                    ))), None)
        if row is None:
            return {"passed": False, "missing": key, **results}
        previous, event = row
        results[key] = event
    failures = [event for at, event in rows
                if start <= at <= previous and event["phase"] == "handoff_failed"]
    return {"passed": True, "recovered_failures": failures, **results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("night", type=dt.date.fromisoformat)
    parser.add_argument("--audit", type=Path, default=Path("/var/log/traininfer/sdmai-tidal/handoffs.jsonl"))
    args = parser.parse_args()
    events = [json.loads(line) for line in args.audit.read_text().splitlines() if line.strip()] if args.audit.exists() else []
    result = verify(events, args.night)
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["passed"] else 1)
