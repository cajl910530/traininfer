#!/usr/bin/env python3
"""Generate docs/PLATFORM-OVERVIEW.md §12.3 from real GPU acceptance results.

The GPU suite (scripts/gpu/run_all.sh) writes machine-readable JSON into
<repo>/results/. This generator reads those JSON files and produces the
§12.3 Markdown table block, ready to paste into docs/PLATFORM-OVERVIEW.md
(or written directly with --out).

This turns the "close" from a manual transcription step (the
docs/SECTION-12.3-TEMPLATE.md placeholders) into a one-command generation:

    python scripts/gpu/gen_section_12_3.py --results results/ --out results/section_12_3.md
    # then paste the emitted block into PLATFORM-OVERVIEW.md §12.3

Stdlib only. Missing results are marked "—（未测）" rather than erroring, so
a partial run still yields a usable draft.

Expected JSON files (latest by mtime if multiple):
  - results/b1_verify_*.json   (optional; B1 prints to stdout — see note)
  - results/b5_ab_*.json       (cross-device A/B)
  - results/b6_switch_*.json   (GRPO switch overhead)
  - results/b7_tidal_*.json    (tidal e2e recovery)
  - results/b3_inference_*.json / b3_training_*.json (optional)
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path


def _fmt(value, suffix: str = "") -> str:
    """Render a numeric value with optional suffix, or '—' if absent.

    Acceptance tables are human-facing: integers render in plain form,
    floats keep up to 2 decimals with trailing zeros stripped, and magnitudes
    >= 1000 get a thousands separator. Scientific notation is reserved for
    |value| < 0.001 (e.g. a tiny overhead ratio) where fixed-point would be
    `0.00` and lose the signal.
    """
    if value is None:
        return "—"
    if isinstance(value, float):
        if abs(value) < 0.001:
            return f"{value:.2e}{suffix}"
        # Round to 2 decimals, strip trailing zeros, keep plain (no sci).
        r = round(value, 2)
        if abs(r) >= 1000:
            return f"{r:,.2f}".rstrip("0").rstrip(".") + suffix
        return f"{r:.2f}".rstrip("0").rstrip(".") + suffix
    return f"{value}{suffix}"


def _mark(passed) -> str:
    return "✅" if passed else ("❌" if passed is False else "—")


def _latest(results_dir: Path, prefix: str) -> dict | None:
    """Return the newest JSON file matching prefix*.json, or None."""
    cands = sorted(
        results_dir.glob(f"{prefix}*.json"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not cands:
        return None
    try:
        return json.loads(cands[0].read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"warn: cannot parse {cands[0]}: {exc}", file=sys.stderr)
        return None


def _load_all(results_dir: Path) -> dict[str, dict | None]:
    return {
        "b1": _latest(results_dir, "b1_verify"),
        "b3i": _latest(results_dir, "b3_inference"),
        "b3t": _latest(results_dir, "b3_training"),
        "b5": _latest(results_dir, "b5_ab"),
        "b6": _latest(results_dir, "b6_switch"),
        "b7": _latest(results_dir, "b7_tidal"),
    }


def build_section(r: dict[str, dict | None]) -> str:
    out: list[str] = []
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    out.append("## §12.3 GPU 实卡实测数")
    out.append("")
    out.append(
        f"> 自动生成于 {now}，来源 `scripts/gpu/gen_section_12_3.py` "
        f"读取 `<repo>/results/`。'—（未测）' 表示该结果文件缺失。"
    )
    out.append("")

    # B5 header metadata (model digest / request set) if present.
    b5 = r.get("b5") or {}
    model = b5.get("model", "—")
    req_set = b5.get("request_set", "—")
    out.append(f"- 模型产物：{model}")
    out.append(f"- 请求集：{req_set}")
    out.append("")

    # ---- B1 ----
    b1 = r.get("b1") or {}
    out.append("### B1: CUDA 环境")
    out.append("")
    out.append("| 指标 | 预期 | 实测 | 通过 |")
    out.append("|---|---|---|---|")
    out.append(f"| GPU 型号 | A100 80GB | {_fmt(b1.get('gpu_name'))} | — |")
    out.append(f"| GPU 数量 | ≥1 | {_fmt(b1.get('gpu_count'))} | — |")
    out.append(f"| CUDA 版本 | ≥12.0 | {_fmt(b1.get('cuda_version'))} | — |")
    out.append(f"| PyTorch | ≥2.1 + CUDA | {_fmt(b1.get('torch_version'))} | — |")
    out.append(
        f"| Matmul TFLOPS (FP16) | ≥100 | {_fmt(b1.get('matmul_tflops'))} | "
        f"{_mark(b1.get('matmul_tflops', 0) >= 100 if b1.get('matmul_tflops') else None)} |"
    )
    out.append(
        f"| NCCL | 可用 | {_fmt(b1.get('nccl_available'), '')} | "
        f"{_mark(b1.get('nccl_available'))} |"
    )
    out.append("")

    # ---- B3 ----
    b3i = r.get("b3i") or {}
    b3t = r.get("b3t") or {}
    out.append("### B3: 推理 + 训练")
    out.append("")
    out.append("| 指标 | 预期 | 实测 | 通过 |")
    out.append("|---|---|---|---|")
    out.append(f"| vLLM 版本 | 记录 | {_fmt(b3i.get('vllm_version'))} | — |")
    out.append(
        f"| vLLM 启动时间 | <120s | {_fmt(b3i.get('startup_s'), 's')} | "
        f"{_mark(b3i.get('startup_s', 999) < 120 if b3i.get('startup_s') else None)} |"
    )
    out.append(
        f"| 首 token 延迟 (TTFT) | <500ms | {_fmt(b3i.get('ttft_ms'), 'ms')} | "
        f"{_mark(b3i.get('ttft_ms', 9999) < 500 if b3i.get('ttft_ms') else None)} |"
    )
    out.append(
        f"| 推理吞吐 | >50 RPS | {_fmt(b3i.get('rps'), ' RPS')} | "
        f"{_mark(b3i.get('rps', 0) > 50 if b3i.get('rps') else None)} |"
    )
    out.append(
        f"| GRPO 10 步完成 | <300s | {_fmt(b3t.get('steps_s'), 's')} | "
        f"{_mark(b3t.get('steps_s', 9999) < 300 if b3t.get('steps_s') else None)} |"
    )
    out.append(
        f"| overhead_ratio p50 | <5%（见 B6） | {_fmt(b3t.get('overhead_ratio_p50'))} | — |"
    )
    out.append(f"| 最终版本 | 单调递增 | {_fmt(b3t.get('final_version'))} | — |")
    out.append("")

    # ---- B5 ----
    out.append("### B5: 跨设备 A/B")
    out.append("")
    if not b5:
        out.append("| —（未测：results/b5_ab_*.json 缺失） |")
        out.append("")
        out.append("门禁结论：—（未测）")
        out.append("")
    else:
        dev = b5.get("devices", {})
        dev_names = list(dev.keys())
        da = dev.get(dev_names[0], {}) if len(dev_names) > 0 else {}
        db = dev.get(dev_names[1], {}) if len(dev_names) > 1 else {}
        ra = da.get("record", {}) or {}
        rb = db.get("record", {}) or {}

        verdict = b5.get("verdict", {}) or {}
        winner = verdict.get("winner", "—")

        def _row(label, ka, kb, unit=""):
            win = winner if label == "Goodput (RPS)" else ""
            return f"| {label} | {_fmt(ra.get(ka), unit)} | {_fmt(rb.get(ka), unit)} | {win} |"

        out.append(
            f"| 指标 | 设备 A ({_fmt(da.get('device_id'))}) "
            f"| 设备 B ({_fmt(db.get('device_id'))}) | 赢家 |"
        )
        out.append("|---|---|---|---|")
        out.append(_row("Goodput (RPS)", "qualified_rps", "qualified_rps", " RPS"))
        out.append(_row("TTFT P50 (ms)", "ttft_p50_ms", "ttft_p50_ms", " ms"))
        out.append(_row("TTFT P99 (ms)", "ttft_p99_ms", "ttft_p99_ms", " ms"))
        out.append(_row("TPL P50 (ms)", "latency_p50_ms", "latency_p50_ms", " ms"))
        out.append(_row("TPL P99 (ms)", "latency_p99_ms", "latency_p99_ms", " ms"))
        out.append(_row("SLO 通过率", "slo_pass_rate", "slo_pass_rate"))
        out.append(_row("错误率", "error_rate", "error_rate"))
        out.append("")
        out.append(
            f"门禁结论（admissible / tie / reason）：admissible="
            f"{verdict.get('admissible', '—')} winner={winner} "
            f"reason={verdict.get('reason', b5.get('gate_error', '—'))}"
        )
        out.append("")

    # ---- B6 ----
    b6 = r.get("b6") or {}
    out.append("### B6: GRPO 切换开销")
    out.append("")
    out.append("| 指标 | 预期 | 实测 | 通过 |")
    out.append("|---|---|---|---|")
    out.append(
        f"| 切换总时间 (ms) | 记录 | {_fmt(b6.get('switch_total_ms'), ' ms')} | — |"
    )
    out.append(
        f"| 占 step 时间比例 | <5% | {_fmt(b6.get('overhead_ratio'))} | "
        f"{_mark(b6.get('pass_overhead_under_5pct'))} |"
    )
    out.append(f"| 切换口径 | — | {_fmt(b6.get('overhead_source'))} | — |")
    # B6 nests final_version under report["training"] (b6_grpo_switch_overhead.py
    # line ~245); fall back to top-level for forward-compat.
    b6_final = b6.get("final_version")
    if b6_final is None:
        b6_final = (b6.get("training") or {}).get("final_version")
    out.append(f"| 训练最终版本 | 记录 | {_fmt(b6_final)} | — |")
    out.append("")

    # ---- B7 ----
    b7 = r.get("b7") or {}
    out.append("### B7: 潮汐 e2e")
    out.append("")
    out.append("| 指标 | 预期 | 实测 | 通过 |")
    out.append("|---|---|---|---|")
    out.append(
        f"| 恢复时间 (e2e recovery) | <15s | {_fmt(b7.get('recovery_s'), 's')} | "
        f"{_mark(b7.get('pass_recovery_under_15s'))} |"
    )
    out.append(
        f"| TTFT P99 抖动 | <5% | {_fmt((b7.get('ttft_p99_jitter') or 0) * 100, '%')} | "
        f"{_mark(b7.get('pass_jitter_under_5pct'))} |"
    )
    out.append(
        f"| 稳态吞吐恢复 | 100% | {_fmt((b7.get('throughput_recovery') or 0) * 100, '%')} | — |"
    )
    out.append(
        f"| 稳态 TTFT P99 (ms) | 记录 | {_fmt(b7.get('ttft_p99_steady_ms'), ' ms')} | — |"
    )
    out.append(
        f"| 恢复后 TTFT P99 (ms) | 记录 | {_fmt(b7.get('ttft_p99_post_ms'), ' ms')} | — |"
    )
    out.append(f"| 缩容耗时 (ms) | 记录 | {_fmt(b7.get('scale_down_ms'), ' ms')} | — |")
    out.append(
        f"| 扩容全就绪耗时 (ms) | 记录 | {_fmt(b7.get('scale_up_full_ms'), ' ms')} | — |"
    )
    out.append("")

    # ---- 验收判定 ----
    out.append("### 验收判定")
    out.append("")
    out.append("| 门槛 | 标准 | 实测 | 通过 |")
    out.append("|---|---|---|---|")
    b5_adm = (r.get("b5") or {}).get("verdict", {}).get("admissible")
    out.append(f"| 跨卡 A/B (B5) | 允许 A/B | admissible={b5_adm} | {_mark(b5_adm)} |")
    out.append(
        f"| GRPO 切换 (B6) | overhead < 5% | "
        f"{_fmt(b6.get('overhead_ratio'))} | {_mark(b6.get('pass_overhead_under_5pct'))} |"
    )
    out.append(
        f"| 潮汐 e2e (B7) | recovery < 15s | "
        f"{_fmt(b7.get('recovery_s'), 's')} | {_mark(b7.get('pass_recovery_under_15s'))} |"
    )
    out.append(
        f"| 潮汐抖动 (B7) | TTFT P99 抖动 < 5% | "
        f"{_fmt((b7.get('ttft_p99_jitter') or 0) * 100, '%')} | "
        f"{_mark(b7.get('pass_jitter_under_5pct'))} |"
    )
    out.append("")
    all_pass = all(
        [
            b5_adm,
            b6.get("pass_overhead_under_5pct"),
            b7.get("pass_recovery_under_15s"),
            b7.get("pass_jitter_under_5pct"),
        ]
    )
    conclusion = (
        "✅ 三条链路硬件门槛同时满足，可标记完成"
        if all_pass
        else "❌ 硬件门槛未全部满足，待补实测"
    )
    out.append(f"**工业级发布结论**：{conclusion}")
    out.append("")
    return "\n".join(out)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--results", default="results", help="results dir (default: ./results)"
    )
    ap.add_argument(
        "--out", default=None, help="write the section to this file (default: stdout)"
    )
    args = ap.parse_args(argv)

    results_dir = Path(args.results)
    if not results_dir.is_dir():
        print(f"error: results dir not found: {results_dir}", file=sys.stderr)
        return 1
    r = _load_all(results_dir)
    missing = [k for k, v in r.items() if v is None]
    if missing:
        print(
            f"note: no results for: {', '.join(missing)} (will show 未测)",
            file=sys.stderr,
        )
    section = build_section(r)
    if args.out:
        Path(args.out).write_text(section, encoding="utf-8")
        print(f"§12.3 written to {args.out}", file=sys.stderr)
    else:
        print(section)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
