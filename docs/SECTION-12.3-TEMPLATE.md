## §12.3 GPU 实卡实测数

> 本模板由 `scripts/gpu/run_all.sh`（B1–B7 验收套件）产生的 JSON 报告填充。
> 实测值取自 `<repo>/results/b*_YYYYMMDD.json`；填写后作为
> `docs/PRODUCTION-READINESS.md` 硬件门槛与 `docs/TEST-ARCHITECTURE.md`
> L3（绝对数值）验收的证据。"预期"列来自规格 v1.2 / LLD；"通过"列以 ✅/❌ 标注。
>
> 运行方式（真实 GPU 机）：
> ```bash
> bash scripts/gpu/gpu_env_setup.sh          # 首次：装 CUDA torch (+vllm/verl)
> MODEL=meta-llama/Llama-3.1-8B-Instruct \
>   bash scripts/gpu/run_all.sh
> ```
> 每项报告：`results/b5_ab_*.json`、`results/b6_switch_*.json`、`results/b7_tidal_*.json`。

- 机型 / 节点：____________________
- 驱动版本（nvidia-smi 右上角）：____________________
- 运行日期：____________________
- 模型产物 SHA-256（B5 digest）：____________________
- 请求集 SHA-256（B5 request_set）：____________________

### B1: CUDA 环境

来源：`bash scripts/gpu/b1_verify_cuda.sh`

| 指标 | 预期 | 实测 | 通过 |
|---|---|---|---|
| GPU 型号 | A100 80GB | | |
| GPU 数量 | ≥1（多机项需 ≥2 节点） | | |
| CUDA 版本 | ≥12.0 | | |
| PyTorch | ≥2.1 + CUDA 构建 | | |
| Matmul TFLOPS (FP16 4096×4096) | ≥100 | | |
| NCCL | 可用（2+ 卡需 all_reduce 通过） | | |

### B3: 推理 + 训练

来源：`b3_setup_inference.sh`（vLLM）、`b3_setup_training.sh loop|verl`

| 指标 | 预期 | 实测 | 通过 |
|---|---|---|---|
| vLLM 版本 | 记录 | | |
| vLLM 启动时间 | <120s | | |
| 首 token 延迟 (TTFT) | <500ms | | |
| 推理吞吐 | >50 RPS | | |
| GRPO 步数完成 (worker.run_loop) | 版本单调递增 | | |
| GRPO 10 步完成 | <300s | | |
| overhead_ratio p50（真实 GPU） | 记录（<5% 见 B6） | | |
| Checkpoint 大小 / 步号 | 记录 | | |

### B5: 跨设备 A/B

来源：`results/b5_ab_*.json`（赢家由 `console/capacity.py::compare_device_benchmarks` 判定，
同模型 digest + 同请求集，higher SLO goodput 胜）

| 指标 | 设备 A | 设备 B | 赢家 |
|---|---|---|---|
| Goodput (RPS) | | | |
| Total RPS | | | |
| TTFT P50 (ms) | | | |
| TTFT P99 (ms) | | | |
| TPL P50 (ms) | | | |
| TPL P99 (ms) | | | |
| SLO 通过率 | | | |
| 错误率 | | | |
| GPU 利用率 (avg/max %) | | | |

门禁结论（admissible / tie / reason）：____________________

### B6: GRPO 切换开销

来源：`results/b6_switch_*.json`（switch = vLLM sleep/drain → 训练 → wake；
overhead = (switch_to_training + switch_back) / (N × step_time)）

| 指标 | 预期 | 实测 | 通过 |
|---|---|---|---|
| 切换总时间 (ms) | 记录 | | |
| 占 step 时间比例 | <5% | | |
| 切换口径 | absolute(vLLM) / loop-p50 | | |
| 切换后 TTFT P99 恢复 (ms delta) | <10s（参考） | | |
| 训练步数 / 最终版本 | 记录 | | |

### B7: 潮汐 e2e

来源：`results/b7_tidal_*.json`（kubectl 缩容 N→1 → 训练峰 → 扩容 1→N；
recovery = 扩容开始 → 首个 200）

| 指标 | 预期 | 实测 | 通过 |
|---|---|---|---|
| 恢复时间 (e2e recovery) | <15s | | |
| TTFT P99 抖动 (post vs steady) | <5% | | |
| 稳态吞吐恢复 | 100% | | |
| 稳态 TTFT P99 (ms) | 记录 | | |
| 恢复后 TTFT P99 (ms) | 记录 | | |
| 缩容耗时 (ms) | 记录 | | |
| 扩容全就绪耗时 (ms) | 记录 | | |

---

## 验收判定

| 门槛 | 标准 | 实测 | 通过 |
|---|---|---|---|
| 跨卡 A/B (B5) | 比较页允许 A/B，数值为真实硬件差异 | | |
| GRPO 切换 (B6) | overhead_ratio < 5% | | |
| 潮汐 e2e (B7) | recovery < 15s | | |
| 潮汐抖动 (B7) | TTFT P99 抖动 < 5% | | |

**工业级发布结论**（三条链路硬件门槛同时满足才可标记完成，
见 `docs/PRODUCTION-READINESS.md`）：____________________
