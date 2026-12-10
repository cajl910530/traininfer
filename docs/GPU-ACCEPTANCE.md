# GPU 验收指南（B1 / B3 实卡验证）

> 本文是 **L3 硬件验收**（`docs/TEST-ARCHITECTURE.md` §1 L3）的执行手册。
> 目标：在一台真实 GPU 机器（2×A100 或等效）上，把硬件阻塞清单里
> **B1（CUDA torch 环境）** 和 **B3（vLLM 推理 + verl 训练）** 从"阻塞"
> 翻成"已验证"，并把证据落进 `docs/PLATFORM-OVERVIEW.md` §12.3 与
> `docs/HARDWARE_BLOCKERS.md` §6。
>
> 配套脚本：`scripts/gpu/`
>
> | 脚本 | 解除阻塞 | 作用 |
> |---|---|---|
> | `gpu_env_setup.sh` | —（前置） | 一键装 CUDA torch + 平台依赖（可选 vLLM / verl），末尾跑 B1 校验 |
> | `b1_verify_cuda.sh` | **B1** | 驱动 / CUDA 版 torch / NCCL / FP16 matmul 四项硬断言 |
> | `b3_setup_inference.sh` | **B3（推理）** | 起 vLLM OpenAI 服务 → 健康探针 → 真实补全并断言非空 |
> | `b3_setup_training.sh` | **B3（训练）** | `loop` 模式跑平台 6 阶段闭环；`verl` 模式跑生产 verl 引擎 |
> | `b5_cross_device_ab.py` | **B5** | 同模型 + 请求集跨设备 A/B 压测（Goodput/TTFT/TPL），结果 `results/b5_ab_*.json` |
> | `b6_grpo_switch_overhead.py` | **B6** | 6 阶段切换开销 < 5% 实测（vLLM sleep/wake + 训练步），结果 `results/b6_switch_*.json` |
> | `b7_tidal_e2e_recovery.py` | **B7** | 潮汐缩容→扩容 e2e 恢复 < 15s + TTFT P99 抖动 < 5%，结果 `results/b7_tidal_*.json` |
> | `run_all.sh` | B1–B7 套件 | 按序跑全部步骤，CPU 机上 CUDA 门步骤 SKIP、GPU 机须全 PASS，结果落 `results/` |
>
> **本文详述 B1/B3 的执行与判读**；B5/B6/B7 的脚本自含 docstring，统一入口是
> `run_all.sh`（§4），实测数落表用 `docs/SECTION-12.3-TEMPLATE.md`（§6）。

阻塞清单与 §12 结构见 `docs/HARDWARE_BLOCKERS.md` §6（B1–B7）与
`docs/PLATFORM-OVERVIEW.md` §12.2 / §12.3。本文只覆盖 B1/B3；
B2（昇腾）、B4（真实流量）、B5（受信模型 digest）、B6（流量基线）、
B7（多机拓扑）各有独立解除条件，见原文。

---

## 1. 前置条件（Prerequisites）

### 1.1 硬件 / 软件基线

| 项 | 最低 | 推荐 | 校验命令 |
|---|---|---|---|
| GPU | 1× A100-40G | 2× A100-80G（同卡/分卡 GRPO 对照需 2 卡） | `nvidia-smi -L` |
| 显存 | 16 GB | 80 GB（8B 模型 TP=1 + vLLM） | `nvidia-smi --query-gpu=memory.total` |
| 驱动 | ≥ 525.60.13（CUDA 12.x 前向兼容 ≥ 545） | 最新 data-center 驱动 | `nvidia-smi --query-gpu=driver_version --format=csv,noheader` |
| CUDA 运行时 | 12.1 | 12.1 / 12.4 | `nvcc --version`（或 B1 输出的 `torch.version.cuda`） |
| Python | 3.10 | 3.10–3.12（vLLM/verl 矩阵验证区间） | `python --version` |
| NCCL | 随 CUDA torch 自带 | 同 | `python -c "import torch;print(torch.cuda.nccl.version())"` |
| OS | Linux（RunPod/Lambda/裸机） | Linux x86_64 | `uname -s` |
| Docker | 可选（仅 kind 集成需要，非 B1/B3 必需） | 24+ | `docker --version` |

> **WSL 注意**：WSL2 + WDDM 下 `nvidia-smi` 可用，但 NCCL 多卡
> all_reduce、`/dev/shm` 大页、以及 verl 的 Linux 断言
> （`worker/verl_launcher.py` 强制 `sys.platform == "linux"`）在 WSL 上
> 行为不一致。B1/B3 的"生产等效验收"应优先在裸机 / 云 GPU 实例上做；
> WSL 仅适合跑 `loop` 模式的单卡冒烟。

### 1.2 驱动 vs CUDA 版本匹配

- CUDA 12.x 的 PyTorch wheel 运行在 **驱动 ≥ 525.60.13** 上即可
  （前向兼容驱动 ≥ 545 可跑更新的小版本）。
- 不匹配时 `b1_verify_cuda.sh` 会在第 [2/4] 步以
  `AssertionError: torch.cuda.is_available() is False` 硬失败，并打印
  `torch.version.cuda`，据此对齐 `CUDA_INDEX`（见 §2.1）。

---

## 2. 分步执行（Step-by-step）

> 所有脚本都从仓库根解析自身位置（`REPO_ROOT`），**任意 CWD 下都能跑**。
> 下面的命令均假设当前工作目录为仓库根（`cd "$(git rev-parse --show-toplevel)"`）。

### 2.1 步骤 0 — 装环境（`gpu_env_setup.sh`）

```bash
# 仅装 CUDA torch + 平台 gRPC 依赖，然后自动跑 B1 校验：
bash scripts/gpu/gpu_env_setup.sh

# 需要 vLLM 推理（B3 推理）时加上 VLLM=1：
VLLM=1 bash scripts/gpu/gpu_env_setup.sh

# 需要生产 verl 引擎（B3 训练 verl 模式）时加上 VERL=1：
VERL=1 bash scripts/gpu/gpu_env_setup.sh
```

可调项（环境变量，带默认值）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `CUDA_INDEX` | `cu121` | PyTorch wheel 索引（`cu118` / `cu121` / `cu124`）。**按驱动选**：驱动 < 545 用 `cu118`；≥ 545 用 `cu121`/`cu124` |
| `TORCH_VERSION` | 空（取该索引最新） | 钉版本，如 `2.4.0` |
| `VLLM` | `0` | `1` = 装 vLLM |
| `VERL` | `1` | `1` = 装 `verl==0.5.0` + `ray` + `vllm` |

**本步骤要验证什么**：脚本末尾会跑 `b1_verify_cuda.sh` 作为门禁。
看到 `=== B1 PASSED ===` 才算环境就绪；否则按 §5 排障。

> 仓库**没有**顶层 `requirements.txt` / `pyproject.toml`（worker 镜像在
> `worker/Dockerfile` 里钉 `torch==2.2.0 cpu` + `grpcio` + `protobuf`）。
> 所以 `gpu_env_setup.sh` 第 [2/5] 步装的是 `grpcio` + `protobuf`
> （`worker/grpc_service.py` 的契约 gRPC 链路依赖），与镜像对齐。

### 2.2 步骤 1 — B1：CUDA 环境校验（`b1_verify_cuda.sh`）

```bash
bash scripts/gpu/b1_verify_cuda.sh
```

四步硬断言，**任一失败即非零退出**：

1. **`nvidia-smi`** — 驱动在 PATH 且能看到 ≥1 张卡；打印驱动看到的每张卡的
   index/name/memory/driver_version。
2. **PyTorch CUDA** — `torch.version.cuda` 非空（必须是 CUDA 构建，非 CPU 构建）、
   `torch.cuda.is_available()` 为真、`device_count() >= 1`；逐卡打印
   名称 / 显存 GB / 计算能力 (major.minor)。
3. **NCCL** — 单卡：打印 NCCL 构建版本。多卡：为每张卡起一个子进程，
   跑一次跨卡 `all_reduce`（值 = `1+2+...+n`），验证 NVLink/PCIe 真实连通，
   而非只验版本字符串。（完整多 *rank* NCCL 见 `scripts/test_gpu_multi.sh`，属 B7。）
4. **CUDA matmul** — 4096×4096 FP16 矩阵乘 100 次取 TFLOPS，断言 `> 100`。
   （A100-SXM FP16 dense 标称 ~312 TFLOPS，PCIe 版更低；< 100 说明跑在
   降频 / MIG 切片 / 错误的卡上。）

**预期输出（成功）**：

```
=== B1: CUDA Environment Verification ===
interpreter:   python3 (Python 3.11.9)
repo root:     /home/deploy/trainInfer

--- [1/4] nvidia-smi (driver + devices) ---
...nvidia-smi 表格...
driver sees 2 GPU(s):
    0, NVIDIA A100-SXM4-80GB, 81920, 550.54.15
    1, NVIDIA A100-SXM4-80GB, 81920, 550.54.15

--- [2/4] PyTorch CUDA ---
PyTorch:      2.4.0+cu121
CUDA build:   12.1
available:    True
device_count: 2
  GPU 0: NVIDIA A100-SXM4-80GB  (80.0 GB, 8.0)
  GPU 1: NVIDIA A100-SXM4-80GB  (80.0 GB, 8.0)
OK: PyTorch CUDA

--- [3/4] NCCL ---
NCCL build:   221
rank 0 all_reduce OK
rank 1 all_reduce OK
OK: NCCL all_reduce across 2 GPUs (NVLink/PCIe fabric verified)

--- [4/4] CUDA Matmul Benchmark (FP16, 4096x4096) ---
Matmul 4096x4096 FP16: 312.4 TFLOPS (...)
OK: CUDA matmul throughput

=== B1 PASSED ===
```

### 2.3 步骤 2 — B3（推理）：vLLM（`b3_setup_inference.sh`）

```bash
# 默认：Llama-3.1-8B-Instruct（HF 名），端口 8000，TP=1
bash scripts/gpu/b3_setup_inference.sh

# 指定本地模型目录 / 自定义端口：
bash scripts/gpu/b3_setup_inference.sh /models/llama3-8b 8000

# 大模型用张量并行（2 卡 TP=2）：
TP=2 MAX_MODEL_LEN=8192 bash scripts/gpu/b3_setup_inference.sh <model> 8000
```

参数：位置参数 `[MODEL] [PORT]`；环境量 `TP` `GPU_MEM_UTIL` `MAX_MODEL_LEN`
`START_TIMEOUT`。

**流程**：查 vLLM 版本 → CUDA 预检 → 起 `vllm.entrypoints.openai.api_server`
（日志 `/tmp/traininfer-vllm.log`）→ 健康探针轮询（默认 600s，进程早死立即报错）
→ 发一条真实 `/v1/chat/completions` → **断言返回非空正文且 finish_reason ∈
{stop,length}** → 退出时自动 `kill` 服务并删 PID 文件（`/tmp/traininfer-vllm.pid`）。

**预期输出（成功）**：

```
=== B3: vLLM Inference Setup ===
model:           meta-llama/Llama-3.1-8B-Instruct
port:            8000
tensor_parallel: 1
...
--- [1/4] vLLM ---
vLLM: 0.6.x
--- [2/4] CUDA preflight ---
torch 2.4.0+cu121 | CUDA 12.1 | 2 GPU(s)
--- [3/4] Launch vLLM server ---
vLLM PID: 12345
--- [4/4] Waiting for readiness (health probe) ---
vLLM ready.
--- Test inference ---
response: {"content": "ok", "finish_reason": "stop", "elapsed_s": 0.412, "usage": {...}}
OK: vLLM inference (elapsed 0.412s, usage={...})

=== B3 (inference) PASSED ===
Record for §12.3: vLLM=0.6.x model=meta-llama/Llama-3.1-8B-Instruct tp=1
device=NVIDIA A100-SXM4-80GB
```

### 2.4 步骤 3 — B3（训练）：GRPO（`b3_setup_training.sh`）

训练侧有**两条引擎**，本脚本两种模式各证其值：

```bash
# 模式 A（默认）：平台自己的 6 阶段契约闭环（参考模型，仅需 CUDA torch）
bash scripts/gpu/b3_setup_training.sh loop

# 多卡分卡布局（训练/rollout 分卡，需 2+ 卡）：
DEVICE=cuda-split STEPS=5 bash scripts/gpu/b3_setup_training.sh loop

# 模式 B：生产 verl 引擎（verl 0.5.0 GRPO/FSDP/vLLM），需 Linux + 本地模型 + parquet
VERL_MODEL=/models/base \
VERL_TRAIN_DATA=/datasets/train.parquet \
VERL_VAL_DATA=/datasets/validation.parquet \
GPUS=2 TP=1 BATCH_SIZE=2 GROUP_SIZE=2 \
bash scripts/gpu/b3_setup_training.sh verl
```

**模式 `loop`（`worker.run_loop --device cuda`）**——平台 6 阶段闭环
（load checkpoint → rollout → reward → update → save → sleep）跑参考模型。
它的真实 CLI 参数来自 `worker/run_loop.py`（**没有** `--model/--batch-size/
--group-size/--epochs`，那些是 verl 引擎的参数）：
`--device {auto,cpu,cuda,cuda-split} --steps N --job-id --seed --kl-coef
--workload {RL,OfflineTrain} --checkpoint-every N --store-dir DIR`。
脚本断言：每步 JSON 行数 == `summary.steps`、`published_version` 严格
`1..N` 单调递增、`training_device` 以 `cuda` 开头、打印真实
`overhead_ratio_p50/p95`。
> **关键**：CPU 上的 `overhead_ratio`（~0.145）因参考模型训练段仅 ~5 ms 而
> 偏高，**不是验收依据**（见 `docs/HARDWARE_BLOCKERS.md` §5）。这里在真实 GPU
> 上跑出的秒级训练段 + 切换占比才是 §12.3 的"切换开销 < 5%"判定输入。

**模式 `verl`（`worker.verl_launcher`）**——生产引擎。真实 CLI 参数来自
`worker/verl_launcher.py`：`--model <本地HF目录> --train-data <.parquet>
--validation-data <.parquet> --checkpoint-dir --gpus --tensor-parallel
--batch-size --group-size --epochs --checkpoint-every`。前置：`verl==0.5.0`
（启动器强制版本匹配）+ `ray` + `vllm` + Linux；`--gpus` 必须等于可见 CUDA
设备数；`--batch-size` 须是 GPU 数倍数、`--group-size >= 2`。脚本断言：
运行结束后 `latest_checkpointed_iteration.txt` 存在且为正步数（检查点已提交）。

**预期输出（loop 成功）**：每步一行 JSON + 末行 `{"summary": {...}}`，然后

```
--- [loop] Asserting version monotonicity + summary ---
OK: 5 RL steps, versions 1..5 monotonic
OK: training_device=cuda:0 rollout_device=cuda:0
OK: overhead_ratio_p50=0.018  p95=0.021 (...)
OK: final_checkpoint_step=5 weights_changed_rounds=5
=== B3 (training, mode=loop) PASSED ===
```

---

## 3. 每步验证清单（What to verify）

| 步骤 | 必须看到 | 对应阻塞 |
|---|---|---|
| 环境 | `torch` CUDA 构建可 import；`grpcio`/`protobuf` 在 | — |
| B1 | `nvidia-smi` 见 ≥1 卡；`torch.cuda.is_available()==True`；NCCL（多卡 all_reduce）；FP16 matmul > 100 TFLOPS | B1 |
| B3 推理 | vLLM 健康探针就绪；真实补全非空 + finish_reason 正确 | B3 |
| B3 训练 loop | 版本 `1..N` 单调；`training_device=cuda:*`；真实 `overhead_ratio` | B1/B3 |
| B3 训练 verl | `verl==0.5.0` 版本匹配；检查点指针存在且为正步 | B3/B5 |

---

## 4. 跑完整 B1–B7 验收套件

**统一入口**：`scripts/gpu/run_all.sh`，按序跑 B1 → B3 → B5 → B6 → B7，
结果 JSON 落 `<repo>/results/`。CPU 机上 CUDA 门步骤以 SKIP 退出（安全），
GPU 机须全部 PASS（`STRICT=1` 时套件级 exit 1）。

```bash
# 1) 首次：装环境 + B1 门禁
VERL=1 bash scripts/gpu/gpu_env_setup.sh

# 2) 一键跑 B1–B7 全套（B5/B6/B7 需 vLLM 已起或 --launch-vllm / 网关可达）
MODEL=meta-llama/Llama-3.1-8B-Instruct \
  GPU_DEVICE=0,1 \
  bash scripts/gpu/run_all.sh
```

也可以**分步**跑本文的 B1/B3 脚本（更细的判读见 §2）：

```bash
bash scripts/gpu/b1_verify_cuda.sh                                    # B1
bash scripts/gpu/b3_setup_inference.sh                                # B3 推理
bash scripts/gpu/b3_setup_training.sh loop                            # B3 训练（平台闭环）
VERL_MODEL=... VERL_TRAIN_DATA=... VERL_VAL_DATA=... \
  bash scripts/gpu/b3_setup_training.sh verl                          # B3 训练（生产 verl）

# 其余阻塞（各自前置见 docs/HARDWARE_BLOCKERS.md §6）：
python3 scripts/gpu/b5_cross_device_ab.py --model <m> --gpu-device 0,1  # B5
python3 scripts/gpu/b6_grpo_switch_overhead.py --model <m> --steps 20   # B6
python3 scripts/gpu/b7_tidal_e2e_recovery.py --model <m> --replicas 2   # B7
bash scripts/test_gpu_multi.sh        # 多卡/多节点 TP/DP、rank 死亡、epoch 重建
bash scripts/test_kind.sh             # kind 控制器集成（需 kind+docker）
```

| 阻塞 | 解除条件 | 验收入口 | 仍缺则 |
|---|---|---|---|
| **B1** | GPU 节点 + 驱动 + CUDA torch | `b1_verify_cuda.sh` | 本脚本硬失败 |
| **B3** | 装 vLLM/Ray/verl 引擎 | `b3_setup_inference.sh` / `b3_setup_training.sh` | 启动即 FAIL |
| B2 | kind/docker/kubectl | `scripts/test_kind.sh` | SKIP 退出（码 0） |
| B4 | 生产级真实推理流量 | 潮汐 TTFT 抖动 < 5%（§12.2） | 待流量基线 |
| B5 | 受信模型权重 digest（B5 替代参考模型） | 真实模型端到端 | 当前用 8 词表/32 维参考模型 |
| B6 | 部署方压测标定等效 QPS | `rpsPerReplica` 标定 | 回放占位值 rpsPerReplica=20 |
| B7 | ≥2 节点 GPU 组 | `scripts/test_gpu_multi.sh` + NCCL 全收集 | SKIP（M2） |

> **证据分级**（`docs/PRODUCTION-READINESS.md`）：本地单测、Kind 参考链路、
> 生产等效验收分开记录。**只有 B1/B3/B5/B6 同时解除后的硬件结果才计"生产
> 达标"**；CPU/模拟后端的"通过"不得作为验收依据（`docs/HARDWARE_BLOCKERS.md` §6 说明）。

---

## 5. 排障（Troubleshooting）

| 症状 | 原因 | 处置 |
|---|---|---|
| `FAIL: nvidia-smi not on PATH` | 驱动没装 / 没导出 | 装 data-center 驱动；确认 `which nvidia-smi`。WSL 装 `nvidia-cuda-nsight-compute` / WSL GPU 支持 |
| `AssertionError: torch is a CPU build (torch.version.cuda is None)` | 装成 CPU 版 torch | 重跑 `CUDA_INDEX=cu121 bash scripts/gpu/gpu_env_setup.sh`；卸载 CPU 版 `pip uninstall torch` 再装 CUDA 索引 |
| `torch.cuda.is_available() is False`（版本匹配时） | 驱动 < 525.60.13 或与 CUDA 大版本不符 | 升驱动；或降 `CUDA_INDEX`（`cu118`）；对齐 §1.2 |
| **OOM**（vLLM 启动或训练 `torch.cuda.OutOfMemoryError`） | 显存不够 | 降 `GPU_MEM_UTIL`（vLLM）、`MAX_MODEL_LEN`；训练降 `BATCH_SIZE`/`GROUP_SIZE`；大模型升 `TP`；或换更大显存卡 |
| **NCCL 错误**（`NCCL WARN` / `unhandled system error` / 超时） | 多卡互联 / IB / 防火墙问题 | 单卡先过 B1；多卡查 `nvidia-smi topo -m` 是否 NVLink；容器内 `--ipc=host --gpus all`；WSL 多卡 NCCL 受限（见 §1.1） |
| vLLM 健康探针超时但进程还活 | 模型加载慢 / 权重在拉取 | 看 `tail -50 /tmp/traininfer-vllm.log`；本地模型用绝对目录（避免重复下载）；加大 `START_TIMEOUT` |
| vLLM 进程秒退 | 模型名错 / 显存不足 / vLLM 与 torch 版本冲突 | 看 `/tmp/traininfer-vllm.log` 末 50 行；核对 `vllm.__version__` 与 torch 兼容矩阵 |
| `verl execution requires a Linux CUDA worker` | 在 WSL/非 Linux 跑 verl 模式 | verl 模式只上裸机 / 云 Linux 实例；WSL 只跑 `loop` 模式 |
| `expected verl==0.5.0, found x` | 装错版本 | `pip install "verl==0.5.0"` 重装；注意 verl 会顺带拉 vllm/ray |
| `visible CUDA devices must match the requested allocation exactly` | `--gpus` ≠ 可见卡数 | 让 `GPUS` 等于 `torch.cuda.device_count()`；或 `CUDA_VISIBLE_DEVICES` 限定 |
| `batch size must be a positive multiple of GPUs` | `BATCH_SIZE` 不是 GPU 数倍数 | 调 `BATCH_SIZE`（如 2 卡用 2/4/8…） |

通用：每个脚本日志都在 `/tmp/traininfer-*.log`；B1 失败信息里带
`torch.version.cuda` 与卡名，可直接据此定位。

---

## 6. 把结果记进 §12.3（Recording results）

`docs/PLATFORM-OVERVIEW.md` §12.3 把**测试证据**与**生产达标**分开记录。
GPU 实卡结果属于**生产达标**一侧。验收完成后：

1. **填实测表**：`run_all.sh` 跑完后，把 `<repo>/results/` 里的
   `b5_ab_*.json` / `b6_switch_*.json` / `b7_tidal_*.json` 的数值抄进
   **`docs/SECTION-12.3-TEMPLATE.md`**（B1/B3 行从脚本 stdout 抄，
   B5/B6/B7 行从对应 JSON 抄），"通过"列以 ✅/❌ 标注。该模板即
   `run_all.sh` 末尾提示的那份。
2. **更新阻塞清单**：`docs/HARDWARE_BLOCKERS.md` §6 把已解除的阻塞行
   改为"已解除（<日期>）"；§1 环境检查结论表更新 GPU 驱动 / PyTorch CUDA
   版本 / vLLM/Ray/verl 实测值。
3. **回填 `docs/PLATFORM-OVERVIEW.md` §12.3「生产达标」表**，逐行填实测：

   | 维度 | 填什么（来源） |
   |---|---|
   | 推理吞吐 | vLLM 版本 + 模型 + 设备 + 达标吞吐 / TTFT / 错误率（`b3_setup_inference.sh` 的 `Record for §12.3` 行 + `results/b5_ab_*.json`） |
   | 训练性能 | 同卡/分卡 `overhead_ratio`（`b3_setup_training.sh loop`，`DEVICE=cuda` vs `cuda-split`）；**切换开销 < 5%** 判定（`results/b6_switch_*.json`）；显存峰值（step JSON 的 `peak_allocated_mib`） |
   | 恢复一致性 | 检查点可加载、步数接续、Rollout 用已提交版本（`b3_setup_training.sh` 末行断言 + `tests/e2e/test_grpo_proof.py` 真机复跑） |
   | 潮汐交接 | e2e 恢复 < 15s、TTFT P99 抖动 < 5%、稳态吞吐恢复（`results/b7_tidal_*.json`） |

4. **记录字段**（PRODUCTION-READINESS「硬件门槛」要求）：GPU 型号、驱动版本、
   CUDA 运行时、镜像/软件摘要、运行参数。脚本已打印这些，直接抄进表格即可。

> 只有三条链路（跨卡 A/B、同卡 GRPO、潮汐）的硬件门槛**同时**满足 + 恢复门槛
> 通过，才标记"工业级发布完成"（`docs/PRODUCTION-READINESS.md` 证据分级）。

---

## 附：脚本清单

```
scripts/gpu/
├── gpu_env_setup.sh           一键装环境（CUDA torch + gRPC 依赖 [+vLLM][+verl]），末尾跑 B1
├── b1_verify_cuda.sh          B1：nvidia-smi / torch CUDA / NCCL / FP16 matmul 硬断言
├── b3_setup_inference.sh      B3 推理：起 vLLM → 健康探针 → 真实补全断言非空
├── b3_setup_training.sh       B3 训练：loop（worker.run_loop）/ verl（worker.verl_launcher）
├── b5_cross_device_ab.py      B5：跨设备 A/B 压测 → results/b5_ab_*.json
├── b6_grpo_switch_overhead.py B6：6 阶段切换开销 < 5% → results/b6_switch_*.json
├── b7_tidal_e2e_recovery.py   B7：潮汐 e2e 恢复 < 15s + 抖动 < 5% → results/b7_tidal_*.json
└── run_all.sh                 B1–B7 套件入口（CPU 机 SKIP / GPU 机须全 PASS）

results/                        run_all.sh 产出的 JSON 实测报告（b5/b6/b7_*_YYYYMMDD.json）
docs/SECTION-12.3-TEMPLATE.md   §12.3 实测数填写模板（由 run_all.sh 引导）
```
