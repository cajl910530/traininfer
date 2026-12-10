# GPU 实卡验收 — 远程一键收口 Runbook

> 控制面已达 8.5/10（工业级 8+ 门槛）。唯一剩余是 GPU 数据面 B1-B7 实测回填。
> 本文档把"提供 GPU 环境"从开放式问题收敛为**一行输入**：提供 SSH 五元组，即可远程跑完并回填 §12.3。

## 唯一输入（SSH 五元组）

```
GPU_SSH_HOST=<主机IP或域名>
GPU_SSH_PORT=<端口，默认22>
GPU_SSH_USER=<用户名，默认root>
GPU_SSH_KEY=<私钥内容，或密码（二选一）>
```

> 最低规格：2×GPU（A100 40G ×2 最佳；4090 ×2 可跑 B1/B3/B5/B6/B7，B7 潮汐 e2e 需 K8s 集群）。
> 若机器已有 K8s + NVIDIA GPU 插件，B7 可直接跑；否则先在该机上 `kind`/`k3s` 起一个带 GPU 的集群。

## 收到输入后执行的流程

```bash
# 1. 连通性预检（<30s）
ssh -i "$GPU_SSH_KEY" -p "$GPU_SSH_PORT" "$GPU_SSH_USER@$GPU_SSH_HOST" "nvidia-smi --query-gpu=name,memory.total,driver_version --format=csv && df -h / && free -g"

# 2. 同步代码 + 脚本
REPO_ROOT="$(git rev-parse --show-toplevel)"
rsync -az -e "ssh -i $GPU_SSH_KEY -p $GPU_SSH_PORT" "$REPO_ROOT/" "$GPU_SSH_USER@$GPU_SSH_HOST:/root/trainInfer/"

# 3. 环境安装（PyTorch CUDA + vLLM + verl + grpcio，默认全装；B1 作为验证门）
ssh ... "cd /root/trainInfer && bash scripts/gpu/gpu_env_setup.sh"

# 4. 全套 B1-B7（STRICT 模式，约 2-4h，视模型大小）
ssh ... "cd /root/trainInfer && STRICT=1 bash scripts/gpu/run_all.sh 2>&1 | tee /root/trainInfer/results/run.log"

# 5. 回收 results/
REPO_ROOT="$(git rev-parse --show-toplevel)"
rsync -az -e "ssh -i $GPU_SSH_KEY -p $GPU_SSH_PORT" "$GPU_SSH_USER@$GPU_SSH_HOST:/root/trainInfer/results/" "$REPO_ROOT/results/"

# 6. 自动生成 §12.3 实测数（从 results/ JSON，非手工誊写）
python scripts/gpu/gen_section_12_3.py --results results/ --out results/section_12_3.md
#    → 把 results/section_12_3.md 整块粘贴进 docs/PLATFORM-OVERVIEW.md §12.3 的
#      SECTION_12_3_MEASURED 标记之间（BEGIN/END 注释之间，保留标记本身）。
#    该标记是唯一插入点，已预置于"GPU 验收脚本就绪"表之后、"生产达标"表之前。

# 7. 更新 PRODUCTION-READINESS.md 硬件门槛为"已达成"
#    + 最终回归（Python + Go + helm lint）确认零交叉回归
```

## B1-B7 验收项速查

| 项 | 脚本 | 通过标准 |
|---|---|---|
| B1 CUDA 环境 | `b1_verify_cuda.sh` | nvidia-smi + PyTorch CUDA + NCCL + Matmul >100 TFLOPS |
| B3 推理+训练 | `b3_setup_inference.sh` / `b3_setup_training.sh` | vLLM 启动+首 token + GRPO 6 阶段（loop / verl 生产引擎） |
| B5 跨设备 A/B | `b5_cross_device_ab.py --launch-vllm` | GPU 0 vs GPU 1 各起一个 vLLM → goodput/TTFT/TPL P50/P99 → `compare_device_benchmarks` gate |
| B6 GRPO 切换 | `b6_grpo_switch_overhead.py --launch-vllm` | 自起 vLLM（`--enable-sleep-mode`）→ 真实 sleep/wake 切换 + 训练，开销 <5% |
| B7 潮汐 e2e | `b7_tidal_e2e_recovery.py` | 恢复 <15s + TTFT P99 抖动 <5%（`kubectl scale N→1→N`） |
| 一键全套 | `run_all.sh` | STRICT=1：任一失败即非零退出 |

## 自行运行（替代方案）

在自己的 2×GPU 机器上：
```bash
git clone <repo> && cd trainInfer
bash scripts/gpu/gpu_env_setup.sh     # PyTorch CUDA + vLLM + verl
STRICT=1 bash scripts/gpu/run_all.sh
```
运行完成后，将 `results/` 目录交由维护者回填 §12.3 + 文档收口。

## 排错速查

- `nvidia-smi: command not found` → 驱动未装；`sudo apt install nvidia-driver-550` 后 `reboot`
- PyTorch CUDA 不可用 → `pip install torch --index-url https://download.pytorch.org/whl/cu121`
- B7 需 K8s → 该机器先 `curl -sfL https://get.k3s.io | sh -` + `nvidia container toolkit`
- 完整排错见 `docs/GPU-ACCEPTANCE.md`
