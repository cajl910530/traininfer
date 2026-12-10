# 训推一体化平台 · 操作手册

## 一、启动与停止

### 启动

```bash
# 最简启动（本地模式，CPU 参考模型）
python console/server.py --port 8080

# 连接 K8s 集群 + 推理端点
python console/server.py --port 8080 \
  --kube-context staging --namespace training \
  --inference-url http://10.0.1.5:8000/v1/chat/completions

# 启用潮汐决策
python console/server.py --port 8080 \
  --kube-context staging --namespace training \
  --tidal-decision ./bin/tidal-decision.exe

# 启用 Token 认证（单一 admin token）
python console/server.py --port 8080 \
  --auth-mode token --admin-token my-secret-admin-token

# 启用 RBAC（admin + viewer 只读）
python console/server.py --port 8080 \
  --auth-mode rbac \
  --admin-token my-secret-admin-token \
  --viewer-token my-secret-viewer-token
```

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--port` | 8765 | HTTP 监听端口 |
| `--data` | `tmp/console` | 作业状态与压测历史的持久化目录 |
| `--kube-context` | 无 | K8s context 名（需与 `--namespace` 同时提供） |
| `--namespace` | 无 | K8s 命名空间 |
| `--inference-url` | 无 | OpenAI 兼容 chat completions URL |
| `--tidal-decision` | 无 | 潮汐决策可执行文件路径 |
| `--auth-mode` | `none` | 认证模式：`none`（不认证）/ `token`（单一 admin）/ `rbac`（admin + viewer） |
| `--admin-token` | 无 | admin 角色 token（`--auth-mode token` 或 `rbac` 时必须提供） |
| `--viewer-token` | 无 | viewer 角色 token（`--auth-mode rbac` 时必须提供） |

启动后终端输出 `http://127.0.0.1:8080`，浏览器打开即可。

### 认证说明

- **`--auth-mode none`**（默认）：不认证，行为与旧版完全一致。
- **`--auth-mode token`**：所有请求须携带 `Authorization: Bearer <admin-token>`。
- **`--auth-mode rbac`**：
  - `Bearer <admin-token>` → admin（全部 GET + POST 权限）
  - `Bearer <viewer-token>` → viewer（仅 GET，POST 返回 403）
  - 无 token → 401

**审计日志**：启用认证后，所有 POST 请求写入 `DATA` 目录下的 `audit.log`（JSON Lines 格式）。日志超过 10 MiB 时自动轮转为 `audit.log.1`。

### 停止

终端按 `Ctrl+C`。

---

## 二、四个页面总览

顶栏右侧状态点指示当前模式：

- **绿点 + "集群 training"** → 已连接 K8s 集群
- **灰点 + "本地模式"** → 未配置集群，仅本地作业可用
- **绿点 + "推理端点已配置"** → 压测可直连推理服务
- **绿点 + "潮汐决策已配置"** → 潮汐预览可用

### 导航结构

```
工作台 (index) → 模型部署 (models) → 推理压测 (benchmark)
     ↓                    ↑
  集群作业 (cluster) ─────┘
```

---

## 三、工作台（`/`）

**作用**：用内置小模型快速验证训推闭环流程，无需 GPU。

### 操作

1. **填写表单**
   - 作业名称：任意标识，如 `my-rl-test`
   - 运行步数：1–200，默认 5
   - 执行设备：
     - `CPU · 参考模型` — 无需 GPU，验证流程
     - `CUDA 同卡 · 参考模型` — 训练+推理共享同一 GPU
     - `CUDA 双卡对照 · 参考模型` — 训练/推理分卡，仅支持 RL
   - 运行类型：
     - `RL 训推闭环` — 完整 ROLLOUT→REWARD→TRAIN→SYNC→WARMUP 循环
     - `离线训练` — 仅训练，不做推理采样

2. **提交作业** → 右侧出现作业详情

3. **观察指标卡**（运行中实时更新）：
   - 当前步 / 总步
   - 版本（已发布的权重版本）
   - 各阶段耗时（采样/奖励/训练/同步/预热）
   - 设备显存

4. **操作按钮**：
   - **取消作业** — 运行中可取消，保留检查点
   - **从检查点续跑** — 已取消/已中断/失败的作业可恢复
   - **部署此模型产物** — 作业完成/失败后出现，跳转到模型部署页并预填参数

5. **Worker 日志**：底部实时滚动显示，可展开"阶段耗时明细"查看最近一步的 JSON 耗时。

### 适用场景

- 首次验证平台是否正常工作
- 演示 RL 闭环的六个阶段
- 比较同卡 vs 双卡的显存/耗时差异（需 CUDA 环境）

---

## 四、模型部署（`/models`）

**作用**：在 K8s 集群上创建推理服务 Deployment，绑定模型产物与设备池。

> 需要集群模式（顶栏显示"集群 xxx"），否则页面提示 503。

### 操作

1. **填写部署表单**

   | 字段 | 必填 | 说明 |
   |---|---|---|
   | 服务名称 | ✓ | 小写字母数字连字符，如 `my-model-svc` |
   | 推理镜像 | ✓ | 如 `registry/vllm:0.6` |
   | 服务模型名 | ✓ | 压测时需与此一致，如 `llama-3-8b` |
   | 设备池 | ✓ | 节点 `traininfer.io/accelerator` 标签值，如 `nvidia-pool` |
   | 设备插件资源名 | ✓ | `nvidia.com/gpu`（NVIDIA）或 `huawei.com/Ascend910`（昇腾） |
   | GPU 卡数 | ✓ | 1–8 |
   | 模型产物 SHA-256 | | 记录到注解，用于跨卡对比 |
   | 模型 PVC 名称 | | 只读挂载到 `/models` |
   | 启动前校验产物 | | Init Container 按 manifest 校验，失败副本不就绪 |
   | 启动参数 | | 空格分隔，如 `--port 8000 --model /models` |

2. **创建部署** → 右侧列表出现新部署

3. **观察状态**（自动轮询）：
   - `未就绪` → 副本尚未启动
   - `启动中` → 部分副本就绪
   - `就绪` → 全部副本就绪，可压测

4. **选中部署查看详情**：
   - 指标卡：副本数、设备池、模型名、镜像、模型摘要、校验状态
   - 注解列表：`model-revision` / `served-model` / `verified-manifest`
   - 操作按钮：
     - **开始压测** → 跳转到压测页并预填服务名和模型名
     - **扩缩容** → 修改副本数（带乐观锁校验）
     - **停止** → 删除 Deployment

### 适用场景

- 跨卡验证：同一模型部署到不同设备池（NVIDIA / 昇腾），对比压测结果
- 训练完成后部署：从工作台/集群作业跳转过来，自动预填 PVC 和模型摘要

---

## 五、集群作业（`/cluster`）

**作用**：管理 K8s 上的 TrainInferJob 分布式训练，支持 Volcano gang 调度和潮汐协作。

> 需要集群模式。

### 顶部：潮汐准入门禁

显示当前被潮汐冻结、暂停接收 Silver 级作业的设备池：
- 绿徽章 "无冻结池" → 所有池正常接收
- 黄徽章列出池名 → 该池当前冻结

### 操作

1. **提交训练作业**
   - 点击"使用模板"加载预填的 TrainInferJob JSON
   - 按需修改（名称、GPU 数量、设备池、QoS 等级等）
   - 点击"提交作业"

2. **潮汐决策预览**
   - 填写决策上下文 JSON（含当前时间、副本数、RPS、监控状态等）
   - 点击"计算决策" → 本地推演潮汐引擎的决策结果（不修改集群）
   - 返回 `Action`（scale-up/scale-down/hold）和 `Replicas`

3. **作业列表**（自动轮询）
   - 显示名称、阶段徽章、资源规格、检查点步数
   - 阶段：`Pending → Admitting → Initializing → Running → Succeeded/Failed`

4. **选中作业查看详情**：
   - 指标卡：阶段、节点数、GPU/节点、检查点步数、重试次数
   - **训练 Workers 表格**：Pod 名、节点、阶段、原因、日志按钮
   - **Worker 日志**：点击"日志"查看该 Pod 的实时输出
   - 操作按钮：
     - **复制配置** — 将 spec JSON 复制到剪贴板，修改后重新提交
     - **取消作业** — 前台级联删除
     - **部署此 PVC 上的模型** — 作业成功后出现，跳转到模型部署页预填 PVC

### 适用场景

- 生产训练：多节点多 GPU 的分布式 RL/离线训练
- 潮汐协作：训练作业在潮汐冻结时自动暂停/恢复
- 故障恢复：检查点续跑，无需从头开始

---

## 六、推理压测（`/benchmark`）

**作用**：对 OpenAI 兼容推理服务进行 TTFT、延迟、吞吐压测，支持跨设备对比。

### 操作

1. **填写压测配置**

   | 字段 | 必填 | 说明 |
   |---|---|---|
   | 模型部署名称 | | 留空则使用 `--inference-url` 配置的端点 |
   | 服务模型名 | ✓ | 必须与部署时的"服务模型名"一致 |
   | 提示词 | ✓ | 可多行，每行一条；默认 1 条 |
   | 请求数 | ✓ | 1–64，须 ≥ 提示词条数 |
   | 并发 | ✓ | 1–min(请求数, 16) |
   | 最大生成 token | ✓ | 1–1024 |
   | 目标速率 | | 留空=并发模式；填写=固定 RPS 模式 |
   | TTFT SLO 上限 | | 留空不检查；填写后统计达标率 |

2. **开始压测** → 等待完成（按钮变"压测进行中…"）

3. **查看结果**（13 个指标卡）：
   - 成功/失败/丢弃 请求数
   - 吞吐（req/s）
   - 输出吞吐（token/s）
   - TTFT P50/P99（首 token 延迟）
   - 延迟 P50/P99（端到端）
   - TPOT P99（每 token 间隔）
   - SLO 达标率

4. **SLO 徽章**：
   - 绿 "SLO 达标" → 所有请求 TTFT 在限制内
   - 红 "SLO 未达标 x/y" → 部分超时
   - 灰 "未设置 SLO" → 未配置上限

5. **历史记录**（自动轮询，最新在前）
   - 列：时间、模型、部署、设备池、并发、请求数、TTFT P99、吞吐、SLO
   - **勾选两条记录** → 自动展开对比分析

6. **对比分析**（勾选两条后出现）：
   - 条件表：9 项配置对比（模型、部署、池、并发、请求数等），标记相同/不同
   - 指标对比表：各指标的 A/B 值 + 差异百分比

### 适用场景

- **跨卡验证**：同一模型在 NVIDIA 和昇腾上各跑一次压测，勾选对比，看 TTFT/吞吐差异
- **容量规划**：调整并发/请求数，找到 SLO 达标的最大吞吐
- **回归验证**：模型更新后重跑相同配置，对比性能是否回退

---

## 七、三大典型工作流

### 工作流 A：跨卡推理验证

> 目标：验证同一模型在哪种卡上跑得更好。

```
1. 工作台 → 提交一个训练作业 → 完成
   ↓ 点击"部署此模型产物"
2. 模型部署 → 在 NVIDIA 池创建部署 A
   模型部署 → 在昇腾池创建部署 B（同一模型摘要）
   ↓ 分别点击"开始压测"
3. 推理压测 → 对 A 跑一次 → 对 B 跑一次
   勾选两条历史记录 → 查看对比分析
```

### 工作流 B：同卡 GRPO 训推对照

> 目标：运行参考闭环，检查权重版本、阶段耗时和显存变化。

```
1. 工作台 → 设备选"CUDA 同卡" → 类型选"RL" → 提交
   观察指标卡：各阶段耗时、显存变化、版本递增
   展开"阶段耗时明细"查看 JSON
```

### 工作流 C：潮汐让渡

> 目标：查看训练准入门禁，预览负载变化会触发的决策。

```
1. 集群作业 → 查看顶部"潮汐准入门禁"
   哪些池被冻结 → Silver 级作业暂停接收
2. 填写"潮汐决策预览"上下文 → 计算决策
   查看 Action（scale-up/scale-down/hold）
3. 提交训练作业 → 观察作业在冻结池上的 Admitting 阶段
   解冻后自动恢复 Running
```

---

## 八、常见问题

| 问题 | 原因 | 解决 |
|---|---|---|
| 页面显示 503 | 未配置 `--kube-context` 和 `--namespace` | 加参数重启 |
| 压测报 409 | 已有压测在进行 | 等当前压测完成 |
| 压测报 503 | 未配置推理端点且未填服务名 | 填"模型部署名称"或加 `--inference-url` |
| 部署状态一直"未就绪" | 镜像拉取失败 / 资源不足 | 查看 Pod 事件：`kubectl -n <ns> get pods` |
| 作业"已中断" | 进程被杀 / 机器重启 | 点击"从检查点续跑" |
| 双卡对照报错 | 选了三卡但只有一块 GPU | 设备改回"CPU"或"CUDA 同卡" |
| 压测 SLO 未达标 | TTFT P99 超上限 | 降并发 / 换更快的卡 / 调大 SLO 上限 |
