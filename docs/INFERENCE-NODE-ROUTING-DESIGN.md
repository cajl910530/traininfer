# 推理节点池与异构路由 — 设计文档

> 目标：平台接入多个 vLLM 推理节点（NVIDIA / 昇腾 / 海光等异构架构），
> 对外暴露**单一 OpenAI 兼容 endpoint**，按 model / 能力 / SLA / 健康度自动路由，
> 支持负载均衡与故障切换（failover）。
>
> 定位：**L4 网关路由层**（屏蔽业务差异），是异构统一资源池的第一阶段。
> L1（调度切分）后续叠加，本层是 L1 的消费方。

---

## 1. 核心思路

只要国产卡节点上能跑起 vLLM（CANN/DTK 版），对外都是 `/v1/chat/completions`。
**L4 路由层天然屏蔽架构差异** —— 平台不需要懂昇腾/海光底层，
只需知道"这个 vLLM 端点跑在什么卡上、能力如何、容量多少"。

```
业务方 (只调一个 endpoint)
  ↓
┌─ 统一推理网关 (L4) ──────────────────────────────────────┐
│  /v1/chat/completions (OpenAI 兼容)                       │
│                                                          │
│  InferenceNode 注册表 (每个节点声明自己):                  │
│  ┌──────────────────────────────────────────────────┐    │
│  │ node-1: {                                        │    │
│  │   endpoint: http://<NODE_IP>:11434,        │    │
│  │   vendor: nvidia, model: RTX PRO 6000,           │    │
│  │   servedModel: qwen3-coder:30b,                  │    │
│  │   capability: {fp8:true, computeLevel:8},        │    │
│  │   capacity: 2.6 rps (压测标定),                   │    │
│  │   status: ready                                  │    │
│  │ }                                                │    │
│  │ node-2: {                                        │    │
│  │   endpoint: http://10.0.0.5:8000,                │    │
│  │   vendor: ascend, model: 910B,                   │    │
│  │   servedModel: qwen3-coder:30b,                  │    │
│  │   capability: {fp8:false, computeLevel:7},       │    │
│  │   capacity: 1.2 rps, status: ready               │    │
│  │ }                                                │    │
│  └──────────────────────────────────────────────────┘    │
│                                                          │
│  路由策略:                                               │
│    1. model 匹配  → 有该模型的节点集合                    │
│    2. capability 过滤 → fp8 请求只去 fp8=true 节点        │
│    3. 健康过滤    → status=ready (探活通过)              │
│    4. 排序       → SLA=低延迟: computeLevel 降序          │
│                    否则: capacity 加权                   │
│    5. 选择       → 加权轮询 (权重=capacity)              │
│    6. 转发       → 请求 → 选中节点.endpoint              │
│    7. failover   → 超时/5xx → 摘除 + 切下一个            │
└──────────────────────────────────────────────────────────┘
  ↓                          ↓                       ↓
vLLM (NVIDIA)          vLLM (昇腾)            vLLM (海光)
<NODE_IP>        10.0.0.5               10.0.0.8
```

---

## 2. 核心抽象

### 2.1 InferenceNode — 一个 vLLM 推理节点

```go
// InferenceNode 一个 vLLM 推理节点（无论底层什么卡）
// 节点自己声明"我是什么卡、能力如何、容量多少"。
// 平台不探测硬件，只信注册信息 + 运行时探活。
type InferenceNode struct {
    // 节点唯一标识
    ID          string `json:"id"`
    // vLLM OpenAI 兼容端点
    Endpoint    string `json:"endpoint"`     // http://host:port
    // 底层厂商 (nvidia/ascend/hygon/amd/...)
    Vendor      string `json:"vendor"`
    // 卡型号
    Model       string `json:"model"`        // RTX PRO 6000 / 910B / K100
    // vLLM 服务的模型名 (对应 /v1/models 的 id)
    ServedModel string `json:"servedModel"`  // qwen3-coder:30b
    // 节点能力 (物理天花板应对)
    Capability  Capability `json:"capability"`
    // 压测标定的容量 (rps, 来自 CapacityRecord)
    Capacity    float64 `json:"capacity"`
    // 运行状态 (探活维护)
    Status      NodeStatus `json:"status"`
    // 最近探活时间
    LastProbe   time.Time `json:"lastProbe"`
    // 连续失败次数 (failover 用)
    FailCount   int `json:"failCount"`
    // 节点级元数据 (镜像版本、部署方式等)
    Metadata    map[string]string `json:"metadata,omitempty"`
}

// NodeStatus 节点健康状态
type NodeStatus string
const (
    NodeReady    NodeStatus = "ready"     // 探活通过，可路由
    NodeDegraded NodeStatus = "degraded"  // 间歇失败，降权
    NodeDown     NodeStatus = "down"      // 连续失败，摘除
    NodeDraining NodeStatus = "draining"  // 主动排水 (潮汐让渡)
)

// Capability 节点能力 (与 L1 DeviceProfile.Capability 对齐)
type Capability struct {
    FP8          bool   `json:"fp8"`
    FP16         bool   `json:"fp16"`
    BF16         bool   `json:"bf16"`
    ComputeLevel int    `json:"computeLevel"` // 1-10
    Interconnect string `json:"interconnect"` // pcie/nvlink/hccs
}
```

### 2.2 RouteRequest — 路由输入

```go
// RouteRequest 一次路由决策的输入
type RouteRequest struct {
    // 请求的模型名 (匹配节点.servedModel)
    Model string `json:"model"`
    // 是否要求 FP8 (能力过滤)
    RequireFP8 bool `json:"requireFP8,omitempty"`
    // SLA 等级: "low-latency" (优先高算力) | "throughput" (按容量加权) | "default"
    SLA string `json:"sla,omitempty"`
}
```

### 2.3 RouteDecision — 路由输出（可审计）

```go
// RouteDecision 一次路由决策 (记录"为什么选这个节点")
type RouteDecision struct {
    RequestID   string        `json:"requestId"`
    SelectedID  string        `json:"selectedId"`
    Reason      string        `json:"reason"`       // "capacity-weighted" / "sla-low-latency" / "failover"
    Candidates  []string      `json:"candidates"`   // 通过过滤的候选节点
    FilteredOut map[string]string `json:"filteredOut"` // 被过滤节点 + 原因
    DecidedAt   time.Time     `json:"decidedAt"`
}
```

---

## 3. 路由算法

### 3.1 决策流程

```
请求 (model, requireFP8, sla)
  │
  ├─ 1. model 过滤
  │     节点.servedModel == 请求.model
  │     不匹配 → 过滤 (reason: model_mismatch)
  │
  ├─ 2. capability 过滤
  │     若 requireFP8 → 节点.capability.fp8 == true
  │     不满足 → 过滤 (reason: capability_mismatch)
  │
  ├─ 3. 健康过滤
  │     节点.status == ready (或 degraded 降权)
  │     down/draining → 过滤 (reason: unhealthy)
  │
  ├─ 4. 排序
  │     sla=low-latency → computeLevel 降序, 同级别 capacity 降序
  │     否则            → capacity 加权 (权重=capacity)
  │
  ├─ 5. 选择
  │     加权轮询: 按 capacity 权重轮询 (degraded 节点权重 ×0.3)
  │     单候选 → 直接选
  │
  ├─ 6. 转发
  │     请求 → 选中节点.endpoint/v1/chat/completions
  │
  └─ 7. failover
        超时 (>30s) / 5xx / 连接失败
        → 节点.failCount++
        → failCount >= 3 → status=down (摘除)
        → 1..2 → 本次切下一个候选节点
        → 探活恢复后 failCount 重置
```

### 3.2 加权轮询（不引入新依赖）

```go
// 平滑加权轮询: 每个节点维护 currentWeight
// 每轮: 所有候选 currentWeight += capacity
//       选 currentWeight 最大的, 其 currentWeight -= totalCapacity
// 效果: capacity 高的节点被选更频繁, 但不会连续垄断 (平滑)
type SmoothWeightedRoundRobin struct {
    weights map[string]float64 // nodeId → currentWeight
}
```

### 3.3 failover 状态机

```
        探活成功                探活失败×3
  ready ──────────┐    ┌────────────────── down
    │             │    │                 │
    │ 失败×1-2    │    │ 探活成功×2       │
    ▼             │    ▼                 │
  degraded ◄────────────────────────────┘
    │
    │ 失败≥3
    ▼
   down
```

- **ready → degraded**：单次请求失败（failCount 1-2）
- **degraded/down → ready**：连续 2 次探活成功
- **ready/degraded → down**：failCount ≥ 3 或探活连续失败

---

## 4. 探活（Health Probe）

```go
// ProbeLoop 定期探活 (默认 10s)
func (r *Registry) ProbeLoop() {
    ticker := time.NewTicker(10 * time.Second)
    for range ticker.C {
        for _, node := range r.nodes {
            ok, err := probeNode(node.Endpoint)
            r.updateStatus(node.ID, ok, err)
        }
    }
}

// probeNode 调 /v1/models (轻量, 不触发推理)
func probeNode(endpoint string) (bool, error) {
    req, _ := http.NewRequest("GET", endpoint+"/v1/models", nil)
    req.Header.Set("Accept", "application/json")
    client := http.Client{Timeout: 3 * time.Second}
    resp, err := client.Do(req)
    if err != nil { return false, err }
    defer resp.Body.Close()
    return resp.StatusCode == 200, nil
}
```

**探活策略**：
- 用 `/v1/models`（不是 `/v1/chat/completions`），轻量无副作用
- 超时 3s，避免慢节点拖垮探活
- 探活成功 → failCount 重置，status 可能 ready→up
- 探活失败 → failCount++，可能 ready→degraded→down

---

## 5. 与现有平台组件的关系

| 现有组件 | 复用方式 |
|---------|---------|
| `InferenceService` CRD | 扩展加 `nodes []InferenceNode`（从单 endpoint 到多节点池） |
| `CapacityRecord` | 每个节点一条（压测标定 capacity），路由时读 capacity 作权重 |
| gateway 组件 | **就是 L4 路由层**，加路由策略 + failover + 探活 |
| 控制台 `/api/model-services` | 扩展展示节点池 + 状态 + 容量 + 路由预览 |
| 压测 `/api/benchmark` | 对每个节点跑，产 capacity 回填节点 |
| `DeviceProfile` (L1) | `InferenceNode.Capability` 与其对齐，后续 L1 做完直接从 DeviceProfile 读 |

**关键**：本层**不依赖 L1**。节点注册时手动/自动填 capability，
L1 做完后 capability 改由 DeviceProfile 提供，本层零改动。

---

## 6. API 设计

### 6.1 节点注册表 CRUD

| 端点 | 方法 | 用途 |
|------|------|------|
| `/api/inference-nodes` | GET | 列出所有节点 + 状态 + 容量 |
| `/api/inference-nodes` | POST | 注册节点（填 endpoint/vendor/capability） |
| `/api/inference-nodes/{id}` | GET | 节点详情（含探活历史） |
| `/api/inference-nodes/{id}` | PUT | 更新节点（容量/能力/元数据） |
| `/api/inference-nodes/{id}` | DELETE | 摘除节点 |
| `/api/inference-nodes/{id}/probe` | POST | 手动触发一次探活 |

### 6.2 路由

| 端点 | 方法 | 用途 |
|------|------|------|
| `/v1/chat/completions` | POST | **统一推理入口**（OpenAI 兼容，内部路由） |
| `/v1/models` | GET | 聚合所有节点的模型列表（去重） |
| `/api/route/preview` | POST | 干跑路由：给定请求，返回会选哪个节点 + 原因（调试用） |

### 6.3 决策审计

| 端点 | 方法 | 用途 |
|------|------|------|
| `/api/route-decisions` | GET | 路由决策历史（为什么选这个节点） |
| `/api/route-decisions/{requestId}` | GET | 单次决策详情 |

### 6.4 节点注册示例

```json
POST /api/inference-nodes
{
  "id": "node-nvidia-1",
  "endpoint": "http://<NODE_IP>:11434",
  "vendor": "nvidia",
  "model": "RTX PRO 6000",
  "servedModel": "qwen3-coder:30b",
  "capability": { "fp8": true, "fp16": true, "bf16": true, "computeLevel": 8, "interconnect": "pcie" },
  "capacity": 2.6,
  "metadata": { "vllmVersion": "0.32.0", "deployment": "bare-metal" }
}
```

### 6.5 路由请求示例（统一入口）

```json
POST /v1/chat/completions
{
  "model": "qwen3-coder:30b",
  "messages": [{"role": "user", "content": "hello"}],
  "x_traininfer_sla": "low-latency",      // 可选: 路由提示
  "x_traininfer_require_fp8": true        // 可选: 能力要求
}
```

> 路由提示字段用 `x_traininfer_*` 前缀，**不污染 OpenAI 标准字段**，
> 标准客户端不传也能正常路由（按默认策略）。

---

## 7. 控制台展示

### 7.1 节点池页面（新页面或 /model-services 扩展）

```
┌─────────────────────────────────────────────────────────────┐
│  推理节点池 (3)                                              │
│  总容量: 5.2 rps   健康: 2 ready / 1 degraded               │
├─────────────────────────────────────────────────────────────┤
│  状态   节点            厂商    卡型号        容量    SLA     │
│  ●ready node-nvidia-1   nvidia  RTX PRO 6000  2.6rps  L8   │
│  ●ready node-ascend-1   ascend  910B          1.2rps  L7   │
│  ◐degr. node-hygon-1    hygon   K100          1.4rps  L6   │
├─────────────────────────────────────────────────────────────┤
│  路由预览: model=qwen3-coder:30b, sla=low-latency           │
│  → 选中 node-nvidia-1 (computeLevel 8 最高)                 │
│  候选: [nvidia-1, ascend-1]  过滤: hygon-1 (degraded)      │
└─────────────────────────────────────────────────────────────┘
```

### 7.2 路由决策时间线（复用 /model-chain 风格）

每个节点的容量标定、探活变化、failover 事件都进时间线。

---

## 8. 测试计划

| 测试 | 类型 | 断言 |
|------|------|------|
| 单节点路由 | 真实 | 注册一个 vLLM 节点 → 请求 → 转发到该节点 → 返回正确 |
| 多节点 model 过滤 | mock | 2 节点不同 servedModel → 请求 model-A 只去节点 A |
| capability 过滤 | mock | requireFP8=true → 只路由到 fp8=true 节点 |
| SLA 排序 | mock | sla=low-latency → 选 computeLevel 最高的节点 |
| 加权轮询 | mock | 2 节点 capacity 2.6 vs 1.2 → 请求分布约 2.6:1.2 |
| failover | mock | 节点 A 返回 5xx → 切节点 B → A 标记 degraded |
| 探活恢复 | mock | 节点 down 后探活成功×2 → 恢复 ready |
| 全 down | mock | 所有节点 down → 返回 503 + 明确错误 |
| 聚合 /v1/models | mock | 多节点模型去重聚合 |

---

## 9. 验证路径

### 阶段 1：单节点（10 min）
1. 将现有 vLLM 推理节点（`<NODE_IP>:11434`）注册为 `node-nvidia-1`
2. 网关路由 → 压测 → 验证转发正确
3. 控制台看到节点 ready + capacity

### 阶段 2：多节点 mock（30 min）
1. 起 2 个 mock vLLM（Python http.server 模拟 `/v1/models` + `/v1/chat/completions`，不同 vendor）
2. 注册为 `node-ascend-1` / `node-hygon-1`
3. 验证路由 + 加权 + failover（kill 一个 mock → 自动切）

### 阶段 3：真异构（等硬件）
1. 国产卡节点跑起 CANN/DTK 版 vLLM
2. 注册为真实节点
3. 同一 endpoint 服务多架构

---

## 10. 明确不做（边界）

| 不做 | 原因 |
|------|------|
| L1 调度切分（HAMi/设备插件） | 后续叠加，本层是消费方 |
| 节点硬件探测 | 节点自己声明 capability，平台不 probe 硬件 |
| 跨节点模型迁移 | 推理无状态，路由层不涉及权重迁移 |
| 请求级限流/配额 | 网关层可选加，不在核心路由 |
| 国产卡驱动/运行时安装 | 基础设施层，节点镜像负责 |

---

## 11. 与 L1（调度切分）的衔接

```
现在 (L4 only):
  InferenceNode.capability ← 手动/自动填 (节点声明)
  InferenceNode.endpoint   ← 手动填 (http://host:port)

L1 做完后 (L4 消费 L1):
  InferenceNode.capability ← 从 L1 DeviceProfile 读 (同一份数据)
  InferenceNode.endpoint   ← L1 调度出的 Pod Service (自动)
  InferenceNode.capacity   ← L1 压测标定 (CapacityRecord)

→ L4 代码零改动，数据源从"手动"变成"L1 提供"
```

**分层清晰**：L1 管"卡怎么切、任务调度到哪"，L4 管"请求路由到哪个 vLLM"。
L4 不关心卡怎么切，只关心 vLLM 端点的能力和健康度。

---

## 12. 工作量估算

| 模块 | 时间 |
|------|------|
| InferenceNode 类型 + 注册表 CRUD | 30 min |
| 路由算法 (过滤+排序+加权轮询) | 60 min |
| failover 状态机 + 探活 | 30 min |
| gateway 转发改造 | 40 min |
| 控制台展示 (节点池+路由预览) | 30 min |
| 测试 (真实+mock) | 40 min |
| **合计** | **~3.5 h** |

---

## 13. 文件清单（实现时）

| 文件 | 内容 |
|------|------|
| `operator/api/v1/inference_node.go` | InferenceNode/NodeStatus/Capability 类型 + 校验 |
| `operator/internal/gateway/router.go` | 路由算法 (过滤/排序/加权轮询/failover) |
| `operator/internal/gateway/probe.go` | 探活 loop + 状态机 |
| `operator/internal/gateway/registry.go` | 节点注册表 (CRUD + 内存索引) |
| `console/server.py` | /api/inference-nodes + /api/route/preview + 展示 |
| `console/static/nodes.html` | 节点池页面 |
| `deploy/helm/traininfer/values.yaml` | gateway 路由配置 |
| `*_test.go` | 路由/failover/探活 单测 |
