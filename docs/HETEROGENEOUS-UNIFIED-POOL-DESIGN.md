# 异构统一资源池 — 架构设计与实施方案

> 目标：把 NVIDIA GPU、海光 DCU（ROCm/DTK）、昇腾 NPU 等异构卡放进同一个资源池，
> 上层业务只申请抽象的 `traininfer.io/accelerator`，平台按节点能力标签自动路由到对应厂商资源，
> 屏蔽型号/显存/切分/指令集差异。
>
> 核心原则：**池内异构，任务内同构** — 大池子混各种卡，但单个多卡 Job 调度到同品牌节点内。

---

## 1. 分层屏蔽架构

差异分四层屏蔽，**不同层面屏蔽程度和工程代价完全不同**。
平台职责 = **L1 控制面（调度切分）+ L4 决策面（网关路由）**；L2/L3 是引擎层职责，平台只适配不实现。

```
业务方 (只写统一资源 traininfer.io/accelerator)
  ↓
┌─ L4 网关路由层 ─────────────────────────────────────────────┐
│  /v1/chat/completions 统一入口                               │
│  路由策略: model→pool, SLA→tier, 故障→failover               │
│  [平台做: InferenceService 路由 + failover + 成本策略]        │
└──────────────────────────────────────────────────────────────┘
  ↓
┌─ L1 资源调度切分层 (核心) ───────────────────────────────────┐
│  用户 spec:                                                  │
│    accelerator: { memoryGB: 48, computePercent: 50, count: 1}│
│  ↓ Translator (按 node vendor label 路由)                    │
│  nvidia  → nvidia.com/gpumem:49152 + nvidia.com/gpucores:50  │
│  hygon   → hygon.com/dcumem:48 + hygon.com/dcunum:1          │
│  ascend  → huawei.com/Ascend910:48                           │
│  能力匹配: fp8 任务只调度到 fp8=true 的节点                    │
│  同构约束: 多卡 Job 优先同 vendor 同 ComputeLevel 节点        │
│  [平台做: Translator + 调度 policy + 镜像注入 webhook]        │
└──────────────────────────────────────────────────────────────┘
  ↓
┌─ L2/L3 引擎层 (非平台职责, 平台适配) ────────────────────────┐
│  L2: vLLM/SGLang 按节点注入镜像 (CUDA / DTK-ROCm / CANN)     │
│      算子层统一: Triton / FlagGems (一套 Python 算子多芯片编译)│
│  L3: 通信库 (NCCL / RCCL-HCCL / XCCL-FlagCX)                │
│      节点内 TP (NVLink/HCCS 高速互联)                         │
│      节点间 PP/DP (以太网/RoCE)                               │
│  [平台做: 镜像注入 webhook; 通信库不碰]                        │
└──────────────────────────────────────────────────────────────┘
  ↓
硬件 (NVIDIA / 海光 DCU / 昇腾 NPU)
```

### 1.1 各层屏蔽程度与工程代价

| 层 | 屏蔽对象 | 屏蔽程度 | 工程代价 | 平台职责 |
|----|---------|---------|---------|---------|
| **L1** | 卡型号/显存大小/切分粒度 | 高（完全抽象） | 低（HAMi/Volcano 成熟） | ✅ 核心 |
| **L2** | 指令集/算子库 (CUDA vs DTK vs CANN) | 中（接口统一，镜像仍分架构） | 中（vLLM 多后端 + 多架构镜像） | ⚠️ 适配（注入镜像） |
| **L3** | 集合通信库 (NCCL vs HCCL vs RCCL) | 低（跨品牌混训损耗大） | 高（需 XCCL/FlagCX + 混合并行） | ❌ 不碰（标记 unverified） |
| **L4** | 业务差异（model/SLA/成本） | 高（统一 endpoint） | 低（LiteLLM/Higress 成熟） | ✅ 核心 |

---

## 2. 三个物理天花板（软件抹不平，必须调度策略规避）

虽然软件层能把接口和调度完全抹平，但有三个底层硬件差异**无法彻底屏蔽**，
必须通过调度策略规避，而不是强行"一视同仁"。

| # | 天花板 | 具体表现 | 池化应对 | 落地位置 |
|---|--------|---------|---------|---------|
| 1 | **算力/精度不对等** | H100/RTX6000 原生 FP8，部分国产/老卡只支持 FP16/BF16，算力相差数倍 | DeviceProfile 打 `capability` 标签（fp8/fp16/computeLevel），调度时**能力匹配**，避免高负载任务调度到低算力卡引发"木桶效应" | L1 Translator + policy |
| 2 | **底层镜像依赖不同** | NVIDIA 依赖 nvidia-container-runtime + CUDA 镜像；海光依赖 hygon-container-runtime + DTK 镜像 | 节点 label `traininfer.io/vendor` → 调度器/Pod webhook 按目标节点显卡类型**自动注入对应驱动挂载与镜像版本**；镜像仓库构建多架构镜像 | L1 webhook |
| 3 | **单任务跨品牌混跑损耗** | 让 70B 模型一半层跑 NVIDIA、一半层跑海光，跨协议通信与精度对齐损耗极高 | **"池内异构，任务内同构"**：大池子含各种卡，但单个多卡并行任务尽量调度到同品牌节点内运行 | L1 调度 policy |

---

## 3. 交付物（6 个模块）

### 3.1 `operator/api/v1/accelerator.go` — 统一资源类型

```go
// AcceleratorRequest 用户写的统一格式（屏蔽厂商差异）
type AcceleratorRequest struct {
    // 要多少显存（GB）
    MemoryGB int `json:"memoryGB"`
    // 要多少算力（0-100，百分比）
    ComputePercent int `json:"computePercent"`
    // 逻辑卡数
    Count int `json:"count"`
    // 最低能力要求（可选，能力匹配用）
    MinCapability *Capability `json:"minCapability,omitempty"`
}

// Capability 节点能力标签（物理天花板 #1 应对）
type Capability struct {
    FP8          bool   `json:"fp8"`          // 是否支持 FP8
    FP16         bool   `json:"fp16"`         // 是否支持 FP16
    BF16         bool   `json:"bf16"`         // 是否支持 BF16
    ComputeLevel int    `json:"computeLevel"` // 算力等级 1-10
    Interconnect string `json:"interconnect"` // pcie / nvlink / hccs
}

// 校验：MemoryGB>0, 0<ComputePercent<=100, Count>=1
func (r *AcceleratorRequest) Validate() error
```

**与现有 `DeviceSlice` 的关系**：`AcceleratorRequest` 是用户视角的抽象，
`DeviceSlice` 是厂商视角的切分细节。Translator 负责前者→后者的翻译。
现有 `DeviceSlice`/`DeviceProfile` 类型保留，作为 Translator 的输出层。

### 3.2 `operator/internal/scheduler/translator.go` — 厂商翻译器

```go
// Translator 把统一 AcceleratorRequest 翻译成厂商底层资源
type Translator interface {
    // Vendor 返回厂商标识 (nvidia/hygon/ascend)
    Vendor() string
    // Translate 把请求翻译成 K8s 资源列表
    Translate(req *AcceleratorRequest, profile *DeviceProfile) (corev1.ResourceList, error)
}

// NVIDIATranslator → nvidia.com/gpumem (MB) + nvidia.com/gpucores (%)
type NVIDIATranslator struct{}
func (NVIDIATranslator) Translate(req *AcceleratorRequest, p *DeviceProfile) (corev1.ResourceList, error) {
    return corev1.ResourceList{
        "nvidia.com/gpumem":  resource.MustStr(fmt.Sprintf("%d", req.MemoryGB*1024)),
        "nvidia.com/gpucores": resource.MustStr(fmt.Sprintf("%d", req.ComputePercent)),
    }, nil
}

// HygonTranslator → hygon.com/dcumem (MB) + hygon.com/dcunum (卡数)
type HygonTranslator struct{}

// AscendTranslator → huawei.com/Ascend910 (卡数，昇腾暂不支持细切分)
type AscendTranslator struct{}

// SelectTranslator 按 node label traininfer.io/vendor 选 Translator
func SelectTranslator(vendor string) (Translator, error)
```

**设计要点**：策略模式，加新厂商 = 加一个 Translator 实现，上层零改动。

### 3.3 `operator/internal/scheduler/policy.go` — 调度策略

```go
// SchedulingPolicy 调度策略
type SchedulingPolicy struct {
    // 任务内：多卡 Job 的卡约束。"sameVendorSameTier" | "any"
    IntraJob string `json:"intraJob"`
    // 跨 Job：可用容量。"anyCapacity"
    CrossJob string `json:"crossJob"`
}

// MatchCapability 能力匹配（物理天花板 #1）
// 任务要求 fp8=true → 只匹配到 fp8=true 节点；computeLevel 须 >= 任务要求
func MatchCapability(req *AcceleratorRequest, nodeCap *Capability) bool

// EnforceIntraJobHomogeneity 同构约束（物理天花板 #3）
// 多卡 Job 的 N 张卡必须来自同 vendor 同 ComputeLevel 节点
func EnforceIntraJobHomogeneity(
    req *AcceleratorRequest,
    candidates []NodeInfo,
) []NodeInfo

// ScoreNode 节点打分（能力匹配 + 空闲容量 + 拓扑就近）
func ScoreNode(req *AcceleratorRequest, node NodeInfo) int
```

### 3.4 控制台 API 改造

| 端点 | 方法 | 用途 |
|------|------|------|
| `/api/accelerator/translate` | POST | 接受统一格式，返回底层资源（调试/预览用） |
| `/api/devices/profiles` | GET | 现有端点扩展：返回 capability 标签 |
| Job/Service spec | — | 接受 `accelerator` 字段（替代直接写 `slices`） |
| `/api/nodes` | GET | 展示节点能力标签（vendor/fp8/tier/interconnect） |

**Job spec 改造**：
```yaml
# 旧（厂商细节，用户要懂 HAMi）
spec:
  slices:
    - mode: vgpu
      memoryFraction: 0.5
      computeFraction: 0.5

# 新（统一抽象，用户只写这个）
spec:
  accelerator:
    memoryGB: 48
    computePercent: 50
    count: 1
    minCapability:
      fp8: true
      computeLevel: 6
```

### 3.5 Helm values 扩展

```yaml
device:
  # 统一资源名（用户可见）
  unifiedResource: "traininfer.io/accelerator"
  # 厂商 profile 列表（含 capability + translator + 底层资源名）
  profiles:
    - vendor: nvidia
      model: "RTX PRO 6000"
      totalMemoryGB: 96
      capability:
        fp8: true
        fp16: true
        bf16: true
        computeLevel: 8
        interconnect: pcie
      translator: nvidia
      resources:
        memory: "nvidia.com/gpumem"
        compute: "nvidia.com/gpucores"
      slicing: [hami, mig, vgpu]
    - vendor: hygon
      model: "K100"
      totalMemoryGB: 64
      capability:
        fp8: false
        fp16: true
        bf16: true
        computeLevel: 6
        interconnect: pcie
      translator: hygon
      resources:
        memory: "hygon.com/dcumem"
        compute: "hygon.com/dcunum"
      slicing: [dcu-virtual]
    - vendor: ascend
      model: "Ascend 910B"
      totalMemoryGB: 64
      capability:
        fp8: false
        fp16: true
        bf16: true
        computeLevel: 7
        interconnect: hccs
      translator: ascend
      resources:
        memory: "huawei.com/Ascend910"
        compute: "huawei.com/AscendHccs"
      slicing: [vNPU]
  # 调度策略（物理天花板 #3 应对）
  scheduling:
    intraJob: sameVendorSameTier
    crossJob: anyCapacity
  # 镜像注入（物理天花板 #2 应对）
  imageInjection:
    enabled: true
    # node label → 镜像前缀
    mappings:
      - vendor: nvidia
        imagePrefix: "registry/vllm-cuda:"
      - vendor: hygon
        imagePrefix: "registry/vllm-dtk:"
      - vendor: ascend
        imagePrefix: "registry/vllm-cann:"
```

### 3.6 测试

| 测试 | 类型 | 断言 |
|------|------|------|
| NVIDIA 统一资源名 → HAMi | 真实 | `accelerator:{48GB,50%}` → `nvidia.com/gpumem:49152 + gpucores:50`，提 HAMi Pod 验证隔离 |
| Hygon Translator | mock | mock node label `vendor=hygon` → 返回 `hygon.com/dcumem:49152` |
| Ascend Translator | mock | mock node label `vendor=ascend` → 返回 `huawei.com/Ascend910:1` |
| 能力匹配 | mock | fp8 任务 + 无 fp8 节点 → 拒绝调度 |
| 同构约束 | mock | 4 卡 Job + 2×NVIDIA + 2×Hygon → 只调度到 NVIDIA 节点（同 vendor） |
| 镜像注入 | mock | vendor=hygon 节点 → Pod 镜像前缀替换为 `vllm-dtk:` |
| 未知厂商 | mock | vendor=unknown → SelectTranslator 报错（fail-closed） |

---

## 4. 验证矩阵（结合当前环境）

当前环境：**1× NVIDIA RTX PRO 6000 96GB + HAMi + K3s**。

| 测试项 | 当前环境能否验证 | 验证方式 |
|--------|----------------|---------|
| NVIDIA 统一资源名 → HAMi 切分 | ✅ 能 | 提 Pod 用 `accelerator` 字段，平台翻译成 HAMi 资源，验证 nvidia-smi 隔离 |
| 能力标签展示（fp8/tier/interconnect） | ✅ 能 | 控制台 /api/devices/profiles 返回 capability |
| 能力匹配调度 | ⚠️ 部分 | 单节点可测"匹配"，多节点"选择"需加节点 |
| Hygon/Ascend Translator 路由 | ❌ 无硬件 | mock node label，验证 Translator 返回正确资源名 |
| 同构调度策略 | ⚠️ 单卡 | 逻辑可单测，多卡多厂商需硬件 |
| L4 网关 failover | ⚠️ 单池 | 骨架可搭，多池 failover 需多厂商硬件 |
| 跨品牌混训 (L3) | ❌ | 标记 unverified，等硬件 + 引擎支持 |

---

## 5. 明确不做（边界）

| 不做 | 原因 | 归属 |
|------|------|------|
| L2 算子层 (Triton/FlagGems) | 引擎层职责，平台不碰算子编译 | vLLM/SGLang 团队 |
| L3 通信库 (XCCL/FlagCX) | 需多厂商硬件 + 引擎支持，跨品牌混训损耗高 | 引擎层 + 硬件 |
| 跨品牌单任务混跑 | 物理天花板 #3，"任务内同构"规避 | 调度策略已处理 |
| 国产卡驱动/运行时安装 | 基础设施层，平台只声明资源名 | 运维/节点镜像 |

**平台只做**：L1 调度切分（Translator + 能力匹配 + 同构约束 + 镜像注入）+ L4 网关路由（model/SLA/failover）。

---

## 6. 落地阶段

### 阶段 1：统一资源名 + Translator（当前可完成）
- accelerator.go 类型 + 3 个 Translator 实现
- NVIDIA 路径真实验证（翻译成 HAMi）
- Hygon/Ascend 路径 mock 验证路由逻辑

### 阶段 2：能力标签 + 同构调度（当前可完成）
- Capability 类型 + DeviceProfile 扩展
- 能力匹配 + 同构约束 policy
- 镜像注入 webhook（骨架）

### 阶段 3：L4 网关异构路由 + 故障切换（当前可搭骨架）
- InferenceService 路由策略（model→pool, SLA→tier）
- failover 逻辑（单池 mock）

### 阶段 4：多厂商硬件验证（需硬件）
- 加海光 DCU 节点 → 验证 `hygon.com/dcumem` 切分
- 加昇腾节点 → 验证 CANN 版 vLLM
- 跨品牌混训 → 验证 XCCL/FlagCX（标记 unverified）

---

## 7. 工作量估算

| 模块 | 时间 |
|------|------|
| accelerator.go 类型 | 20 min |
| translator.go (3 实现) | 40 min |
| policy.go (能力匹配+同构) | 30 min |
| 控制台 API + 展示 | 30 min |
| Helm values 扩展 | 15 min |
| 测试 (NVIDIA 真实 + mock) | 40 min |
| **合计** | **~3.5 h** |

---

## 8. 与现有代码的关系

| 现有 | 改造 |
|------|------|
| `DeviceSlice` (operator/api/v1/device.go) | 保留，作为 Translator 输出层（厂商切分细节） |
| `DeviceProfile` | 扩展加 `Capability` 字段 |
| `Slices []DeviceSlice` (JobSpec) | 保留兼容，新增 `Accelerator *AcceleratorRequest` 字段 |
| 控制台 `/api/devices/profiles` | 扩展返回 capability |
| Helm `device.profiles` | 扩展加 capability/translator/resources/scheduling |

**向后兼容**：旧 `slices` 字段继续工作；新 `accelerator` 字段优先。
Translator 层是新增，不破坏现有 HAMi 路径。
