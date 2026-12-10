# 训推一体化平台：细粒度 GPU 切分 + 异构设备纳管 + 互联拓扑感知 设计方案

> 范围：在不破坏现有「独占整卡 + node label 设备池 + 潮汐整卡交接」行为的前提下，引入
> (1) MIG / vGPU / MPS / vNPU / vMLU 细粒度切分抽象，(2) 多厂商设备抽象层，(3) 节点内互联
> 拓扑感知。所有改动落在 `operator/api/v1`、`operator/internal/tidal`、`deploy/crd`、
> `deploy/helm`、`console/`，并补齐测试。

## 0. 现状与约束（本设计的事实基线）

| 现状 | 位置 | 影响 |
| --- | --- | --- |
| GPU 资源名硬编码 | `console/server.py:581/763`、`console/verl-template.json`、`worker/distributed_training.py:10` `DEVICE={"nvidia":"nvidia.com/gpu","ascend-910b":"huawei.com/Ascend910"}` | 只认整卡；切分资源名无处安放 |
| 设备池 = node label | `traininfer.io/accelerator`（`server.py:569/622/762`、`model_service.py:72`、`distributed_training.py:28`） | 池是"厂商型号组"粒度，无切分/拓扑信息 |
| 池冻结 = ConfigMap key | `traininfer-tidal-admission` 的 `data[pool]`、`freeze.go:14/53/68`、`main.go:293` `--freeze-pool` | 潮汐交接按"整池"冻结，非"整池"粒度无法表达共享 |
| 潮汐决策纯函数 | `tidal.go` `Controller.Evaluate`（`EvalContext` 只有副本数/RPS/TTFT） | 无切分/拓扑输入；扩容=加整卡副本 |
| `Resources` 只有整卡 | `types.go:59` `GPUsPerNode int` + `GPUClass string`；`scheduler.go:20` `GPUsPerNode` | 无法声明"每节点 2×MIG 2g.10gb" |
| 设备检测 | `console/server.py:1917-1991` 读 `accelerator-limits`/`accelerator-model` label；`benchmark.py` 只压 HTTP 流，无设备探测 | 设备画像靠 node label 手工维护 |

**核心设计原则：**
- **向后兼容**：`GPUsPerNode` / `gpuClass` 保留且继续工作（等价于 `slices = whole × gpusPerNode`）。新增字段全部 `omitempty`/可选，CRD schema 不破坏存量对象。
- **池 = 厂商型号组，切分 = 池内子分配**：`traininfer.io/accelerator` 仍是"哪类卡"，新增 `traininfer.io/topology` annotation 与 `DeviceProfile` 描述"卡内怎么切、卡间怎么连"。
- **共享模式是潮汐状态机的扩展，不是替换**：独占模式行为零变化；共享模式把"Pod 终止→释放→新 Pod"换成"resize 切分比例"，由新的交接阶段序列驱动。

---

## 1. 细粒度切分（MIG / vGPU / MPS / vNPU / vMLU）

### 1.1 设备切分抽象

#### 1.1.1 `DeviceSlice` 结构（Go）

新增于 `operator/api/v1/types.go`：

```go
// SplitMode 物理设备的切分方式。
type SplitMode string

const (
    SplitWhole SplitMode = "whole" // 整卡独占（默认，等价现状）
    SplitMIG   SplitMode = "mig"   // NVIDIA A100/H100/… Multi-Instance GPU
    SplitVGPU  SplitMode = "vgpu"  // NVIDIA GRID vGPU / 华为 vNPU / 寒武纪 vMLU
    SplitMPS   SplitMode = "mps"   // NVIDIA MPS（软隔离，共享卡）
)

// DeviceProfile 物理设备画像（2.1 节，此处前向引用）。
// 用于把 "mig 1g.5gb" 解析成算力/显存占比。
type DeviceProfile struct {
    Vendor        string `json:"vendor"`        // nvidia | ascend | cambricon
    Model         string `json:"model"`         // A100-80GB / 910B / MLU370
    TotalMemoryGB int    `json:"totalMemoryGb"` // 80 / 64 / 48
    MemoryUnit    string `json:"memoryUnit,omitempty"` // "GB"（预留 MB）
    ComputeUnits  int    `json:"computeUnits,omitempty"` // SM 数 / AI Core 数
    Interconnect  string `json:"interconnect"`  // nvlink | hccs | pcie
    MiggCapable   bool   `json:"migCapable"`
    VGpuCapable   bool   `json:"vgpuCapable"`
    SliceProfiles []MigSliceProfile `json:"sliceProfiles,omitempty"`
}

// MigSliceProfile 单个可切规格（如 A100 的 1g.5gb）。
type MigSliceProfile struct {
    Spec            string  `json:"spec"`             // "1g.5gb" | "2g.10gb" | "3g.20gb" | "7g.80gb"
    ComputeFraction float64 `json:"computeFraction"`  // 0.125 / 0.25 / 0.375 / 0.875
    MemoryGB        int     `json:"memoryGb"`         // 5 / 10 / 20 / 80
    MaxPerCard      int     `json:"maxPerCard"`       // 7 / 4 / 2 / 1
}

// DeviceSlice 一次切分分配（作业/服务向设备池索取的最小单位）。
type DeviceSlice struct {
    PhysicalDeviceID string  `json:"physicalDeviceId,omitempty"` // 节点内设备号 "0".."7"；空=由调度器按拓扑选
    Mode             SplitMode `json:"mode"`                     // whole | mig | vgpu | mps
    Profile          string  `json:"profile"`                    // mig:"1g.5gb"; vgpu:"vNPU-1u"/"vMLU-1c"; whole:"full"; mps:"mps"
    Quantity         int     `json:"quantity"`                   // 该规格要几个（>=1）
    ComputeFraction  float64 `json:"computeFraction,omitempty"`  // 解析后的算力占比 0..1
    MemoryGB         int     `json:"memoryGb,omitempty"`         // 解析后的显存 GB
    // 运行时由 operator 回填（status/annotation），不在 spec 校验：
    //   ResolvedResourceName string  // 最终 K8s 扩展资源名（见 1.1.3 映射表）
}

// ResourceSpec 取代原 Resources 中"整卡"语义的可选项。
// 与既有 Resources 并存：slices 为空时回退到 gpusPerNode 整卡。
type ResourceSpec struct {
    Slices []DeviceSlice `json:"slices,omitempty"`
}
```

> 说明：`ComputeFraction`/`MemoryGB` 允许用户在 CRD 里省略——operator 在 reconcile 时按
> `DeviceProfile.SliceProfiles`（node annotation 提供）解析 `Profile` 字符串并回填，避免用户
> 手填占比出错。`Validate()` 仅在用户显式填写时校验 `0<computeFraction<=1`、`memoryGb>0`。

#### 1.1.2 厂商映射（切分方式 → 厂商/资源名）

| 切分 | 厂商 | 物理设备 | 切分规格 | K8s 扩展资源名（切分） | 整卡资源名 |
| --- | --- | --- | --- | --- | --- |
| MIG | NVIDIA | A100 / H100 / A800 | `1g.5gb` `1g.10gb` `2g.10gb` `2g.20gb` `3g.20gb` `3g.40gb` `4g.20gb` `7g.80gb` | `nvidia.com/mig-1g.5gb` 等 | `nvidia.com/gpu` |
| vGPU | NVIDIA GRID | V 系列/T 系列 | 自定义 profile | `nvidia.com/vgpu-{profile}`（由 vGPU manager 注册） | `nvidia.com/gpu` |
| MPS | NVIDIA | 任意 | 无硬切分（进程共享） | 仍 `nvidia.com/gpu`，靠 `NVIDIA_MPS_PIPE_DIRECTORY` + 调度注解 | `nvidia.com/gpu` |
| vNPU | 华为昇腾 | 910B / 910C | `vNPU-1u` … `vNPU-7u`（按 AI Core 切） | `huawei.com/vNPU-{n}u`（asys 注册） | `huawei.com/Ascend910` |
| vMLU | 寒武纪 | MLU370/590 | `vMLU-1c`…`vMLU-8c` | `cambricon.com/vMLU-{n}c`（cnmon 注册） | `cambricon.com/mlu` |
| 整卡 | 三家 | 任意 | `full` | 即整卡资源名 | 同上 |

**解析规则**（`DeviceProfile.SliceProfiles` 驱动，operator 实现 `ParseSlice(profile)`）：
- `whole` → `ComputeFraction=1.0, MemoryGB=TotalMemoryGB, ResourceName=整卡资源名`。
- `mig` → 在 `SliceProfiles` 中查 `spec==profile`，取 `computeFraction/memoryGb`；`ResourceName="nvidia.com/mig-"+profile`。
- `vgpu` → 厂商 vGPU manager 注册的扩展资源名；`profile` 直接拼到前缀后。
- `mps` → `ResourceName=整卡资源名`（MPS 不产生新资源名），仅打调度注解 `traininfer.io/mps=true` 并设置容器 env。

#### 1.1.3 资源名映射表（vendor → K8s 扩展资源名）

这是 2.2 节"多厂商支持矩阵"的数据源，建议以 **Helm values** 声明、operator/console 共用：

```yaml
# deploy/helm/traininfer/values.yaml 新增
device:
  vendors:
    nvidia:
      wholeResource: nvidia.com/gpu
      migResourcePrefix: nvidia.com/mig-       # 拼 spec，如 mig-2g.10gb
      vgpuResourcePrefix: nvidia.com/vgpu-
      memoryQuery: "dcgmi diag"                # 或 nvidia-smi
      topoTool: "nvidia-smi topo -m"
    ascend:
      wholeResource: huawei.com/Ascend910
      vgpuResourcePrefix: huawei.com/vNPU-
      memoryQuery: "npu-smi info"
      topoTool: "npu-smi info -t topo"
    cambricon:
      wholeResource: cambricon.com/mlu
      vgpuResourcePrefix: cambricon.com/vMLU-
      memoryQuery: "cnmon -d 0 --query"
      topoTool: "cnmon --query topo"
```

operator 端对应 Go（`operator/api/v1/devices.go` 新增）：

```go
// Vendor 设备厂商。
type Vendor string
const (
    VendorNVIDIA    Vendor = "nvidia"
    VendorAscend    Vendor = "ascend"
    VendorCambricon Vendor = "cambricon"
)

// VendorResourceMap 厂商→资源名映射（由 Helm values 注入 / 内置默认）。
type VendorResourceMap struct {
    Whole          string
    MigPrefix      string
    VGpuPrefix     string
    MemoryQuery    string
    TopoTool       string
}

// ResolveResourceName 把 DeviceSlice 解析成最终 K8s 扩展资源名与数量。
func (m VendorResourceMap) ResolveResourceName(s DeviceSlice) (string, int)
```

> 与现状 `DEVICE` 字典（`distributed_training.py:10`）的关系：Python 侧 `DEVICE` 退化为
> **NVIDIA/Ascend 整卡默认**，新增 `VENDOR_RESOURCES` 字典由 Helm `device.vendors` 渲染进
> ConfigMap `traininfer-device-vendors`，operator 与 console 都读它（见 2.3）。

#### 1.1.4 决策矩阵（模型大小 / 显存需求 / 隔离要求 → 切分方式）

| 场景 | 模型/显存 | 隔离要求 | 推理时延敏感 | 推荐切分 | 理由 |
| --- | --- | --- | --- | --- | --- |
| 单卡可装下、需强隔离、多租户 | ≤ 单卡 50% 显存 | 硬隔离（内存/算力/IO 全隔离） | 高（TTFT SLA） | **MIG** `1g.5gb`/`2g.10gb` | 硬件隔离，互不影响，SLA 最稳；A100/H100 才支持 |
| 小模型、高密度推理、成本优先 | ≤ 10GB | 软隔离可接受 | 中 | **vGPU**（GRID）或 **MPS** | vGPU 有内存硬隔离但无算力硬隔离；MPS 最便宜但无隔离 |
| 训练大模型 TP/PP 组 | 需整卡带宽（NVLink） | 同组内硬隔离 | 中 | **整卡 whole** | MIG 实例间走 NVLink 但片内带宽受限；训练要满血 |
| 昇腾推理多副本 | ≤ 单卡 1/2 | 硬隔离 | 高 | **vNPU** `1u`/`2u` | 910B 支持 vNPU 按 AI Core 切分 |
| 昇腾训练 | 大模型 | 整卡 HCCS 带宽 | 中 | **整卡 whole** | HCCS 互联要整卡 |
| 寒武纪推理 | ≤ 单卡 1/2 | 软隔离 | 中 | **vMLU** `1c`/`2c` | MLU370 vMLU 切分 |
| 共享卡上"推理+训练"共跑（1.2 节） | 推理小+训练大 | 推理需保 SLA | 高 | **MIG 推理片 + 整卡剩余给训练** | 见 1.2，推理片用 MIG 硬隔离保 TTFT |

**默认策略**（operator 在 `slices` 缺省、只给 `gpusPerNode` 时）：`whole`。
当 `sharingMode=shared` 且设备 `migCapable` 且推理 `minMemoryGB < 单卡 50%` 时，operator 自动
建议 MIG 推理片（写入 `InferenceService.status.suggestedSlice`，供 console 展示）。

### 1.2 潮汐场景下的切分策略

#### 1.2.1 两种模式

- **独占模式（`sharingMode=exclusive`，当前默认，零变化）**
  - 整卡交接：`scale-down` = 逐批摘流→终止推理 Pod→观察整卡回收→开放 Silver。
  - `gpusPerReplica` 个整卡随副本走。
- **共享模式（`sharingMode=shared`，新增）**
  - 同一张物理卡切出 **推理片** + **训练片**。
  - 潮汐不再交接整卡，而是 **resize 切分比例**：
    - 推理负载 < `lowWatermark` → 推理片缩小（如 MIG `2g.10gb`→`1g.5gb`），训练片扩大。
    - 推理负载 > `highWatermark` 或 TTFT 临近 → 推理片扩大，训练片缩小（必要时训练 checkpoint 后让出）。
  - **关键**：MIG 实例不能在线 resize（MIG 是静态切分，改规格要 reset GPU）。因此共享模式
    的"resize"实际分两档实现：
    1. **片数量微调**（MIG 允许在卡上增删 MIG 实例）：`2g.10gb×2` ↔ `1g.5gb×4`，
       通过创建/销毁 MIG 实例实现，无需 reset 卡。
    2. **片规格跳变**（如 `3g.20gb`→`7g.80gb` 跨档）：需对该卡 reset + 重建 MIG，
       退化为一次"卡级交接"（仍走 checkpoint→release→recover，但只重置单卡，影响面小）。
  - **MPS/vGPU 共享模式**：可在线调整 `NVIDIA_MPS_ACTIVE_THREAD_PERCENTAGE`（MPS）或
    vGPU 的 `--memory-capacity`（部分 profile 支持），真正"软 resize"，无需重建 Pod。

#### 1.2.2 切换触发（与现有水位机一致）

复用 `Controller.Evaluate` 的高/低水位判定，只是**动作语义**从"副本数"换成"切片占比"：

| 信号 | 独占模式动作（现状） | 共享模式动作（新增） |
| --- | --- | --- |
| 高水位/TTFT 警戒 | `scale-up` +N 整卡副本 / 抢占 Silver 整卡 | `enlarge-inference-slice`：推理片规格上跳（MIG 增实例或升档），训练片对应缩小；必要时 checkpoint 训练 |
| 低水位完整窗口 | `scale-down` -1 整卡副本 | `shrink-inference-slice`：推理片规格下跳（MIG 减实例），训练片扩大 |
| 监控缺失/人工冻结 | `freeze` 冻结整池 | `freeze` 冻结该 pool 的**切片变更**（训练片不再扩大，推理片保持） |

#### 1.2.3 与潮汐状态机的关系

现状交接阶段（`tidal.go:98-104`）：
```
prepare → scale-inference → training-checkpoint → training-release → inference-recovery
```

**共享模式新增一条阶段序列**（`DirectionToInferenceSlice` / `DirectionToTrainingSlice`）：
```
prepare → resize-inference-slice → (training-checkpoint 仅当跨档需 reset) → release-slice-budget → verify-slice
```
- `resize-inference-slice`：调用 MIG manager（`nvidia-smi mig -cgi <id>` / `-lgi`）或
  vGPU 接口调整实例；MPS 调 thread percentage。
- `release-slice-budget`：不是"等整卡回收"，而是"等训练片重新分配到位"（读 DCGM/DCGM 利用率）。
- `verify-slice`：压测推理片新规格下的 TTFT/RPS，确认 SLA 仍达标（复用 `benchmark.py`）。

`Decision` 结构新增切片字段（见 1.3 / 4），`DirectionPhases(direction)` 增加两个共享方向。

### 1.3 CRD 扩展

#### TrainInferJob（`types.go` `JobSpec` + CRD）

`Resources` 新增可选 `resourceSpec`（与既有 `gpusPerNode/gpuClass` 并存）：

```go
// types.go 内 Resources 增加：
type Resources struct {
    Nodes             int    `json:"nodes"`
    GPUsPerNode       int    `json:"gpusPerNode"`          // 保留：slices 缺省时的整卡数
    GPUClass          string `json:"gpuClass"`
    CPU               string `json:"cpu"`
    Memory            string `json:"memory"`
    PinnedMemoryBytes int64  `json:"pinnedMemoryBytes,omitempty"`
    ScratchBytes      int64  `json:"scratchBytes,omitempty"`
    ResourceSpec      *ResourceSpec `json:"resourceSpec,omitempty"` // 新增：细粒度切片
}
```

CRD（`deploy/crd/traininferjobs.yaml` 与 helm 副本）`spec.resources` 下新增：

```yaml
resourceSpec:
  type: object
  properties:
    slices:
      type: array
      maxItems: 16
      items:
        type: object
        required: [mode, profile, quantity]
        properties:
          physicalDeviceId: { type: string, pattern: "^\\d{1,2}$" }
          mode: { type: string, enum: [whole, mig, vgpu, mps] }
          profile: { type: string, minLength: 1, maxLength: 32 }
          quantity: { type: integer, minimum: 1, maximum: 16 }
          computeFraction: { type: number, minimum: 0, maximum: 1 }
          memoryGb: { type: integer, minimum: 0 }
        # 同一 slice 内 mode=mig 时 profile 必须在设备支持集合内（operator 校验，非 CRD 硬约束）
```

`Validate()` 新增规则：
- `resourceSpec` 存在时，`mode=mig` 要求 `gpuClass` 对应的 `DeviceProfile.migCapable=true`；
- `mode=mps` 不允许 `physicalDeviceId` 与同作业其他 mps slice 冲突；
- `slices` 总量（`Σ quantity × computeFraction`）不超过 `gpusPerNode × 1.0`。

#### InferenceService（`types.go` `InferenceServiceSpec`）

```go
type InferenceServiceSpec struct {
    ModelRef            ModelRef        `json:"modelRef"`
    EngineMatrixRef     EngineMatrixRef `json:"engineMatrixRef"`
    GPUClass            string          `json:"gpuClass"`
    MinReadyReplicas    int             `json:"minReadyReplicas"`
    MaxReplicas         int             `json:"maxReplicas"`
    RPSPerReplica       float64         `json:"rpsPerReplica,omitempty"`
    TTFTLimitMS         int             `json:"ttftLimitMs,omitempty"`
    DrainBudgetSeconds  int             `json:"drainBudgetSeconds,omitempty"`
    WarmupBudgetSeconds int             `json:"warmupBudgetSeconds,omitempty"`
    Migratable          *bool           `json:"migratable,omitempty"`
    ResourceSpec        *ResourceSpec   `json:"resourceSpec,omitempty"` // 新增：每副本切片
}
```
`status` 新增：
```go
type InferenceServiceStatus struct {
    ReadyReplicas     int         `json:"readyReplicas"`
    ServingRevision   string      `json:"servingRevision"`
    AvailableCapacity float64     `json:"availableCapacity"`
    SuggestedSlice    *DeviceSlice `json:"suggestedSlice,omitempty"` // 共享模式下 operator 建议的推理片
    Conditions        []Condition `json:"conditions,omitempty"`
}
```

#### TidalPolicy（`types.go` `TidalPolicySpec`）

```go
type TidalPolicySpec struct {
    InferenceServiceRef string     `json:"inferenceServiceRef"`
    SilverQueueRef      string     `json:"silverQueueRef"`
    GPUsPerReplica      int        `json:"gpusPerReplica,omitempty"`
    ResidentReplicas    int        `json:"residentReplicas,omitempty"`
    LowWatermark        float64    `json:"lowWatermark,omitempty"`
    HighWatermark       float64    `json:"highWatermark,omitempty"`
    LowWindowSeconds    int        `json:"lowWindowSeconds,omitempty"`
    CooldownSeconds     int        `json:"cooldownSeconds,omitempty"`
    RestoreBudgetS      int        `json:"restoreBudgetSeconds,omitempty"`
    MinReadyReplicas    int        `json:"minReadyReplicas,omitempty"`
    ManualFreeze        bool       `json:"manualFreeze,omitempty"`
    OfflinePreempt      *bool      `json:"offlinePreemptEnabled,omitempty"`
    // ---- 新增 ----
    SharingMode         SharingMode `json:"sharingMode,omitempty"`        // exclusive(默认) | shared
    SlicePolicy         *SlicePolicy `json:"slicePolicy,omitempty"`
}

type SharingMode string
const (
    SharingExclusive SharingMode = "exclusive"
    SharingShared    SharingMode = "shared"
)

// SlicePolicy 共享模式下的切片调整策略。
type SlicePolicy struct {
    InferenceSlice  DeviceSlice  `json:"inferenceSlice"`   // 推理片基准规格（如 mig 2g.10gb ×1）
    TrainingSlice   DeviceSlice  `json:"trainingSlice"`    // 训练片基准规格
    MinInference    DeviceSlice  `json:"minInference"`     // 推理片下限（保底 SLA）
    MaxInference    DeviceSlice  `json:"maxInference"`     // 推理片上限
    StepProfile     []string     `json:"stepProfile,omitempty"` // 允许的 MIG 档位序列，如 ["1g.5gb","2g.10gb","3g.20gb"]
    ResizeBudgetS   int          `json:"resizeBudgetSeconds,omitempty"` // 单次 resize 预算
    AllowCardReset  *bool        `json:"allowCardReset,omitempty"`      // 跨档是否允许 reset 整卡
}
```

CRD `tidalpolicies.yaml` 新增（保持既有 required 不变）：
```yaml
sharingMode: { type: string, enum: [exclusive, shared], default: exclusive }
slicePolicy:
  type: object
  required: [inferenceSlice, trainingSlice]
  properties:
    inferenceSlice: { $ref: 同 deviceSlice schema }
    trainingSlice:  { $ref: 同 deviceSlice schema }
    minInference:   { $ref: ... }
    maxInference:   { $ref: ... }
    stepProfile: { type: array, items: { type: string } }
    resizeBudgetSeconds: { type: integer, minimum: 1 }
    allowCardReset: { type: boolean, default: false }
```
`Validate()` 新增：`sharingMode=shared` 时 `slicePolicy` 必填且
`minInference ≤ inferenceSlice ≤ maxInference`（按 `computeFraction` 比较）。

---

## 2. 异构设备纳管

### 2.1 设备抽象层

#### 2.1.1 `DeviceProfile` 结构（见 1.1.1 已定义）

完整字段（含 3.1 拓扑所需）：
```go
type DeviceProfile struct {
    Vendor        string            `json:"vendor"`        // nvidia | ascend | cambricon
    Model         string            `json:"model"`
    TotalMemoryGB int               `json:"totalMemoryGb"`
    MemoryUnit    string            `json:"memoryUnit,omitempty"`
    ComputeUnits  int               `json:"computeUnits,omitempty"`
    Interconnect  string            `json:"interconnect"`  // nvlink | hccs | pcie
    MigCapable    bool              `json:"migCapable"`
    VgguCapable   bool              `json:"vgpuCapable"`
    SliceProfiles []MigSliceProfile `json:"sliceProfiles,omitempty"`
    Topology      *TopologyGraph    `json:"topology,omitempty"` // 3.1 节，节点内互联
}
```

#### 2.1.2 设备发现：node label/annotation schema

**标准 label schema**（设备池发现，向后兼容现有 `traininfer.io/accelerator`）：

| label / annotation | 类型 | 含义 | 示例 |
| --- | --- | --- | --- |
| `traininfer.io/accelerator` | label（现有，保留） | 设备池 = 厂商型号组 | `a100` / `ascend-910b` / `mlu370` |
| `traininfer.io/vendor` | label（新增） | 厂商 | `nvidia` / `ascend` / `cambricon` |
| `traininfer.io/accelerator-model` | label（现有，`server.py:1989` 已读） | 具体型号 | `A100-SXM4-80GB` |
| `traininfer.io/device-count` | annotation（新增） | 节点内设备数 | `"8"` |
| `traininfer.io/mig-capable` | annotation（新增） | `true/false` | `"true"` |
| `traininfer.io/vgpu-capable` | annotation（新增） | `true/false` | `"true"` |
| `traininfer.io/slice-profiles` | annotation（新增，JSON） | 可切规格列表 | `"[{spec:1g.5gb,cf:0.125,mem:5,max:7},...]"` |
| `traininfer.io/topology` | annotation（新增，JSON） | 节点内互联拓扑（3.1） | 见 3.1 |
| `traininfer.io/resource-whole` | annotation（新增） | 整卡扩展资源名 | `nvidia.com/gpu` |

**发现流程**（operator 新增 `internal/devices/discover.go`）：
1. List nodes，按 `traininfer.io/vendor` 分组。
2. 读 `traininfer.io/slice-profiles` + `traininfer.io/topology` annotation 构建 `DeviceProfile`。
3. 若 annotation 缺失 → 退化为"仅整卡、无拓扑"（3.3 降级），`migCapable=false`。
4. 写入 `Node` 的 `status`/`ConfigMap traininfer-device-inventory`（key=节点名，value=`DeviceProfile` JSON），供 console 与 scheduler 读取。

> 拓扑/切片注解的**生产**由节点侧 DaemonSet（`traininfer-device-daemon`）完成：运行
> `nvidia-smi topo -m` / `npu-smi info -t topo`，解析后写回 annotation。DaemonSet 不在本次
> operator 改动内，但其注解 schema 由本设计定义，operator/console 只消费。

#### 2.1.3 资源名映射表

见 1.1.3（`VendorResourceMap` + Helm `device.vendors`）。Python 侧对应
`console/device.py`（新增）：
```python
VENDOR_RESOURCES = {  # 由 ConfigMap traininfer-device-vendors 加载，默认值兜底
    "nvidia":    {"whole": "nvidia.com/gpu", "migPrefix": "nvidia.com/mig-", "vgpuPrefix": "nvidia.com/vgpu-"},
    "ascend":    {"whole": "huawei.com/Ascend910", "vgpuPrefix": "huawei.com/vNPU-"},
    "cambricon": {"whole": "cambricon.com/mlu", "vgpuPrefix": "cambricon.com/vMLU-"},
}
def resolve_resource(vendor: str, mode: str, profile: str) -> str: ...
```

### 2.2 多厂商支持矩阵

| 厂商 | 整卡资源名 | 切分资源名 | 显存查询 | 拓扑 API | 切分能力 |
| --- | --- | --- | --- | --- | --- |
| NVIDIA | `nvidia.com/gpu` | `nvidia.com/mig-1g.5gb` 等 / `nvidia.com/vgpu-{p}` | `nvidia-smi` / DCGM | `nvidia-smi topo -m`（NVLink） | MIG(A100/H100) + vGPU + MPS |
| 华为昇腾 | `huawei.com/Ascend910` | `huawei.com/vNPU-{n}u` | `npu-smi info` | `npu-smi info -t topo`（HCCS） | vNPU + 整卡 |
| 寒武纪 | `cambricon.com/mlu` | `cambricon.com/vMLU-{n}c` | `cnmon --query` | `cnmon --query topo`（PCIe） | vMLU + 整卡 |

> 注：现有 `DEVICE` 字典只覆盖 nvidia/ascend 整卡（`distributed_training.py:10`），
> 寒武纪与一切切分资源名均为本方案新增。

### 2.3 与现有代码的集成点

#### (a) `tidal.go` pool 选择逻辑适配多厂商

现状 `pool` 是 `traininfer.io/accelerator` 的值（厂商型号组字符串），`freeze.go` 把它当
ConfigMap key。适配：
- **pool 字符串保持不变**（仍是"哪类卡"），但 `EvalContext` 增加 `Vendor` 字段与
  `PoolProfile *DeviceProfile`，让决策能感知"这个池是 nvidia-mig 还是 ascend-vNPU"。
- `pickPreempt` / `scaleTarget` 里所有"`GPUsPerReplica` 整卡"的算术，在共享模式下换成
  **切片算力占比**（`computeFraction`）算术：`need` 不再是"几整卡"，而是"推理片算力占比
  要扩到多少"。
- `affectedDevices`（`tidal.go:355`）从"replica-N"细化到"node/physicalDevice/slice"，
  共享模式下返回 `a100-node-3/dev2/mig-2g.10gb` 形式。

#### (b) `benchmark.py` 设备检测泛化

现状 `benchmark.py` 只压 HTTP 流，无设备感知；设备信息在 `server.py:1917-1991` 从 node
label 取。泛化：
- 新增 `console/device.py`：`detect_device(node_name, kube) -> DeviceProfile`，读
  `traininfer.io/*` annotation。
- `server.py` 压测流程（1913-1991）把硬编码的 `accelerator-model` 读取替换为
  `detect_device`，并把 `DeviceProfile` 写进 benchmark 记录（`record["deviceProfile"]`），
  让 `CapacityRecord.device` 从字符串升级为结构化（向后兼容：保留原 `device` 字符串 =
  `vendor/model`）。
- `CapacityRecord`（`console/capacity.py`）新增可选字段 `device_profile: dict`，
  `is_stale` 比较时把 `device_profile` 纳入"关键参数"（切分规格变了容量记录即失效）。

#### (c) Helm values 多厂商配置

见 1.1.3 `device.vendors`。operator Deployment（`templates/operator/deployment.yaml`）
挂载 `traininfer-device-vendors` ConfigMap；新增模板
`templates/operator/device-vendors-configmap.yaml`：
```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "traininfer.fullname" . }}-device-vendors
  namespace: {{ .Release.Namespace }}
data:
  vendors.json: |-
{{ toYaml .Values.device.vendors | indent 4 }}
```
`values.yaml` 另加 `operator.env.vendorsConfigMap: "traininfer-device-vendors"`。

#### (d) `distributed_training.py` 资源名泛化

`DEVICE` 字典（line 10）扩展为读 `VENDOR_RESOURCES`；`build()`（line 23）里
`resource = self.ascend_resource if device=="ascend-910b" else DEVICE[device]` 改为
`resource = resolve_resource(vendor_of(device), mode, profile)`，并支持
`job.spec.resources.resourceSpec.slices` 生成多资源名 requests/limits。

---

## 3. 互联拓扑感知

### 3.1 拓扑数据模型

#### 3.1.1 `TopologyGraph`（Go，`operator/api/v1/topology.go` 新增）

```go
// TopoLinkType 节点内互联类型。
type TopoLinkType string
const (
    LinkNVLink      TopoLinkType = "nvlink"      // 带宽 ~300-900 GB/s
    LinkHCCS        TopoLinkType = "hccs"        // 华为 HCCS ~ 数百 GB/s
    LinkPCIeSwitch  TopoLinkType = "pcie-switch" // 同 PCIe switch 下
    LinkPCIe        TopoLinkType = "pcie"        // 跨 PCIe root，~32-64 GB/s
    LinkInfinity    TopoLinkType = "infiniband"  // 跨节点（本表主要用于节点内）
)

// TopoNode 拓扑节点（一张物理卡 / NPU / MLU）。
type TopoNode struct {
    DeviceID  string `json:"deviceId"`   // "0".."7"
    Vendor    string `json:"vendor"`
    PCIRoot   string `json:"pciRoot,omitempty"` // PCIe 根复合体标识，防 I/O 干扰用
}

// TopoEdge 互联边。
type TopoEdge struct {
    From        string  `json:"from"`
    To          string  `json:"to"`
    LinkType    TopoLinkType `json:"linkType"`
    BandwidthGB float64 `json:"bandwidthGb"` // 单向 GB/s
}

// TopologyGraph 节点内互联拓扑。
type TopologyGraph struct {
    Nodes []TopoNode `json:"nodes"`
    Edges []TopoEdge `json:"edges"`
}

// DirectBandwidth 返回两设备直连带宽（无直连返回 0）。
func (g *TopologyGraph) DirectBandwidth(a, b string) (float64, TopoLinkType)
```

**来源与存储**：
- 来源：`nvidia-smi topo -m` / `npu-smi info -t topo` / `cnmon --query topo`，由节点
  DaemonSet 解析。
- 存储：Node annotation `traininfer.io/topology`（JSON = `TopologyGraph`）。

annotation 示例（8×A100，NVLink 全互联）：
```json
{"nodes":[{"deviceId":"0","vendor":"nvidia","pciRoot":"0000:17"},{"deviceId":"1","vendor":"nvidia","pciRoot":"0000:49"}],
 "edges":[{"from":"0","to":"1","linkType":"nvlink","bandwidthGb":300}, ...]}
```

### 3.2 拓扑感知的调度决策

#### (a) TP/PP 并行组内选卡

新增 `operator/internal/scheduler/topology.go`：
```go
// SelectTPGroup 在候选设备里选带宽最高的 TP 组（TP 通信量大，要直连高带宽）。
func SelectTPGroup(cands []string, topo *TopologyGraph, tp int) []string
// SelectPPChain PP 组对带宽要求低于 TP，但避免跨 PCIe root。
func SelectPPChain(cands []string, topo *TopologyGraph, pp int) []string
```
规则：
- **TP 组**：贪心选 `DirectBandwidth ≥ 100GB/s`（NVLink/HCCS）的连通子图，优先
  全 NVLink 的 `tp` 张卡；若不足，退回同 `pciRoot` 的 PCIe-switch 组。
- **PP 组**：允许跨 PCIe switch（带宽要求低），但**禁止跨 PCIe 根复合体**
  （`pciRoot` 不同）用于高频同步场景。
- 输出写回 `Parallelism.RankMapping`（`types.go:76`），让 rank→device 映射拓扑最优。

#### (b) 推理与训练共卡：防 PCIe I/O 干扰

共享模式下，若推理片与训练片落在**同一物理卡**或**同一 PCIe root**：
- 校验 `topo.Nodes[推理.deviceID].PCIRoot != topo.Nodes[训练.deviceID].PCIRoot`，
  否则降级（推理/训练分到不同 pciRoot 的卡）或在 `SlicePolicy` 标记
  `allowSharedPciRoot=false`（默认 false，拒绝同 root 共卡）。
- 该检查在 operator reconcile `shared` 模式时执行，违反则 `InferenceService` 进入
  `Condition{Type:"SliceConflict"}` 并拒绝 resize。

#### (c) 拓扑信息进入潮汐决策（`EvalContext` 增加 `topologyHint`）

`tidal.go` `EvalContext` 新增：
```go
type EvalContext struct {
    // ... 既有字段 ...
    Vendor          string         `json:"vendor,omitempty"`
    PoolProfile     *DeviceProfile `json:"poolProfile,omitempty"`
    TopologyHint    *TopologyHint  `json:"topologyHint,omitempty"` // 新增
}

// TopologyHint 单次决策相关的拓扑快照（决策器只读，不持有全图）。
type TopologyHint struct {
    CandidateDevices []string        `json:"candidateDevices"` // 当前 pool 内可用物理设备
    BestTPGroup      []string        `json:"bestTpGroup,omitempty"`
    MinBandwidthGB   float64         `json:"minBandwidthGb"`   // 候选组最低直连带宽
    TopologyOK       bool            `json:"topologyOk"`       // false=无拓扑信息（降级）
}
```
- `Controller.Evaluate` 共享模式下，扩容/缩容推理片时读 `TopologyHint.BestTPGroup`
  决定"把推理片扩到哪几张卡"（优先高带宽直连的卡，避免把推理片摊到 PCIe 边缘卡）。
- `newRecord`（`tidal.go:304`）的 `triggerMetrics` 增加 `minBandwidthGb`，
  `affectedDevices` 用拓扑感知的设备 ID。

### 3.3 降级策略

| 情形 | 降级行为 |
| --- | --- |
| `traininfer.io/topology` annotation 缺失 | `TopologyHint.TopologyOK=false`；选卡退化为**节点内设备编号顺序**（`0,1,2,...`），`minBandwidthGb=0`，日志 warn。功能可用，只是无拓扑优化 |
| 拓扑部分损坏（边缺失） | 仅用可用边；连通性判断保守（缺失边视为 PCIe），不报错 |
| 异构混布（同节点 nvidia + ascend） | **不同厂商卡不互联**：拓扑图按 vendor 分片，跨 vendor 的 `DirectBandwidth=0`；TP/PP 组只在**同 vendor** 候选内选卡；共卡校验自动满足（不同 vendor 必然不同卡） |
| 设备不支持切分（`migCapable=false` 但 `sharingMode=shared`） | operator 拒绝 `shared`，强制回 `exclusive`，写 `TidalPolicy.status.condition{Type:"SharingUnsupported"}` |
| 显存查询失败 | `TotalMemoryGB` 用型号默认表兜底（`DeviceProfile` 内置 A100-80GB 等默认值），标记 `profileStale=true` |

---

## 4. 实现拆解（按文件）

### 4.1 `operator/api/v1/`

**`types.go` 修改：**
- 新增类型：`SplitMode`、`DeviceProfile`、`MigSliceProfile`、`DeviceSlice`、`ResourceSpec`、`SharingMode`、`SlicePolicy`（见 1.1.1 / 1.3）。
- `Resources` 加 `ResourceSpec *ResourceSpec`（omitempty）。
- `InferenceServiceSpec` 加 `ResourceSpec *ResourceSpec`；`InferenceServiceStatus` 加 `SuggestedSlice *DeviceSlice`。
- `TidalPolicySpec` 加 `SharingMode SharingMode`、`SlicePolicy *SlicePolicy`。
- `Validate()` 新增：slice 合法性、`sharingMode=shared` 需 `slicePolicy`、`mode=mig` 需 `migCapable`。
- `Defaults()`（`TidalPolicySpec`）：`SharingMode` 缺省补 `exclusive`。

**`devices.go`（新增）：**
- `Vendor`、`VendorResourceMap`、`ParseSlice(profile, profile) (ComputeFraction, MemoryGB, error)`、`(VendorResourceMap).ResolveResourceName(DeviceSlice) (string, int)`、内置 `DefaultVendorMap()`。

**`topology.go`（新增）：**
- `TopoLinkType`、`TopoNode`、`TopoEdge`、`TopologyGraph`、`TopologyHint`、`(TopologyGraph).DirectBandwidth(a,b)`。

### 4.2 `operator/internal/tidal/`

**`tidal.go` 修改：**
- 新增 action 常量：`ActionEnlargeSlice = "enlarge-slice"`、`ActionShrinkSlice = "shrink-slice"`。
- 新增共享方向：`DirectionToInferenceSlice`、`DirectionToTrainingSlice`；`DirectionPhases` 增加对应序列（`prepare → resize-inference-slice → [training-checkpoint] → release-slice-budget → verify-slice`）。
- `EvalContext` 加 `Vendor`、`PoolProfile`、`TopologyHint`（见 3.2c）。
- `Decision` 加切片字段：
  ```go
  type Decision struct {
      // ... 既有 ...
      SliceAction  string       `json:"sliceAction,omitempty"`  // enlarge | shrink
      TargetSlice  *DeviceSlice `json:"targetSlice,omitempty"`  // 目标推理片规格
      DeviceIDs    []string     `json:"deviceIds,omitempty"`    // 涉及物理设备（拓扑选卡）
      NeedCardReset bool        `json:"needCardReset,omitempty"`// 跨档 MIG reset
  }
  ```
- `Controller` 加字段 `SharingMode`、`SlicePolicy *SlicePolicy`；`New(...)` 增加对应参数（或新增 `NewShared`）。
- `Evaluate`：在既有 high/low 水位判定后，若 `SharingMode==shared`，把"副本数动作"改写成"切片动作"（`ActionEnlargeSlice`/`ActionShrinkSlice` + `TargetSlice`），复用 `TopologyHint.BestTPGroup` 选卡。
- `pickPreempt`：共享模式下，训练片缩小优先于抢占（先 resize 训练片，不够再 checkpoint 抢占）。
- `newRecord`：`triggerMetrics` 加 `minBandwidthGb`；`affectedDevices` 用拓扑设备 ID。

**`decision_record.go` 修改：**
- `DecisionRecord` 加 `SharingMode string`、`SliceDelta string`（如 `2g.10gb→1g.5gb`）便于追溯。

### 4.3 `operator/internal/scheduler/`

**`scheduler.go` 修改：**
- `GangSpec` 加 `Slices []v1.DeviceSlice`、`Topology *v1.TopologyGraph`。
- `BuildGang`：若 `job.Spec.Resources.ResourceSpec != nil` 则填充 `Slices`。
- `Admit`：`FreeGPUs < MinMembers` 的整卡检查，共享模式下改为"切片算力占比"检查（队列按 `computeFraction` 记账）。

**`topology.go`（新增）：**
- `SelectTPGroup(cands, topo, tp) []string`、`SelectPPChain(cands, topo, pp) []string`、`CheckSharedPciRoot(inf, trn *DeviceSlice, topo) error`。

### 4.4 `operator/internal/devices/`（新增包）

- `discover.go`：`Discover(node corev1.Node) *v1.DeviceProfile`（读 annotation）、`WriteInventory(nodes) (map[string]*v1.DeviceProfile, error)`。
- `parse.go`：解析 `traininfer.io/slice-profiles`、`traininfer.io/topology` JSON。

### 4.5 `operator/cmd/tidal-decision/`

**`main.go` 修改：**
- `request.Policy` 加 `SharingMode`、`SlicePolicy`。
- 新增 flag：`--sharing-mode`、`--slice-policy-file`（或直接读 TidalPolicy CRD）。
- `scaleDeployment` 旁新增 `resizeSlice(...)`：共享模式下不 scale 副本，而是调 MIG/vGPU 接口（经 `HandoffExecutor`）调整切片。

**`handoff.go` 修改：**
- 共享模式新阶段 `resize-inference-slice` / `release-slice-budget` / `verify-slice` 的 `Phase.Run` 实现。

### 4.6 `deploy/crd/` 与 `deploy/helm/traininfer/crds/`（两份同步改）

- `traininferjobs.yaml`：`spec.resources` 加 `resourceSpec.slices`（见 1.3）。
- `inferenceservices.yaml`：`spec` 加 `resourceSpec`；`status` 加 `suggestedSlice`。
- `tidalpolicies.yaml`：`spec` 加 `sharingMode`、`slicePolicy`。
- 三处 `$ref` 公共 `deviceSlice` schema 提到 `x-kubernetes-...`（CRD 不支持 $ref 跨文件，需内联到各 CRD 或抽 `x-kubernetes-preserve-unknown-fields` 下的 object 定义）。

### 4.7 `deploy/helm/traininfer/values.yaml`

```yaml
device:
  vendors:
    nvidia:    { wholeResource: nvidia.com/gpu, migResourcePrefix: nvidia.com/mig-, vgpuResourcePrefix: nvidia.com/vgpu-, memoryQuery: dcgmi, topoTool: "nvidia-smi topo -m" }
    ascend:    { wholeResource: huawei.com/Ascend910, vgpuResourcePrefix: huawei.com/vNPU-, memoryQuery: "npu-smi info", topoTool: "npu-smi info -t topo" }
    cambricon: { wholeResource: cambricon.com/mlu, vgpuResourcePrefix: cambricon.com/vMLU-, memoryQuery: cnmon, topoTool: "cnmon --query topo" }
  daemon:
    enabled: false        # 节点拓扑/切片 DaemonSet（生产另起 chart 段）
operator:
  env:
    vendorsConfigMap: traininfer-device-vendors
```

### 4.8 `console/`

**`device.py`（新增）：**
- `VENDOR_RESOURCES`（兜底，与 Helm 一致）、`detect_device(node, kube) -> dict`、`resolve_resource(vendor, mode, profile) -> str`、`parse_slice_profiles(json) -> list`。

**`server.py` 修改：**
- `verl_manifest`（line 534）/ `model_service.deployment`：`trainer["resources"][key]["nvidia.com/gpu"]`（line 581）改为 `resolve_resource(vendor, mode, profile)`，支持 `data["slices"]`。
- 压测流程（1913-1991）：`accelerator-model` 读取（line 1989）改为 `detect_device`，记录 `deviceProfile`。
- 新增 endpoint：`GET /api/devices`（列 pool + 每 pool 的 `DeviceProfile`/拓扑，供前端选卡）、`POST /api/devices/slices/validate`（前端选切片后校验）。

**`capacity.py` 修改：**
- `CapacityRecord` 加 `device_profile: dict`；`is_stale` 把 `device_profile`（尤其切分规格）纳入比较。

**`benchmark.py`：** 逻辑基本不变（压 HTTP 流）；设备画像由 `server.py` 注入记录，benchmark 不直接探设备（保持其纯 HTTP 职责）。

**`static/console.js` + 设备选择 UI：**
- 设备池选择下拉（现有 `pool`）旁新增"切分方式"（whole/mig/vgpu/mps）+"规格"（按 `slice-profiles` 动态生成）+"数量"。
- 共享模式开关：选 `shared` 时显示 `inferenceSlice`/`trainingSlice` 编辑 + `minInference`/`maxInference` 滑条。
- 拓扑小图：读 `GET /api/devices` 返回的 `TopologyGraph`，展示 NVLink/HCCS/PCIe 连线，选 TP 组时高亮高带宽边。

### 4.9 测试方案

| 层 | 文件 | 用例 |
| --- | --- | --- |
| Go 单测 | `operator/api/v1/types_test.go`（扩） | `ParseSlice` 各厂商/规格；`ResolveResourceName`；`Validate` 的 shared/slice 规则；`TopologyGraph.DirectBandwidth`（直连/跨 PCIe/跨厂商=0） |
| Go 单测 | `operator/internal/tidal/tidal_test.go`（扩） | 共享模式 `Evaluate` 高水位→`enlarge-slice`、低水位→`shrink-slice`；`TopologyHint` 选卡；`NeedCardReset` 跨档判定；冷却窗口对 resize 的抑制 |
| Go 单测 | `operator/internal/scheduler/topology_test.go`（新） | `SelectTPGroup` 优先 NVLink、退化 PCIe 顺序；`CheckSharedPciRoot` 拒绝同 root；异构混布跨 vendor 不互联 |
| 契约 | `tests/contract/test_schemas.py`（扩） | 新 CRD 字段（slices/sharingMode/slicePolicy）通过 JSON Schema；存量对象（无新字段）仍通过（向后兼容） |
| 契约 | `tests/contract/test_deploy_manifests.py`（扩） | `deploy/crd/` 与 `helm/crds/` 两份 CRD 一致；新 ConfigMap 模板渲染 `device.vendors` |
| E2E | `tests/e2e/test_cluster_console.py`（扩） | 多厂商 `GET /api/devices`；选 mig 切片创建 InferenceService 成功；共享模式 TidalPolicy 校验 |
| E2E | `tests/e2e/test_decisions.py`（扩） | 回放共享模式 EvalContext→Decision 含 `TargetSlice`/`DeviceIDs`；独占模式回放行为零变化（回归守护） |
| 单元 | `tests/unit/test_distributed_training.py`（扩） | `resolve_resource` 生成 nvidia/ascend/cambricon 的整卡与切分资源名；slices 生成多资源名 requests |
| 降级 | 新增 `tests/e2e/test_topology_fallback.py` | topology annotation 缺失→设备编号顺序分配；异构混布→跨 vendor 带宽 0 |

**回归守护**：所有独占模式（`sharingMode=exclusive`，默认）的既有 E2E/单测必须零改动通过——这是"向后兼容"的硬验收。

---

## 5. 落地顺序建议

1. **阶段 0（纯增量，零行为变化）**：`api/v1` 新类型 + CRD schema 新增可选字段 + Helm `device.vendors` + `console/device.py` + `GET /api/devices`。跑全量既有测试守护。
2. **阶段 1（整卡多厂商）**：`devices/discover.go` + `distributed_training.py` 资源名泛化 + scheduler 适配。验收：ascend/cambricon 整卡作业可调度。
3. **阶段 2（独占模式细粒度切分）**：MIG/vNPU/vMLU 切片进 `Resources.ResourceSpec`，`resolve_resource` 生成切分资源名。验收：mig-2g.10gb 推理服务可部署。
4. **阶段 3（拓扑感知选卡）**：`topology.go` + `EvalContext.TopologyHint` + 前端拓扑图。验收：TP 组落在 NVLink 直连卡。
5. **阶段 4（共享模式潮汐）**：`SlicePolicy` + 共享交接阶段 + `resizeSlice`。验收：潮汐 resize 推理片而非整卡交接，TTFT SLA 保持。
