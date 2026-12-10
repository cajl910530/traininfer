// InferenceNode 异构推理节点抽象：一个 vLLM 推理节点，无论底层是 NVIDIA/昇腾/海光。
// 节点自己声明"我是什么卡、能力如何、容量多少"，平台不探测硬件，只信注册信息 + 运行时探活。
package v1

import (
	"fmt"
	"strings"
	"time"
)

// NodeStatus 节点健康状态（探活维护）。
type NodeStatus string

const (
	NodeReady    NodeStatus = "ready"    // 探活通过，可路由
	NodeDegraded NodeStatus = "degraded" // 间歇失败，降权
	NodeDown     NodeStatus = "down"     // 连续失败，摘除
	NodeDraining NodeStatus = "draining" // 主动排水（潮汐让渡）
)

// Capability 节点能力（与 L1 DeviceProfile.Capability 对齐）。
// 借鉴 vllm-ascend HardwareProfile 的"能力画像"建模：路由层只消费能力位，
// 不感知具体设备型号字符串。
type Capability struct {
	FP8          bool   `json:"fp8"`
	FP16         bool   `json:"fp16"`
	BF16         bool   `json:"bf16"`
	ComputeLevel int    `json:"computeLevel"` // 1-10
	Interconnect string `json:"interconnect"` // pcie/nvlink/hccs

	// --- M1 扩展：架构画像 ---
	// Arch 硬件架构族 (sm90/sm100/davinci-v2/davinci-v1/...)
	Arch string `json:"arch,omitempty"`
	// MemoryGB 单卡显存 (GB)，用于判断模型能否装下
	MemoryGB int `json:"memoryGB,omitempty"`
	// Dtypes 支持的权重/激活精度集合 (fp8/fp16/bf16/w8a8/int8/int4/mxfp8)
	Dtypes []string `json:"dtypes,omitempty"`
	// Ops 算子能力位 (flash-attn/paged-attn/fused-moe/fp8-kv-cache/w8a8-kernel/...)
	Ops []string `json:"ops,omitempty"`
	// Engine 推理引擎及版本 (vllm-0.32/vllm-ascend-0.9/turbomind-...)
	Engine string `json:"engine,omitempty"`
}

// SupportsDtype 判断节点是否支持指定精度。
// 兼容旧数据：Dtypes 为空时回退到 FP8/FP16/BF16 布尔位。
func (c *Capability) SupportsDtype(dtype string) bool {
	if len(c.Dtypes) > 0 {
		for _, d := range c.Dtypes {
			if strings.EqualFold(d, dtype) {
				return true
			}
		}
		return false
	}
	switch strings.ToLower(dtype) {
	case "fp8":
		return c.FP8
	case "fp16":
		return c.FP16
	case "bf16":
		return c.BF16
	default:
		return false
	}
}

// SupportsOp 判断节点是否支持指定算子能力位。
func (c *Capability) SupportsOp(op string) bool {
	for _, o := range c.Ops {
		if strings.EqualFold(o, op) {
			return true
		}
	}
	return false
}

// InferenceNode 一个 vLLM 推理节点（无论底层什么卡）。
type InferenceNode struct {
	// ID 节点唯一标识
	ID string `json:"id"`
	// Endpoint vLLM OpenAI 兼容端点 (http://host:port)
	Endpoint string `json:"endpoint"`
	// Vendor 底层厂商 (nvidia/ascend/hygon/amd/...)
	Vendor string `json:"vendor"`
	// Model 卡型号 (RTX PRO 6000 / 910B / K100)
	Model string `json:"model"`
	// ServedModel vLLM 服务的模型名 (对应 /v1/models 的 id)
	ServedModel string `json:"servedModel"`
	// Capability 节点能力
	Capability Capability `json:"capability"`
	// Capacity 压测标定的容量 (rps, 来自 CapacityRecord)
	Capacity float64 `json:"capacity"`
	// Status 运行状态 (探活维护)
	Status NodeStatus `json:"status"`
	// LastProbe 最近探活时间
	LastProbe time.Time `json:"lastProbe"`
	// FailCount 连续失败次数 (failover 用)
	FailCount int `json:"failCount"`
	// SuccessCount 连续成功次数 (探活恢复用)
	SuccessCount int `json:"successCount"`
	// APIKey 节点认证密钥 (可选)
	APIKey string `json:"apiKey,omitempty"`
	// Metadata 节点级元数据 (镜像版本、部署方式等)
	Metadata map[string]string `json:"metadata,omitempty"`
}

// Validate 校验节点注册信息。
func (n *InferenceNode) Validate() error {
	if strings.TrimSpace(n.ID) == "" {
		return fmt.Errorf("id: required")
	}
	if strings.TrimSpace(n.Endpoint) == "" {
		return fmt.Errorf("endpoint: required")
	}
	// endpoint 必须是 http/https origin
	ep := n.Endpoint
	if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		return fmt.Errorf("endpoint: must start with http:// or https://")
	}
	if strings.TrimSpace(n.Vendor) == "" {
		return fmt.Errorf("vendor: required")
	}
	if strings.TrimSpace(n.ServedModel) == "" {
		return fmt.Errorf("servedModel: required")
	}
	if n.Capability.ComputeLevel < 0 || n.Capability.ComputeLevel > 10 {
		return fmt.Errorf("capability.computeLevel: must be in [0,10]")
	}
	if n.Capacity < 0 {
		return fmt.Errorf("capacity: must be >= 0")
	}
	return nil
}

// EffectiveWeight 返回路由权重：capacity × 状态因子。
// degraded 降权 0.3，down/draining 权重为 0（不参与路由）。
func (n *InferenceNode) EffectiveWeight() float64 {
	switch n.Status {
	case NodeReady:
		return n.Capacity
	case NodeDegraded:
		return n.Capacity * 0.3
	default:
		return 0
	}
}

// RouteRequest 一次路由决策的输入。
type RouteRequest struct {
	// Model 请求的模型名 (匹配节点.ServedModel)
	Model string `json:"model"`
	// RequireFP8 是否要求 FP8 (能力过滤, 兼容旧字段)
	RequireFP8 bool `json:"requireFP8,omitempty"`
	// SLA SLA 等级: "low-latency" | "throughput" | "default"
	SLA string `json:"sla,omitempty"`

	// --- M1 扩展：架构感知路由 ---
	// RequireDtype 要求节点支持的精度 (fp8/fp16/bf16/w8a8/int4)，空=不限制
	RequireDtype string `json:"requireDtype,omitempty"`
	// MinComputeLevel 最低算力等级 (1-10)，0=不限制
	MinComputeLevel int `json:"minComputeLevel,omitempty"`
	// PreferArch 架构偏好 (sm90/davinci-v2)，只影响排序不影响过滤
	PreferArch string `json:"preferArch,omitempty"`
	// RequireOps 要求的算子能力位 (如 flash-attn)，全部满足才入选
	RequireOps []string `json:"requireOps,omitempty"`
	// MinMemoryGB 最低单卡显存要求 (GB)，0=不限制
	MinMemoryGB int `json:"minMemoryGB,omitempty"`
}

// Validate 校验路由请求。
func (r *RouteRequest) Validate() error {
	if strings.TrimSpace(r.Model) == "" {
		return fmt.Errorf("model: required")
	}
	switch r.SLA {
	case "", "default", "low-latency", "throughput":
	default:
		return fmt.Errorf("sla: unknown %q", r.SLA)
	}
	if r.MinComputeLevel < 0 || r.MinComputeLevel > 10 {
		return fmt.Errorf("minComputeLevel: must be in [0,10]")
	}
	if r.MinMemoryGB < 0 {
		return fmt.Errorf("minMemoryGB: must be >= 0")
	}
	return nil
}

// RouteDecision 一次路由决策（可审计）。
type RouteDecision struct {
	RequestID   string            `json:"requestId"`
	SelectedID  string            `json:"selectedId"`
	Reason      string            `json:"reason"`
	Candidates  []string          `json:"candidates"`
	FilteredOut map[string]string `json:"filteredOut"`
	DecidedAt   time.Time         `json:"decidedAt"`
}
