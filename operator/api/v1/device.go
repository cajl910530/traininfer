// Package v1 中的异构设备抽象层与细粒度切分类型。
//
// DeviceSlice 描述一个物理设备的切分单元（整卡 / MIG / vGPU / MPS / vNPU / vMLU），
// DeviceProfile 描述设备型号能力，Topology 描述节点内设备互联拓扑，SlicePolicy 描述
// 潮汐策略在共享模式下的切分参数。字段与 CRD 的 YAML 清单（deploy/crd/）对齐，
// JSON tag 采用 camelCase，均 omitempty 以保证与既有 CR 的向后兼容。
package v1

import (
	"fmt"
	"strings"
)

// 切分方式（DeviceSlice.Mode）。
const (
	SliceModeWhole = "whole" // 整卡
	SliceModeMIG   = "mig"
	SliceModeVGpu  = "vgpu"
	SliceModeMps   = "mps"
	SliceModeVNpu  = "vnpu"
	SliceModeVMLU  = "vmlu"
)

// 共享模式（TidalPolicySpec.SharingMode）。
const (
	SharingModeExclusive = "exclusive" // 独占切换（默认）
	SharingModeShared    = "shared"    // 同卡切分共享
)

// sliceModes 合法的切分方式集合。
var sliceModes = map[string]bool{
	SliceModeWhole: true,
	SliceModeMIG:   true,
	SliceModeVGpu:  true,
	SliceModeMps:   true,
	SliceModeVNpu:  true,
	SliceModeVMLU:  true,
}

// DeviceSlice 描述一个物理设备的切分单元。
type DeviceSlice struct {
	// Mode 切分方式: whole(整卡), mig, vgpu, mps, vnpu, vmlu
	Mode string `json:"mode"`
	// Spec 规格标识: 如 "7g.80gb"(MIG), "1g.5gb"(MIG), "full"(整卡/vGPU)
	Spec string `json:"spec,omitempty"`
	// ComputeFraction 算力占比 0.0-1.0
	ComputeFraction float64 `json:"computeFraction"`
	// MemoryFraction 显存占比 0.0-1.0
	MemoryFraction float64 `json:"memoryFraction"`
	// ResourceName K8s 扩展资源名: nvidia.com/gpu, nvidia.com/mig-7g.80gb, huawei.com/Ascend910
	ResourceName string `json:"resourceName"`
	// Quantity 资源数量（该切分单元占几个资源单位）
	Quantity int `json:"quantity"`
}

// Validate 校验切分单元。整卡（whole）必须占满（占比均为 1.0）；
// 部分切分（mig/vgpu/mps/vnpu/vmlu）占比须落在 (0,1]，且 resourceName 非空、quantity 为正。
func (s *DeviceSlice) Validate() error {
	if !sliceModes[s.Mode] {
		return fmt.Errorf("mode: unsupported %q", s.Mode)
	}
	if s.ResourceName == "" {
		return fmt.Errorf("resourceName: required")
	}
	if s.Quantity < 1 {
		return fmt.Errorf("quantity: must be >= 1")
	}
	switch s.Mode {
	case SliceModeWhole:
		if s.ComputeFraction != 1.0 || s.MemoryFraction != 1.0 {
			return fmt.Errorf("computeFraction/memoryFraction: whole slice must occupy the whole device (1.0)")
		}
	default:
		if s.ComputeFraction <= 0 || s.ComputeFraction > 1 {
			return fmt.Errorf("computeFraction: must be in (0,1]")
		}
		if s.MemoryFraction <= 0 || s.MemoryFraction > 1 {
			return fmt.Errorf("memoryFraction: must be in (0,1]")
		}
	}
	return nil
}

// DeviceProfile 设备型号能力描述。
type DeviceProfile struct {
	Vendor        string `json:"vendor"` // nvidia / ascend / cambricon
	Model         string `json:"model"`  // A100-80GB / Ascend910B / MLU370
	TotalMemoryGB int    `json:"totalMemoryGB"`
	ComputeUnits  int    `json:"computeUnits,omitempty"`
	Interconnect  string `json:"interconnect"` // nvlink / hccs / pcie
	MIGCapable    bool   `json:"migCapable"`
	VGpuCapable   bool   `json:"vgpuCapable"`

	// --- M1/M3 扩展：与推理侧 Capability 对齐 ---
	Arch   string   `json:"arch,omitempty"`   // 硬件架构族 (sm90/davinci-v2)
	Dtypes []string `json:"dtypes,omitempty"` // 支持的精度 (fp8/fp16/bf16/w8a8/int4)
	Ops    []string `json:"ops,omitempty"`    // 算子能力位 (flash-attn/paged-attn/...)
}

// MatchInferenceCapability 交叉校验：训练侧 DeviceProfile 能否满足推理侧 Capability 的要求。
// 返回不满足的项列表（空=完全匹配）。用于潮汐切卡时判断训练任务能否跑在该卡上。
func (p *DeviceProfile) MatchInferenceCapability(c Capability) []string {
	var mismatch []string
	// 精度：推理节点声明的每个 dtype，设备 profile 都必须支持
	for _, d := range c.Dtypes {
		found := false
		for _, pd := range p.Dtypes {
			if strings.EqualFold(pd, d) {
				found = true
				break
			}
		}
		if !found && len(p.Dtypes) > 0 {
			mismatch = append(mismatch, "dtype:"+d)
		}
	}
	// 显存：设备总显存不能小于推理节点声明的
	if c.MemoryGB > 0 && p.TotalMemoryGB > 0 && p.TotalMemoryGB < c.MemoryGB {
		mismatch = append(mismatch, fmt.Sprintf("memory:%d<%d", p.TotalMemoryGB, c.MemoryGB))
	}
	return mismatch
}

// Validate 校验设备能力描述。
func (p *DeviceProfile) Validate() error {
	if p.Vendor == "" {
		return fmt.Errorf("vendor: required")
	}
	if p.Model == "" {
		return fmt.Errorf("model: required")
	}
	if p.TotalMemoryGB < 1 {
		return fmt.Errorf("totalMemoryGB: must be >= 1")
	}
	if p.ComputeUnits < 0 {
		return fmt.Errorf("computeUnits: must be >= 0")
	}
	return nil
}

// TopologyLink 拓扑边。
type TopologyLink struct {
	From      string `json:"from"` // 设备 ID (如 "gpu-0")
	To        string `json:"to"`
	Type      string `json:"type"`      // nvlink / hccs / pcie / infiniband
	Bandwidth string `json:"bandwidth"` // 如 "900GB/s"
}

// Topology 节点内设备互联拓扑。
type Topology struct {
	Nodes []string       `json:"nodes"` // 设备 ID 列表
	Links []TopologyLink `json:"links"`
}

// Validate 校验拓扑：节点非空、边两端均指向已知节点。
func (t *Topology) Validate() error {
	if len(t.Nodes) == 0 {
		return fmt.Errorf("nodes: required")
	}
	known := make(map[string]bool, len(t.Nodes))
	for _, n := range t.Nodes {
		if n == "" {
			return fmt.Errorf("nodes: empty node id")
		}
		known[n] = true
	}
	for i, l := range t.Links {
		if !known[l.From] || !known[l.To] {
			return fmt.Errorf("links[%d]: endpoints must reference known nodes", i)
		}
	}
	return nil
}

// SlicePolicy 共享模式下的潮汐切分策略。
type SlicePolicy struct {
	// MinInferenceFraction 推理最小算力占比（低于此值触发独占切换）
	MinInferenceFraction float64 `json:"minInferenceFraction"`
	// MinTrainingFraction 训练最小算力占比
	MinTrainingFraction float64 `json:"minTrainingFraction"`
	// StepFraction 调整步长（每次潮汐调整的比例增量）
	StepFraction float64 `json:"stepFraction"`
	// TopologyAware 是否允许拓扑感知选卡
	TopologyAware bool `json:"topologyAware"`
}

// Validate 校验切分策略：各占比须落在 [0,1]，且推理/训练最小占比之和不超过 1.0。
func (p *SlicePolicy) Validate() error {
	if p.MinInferenceFraction < 0 || p.MinInferenceFraction > 1 {
		return fmt.Errorf("minInferenceFraction: must be in [0,1]")
	}
	if p.MinTrainingFraction < 0 || p.MinTrainingFraction > 1 {
		return fmt.Errorf("minTrainingFraction: must be in [0,1]")
	}
	if p.StepFraction < 0 {
		return fmt.Errorf("stepFraction: must be >= 0")
	}
	if p.MinInferenceFraction+p.MinTrainingFraction > 1.0 {
		return fmt.Errorf("minInferenceFraction + minTrainingFraction: must be <= 1.0")
	}
	return nil
}
