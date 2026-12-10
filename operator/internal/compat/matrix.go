// Package compat 实现"硬件-算子-模型"兼容性矩阵。
// 借鉴华为 CANN 算子白名单 + vllm-ascend HardwareProfile 的建模：
// 每个 vendor 声明其算子/量化支持度，路由准入层做硬过滤，
// 不兼容的组合直接拒绝而不是运行时才发现。
package compat

import (
	"strings"
)

// SupportLevel 算子/特性在某硬件上的支持度。
type SupportLevel string

const (
	SupportNative SupportLevel = "native" // 原生内核，最优性能
	SupportCompat SupportLevel = "compat" // 兼容路径（子图替换/eager 回退），可用但降级
	SupportNone   SupportLevel = "none"   // 不支持
)

// Entry 矩阵中的一个条目：vendor × feature → 支持度。
type Entry struct {
	Feature string       `json:"feature"` // 算子/量化特性名 (flash-attn/fp8/w8a8/...)
	Level   SupportLevel `json:"level"`
	Note    string       `json:"note,omitempty"` // 说明 (如 "需 CANN>=8.0" 或 "回退到 eager")
}

// VendorProfile 一个硬件厂商的算子画像。
type VendorProfile struct {
	Vendor  string  `json:"vendor"`
	Arch    string  `json:"arch"` // 代表架构 (sm100 / davinci-v2)
	Entries []Entry `json:"entries"`
}

// 标准特性名（算子/量化能力位）。
const (
	FeatFlashAttn   = "flash-attn"      // FlashAttention 系列内核
	FeatPagedAttn   = "paged-attn"      // PagedAttention KV cache 管理
	FeatFusedMoE    = "fused-moe"       // MoE 融合算子 (MegaMoe/共享专家)
	FeatFP8         = "fp8"             // FP8 量化 (E4M3/E5M2)
	FeatFP8KVCache  = "fp8-kv-cache"    // FP8 KV cache
	FeatW8A8        = "w8a8"            // W8A8 整数量化
	FeatINT4        = "int4"            // INT4/W4A8 量化
	FeatMLA         = "mla"             // Multi-head Latent Attention (DeepSeek)
	FeatSparseAttn  = "sparse-attn"     // 稀疏注意力
	FeatChunkedPF   = "chunked-prefill" // Chunked prefill
	FeatPrefixCache = "prefix-cache"    // Prefix caching
	FeatSpecDecode  = "spec-decode"     // 投机解码
)

// 内置矩阵：三大厂商的算子画像。
// 数据参考 vllm-ascend hardware_profile.py 与公开文档；可按实际环境覆盖。
var builtin = map[string]VendorProfile{
	"nvidia": {
		Vendor: "nvidia",
		Arch:   "sm90/sm100",
		Entries: []Entry{
			{FeatFlashAttn, SupportNative, "FlashAttention-3 (Hopper+) / FlashInfer"},
			{FeatPagedAttn, SupportNative, "vLLM PagedAttention 原生"},
			{FeatFusedMoE, SupportNative, "vLLM fused MoE / TRT-LLM"},
			{FeatFP8, SupportNative, "Hopper+ 原生 FP8 (E4M3/E5M2 + block scale)"},
			{FeatFP8KVCache, SupportNative, "Hopper+ FP8 KV cache"},
			{FeatW8A8, SupportCompat, "SmoothQuant/AWQ 兼容路径"},
			{FeatINT4, SupportCompat, "AWQ/GPTQ 兼容路径"},
			{FeatMLA, SupportNative, "FlashMLA (Hopper+)"},
			{FeatSparseAttn, SupportCompat, "需模型白名单"},
			{FeatChunkedPF, SupportNative, "vLLM 原生"},
			{FeatPrefixCache, SupportNative, "vLLM 原生"},
			{FeatSpecDecode, SupportNative, "vLLM spec decode"},
		},
	},
	"ascend": {
		Vendor: "ascend",
		Arch:   "davinci-v2 (910B)",
		Entries: []Entry{
			{FeatFlashAttn, SupportCompat, "CANN 融合算子 npu_fused_infer_attention_score (FIA)，非 CUDA FA"},
			{FeatPagedAttn, SupportNative, "npu_paged_attention + scatter-nd 写缓存"},
			{FeatFusedMoE, SupportCompat, "CANN MEGAMOE / 共享专家融合"},
			{FeatFP8, SupportCompat, "需 950PR/DT 新硬件；分 mxfp8 与 native 两种模式"},
			{FeatFP8KVCache, SupportCompat, "FP8 attention cache ABI"},
			{FeatW8A8, SupportNative, "ModelSlim/LLM-Compressor 产出，昇腾主推"},
			{FeatINT4, SupportCompat, "W4A8"},
			{FeatMLA, SupportCompat, "FlashMLA NPU 变体"},
			{FeatSparseAttn, SupportCompat, "npu sparse_attention_fwd"},
			{FeatChunkedPF, SupportNative, "vllm-ascend 支持"},
			{FeatPrefixCache, SupportCompat, "需验证 CANN 版本"},
			{FeatSpecDecode, SupportCompat, "npu_top_k_top_p 采样内核"},
		},
	},
	"hygon": {
		Vendor: "hygon",
		Arch:   "dcu",
		Entries: []Entry{
			{FeatFlashAttn, SupportCompat, "DTK 适配层"},
			{FeatPagedAttn, SupportCompat, "DTK 适配层"},
			{FeatFusedMoE, SupportNone, "暂无融合 MoE 内核"},
			{FeatFP8, SupportNone, "DCU 暂不支持 FP8"},
			{FeatFP8KVCache, SupportNone, ""},
			{FeatW8A8, SupportCompat, "DTK 量化"},
			{FeatINT4, SupportNone, ""},
			{FeatMLA, SupportNone, ""},
			{FeatSparseAttn, SupportNone, ""},
			{FeatChunkedPF, SupportCompat, ""},
			{FeatPrefixCache, SupportCompat, ""},
			{FeatSpecDecode, SupportCompat, ""},
		},
	},
}

// Matrix 兼容性矩阵（可被外部覆盖）。
type Matrix struct {
	profiles map[string]VendorProfile
}

// New 用内置矩阵创建。
func New() *Matrix {
	m := &Matrix{profiles: make(map[string]VendorProfile, len(builtin))}
	for k, v := range builtin {
		m.profiles[k] = v
	}
	return m
}

// Register 注册/覆盖一个厂商画像（灰度演进用）。
func (m *Matrix) Register(p VendorProfile) {
	m.profiles[strings.ToLower(p.Vendor)] = p
}

// Get 返回厂商画像。
func (m *Matrix) Get(vendor string) (VendorProfile, bool) {
	p, ok := m.profiles[strings.ToLower(vendor)]
	return p, ok
}

// Vendors 列出所有已知厂商。
func (m *Matrix) Vendors() []string {
	out := make([]string, 0, len(m.profiles))
	for k := range m.profiles {
		out = append(out, k)
	}
	return out
}

// Level 返回某厂商对某特性的支持度。未知厂商返回 SupportNone。
func (m *Matrix) Level(vendor, feature string) (SupportLevel, string) {
	p, ok := m.profiles[strings.ToLower(vendor)]
	if !ok {
		return SupportNone, "unknown vendor " + vendor
	}
	for _, e := range p.Entries {
		if strings.EqualFold(e.Feature, feature) {
			return e.Level, e.Note
		}
	}
	return SupportNone, "feature not declared"
}

// CheckRequest 校验一次路由请求与节点 vendor 的兼容性。
// 返回不兼容的特性列表（空=全部兼容）。
func (m *Matrix) CheckRequest(vendor string, dtypes, ops []string) []string {
	var bad []string
	for _, d := range dtypes {
		if lvl, _ := m.Level(vendor, d); lvl == SupportNone {
			bad = append(bad, d)
		}
	}
	for _, op := range ops {
		if lvl, _ := m.Level(vendor, op); lvl == SupportNone {
			bad = append(bad, op)
		}
	}
	return bad
}
