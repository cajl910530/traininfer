package tidal

import (
	"fmt"
	"math"
	"time"
)

// CapacityKey 标识一次容量记录与当前部署的匹配键（模型 + 修订 + 设备池 + 单副本卡数）。
// 任一字段变化即视为容量记录失效，须重新压测。
type CapacityKey struct {
	Model          string `json:"model"`
	Pool           string `json:"pool"`
	ModelRevision  string `json:"modelRevision"`
	GPUsPerReplica int    `json:"gpusPerReplica"`
}

// Quantiles 一组百分位延迟（毫秒）。
type Quantiles struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

// CapacityRecord 把压测（benchmark）结果固化成的结构化容量记录，
// 供潮汐决策器以 RPSPerReplica 替代人工常量引用。
//
// JSON 字段使用 camelCase，与 console 端 /api/capacity 的契约一致。
type CapacityRecord struct {
	SchemaVersion     int        `json:"schemaVersion"`
	RecordID          string     `json:"recordId"`
	ModelName         string     `json:"modelName"`
	ModelRevision     string     `json:"modelRevision"`
	RuntimeImage      string     `json:"runtimeImage"`
	RuntimeImageID    string     `json:"runtimeImageId"`
	Pool              string     `json:"pool"`
	AcceleratorModel  string     `json:"acceleratorModel"`
	GPUsPerReplica    int        `json:"gpusPerReplica"`
	RuntimeArgsSha256 string     `json:"runtimeArgsSha256"`
	Concurrency       int        `json:"concurrency"`
	MaxTokens         int        `json:"maxTokens"`
	TargetRPS         *float64   `json:"targetRps,omitempty"`
	RequestSha256     string     `json:"requestSha256"`
	TTFTLimitMS       int        `json:"ttftLimitMs"`
	RPSPerReplica     float64    `json:"rpsPerReplica"`
	ObservedRPS       float64    `json:"observedRps"`
	TTFTMs            *Quantiles `json:"ttftMs,omitempty"`
	LatencyMs         *Quantiles `json:"latencyMs,omitempty"`
	SLOPassRate       *float64   `json:"sloPassRate,omitempty"`
	Succeeded         int        `json:"succeeded"`
	Requests          int        `json:"requests"`
	RunID             string     `json:"runId"`
	RecordedAt        time.Time  `json:"recordedAt"`
	RecordSource      string     `json:"recordSource"`
	Status            string     `json:"status"`
	MaxAgeHours       int        `json:"maxAgeHours"`
}

// Validate 校验容量记录的结构完整性与取值合法性。
// 任何失败都须让决策器 fail-closed（冻结让渡），故此处不返回部分结果。
func (r *CapacityRecord) Validate() error {
	if r.SchemaVersion != 1 {
		return fmt.Errorf("unsupported schema version %d", r.SchemaVersion)
	}
	if r.RecordID == "" {
		return fmt.Errorf("missing recordId")
	}
	if r.ModelName == "" {
		return fmt.Errorf("missing modelName")
	}
	if r.ModelRevision == "" {
		return fmt.Errorf("missing modelRevision")
	}
	if r.Pool == "" {
		return fmt.Errorf("missing pool")
	}
	if r.GPUsPerReplica < 1 || r.GPUsPerReplica > 8 {
		return fmt.Errorf("gpusPerReplica %d out of range 1-8", r.GPUsPerReplica)
	}
	if r.RPSPerReplica <= 0 || math.IsNaN(r.RPSPerReplica) || math.IsInf(r.RPSPerReplica, 0) {
		return fmt.Errorf("invalid rpsPerReplica %v", r.RPSPerReplica)
	}
	if r.Succeeded < 0 || r.Succeeded > r.Requests {
		return fmt.Errorf("succeeded %d > requests %d", r.Succeeded, r.Requests)
	}
	if r.RecordSource != "benchmark" {
		return fmt.Errorf("unsupported recordSource %q", r.RecordSource)
	}
	if r.Status != "active" {
		return fmt.Errorf("record not active: %s", r.Status)
	}
	return nil
}

// Match 判断记录是否对应 want 描述的部署身份（模型/修订/设备池/单副本卡数全等）。
func (r *CapacityRecord) Match(want *CapacityKey) error {
	if r.ModelName != want.Model {
		return fmt.Errorf("model mismatch: record=%q want=%q", r.ModelName, want.Model)
	}
	if r.ModelRevision != want.ModelRevision {
		return fmt.Errorf("revision mismatch: record=%q want=%q", r.ModelRevision, want.ModelRevision)
	}
	if r.Pool != want.Pool {
		return fmt.Errorf("pool mismatch: record=%q want=%q", r.Pool, want.Pool)
	}
	if r.GPUsPerReplica != want.GPUsPerReplica {
		return fmt.Errorf("gpusPerReplica mismatch: record=%d want=%d", r.GPUsPerReplica, want.GPUsPerReplica)
	}
	return nil
}

// IsExpired 判断记录相对 now 是否超过允许时效（默认 336 小时 = 14 天）。
func (r *CapacityRecord) IsExpired(now time.Time) bool {
	if r.MaxAgeHours <= 0 {
		r.MaxAgeHours = 336
	}
	return now.Sub(r.RecordedAt) > time.Duration(r.MaxAgeHours)*time.Hour
}
