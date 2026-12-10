package tidal

import (
	"encoding/json"
	"time"
)

// DecisionRecord 记录单次潮汐决策的完整追溯信息：为什么触发、借用了哪个容量
// 口径、预期与实际收益、耗时与最终状态。Decision 产生时创建并落盘，执行完成后
// 由上层回填 ActualBenefit/DurationMs，失败时回填 Error。
//
// JSON 序列化字段使用 camelCase，与 console 端读取的 data/decisions.json 契约一致。
type DecisionRecord struct {
	ID              string             `json:"id"`
	Timestamp       time.Time          `json:"timestamp"`
	Trigger         string             `json:"trigger"` // "peak" | "trough"
	TriggerMetrics  map[string]float64 `json:"triggerMetrics"`
	CapacitySource  string             `json:"capacitySource"` // "manual_constant" | "benchmark_record:{id}"
	CapacityInput   float64            `json:"capacityInput"`  // 决策使用的 RPSPerReplica
	Decision        string             `json:"decision"`       // "handoff_to_inference" | "handoff_to_training" | "no_action"
	AffectedDevices []string           `json:"affectedDevices"`
	AffectedJobs    []string           `json:"affectedJobs"`
	ExpectedBenefit string             `json:"expectedBenefit"`
	ActualBenefit   string             `json:"actualBenefit,omitempty"`
	DurationMs      float64            `json:"durationMs"`
	Status          string             `json:"status"` // "pending" | "in_progress" | "completed" | "failed" | "rolled_back"
	Error           string             `json:"error,omitempty"`
}

// Decision 动作到记录触发/决策语义的映射。
const (
	TriggerPeak   = "peak"
	TriggerTrough = "trough"

	DecisionHandoffInference = "handoff_to_inference"
	DecisionHandoffTraining  = "handoff_to_training"
	DecisionNoAction         = "no_action"

	RecordPending    = "pending"
	RecordInProgress = "in_progress"
	RecordCompleted  = "completed"
	RecordFailed     = "failed"
	RecordRolledBack = "rolled_back"
)

// Record 持久化回调：由上层将记录写入文件 / CRD。返回错误不改变决策结果，
// 仅记录追溯失败（最小侵入：落盘失败不影响容量决策本身）。
type Record func(*DecisionRecord)

// NewDecisionRecord 以决策时已知的字段构造一条待执行记录（status=pending）。
func NewDecisionRecord(id string, trigger string, metrics map[string]float64,
	capacitySource string, capacityInput float64, decision string,
	devices, jobs []string, expectedBenefit string) *DecisionRecord {
	return &DecisionRecord{
		ID:              id,
		Timestamp:       time.Now().UTC(),
		Trigger:         trigger,
		TriggerMetrics:  metrics,
		CapacitySource:  capacitySource,
		CapacityInput:   capacityInput,
		Decision:        decision,
		AffectedDevices: devices,
		AffectedJobs:    jobs,
		ExpectedBenefit: expectedBenefit,
		Status:          RecordPending,
	}
}

// MarkInProgress 标记决策开始执行。
func (r *DecisionRecord) MarkInProgress() {
	r.Status = RecordInProgress
}

// MarkCompleted 标记交接成功，记录耗时（毫秒）与实际收益。
func (r *DecisionRecord) MarkCompleted(duration time.Duration, actualBenefit string) {
	r.Status = RecordCompleted
	r.DurationMs = float64(duration.Nanoseconds()) / 1e6
	if actualBenefit != "" {
		r.ActualBenefit = actualBenefit
	}
}

// MarkFailed 标记决策失败，记录耗时与失败原因。
func (r *DecisionRecord) MarkFailed(duration time.Duration, err error) {
	r.Status = RecordFailed
	r.DurationMs = float64(duration.Nanoseconds()) / 1e6
	if err != nil {
		r.Error = err.Error()
	}
}

// MarkRolledBack 标记决策被回滚。
func (r *DecisionRecord) MarkRolledBack() {
	r.Status = RecordRolledBack
}

// MarshalJSON 提供 DecisionRecord 的 JSON 序列化。
func (r *DecisionRecord) MarshalJSON() ([]byte, error) {
	type alias DecisionRecord
	return json.Marshal((*alias)(r))
}

// UnmarshalJSON 提供 DecisionRecord 的 JSON 反序列化。
func (r *DecisionRecord) UnmarshalJSON(data []byte) error {
	type alias DecisionRecord
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*r = DecisionRecord(decoded)
	return nil
}
