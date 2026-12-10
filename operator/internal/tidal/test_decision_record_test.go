package tidal

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// TestDecisionRecordSerialization 验证 DecisionRecord 的 JSON 往返一致，
// 且 camelCase 契约字段存在（console 端读取 data/decisions.json 依赖此格式）。
func TestDecisionRecordSerialization(t *testing.T) {
	now := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	original := DecisionRecord{
		ID:              "a1b2c3d4e5f60718293a4b5c6d7e8f90",
		Timestamp:       now,
		Trigger:         TriggerPeak,
		TriggerMetrics:  map[string]float64{"rps": 150, "ttftP99MS": 480, "deviceUtilization": 0.95},
		CapacitySource:  "manual_constant",
		CapacityInput:   20.0,
		Decision:        DecisionHandoffInference,
		AffectedDevices: []string{"replica-0", "replica-1"},
		AffectedJobs:    []string{"silver-a"},
		ExpectedBenefit: "峰值：释放推理余量",
		Status:          RecordInProgress,
	}
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// 契约字段必须使用 camelCase。
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal to map: %v", err)
	}
	for _, key := range []string{"id", "timestamp", "trigger", "triggerMetrics",
		"capacitySource", "capacityInput", "decision", "affectedDevices",
		"affectedJobs", "expectedBenefit", "durationMs", "status"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("missing contract key %q in %s", key, data)
		}
	}
	// omitempty 字段在未设置时不出现。
	if _, ok := raw["actualBenefit"]; ok {
		t.Errorf("actualBenefit should be omitted when empty")
	}
	if _, ok := raw["error"]; ok {
		t.Errorf("error should be omitted when empty")
	}

	decoded := DecisionRecord{}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ID != original.ID || decoded.Trigger != original.Trigger ||
		decoded.Decision != original.Decision || decoded.Status != original.Status ||
		decoded.CapacityInput != original.CapacityInput || decoded.ExpectedBenefit != original.ExpectedBenefit {
		t.Fatalf("round-trip mismatch: %+v vs %+v", decoded, original)
	}
	if len(decoded.TriggerMetrics) != 3 || decoded.TriggerMetrics["rps"] != 150 {
		t.Fatalf("trigger metrics mismatch: %+v", decoded.TriggerMetrics)
	}
	if len(decoded.AffectedDevices) != 2 || decoded.AffectedDevices[0] != "replica-0" {
		t.Fatalf("affected devices mismatch: %+v", decoded.AffectedDevices)
	}
	if !decoded.Timestamp.Equal(now) {
		t.Fatalf("timestamp mismatch: %v vs %v", decoded.Timestamp, now)
	}
}

// TestDecisionRecordStatusTransitions 验证状态回填方法正确更新字段。
func TestDecisionRecordStatusTransitions(t *testing.T) {
	rec := NewDecisionRecord("id-1", TriggerTrough, map[string]float64{"rps": 8},
		"manual_constant", 20.0, DecisionNoAction, []string{"replica-0"},
		nil, "低谷：归还训练")
	if rec.Status != RecordPending {
		t.Fatalf("new record should be pending, got %s", rec.Status)
	}

	rec.MarkInProgress()
	if rec.Status != RecordInProgress {
		t.Fatalf("expected in_progress, got %s", rec.Status)
	}

	rec.MarkCompleted(2500*time.Millisecond, "已释放 1 副本")
	if rec.Status != RecordCompleted || rec.DurationMs != 2500 {
		t.Fatalf("completed: status=%s durationMs=%v", rec.Status, rec.DurationMs)
	}
	if rec.ActualBenefit != "已释放 1 副本" {
		t.Fatalf("actual benefit not backfilled: %q", rec.ActualBenefit)
	}

	failed := NewDecisionRecord("id-2", TriggerPeak, nil, "manual_constant", 20,
		DecisionHandoffInference, nil, nil, "")
	failed.MarkFailed(1200*time.Millisecond, errors.New("training-release timeout"))
	if failed.Status != RecordFailed || failed.DurationMs != 1200 || failed.Error != "training-release timeout" {
		t.Fatalf("failed: %+v", failed)
	}

	rolled := NewDecisionRecord("id-3", TriggerPeak, nil, "manual_constant", 20,
		DecisionHandoffInference, nil, nil, "")
	rolled.MarkRolledBack()
	if rolled.Status != RecordRolledBack {
		t.Fatalf("expected rolled_back, got %s", rolled.Status)
	}
}

// capture 记录持久化回调收到的记录，供断言。
type capture struct {
	records []*DecisionRecord
}

func (c *capture) fn() Record {
	return func(r *DecisionRecord) { c.records = append(c.records, r) }
}

// TestEvaluateCreatesAndUpdatesRecord 验证决策流程中 record 被创建并正确回填：
// 扩容 → handoff_to_inference / in_progress；缩容 → handoff_to_training / in_progress。
func TestDecisionRecordEvaluateCreatesAndUpdates(t *testing.T) {
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)

	// --- 峰值扩容 ---
	peak := &capture{}
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	ctl.Record = peak.fn()
	window := []LoadSample{
		{At: now.Add(-16 * time.Minute), EquivRPS: 150, TTFTP99MS: 120},
		{At: now.Add(-time.Minute), EquivRPS: 150, TTFTP99MS: 120},
		{At: now, EquivRPS: 150, TTFTP99MS: 120},
	}
	dec := ctl.Evaluate(&EvalContext{
		Now: now, Window: window, ReadyReplicas: 2, RPSPerReplica: 20,
		TTFTLimitMS: 500, MonitoringOK: true, SilverPreemptOn: true,
	}, &State{})
	if dec.Action != ActionScaleUp {
		t.Fatalf("peak: expected scale-up, got %s (%s)", dec.Action, dec.Reason)
	}
	if len(peak.records) != 1 {
		t.Fatalf("expected exactly 1 record persisted, got %d", len(peak.records))
	}
	rec := peak.records[0]
	if rec.ID != dec.ID {
		t.Fatalf("record id %q must match decision id %q", rec.ID, dec.ID)
	}
	if rec.Trigger != TriggerPeak {
		t.Fatalf("peak: trigger=%s", rec.Trigger)
	}
	if rec.Decision != DecisionHandoffInference {
		t.Fatalf("peak: decision=%s", rec.Decision)
	}
	if rec.Status != RecordInProgress {
		t.Fatalf("peak: status=%s (scale-up should be in_progress)", rec.Status)
	}
	if rec.CapacityInput != 20 {
		t.Fatalf("peak: capacityInput=%v", rec.CapacityInput)
	}
	if rec.TriggerMetrics["rps"] != 150 {
		t.Fatalf("peak: rps metric=%v", rec.TriggerMetrics["rps"])
	}
	if len(rec.AffectedDevices) != 2 {
		t.Fatalf("peak: affectedDevices=%v", rec.AffectedDevices)
	}
	if rec.ExpectedBenefit == "" {
		t.Fatalf("peak: expected benefit not set")
	}

	// --- 低谷缩容 ---
	trough := &capture{}
	ctl2 := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	ctl2.Record = trough.fn()
	troughWindow := []LoadSample{}
	for i := 0; i < 20; i++ {
		troughWindow = append(troughWindow, LoadSample{At: now.Add(-time.Duration(20-i) * time.Minute), EquivRPS: 8, TTFTP99MS: 100})
	}
	dec2 := ctl2.Evaluate(&EvalContext{
		Now: now, Window: troughWindow, ReadyReplicas: 4, RPSPerReplica: 20,
		TTFTLimitMS: 500, MinReadyReplicas: 2, ResidentReplicas: 1,
		MonitoringOK: true,
	}, &State{})
	if dec2.Action != ActionScaleDown {
		t.Fatalf("trough: expected scale-down, got %s (%s)", dec2.Action, dec2.Reason)
	}
	if len(trough.records) != 1 {
		t.Fatalf("trough: expected 1 record, got %d", len(trough.records))
	}
	rec2 := trough.records[0]
	if rec2.Trigger != TriggerTrough {
		t.Fatalf("trough: trigger=%s", rec2.Trigger)
	}
	if rec2.Decision != DecisionHandoffTraining {
		t.Fatalf("trough: decision=%s", rec2.Decision)
	}
	if rec2.Status != RecordInProgress {
		t.Fatalf("trough: status=%s (scale-down should be in_progress)", rec2.Status)
	}
}

// TestEvaluateNoActionRecord 验证 hold 决策产生 no_action / pending 记录，
// 且未配置 Record 时不产生任何记录（保持原有纯函数行为）。
func TestDecisionRecordEvaluateNoAction(t *testing.T) {
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	cap := &capture{}
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	ctl.Record = cap.fn()
	window := []LoadSample{{At: now.Add(-16 * time.Minute), EquivRPS: 50, TTFTP99MS: 120},
		{At: now, EquivRPS: 50, TTFTP99MS: 120}}
	dec := ctl.Evaluate(&EvalContext{
		Now: now, Window: window, ReadyReplicas: 4, RPSPerReplica: 20,
		TTFTLimitMS: 500, MinReadyReplicas: 2, ResidentReplicas: 1, MonitoringOK: true,
	}, &State{})
	if dec.Action != ActionHold {
		t.Fatalf("steady: expected hold, got %s (%s)", dec.Action, dec.Reason)
	}
	if len(cap.records) != 1 {
		t.Fatalf("steady: expected 1 record, got %d", len(cap.records))
	}
	if rec := cap.records[0]; rec.Decision != DecisionNoAction || rec.Status != RecordPending {
		t.Fatalf("steady: decision=%s status=%s", rec.Decision, rec.Status)
	}

	// 未配置 Record：不产生记录，决策结果不受影响。
	plain := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	dec2 := plain.Evaluate(&EvalContext{
		Now: now, Window: window, ReadyReplicas: 4, RPSPerReplica: 20,
		TTFTLimitMS: 500, MinReadyReplicas: 2, ResidentReplicas: 1, MonitoringOK: true,
	}, &State{})
	if dec2.Action != dec.Action {
		t.Fatalf("plain controller decision %s differs from recording controller %s", dec2.Action, dec.Action)
	}
}

// TestEvaluateRecordFreeze 验证监控缺失冻结也会落一条追溯记录（no_action/pending）。
func TestDecisionRecordEvaluateFreeze(t *testing.T) {
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	cap := &capture{}
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	ctl.Record = cap.fn()
	window := []LoadSample{{At: now.Add(-16 * time.Minute), EquivRPS: 8, TTFTP99MS: 100},
		{At: now, EquivRPS: 8, TTFTP99MS: 100}}
	dec := ctl.Evaluate(&EvalContext{
		Now: now, Window: window, ReadyReplicas: 4, RPSPerReplica: 20,
		TTFTLimitMS: 500, MonitoringOK: false,
	}, &State{})
	if dec.Action != ActionFreeze {
		t.Fatalf("expected freeze, got %s", dec.Action)
	}
	if len(cap.records) != 1 {
		t.Fatalf("expected 1 record for freeze, got %d", len(cap.records))
	}
	if rec := cap.records[0]; rec.Decision != DecisionNoAction {
		t.Fatalf("freeze: decision=%s", rec.Decision)
	}
}
