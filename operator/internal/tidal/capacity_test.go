package tidal

import (
	"math"
	"testing"
	"time"
)

// validCapacityRecord 返回一条通过 Validate 的最小完整记录，
// 供各失败用例在此基础上逐字段变异。
func validCapacityRecord() *CapacityRecord {
	return &CapacityRecord{
		SchemaVersion:  1,
		RecordID:       "rec-001",
		ModelName:      "llama-3b",
		ModelRevision:  "rev-7",
		Pool:           "nvidia-a100",
		GPUsPerReplica: 2,
		RPSPerReplica:  25.0,
		Succeeded:      980,
		Requests:       1000,
		RecordSource:   "benchmark",
		Status:         "active",
		RecordedAt:     time.Now().UTC().Add(-time.Hour),
	}
}

func TestCapacityValidate(t *testing.T) {
	// 合法记录通过。
	if err := validCapacityRecord().Validate(); err != nil {
		t.Fatalf("valid record rejected: %v", err)
	}

	cases := map[string]func(r *CapacityRecord){
		"bad schema":       func(r *CapacityRecord) { r.SchemaVersion = 2 },
		"missing id":       func(r *CapacityRecord) { r.RecordID = "" },
		"missing model":    func(r *CapacityRecord) { r.ModelName = "" },
		"missing revision": func(r *CapacityRecord) { r.ModelRevision = "" },
		"missing pool":     func(r *CapacityRecord) { r.Pool = "" },
		"gpus too few":     func(r *CapacityRecord) { r.GPUsPerReplica = 0 },
		"gpus too many":    func(r *CapacityRecord) { r.GPUsPerReplica = 9 },
		"rps zero":         func(r *CapacityRecord) { r.RPSPerReplica = 0 },
		"rps negative":     func(r *CapacityRecord) { r.RPSPerReplica = -1 },
		"rps nan":          func(r *CapacityRecord) { r.RPSPerReplica = math.NaN() },
		"rps inf":          func(r *CapacityRecord) { r.RPSPerReplica = math.Inf(1) },
		"succeeded neg":    func(r *CapacityRecord) { r.Succeeded = -1 },
		"succeeded over":   func(r *CapacityRecord) { r.Succeeded = 1001 },
		"bad source":       func(r *CapacityRecord) { r.RecordSource = "manual" },
		"not active":       func(r *CapacityRecord) { r.Status = "expired" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			rec := validCapacityRecord()
			mutate(rec)
			if err := rec.Validate(); err == nil {
				t.Fatalf("%s: expected validation error, got nil", name)
			}
		})
	}

	// succeeded == requests 是合法边界（全部成功）。
	boundary := validCapacityRecord()
	boundary.Succeeded = boundary.Requests
	if err := boundary.Validate(); err != nil {
		t.Fatalf("succeeded==requests should be valid: %v", err)
	}
}

func TestCapacityMatch(t *testing.T) {
	rec := validCapacityRecord()
	want := &CapacityKey{
		Model:          "llama-3b",
		Pool:           "nvidia-a100",
		ModelRevision:  "rev-7",
		GPUsPerReplica: 2,
	}
	if err := rec.Match(want); err != nil {
		t.Fatalf("full-equality key should match: %v", err)
	}

	cases := map[string]func(w *CapacityKey){
		"model":    func(w *CapacityKey) { w.Model = "other" },
		"revision": func(w *CapacityKey) { w.ModelRevision = "rev-8" },
		"pool":     func(w *CapacityKey) { w.Pool = "amd-mi300" },
		"gpus":     func(w *CapacityKey) { w.GPUsPerReplica = 4 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			w := *want
			mutate(&w)
			if err := rec.Match(&w); err == nil {
				t.Fatalf("%s mismatch: expected error, got nil", name)
			}
		})
	}
}

func TestCapacityIsExpired(t *testing.T) {
	now := time.Now().UTC()

	// 默认 MaxAgeHours=336（14 天）。
	fresh := validCapacityRecord() // RecordedAt = now-1h, MaxAgeHours=0 -> 默认 336
	if fresh.IsExpired(now) {
		t.Fatal("1h-old record should not be expired under the 14d default")
	}
	if fresh.MaxAgeHours != 336 {
		t.Fatalf("IsExpired should apply the 336h default, got %d", fresh.MaxAgeHours)
	}

	// 显式短时效：2h 前记录、1h 上限 -> 过期。
	short := validCapacityRecord()
	short.MaxAgeHours = 1
	short.RecordedAt = now.Add(-2 * time.Hour)
	if !short.IsExpired(now) {
		t.Fatal("record beyond maxAgeHours should be expired")
	}

	// 显式短时效内：10m 前记录、1h 上限 -> 未过期。
	shortIn := validCapacityRecord()
	shortIn.MaxAgeHours = 1
	shortIn.RecordedAt = now.Add(-10 * time.Minute)
	if shortIn.IsExpired(now) {
		t.Fatal("record within maxAgeHours should not be expired")
	}

	// 未来时间戳不应算作过期。
	future := validCapacityRecord()
	future.MaxAgeHours = 1
	future.RecordedAt = now.Add(time.Hour)
	if future.IsExpired(now) {
		t.Fatal("future-dated record must not be expired")
	}
}
