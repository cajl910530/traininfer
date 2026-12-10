package controllers

import (
	"strings"
	"testing"
	"time"

	v1 "traininfer.io/operator/api/v1"
	"traininfer.io/operator/internal/lease"
	"traininfer.io/operator/internal/scheduler"
)

func testJob(name string) *v1.TrainInferJob {
	return &v1.TrainInferJob{
		APIVersion: "traininfer.io/v1",
		Kind:       "TrainInferJob",
		Metadata:   v1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1.JobSpec{
			WorkloadKind:       v1.WorkloadOffline,
			Queue:              "silver-queue",
			QoSClass:           v1.QoSSilver,
			ModelRef:           v1.ModelRef{Name: "m", Digest: strings.Repeat("d", 64)},
			EngineMatrixRef:    v1.EngineMatrixRef{Name: "matrix", Version: "1"},
			CheckpointStoreRef: "store",
			Trainer:            &v1.EngineConfig{Engine: "reference-torch"},
			Resources:          v1.Resources{Nodes: 1, GPUsPerNode: 1, GPUClass: "gpu-a"},
			Run:                v1.RunSpec{MaxSteps: 10, GlobalBatchSize: 8},
			Checkpoint:         v1.CheckpointSpec{EverySteps: 5, MaxAgeSeconds: 60, Retention: 3},
			Policy:             v1.PolicySpec{MaxRetries: 2},
		},
	}
}

func newReconciler(t *testing.T, freeGPUs int) (*Reconciler, *Store) {
	t.Helper()
	base := time.Now()
	lm := lease.New(time.Hour, func() time.Time { return base })
	if err := lm.TryAcquire("ctrl"); err != nil {
		t.Fatalf("lease: %v", err)
	}
	store := NewStore(&scheduler.QueueCapacity{Name: "silver-queue", FreeGPUs: freeGPUs})
	return NewReconciler(store, lm, "ctrl"), store
}

func TestAdmitToRunning(t *testing.T) {
	r, _ := newReconciler(t, 4)
	job := testJob("j1")
	r.SetJob(job)

	for i := 0; i < 3; i++ {
		if err := r.Reconcile("j1"); err != nil {
			t.Fatalf("reconcile %d: %v", i, err)
		}
	}
	if job.Status.Phase != v1.PhaseRunning {
		t.Fatalf("phase = %s, want Running (conds=%v)", job.Status.Phase, job.Status.Conditions)
	}
}

func TestInvalidJobFailsAtAdmission(t *testing.T) {
	r, _ := newReconciler(t, 4)
	job := testJob("bad")
	job.Spec.ModelRef.Digest = "nope"
	r.SetJob(job)
	if err := r.Reconcile("bad"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if job.Status.Phase != v1.PhaseFailed {
		t.Fatalf("phase = %s, want Failed", job.Status.Phase)
	}
	found := false
	for _, c := range job.Status.Conditions {
		if c.Type == "AdmissionRejected" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected AdmissionRejected condition, got %v", job.Status.Conditions)
	}
}

func TestGangSuspendedUntilCapacity(t *testing.T) {
	r, store := newReconciler(t, 0) // 无空闲 GPU
	job := testJob("j2")
	r.SetJob(job)
	if err := r.Reconcile("j2"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if job.Status.Phase != v1.PhaseAdmitting {
		t.Fatalf("phase = %s, want Admitting (suspended)", job.Status.Phase)
	}
	// 容量仍不足：保持 Admitting。
	if err := r.Reconcile("j2"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if job.Status.Phase != v1.PhaseAdmitting {
		t.Fatalf("phase = %s, still suspended", job.Status.Phase)
	}
	// 容量恢复：推进到 Initializing/Running。
	store.Queue.FreeGPUs = 4
	for i := 0; i < 2; i++ {
		if err := r.Reconcile("j2"); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	if job.Status.Phase != v1.PhaseRunning {
		t.Fatalf("phase = %s after capacity restored", job.Status.Phase)
	}
}

func TestFaultRetriesThenFails(t *testing.T) {
	r, _ := newReconciler(t, 4)
	job := testJob("j3")
	r.SetJob(job)
	for i := 0; i < 3; i++ {
		_ = r.Reconcile("j3")
	}
	if job.Status.Phase != v1.PhaseRunning {
		t.Fatalf("phase = %s, want Running", job.Status.Phase)
	}
	// 前两次故障：Recovering + epoch 递增。
	for i := 0; i < 2; i++ {
		if err := r.OnFault("j3", "rank lost"); err != nil {
			t.Fatalf("onFault: %v", err)
		}
		if job.Status.Phase != v1.PhaseRecovering {
			t.Fatalf("phase after fault %d = %s", i, job.Status.Phase)
		}
	}
	if job.Status.Epoch != 2 {
		t.Fatalf("epoch = %d, want 2 (one per recovery)", job.Status.Epoch)
	}
	// 第三次故障：达重试上限 → Failed。
	if err := r.OnFault("j3", "rank lost again"); err != nil {
		t.Fatalf("onFault: %v", err)
	}
	if job.Status.Phase != v1.PhaseFailed {
		t.Fatalf("phase = %s after retry limit, want Failed", job.Status.Phase)
	}
}

func TestCancelDrains(t *testing.T) {
	r, _ := newReconciler(t, 4)
	job := testJob("j4")
	r.SetJob(job)
	for i := 0; i < 3; i++ {
		_ = r.Reconcile("j4")
	}
	if err := r.OnCancel("j4"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if job.Status.Phase != v1.PhaseDraining {
		t.Fatalf("phase = %s, want Draining", job.Status.Phase)
	}
}

func TestLeaseLossStopsReconcile(t *testing.T) {
	r, _ := newReconciler(t, 4)
	job := testJob("j5")
	r.SetJob(job)
	// 释放租约并进入回收：协调必须停止（不得在无租约时推进）。
	if err := r.lease.Release(r.holder); err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := r.Reconcile("j5"); err == nil {
		t.Fatal("reconcile must fail without lease")
	}
	if job.Status.Phase != "" && job.Status.Phase != v1.PhasePending {
		t.Fatalf("job must not advance without lease, phase=%s", job.Status.Phase)
	}
}
