package statemachine

import (
	"fmt"
	"testing"

	v1 "traininfer.io/operator/api/v1"
)

func newJob() *JobState {
	return &JobState{
		UID: "job-1", ResourceVersion: 1, Phase: v1.PhasePending,
		Epoch: 0, MaxRetries: 3,
	}
}

func TestHappyPath(t *testing.T) {
	j := newJob()
	for _, to := range []v1.Phase{v1.PhaseAdmitting, v1.PhaseInitializing, v1.PhaseRunning, v1.PhaseSucceeded} {
		rv := j.ResourceVersion
		if err := j.CASTransition(rv, to); err != nil {
			t.Fatalf("transition to %s: %v", to, err)
		}
	}
}

func TestCASStaleVersionRejected(t *testing.T) {
	j := newJob()
	err := j.CASTransition(999, v1.PhaseAdmitting)
	if err == nil {
		t.Fatal("stale resourceVersion must be rejected")
	}
	if _, ok := err.(ErrStaleResourceVersion); !ok {
		t.Fatalf("expected ErrStaleResourceVersion, got %T", err)
	}
}

func TestInvalidTransitionRejected(t *testing.T) {
	j := newJob()
	// Pending 不能直接到 Running。
	if err := j.CASTransition(j.ResourceVersion, v1.PhaseRunning); err == nil {
		t.Fatal("Pending -> Running must be invalid")
	}
}

func TestRecoverAndRetryLimit(t *testing.T) {
	j := newJob()
	j.CASTransition(j.ResourceVersion, v1.PhaseAdmitting)
	j.CASTransition(j.ResourceVersion, v1.PhaseInitializing)
	j.CASTransition(j.ResourceVersion, v1.PhaseRunning)

	for i := 0; i < j.MaxRetries; i++ {
		j.CASTransition(j.ResourceVersion, v1.PhaseRecovering)
		j.InvalidateEpoch(fmt.Sprintf("fault %d", i))
		if j.Epoch != int64(i+1) {
			t.Fatalf("epoch after recovery %d = %d", i, j.Epoch)
		}
		j.CASTransition(j.ResourceVersion, v1.PhaseRunning)
	}
	// 达重试上限：Recovering -> Failed。
	j.CASTransition(j.ResourceVersion, v1.PhaseRecovering)
	j.CASTransition(j.ResourceVersion, v1.PhaseFailed)
	if j.Phase != v1.PhaseFailed {
		t.Fatalf("final phase = %s", j.Phase)
	}
}

func TestDrainOnCancel(t *testing.T) {
	j := newJob()
	j.CASTransition(j.ResourceVersion, v1.PhaseAdmitting)
	j.CASTransition(j.ResourceVersion, v1.PhaseInitializing)
	j.CASTransition(j.ResourceVersion, v1.PhaseRunning)
	// 取消：声明期望停止，进入 Draining。
	j.CASTransition(j.ResourceVersion, v1.PhaseDraining)
	// Draining 后可从检查点恢复。
	j.CASTransition(j.ResourceVersion, v1.PhaseRecovering)
	j.CASTransition(j.ResourceVersion, v1.PhaseRunning)
}

func TestAcceptAckDedupAndEpoch(t *testing.T) {
	j := newJob()
	j.CASTransition(j.ResourceVersion, v1.PhaseAdmitting)
	j.CASTransition(j.ResourceVersion, v1.PhaseInitializing)
	j.CASTransition(j.ResourceVersion, v1.PhaseRunning)
	j.ActiveOp = &v1.ActiveOperation{CommandID: "op-1", Phase: "SYNC", Members: []int32{0, 1, 2}}

	counted, err := j.AcceptAck("op-1", j.Epoch, 0)
	if err != nil || !counted {
		t.Fatalf("first ack: counted=%v err=%v", counted, err)
	}
	// 重复回执只计一次。
	if counted, err = j.AcceptAck("op-1", j.Epoch, 0); err != nil || counted {
		t.Fatalf("duplicate ack must not count: counted=%v err=%v", counted, err)
	}
	// 非成员 rank 拒绝。
	if _, err = j.AcceptAck("op-1", j.Epoch, 9); err == nil {
		t.Fatal("non-member rank must be rejected")
	}
	// 旧 epoch 回执拒绝。
	if _, err = j.AcceptAck("op-1", j.Epoch-1, 1); err == nil {
		t.Fatal("stale epoch ack must be rejected")
	}
	// 收齐判定。
	for _, r := range []int32{1, 2} {
		if _, err = j.AcceptAck("op-1", j.Epoch, r); err != nil {
			t.Fatalf("ack rank %d: %v", r, err)
		}
	}
	if got := j.CountedRanks("op-1"); len(got) != 3 {
		t.Fatalf("expected 3 counted ranks, got %v", got)
	}
	// epoch 失效后旧操作回执全部拒绝。
	j.InvalidateEpoch("rebuild")
	if _, err = j.AcceptAck("op-1", j.Epoch-1, 0); err == nil {
		t.Fatal("ack after epoch invalidation must be rejected")
	}
}
