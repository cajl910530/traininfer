package scheduler

import (
	"strings"
	"testing"

	v1 "traininfer.io/operator/api/v1"
)

func job(gpus, nodes int, qos string) *v1.TrainInferJob {
	j := &v1.TrainInferJob{
		Metadata: v1.ObjectMeta{Name: "j", Namespace: "ns"},
		Spec: v1.JobSpec{
			WorkloadKind:       v1.WorkloadOffline,
			Queue:              "silver-queue",
			QoSClass:           qos,
			ModelRef:           v1.ModelRef{Name: "m", Digest: strings.Repeat("c", 64)},
			EngineMatrixRef:    v1.EngineMatrixRef{Name: "matrix", Version: "1"},
			CheckpointStoreRef: "store",
			Trainer:            &v1.EngineConfig{Engine: "reference-torch"},
			Resources:          v1.Resources{Nodes: nodes, GPUsPerNode: gpus, GPUClass: "gpu-a"},
			Run:                v1.RunSpec{MaxSteps: 10, GlobalBatchSize: 8},
			Checkpoint:         v1.CheckpointSpec{EverySteps: 5, MaxAgeSeconds: 60, Retention: 3},
		},
	}
	return j
}

func TestBuildGangGold(t *testing.T) {
	g, err := BuildGang(job(8, 2, v1.QoSGold))
	if err != nil {
		t.Fatalf("build gang: %v", err)
	}
	if g.MinMembers != 16 {
		t.Fatalf("MinMembers = %d, want 16 (2 nodes x 8 gpus)", g.MinMembers)
	}
	if g.Preemptible {
		t.Fatal("gold must not be preemptible")
	}
}

func TestBuildGangSilverIsCheckpointPreemptible(t *testing.T) {
	g, err := BuildGang(job(1, 1, v1.QoSSilver))
	if err != nil {
		t.Fatalf("build gang: %v", err)
	}
	if !g.Preemptible || g.PreemptPolicy != "checkpoint" {
		t.Fatalf("silver must be checkpoint-preemptible: %v %q", g.Preemptible, g.PreemptPolicy)
	}
}

func TestAdmitSufficientCapacity(t *testing.T) {
	g, _ := BuildGang(job(8, 2, v1.QoSGold))
	q := &QueueCapacity{Name: "silver-queue", FreeGPUs: 16}
	if err := Admit(g, q); err != nil {
		t.Fatalf("admit: %v", err)
	}
}

func TestAdmitGangSuspendsWhenRanksMissing(t *testing.T) {
	g, _ := BuildGang(job(8, 2, v1.QoSGold))
	q := &QueueCapacity{Name: "silver-queue", FreeGPUs: 8} // 只有一半节点
	err := Admit(g, q)
	if err == nil {
		t.Fatal("gang with missing ranks must be suspended")
	}
	if !strings.Contains(err.Error(), "suspend") {
		t.Fatalf("expected suspend message, got %v", err)
	}
	if !SuspendStart(8, g) {
		t.Fatal("SuspendStart must be true with 8/16 ready ranks")
	}
	if SuspendStart(16, g) {
		t.Fatal("SuspendStart must be false with all ranks ready")
	}
}

func TestAdmitQueueMismatch(t *testing.T) {
	g, _ := BuildGang(job(1, 1, v1.QoSSilver))
	if err := Admit(g, &QueueCapacity{Name: "other-queue", FreeGPUs: 8}); err == nil {
		t.Fatal("queue mismatch must be rejected")
	}
	if err := Admit(g, nil); err == nil {
		t.Fatal("unknown queue must be rejected")
	}
}

func TestAdmitQoSPolicy(t *testing.T) {
	g, _ := BuildGang(job(1, 1, v1.QoSGold))
	q := &QueueCapacity{
		Name: "silver-queue", FreeGPUs: 8,
		QoSCheck: func(class string) bool { return class == v1.QoSSilver },
	}
	if err := Admit(g, q); err == nil {
		t.Fatal("gold in silver-only queue must be rejected")
	}
}
