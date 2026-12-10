package v1

import (
	"strings"
	"testing"
)

func validRLJob() *TrainInferJob {
	return &TrainInferJob{
		APIVersion: "traininfer.io/v1",
		Kind:       "TrainInferJob",
		Metadata:   ObjectMeta{Name: "rl-job", Namespace: "default"},
		Spec: JobSpec{
			WorkloadKind:       WorkloadRL,
			Queue:              "gold-queue",
			QoSClass:           QoSGold,
			ModelRef:           ModelRef{Name: "qwen-0.5b", Digest: strings.Repeat("a", 64)},
			EngineMatrixRef:    EngineMatrixRef{Name: "matrix-cpu-ref", Version: "1"},
			CheckpointStoreRef: "shared-nfs",
			Trainer:            &EngineConfig{Engine: "reference-torch"},
			Rollout:            &EngineConfig{Engine: "reference-torch"},
			Reward:             &RewardConfig{Type: "rule"},
			Resources: Resources{
				Nodes: 1, GPUsPerNode: 1, GPUClass: "cpu",
				CPU: "8", Memory: "32Gi",
			},
			Run: RunSpec{
				MaxSteps: 100, Seed: 42, GlobalBatchSize: 32,
				RolloutGroupSize: 16, MaxResponseTokens: 64,
			},
			Checkpoint: CheckpointSpec{EverySteps: 10, MaxAgeSeconds: 60, Retention: 5},
		},
	}
}

func TestValidRLJob(t *testing.T) {
	if err := validRLJob().Validate(); err != nil {
		t.Fatalf("valid job rejected: %v", err)
	}
}

func TestRLRequiresEngines(t *testing.T) {
	j := validRLJob()
	j.Spec.Rollout = nil
	err := j.Validate()
	if err == nil || !strings.Contains(err.Error(), "trainer/rollout/reward") {
		t.Fatalf("expected RL engine requirement, got %v", err)
	}
}

func TestUnsupportedEngineRejected(t *testing.T) {
	j := validRLJob()
	j.Spec.Trainer.Engine = "custom-engine"
	if err := j.Validate(); err == nil || !strings.Contains(err.Error(), "unsupported engine") {
		t.Fatalf("expected unsupported engine error, got %v", err)
	}
}

func TestOfflineTrainMayOmitEngines(t *testing.T) {
	j := validRLJob()
	j.Spec.WorkloadKind = WorkloadOffline
	j.Spec.QoSClass = QoSSilver
	j.Spec.Trainer = nil
	j.Spec.Rollout = nil
	j.Spec.Reward = nil
	j.Spec.Run.RolloutGroupSize = 0
	if err := j.Validate(); err != nil {
		t.Fatalf("offline job rejected: %v", err)
	}
}

func TestBadDigestRejected(t *testing.T) {
	j := validRLJob()
	j.Spec.ModelRef.Digest = "not-a-sha256"
	if err := j.Validate(); err == nil {
		t.Fatal("invalid digest must be rejected")
	}
}

func TestGroupSizeMustBeAtLeastTwo(t *testing.T) {
	j := validRLJob()
	j.Spec.Run.RolloutGroupSize = 1
	if err := j.Validate(); err == nil {
		t.Fatal("rolloutGroupSize=1 must be rejected")
	}
}

func TestTPExceedingGPUsPerNodeRejected(t *testing.T) {
	j := validRLJob()
	j.Spec.Resources.GPUsPerNode = 1
	j.Spec.Parallelism = Parallelism{DP: 1, TP: 2, PP: 1}
	err := j.Validate()
	if err == nil || !strings.Contains(err.Error(), "tp") {
		t.Fatalf("TP > gpusPerNode must be rejected, got %v", err)
	}
}

func TestTidalPolicyDefaultsAndValidate(t *testing.T) {
	sp := &TidalPolicySpec{
		InferenceServiceRef: "svc",
		SilverQueueRef:      "silver-queue",
		MinReadyReplicas:    1,
	}
	d := sp.Defaults()
	if d.LowWatermark != 0.30 || d.HighWatermark != 0.75 {
		t.Fatalf("defaults wrong: low=%v high=%v", d.LowWatermark, d.HighWatermark)
	}
	if d.LowWindowSeconds != 900 || d.CooldownSeconds != 600 || d.RestoreBudgetS != 15 {
		t.Fatalf("time defaults wrong: window=%d cooldown=%d restore=%d",
			d.LowWindowSeconds, d.CooldownSeconds, d.RestoreBudgetS)
	}
	p := &TidalPolicy{Metadata: ObjectMeta{Name: "tp"}, Spec: *d}
	if err := p.Validate(); err != nil {
		t.Fatalf("default policy rejected: %v", err)
	}
	// 水位顺序错误。
	bad := *d
	bad.LowWatermark = 0.9
	bad.HighWatermark = 0.5
	if err := (&TidalPolicy{Metadata: ObjectMeta{Name: "tp"}, Spec: bad}).Validate(); err == nil {
		t.Fatal("low>high watermarks must be rejected")
	}
	// 缺少保底容量。
	nomin := *d
	nomin.MinReadyReplicas = 0
	if err := (&TidalPolicy{Metadata: ObjectMeta{Name: "tp"}, Spec: nomin}).Validate(); err == nil {
		t.Fatal("missing minReadyReplicas must be rejected")
	}
}

func TestInferenceServiceValidate(t *testing.T) {
	svc := &InferenceService{
		APIVersion: "traininfer.io/v1",
		Kind:       "InferenceService",
		Metadata:   ObjectMeta{Name: "svc", Namespace: "default"},
		Spec: InferenceServiceSpec{
			ModelRef:         ModelRef{Name: "m", Digest: strings.Repeat("b", 64)},
			EngineMatrixRef:  EngineMatrixRef{Name: "matrix-cpu-ref", Version: "1"},
			GPUClass:         "cpu",
			MinReadyReplicas: 1,
			MaxReplicas:      2,
		},
	}
	if err := svc.Validate(); err != nil {
		t.Fatalf("valid service rejected: %v", err)
	}
	svc.Spec.MinReadyReplicas = 0
	if err := svc.Validate(); err == nil {
		t.Fatal("minReadyReplicas=0 must be rejected (missing guaranteed capacity)")
	}
}
