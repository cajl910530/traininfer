package tidal

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ---------------------------------------------------------------------------
// Tidal recovery idempotency (L2, see docs/TEST-ARCHITECTURE.md §3 链路 3).
//
// Three invariants:
//  1. First recovery scales 2→5; a second reconcile at the same load sees 5→5
//     (no re-scale) — idempotent scaling.
//  2. First recovery sets the Silver freeze gate; a second sees it already set
//     (no change, no error) — idempotent freeze.
//  3. A handoff that crashes mid-flight (a checkpoint exists) resumes from the
//     interrupted phase without re-running already-completed phases.
// ---------------------------------------------------------------------------

// TestTidalRecoveryScalingIdempotent: first recovery scales 2→5; a second
// reconcile at the same load keeps replicas at 5 (no re-scale).
func TestTidalRecoveryScalingIdempotent(t *testing.T) {
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)
	ctx := context.Background()

	// Initial state: 2 ready replicas, high load 50 RPS.
	dep := newTestDeployment("infer-svc", 2, 2, "50")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(ctx, dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i := 30; i >= 1; i-- {
		r.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}

	// First recovery: scale-up 2 → 5 (need = ceil(50/10) - 2 = 3).
	if err := r.reconcile(ctx); err != nil {
		t.Fatalf("first recovery: %v", err)
	}
	got, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 5 {
		t.Fatalf("after first recovery expected replicas 5, got %v", got.Spec.Replicas)
	}
	firstReplicas := int32Value(got.Spec.Replicas)

	// Simulate a crash-and-restart: a NEW reconciler shares the same fake
	// client (cluster state persists) but starts with a fresh in-memory state
	// (zero LastScaleAt / Seq), exactly as a restarted controller process would.
	r2, _ := newTestReconciler(t, policy)
	// Re-seed the high-load history window (a restarted process re-collects).
	for i := 30; i >= 1; i-- {
		r2.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}

	// Second recovery: the deployment is already at 5 (target satisfied) → no
	// re-scale. The execute path's idempotency guard (current >= satisfied)
	// and the evaluator (need < 1) both prevent a second scale.
	if err := r2.reconcile(ctx); err != nil {
		t.Fatalf("second recovery: %v", err)
	}
	got2, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got2.Spec.Replicas == nil {
		t.Fatal("spec.replicas is nil after second recovery")
	}
	if *got2.Spec.Replicas != firstReplicas {
		t.Fatalf("second recovery must be idempotent: expected replicas %d, got %d",
			firstReplicas, *got2.Spec.Replicas)
	}
}

// TestTidalRecoveryFreezeGateIdempotent: first recovery sets the Silver freeze
// gate; a second recovery sees it already frozen (no change, no error).
func TestTidalRecoveryFreezeGateIdempotent(t *testing.T) {
	r, client := newTestReconciler(t, nil)
	ctx := context.Background()

	// First recovery: set the freeze gate.
	if err := r.setFreezeGate(ctx, true); err != nil {
		t.Fatalf("first freeze: %v", err)
	}
	cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, FreezeConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get freeze configmap: %v", err)
	}
	if cm.Data["status"] != "frozen" {
		t.Fatalf("expected status=frozen after first set, got %q", cm.Data["status"])
	}
	firstFrozenAt := cm.Data["frozenAt"]
	if firstFrozenAt == "" {
		t.Fatal("expected frozenAt to be set on first freeze")
	}

	// Second recovery (simulated restart via a new reconciler on the same
	// cluster): the gate is already frozen → idempotent no-change.
	r2, _ := newTestReconciler(t, nil)
	if err := r2.setFreezeGate(ctx, true); err != nil {
		t.Fatalf("second freeze (idempotent): %v", err)
	}
	cm2, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, FreezeConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get freeze configmap after second set: %v", err)
	}
	if cm2.Data["status"] != "frozen" {
		t.Fatalf("expected status=frozen after second set, got %q", cm2.Data["status"])
	}
	// Idempotent path must not rewrite frozenAt (no change).
	if cm2.Data["frozenAt"] != firstFrozenAt {
		t.Fatalf("second freeze must not change frozenAt: first=%q second=%q",
			firstFrozenAt, cm2.Data["frozenAt"])
	}
}

// TestTidalRecoveryResumesFromCheckpoint: a handoff that crashed mid-flight
// (a checkpoint exists with two phases completed) resumes from the interrupted
// phase without re-running the already-completed phases.
func TestTidalRecoveryResumesFromCheckpoint(t *testing.T) {
	dir := t.TempDir()
	store := NewFileCheckpointStore(dir)
	const decisionID = "rec-0001"
	const direction = DirectionToInference

	phases := DirectionPhases(direction) // 5 phases
	if len(phases) != 5 {
		t.Fatalf("expected 5 phases, got %d", len(phases))
	}
	// Crash after phases[0] and phases[1] completed: the checkpoint exists with
	// those two marked done; phases[2..] never ran.
	seed := &HandoffCheckpoint{
		DecisionID:  decisionID,
		Direction:   direction,
		Status:      StatusInProgress,
		Phase:       phases[1],
		PhaseIndex:  1,
		TotalPhases: len(phases),
		Attempt:     1,
		UpdatedAt:   time.Now(),
		PhaseData:   map[string]string{phases[0]: "done0", phases[1]: "done1"},
	}
	if err := store.Save(seed); err != nil {
		t.Fatal(err)
	}

	// Executor counts how many times each phase actually runs. Completed phases
	// must be skipped (not re-run); the remaining phases must run exactly once.
	ran := map[string]int{}
	erroredOnce := false
	exec := handoffFunc(func(phase string, _ map[string]string) (map[string]string, error) {
		ran[phase]++
		// The interrupted phase (first not-done phase) fails once on the
		// resumed run, then succeeds — proving a mid-flight crash is handled.
		if phase == phases[2] && !erroredOnce {
			erroredOnce = true
			return nil, errors.New("simulated crash mid-handoff")
		}
		return map[string]string{"output": "ok:" + phase}, nil
	})

	nowFunc := func() time.Time { return time.Now() }

	// --- First recovery run: resumes from phases[2], which crashes. ---
	if _, err := RunHandoff(store, decisionID, direction, exec, nowFunc); err == nil {
		t.Fatal("first recovery run should return the crash error (checkpoint preserved)")
	}

	// Already-completed phases must NOT have re-run in run 1.
	for _, p := range []string{phases[0], phases[1]} {
		if ran[p] != 0 {
			t.Fatalf("phase %q already completed but re-ran %d times (not idempotent)", p, ran[p])
		}
	}
	// The interrupted phase ran once and crashed.
	if ran[phases[2]] != 1 {
		t.Fatalf("interrupted phase %q should have run once in run 1, ran %d", phases[2], ran[phases[2]])
	}
	// Phases after the interrupted one did not run in run 1.
	for _, p := range []string{phases[3], phases[4]} {
		if ran[p] != 0 {
			t.Fatalf("phase %q should not have run in run 1, ran %d", p, ran[p])
		}
	}

	// The checkpoint is preserved for the next recovery: status in_progress,
	// LastError recorded, and the previously-completed phase data intact.
	cp, err := store.Load(decisionID)
	if err != nil {
		t.Fatalf("load checkpoint after crash: %v", err)
	}
	if cp == nil {
		t.Fatal("checkpoint should be preserved after a mid-flight error")
	}
	if cp.Status != StatusInProgress {
		t.Fatalf("expected status in_progress after crash, got %q", cp.Status)
	}
	if cp.LastError == "" {
		t.Fatal("expected LastError to be recorded after the crash")
	}
	// Only the completed phases (0,1) have their completion marker in
	// PhaseData; the interrupted phase (2) crashed and was NOT marked complete
	// (so the next recovery run re-runs it).
	for _, p := range []string{phases[0], phases[1]} {
		if _, ok := cp.PhaseData[p]; !ok {
			t.Fatalf("completed phase %q data must be preserved in the checkpoint", p)
		}
	}
	if _, ok := cp.PhaseData[phases[2]]; ok {
		t.Fatal("interrupted phase must NOT be marked complete in the checkpoint")
	}

	// --- Second recovery run (post-crash restart): resumes from phases[3]. ---
	final, err := RunHandoff(store, decisionID, direction, exec, nowFunc)
	if err != nil {
		t.Fatalf("second recovery run should complete: %v", err)
	}
	if final.Status != StatusCompleted {
		t.Fatalf("expected final status completed, got %q", final.Status)
	}

	// Already-completed phases (0,1) must still not have re-run; the interrupted
	// phase (2) ran exactly once total (in run 1); phases 3,4 ran once each
	// (in run 2).
	for _, p := range []string{phases[0], phases[1]} {
		if ran[p] != 0 {
			t.Fatalf("phase %q re-ran in run 2 (not idempotent)", p)
		}
	}
	// The interrupted phase ran twice total: once in run 1 (crashed) and once
	// in run 2 (succeeded on re-run). This is correct recovery behavior — the
	// phase was not marked complete after the crash, so it is re-run.
	if ran[phases[2]] != 2 {
		t.Fatalf("interrupted phase %q should have run twice total (crash + re-run), ran %d",
			phases[2], ran[phases[2]])
	}
	for _, p := range []string{phases[3], phases[4]} {
		if ran[p] != 1 {
			t.Fatalf("phase %q should have run exactly once in run 2, ran %d", p, ran[p])
		}
	}

	// Checkpoint cleaned up after completion.
	if finalCP, err := store.Load(decisionID); err != nil || finalCP != nil {
		t.Fatalf("checkpoint should be deleted after completion (err=%v, cp=%v)", err, finalCP)
	}
}

// handoffFunc adapts a plain function to the HandoffExecutor interface.
type handoffFunc func(phase string, data map[string]string) (map[string]string, error)

func (f handoffFunc) Run(phase string, data map[string]string) (map[string]string, error) {
	return f(phase, data)
}
