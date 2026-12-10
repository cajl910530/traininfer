package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"traininfer.io/operator/internal/tidal"
)

func TestEvaluateReturnsDecisionAndState(t *testing.T) {
	input := `{"context":{"now":"2026-11-26T10:00:00Z","readyReplicas":1,
		"rpsPerReplica":20,"monitoringOK":true,
		"window":[{"at":"2026-11-26T10:00:00Z","equivRPS":45}]},
		"state":{"seq":7}}`
	var output bytes.Buffer
	if err := evaluate(strings.NewReader(input), &output); err != nil {
		t.Fatal(err)
	}
	var result response
	if err := json.Unmarshal(output.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Decision.Action != tidal.ActionScaleUp || result.Decision.Replicas != 2 ||
		result.State.Seq != 8 || result.State.LastScaleAt.IsZero() {
		t.Fatalf("unexpected decision/state: %+v, %+v", result.Decision, result.State)
	}
}

func TestEvaluateRejectsFutureSamples(t *testing.T) {
	input := `{"context":{"now":"2026-11-26T10:00:00Z",
		"window":[{"at":"2026-11-26T10:00:01Z","equivRPS":45}]}}`
	if err := evaluate(strings.NewReader(input), &bytes.Buffer{}); err == nil {
		t.Fatal("expected future sample to be rejected")
	}
}

func TestRunPublishesFreezeForSpecifiedPool(t *testing.T) {
	input := `{"context":{"now":"2026-11-26T10:00:00Z","readyReplicas":1,
		"rpsPerReplica":20,"monitoringOK":true,
		"window":[{"at":"2026-11-26T10:00:00Z","equivRPS":45}]}}`
	input = strings.ReplaceAll(input, "2026-11-26T10:00:00Z", time.Now().UTC().Format(time.RFC3339Nano))
	var output bytes.Buffer
	published := false
	err := run(strings.NewReader(input), &output, "test-context", "train", "nvidia", 30*time.Second,
		func(ctx, ns, pool string) error {
			published = ctx == "test-context" && ns == "train" && pool == "nvidia"
			return nil
		})
	if err != nil || !published || output.Len() == 0 {
		t.Fatalf("expected scoped freeze and decision output: published=%v err=%v", published, err)
	}
}

func TestScaleTargetAvoidsDuplicateAndInFlightScale(t *testing.T) {
	d := tidal.Decision{Action: tidal.ActionScaleUp, Replicas: 3}
	if got := scaleTarget(d, 2, 2, 4); got != 4 {
		t.Fatalf("expected bounded target 4, got %d", got)
	}
	if got := scaleTarget(d, 2, 4, 8); got != 0 {
		t.Fatalf("must wait for existing scale, got %d", got)
	}
	d.PreemptTarget = "training"
	if got := scaleTarget(d, 2, 2, 8); got != 0 {
		t.Fatalf("must wait for preemption, got %d", got)
	}
}

func TestCheckpointRequestBindsResumeAttempt(t *testing.T) {
	job := trainingJob{}
	job.Metadata.UID = "uid"
	job.Metadata.Labels = map[string]string{"traininfer.io/checkpoint-capable": "true"}
	job.Spec.QoSClass = "Silver"
	job.Spec.Resources.GPUClass = "pool"
	job.Spec.Resources.Nodes = 1
	job.Status.Phase = "Running"
	job.Status.ResumeCount = 2
	job.Status.Retries = 1
	decision := tidal.Decision{ID: "d1", PreemptTarget: "uid", PreemptDeadS: 15}
	request, err := buildCheckpointRequest(job, "pool", decision, 100)
	if err != nil || request.Attempt != "ti-uid-1-r2" || request.Deadline != 115 {
		t.Fatalf("unexpected request: %+v, %v", request, err)
	}
	if _, err := buildCheckpointRequest(job, "other", decision, 100); err == nil {
		t.Fatal("expected rejection for another device pool")
	}
}

func TestReleaseRequiresMatchingCheckpointAndNoPods(t *testing.T) {
	if releaseConfirmed("Paused", "old", "current", 0) ||
		releaseConfirmed("Draining", "current", "current", 0) ||
		releaseConfirmed("Paused", "current", "current", 1) ||
		!releaseConfirmed("Paused", "current", "current", 0) {
		t.Fatal("release must require the requested checkpoint and complete pod removal")
	}
}

func TestScaleDownRequiresDrainForThisDecisionAndPreservesFloor(t *testing.T) {
	d := tidal.Decision{ID: "current", Action: tidal.ActionScaleDown, Replicas: -1}
	if got := scaleDownTarget(d, "old", 7, 8, 3, 3, 2); got != 0 {
		t.Fatalf("old drain confirmation allowed scale down: %d", got)
	}
	if got := scaleDownTarget(d, "current", 7, 8, 3, 3, 2); got != 2 {
		t.Fatalf("expected target 2, got %d", got)
	}
	if got := scaleDownTarget(d, "current", 7, 9, 3, 3, 2); got != 0 {
		t.Fatalf("stale drain generation allowed scale-down to %d", got)
	}
	if got := scaleDownTarget(d, "current", 7, 8, 2, 2, 2); got != 0 {
		t.Fatalf("must keep minimum replicas, got %d", got)
	}
}

func TestInferenceReleaseWaitsForReadySurvivorsAndTerminatingPods(t *testing.T) {
	var ready, pending releasePod
	ready.Status.Conditions = []struct{ Type, Status string }{{"Ready", "True"}}
	pending.Status.Conditions = []struct{ Type, Status string }{{"Ready", "False"}}
	terminating := ready
	now := time.Now()
	terminating.Metadata.DeletionTimestamp = &now
	if inferenceReleaseConfirmed(2, []releasePod{ready, pending}) ||
		inferenceReleaseConfirmed(2, []releasePod{ready, terminating}) ||
		inferenceReleaseConfirmed(2, []releasePod{ready, ready, terminating}) ||
		!inferenceReleaseConfirmed(2, []releasePod{ready, ready}) {
		t.Fatal("unexpected inference release confirmation")
	}
}

func TestRestorationBudgetIncludesTrainingReleaseAndInferenceRecovery(t *testing.T) {
	start := time.Unix(0, 0)
	released := start.Add(9 * time.Second)
	budget := 15 * time.Second
	ready := start.Add(budget)
	if got := measureRestoration(start, released, ready, budget); !got.WithinBudget ||
		got.TrainingReleaseMs != 9000 || got.InferenceRecoveryMs != 6000 || got.TotalMs != 15000 || got.BudgetMs != 15000 {
		t.Fatalf("unexpected restoration timing: %+v", got)
	}
	if measureRestoration(start, released, ready.Add(time.Nanosecond), budget).WithinBudget {
		t.Fatal("completion after the deadline cannot meet the budget even if the reported milliseconds round down")
	}
}

func TestInferenceReadyRequiresObservedGenerationAndAvailableReplicas(t *testing.T) {
	var deployment inferenceDeployment
	deployment.Metadata.Generation = 3
	deployment.Spec.Replicas = 2
	deployment.Status.Replicas = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.UpdatedReplicas = 2
	deployment.Status.AvailableReplicas = 2
	if inferenceReady(deployment, 2) {
		t.Fatal("status from an older generation cannot confirm readiness")
	}
	deployment.Status.ObservedGeneration = 3
	deployment.Status.AvailableReplicas = 1
	if inferenceReady(deployment, 2) {
		t.Fatal("all target replicas must be available")
	}
	deployment.Status.AvailableReplicas = 2
	deployment.Status.UpdatedReplicas = 1
	if inferenceReady(deployment, 2) {
		t.Fatal("old replicas alone cannot confirm readiness")
	}
	deployment.Status.UpdatedReplicas = 2
	if !inferenceReady(deployment, 2) {
		t.Fatal("expected the updated deployment to be available")
	}
}

func TestHandoffNeedsAnUnchangedDeploymentWithHeadroom(t *testing.T) {
	if handoffNeeded(2, 1, 1, 4) || handoffNeeded(2, 2, 3, 4) ||
		handoffNeeded(2, 2, 2, 2) || !handoffNeeded(2, 2, 2, 4) {
		t.Fatal("handoff must require matching ready capacity, no in-flight scale and room to grow")
	}
}

func TestFreshMetricsAreRequired(t *testing.T) {
	now := time.Now()
	samples := []tidal.LoadSample{{At: now.Add(-31 * time.Second), EquivRPS: 10}}
	if metricsFresh(samples, now, 30*time.Second) {
		t.Fatal("stale samples must not enable handoff")
	}
	samples[0].At = now
	if !metricsFresh(samples, now, 30*time.Second) {
		t.Fatal("current sample should be accepted")
	}
	samples[0].At = now.Add(time.Second)
	if metricsFresh(samples, now, 30*time.Second) {
		t.Fatal("future sample must not enable handoff")
	}
}

func TestLiveMetricsFeedsDecisionAndFailsClosed(t *testing.T) {
	available := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !available {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{
			"window": []tidal.LoadSample{{At: time.Now().UTC(), EquivRPS: 45}},
		})
	}))
	defer server.Close()
	for _, expected := range []string{tidal.ActionScaleUp, tidal.ActionFreeze} {
		input, err := withLiveMetrics(strings.NewReader(`{"context":{"readyReplicas":1,"rpsPerReplica":20}}`),
			server.URL, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var output bytes.Buffer
		if err := evaluate(input, &output); err != nil {
			t.Fatal(err)
		}
		var result response
		if err := json.Unmarshal(output.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if result.Decision.Action != expected || !result.Decision.FreezeSilver {
			t.Fatalf("expected %s, got %+v", expected, result.Decision)
		}
		available = false
	}
}

func TestRunRejectsStaleSnapshotBeforePublishing(t *testing.T) {
	input := `{"context":{"now":"2020-01-01T10:00:00Z","monitoringOK":false}}`
	var output bytes.Buffer
	published := false
	err := run(strings.NewReader(input), &output, "test-context", "train", "nvidia", 30*time.Second,
		func(_, _, _ string) error {
			published = true
			return nil
		})
	if err == nil || published || output.Len() != 0 {
		t.Fatalf("stale replay crossed write boundary: published=%v err=%v output=%s", published, err, output.String())
	}
	if err := evaluate(strings.NewReader(input), &output); err != nil {
		t.Fatalf("historical dry-run should remain supported: %v", err)
	}
}

func TestRunFreezesWhenManualLoadWindowHasGap(t *testing.T) {
	now := time.Now().UTC()
	payload, err := json.Marshal(request{Context: tidal.EvalContext{
		Now: now, MonitoringOK: true, ReadyReplicas: 1, RPSPerReplica: 20,
		Window: []tidal.LoadSample{{At: now.Add(-2 * time.Minute), EquivRPS: 45},
			{At: now, EquivRPS: 45}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run(bytes.NewReader(payload), &output, "test-context", "train", "nvidia", 30*time.Second,
		func(_, _, _ string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	var result response
	if err := json.Unmarshal(output.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Decision.Action != tidal.ActionFreeze || !result.Decision.FreezeSilver || result.Decision.Replicas != 0 {
		t.Fatalf("a refreshed sample after a gap should only freeze handoff: %+v", result.Decision)
	}
}

func TestReleaseIntentRejectsChangedDeployment(t *testing.T) {
	live := inferenceDeployment{}
	live.Metadata.UID = "original"
	live.Metadata.Generation = 9
	live.Spec.Replicas = 2
	intent := inferenceReleaseIntent{Pool: "pool", DeploymentUID: "original", Generation: 9,
		Target: 2, GateUID: "gate", FreezeTimestamp: "stamp"}
	if !intent.matches(live, "pool") || intent.matches(live, "other") {
		t.Fatal("release intent must bind the original pool")
	}
	live.Metadata.Generation++
	if intent.matches(live, "pool") {
		t.Fatal("a changed deployment generation invalidates recovery")
	}
	live.Metadata.Generation--
	live.Metadata.UID = "replacement"
	if intent.matches(live, "pool") {
		t.Fatal("a replacement deployment invalidates recovery")
	}
}

func TestTrainingHandoffDistinguishesPreScaleAndAlreadyApplied(t *testing.T) {
	live := inferenceDeployment{}
	live.Metadata.UID = "deployment"
	live.Metadata.Generation = 4
	live.Spec.Replicas = 2
	intent := trainingHandoffIntent{
		Pool: "pool", DeploymentUID: "deployment", GateUID: "gate", FreezeTimestamp: "stamp",
		Generation: 4, Baseline: 2, Target: 3,
		Decision: tidal.Decision{ID: "id", PreemptTarget: "job"},
		Request:  checkpointRequest{ID: "id", Attempt: "ti-job-0", Deadline: 100},
	}
	if got := intent.stage(live, "pool"); got != "pending" {
		t.Fatalf("before scale = %q", got)
	}
	live.Metadata.Generation++
	live.Spec.Replicas = 3
	if got := intent.stage(live, "pool"); got != "scaled" {
		t.Fatalf("already applied = %q", got)
	}
	live.Metadata.Generation++
	if got := intent.stage(live, "pool"); got != "" {
		t.Fatalf("unrelated newer generation allowed = %q", got)
	}
	live.Metadata.Generation--
	live.Metadata.UID = "replacement"
	if got := intent.stage(live, "pool"); got != "" {
		t.Fatalf("replacement deployment allowed = %q", got)
	}
}

func TestFreezeRefreshPreservesEpochButUpdatesAssertion(t *testing.T) {
	gate := trainingGate{Data: map[string]string{"gpu": "frozen", "other": "frozen"}}
	gate.Metadata.ResourceVersion = "42"
	gate.Metadata.Annotations = map[string]string{freezeTimestampPrefix + "gpu": "first"}
	patch := freezePatch(gate, "gpu", "second")
	if len(patch) != 4 || patch[0]["value"] != "42" ||
		patch[2]["value"] != "second" || patch[3]["value"] != "first" {
		t.Fatalf("expected CAS, new freshness, and legacy epoch: %+v", patch)
	}
	gate.Metadata.Annotations[freezeEpochPrefix+"gpu"] = "first"
	gate.Metadata.Annotations[freezeTimestampPrefix+"gpu"] = "second"
	if got := freezeEpoch(gate, "gpu", "third"); got != "first" {
		t.Fatalf("refresh replaced epoch with %q", got)
	}
	delete(gate.Data, "gpu")
	if got := freezeEpoch(gate, "gpu", "third"); got != "third" {
		t.Fatalf("thaw then refreeze must start a new epoch, got %q", got)
	}
}

func TestHandoffFreezeMatchesRefreshButRejectsNewCycle(t *testing.T) {
	intent := trainingHandoffIntent{GateUID: "gate", FreezeEpoch: "epoch-a", FreezeTimestamp: "first"}
	gate := frozenGate{uid: "gate", epoch: "epoch-a", timestamp: "later"}
	if !handoffFreezeMatches(gate, intent) {
		t.Fatal("a later assertion within the same freeze epoch invalidated recovery")
	}
	gate.epoch = "epoch-b"
	if handoffFreezeMatches(gate, intent) {
		t.Fatal("new freeze epoch must invalidate the earlier handoff")
	}
	intent.FreezeEpoch = ""
	gate.epoch = "first"
	if !handoffFreezeMatches(gate, intent) {
		t.Fatal("legacy handoff must match migrated stable epoch")
	}
}
