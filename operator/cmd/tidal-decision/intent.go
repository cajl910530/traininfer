package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"time"
)

const releaseIntentAnnotation = "traininfer.io/inference-release-intent"

type inferenceReleaseIntent struct {
	Pool, DeploymentUID, GateUID, FreezeTimestamp string
	DrainDecisionID                               string `json:",omitempty"`
	Generation                                    int64
	Target                                        int
}

func (intent inferenceReleaseIntent) matches(live inferenceDeployment, pool string) bool {
	return intent.Pool == pool && intent.DeploymentUID != "" && intent.DeploymentUID == live.Metadata.UID &&
		intent.Generation > 0 && intent.Generation == live.Metadata.Generation && intent.Target > 0 &&
		intent.Target == live.Spec.Replicas && intent.GateUID != "" && intent.FreezeTimestamp != ""
}

func scaleDownWithIntent(ctx context.Context, flags []string, name string, live inferenceDeployment, intent inferenceReleaseIntent) error {
	encoded, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/resourceVersion", "value": live.Metadata.ResourceVersion},
		{"op": "add", "path": "/metadata/annotations/traininfer.io~1inference-release-intent", "value": string(encoded)},
		{"op": "replace", "path": "/spec/replicas", "value": intent.Target},
	})
	if err != nil {
		return err
	}
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
	// 无 shell 注入面；patch 体为受控的 JSON Patch（推理缩容意图），目标为受控 Deployment。
	if output, err := exec.CommandContext(ctx, "kubectl", append(flags, "patch", "deployment",
		name, "--type=json", "-p", string(patch))...).CombinedOutput(); err != nil {
		return fmt.Errorf("record and apply inference scale-down: %w: %s", err, output)
	}
	return nil
}

func recoverInferenceRelease(kubeContext, namespace, pool, name string, budget time.Duration) (inferenceReleaseIntent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	flags := []string{"--context", kubeContext, "-n", namespace, "--request-timeout=8s"}
	live, err := readInferenceDeployment(ctx, flags, pool, name)
	if err != nil {
		return inferenceReleaseIntent{}, err
	}
	var intent inferenceReleaseIntent
	if json.Unmarshal([]byte(live.Metadata.Annotations[releaseIntentAnnotation]), &intent) != nil || !intent.matches(live, pool) {
		return inferenceReleaseIntent{}, errors.New("no pending release intent matches this deployment generation and replica target")
	}
	return intent, waitForInferenceRelease(flags, name, pool, frozenGate{uid: intent.GateUID, timestamp: intent.FreezeTimestamp},
		intent.DeploymentUID, intent.Generation, intent.Target, budget)
}
