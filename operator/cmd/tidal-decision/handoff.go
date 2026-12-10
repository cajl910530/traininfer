package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"time"

	"traininfer.io/operator/internal/tidal"
)

const handoffIntentAnnotation = "traininfer.io/training-handoff-intent"

type trainingHandoffIntent struct {
	Pool, DeploymentUID, GateUID, FreezeTimestamp string
	FreezeEpoch                                   string
	Generation                                    int64
	Baseline, Target                              int
	Decision                                      tidal.Decision
	Request                                       checkpointRequest
	Direct                                        bool
}

func (intent trainingHandoffIntent) stage(live inferenceDeployment, pool string) string {
	if intent.Pool != pool || intent.DeploymentUID == "" || intent.DeploymentUID != live.Metadata.UID ||
		intent.Generation < 1 || intent.Target <= intent.Baseline || intent.Baseline < 0 ||
		intent.GateUID == "" || intent.FreezeTimestamp == "" || intent.Request.ID == "" ||
		intent.Decision.ID != intent.Request.ID || intent.Decision.PreemptTarget == "" ||
		intent.Request.Attempt == "" || intent.Request.Deadline <= 0 {
		return ""
	}
	if live.Metadata.Generation == intent.Generation && live.Spec.Replicas == intent.Baseline {
		return "pending"
	}
	if live.Metadata.Generation == intent.Generation+1 && live.Spec.Replicas == intent.Target {
		return "scaled"
	}
	return ""
}

func handoffFlags(kubeContext, namespace string) []string {
	return []string{"--context", kubeContext, "-n", namespace, "--request-timeout=8s"}
}

func findTrainingJob(ctx context.Context, flags []string, uid string) (trainingJob, error) {
	var list struct{ Items []trainingJob }
	if err := kubectlJSON(ctx, flags, &list, "get", "traininferjobs.traininfer.io",
		"-l", "traininfer.io/checkpoint-capable=true", "-o", "json"); err != nil {
		return trainingJob{}, err
	}
	for _, job := range list.Items {
		if job.Metadata.UID == uid {
			return job, nil
		}
	}
	return trainingJob{}, errors.New("selected training job not found")
}

func readTrainingHandoff(live inferenceDeployment) (trainingHandoffIntent, error) {
	var intent trainingHandoffIntent
	err := json.Unmarshal([]byte(live.Metadata.Annotations[handoffIntentAnnotation]), &intent)
	return intent, err
}

func persistTrainingHandoff(kubeContext, namespace, pool, deployment string, maximum int, result response, direct bool) (trainingHandoffIntent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	flags := handoffFlags(kubeContext, namespace)
	live, err := readInferenceDeployment(ctx, flags, pool, deployment)
	if err != nil {
		return trainingHandoffIntent{}, err
	}
	if !handoffNeeded(result.ObservedReadyReplicas, live.Status.ReadyReplicas, live.Spec.Replicas, maximum) {
		return trainingHandoffIntent{}, errors.New("inference capacity changed before the handoff")
	}
	job, err := findTrainingJob(ctx, flags, result.Decision.PreemptTarget)
	if err != nil {
		return trainingHandoffIntent{}, err
	}
	request, err := buildCheckpointRequest(job, pool, *result.Decision, time.Now().Unix())
	if err != nil {
		return trainingHandoffIntent{}, err
	}
	gate, err := readFrozenGate(ctx, flags, pool, time.Now())
	if err != nil {
		return trainingHandoffIntent{}, err
	}
	decision := *result.Decision
	scalable := decision
	scalable.PreemptTarget = ""
	target := scaleTarget(scalable, live.Status.ReadyReplicas, live.Spec.Replicas, maximum)
	intent := trainingHandoffIntent{Pool: pool, DeploymentUID: live.Metadata.UID,
		GateUID: gate.uid, FreezeTimestamp: gate.timestamp, FreezeEpoch: gate.epoch, Generation: live.Metadata.Generation + 1,
		Baseline: live.Spec.Replicas, Target: target, Decision: decision, Request: request, Direct: direct}
	expected := live
	expected.Metadata.Generation = intent.Generation
	if intent.stage(expected, pool) != "pending" {
		return trainingHandoffIntent{}, errors.New("cannot persist an incomplete training handoff")
	}
	body, err := json.Marshal(intent)
	if err != nil {
		return trainingHandoffIntent{}, err
	}
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
	// 无 shell 注入面；annotate 目标为受控 Deployment，注解体为序列化的交接意图。
	command := exec.CommandContext(ctx, "kubectl", append(flags, "annotate", "deployment", deployment,
		handoffIntentAnnotation+"="+string(body), "--overwrite", "--resource-version="+live.Metadata.ResourceVersion)...)
	if output, err := command.CombinedOutput(); err != nil {
		return trainingHandoffIntent{}, fmt.Errorf("persist training handoff: %w: %s", err, output)
	}
	updated, err := readInferenceDeployment(ctx, flags, pool, deployment)
	if err != nil {
		return trainingHandoffIntent{}, err
	}
	recorded, err := readTrainingHandoff(updated)
	if err != nil || recorded != intent || intent.stage(updated, pool) != "pending" {
		return trainingHandoffIntent{}, errors.New("deployment generation changed while recording training handoff")
	}
	return intent, nil
}

func handoffFreezeMatches(gate frozenGate, intent trainingHandoffIntent) bool {
	if gate.uid != intent.GateUID {
		return false
	}
	if intent.FreezeEpoch != "" {
		return gate.epoch == intent.FreezeEpoch
	}
	// Legacy intents captured the assertion before epochs were added.
	return gate.timestamp == intent.FreezeTimestamp || gate.epoch == intent.FreezeTimestamp
}

func verifyHandoffGate(ctx context.Context, flags []string, pool string, intent trainingHandoffIntent) error {
	gate, err := readFrozenGate(ctx, flags, pool, time.Now())
	if err != nil {
		return err
	}
	if !handoffFreezeMatches(gate, intent) {
		return errors.New("training freeze changed; previous handoff cannot be replayed")
	}
	return nil
}

func finishTrainingScale(kubeContext, namespace, pool, name string, intent trainingHandoffIntent, readyBudget time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	flags := handoffFlags(kubeContext, namespace)
	live, err := readInferenceDeployment(ctx, flags, pool, name)
	if err != nil {
		return err
	}
	stored, err := readTrainingHandoff(live)
	if err != nil || stored != intent {
		return errors.New("persisted training handoff changed")
	}
	stage := intent.stage(live, pool)
	if stage == "" {
		return errors.New("deployment changed during the training handoff")
	}
	if stage == "pending" {
		if err := verifyHandoffGate(ctx, flags, pool, intent); err != nil {
			return err
		}
		// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
		// 无 shell 注入面；scale 参数均为整数/受控 resourceVersion，非终端用户输入。
		command := exec.CommandContext(ctx, "kubectl", append(flags, "scale", "deployment", name,
			fmt.Sprintf("--current-replicas=%d", intent.Baseline), "--resource-version="+live.Metadata.ResourceVersion,
			fmt.Sprintf("--replicas=%d", intent.Target))...)
		if output, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("apply persisted inference scale: %w: %s", err, output)
		}
	}
	if readyBudget > 0 {
		return waitForInferenceReady(flags, pool, name, intent.DeploymentUID, intent.Generation+1, intent.Target, readyBudget)
	}
	return nil
}

func recoverTrainingHandoff(kubeContext, namespace, pool, name string, budget time.Duration) (trainingHandoffIntent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	flags := handoffFlags(kubeContext, namespace)
	live, err := readInferenceDeployment(ctx, flags, pool, name)
	if err != nil {
		return trainingHandoffIntent{}, err
	}
	intent, err := readTrainingHandoff(live)
	if err != nil || intent.stage(live, pool) == "" {
		return trainingHandoffIntent{}, errors.New("no matching training handoff intent")
	}
	if intent.stage(live, pool) == "pending" {
		if err := verifyHandoffGate(ctx, flags, pool, intent); err != nil {
			return trainingHandoffIntent{}, err
		}
		job, err := findTrainingJob(ctx, flags, intent.Decision.PreemptTarget)
		if err != nil {
			return trainingHandoffIntent{}, err
		}
		var published checkpointRequest
		matchingRequest := json.Unmarshal([]byte(job.Metadata.Annotations[checkpointRequestAnnotation]), &published) == nil &&
			published == intent.Request
		if job.Status.Phase == "Running" && (!matchingRequest || intent.Request.Deadline > time.Now().Unix()) {
			if err := publishCheckpoint(kubeContext, namespace, pool, intent.Decision, intent.Direct, intent.Request); err != nil {
				return trainingHandoffIntent{}, err
			}
		}
		if err := waitForRelease(kubeContext, namespace, pool, intent.Decision, budget, intent.Request); err != nil {
			return trainingHandoffIntent{}, err
		}
	}
	return intent, finishTrainingScale(kubeContext, namespace, pool, name, intent, budget)
}
