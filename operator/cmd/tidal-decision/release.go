package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"time"
)

type restorationRecord struct {
	DecisionID  string             `json:"decisionId"`
	Deployment  string             `json:"deployment"`
	CompletedAt time.Time          `json:"completedAt"`
	Restoration *restorationTiming `json:"restoration,omitempty"`
	FailedStage string             `json:"failedStage,omitempty"`
}

func publishRestoration(kubeContext, namespace, pool string, record restorationRecord) error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	flags := []string{"--context", kubeContext, "-n", namespace, "--request-timeout=5s"}
	const gateName = "traininfer-tidal-admission"
	key := "tidal-restoration.traininfer.io/" + pool
	var gate struct {
		Metadata struct {
			ResourceVersion string
			Annotations     map[string]string
		}
	}
	if err := kubectlJSON(ctx, flags, &gate, "get", "configmap", gateName, "-o", "json"); err != nil {
		return err
	}
	var previous restorationRecord
	if json.Unmarshal([]byte(gate.Metadata.Annotations[key]), &previous) == nil &&
		!record.CompletedAt.After(previous.CompletedAt) {
		return nil
	}
	if gate.Metadata.ResourceVersion == "" {
		return fmt.Errorf("training gate has no resource version")
	}
	body, err := json.Marshal(record)
	if err != nil {
		return err
	}
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
	// 无 shell 注入面；annotate 目标为固定门禁 ConfigMap，注解体为序列化的恢复记录。
	command := exec.CommandContext(ctx, "kubectl", append(flags, "annotate", "configmap", gateName,
		key+"="+string(body), "--overwrite", "--resource-version="+gate.Metadata.ResourceVersion)...)
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("annotate training gate: %w: %s", err, output)
	}
	return nil
}

type releasePod struct {
	Metadata struct{ DeletionTimestamp *time.Time }
	Status   struct {
		Conditions []struct{ Type, Status string }
	}
}

func inferenceReleaseConfirmed(target int, pods []releasePod) bool {
	if len(pods) != target {
		return false
	}
	for _, pod := range pods {
		if pod.Metadata.DeletionTimestamp != nil {
			return false
		}
		ready := false
		for _, condition := range pod.Status.Conditions {
			if condition.Type == "Ready" && condition.Status == "True" {
				ready = true
				break
			}
		}
		if !ready {
			return false
		}
	}
	return true
}

func inferenceReady(deployment inferenceDeployment, target int) bool {
	return deployment.Spec.Replicas == target &&
		deployment.Status.Replicas == target &&
		deployment.Status.ObservedGeneration >= deployment.Metadata.Generation &&
		deployment.Status.UpdatedReplicas >= target &&
		deployment.Status.AvailableReplicas >= target
}

func waitForInferenceReady(flags []string, pool, name, uid string, generation int64, target int, budget time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var lastReadError error
	for {
		deployment, err := readInferenceDeployment(ctx, flags, pool, name)
		lastReadError = err
		if err == nil {
			if deployment.Metadata.UID != uid || deployment.Metadata.Generation != generation ||
				deployment.Spec.Replicas != target {
				return fmt.Errorf("inference deployment changed while waiting for %d available replicas", target)
			}
			if inferenceReady(deployment, target) {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			if lastReadError != nil {
				// nolint:errorlint // lastReadError 是括号内的次要诊断信息（最近一次读取失败），
				// 非包装目标；包装目标是 ctx.Err()（已用 %w）。用 %w 会错误地把它变为可
				// errors.Is/As 的目标，语义不符。
				return fmt.Errorf("could not confirm %d available inference replicas: %w (last read: %v)", target, ctx.Err(), lastReadError)
			}
			return fmt.Errorf("could not confirm %d available inference replicas: %w", target, ctx.Err())
		case <-ticker.C:
		}
	}
}

func kubectlJSON(ctx context.Context, flags []string, output any, args ...string) error {
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
	// 无 shell 注入面；args 由各调用方以字面量/受控值构造，非终端用户输入。
	raw, err := exec.CommandContext(ctx, "kubectl", append(flags, args...)...).Output()
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, output)
}

type frozenGate struct {
	uid, timestamp, epoch string
}

func readFrozenGate(ctx context.Context, flags []string, pool string, observation time.Time) (frozenGate, error) {
	var gate struct {
		Metadata struct {
			UID         string
			Annotations map[string]string
		}
		Data map[string]string
	}
	if err := kubectlJSON(ctx, flags, &gate, "get", "configmap", "traininfer-tidal-admission", "-o", "json"); err != nil {
		return frozenGate{}, fmt.Errorf("read training gate: %w", err)
	}
	if gate.Data[pool] != "frozen" || gate.Metadata.UID == "" {
		return frozenGate{}, fmt.Errorf("training pool %s is not frozen or gate identity is missing", pool)
	}
	timestamp := gate.Metadata.Annotations["tidal-freeze.traininfer.io/"+pool]
	freezeAt, err := time.Parse(time.RFC3339Nano, timestamp)
	if err != nil || observation.IsZero() || freezeAt.After(observation) {
		return frozenGate{}, fmt.Errorf("training gate freeze is newer than the low-load observation or has no timestamp")
	}
	return frozenGate{uid: gate.Metadata.UID, timestamp: timestamp, epoch: gate.Metadata.Annotations[freezeEpochPrefix+pool]}, nil
}

func gateReleaseRecorded(ctx context.Context, flags []string, pool string, gate frozenGate, marker string) bool {
	var observed struct {
		Metadata struct {
			UID         string
			Annotations map[string]string
		}
		Data map[string]string
	}
	err := kubectlJSON(ctx, flags, &observed, "get", "configmap", "traininfer-tidal-admission", "-o", "json")
	_, stillFrozen := observed.Data[pool]
	return err == nil && !stillFrozen && observed.Metadata.UID == gate.uid &&
		observed.Metadata.Annotations["tidal-freeze.traininfer.io/"+pool] == gate.timestamp &&
		observed.Metadata.Annotations["tidal-release-intent.traininfer.io/"+pool] == marker
}

func waitForInferenceRelease(flags []string, name, pool string, gate frozenGate, uid string, generation int64, target int, budget time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		deployment, err := readInferenceDeployment(ctx, flags, pool, name)
		if err == nil && (deployment.Metadata.UID != uid || deployment.Metadata.Generation != generation ||
			deployment.Spec.Replicas != target) {
			return fmt.Errorf("inference deployment changed during scale-down; training admission remains frozen")
		}
		var pods struct {
			Items []releasePod
		}
		if err == nil && inferenceReady(deployment, target) &&
			kubectlJSON(ctx, flags, &pods, "get", "pods", "-l", "traininfer.io/model-service="+name, "-o", "json") == nil {
			if inferenceReleaseConfirmed(target, pods.Items) {
				latest, err := readInferenceDeployment(ctx, flags, pool, name)
				if err != nil || latest.Metadata.UID != uid || latest.Metadata.Generation != generation ||
					!inferenceReady(latest, target) {
					return fmt.Errorf("inference deployment could not be reconfirmed; training admission remains frozen")
				}
				marker := uid + "/" + strconv.FormatInt(generation, 10)
				patch, err := json.Marshal([]map[string]string{
					{"op": "test", "path": "/metadata/uid", "value": gate.uid},
					{"op": "test", "path": "/metadata/annotations/tidal-freeze.traininfer.io~1" + pool, "value": gate.timestamp},
					{"op": "test", "path": "/data/" + pool, "value": "frozen"},
					{"op": "remove", "path": "/data/" + pool},
					{"op": "add", "path": "/metadata/annotations/tidal-release-intent.traininfer.io~1" + pool, "value": marker},
					{"op": "add", "path": "/metadata/annotations/tidal-release.traininfer.io~1" + pool,
						"value": strconv.FormatInt(time.Now().Unix(), 10)},
				})
				if err != nil {
					return err
				}
				// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
				// 无 shell 注入面；patch 目标为固定门禁 ConfigMap，patch 体为序列化的 JSON 操作。
				command := exec.CommandContext(ctx, "kubectl", append(flags, "patch", "configmap",
					"traininfer-tidal-admission", "--type=json", "-p", string(patch))...)
				if output, err := command.CombinedOutput(); err != nil {
					if gateReleaseRecorded(ctx, flags, pool, gate, marker) {
						return nil
					}
					return fmt.Errorf("release training gate: %w: %s", err, output)
				}
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("inference release was not confirmed: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
