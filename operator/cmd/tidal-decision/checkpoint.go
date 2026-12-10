package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"time"

	"traininfer.io/operator/internal/tidal"
)

const checkpointRequestAnnotation = "traininfer.io/checkpoint-request"

type trainingJob struct {
	Metadata struct {
		Name, UID, ResourceVersion string
		DeletionTimestamp          *time.Time
		Labels, Annotations        map[string]string
	}
	Spec struct {
		QoSClass  string
		Resources struct {
			GPUClass string
			Nodes    int
		}
	}
	Status struct {
		Phase, CheckpointRequestID string
		Retries, ResumeCount       int
	}
}

type checkpointRequest struct {
	ID       string `json:"id"`
	Attempt  string `json:"attempt"`
	Deadline int64  `json:"deadline"`
}

func buildCheckpointRequest(job trainingJob, pool string, decision tidal.Decision, now int64) (checkpointRequest, error) {
	if job.Metadata.UID != decision.PreemptTarget || job.Metadata.DeletionTimestamp != nil ||
		job.Metadata.Labels["traininfer.io/checkpoint-capable"] != "true" ||
		job.Spec.QoSClass != "Silver" || job.Spec.Resources.GPUClass != pool ||
		job.Status.Phase != "Running" || job.Spec.Resources.Nodes != 1 || decision.PreemptDeadS <= 0 {
		return checkpointRequest{}, errors.New("training job is not eligible for this checkpoint request")
	}
	attempt := fmt.Sprintf("ti-%s-%d", job.Metadata.UID, job.Status.Retries)
	if job.Status.ResumeCount > 0 {
		attempt += fmt.Sprintf("-r%d", job.Status.ResumeCount)
	}
	return checkpointRequest{ID: decision.ID, Attempt: attempt, Deadline: now + int64(decision.PreemptDeadS)}, nil
}

func publishCheckpoint(kubeContext, namespace, pool string, decision tidal.Decision, direct bool, persisted ...checkpointRequest) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	flags := []string{"--context", kubeContext, "-n", namespace, "--request-timeout=8s"}
	resource := "traininferjobs.traininfer.io"
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
	// 无 shell 注入面；参数源自 CRD 元数据（集群管理员控制），非终端用户输入。
	raw, err := exec.CommandContext(ctx, "kubectl", append(flags, "get", resource,
		"-l", "traininfer.io/checkpoint-capable=true", "-o", "json")...).Output()
	if err != nil {
		return fmt.Errorf("list checkpoint-capable jobs: %w", err)
	}
	var list struct{ Items []trainingJob }
	if err := json.Unmarshal(raw, &list); err != nil {
		return err
	}
	for _, job := range list.Items {
		if job.Metadata.UID != decision.PreemptTarget {
			continue
		}
		now := time.Now().Unix()
		request, err := buildCheckpointRequest(job, pool, decision, now)
		if err != nil {
			return err
		}
		if len(persisted) > 0 {
			saved := persisted[0]
			if saved.ID != request.ID || saved.Attempt != request.Attempt || saved.Deadline <= now {
				return errors.New("persisted checkpoint request has expired or its attempt changed")
			}
			request = saved
		}
		var previous checkpointRequest
		previousBody := []byte(job.Metadata.Annotations[checkpointRequestAnnotation])
		if json.Unmarshal(previousBody, &previous) == nil &&
			previous.Attempt == request.Attempt && (previous.ID == request.ID || previous.Deadline > now) {
			if direct && previous.ID == request.ID && previous.Deadline > now {
				return deliverCheckpoint(ctx, flags, previous, previousBody)
			}
			return nil
		}
		if job.Metadata.Name == "" || job.Metadata.ResourceVersion == "" {
			return errors.New("training job has no name or resource version")
		}
		body, err := json.Marshal(request)
		if err != nil {
			return err
		}
		// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
		// 无 shell 注入面；annotate 目标/注解值源自 CRD 元数据（集群管理员控制）。
		command := exec.CommandContext(ctx, "kubectl", append(flags, "annotate", resource,
			job.Metadata.Name, checkpointRequestAnnotation+"="+string(body), "--overwrite",
			"--resource-version="+job.Metadata.ResourceVersion)...)
		if output, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("publish checkpoint request: %w: %s", err, output)
		}
		if direct {
			return deliverCheckpoint(ctx, flags, request, body)
		}
		return nil
	}
	return errors.New("selected training job is missing or has not opted into checkpoint requests")
}

func releaseConfirmed(phase, acknowledged, expected string, pods int) bool {
	return expected != "" && phase == "Paused" && acknowledged == expected && pods == 0
}

func waitForRelease(kubeContext, namespace, pool string, decision tidal.Decision, budget time.Duration, persisted ...checkpointRequest) error {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	flags := []string{"--context", kubeContext, "-n", namespace, "--request-timeout=5s"}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
		// 无 shell 注入面；查询目标为固定资源类型 + 标签选择器，非终端用户输入。
		raw, err := exec.CommandContext(ctx, "kubectl", append(flags,
			"get", "traininferjobs.traininfer.io", "-l", "traininfer.io/checkpoint-capable=true", "-o", "json")...).Output()
		if err == nil {
			var jobs struct{ Items []trainingJob }
			if err := json.Unmarshal(raw, &jobs); err != nil {
				return err
			}
			for _, job := range jobs.Items {
				if job.Metadata.UID != decision.PreemptTarget {
					continue
				}
				if job.Spec.Resources.GPUClass != pool || job.Status.Phase == "Failed" {
					return errors.New("selected training job failed or moved to a different pool")
				}
				var request checkpointRequest
				if json.Unmarshal([]byte(job.Metadata.Annotations[checkpointRequestAnnotation]), &request) != nil ||
					request.ID != decision.ID || request.Attempt == "" ||
					job.Status.Phase != "Paused" || job.Status.CheckpointRequestID != request.ID ||
					(len(persisted) > 0 && request != persisted[0]) {
					continue
				}
				// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
				// 无 shell 注入面；标签选择器值源自 CRD 派生的 attempt 标识（集群管理员控制）。
				podJSON, err := exec.CommandContext(ctx, "kubectl", append(flags,
					"get", "pods", "-l", "traininfer.io/attempt="+request.Attempt, "-o", "json")...).Output()
				if err != nil {
					continue
				}
				var pods struct{ Items []json.RawMessage }
				if err := json.Unmarshal(podJSON, &pods); err != nil {
					return err
				}
				if releaseConfirmed(job.Status.Phase, job.Status.CheckpointRequestID, request.ID, len(pods.Items)) {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("training release was not confirmed for decision %s: %w", decision.ID, ctx.Err())
		case <-ticker.C:
		}
	}
}

// Deliver to the exact running trainer without waiting for ConfigMap volume refresh.
func deliverCheckpoint(ctx context.Context, flags []string, request checkpointRequest, body []byte) error {
	var pods struct {
		Items []struct {
			Metadata struct {
				Name              string
				DeletionTimestamp *time.Time
			}
			Status struct{ Phase string }
		}
	}
	if err := kubectlJSON(ctx, flags, &pods, "get", "pods", "-l",
		"traininfer.io/attempt="+request.Attempt, "-o", "json"); err != nil {
		return fmt.Errorf("read checkpoint recipient: %w", err)
	}
	if len(pods.Items) != 1 || pods.Items[0].Status.Phase != "Running" || pods.Items[0].Metadata.DeletionTimestamp != nil {
		return errors.New("direct checkpoint requires one running trainer Pod")
	}
	patch, err := json.Marshal(map[string]map[string]string{
		"data": {"checkpoint-request": string(body)},
	})
	if err != nil {
		return err
	}
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
	// 无 shell 注入面；patch 目标/内容源自 CRD 派生的检查点请求（集群管理员控制）。
	if output, err := exec.CommandContext(ctx, "kubectl", append(flags, "patch", "configmap",
		request.Attempt, "--type=merge", "-p", string(patch))...).CombinedOutput(); err != nil {
		return fmt.Errorf("record checkpoint delivery: %w: %s", err, output)
	}
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell；
	// 远程命令为固定字面量脚本（umask/mktemp/cat/mv），不拼接任何外部输入，
	// pod 名源自集群 API 返回（管理员控制），无注入面。
	command := exec.CommandContext(ctx, "kubectl", append(flags, "exec", "-i", pods.Items[0].Metadata.Name,
		"-c", "trainer", "--", "/bin/sh", "-ec",
		`umask 077; temp=$(mktemp /tmp/traininfer-checkpoint.XXXXXX); cat > "$temp"; mv "$temp" /tmp/traininfer-checkpoint-request`)...)
	command.Stdin = bytes.NewReader(body)
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("direct checkpoint delivery: %w: %s", err, output)
	}
	return nil
}
