package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"time"
)

const trainingGateName = "traininfer-tidal-admission"
const freezeTimestampPrefix = "tidal-freeze.traininfer.io/"
const freezeEpochPrefix = "tidal-freeze-epoch.traininfer.io/"

type trainingGate struct {
	Metadata struct {
		UID, ResourceVersion string
		Annotations          map[string]string
	}
	Data map[string]string
}

func freezeEpoch(gate trainingGate, pool, assertion string) string {
	if gate.Data[pool] != "frozen" {
		return assertion
	}
	if epoch := gate.Metadata.Annotations[freezeEpochPrefix+pool]; epoch != "" {
		return epoch
	}
	if legacy := gate.Metadata.Annotations[freezeTimestampPrefix+pool]; legacy != "" {
		return legacy
	}
	return assertion
}

func freezePatch(gate trainingGate, pool, assertion string) []map[string]any {
	patch := []map[string]any{{"op": "test", "path": "/metadata/resourceVersion", "value": gate.Metadata.ResourceVersion}}
	if gate.Data == nil {
		patch = append(patch, map[string]any{"op": "add", "path": "/data", "value": map[string]string{}})
	}
	if gate.Metadata.Annotations == nil {
		patch = append(patch, map[string]any{"op": "add", "path": "/metadata/annotations", "value": map[string]string{}})
	}
	return append(patch,
		map[string]any{"op": "add", "path": "/data/" + pool, "value": "frozen"},
		map[string]any{"op": "add", "path": "/metadata/annotations/tidal-freeze.traininfer.io~1" + pool, "value": assertion},
		map[string]any{"op": "add", "path": "/metadata/annotations/tidal-freeze-epoch.traininfer.io~1" + pool, "value": freezeEpoch(gate, pool, assertion)},
	)
}

func publishFreeze(kubeContext, namespace, pool string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	flags := handoffFlags(kubeContext, namespace)
	var mutationErr error
	for attempt := 0; attempt < 3; attempt++ {
		// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
		// 无 shell 注入面；查询目标为固定 ConfigMap 名称（常量），非终端用户输入。
		raw, err := exec.CommandContext(ctx, "kubectl", append(flags, "get", "configmap", trainingGateName,
			"--ignore-not-found", "-o", "json")...).Output()
		if err != nil {
			return fmt.Errorf("read training freeze: %w", err)
		}
		assertion := time.Now().UTC().Format(time.RFC3339Nano)
		var command *exec.Cmd
		if len(bytes.TrimSpace(raw)) == 0 {
			manifest := map[string]any{
				"apiVersion": "v1", "kind": "ConfigMap",
				"data": map[string]string{pool: "frozen"},
				"metadata": map[string]any{"name": trainingGateName, "namespace": namespace,
					"annotations": map[string]string{freezeTimestampPrefix + pool: assertion, freezeEpochPrefix + pool: assertion}},
			}
			body, err := json.Marshal(manifest)
			if err != nil {
				return err
			}
			// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
			// 无 shell 注入面；清单经 stdin 传入（非命令行拼接），内容为受控的冻结门禁。
			command = exec.CommandContext(ctx, "kubectl", append(flags, "create", "-f", "-")...)
			command.Stdin = bytes.NewReader(body)
		} else {
			var gate trainingGate
			if err := json.Unmarshal(raw, &gate); err != nil {
				return err
			}
			if gate.Metadata.ResourceVersion == "" {
				return errors.New("training freeze gate has no resourceVersion")
			}
			body, err := json.Marshal(freezePatch(gate, pool, assertion))
			if err != nil {
				return err
			}
			// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
			// 无 shell 注入面；patch 目标为固定 ConfigMap 名称，patch 体为受控的冻结门禁。
			command = exec.CommandContext(ctx, "kubectl", append(flags, "patch", "configmap", trainingGateName,
				"--type=json", "-p", string(body))...)
		}
		if output, err := command.CombinedOutput(); err != nil {
			mutationErr = fmt.Errorf("publish training freeze: %w: %s", err, output)
			continue
		}
		return nil
	}
	return mutationErr
}
