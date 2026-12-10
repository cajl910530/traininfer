package kubeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// defaultOpTimeout bounds each individual API call so a hung control plane
// cannot stall the console indefinitely.
const defaultOpTimeout = 30 * time.Second

// RuntimeLabel is the label used to identify verl training batch jobs.
const RuntimeLabel = "traininfer.io/runtime"

// VerlRuntimeValue is the runtime label value for verl jobs.
const VerlRuntimeValue = "verl"

// TrainInferJobGVR is the GroupVersionResource for traininferjobs.traininfer.io.
var TrainInferJobGVR = schema.GroupVersionResource{
	Group:    "traininfer.io",
	Version:  "v1",
	Resource: "traininferjobs",
}

func opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), defaultOpTimeout)
}

// ---------------------------------------------------------------------------
// Jobs (batch/v1)
// ---------------------------------------------------------------------------

// ListVerlJobs lists batch jobs in the namespace with the label
// traininfer.io/runtime=verl.
func (c *Client) ListVerlJobs() ([]batchv1.Job, error) {
	ctx, cancel := opCtx()
	defer cancel()
	list, err := c.BatchV1.Jobs(c.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: RuntimeLabel + "=" + VerlRuntimeValue,
	})
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	return list.Items, nil
}

// ListJobsByLabel lists batch jobs in the namespace matching a label selector.
// An empty label returns all jobs in the namespace.
func (c *Client) ListJobsByLabel(label string) ([]batchv1.Job, error) {
	ctx, cancel := opCtx()
	defer cancel()
	list, err := c.BatchV1.Jobs(c.Namespace).List(ctx, metav1.ListOptions{LabelSelector: label})
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	return list.Items, nil
}

// GetJob gets a batch job by name in the namespace.
func (c *Client) GetJob(name string) (*batchv1.Job, error) {
	ctx, cancel := opCtx()
	defer cancel()
	job, err := c.BatchV1.Jobs(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return job, nil
}

// GetPodsByControllerUID returns the pods in the namespace whose
// controller-uid matches the given UID (used to list pods of a Job).
func (c *Client) GetPodsByControllerUID(uid string) ([]corev1.Pod, error) {
	ctx, cancel := opCtx()
	defer cancel()
	pods, err := c.Corev1.Pods(c.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: "metadata.controller-uid=" + uid,
	})
	if err != nil {
		return nil, fmt.Errorf("list pods by controller uid: %w", err)
	}
	return pods.Items, nil
}

// GetPod gets a single pod by name.
func (c *Client) GetPod(name string) (*corev1.Pod, error) {
	ctx, cancel := opCtx()
	defer cancel()
	pod, err := c.Corev1.Pods(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get pod %s: %w", name, err)
	}
	return pod, nil
}

// SuspendJob sets spec.suspend=true on a batch job via a JSON patch.
func (c *Client) SuspendJob(name string) error {
	ctx, cancel := opCtx()
	defer cancel()
	patch := []byte(`[{"op":"replace","path":"/spec/suspend","value":true}]`)
	_, err := c.BatchV1.Jobs(c.Namespace).Patch(ctx, name, types.JSONPatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("suspend job %s: %w", name, err)
	}
	return nil
}

// CreateJob creates a batch job from a JSON manifest read from reader.
func (c *Client) CreateJob(reader io.Reader) (*batchv1.Job, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read job manifest: %w", err)
	}
	job := &batchv1.Job{}
	if err := json.Unmarshal(data, job); err != nil {
		return nil, fmt.Errorf("parse job manifest: %w", err)
	}
	if job.Namespace == "" {
		job.Namespace = c.Namespace
	}
	ctx, cancel := opCtx()
	defer cancel()
	created, err := c.BatchV1.Jobs(job.Namespace).Create(ctx, job, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("create job: %w", err)
	}
	return created, nil
}

// DeleteJob deletes a batch job by name with foreground cascade propagation.
func (c *Client) DeleteJob(name string) error {
	ctx, cancel := opCtx()
	defer cancel()
	policy := metav1.DeletePropagationForeground
	err := c.BatchV1.Jobs(c.Namespace).Delete(ctx, name, metav1.DeleteOptions{
		PropagationPolicy: &policy,
	})
	if err != nil {
		return fmt.Errorf("delete job %s: %w", name, err)
	}
	return nil
}

// CreatePod creates a pod from a JSON manifest body.
func (c *Client) CreatePod(reader io.Reader) (*corev1.Pod, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read pod manifest: %w", err)
	}
	pod := &corev1.Pod{}
	if err := json.Unmarshal(data, pod); err != nil {
		return nil, fmt.Errorf("parse pod manifest: %w", err)
	}
	if pod.Namespace == "" {
		pod.Namespace = c.Namespace
	}
	ctx, cancel := opCtx()
	defer cancel()
	created, err := c.Corev1.Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("create pod: %w", err)
	}
	return created, nil
}

// DeletePod deletes a pod by name with foreground cascade propagation.
func (c *Client) DeletePod(name string) error {
	ctx, cancel := opCtx()
	defer cancel()
	policy := metav1.DeletePropagationForeground
	err := c.Corev1.Pods(c.Namespace).Delete(ctx, name, metav1.DeleteOptions{
		PropagationPolicy: &policy,
	})
	if err != nil {
		return fmt.Errorf("delete pod %s: %w", name, err)
	}
	return nil
}

// DeletePodsByLabel deletes all pods matching the label selector.
func (c *Client) DeletePodsByLabel(label string) error {
	ctx, cancel := opCtx()
	defer cancel()
	policy := metav1.DeletePropagationForeground
	err := c.Corev1.Pods(c.Namespace).DeleteCollection(ctx, metav1.DeleteOptions{
		PropagationPolicy: &policy,
	}, metav1.ListOptions{LabelSelector: label})
	if err != nil {
		return fmt.Errorf("delete pods by label %s: %w", label, err)
	}
	return nil
}

// GetPodLogs gets the last tailLines lines of a pod container log.
// container may be empty to let the API pick the container. A negative
// tailLines means "all lines".
func (c *Client) GetPodLogs(podName, container string, tailLines int64) (string, error) {
	ctx, cancel := opCtx()
	defer cancel()
	req := c.Corev1.Pods(c.Namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: container,
		TailLines: &tailLines,
	})
	stream, err := req.Stream(ctx)
	if err != nil {
		return "", fmt.Errorf("get logs for pod %s: %w", podName, err)
	}
	defer stream.Close()
	buf := make([]byte, 4096)
	var out []byte
	for {
		n, rerr := stream.Read(buf)
		if n > 0 {
			out = append(out, buf[:n]...)
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			return string(out), fmt.Errorf("read logs for pod %s: %w", podName, rerr)
		}
	}
	return string(out), nil
}

// ---------------------------------------------------------------------------
// Deployments (apps/v1)
// ---------------------------------------------------------------------------

// ListDeploymentsByLabel lists deployments in the namespace by label selector.
func (c *Client) ListDeploymentsByLabel(label string) ([]appsv1.Deployment, error) {
	ctx, cancel := opCtx()
	defer cancel()
	list, err := c.Appsv1.Deployments(c.Namespace).List(ctx, metav1.ListOptions{LabelSelector: label})
	if err != nil {
		return nil, fmt.Errorf("list deployments: %w", err)
	}
	return list.Items, nil
}

// GetDeployment gets a deployment by name in the namespace.
func (c *Client) GetDeployment(name string) (*appsv1.Deployment, error) {
	ctx, cancel := opCtx()
	defer cancel()
	dep, err := c.Appsv1.Deployments(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return dep, nil
}

// CreateDeployment creates a deployment from a JSON manifest.
func (c *Client) CreateDeployment(reader io.Reader) (*appsv1.Deployment, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read deployment manifest: %w", err)
	}
	dep := &appsv1.Deployment{}
	if err := json.Unmarshal(data, dep); err != nil {
		return nil, fmt.Errorf("parse deployment manifest: %w", err)
	}
	if dep.Namespace == "" {
		dep.Namespace = c.Namespace
	}
	ctx, cancel := opCtx()
	defer cancel()
	created, err := c.Appsv1.Deployments(dep.Namespace).Create(ctx, dep, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("create deployment: %w", err)
	}
	return created, nil
}

// ScaleDeployment scales a deployment with optimistic locking: it requires the
// caller's observed currentReplicas and resourceVersion to still match, mirroring
// `kubectl scale --current-replicas --resource-version`. A mismatch returns a
// conflict error.
func (c *Client) ScaleDeployment(name string, currentReplicas, resourceVersion string, replicas int32) error {
	ctx, cancel := opCtx()
	defer cancel()
	dep, err := c.Appsv1.Deployments(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get deployment %s: %w", name, err)
	}

	observed := int32(0)
	if dep.Spec.Replicas != nil {
		observed = *dep.Spec.Replicas
	}
	// Optimistic lock: reject if the observed state differs from what the
	// caller saw.
	if currentReplicas != "" && fmt.Sprintf("%d", observed) != currentReplicas {
		return apierrors.NewConflict(
			schema.GroupResource{Group: "apps", Resource: "deployments"},
			name,
			fmt.Errorf("current replicas mismatch (expected %s, got %d)", currentReplicas, observed),
		)
	}
	if resourceVersion != "" && dep.ResourceVersion != resourceVersion {
		return apierrors.NewConflict(
			schema.GroupResource{Group: "apps", Resource: "deployments"},
			name,
			fmt.Errorf("resourceVersion mismatch (expected %s, got %s)", resourceVersion, dep.ResourceVersion),
		)
	}

	dep.Spec.Replicas = &replicas
	_, err = c.Appsv1.Deployments(c.Namespace).Update(ctx, dep, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("scale deployment %s: %w", name, err)
	}
	return nil
}

// DeleteDeploymentsByLabel deletes deployments in the namespace matching a label
// selector.
func (c *Client) DeleteDeploymentsByLabel(label string) error {
	ctx, cancel := opCtx()
	defer cancel()
	policy := metav1.DeletePropagationBackground
	err := c.Appsv1.Deployments(c.Namespace).DeleteCollection(ctx, metav1.DeleteOptions{
		PropagationPolicy: &policy,
	}, metav1.ListOptions{LabelSelector: label})
	if err != nil {
		return fmt.Errorf("delete deployments by label %q: %w", label, err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Services (core/v1)
// ---------------------------------------------------------------------------

// ListServices lists all services in the namespace.
func (c *Client) ListServices() ([]corev1.Service, error) {
	ctx, cancel := opCtx()
	defer cancel()
	list, err := c.Corev1.Services(c.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list services: %w", err)
	}
	return list.Items, nil
}

// GetService gets a service by name. With ignoreNotFound a missing service
// returns (nil, nil).
func (c *Client) GetService(name string, ignoreNotFound bool) (*corev1.Service, error) {
	ctx, cancel := opCtx()
	defer cancel()
	svc, err := c.Corev1.Services(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if ignoreNotFound && apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return svc, nil
}

// CreateService creates a service from a JSON manifest.
func (c *Client) CreateService(reader io.Reader) (*corev1.Service, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read service manifest: %w", err)
	}
	svc := &corev1.Service{}
	if err := json.Unmarshal(data, svc); err != nil {
		return nil, fmt.Errorf("parse service manifest: %w", err)
	}
	if svc.Namespace == "" {
		svc.Namespace = c.Namespace
	}
	ctx, cancel := opCtx()
	defer cancel()
	created, err := c.Corev1.Services(svc.Namespace).Create(ctx, svc, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("create service: %w", err)
	}
	return created, nil
}

// ---------------------------------------------------------------------------
// ConfigMaps (core/v1)
// ---------------------------------------------------------------------------

// GetConfigMap gets a configmap by name. With ignoreNotFound a missing
// configmap returns (nil, nil).
func (c *Client) GetConfigMap(name string, ignoreNotFound bool) (*corev1.ConfigMap, error) {
	ctx, cancel := opCtx()
	defer cancel()
	cm, err := c.Corev1.ConfigMaps(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if ignoreNotFound && apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return cm, nil
}

// ---------------------------------------------------------------------------
// Nodes (core/v1)
// ---------------------------------------------------------------------------

// GetNode gets a node by name (full object).
func (c *Client) GetNode(name string) (*corev1.Node, error) {
	ctx, cancel := opCtx()
	defer cancel()
	node, err := c.Corev1.Nodes().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return node, nil
}

// GetNodeGPUInfo returns GPU resource info from a node, keyed by resource name.
// It reports allocatable and capacity for the nvidia.com/gpu resource (and any
// other accelerator resources present) so the console can show GPU counts.
func (c *Client) GetNodeGPUInfo(name string) (map[string]string, error) {
	node, err := c.GetNode(name)
	if err != nil {
		return nil, err
	}
	info := map[string]string{}

	add := func(prefix string, q resourceList) {
		for k, v := range q {
			if isGPUResource(k) {
				info[prefix+"/"+string(k)] = v.String()
			}
		}
	}
	add("allocatable", node.Status.Allocatable)
	add("capacity", node.Status.Capacity)

	// Always include the canonical key when present so callers have a stable
	// field even if the node uses a non-standard name.
	if v, ok := node.Status.Allocatable[gpuResourceName]; ok {
		info["gpu/allocatable"] = v.String()
	}
	if v, ok := node.Status.Capacity[gpuResourceName]; ok {
		info["gpu/capacity"] = v.String()
	}
	return info, nil
}

// gpuResourceName is the standard NVIDIA GPU resource name.
const gpuResourceName = corev1.ResourceName("nvidia.com/gpu")

// isGPUResource reports whether a resource name is a known accelerator.
func isGPUResource(name corev1.ResourceName) bool {
	switch name {
	case "nvidia.com/gpu", "nvidia.com/mig-1g.10gb", "nvidia.com/mig-2g.20gb",
		"nvidia.com/mig-3g.40gb", "nvidia.com/mig-4g.40gb", "nvidia.com/mig-7g.80gb",
		"nvidia.com/mig-5g.40gb", "nvidia.com/mig-3g.24gb":
		return true
	}
	// AMD / Intel / other accelerators commonly used on nodes.
	if len(name) > 6 && string(name)[len(name)-6:] == ".com/gpu" {
		return true
	}
	return false
}

// resourceList is an alias to keep the helper signature readable.
type resourceList = corev1.ResourceList

// ---------------------------------------------------------------------------
// PVCs (core/v1)
// ---------------------------------------------------------------------------

// GetPVCs gets multiple PVCs in the namespace by name. A missing PVC is skipped
// (not an error); the result order matches the input order for found items.
func (c *Client) GetPVCs(names []string) ([]corev1.PersistentVolumeClaim, error) {
	out := make([]corev1.PersistentVolumeClaim, 0, len(names))
	for _, name := range names {
		pvc, err := c.getOnePVC(name)
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, err
		}
		out = append(out, *pvc)
	}
	return out, nil
}

func (c *Client) getOnePVC(name string) (*corev1.PersistentVolumeClaim, error) {
	ctx, cancel := opCtx()
	defer cancel()
	return c.Corev1.PersistentVolumeClaims(c.Namespace).Get(ctx, name, metav1.GetOptions{})
}

// ---------------------------------------------------------------------------
// ReplicaSets + Pods
// ---------------------------------------------------------------------------

// ListReplicaSetsByLabel lists replicasets in the namespace by label selector.
func (c *Client) ListReplicaSetsByLabel(label string) ([]appsv1.ReplicaSet, error) {
	ctx, cancel := opCtx()
	defer cancel()
	list, err := c.Appsv1.ReplicaSets(c.Namespace).List(ctx, metav1.ListOptions{LabelSelector: label})
	if err != nil {
		return nil, fmt.Errorf("list replicasets: %w", err)
	}
	return list.Items, nil
}

// ListPodsByLabel lists pods in the namespace by label selector.
func (c *Client) ListPodsByLabel(label string) ([]corev1.Pod, error) {
	ctx, cancel := opCtx()
	defer cancel()
	list, err := c.Corev1.Pods(c.Namespace).List(ctx, metav1.ListOptions{LabelSelector: label})
	if err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	return list.Items, nil
}

// ---------------------------------------------------------------------------
// CRDs (unstructured/dynamic) — for TrainInferJob
// ---------------------------------------------------------------------------

// ListTrainInferJobs lists all TrainInferJob CRs in the namespace.
func (c *Client) ListTrainInferJobs() ([]*unstructured.Unstructured, error) {
	ctx, cancel := opCtx()
	defer cancel()
	list, err := c.Dynamic.Resource(TrainInferJobGVR).Namespace(c.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list traininferjobs: %w", err)
	}
	items := make([]*unstructured.Unstructured, 0, len(list.Items))
	for i := range list.Items {
		items = append(items, &list.Items[i])
	}
	return items, nil
}

// GetTrainInferJob gets a TrainInferJob CR by name.
func (c *Client) GetTrainInferJob(name string) (*unstructured.Unstructured, error) {
	ctx, cancel := opCtx()
	defer cancel()
	obj, err := c.Dynamic.Resource(TrainInferJobGVR).Namespace(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return obj, nil
}

// CreateTrainInferJob creates a TrainInferJob CR from a JSON manifest.
func (c *Client) CreateTrainInferJob(reader io.Reader) (*unstructured.Unstructured, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read traininferjob manifest: %w", err)
	}
	obj := &unstructured.Unstructured{}
	if err := json.Unmarshal(data, &obj.Object); err != nil {
		return nil, fmt.Errorf("parse traininferjob manifest: %w", err)
	}
	if obj.GetNamespace() == "" {
		obj.SetNamespace(c.Namespace)
	}
	ctx, cancel := opCtx()
	defer cancel()
	created, err := c.Dynamic.Resource(TrainInferJobGVR).Namespace(c.Namespace).Create(ctx, obj, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("create traininferjob: %w", err)
	}
	return created, nil
}

// DeleteTrainInferJob deletes a TrainInferJob CR with foreground cascade.
func (c *Client) DeleteTrainInferJob(name string) error {
	ctx, cancel := opCtx()
	defer cancel()
	policy := metav1.DeletePropagationForeground
	err := c.Dynamic.Resource(TrainInferJobGVR).Namespace(c.Namespace).Delete(ctx, name, metav1.DeleteOptions{
		PropagationPolicy: &policy,
	})
	if err != nil {
		return fmt.Errorf("delete traininferjob %s: %w", name, err)
	}
	return nil
}
