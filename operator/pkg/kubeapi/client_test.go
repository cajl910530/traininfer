package kubeapi

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

const testNS = "traininfer"

func int32ptr(v int32) *int32 { return &v }
func boolptr(v bool) *bool    { return &v }

func verlJob(name string) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNS,
			Labels:    map[string]string{RuntimeLabel: VerlRuntimeValue},
		},
	}
}

func otherJob(name string) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNS,
			Labels:    map[string]string{RuntimeLabel: "other"},
		},
	}
}

// newTestClient builds a kubeapi.Client backed by a fake clientset, scoped to
// testNS, with the given objects pre-seeded. It also returns the fake clientset
// for reactor installation and action inspection.
func newTestClient(objects ...runtime.Object) (*Client, *k8sfake.Clientset) {
	cs := k8sfake.NewSimpleClientset(objects...)
	c := &Client{
		Appsv1:    cs.AppsV1(),
		Corev1:    cs.CoreV1(),
		BatchV1:   cs.BatchV1(),
		Namespace: testNS,
		Context:   "test",
	}
	return c, cs
}

func TestListVerlJobsReturnsOnlyVerl(t *testing.T) {
	c, _ := newTestClient(verlJob("verl-a"), verlJob("verl-b"), otherJob("other-a"))
	jobs, err := c.ListVerlJobs()
	if err != nil {
		t.Fatalf("ListVerlJobs: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected 2 verl jobs, got %d: %+v", len(jobs), jobs)
	}
	for _, j := range jobs {
		if j.Labels[RuntimeLabel] != VerlRuntimeValue {
			t.Fatalf("job %s is not verl: %+v", j.Name, j.Labels)
		}
	}
}

func TestSuspendJobSetsSpecSuspend(t *testing.T) {
	job := verlJob("job1")
	job.Spec.Suspend = boolptr(false)
	c, cs := newTestClient(job)

	if err := c.SuspendJob("job1"); err != nil {
		t.Fatalf("SuspendJob: %v", err)
	}

	// Verify the JSON patch action was recorded and targets /spec/suspend=true.
	var found bool
	for _, a := range cs.Actions() {
		if actionVerb(a) != "patch" {
			continue
		}
		pa, ok := a.(ktesting.PatchAction)
		if !ok {
			continue
		}
		patch := string(pa.GetPatch())
		if !strings.Contains(patch, "/spec/suspend") || !strings.Contains(patch, `true`) {
			t.Fatalf("unexpected patch content: %s", patch)
		}
		found = true
	}
	if !found {
		t.Fatalf("no patch action found; actions: %+v", cs.Actions())
	}
}

func TestScaleDeploymentOptimisticLockSuccess(t *testing.T) {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dep", Namespace: testNS, ResourceVersion: "42"},
		Spec:       appsv1.DeploymentSpec{Replicas: int32ptr(2)},
	}
	c, _ := newTestClient(dep)
	// Observed state matches: currentReplicas=2, resourceVersion=42.
	if err := c.ScaleDeployment("dep", "2", "42", 5); err != nil {
		t.Fatalf("ScaleDeployment: %v", err)
	}
	got, err := c.GetDeployment("dep")
	if err != nil {
		t.Fatalf("GetDeployment: %v", err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 5 {
		t.Fatalf("expected replicas 5, got %v", got.Spec.Replicas)
	}
}

func TestScaleDeploymentConflictOnReplicasMismatch(t *testing.T) {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dep", Namespace: testNS, ResourceVersion: "42"},
		Spec:       appsv1.DeploymentSpec{Replicas: int32ptr(2)},
	}
	c, _ := newTestClient(dep)
	// Caller claims it saw 3 replicas, but the live object has 2 -> conflict.
	err := c.ScaleDeployment("dep", "3", "42", 5)
	if err == nil {
		t.Fatal("expected conflict, got nil")
	}
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict error, got: %v", err)
	}
}

func TestScaleDeploymentConflictOnResourceVersion(t *testing.T) {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dep", Namespace: testNS, ResourceVersion: "42"},
		Spec:       appsv1.DeploymentSpec{Replicas: int32ptr(2)},
	}
	c, _ := newTestClient(dep)
	// Replicas match but resourceVersion is stale -> conflict.
	err := c.ScaleDeployment("dep", "2", "999", 5)
	if err == nil {
		t.Fatal("expected conflict, got nil")
	}
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict error, got: %v", err)
	}
}

func TestCreateDeploymentFromJSON(t *testing.T) {
	c, _ := newTestClient()
	manifest := `{
		"apiVersion":"apps/v1",
		"kind":"Deployment",
		"metadata":{"name":"new-dep"},
		"spec":{"replicas":3,"selector":{"matchLabels":{"app":"x"}},"template":{"metadata":{"labels":{"app":"x"}},"spec":{"containers":[{"name":"c","image":"nginx"}]}}}
	}`
	dep, err := c.CreateDeployment(strings.NewReader(manifest))
	if err != nil {
		t.Fatalf("CreateDeployment: %v", err)
	}
	if dep.Name != "new-dep" {
		t.Fatalf("expected name new-dep, got %s", dep.Name)
	}
	if dep.Namespace != testNS {
		t.Fatalf("expected namespace %s, got %s", testNS, dep.Namespace)
	}
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 3 {
		t.Fatalf("expected replicas 3, got %v", dep.Spec.Replicas)
	}
}

// newTrainInferDynamicClient builds a fake dynamic client with the
// TrainInferJob GVK and list kind registered so List/Get/Create work.
func newTrainInferDynamicClient(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	gv := schema.GroupVersion{Group: "traininfer.io", Version: "v1"}
	scheme.AddKnownTypeWithName(gv.WithKind("TrainInferJob"), &unstructured.Unstructured{})
	scheme.AddKnownTypeWithName(gv.WithKind("TrainInferJobList"), &unstructured.UnstructuredList{})
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{TrainInferJobGVR: "TrainInferJobList"}, objs...)
}

func TestListTrainInferJobs(t *testing.T) {
	job1 := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "traininfer.io/v1",
		"kind":       "TrainInferJob",
		"metadata":   map[string]interface{}{"name": "job1", "namespace": testNS},
	}}
	job2 := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "traininfer.io/v1",
		"kind":       "TrainInferJob",
		"metadata":   map[string]interface{}{"name": "job2", "namespace": testNS},
	}}

	c, _ := newTestClient()
	c.Dynamic = newTrainInferDynamicClient(job1, job2)

	jobs, err := c.ListTrainInferJobs()
	if err != nil {
		t.Fatalf("ListTrainInferJobs: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected 2 jobs, got %d", len(jobs))
	}
}

func TestGetTrainInferJob(t *testing.T) {
	job := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "traininfer.io/v1",
		"kind":       "TrainInferJob",
		"metadata":   map[string]interface{}{"name": "job1", "namespace": testNS},
	}}
	c, _ := newTestClient()
	c.Dynamic = newTrainInferDynamicClient(job)

	got, err := c.GetTrainInferJob("job1")
	if err != nil {
		t.Fatalf("GetTrainInferJob: %v", err)
	}
	if got.GetName() != "job1" {
		t.Fatalf("expected job1, got %s", got.GetName())
	}
}

func TestGetPodLogs(t *testing.T) {
	c, _ := newTestClient(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: testNS}})
	logs, err := c.GetPodLogs("p1", "trainer", 200)
	if err != nil {
		t.Fatalf("GetPodLogs: %v", err)
	}
	if !strings.Contains(logs, "fake logs") {
		t.Fatalf("expected fake logs, got %q", logs)
	}
}

func TestGetNodeGPUInfo(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node1"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("4"),
			},
			Capacity: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("4"),
			},
		},
	}
	c, _ := newTestClient(node)
	info, err := c.GetNodeGPUInfo("node1")
	if err != nil {
		t.Fatalf("GetNodeGPUInfo: %v", err)
	}
	if info["gpu/allocatable"] != "4" {
		t.Fatalf("expected gpu/allocatable=4, got %q (all: %v)", info["gpu/allocatable"], info)
	}
	if info["allocatable/nvidia.com/gpu"] != "4" {
		t.Fatalf("expected allocatable/nvidia.com/gpu=4, got %q (all: %v)", info["allocatable/nvidia.com/gpu"], info)
	}
}

func TestCheckReachableOK(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	c, _ := newTestClient(ns)
	if err := c.CheckReachable(); err != nil {
		t.Fatalf("CheckReachable: %v", err)
	}
}

func TestCheckReachableError(t *testing.T) {
	c, cs := newTestClient()
	cs.PrependReactor("list", "namespaces", func(action ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServerTimeout(
			schema.GroupResource{Resource: "namespaces"}, "list", 1)
	})
	if err := c.CheckReachable(); err == nil {
		t.Fatal("expected CheckReachable to fail, got nil")
	}
}

// actionVerb returns the verb of a ktesting.Action.
func actionVerb(a ktesting.Action) string {
	return a.GetVerb()
}
