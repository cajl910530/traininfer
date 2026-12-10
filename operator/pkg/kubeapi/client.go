// Package kubeapi wraps client-go with the specific operations the traininfer
// console needs. It has no HTTP dependency: each function takes a *Client and
// returns typed results plus an error. The HTTP layer lives in cmd/kube-api-server.
//
// The package is designed so the console can perform context switching,
// namespace-scoped operations and CRD (unstructured) operations natively,
// replacing the console's kubectl subprocess calls.
package kubeapi

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	appsv1client "k8s.io/client-go/kubernetes/typed/apps/v1"
	batchv1client "k8s.io/client-go/kubernetes/typed/batch/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	clientcmd "k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// Client holds the Kubernetes client and connection config. The typed
// interfaces (Appsv1/Corev1/BatchV1) cover standard resources, Dynamic covers
// CRDs (TrainInferJob) via unstructured objects, and Config is kept so a new
// Client can be built with a different context (context switching).
type Client struct {
	// Typed client for standard resources.
	Appsv1 appsv1client.AppsV1Interface
	Corev1 corev1client.CoreV1Interface

	// BatchV1 handles batch/v1 Jobs.
	BatchV1 batchv1client.BatchV1Interface

	// Dynamic client for CRDs (TrainInferJob).
	Dynamic dynamic.Interface

	// RestConfig for creating new clients with a different context.
	Config *rest.Config

	// Current context/namespace.
	Context   string
	Namespace string
}

// NewClientFromKubeconfig creates a Client from a kubeconfig file path and
// context name. If kubeconfigPath is empty, it uses the in-cluster config when
// running inside a Pod, otherwise the default kubeconfig locations
// ($KUBECONFIG then ~/.kube/config).
//
// The resulting Client operates against the given context (empty = current
// context) and namespace.
func NewClientFromKubeconfig(kubeconfigPath, context, namespace string) (*Client, error) {
	cfg, err := restConfigFromKubeconfig(kubeconfigPath, context)
	if err != nil {
		return nil, err
	}
	return buildClient(cfg, context, namespace)
}

// restConfigFromKubeconfig resolves a *rest.Config from a kubeconfig file
// (or the in-cluster / default locations when the path is empty).
func restConfigFromKubeconfig(kubeconfigPath, context string) (*rest.Config, error) {
	if kubeconfigPath != "" {
		return loadKubeconfigFile(kubeconfigPath, context)
	}

	// No explicit kubeconfig: try in-cluster config first (when running as a
	// Pod), then fall back to the default kubeconfig locations.
	if cfg, err := rest.InClusterConfig(); err == nil {
		// Inside a cluster; context does not apply to in-cluster auth but is
		// still recorded for bookkeeping.
		return cfg, nil
	}

	cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{},
		&clientcmd.ConfigOverrides{CurrentContext: context},
	)
	return cc.ClientConfig()
}

// loadKubeconfigFile loads a kubeconfig from disk and builds a *rest.Config for
// the named context (empty = the current context in the file).
func loadKubeconfigFile(path, context string) (*rest.Config, error) {
	// nolint:gosec // G304：path 为操作者通过 -kubeconfig flag / 连接请求显式提供的
	// kubeconfig 路径（运维受控配置），非终端用户输入；读取该文件是本函数职责。
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read kubeconfig %s: %w", path, err)
	}
	loaded, err := clientcmd.Load(raw)
	if err != nil {
		return nil, fmt.Errorf("parse kubeconfig %s: %w", path, err)
	}
	if err := clientcmd.Validate(*loaded); err != nil {
		return nil, fmt.Errorf("validate kubeconfig %s: %w", path, err)
	}
	cc := clientcmd.NewNonInteractiveClientConfig(*loaded, context,
		&clientcmd.ConfigOverrides{}, clientcmd.NewDefaultClientConfigLoadingRules())
	return cc.ClientConfig()
}

// buildClient assembles a *Client from a resolved *rest.Config.
func buildClient(cfg *rest.Config, context, namespace string) (*Client, error) {
	if namespace == "" {
		namespace = "default"
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("build kubernetes client: %w", err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("build dynamic client: %w", err)
	}
	return &Client{
		Appsv1:    clientset.AppsV1(),
		Corev1:    clientset.CoreV1(),
		BatchV1:   clientset.BatchV1(),
		Dynamic:   dyn,
		Config:    cfg,
		Context:   context,
		Namespace: namespace,
	}, nil
}

// ListContexts returns all context names from the kubeconfig file. If
// kubeconfigPath is empty it falls back to the default kubeconfig loading rules
// ($KUBECONFIG then ~/.kube/config).
func ListContexts(kubeconfigPath string) ([]string, error) {
	var (
		loaded *clientcmdapi.Config
		err    error
	)
	if kubeconfigPath != "" {
		// nolint:gosec // G304：kubeconfigPath 为操作者显式提供的 kubeconfig 路径
		// （-kubeconfig flag / 连接请求），运维受控配置，非终端用户输入。
		raw, rerr := os.ReadFile(kubeconfigPath)
		if rerr != nil {
			return nil, fmt.Errorf("read kubeconfig %s: %w", kubeconfigPath, rerr)
		}
		loaded, err = clientcmd.Load(raw)
	} else {
		// No explicit path: resolve the user kubeconfig via the shared helper
		// ($KUBECONFIG then ~/.kube/config) so context listing and client
		// construction agree on the default location.
		loaded, err = clientcmd.LoadFromFile(defaultKubeconfigPath())
	}
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(loaded.Contexts))
	for name := range loaded.Contexts {
		names = append(names, name)
	}
	return names, nil
}

// defaultKubeconfigPath returns the best guess for a user kubeconfig path, used
// by the server when resolving contexts without an explicit path.
func defaultKubeconfigPath() string {
	if env := os.Getenv("KUBECONFIG"); env != "" {
		return env
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".kube", "config")
}

// CheckReachable verifies the cluster is reachable by listing namespaces.
func (c *Client) CheckReachable() error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := c.Corev1.Namespaces().List(ctx, metav1.ListOptions{Limit: 1}); err != nil {
		return fmt.Errorf("list namespaces: %w", err)
	}
	return nil
}
