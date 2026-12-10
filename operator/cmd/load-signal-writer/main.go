// Package main 实现 load-signal-writer：读取推理网关 Prometheus 计数器，
// 计算当前 RPS，并把它写入目标 Deployment 的 traininfer.io/load-rps 注解。
//
// 数据流：
//
//	Inference Gateway (GET /metrics) → LoadSignalWriter → Deployment annotation
//
// 控制器（tidal-controller）通过读取该注解获得真实负载信号，从而驱动潮汐扩缩容。
// 本组件是该信号的「生产者」。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"traininfer.io/operator/internal/tidal"
)

// metricName 是网关 /metrics 暴露的请求计数器名称。
// 复用 tidal 共享包中的常量，保证生产者与消费者使用同一指标名。
const metricName = tidal.RequestCounterMetric

// counterState 维护上一次采样到的计数器值与时间戳，用于在两次采样间计算速率。
//
// 纯计算逻辑已抽到 internal/tidal 的共享包（CounterState.Observe），以便
// 闭环 e2e 测试可直接驱动生产者侧。这里保留同名小写类型作为薄封装：
// 实际状态存在 inner 中，observe 委托给共享 Observe（行为完全一致）。
type counterState struct {
	inner tidal.CounterState
}

// observe 委托给共享实现的 tidal.CounterState.Observe。
func (s *counterState) observe(value float64, now time.Time) (rps float64, ok bool) {
	return s.inner.Observe(value, now)
}

// parseCounter 委托给共享实现的 tidal.ParseCounter。
func parseCounter(body string, name string) (float64, bool) {
	return tidal.ParseCounter(body, name)
}

// fetchCounter 委托给共享实现的 tidal.FetchCounter。
func fetchCounter(client *http.Client, url string, name string) (float64, error) {
	return tidal.FetchCounter(client, url, name)
}

// annotate 把 RPS 写入目标 Deployment 的 load-rps 注解。
// 采用 GET → 修改 → UPDATE（与 reconciler 的乐观锁模式一致）。
// 值相同则跳过写（幂等）。委托给共享实现的 tidal.AnnotateLoadRPS，
// 仅在此包内保留错误包装（annotate deployment 前缀）。
// nolint:unparam // namespace 来自 -namespace 命令行 flag（main 中可配置），
// 是面向多命名空间部署的工具参数；unparam 无法追踪 flag 取值，故保留参数。
func annotate(client kubernetes.Interface, namespace, deployment string, rps float64, logf func(msg string, kv ...any)) error {
	err := tidal.AnnotateLoadRPS(client, namespace, deployment, rps, logf)
	if err != nil {
		return fmt.Errorf("annotate deployment %s/%s: %w", namespace, deployment, err)
	}
	return nil
}

// runOnce 执行一轮：抓取计数器 → 计算 RPS → 写注解。
// 返回 (rps, wrote, err)。wrote 表示本轮是否实际写入了注解。
// 委托给共享实现的 tidal.RunOnce（本包内保留原有 "fetch counter:" 错误前缀）。
func runOnce(client *http.Client, metricsURL string, k8s kubernetes.Interface,
	namespace, deployment string, state *counterState, now time.Time,
	dryRun bool, logf func(msg string, kv ...any)) (rps float64, wrote bool, err error) {
	rps, wrote, err = tidal.RunOnce(client, metricsURL, k8s, namespace, deployment,
		&state.inner, now, dryRun, logf)
	if err != nil {
		return rps, wrote, fmt.Errorf("fetch counter: %w", err)
	}
	return rps, wrote, nil
}

// buildKubeClient 复用 tidal-controller 的配置加载顺序：
// 显式 kubeconfig → in-cluster → 默认 kubeconfig。
func buildKubeClient(kubeconfig string) (kubernetes.Interface, error) {
	var cfg *rest.Config
	var err error
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
		if err != nil {
			loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
			cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{}).ClientConfig()
		}
	}
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(cfg)
}

func main() {
	metricsURL := flag.String("gateway-metrics-url", "http://inference-gateway:8080/metrics", "gateway Prometheus metrics endpoint")
	deployment := flag.String("deployment", "inference-gateway", "Deployment name to annotate")
	namespace := flag.String("namespace", "default", "namespace of the target Deployment")
	interval := flag.Int("interval", 10, "seconds between metric fetches")
	kubeconfig := flag.String("kubeconfig", "", "path to kubeconfig (defaults to in-cluster config)")
	dryRun := flag.Bool("dry-run", false, "log instead of writing the annotation")
	flag.Parse()

	if *interval <= 0 {
		*interval = 10
	}

	// 结构化 JSON 日志（每行一条），与代码库其余组件一致。
	logf := func(msg string, kv ...any) {
		entry := map[string]any{
			"ts":   time.Now().UTC().Format(time.RFC3339Nano),
			"msg":  msg,
			"comp": "load-signal-writer",
		}
		for i := 0; i+1 < len(kv); i += 2 {
			key, ok := kv[i].(string)
			if !ok {
				key = fmt.Sprintf("key%d", i/2)
			}
			entry[key] = kv[i+1]
		}
		b, _ := json.Marshal(entry)
		fmt.Fprintln(os.Stdout, string(b))
	}

	var k8s kubernetes.Interface
	if !*dryRun {
		var err error
		k8s, err = buildKubeClient(*kubeconfig)
		if err != nil {
			logf("fatal: cannot build k8s client", "error", err.Error())
			os.Exit(1)
		}
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	state := &counterState{}

	// 优雅退出：SIGTERM / SIGINT → cancel context。
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	logf("load-signal-writer started",
		"metricsURL", *metricsURL,
		"deployment", *deployment,
		"namespace", *namespace,
		"interval", fmt.Sprintf("%ds", *interval),
		"dryRun", *dryRun,
	)

	ticker := time.NewTicker(time.Duration(*interval) * time.Second)
	defer ticker.Stop()

	// 立即执行第一轮，不先 sleep。
	for {
		now := time.Now()
		rps, _, err := runOnce(httpClient, *metricsURL, k8s, *namespace, *deployment, state, now, *dryRun, logf)
		if err != nil {
			// 错误仅告警，下一轮继续重试（不致命）。
			logf("fetch/annotate error (retrying next interval)", "deployment", *deployment, "error", err.Error())
		} else if rps > 0 {
			logf("rps", "deployment", *deployment, "rps", rps)
		}

		select {
		case <-ctx.Done():
			logf("load-signal-writer stopped", "reason", ctx.Err().Error())
			return
		case <-ticker.C:
		}
	}
}
