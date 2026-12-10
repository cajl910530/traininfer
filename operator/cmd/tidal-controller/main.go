package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"traininfer.io/operator/internal/tidal"
)

func main() {
	kubeconfig := flag.String("kubeconfig", "", "path to kubeconfig (defaults to in-cluster config)")
	namespace := flag.String("namespace", "default", "namespace to watch")
	interval := flag.Duration("interval", 10*time.Second, "reconcile interval")
	dryRun := flag.Bool("dry-run", false, "log decisions without executing scale/freeze")
	stateConfigMap := flag.String("state-configmap", tidal.StateConfigMapName, "ConfigMap name for persisting controller state (cooldown/seq)")
	metricsPort := flag.Int("metrics-port", 0, "port for the /metrics endpoint (0 = disabled)")
	// 多副本 leader 选举：scale replicas>1 时只有一个副本真正执行 reconcile（写
	// Deployment scale + 冻结 ConfigMap），其余副本持锁等待，避免双写导致双决策。
	leaderElection := flag.Bool("leader-election", true, "enable leader election (single-writer guarantee across replicas)")
	leaderElectionID := flag.String("leader-election-id", "traininfer-tidal-controller", "logical id for the leader-election group")
	leaseName := flag.String("lease-name", "", "Lease object name used for the lock (defaults to leader-election-id)")
	leaseDuration := flag.Duration("lease-duration", 15*time.Second, "how long a non-leader waits before force-acquiring an expired lease")
	renewDeadline := flag.Duration("renew-deadline", 10*time.Second, "how long the leader retries renewing before giving up")
	retryPeriod := flag.Duration("retry-period", 2*time.Second, "interval between leader-election actions")
	// 监控存活探针：抓取网关 /metrics（traininfer_gateway_requests_total），
	// 把「抓取成功且在 max-age 内」映射为 MonitoringOK=true；抓取失败或超过
	// max-age 未再成功 → MonitoringOK=false，从而让 Evaluate 走「监控缺失 →
	// 冻结让渡」安全分支。空 URL 表示禁用探针（保持既有行为：MonitoringOK 恒 true）。
	gatewayMetricsURL := flag.String("gateway-metrics-url", "", "gateway /metrics endpoint to probe for monitoring liveness (empty = probe disabled, MonitoringOK always true)")
	metricsMaxAge := flag.Duration("metrics-max-age", 60*time.Second, "a metric sample must have been seen within this window or monitoring is considered stale/down")
	flag.Parse()

	if *leaseName == "" {
		*leaseName = *leaderElectionID
	}

	// 结构化 JSON 日志（每行一条）。
	logf := func(msg string, kv ...any) {
		entry := map[string]any{
			"ts":   time.Now().UTC().Format(time.RFC3339Nano),
			"msg":  msg,
			"comp": "tidal-controller",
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

	// 构造 K8s client。
	var cfg *rest.Config
	var err error
	if *kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", *kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
		if err != nil {
			// 回退到默认 kubeconfig（kubectl current-context）。
			loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
			cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{}).ClientConfig()
		}
	}
	if err != nil {
		logf("fatal: cannot build k8s config", "error", err.Error())
		os.Exit(1)
	}

	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		logf("fatal: cannot create k8s client", "error", err.Error())
		os.Exit(1)
	}

	// 构造潮汐控制器（默认水位 0.30/0.75，窗口 15m，冷却 10m）。
	controller := tidal.New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)

	reconciler := tidal.NewReconciler(client, *namespace, controller)
	reconciler.SetDryRun(*dryRun)
	reconciler.SetLogger(logf)
	// 决策状态（冷却窗口 / 序列号）持久化到 ConfigMap，保证重启后仍满足「不振荡」约束。
	reconciler.StateStore = tidal.NewConfigMapStateStore(client.CoreV1(), *namespace, *stateConfigMap)

	// 监控存活探针（可选）：--gateway-metrics-url 非空时启用。周期性抓取网关
	// /metrics，把「抓取成功且在 metricsMaxAge 内」映射为 MonitoringOK=true。
	// 把真实探针接进 reconciler 之前（reconciler 尚未 Run），使「metrics 不可达
	// → 冻结让渡」安全分支在生产真正生效；URL 为空时保持既有行为（恒 true）。
	var probe *monitoringProbe
	if *gatewayMetricsURL != "" {
		probe = newMonitoringProbe(*gatewayMetricsURL, *metricsMaxAge, *interval, logf)
		reconciler.SetMonitoringOK(probe.isOK)
		logf("monitoring probe enabled", "url", *gatewayMetricsURL, "maxAge", metricsMaxAge.String())
	}

	// Prometheus 指标（/metrics）。决策计数经 DecisionHook 回调采集；
	// 最近一次 scale 时间戳由 hook 更新；reconcile 耗时经 OnReconcile 回调采集。
	metrics := newPromMetrics()
	reconciler.SetDecisionHook(func(dec *tidal.Decision) {
		metrics.recordDecision(dec.Action)
		metrics.recordScale(dec.Action)
	})
	reconciler.SetOnReconcile(func(d time.Duration) {
		metrics.recordReconcile(float64(d.Seconds()))
	})
	// 状态持久化失败计数（冷却窗口未落盘 → 重启后冷却重置，有振荡风险）。
	reconciler.SetStateSaveErrorHook(func(err error) {
		metrics.recordStateSaveError()
	})

	// /metrics HTTP 服务（独立端口；0 表示不启动）。
	var metricsServer *http.Server
	if *metricsPort > 0 {
		mux := http.NewServeMux()
		mux.Handle("/metrics", handleMetrics(metrics))
		metricsServer = &http.Server{
			Addr:              fmt.Sprintf(":%d", *metricsPort),
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			logf("metrics endpoint listening", "port", *metricsPort)
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logf("metrics server failed", "error", err.Error())
			}
		}()
	}

	// 优雅退出：SIGTERM / SIGINT → cancel context。
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		sig := <-sigCh
		logf("received signal", "signal", sig.String())
		cancel()
	}()

	logf("starting tidal-controller",
		"namespace", *namespace,
		"interval", interval.String(),
		"dryRun", *dryRun,
		"metricsPort", *metricsPort,
		"leaderElection", *leaderElection,
		"monitoringProbe", probe != nil,
	)

	// 启动监控探针（两条路径共用，且在 reconciler 真正运行之前，确保首个
	// reconcile 就能读到探针判定）。ctx 取消（退出信号 / 失权）时随之停止。
	if probe != nil {
		probe.run(ctx, *interval)
	}

	// 关闭时统一下线 /metrics 服务（两条路径共用）。
	shutdownMetrics := func() {
		if metricsServer != nil {
			shutdownCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			_ = metricsServer.Shutdown(shutdownCtx)
			stop()
		}
	}

	if !*leaderElection {
		// 单副本 / 本地调试路径：不做选举，直接跑 reconciler 主循环（行为同旧版）。
		err = reconciler.Run(ctx, *interval)
		shutdownMetrics()
		if err != nil && !errors.Is(err, context.Canceled) {
			logf("tidal-controller exited with error", "error", err.Error())
			os.Exit(1)
		}
		logf("tidal-controller exited cleanly")
		return
	}

	// 多副本 leader 选举路径：只有当前 lease 持有者才跑 reconciler。
	identity, err := os.Hostname()
	if err != nil || identity == "" {
		identity = fmt.Sprintf("tidal-controller-%d", time.Now().UnixNano())
	}
	// Lease 锁（coordination.k8s.io/v1）。RBAC 需 get/create/update leases。
	rl := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{Namespace: *namespace, Name: *leaseName},
		Client:    client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity:      identity,
			EventRecorder: eventRecorder(),
		},
	}

	// reconciler 的运行 context：在「失去领导权」或「收到退出信号」时被 cancel，
	// 使 reconcile 主循环立即停止，保证只有 leader 在写。
	runCtx, stopRun := context.WithCancel(ctx)

	err = runLeaderElected(ctx, *leaderElectionID, rl, leaderelection.LeaderElectionConfig{
		LeaseDuration: *leaseDuration,
		RenewDeadline: *renewDeadline,
		RetryPeriod:   *retryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			// 成为 leader：阻塞运行 reconciler 主循环，直到 runCtx 被 cancel（失权/退出）。
			OnStartedLeading: func(c context.Context) {
				_ = c // 领导权 ctx 的生命周期由 runCtx + OnStoppedLeading 驱动。
				err := reconciler.Run(runCtx, *interval)
				// 退出信号（ctx.Done）导致的停止属正常路径。
				if err != nil && !errors.Is(err, context.Canceled) {
					logf("reconciler stopped with error", "error", err.Error())
				}
			},
			// 失去领导权（或收到退出信号）：先停 reconcile 循环，再退出进程，
			// 让 Deployment 重启本副本、由新 leader 接管，避免双写。
			OnStoppedLeading: func() {
				stopRun()
				logf("lost leadership (or shut down), exiting so a new leader can take over")
				os.Exit(0)
			},
			OnNewLeader: func(id string) {
				if id != "" {
					logf("observed leader", "identity", id)
				}
			},
		},
	})
	if err != nil {
		logf("leader election failed to start", "error", err.Error())
		os.Exit(1)
	}
	shutdownMetrics()
	logf("tidal-controller exited cleanly")
}

// runLeaderElected 启动 client-go leader 选举并阻塞运行，直到 ctx 取消
// （Run 在失权或 ctx.Done 时返回）。独立成函数便于测试注入。
func runLeaderElected(ctx context.Context, electionID string, rl *resourcelock.LeaseLock, lec leaderelection.LeaderElectionConfig) error {
	lec.Lock = rl
	lec.Name = electionID
	// WatchDog：续约卡住（>renewDeadline）时让健康检查失败，由 K8s 重启进程。
	lec.WatchDog = &leaderelection.HealthzAdaptor{}
	elector, err := leaderelection.NewLeaderElector(lec)
	if err != nil {
		return err
	}
	elector.Run(ctx)
	return nil
}

// eventRecorder 返回 leader-election 事件记录器（可选，缺失时静默跳过事件）。
func eventRecorder() resourcelock.EventRecorder {
	return nil
}

// monitoringProbe 周期性抓取网关 /metrics 的存活探针，把「抓取成功且在
// maxAge 内」映射为 MonitoringOK=true。生产部署据此把「网关 /metrics 不可达 /
// 陈旧」接进 Reconciler 的 MonitoringOK，使「metrics 缺失 → 冻结让渡」安全分支
// 真正生效（此前该分支只能靠测试注入触发，生产里恒为 true 而处于休眠）。
//
// 设计（保持简单、仅依赖标准库）：
//   - 每 interval 抓取一次 tidal.RequestCounterMetric（复用 tidal.FetchCounter
//     的抓取/解析逻辑）。
//   - isOK：最近一次抓取成功（lastSuccess 非零）且距今 <= maxAge。
//     （任务要求：抓取失败或最近成功超过 maxAge → NOT OK。抓取成功即视为流量
//     在流动 → OK；不额外要求计数器变化，以保证网关空闲但健康时不被误判为 down。）
//   - 状态迁移（up→down / down→up）以 info 级日志记录。
//
// 零值/未启用时由 main 通过 URL 判空控制，本类型只负责「已启用」的探针。
type monitoringProbe struct {
	url      string
	maxAge   time.Duration
	client   *http.Client
	logf     func(msg string, kv ...any)
	interval time.Duration

	mu          sync.Mutex
	lastSuccess time.Time // 最近一次抓取成功时间（零值 = 从未成功）
	lastCounter float64   // 最近一次抓取到的计数值（观测/调试用）
	lastOK      bool      // 上一次的 isOK 判定（用于状态迁移日志）
	hadResult   bool      // 是否已完成至少一次 isOK 判定
}

// newMonitoringProbe 构造监控存活探针。interval 为探测周期（<=0 时回退 10s）。
func newMonitoringProbe(url string, maxAge, interval time.Duration, logf func(msg string, kv ...any)) *monitoringProbe {
	if maxAge <= 0 {
		maxAge = 60 * time.Second
	}
	if interval <= 0 {
		interval = 10 * time.Second
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &monitoringProbe{
		url:      url,
		maxAge:   maxAge,
		client:   &http.Client{Timeout: 5 * time.Second},
		logf:     logf,
		interval: interval,
	}
}

// isOK 返回监控当前是否可用（供 Reconciler.SetMonitoringOK 注入）。
// 从未成功抓取或最近成功已超出 maxAge → false（fail-closed）。
func (p *monitoringProbe) isOK() bool {
	p.mu.Lock()
	lastSuccess := p.lastSuccess
	p.mu.Unlock()
	if lastSuccess.IsZero() {
		return false
	}
	return time.Since(lastSuccess) <= p.maxAge
}

// check 执行一次抓取并更新状态。抓取成功记录成功时间与计数值；失败不改变
// lastSuccess（让 isOK 依 maxAge 自然转为 false）。
func (p *monitoringProbe) check() {
	value, err := tidal.FetchCounter(p.client, p.url, tidal.RequestCounterMetric)
	if err != nil {
		// 抓取失败（连接错误 / 非 200 / 指标缺失）：不更新 lastSuccess，
		// 让 isOK 在 maxAge 过期后转 false（fail-closed）。
		p.logf("monitoring probe fetch failed", "url", p.url, "error", err.Error())
		return
	}
	now := time.Now()
	p.mu.Lock()
	p.lastSuccess = now
	p.lastCounter = value
	p.mu.Unlock()
}

// run 启动探测主循环：先做首次抓取，然后每 interval 一次，直到 ctx 取消。
// 非阻塞启动（在独立 goroutine 中），ctx 取消即返回，实现优雅停止。
func (p *monitoringProbe) run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = p.interval
	}
	go func() {
		// 立即执行首次抓取，使 reconciler 首轮 reconcile 即有判定可读。
		p.check()
		p.logState()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.check()
				p.logState()
			}
		}
	}()
}

// logState 计算当前 isOK 并记录状态迁移（up→down / down→up），info 级。
func (p *monitoringProbe) logState() {
	ok := p.isOK()
	p.mu.Lock()
	transition := p.hadResult && ok != p.lastOK
	wasOK := p.lastOK
	p.lastOK = ok
	p.hadResult = true
	p.mu.Unlock()
	if !transition {
		return
	}
	if ok {
		p.logf("monitoring recovered (down→up)", "url", p.url)
	} else {
		p.logf("monitoring down (up→down); handoff will be frozen", "url", p.url, "wasOK", wasOK)
	}
}
