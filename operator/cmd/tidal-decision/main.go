package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"

	"traininfer.io/operator/internal/tidal"
)

type request struct {
	Context tidal.EvalContext
	State   tidal.State
	Policy  struct {
		LowWatermark         float64
		HighWatermark        float64
		LowWindowSeconds     int
		CooldownSeconds      int
		RestoreBudgetSeconds int
	}
}

type response struct {
	Decision              *tidal.Decision
	State                 tidal.State
	ObservedReadyReplicas int
	ObservedAt            time.Time
	ProtectedReplicas     int
	Restoration           *restorationTiming `json:"restoration,omitempty"`
}

type restorationTiming struct {
	TrainingReleaseMs   int64 `json:"trainingReleaseMs"`
	InferenceRecoveryMs int64 `json:"inferenceRecoveryMs"`
	TotalMs             int64 `json:"totalMs"`
	BudgetMs            int64 `json:"budgetMs"`
	WithinBudget        bool  `json:"withinBudget"`
}

func measureRestoration(started, released, ready time.Time, budget time.Duration) *restorationTiming {
	total := ready.Sub(started)
	return &restorationTiming{
		TrainingReleaseMs:   released.Sub(started).Milliseconds(),
		InferenceRecoveryMs: ready.Sub(released).Milliseconds(),
		TotalMs:             total.Milliseconds(),
		BudgetMs:            budget.Milliseconds(),
		WithinBudget:        total <= budget,
	}
}

// k8sNameRE 是 Kubernetes 对象名（DNS label）的合法字符集，用于 flag 校验。
var k8sNameRE = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

// fatal 记录错误信息并以非零码退出（与原 main 中 os.Exit(1) 路径一致）。
func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

// fatalMsg 输出固定错误信息并以非零码退出。
func fatalMsg(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(1)
}

func readRequest(input io.Reader) (request, error) {
	var req request
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		return req, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return req, errors.New("expected exactly one JSON request")
	}
	return req, nil
}

func evaluate(input io.Reader, output io.Writer) error {
	req, err := readRequest(input)
	if err != nil {
		return err
	}
	return evaluateRequest(req, output)
}

func evaluateRequest(req request, output io.Writer) error {
	if req.Context.Now.IsZero() {
		return errors.New("context.now is required")
	}
	for i, sample := range req.Context.Window {
		if sample.At.IsZero() || sample.At.After(req.Context.Now) || sample.EquivRPS < 0 ||
			(i > 0 && !sample.At.After(req.Context.Window[i-1].At)) {
			return errors.New("load samples must have strictly increasing timestamps at or before context.now and nonnegative load")
		}
	}
	p := req.Policy
	if p.LowWatermark < 0 || p.LowWatermark >= 1 || p.HighWatermark < 0 || p.HighWatermark > 1 ||
		p.LowWindowSeconds < 0 || p.LowWindowSeconds > 86400 ||
		p.CooldownSeconds < 0 || p.CooldownSeconds > 86400 ||
		p.RestoreBudgetSeconds < 0 || p.RestoreBudgetSeconds > 3600 {
		return errors.New("invalid tidal policy")
	}
	controller := tidal.New(p.LowWatermark, p.HighWatermark,
		time.Duration(p.LowWindowSeconds)*time.Second,
		time.Duration(p.CooldownSeconds)*time.Second, p.RestoreBudgetSeconds)
	if controller.LowWM >= controller.HighWM {
		return errors.New("low watermark must be below high watermark")
	}
	decision := controller.Evaluate(&req.Context, &req.State)
	return json.NewEncoder(output).Encode(response{Decision: decision, State: req.State, ObservedReadyReplicas: req.Context.ReadyReplicas, ObservedAt: req.Context.Now,
		ProtectedReplicas: req.Context.MinReadyReplicas + req.Context.ResidentReplicas})
}

func run(input io.Reader, output io.Writer, kubeContext, namespace, pool string,
	maxAge time.Duration, publish func(string, string, string) error) error {
	if kubeContext == "" && namespace == "" && pool == "" {
		return evaluate(input, output)
	}
	if kubeContext == "" || !k8sNameRE.MatchString(namespace) || !k8sNameRE.MatchString(pool) {
		return errors.New("publishing requires --kube-context, --namespace and --freeze-pool")
	}
	req, err := readRequest(input)
	if err != nil {
		return err
	}
	now := time.Now()
	if age := now.Sub(req.Context.Now); age < 0 || age > maxAge {
		return errors.New("context.now is outside the permitted time window for cluster writes")
	}
	if req.Context.MonitoringOK && !metricsFresh(req.Context.Window, now, maxAge) {
		req.Context.MonitoringOK = false
		req.Context.Window = nil
	}
	var encoded bytes.Buffer
	if err := evaluateRequest(req, &encoded); err != nil {
		return err
	}
	var result response
	if err := json.Unmarshal(encoded.Bytes(), &result); err != nil {
		return err
	}
	if result.Decision.FreezeSilver {
		if err := publish(kubeContext, namespace, pool); err != nil {
			return err
		}
	}
	_, err = output.Write(encoded.Bytes())
	return err
}

func scaleTarget(decision tidal.Decision, ready, desired, maximum int) int {
	if decision.Action != tidal.ActionScaleUp || decision.PreemptTarget != "" ||
		decision.Replicas <= 0 || ready != desired || desired >= maximum {
		return 0
	}
	if decision.Replicas > maximum-desired {
		return maximum
	}
	return desired + decision.Replicas
}

func scaleDownTarget(decision tidal.Decision, drainID string, drainGeneration, generation int64, ready, desired, minimum int) int {
	if decision.Action != tidal.ActionScaleDown || decision.Replicas != -1 ||
		decision.ID == "" || drainID != decision.ID || ready != desired ||
		// The acknowledgment annotation update itself advances the Deployment generation.
		drainGeneration < 1 || generation-1 != drainGeneration ||
		minimum < 1 || desired <= minimum {
		return 0
	}
	return desired - 1
}

type inferenceDeployment struct {
	Metadata struct {
		ResourceVersion   string
		UID               string
		Generation        int64
		DeletionTimestamp *time.Time
		Labels            map[string]string
		Annotations       map[string]string
	}
	Spec struct {
		Replicas int
		Template struct {
			Spec struct{ NodeSelector map[string]string }
		}
	}
	Status struct {
		Replicas           int
		ReadyReplicas      int
		AvailableReplicas  int
		UpdatedReplicas    int
		ObservedGeneration int64
	}
}

func readInferenceDeployment(ctx context.Context, flags []string, pool, name string) (inferenceDeployment, error) {
	var live inferenceDeployment
	if err := kubectlJSON(ctx, flags, &live, "get", "deployment", name, "-o", "json"); err != nil {
		return live, fmt.Errorf("read inference deployment: %w", err)
	}
	if live.Metadata.Labels["traininfer.io/model-service"] != name ||
		live.Spec.Template.Spec.NodeSelector["traininfer.io/accelerator"] != pool ||
		live.Metadata.ResourceVersion == "" || live.Metadata.DeletionTimestamp != nil {
		return live, errors.New("deployment does not match the selected accelerator pool")
	}
	return live, nil
}

func handoffNeeded(observed, ready, desired, maximum int) bool {
	return observed == ready && ready == desired && desired < maximum
}

func scaleDeployment(kubeContext, namespace, pool, name string, maximum int, result response, readyBudget, releaseBudget time.Duration, confirmedDecision string, drainDeadline time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	flags := []string{"--context", kubeContext, "-n", namespace, "--request-timeout=8s"}
	live, err := readInferenceDeployment(ctx, flags, pool, name)
	if err != nil {
		return err
	}
	if live.Status.ReadyReplicas != result.ObservedReadyReplicas {
		if readyBudget > 0 {
			return errors.New("inference capacity changed since the observation; evaluate a fresh load sample")
		}
		return nil
	}
	target := scaleTarget(*result.Decision, live.Status.ReadyReplicas, live.Spec.Replicas, maximum)
	if result.Decision.Action == tidal.ActionScaleDown {
		drainGeneration, _ := strconv.ParseInt(live.Metadata.Annotations["traininfer.io/drained-generation"], 10, 64)
		drained := *result.Decision
		if confirmedDecision != "" {
			drained.ID = confirmedDecision
		}
		target = scaleDownTarget(drained, live.Metadata.Annotations["traininfer.io/drained-decision"],
			drainGeneration, live.Metadata.Generation, live.Status.ReadyReplicas, live.Spec.Replicas, result.ProtectedReplicas)
		if target == 0 {
			return errors.New("scale-down requires gateway drain confirmation for the current decision and deployment generation, and protected ready capacity")
		}
	}
	if target == 0 {
		if readyBudget > 0 {
			return errors.New("inference scale-up no longer has an applicable target")
		}
		return nil
	}
	if (readyBudget > 0 || releaseBudget > 0) && live.Metadata.UID == "" {
		return errors.New("cannot confirm inference handoff without a deployment UID")
	}
	var gate frozenGate
	if releaseBudget > 0 {
		gate, err = readFrozenGate(ctx, flags, pool, result.ObservedAt)
		if err != nil {
			return err
		}
	}
	if !drainDeadline.IsZero() && time.Now().After(drainDeadline) {
		return errors.New("drain confirmation expired before the scale request")
	}
	if releaseBudget > 0 {
		intent := inferenceReleaseIntent{Pool: pool, DeploymentUID: live.Metadata.UID,
			DrainDecisionID: live.Metadata.Annotations["traininfer.io/drained-decision"],
			GateUID:         gate.uid, FreezeTimestamp: gate.timestamp, Generation: live.Metadata.Generation + 1, Target: target}
		if err := scaleDownWithIntent(ctx, flags, name, live, intent); err != nil {
			return err
		}
		return waitForInferenceRelease(flags, name, pool, gate, intent.DeploymentUID, intent.Generation, target, releaseBudget)
	}
	// nolint:gosec // G204：exec.CommandContext 以参数切片调用 kubectl，不经过 shell，
	// 无 shell 注入面；scale 参数均为整数/受控 resourceVersion，目标为受控 Deployment。
	command := exec.CommandContext(ctx, "kubectl", append(flags, "scale", "deployment", name,
		fmt.Sprintf("--current-replicas=%d", live.Spec.Replicas),
		"--resource-version="+live.Metadata.ResourceVersion, fmt.Sprintf("--replicas=%d", target))...)
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("scale inference deployment: %w: %s", err, output)
	}
	if readyBudget > 0 {
		return waitForInferenceReady(flags, pool, name, live.Metadata.UID, live.Metadata.Generation+1, target, readyBudget)
	}
	return nil
}

func reportRecovery(operation, namespace, pool, deployment, uid, decisionID string, target int, elapsed time.Duration) {
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"operation": operation, "namespace": namespace, "pool": pool,
		"deployment": deployment, "status": "confirmed",
		"deploymentUid": uid, "targetReplicas": target, "decisionId": decisionID,
		"recoveryElapsedMs": elapsed.Milliseconds(),
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// decisionOptions 承载 main 解析出的全部命令行选项，供各阶段 helper 共享。
type decisionOptions struct {
	kubeContext          string
	namespace            string
	pool                 string
	deployment           string
	scaleDown            bool
	confirmedDecision    string
	maximum              int
	preempt              bool
	releaseBudget        time.Duration
	inferenceReleaseTime time.Duration
	inferenceReadyTime   time.Duration
	direct               bool
	metricsURL           string
	metricsMaxAge        time.Duration
	capacityURL          string
	capacityMaxAge       time.Duration
}

func main() {
	opts, recoverTraining, recoverRelease := parseDecisionFlags()
	if handleRecoveryFlags(opts, recoverTraining, recoverRelease) {
		return
	}
	drainDeadline := resolveDrainDeadline(opts)
	input := prepareInput(opts)
	validateDecisionOptions(opts)
	if opts.releaseBudget > 0 {
		assertNoPendingHandoff(opts)
	}
	var output bytes.Buffer
	if err := run(input, &output, opts.kubeContext, opts.namespace, opts.pool, opts.metricsMaxAge, publishFreeze); err != nil {
		fatal(err)
	}
	if opts.deployment != "" || opts.preempt {
		if executeDecision(opts, drainDeadline, &output) {
			return
		}
	}
	fmt.Print(output.String())
}

// parseDecisionFlags 注册并解析全部命令行 flag，返回选项结构与两条恢复路径预算。
func parseDecisionFlags() (opts decisionOptions, recoverTraining, recoverRelease time.Duration) {
	kubeContext := flag.String("kube-context", "", "Kubernetes context for publishing a training freeze")
	namespace := flag.String("namespace", "", "training namespace")
	pool := flag.String("freeze-pool", "", "training accelerator pool")
	deployment := flag.String("scale-deployment", "", "console-managed inference Deployment")
	scaleDown := flag.Bool("allow-drained-scale-down", false, "apply low-watermark decisions confirmed by the gateway")
	confirmedDecision := flag.String("confirmed-drain-decision", "", "apply a recently confirmed drain after re-evaluating live load")
	maximum := flag.Int("max-replicas", 0, "explicit upper bound for scale-up")
	preempt := flag.Bool("request-training-checkpoint", false, "publish checkpoint request for an eligible selected Silver job")
	releaseBudget := flag.Duration("wait-for-release", 0, "wait for the selected training allocation before scaling")
	inferenceReleaseBudget := flag.Duration("wait-for-inference-release", 0, "wait for scale-down before reopening training admission")
	inferenceReadyBudget := flag.Duration("wait-for-inference-ready", 0, "wait for updated inference replicas to become available after scale-up")
	direct := flag.Bool("direct-checkpoint-delivery", false, "deliver checkpoint request directly to the trainer")
	metricsURL := flag.String("metrics-url", "", "operator-configured HTTP endpoint with the live load window")
	metricsMaxAge := flag.Duration("metrics-max-age", 30*time.Second, "maximum sample age and sample gap")
	capacityURL := flag.String("capacity-url", "", "URL to fetch CapacityRecord (e.g. http://console:8080/api/capacity)")
	capacityMaxAge := flag.Duration("capacity-max-age", 14*24*time.Hour, "max age for capacity records")
	recoverReleaseFlag := flag.Duration("recover-inference-release", 0, "reconcile a persisted scale-down without another scaling decision")
	recoverTrainingFlag := flag.Duration("recover-training-handoff", 0, "reconcile a persisted high-water checkpoint and scale-up")
	flag.Parse()

	return decisionOptions{
		kubeContext: *kubeContext, namespace: *namespace, pool: *pool, deployment: *deployment,
		scaleDown: *scaleDown, confirmedDecision: *confirmedDecision, maximum: *maximum,
		preempt: *preempt, releaseBudget: *releaseBudget,
		inferenceReleaseTime: *inferenceReleaseBudget, inferenceReadyTime: *inferenceReadyBudget,
		direct: *direct, metricsURL: *metricsURL, metricsMaxAge: *metricsMaxAge,
		capacityURL: *capacityURL, capacityMaxAge: *capacityMaxAge,
	}, *recoverTrainingFlag, *recoverReleaseFlag
}

// handleRecoveryFlags 处理两条「恢复」互斥路径（--recover-training-handoff /
// --recover-inference-release）。若命中任一路径则执行恢复并返回 true（main 随即返回）。
func handleRecoveryFlags(opts decisionOptions, recoverTraining, recoverRelease time.Duration) bool {
	if recoverTraining != 0 {
		if recoverRelease != 0 || recoverTraining < 0 || recoverTraining > 5*time.Minute ||
			opts.kubeContext == "" || !k8sNameRE.MatchString(opts.namespace) ||
			!k8sNameRE.MatchString(opts.pool) || !k8sNameRE.MatchString(opts.deployment) {
			fatalMsg("--recover-training-handoff requires explicit cluster, namespace, pool, deployment and a positive budget up to 5m")
		}
		started := time.Now()
		intent, err := recoverTrainingHandoff(opts.kubeContext, opts.namespace, opts.pool, opts.deployment, recoverTraining)
		if err != nil {
			fatal(err)
		}
		reportRecovery("training-handoff", opts.namespace, opts.pool, opts.deployment, intent.DeploymentUID, intent.Decision.ID, intent.Target, time.Since(started))
		return true
	}
	if recoverRelease != 0 {
		if recoverRelease < 0 || recoverRelease > 5*time.Minute || opts.kubeContext == "" ||
			!k8sNameRE.MatchString(opts.namespace) || !k8sNameRE.MatchString(opts.pool) ||
			!k8sNameRE.MatchString(opts.deployment) {
			fatalMsg("--recover-inference-release requires explicit cluster, namespace, pool, deployment and a positive budget up to 5m")
		}
		started := time.Now()
		intent, err := recoverInferenceRelease(opts.kubeContext, opts.namespace, opts.pool, opts.deployment, recoverRelease)
		if err != nil {
			fatal(err)
		}
		reportRecovery("inference-release", opts.namespace, opts.pool, opts.deployment, intent.DeploymentUID, intent.DrainDecisionID, intent.Target, time.Since(started))
		return true
	}
	return false
}

// resolveDrainDeadline 校验 --confirmed-drain-decision 并返回排水确认的截止时间。
func resolveDrainDeadline(opts decisionOptions) time.Time {
	if opts.confirmedDecision == "" {
		return time.Time{}
	}
	_, timestamp, found := strings.Cut(opts.confirmedDecision, "-")
	at, err := time.Parse("20060102150405", timestamp)
	age := time.Since(at)
	if !opts.scaleDown || opts.metricsURL == "" || !found || err != nil || age < 0 || age > opts.metricsMaxAge {
		fatalMsg("--confirmed-drain-decision requires live metrics, scale-down enabled and a recent decision ID")
	}
	return at.Add(opts.metricsMaxAge)
}

// prepareInput 构造决策输入流：按需叠加实时负载窗口与容量记录。
func prepareInput(opts decisionOptions) io.Reader {
	var input io.Reader = os.Stdin
	if (opts.metricsURL != "" || opts.kubeContext != "") && (opts.metricsMaxAge <= 0 || opts.metricsMaxAge > 5*time.Minute) {
		fatalMsg("--metrics-max-age must be positive and at most 5m")
	}
	if opts.metricsURL != "" {
		live, err := withLiveMetrics(os.Stdin, opts.metricsURL, opts.metricsMaxAge)
		if err != nil {
			fatal(err)
		}
		input = live
	}
	if opts.capacityURL != "" {
		withCapacity, err := withLiveCapacity(input, opts.capacityURL, opts.capacityMaxAge)
		if err != nil {
			fatal(fmt.Errorf("capacity: %w", err))
		}
		input = withCapacity
	}
	return input
}

// validateDecisionOptions 校验各 flag 组合的合法性（保持原 main 中的校验顺序与消息）。
func validateDecisionOptions(opts decisionOptions) {
	if opts.direct && !opts.preempt {
		fatalMsg("--direct-checkpoint-delivery requires --request-training-checkpoint")
	}
	if opts.inferenceReadyTime < 0 || opts.inferenceReadyTime > 5*time.Minute ||
		(opts.inferenceReadyTime > 0 && opts.deployment == "") {
		fatalMsg("--wait-for-inference-ready requires --scale-deployment (maximum 5m)")
	}
	if opts.inferenceReleaseTime < 0 || opts.inferenceReleaseTime > 5*time.Minute ||
		(opts.inferenceReleaseTime > 0 && !opts.scaleDown) {
		fatalMsg("--wait-for-inference-release requires --allow-drained-scale-down (maximum 5m)")
	}
	if opts.scaleDown && opts.deployment == "" {
		fatalMsg("--allow-drained-scale-down requires --scale-deployment")
	}
	if opts.releaseBudget < 0 || opts.releaseBudget > 5*time.Minute ||
		(opts.releaseBudget > 0 && (!opts.preempt || opts.deployment == "")) {
		fatalMsg("--wait-for-release requires checkpoint and deployment options (maximum 5m)")
	}
	if opts.preempt && opts.pool == "" {
		fatalMsg("--request-training-checkpoint requires --freeze-pool")
	}
	if (opts.deployment == "") != (opts.maximum == 0) || (opts.deployment != "" &&
		(opts.pool == "" || opts.maximum < 1 || opts.maximum > 16 ||
			!k8sNameRE.MatchString(opts.deployment))) {
		fatalMsg("scale-up requires --scale-deployment, --freeze-pool and --max-replicas (1–16)")
	}
}

// assertNoPendingHandoff 在 --wait-for-release 时拒绝存在未完成训练交接的 Deployment。
func assertNoPendingHandoff(opts decisionOptions) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	live, err := readInferenceDeployment(ctx, handoffFlags(opts.kubeContext, opts.namespace), opts.pool, opts.deployment)
	cancel()
	if err == nil {
		if previous, decodeErr := readTrainingHandoff(live); decodeErr == nil &&
			previous.stage(live, opts.pool) == "pending" {
			err = errors.New("deployment has a pending training handoff; use --recover-training-handoff")
		}
	}
	if err != nil {
		fatal(err)
	}
}

// executeDecision 解析决策输出并按需执行检查点/训练释放/推理扩缩容。
// output 在成功路径上会被重写为含 restoration 的最终结果。
// 返回值 handled=true 表示本函数已自行输出最终结果（如「跳过检查点」分支），
// main 不应再重复打印 output。
func executeDecision(opts decisionOptions, drainDeadline time.Time, output *bytes.Buffer) (handled bool) {
	var result response
	var checkpointStarted, released time.Time
	var intent trainingHandoffIntent
	var failedStage string
	err := json.Unmarshal(output.Bytes(), &result)
	if err == nil && opts.confirmedDecision != "" && result.Decision.Action != tidal.ActionScaleDown {
		err = errors.New("fresh load no longer permits the confirmed scale-down")
	}
	if err == nil {
		handled, err = guardCheckpointPrecondition(opts, &result, output)
		if handled {
			return true
		}
	}
	if err == nil && opts.preempt && result.Decision.PreemptTarget != "" {
		checkpointStarted = time.Now()
		failedStage = "checkpoint-request"
		if opts.releaseBudget > 0 {
			intent, err = persistTrainingHandoff(opts.kubeContext, opts.namespace, opts.pool, opts.deployment, opts.maximum, result, opts.direct)
			if err == nil {
				err = publishCheckpoint(opts.kubeContext, opts.namespace, opts.pool, *result.Decision, opts.direct, intent.Request)
			}
		} else {
			err = publishCheckpoint(opts.kubeContext, opts.namespace, opts.pool, *result.Decision, opts.direct)
		}
	}
	if err == nil && opts.releaseBudget > 0 && result.Decision.PreemptTarget != "" {
		failedStage = "training-release"
		released, err = runTrainingRelease(opts, &result, intent)
		if err == nil {
			failedStage = "inference-recovery"
			err = finishTrainingScale(opts.kubeContext, opts.namespace, opts.pool, opts.deployment, intent, opts.inferenceReadyTime)
		}
	}
	if !checkpointStarted.IsZero() && opts.releaseBudget > 0 && opts.inferenceReadyTime > 0 {
		err = recordRestoration(opts, &result, checkpointStarted, released, failedStage, err, output)
	}
	if err == nil && opts.deployment != "" && result.Decision.Action == tidal.ActionScaleUp && result.Decision.PreemptTarget == "" {
		err = scaleDeployment(opts.kubeContext, opts.namespace, opts.pool, opts.deployment, opts.maximum, result, opts.inferenceReadyTime, 0, "", time.Time{})
	}
	if err == nil && opts.scaleDown && result.Decision.Action == tidal.ActionScaleDown {
		err = scaleDeployment(opts.kubeContext, opts.namespace, opts.pool, opts.deployment, opts.maximum, result, 0, opts.inferenceReleaseTime, opts.confirmedDecision, drainDeadline)
	}
	if err != nil {
		fatal(err)
	}
	return false
}

// guardCheckpointPrecondition 在发起检查点请求前复核目标推理容量是否仍可交接。
// 返回 handled=true 表示容量已变化/到上限，应跳过检查点并直接输出当前决策结果。
func guardCheckpointPrecondition(opts decisionOptions, result *response, output *bytes.Buffer) (handled bool, err error) {
	if !opts.preempt || opts.deployment == "" || result.Decision.PreemptTarget == "" {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	flags := []string{"--context", opts.kubeContext, "-n", opts.namespace, "--request-timeout=8s"}
	live, readErr := readInferenceDeployment(ctx, flags, opts.pool, opts.deployment)
	cancel()
	if readErr != nil {
		return false, readErr
	}
	if !handoffNeeded(result.ObservedReadyReplicas, live.Status.ReadyReplicas, live.Spec.Replicas, opts.maximum) {
		fmt.Fprintln(os.Stderr, "checkpoint request skipped: target inference capacity already changed or is at its limit")
		fmt.Print(output.String())
		return true, nil
	}
	return false, nil
}

// runTrainingRelease 等待被选中的训练分配释放，返回释放完成时间。
func runTrainingRelease(opts decisionOptions, result *response, intent trainingHandoffIntent) (time.Time, error) {
	err := waitForRelease(opts.kubeContext, opts.namespace, opts.pool, *result.Decision, opts.releaseBudget, intent.Request)
	if err != nil {
		return time.Time{}, err
	}
	return time.Now(), nil
}

// recordRestoration 记录潮汐交接的恢复耗时（成功或失败），并在成功时把
// restoration 回填进 output。err 为传入的既有错误（可能为 nil）。
func recordRestoration(opts decisionOptions, result *response, checkpointStarted, released time.Time, failedStage string, err error, output *bytes.Buffer) error {
	finished := time.Now()
	record := restorationRecord{
		DecisionID: result.Decision.ID, Deployment: opts.deployment, CompletedAt: finished.UTC(),
	}
	if err == nil {
		result.Restoration = measureRestoration(checkpointStarted, released, finished,
			time.Duration(result.Decision.PreemptDeadS)*time.Second)
		record.Restoration = result.Restoration
	} else {
		record.FailedStage = failedStage
	}
	if recordErr := publishRestoration(opts.kubeContext, opts.namespace, opts.pool, record); recordErr != nil {
		fmt.Fprintln(os.Stderr, "could not record tidal handoff:", recordErr)
	}
	if err == nil {
		output.Reset()
		return json.NewEncoder(output).Encode(result)
	}
	return err
}
