package tidal

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	apps "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// 潮汐控制器使用的注解与 ConfigMap 约定。
const (
	// LoadRPSAnnotation 模拟负载信号：Deployment 上标注当前 RPS。
	LoadRPSAnnotation = "traininfer.io/load-rps"

	// PolicyConfigMapName 潮汐策略 ConfigMap 名称。
	PolicyConfigMapName = "traininfer-tidal-policy"

	// FreezeConfigMapName Silver 准入冻结门禁 ConfigMap 名称。
	FreezeConfigMapName = "traininfer-tidal-admission"

	// StateConfigMapName 控制器决策状态（冷却窗口 / 序列号）持久化 ConfigMap 名称。
	StateConfigMapName = "traininfer-tidal-controller-state"
)

// Policy 从 ConfigMap 读取的潮汐策略参数。
type Policy struct {
	RPSPerReplica float64
	MinReady      int
	HighWM        float64
	LowWM         float64
	// LowWindow / Cooldown 单位秒（ConfigMap 中以整数字符串存储）。
	LowWindowSec int
	CooldownSec  int
}

// LoadHistory 按 Deployment 名维护的负载采样窗口。
// 每次 reconcile 追加一个当前 RPS 采样，供 Evaluate 使用。
type LoadHistory struct {
	mu      sync.Mutex
	samples map[string][]LoadSample
	max     int
}

// NewLoadHistory 构造采样窗口（max 为保留的最大采样数）。
func NewLoadHistory(max int) *LoadHistory {
	if max <= 0 {
		max = 120
	}
	return &LoadHistory{samples: make(map[string][]LoadSample), max: max}
}

// Append 追加一个采样并截断到 max。
func (h *LoadHistory) Append(name string, s LoadSample) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.samples[name] = append(h.samples[name], s)
	if len(h.samples[name]) > h.max {
		h.samples[name] = h.samples[name][len(h.samples[name])-h.max:]
	}
}

// Window 返回某 Deployment 当前的完整采样窗口（拷贝）。
func (h *LoadHistory) Window(name string) []LoadSample {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]LoadSample, len(h.samples[name]))
	copy(out, h.samples[name])
	return out
}

// Reconciler 常驻潮汐控制器。
//
// 主循环：list Deployment（带潮汐注解）→ 读取策略 → 构造 EvalContext →
// Evaluate → 执行 scale / freeze → 写 annotation → sleep(interval)。
// 使用 client-go 的 appsv1 + corev1 typed client 操作原生 K8s 对象。
type Reconciler struct {
	client     kubernetes.Interface
	namespace  string
	controller *Controller
	state      *State
	history    *LoadHistory
	dryRun     bool
	logf       func(msg string, kv ...any)
	// StateStore 可选的决策状态持久化（冷却窗口 / 序列号）。nil 时状态仅存内存。
	StateStore StateStore
	// DecisionHook 可选的决策回调：每次 Evaluate 产生 Decision 后调用（best-effort，
	// 用于指标采集 / 观测）。nil 表示不回调。
	DecisionHook func(*Decision)
	// StateSaveErrorHook 可选的回调：决策状态持久化（Save）失败时调用，用于
	// 指标采集 / 告警（best-effort）。nil 表示不回调。
	StateSaveErrorHook func(err error)
	// OnReconcile 可选的 reconcile 耗时回调：每次 reconcile 循环结束后调用，
	// 传入本轮耗时。nil 表示不回调。
	OnReconcile func(duration time.Duration)
	// monitoringOK 返回监控（网关 /metrics 信号链）当前是否可用。
	// 决定 EvalContext.MonitoringOK：true（默认）→ 正常决策；false →
	// Evaluate 走「监控缺失 → 冻结让渡」安全分支（ActionFreeze + FreezeSilver）。
	// nil 时默认视为监控可用（保持既有行为，所有既有测试不受影响）。
	// 生产部署可由真实探针（抓取网关 /metrics 的成功率 / 时延）驱动，
	// 使「metrics 不可达 → 冻结」安全分支真正生效。
	monitoringOK func() bool
}

// NewReconciler 构造潮汐 Reconciler。
func NewReconciler(client kubernetes.Interface, namespace string, c *Controller) *Reconciler {
	return &Reconciler{
		client:     client,
		namespace:  namespace,
		controller: c,
		state:      &State{},
		history:    NewLoadHistory(120),
		logf:       func(msg string, kv ...any) {},
	}
}

// SetDryRun 设置 dry-run 模式（只 log 不执行写操作）。
func (r *Reconciler) SetDryRun(dry bool) { r.dryRun = dry }

// SetLogger 注入日志函数（结构化 JSON，每行一条）。
func (r *Reconciler) SetLogger(f func(msg string, kv ...any)) {
	if f != nil {
		r.logf = f
	}
}

// SetDecisionHook 注入决策回调（指标采集用）。nil 清除。
func (r *Reconciler) SetDecisionHook(f func(*Decision)) { r.DecisionHook = f }

// SetOnReconcile 注入 reconcile 耗时回调（指标采集用）。nil 清除。
func (r *Reconciler) SetOnReconcile(f func(duration time.Duration)) { r.OnReconcile = f }

// SetStateSaveErrorHook 注入状态持久化失败回调（指标采集 / 告警用）。nil 清除。
func (r *Reconciler) SetStateSaveErrorHook(f func(err error)) { r.StateSaveErrorHook = f }

// SetMonitoringOK 注入「监控是否可用」判定函数。nil 恢复默认（视为监控可用）。
// 生产部署据此把「网关 /metrics 不可达」映射为 MonitoringOK=false，
// 从而让 Evaluate 走冻结让渡安全分支。
func (r *Reconciler) SetMonitoringOK(f func() bool) { r.monitoringOK = f }

// isMonitoringOK 返回监控是否可用；未注入判定时默认 true（保持既有行为）。
func (r *Reconciler) isMonitoringOK() bool {
	if r.monitoringOK == nil {
		return true
	}
	return r.monitoringOK()
}

// Run 启动主循环，直到 ctx 取消。
// 每次循环：reconcile 一次 → 等待 interval 或 ctx 取消。
func (r *Reconciler) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	r.logf("tidal-controller started", "namespace", r.namespace, "interval", interval.String(), "dryRun", r.dryRun)

	// 启动时恢复决策状态（冷却窗口 / 序列号），保证重启后仍满足「不振荡」约束。
	// 恢复失败不致命：沿用内存态（零值），仅记录日志。
	if r.StateStore != nil {
		loaded, err := r.StateStore.Load()
		if err != nil {
			r.logf("state load error (starting fresh)", "error", err.Error())
		} else if loaded != nil {
			r.state = loaded
			r.logf("state restored", "lastScaleAt", r.state.LastScaleAt.Format(time.RFC3339), "seq", r.state.Seq)
		}
	}

	// 立即执行第一次 reconcile，不先 sleep。
	for {
		start := time.Now()
		if err := r.reconcile(ctx); err != nil {
			r.logf("reconcile error", "error", err.Error())
		}
		elapsed := time.Since(start)
		if r.OnReconcile != nil {
			r.OnReconcile(elapsed)
		}
		wait := interval - elapsed
		if wait < 0 {
			wait = 0
		}
		select {
		case <-ctx.Done():
			r.logf("tidal-controller stopped", "reason", ctx.Err().Error())
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// reconcile 单次循环：list → evaluate → execute（以当前时间为 now）。
func (r *Reconciler) reconcile(ctx context.Context) error {
	return r.reconcileAt(ctx, time.Now())
}

// reconcileAt 同 reconcile，但使用调用方给定的 now（便于测试固定时钟，
// 以确定性断言冷却窗口行为）。
func (r *Reconciler) reconcileAt(ctx context.Context, now time.Time) error {
	deps, err := r.client.AppsV1().Deployments(r.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list deployments: %w", err)
	}

	policy, err := r.readPolicy(ctx)
	if err != nil {
		r.logf("policy read error (using controller defaults)", "error", err.Error())
		policy = &Policy{}
	}

	for i := range deps.Items {
		dep := &deps.Items[i]
		if dep.DeletionTimestamp != nil {
			continue
		}
		if err := r.reconcileDeployment(ctx, dep, policy, now); err != nil {
			r.logf("reconcile deployment error", "deployment", dep.Name, "error", err.Error())
		}
	}
	return nil
}

// readPolicy 从 ConfigMap 读取潮汐策略；不存在时返回零值（用 controller 默认）。
//
// 数值解析失败不再静默吞掉：此前 ParseFloat/Atoi 的 error 被直接丢弃，
// "highWM": "abc" 会得到 0，再经 applyPolicyToController 的「<=0 视为未配置」
// 回退到默认值——错误配置被完全掩盖，运维改了 ConfigMap 却毫无反应且无任何
// 日志。这里改为记录 ERROR 并返回错误：调用方（reconcileAt）已按
// "policy read error (using controller defaults)" 处理，即整体退回构造默认，
// 行为与之前一致，但错误终于可见。
//
// reconcileAt 在读取失败时改用空策略，避免部分配置生效。
//
// 注意：返回 error 时 p 仍被返回，调用方会照常使用；但 reconcileAt 只在
// err != nil 时打日志、仍继续用该 policy。为避免「半套生效」，此处让
// applyPolicyToController 的 valid() 承担最终防线（非法水位一律不覆盖）。
func (r *Reconciler) readPolicy(ctx context.Context) (*Policy, error) {
	cm, err := r.client.CoreV1().ConfigMaps(r.namespace).Get(ctx, PolicyConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &Policy{}, nil
		}
		return nil, err
	}
	p := &Policy{}
	var bad []string
	parseF := func(key string, dst *float64) {
		v, ok := cm.Data[key]
		if !ok {
			return
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			bad = append(bad, key+"="+v)
			return
		}
		*dst = f
	}
	parseI := func(key string, dst *int) {
		v, ok := cm.Data[key]
		if !ok {
			return
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			bad = append(bad, key+"="+v)
			return
		}
		*dst = n
	}
	parseF("rpsPerReplica", &p.RPSPerReplica)
	parseI("minReady", &p.MinReady)
	parseF("highWM", &p.HighWM)
	parseF("lowWM", &p.LowWM)
	parseI("lowWindowSec", &p.LowWindowSec)
	parseI("cooldownSec", &p.CooldownSec)
	if len(bad) > 0 {
		return p, fmt.Errorf("invalid policy values in %s: %s", PolicyConfigMapName,
			strings.Join(bad, ", "))
	}
	return p, nil
}

// applyPolicyToController 把策略 ConfigMap 中的水位 / 低水位窗口 / 冷却应用到
// controller，使其真正影响 Evaluate 的判定。
//
// 此前 readPolicy 解析了 highWM / lowWM / lowWindowSec / cooldownSec，却只有
// rpsPerReplica 与 minReady 被消费——其余四项解析后直接丢弃，实际生效的永远
// 是 main.go 里 tidal.New(...) 的硬编码默认值（0.30/0.75、15m、10m）。于是策略
// 里的低水位窗口**静默失效**：把 lowWindowSec 调小毫无作用，缩容仍要求采样窗口
// 覆盖 LowWindow*9/10（默认 13.5 分钟），任何短于该时长的观测都会被判为
// "low watermark but window incomplete: hold"。
//
// Controller 的这四个字段是导出的，且每次 reconcile 都会重读策略，故每轮覆盖
// 即可让策略变更即时生效。仅在策略显式给出正值时覆盖：留空/为 0 表示「不覆盖，
// 沿用构造时的默认」，避免把未配置的项误清零值（0 水位会让 Evaluate 失去
// fail-safe 语义）。
//
// 合法性校验（validate）：覆盖前必须拒绝非法水位。tidal-decision 一直校验
// lowWM < highWM 且水位落在 [0,1)，但 reconciler 这条路径此前没有——而本函数
// 让策略值第一次真正进入 controller，于是非法配置从「解析后丢弃、无害」变成
// 「真的生效、有害」：
//
//   - 倒置（lowWM >= highWM）：Evaluate 的 overloaded 与 underloaded 判定可能
//     同时成立，同一份输入给出互相矛盾的决策（反复扩缩振荡）。
//   - 越界（如 highWM=5.0）：latestRPS > 5*readyCap 恒假 → 永不扩容，容量静默
//     卡死在现有副本数。
//   - 解析失败被静默吞掉：readPolicy 用 ParseFloat 且丢弃 error，"abc" 会得到
//     0，再经「<=0 视为未配置」回退到默认——恰好掩盖了错误配置。
//
// 校验失败时**整份策略都不覆盖**（保留构造默认），而不是部分生效：半套参数
// （新高水位 + 旧低水位）比全用默认值更难排查。
func applyPolicyToController(c *Controller, policy *Policy) {
	if policy == nil || c == nil {
		return
	}
	if !policy.valid() {
		return
	}
	if policy.HighWM > 0 {
		c.HighWM = policy.HighWM
	}
	if policy.LowWM > 0 {
		c.LowWM = policy.LowWM
	}
	if policy.LowWindowSec > 0 {
		c.LowWindow = time.Duration(policy.LowWindowSec) * time.Second
	}
	if policy.CooldownSec > 0 {
		c.Cooldown = time.Duration(policy.CooldownSec) * time.Second
	}
}

// valid 判断水位是否可用于覆盖 controller。零值视为「未配置」而合法
// （由调用方跳过覆盖）；一旦两个水位都给出，就必须满足
// 0 < lowWM < highWM < 1，与 tidal-decision 的校验口径一致。
//
// 只校验水位而不校验窗口/冷却：后两者的 <=0 已由调用方解释为「未配置」，
// 而负值在 time.Duration 下会得到负的窗口，使 windowComplete 恒真
// （span >= 负数），等于绕过冷启动保护——故此处一并拒绝负值。
func (p *Policy) valid() bool {
	if p == nil {
		return false
	}
	if p.LowWindowSec < 0 || p.CooldownSec < 0 {
		return false
	}
	// 两者皆未配置：无可校验，交给默认值。
	if p.HighWM <= 0 && p.LowWM <= 0 {
		return true
	}
	// 只配置了一个水位：无法判定相对次序，要求其在 (0,1) 内。
	if p.HighWM <= 0 || p.LowWM <= 0 {
		wm := p.HighWM
		if p.LowWM > 0 {
			wm = p.LowWM
		}
		return wm > 0 && wm < 1
	}
	return p.LowWM > 0 && p.LowWM < p.HighWM && p.HighWM < 1
}

// reconcileDeployment 对单个 Deployment 执行一次潮汐决策与执行。
func (r *Reconciler) reconcileDeployment(ctx context.Context, dep *apps.Deployment, policy *Policy, now time.Time) error {
	// 只处理带潮汐注解的 Deployment。
	if _, ok := dep.Annotations[LoadRPSAnnotation]; !ok {
		return nil
	}

	// 1. 读取当前 RPS（模拟负载信号）。
	rpsStr := dep.Annotations[LoadRPSAnnotation]
	rps, err := strconv.ParseFloat(rpsStr, 64)
	if err != nil {
		r.logf("invalid load-rps annotation", "deployment", dep.Name, "value", rpsStr)
		return nil
	}

	// 2. 追加采样到历史窗口。
	sample := LoadSample{At: now, EquivRPS: rps}
	r.history.Append(dep.Name, sample)
	window := r.history.Window(dep.Name)

	// 2b. 把策略中的水位/窗口/冷却应用到 controller（见 applyPolicyToController）。
	// 必须作用在副本上：r.controller 是所有 Deployment 共享的，若就地覆盖，
	// 前一个 Deployment 的策略会泄漏到后续评估，导致「A 的水位在管 B」。
	controller := *r.controller
	applyPolicyToController(&controller, policy)

	// 3. 构造 EvalContext。
	ready := int(dep.Status.ReadyReplicas)
	// 若策略设置了 RPSPerReplica 则使用，否则回退到 0（Evaluate 会 fail-closed）。
	rpsPerReplica := policy.RPSPerReplica
	if rpsPerReplica <= 0 {
		rpsPerReplica = 10 // 默认单副本 10 RPS（压测标定值）
	}
	minReady := policy.MinReady
	if minReady <= 0 {
		minReady = 1
	}
	evalCtx := &EvalContext{
		Now:              now,
		Window:           window,
		ReadyReplicas:    ready,
		RPSPerReplica:    rpsPerReplica,
		MinReadyReplicas: minReady,
		// 监控是否可用：未注入判定时默认 true（既有行为）；生产可由网关
		// /metrics 抓取健康度驱动，false 时 Evaluate 走冻结让渡安全分支。
		MonitoringOK: r.isMonitoringOK(),
	}
	// TTFTLimitMS 从策略读取（可选，默认 0 表示不检查 TTFT）。
	// RPSPerReplica 若策略未设，回退到 controller 的默认逻辑（由 Evaluate 处理）。

	// 4. Evaluate → Decision。
	dec := controller.Evaluate(evalCtx, r.state)

	// 4b. 决策回调（指标采集等，best-effort）。
	if r.DecisionHook != nil {
		r.DecisionHook(dec)
	}

	// 5. 记录决策（log + annotation）。
	r.logf("decision",
		"deployment", dep.Name,
		"action", dec.Action,
		"reason", dec.Reason,
		"replicas", dec.Replicas,
		"freezeSilver", dec.FreezeSilver,
		"readyReplicas", dep.Status.ReadyReplicas,
		"specReplicas", int32Value(dep.Spec.Replicas),
		"rps", rps,
		"decisionID", dec.ID,
	)
	if err := r.annotateDecision(ctx, dep, dec); err != nil {
		r.logf("annotate decision error (non-fatal)", "deployment", dep.Name, "error", err.Error())
	}
	// 6. 持久化决策状态（冷却窗口 / 序列号）。仅在非 NoAction 决策后写，best-effort。
	r.persistState(dec)

	// 7. 执行决策（scale / freeze）。
	if r.dryRun {
		if dec.Action != ActionHold {
			r.logf("DRY-RUN: would execute", "deployment", dep.Name, "action", dec.Action, "replicas", dec.Replicas)
		}
		return nil
	}
	return r.execute(ctx, dep, dec, rps, rpsPerReplica)
}

// persistState 在发生非 NoAction 决策后把最新决策状态写回 StateStore（best-effort）。
//
// 写失败以 ERROR 级记录（而非 WARNING）：状态持久化失败意味着冷却窗口 / 序列号
// 未落盘，下次重启时冷却状态会重置，可能导致潮汐伸缩振荡（oscillation）。
// 进程内内存态仍是权威，本次决策继续执行、下次决策重试持久化，但必须告警。
func (r *Reconciler) persistState(dec *Decision) {
	if r.StateStore == nil || dec == nil || dec.Action == ActionHold {
		return
	}
	if err := r.StateStore.Save(r.state); err != nil {
		// 状态持久化失败 = ERROR：冷却窗口未持久化，重启后冷却重置，有振荡风险。
		r.logf("state persist failed (cooldown resets on next restart, risking oscillation)", "level", "ERROR", "deployment", "n/a", "action", dec.Action, "error", err.Error())
		if r.StateSaveErrorHook != nil {
			r.StateSaveErrorHook(err)
		}
	}
}

// execute 根据 Decision 执行 scale 或 freeze。
// rps 与 rpsPerReplica 用于幂等性判断：scale-up 时若当前 replicas
// 已满足负载需求（spec >= ceil(rps/rpsPerReplica)），跳过执行。
func (r *Reconciler) execute(ctx context.Context, dep *apps.Deployment, dec *Decision, rps, rpsPerReplica float64) error {
	switch dec.Action {
	case ActionScaleUp, ActionScaleDown:
		if err := r.scaleDeployment(ctx, dep, dec, rps, rpsPerReplica); err != nil {
			return err
		}
		// 过载扩容同样要冻结 Silver 准入。Evaluate 的 handleOverload 在**所有**
		// 过载分支上置 FreezeSilver=true（含冷却期内仅预热的分支），语义是
		// 「高水位 → 冻结让渡，把容量留给在线推理」。但此前本函数只在
		// ActionFreeze 分支消费该标志，scale-up 路径把它直接丢弃：决策日志里
		// 明明写着 freezeSilver=true，ConfigMap 却从未被写入，门禁形同虚设。
		// 这是真实缺陷（kind e2e 实测复现：controller 决策 scale-up 且
		// freezeSilver=true，但 traininfer-tidal-admission 始终不存在）。
		// 必须在 scaleDeployment 成功之后才写门禁——扩容失败时冻结会让容量
		// 既没扩上去、又回不去训练侧，是最坏组合。
		if dec.FreezeSilver {
			return r.setFreezeGate(ctx, true)
		}
		return nil
	case ActionFreeze:
		if dec.FreezeSilver {
			return r.setFreezeGate(ctx, true)
		}
		return nil
	default:
		return nil
	}
}

// scaleDeployment 乐观锁更新 Deployment replicas（GET → modify → UPDATE）。
// 409 冲突时重试（最多 3 次）。
// 幂等性：scale-up 时若 spec.replicas 已满足 ceil(rps/rpsPerReplica)，跳过。
func (r *Reconciler) scaleDeployment(ctx context.Context, dep *apps.Deployment, dec *Decision, rps, rpsPerReplica float64) error {
	current := int32Value(dep.Spec.Replicas)
	// 防溢出：dec.Replicas 为 int 增量，先用 int64 计算目标并钳制到 int32
	// 边界，再转 int32，避免 current+delta 溢出（K8s replicas 上限即 int32）。
	// 正常决策（|delta| 为个位数副本数）不受影响。
	//
	// 转换本身由 clampInt64ToInt32 保证安全：该函数在返回前已把值钳进
	// [math.MinInt32, math.MaxInt32]，gosec 无法跨函数证明这一点，故在
	// 钳制函数内部标注 nolint，而不是在每个调用点重复标注。
	target := clampInt64ToInt32(int64(current) + int64(dec.Replicas))

	// 幂等性检查：scale-up 时若当前 spec.replicas 已满足负载需求，跳过。
	if dec.Action == ActionScaleUp && rpsPerReplica > 0 {
		satisfied := int32(math.Ceil(rps / rpsPerReplica))
		if current >= satisfied {
			r.logf("idempotent skip (already at target)", "deployment", dep.Name, "current", current, "satisfied", satisfied)
			return nil
		}
	}
	// 保护 minReady。
	if target < 1 {
		target = 1
	}

	r.logf("scaling", "deployment", dep.Name, "from", current, "to", target, "action", dec.Action)

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		// 重新 GET 获取最新 resourceVersion（乐观锁）。
		fresh, err := r.client.AppsV1().Deployments(r.namespace).Get(ctx, dep.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get deployment: %w", err)
		}
		if fresh.Spec.Replicas != nil {
			fresh.Spec.Replicas = &target
		}
		_, err = r.client.AppsV1().Deployments(r.namespace).Update(ctx, fresh, metav1.UpdateOptions{})
		if err == nil {
			return nil
		}
		if apierrors.IsConflict(err) {
			lastErr = err
			r.logf("conflict, retrying", "deployment", dep.Name, "attempt", attempt+1)
			continue
		}
		return fmt.Errorf("update deployment: %w", err)
	}
	return fmt.Errorf("update deployment after 3 attempts: %w", lastErr)
}

// setFreezeGate 更新 ConfigMap 门禁（冻结/解冻 Silver 准入）。
// 乐观锁 + 重试。
func (r *Reconciler) setFreezeGate(ctx context.Context, frozen bool) error {
	value := "frozen"
	if !frozen {
		value = "open"
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		cm, err := r.client.CoreV1().ConfigMaps(r.namespace).Get(ctx, FreezeConfigMapName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			// 创建新 ConfigMap。
			nowStr := time.Now().UTC().Format(time.RFC3339)
			data := map[string]string{"status": value, "updatedAt": nowStr}
			if frozen {
				data["frozenAt"] = nowStr
			}
			cm = &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      FreezeConfigMapName,
					Namespace: r.namespace,
					Labels:    map[string]string{"traininfer.io/managed-by": "tidal-controller"},
				},
				Data: data,
			}
			_, err = r.client.CoreV1().ConfigMaps(r.namespace).Create(ctx, cm, metav1.CreateOptions{})
			if err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("create freeze configmap: %w", err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("get freeze configmap: %w", err)
		}
		if cm.Data == nil {
			cm.Data = make(map[string]string)
		}
		if cm.Data["status"] == value {
			return nil // 已经是目标状态，幂等。
		}
		cm.Data["status"] = value
		cm.Data["updatedAt"] = time.Now().UTC().Format(time.RFC3339)
		if frozen {
			cm.Data["frozenAt"] = time.Now().UTC().Format(time.RFC3339)
		}
		_, err = r.client.CoreV1().ConfigMaps(r.namespace).Update(ctx, cm, metav1.UpdateOptions{})
		if err == nil {
			return nil
		}
		if apierrors.IsConflict(err) {
			lastErr = err
			continue
		}
		return fmt.Errorf("update freeze configmap: %w", err)
	}
	return fmt.Errorf("update freeze configmap after 3 attempts: %w", lastErr)
}

// annotateDecision 将最新决策写入 Deployment annotation（审计追溯）。
func (r *Reconciler) annotateDecision(ctx context.Context, dep *apps.Deployment, dec *Decision) error {
	fresh, err := r.client.AppsV1().Deployments(r.namespace).Get(ctx, dep.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if fresh.Annotations == nil {
		fresh.Annotations = make(map[string]string)
	}
	fresh.Annotations["traininfer.io/last-decision"] = dec.ID
	fresh.Annotations["traininfer.io/last-action"] = dec.Action
	fresh.Annotations["traininfer.io/last-decision-at"] = time.Now().UTC().Format(time.RFC3339)
	if dec.Reason != "" {
		fresh.Annotations["traininfer.io/last-reason"] = dec.Reason
	}
	_, err = r.client.AppsV1().Deployments(r.namespace).Update(ctx, fresh, metav1.UpdateOptions{})
	return err
}

// int32Value 解引用 *int32，nil 时返回 0。
func int32Value(p *int32) int32 {
	if p == nil {
		return 0
	}
	return *p
}

// clampInt64ToInt32 把 int64 钳制到 int32 边界后再转换，避免溢出回绕。
// 用于副本数一类的增量计算：current + delta 可能超出 int32 表示范围，
// 直接转换会得到符号翻转的错误值（进而把扩容变成缩容）。钳制后取边界值，
// 对正常决策（增量远小于边界）无任何影响。
func clampInt64ToInt32(v int64) int32 {
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	if v < math.MinInt32 {
		return math.MinInt32
	}
	// 上面的两个分支已保证 v 落在 [MinInt32, MaxInt32] 内，转换不会溢出。
	// gosec 的 G115 是单点数据流分析，看不到跨语句的钳制不变式，故在此
	// 唯一收敛点标注；调用方无需重复标注。
	return int32(v) //nolint:gosec // G115: v 已在上方钳制到 int32 范围内
}
