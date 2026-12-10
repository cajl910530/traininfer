// Package tidal 实现线上服务与 Silver 训练队列之间的容量协调决策。
//
// 规格依据（规格 v1.2 第 8 节 / LLD 第 6 节）：
//   - 低水位完整窗口且 TTFT 健康：逐批摘流、终止 Pod、观察 GPU 回收、
//     开放 Silver 配额；每次决策保持 minReadyReplicas。
//   - 高水位或 TTFT 临近警戒：先启用预热余量并冻结 Silver 新入场，
//     再按优先级/检查点时效/预计释放 GPU 数选抢占对象（带截止时间）。
//   - 监控缺失时冻结让渡；冷却窗口防止振荡；人工冻结与离线抢占开关
//     需有审计事件。
package tidal

import (
	"crypto/rand"
	"fmt"
	"math"
	"time"
)

// newID 生成 32 位十六进制 UUID（标准库实现，零第三方依赖）。
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("d%06d-%s", time.Now().UnixNano(), time.Now().UTC().Format("20060102150405"))
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	var hex [32]byte
	for i, c := range b {
		hex[i*2] = "0123456789abcdef"[c>>4]
		hex[i*2+1] = "0123456789abcdef"[c&0x0f]
	}
	return string(hex[:])
}

// 决策动作。
const (
	ActionHold      = "hold"
	ActionScaleUp   = "scale-up"
	ActionScaleDown = "scale-down"
	ActionFreeze    = "freeze"
)

// LoadSample 负载采样（等效 QPS 按模型 revision 与 GPU 类别压测标定）。
type LoadSample struct {
	At            time.Time
	EquivRPS      float64
	TTFTP99MS     int
	QueueDepth    int
	InFlight      int `json:",omitempty"`
	RejectionRate float64
}

// PreemptCandidate 可抢占的 Silver 训练作业。
type PreemptCandidate struct {
	JobUID         string
	Priority       int // 越大越重要（越不应被抢占）
	CheckpointAgeS int // 最近检查点时效
	FreeableGPUs   int
	HasCheckpoint  bool // 无检查点不可抢占（Silver 语义）
}

// EvalContext 单次决策输入。
//
// 容量口径：RPSPerReplica 可由人工常量注入（旧模式），亦可由上游从
// CapacityRecord 拉取并回填（新模式，见 cmd/tidal-decision/capacity.go）。
// 新引入的 Capacity* 字段均 omitempty，保证旧请求体兼容（DisallowUnknownFields
// 下新字段已在此显式声明，故旧体缺省时不触发 unknown 错误）。
type EvalContext struct {
	Now               time.Time
	Window            []LoadSample
	ReadyReplicas     int
	PreWarmedReplicas int
	RPSPerReplica     float64
	TTFTLimitMS       int
	MinReadyReplicas  int
	ResidentReplicas  int
	MonitoringOK      bool
	ManualFreeze      bool
	SilverPreemptOn   bool
	Candidates        []PreemptCandidate
	// Capacity* 为容量记录引用追溯字段（omitempty 保证旧请求体兼容）。
	CapacityKey      *CapacityKey `json:"capacityKey,omitempty"`
	CapacityRecordID string       `json:"capacityRecordId,omitempty"`
	CapacityReject   string       `json:"capacityReject,omitempty"`
}

// Decision 容量决策（每次迁移记录 DecisionId 与原因，规格 8 节第 5 条）。
type Decision struct {
	ID            string
	Action        string
	Reason        string
	Replicas      int // 正=增，负=减
	FreezeSilver  bool
	PreemptTarget string
	PreemptDeadS  int // 抢占命令截止时间（秒）
	TTFTP99MS     int // 观测值（记录用）
}

// State 决策器内部状态（冷却窗口与 DecisionId 序列）。
type State struct {
	LastScaleAt    time.Time
	LastDecisionID string
	Seq            int
}

// 交接阶段名（规格 8 节：高水位让渡 / 低水位回归）。
const (
	PhasePrepare    = "prepare"             // 冻结 Silver 入场，校验监控与容量前提
	PhaseScaleInfer = "scale-inference"     // 逐批摘流 / 扩容推理 Deployment
	PhaseCheckpoint = "training-checkpoint" // 对抢占对象发布检查点请求
	PhaseRelease    = "training-release"    // 等待训练让出 GPU
	PhaseRecover    = "inference-recovery"  // 等待推理副本就绪，开放 Silver 配额
)

// DirectionPhases 返回某个交接方向的阶段序列。
func DirectionPhases(direction string) []string {
	switch direction {
	case DirectionToInference:
		return []string{PhasePrepare, PhaseScaleInfer, PhaseCheckpoint, PhaseRelease, PhaseRecover}
	case DirectionToTraining:
		return []string{PhasePrepare, PhaseScaleInfer, PhaseCheckpoint, PhaseRelease, PhaseRecover}
	default:
		return nil
	}
}

// HandoffExecutor 是各阶段真正触碰集群的动作抽象，由 operator
// 侧（cmd/tidal-decision）以 kubectl 实现注入。Run 接收「到目前为止
// 各阶段累计的输出数据」，返回「本阶段新增的输出数据」（如 pod_name、
// device_id、checkpoint_path），用于检查点落盘与恢复时的幂等判断。
type HandoffExecutor interface {
	Run(phase string, data map[string]string) (map[string]string, error)
}

// RunHandoff 按 direction 的完整阶段序列执行一次潮汐交接：
// 每阶段前检查 PhaseData 幂等跳过、每阶段后落盘检查点、完成后清理；
// 启动时若存在未完成检查点则自中断阶段恢复。
func RunHandoff(store CheckpointStore, decisionID, direction string, executor HandoffExecutor, now func() time.Time) (*HandoffCheckpoint, error) {
	phases := DirectionPhases(direction)
	if len(phases) == 0 {
		return nil, fmt.Errorf("unknown handoff direction %q", direction)
	}
	spec := &HandoffSpec{
		DecisionID:  decisionID,
		Direction:   direction,
		TotalPhases: len(phases),
		Now:         now,
	}
	for _, name := range phases {
		name := name // 闭包捕获阶段名，避免循环变量共享。
		spec.Phases = append(spec.Phases, Phase{
			Name: name,
			Run:  func(_ map[string]string) (map[string]string, error) { return executor.Run(name, nil) },
		})
	}
	return NewHandoffRunner(store).Run(spec)
}

// Controller 潮汐决策器（无副作用，纯函数式决策，便于回放验收）。
//
// Record 为可选的决策追溯回调：每次 Evaluate 都会创建并持久化一条
// DecisionRecord。nil 时不产生任何记录（保持原有纯函数行为）。
type Controller struct {
	LowWM          float64
	HighWM         float64
	LowWindow      time.Duration
	Cooldown       time.Duration
	RestoreBudgetS int
	Record         Record
}

// New 按策略默认值构造（水位 0.30/0.75、窗口 15m、冷却 10m、恢复 15s）。
func New(lowWM, highWM float64, lowWindow, cooldown time.Duration, restoreBudgetS int) *Controller {
	if lowWM <= 0 {
		lowWM = 0.30
	}
	if highWM <= 0 {
		highWM = 0.75
	}
	if lowWindow <= 0 {
		lowWindow = 15 * time.Minute
	}
	if cooldown <= 0 {
		cooldown = 10 * time.Minute
	}
	if restoreBudgetS <= 0 {
		restoreBudgetS = 15
	}
	return &Controller{LowWM: lowWM, HighWM: highWM, LowWindow: lowWindow, Cooldown: cooldown, RestoreBudgetS: restoreBudgetS}
}

// Evaluate 产生一次容量决策。
func (c *Controller) Evaluate(ctx *EvalContext, st *State) *Decision {
	st.Seq++
	id := newID()
	ttft := 0
	if n := len(ctx.Window); n > 0 {
		ttft = ctx.Window[n-1].TTFTP99MS
	}
	dec := &Decision{ID: id, Action: ActionHold, Reason: "steady", TTFTP99MS: ttft}

	// 决策追溯：创建记录并随决策推进在返回时持久化（最小侵入，Record 为 nil 时跳过）。
	var record *DecisionRecord
	if c.Record != nil {
		record = c.newRecord(ctx, id, ttft)
	}
	defer func() {
		if record != nil {
			c.finalizeRecord(record, dec)
			c.Record(record)
		}
	}()

	// 1. 监控缺失：冻结让渡（保守维持在线容量）。
	if !ctx.MonitoringOK {
		dec.Action = ActionFreeze
		dec.Reason = "monitoring missing: handoff frozen"
		dec.FreezeSilver = true
		return dec
	}
	// 2. 人工冻结（审计事件由控制器落盘）。
	if ctx.ManualFreeze {
		dec.Action = ActionFreeze
		dec.Reason = "manual freeze active"
		return dec
	}

	capacityPer := ctx.RPSPerReplica
	if capacityPer <= 0 || math.IsNaN(capacityPer) || math.IsInf(capacityPer, 0) {
		return c.freezeOnInvalidCapacity(ctx, dec)
	}
	readyCap := capacityPer * float64(ctx.ReadyReplicas)

	// 窗口均值（等效 QPS）。
	window := c.recentWindow(ctx)
	if len(window) == 0 {
		dec.Reason = "no load samples yet"
		return dec
	}
	avgRPS := meanRPS(window)

	// 3. 冷却窗口：防止振荡（缩/扩决策后）。
	inCooldown := !st.LastScaleAt.IsZero() && ctx.Now.Sub(st.LastScaleAt) < c.Cooldown

	// 4. 高水位或 TTFT 临近警戒 → 扩容/抢占。
	if c.handleOverload(ctx, st, dec, window, capacityPer, readyCap, ttft, inCooldown) {
		return dec
	}

	// 5. 低水位完整窗口 + TTFT 健康 + 冗余充足 → 逐批缩容。
	c.handleUnderload(ctx, st, dec, window, readyCap, avgRPS, ttft, inCooldown)
	return dec
}

// freezeOnInvalidCapacity 在容量画像非法/缺失时冻结让渡（保守维持在线容量）。
func (c *Controller) freezeOnInvalidCapacity(ctx *EvalContext, dec *Decision) *Decision {
	dec.Action = ActionFreeze
	dec.FreezeSilver = true
	if ctx.CapacityReject != "" {
		dec.Reason = "capacity record unavailable: " + ctx.CapacityReject
	} else {
		dec.Reason = "invalid capacity profile: handoff frozen"
	}
	if ctx.CapacityRecordID != "" {
		dec.Reason += " (cap=" + ctx.CapacityRecordID + ")"
	}
	return dec
}

// handleOverload 处理高水位 / TTFT 临近警戒：扩容或（冷却期内）仅预热。
// 返回 true 表示已做出扩容/预热决策（dec 已更新，调用方应返回）。
func (c *Controller) handleOverload(ctx *EvalContext, st *State, dec *Decision, window []LoadSample, capacityPer, readyCap float64, ttft int, inCooldown bool) bool {
	latest := window[len(window)-1]
	latestRPS := latest.EquivRPS
	overloaded := latestRPS > c.HighWM*readyCap
	ttftAlert := ctx.TTFTLimitMS > 0 && ttft >= int(0.8*float64(ctx.TTFTLimitMS))
	if !overloaded && !ttftAlert {
		return false
	}
	need := int(math.Ceil(latestRPS/capacityPer)) - ctx.ReadyReplicas
	if need < 1 {
		need = 1
	}
	dec.FreezeSilver = true
	if inCooldown {
		dec.Reason = "overload within cooldown: prewarmed only"
		return true
	}
	dec.Action = ActionScaleUp
	dec.Replicas = need
	// 优先使用已预热余量（早峰 15s 目标依赖就绪余量）。
	preWarmed := ctx.PreWarmedReplicas
	if preWarmed > need {
		preWarmed = need
	}
	dec.Reason = fmt.Sprintf("high watermark: current %.1f (threshold %.1f) (ttft %dms limit %dms, prewarmed %d)",
		latestRPS, c.HighWM*readyCap, ttft, ctx.TTFTLimitMS, preWarmed)
	if need-preWarmed > 0 && c.pickPreempt(ctx, dec) {
		dec.Reason += "; preempt " + dec.PreemptTarget
	}
	if ctx.CapacityRecordID != "" {
		dec.Reason += " (cap=" + ctx.CapacityRecordID + ")"
	}
	st.LastScaleAt = ctx.Now
	return true
}

// handleUnderload 处理低水位：完整窗口 + TTFT 健康 + 冗余充足时逐批缩容，
// 否则记录保持（hold）原因。
func (c *Controller) handleUnderload(ctx *EvalContext, st *State, dec *Decision, window []LoadSample, readyCap, avgRPS float64, ttft int, inCooldown bool) {
	windowComplete := c.windowComplete(window)
	underloaded := readyCap > 0 && avgRPS < c.LowWM*readyCap
	spare := ctx.ReadyReplicas - (ctx.MinReadyReplicas + ctx.ResidentReplicas)
	trafficHealthy, ttftHealthy := true, true
	for _, sample := range window {
		trafficHealthy = trafficHealthy && sample.QueueDepth == 0 && sample.RejectionRate == 0
		ttftHealthy = ttftHealthy && (ctx.TTFTLimitMS <= 0 ||
			sample.TTFTP99MS < int(0.8*float64(ctx.TTFTLimitMS)))
	}
	if underloaded && ttftHealthy && trafficHealthy && windowComplete && spare > 0 && !inCooldown {
		dec.Action = ActionScaleDown
		dec.Replicas = -1 // 逐批摘流（每次决策 1 副本，保持 minReady）
		dec.Reason = fmt.Sprintf("low watermark full window: avg %.1f < %.1f (ttft %dms healthy)",
			avgRPS, c.LowWM*readyCap, ttft)
		if ctx.CapacityRecordID != "" {
			dec.Reason += " (cap=" + ctx.CapacityRecordID + ")"
		}
		st.LastScaleAt = ctx.Now
		return
	}
	if underloaded && !windowComplete {
		dec.Reason = "low watermark but window incomplete: hold"
	} else if underloaded && !ttftHealthy {
		dec.Reason = "low watermark but ttft not healthy: hold"
	} else if underloaded && !trafficHealthy {
		dec.Reason = "low watermark but requests are queued or rejected: hold"
	} else if underloaded && spare <= 0 {
		dec.Reason = "low watermark but no spare above minReady+resident: hold"
	} else if underloaded && inCooldown {
		dec.Reason = "low watermark within cooldown: hold"
	}
}

// newRecord 以决策时已知的输入构造追溯记录。触发指标快照取窗口最近一个采样，
// 触发源按当前负载相对容量中点的方向判定（peak/trough）。
func (c *Controller) newRecord(ctx *EvalContext, id string, ttft int) *DecisionRecord {
	metrics := map[string]float64{
		"rps":               0,
		"ttftP99Ms":         float64(ttft),
		"queueDepth":        0,
		"inFlight":          0,
		"rejectionRate":     0,
		"deviceUtilization": 0,
	}
	if n := len(ctx.Window); n > 0 {
		last := ctx.Window[n-1]
		metrics["rps"] = last.EquivRPS
		metrics["queueDepth"] = float64(last.QueueDepth)
		metrics["inFlight"] = float64(last.InFlight)
		metrics["rejectionRate"] = last.RejectionRate
	}
	if n := ctx.ReadyReplicas; n > 0 {
		// 设备占用率近似：最近负载 / 就绪容量（封顶 1.0）。
		cap := ctx.RPSPerReplica * float64(n)
		if cap > 0 {
			u := last(ctx.Window).EquivRPS / cap
			if u > 1 {
				u = 1
			}
			metrics["deviceUtilization"] = u
		}
	}
	return NewDecisionRecord(id, c.triggerFor(ctx), metrics, "manual_constant",
		ctx.RPSPerReplica, DecisionNoAction, c.affectedDevices(ctx),
		c.affectedJobs(ctx), c.expectedBenefit(ctx))
}

// last 返回窗口最近一个采样（空窗口返回零值）。
func last(w []LoadSample) LoadSample {
	if len(w) == 0 {
		return LoadSample{}
	}
	return w[len(w)-1]
}

// triggerFor 根据负载方向判定触发源：当前负载高于容量中点视为峰值，否则为低谷。
func (c *Controller) triggerFor(ctx *EvalContext) string {
	sample := last(ctx.Window)
	readyCap := ctx.RPSPerReplica * float64(ctx.ReadyReplicas)
	if sample.EquivRPS > 0.5*readyCap {
		return TriggerPeak
	}
	return TriggerTrough
}

// affectedDevices 涉及的推理副本（以副本序号近似设备/节点）。
func (c *Controller) affectedDevices(ctx *EvalContext) []string {
	devices := make([]string, 0, ctx.ReadyReplicas)
	for i := 0; i < ctx.ReadyReplicas; i++ {
		devices = append(devices, fmt.Sprintf("replica-%d", i))
	}
	return devices
}

// affectedJobs 涉及的 Silver 训练作业（抢占候选）。
func (c *Controller) affectedJobs(ctx *EvalContext) []string {
	jobs := make([]string, 0, len(ctx.Candidates))
	for _, cand := range ctx.Candidates {
		jobs = append(jobs, cand.JobUID)
	}
	return jobs
}

// expectedBenefit 描述该决策的预期收益（触发前已知，交接完成后回填实际收益）。
func (c *Controller) expectedBenefit(ctx *EvalContext) string {
	sample := last(ctx.Window)
	readyCap := ctx.RPSPerReplica * float64(ctx.ReadyReplicas)
	if sample.EquivRPS > 0.5*readyCap {
		return "峰值：释放推理余量，避免过载与 TTFT 劣化"
	}
	return "低谷：将冗余推理副本归还训练队列，提升 GPU 利用率"
}

// finalizeRecord 依据最终决策回填记录的动作语义与终态。
// Evaluate 只"下达"决策，实际交接由上层执行：发生真实交接动作（scale-up/scale-down）
// 时置 in_progress，由上层完成交接后调用 MarkCompleted/MarkFailed 再次持久化；
// hold/freeze 等不动作决策保持 pending。
func (c *Controller) finalizeRecord(record *DecisionRecord, dec *Decision) {
	switch dec.Action {
	case ActionScaleUp:
		record.Decision = DecisionHandoffInference
		record.Status = RecordInProgress
	case ActionScaleDown:
		record.Decision = DecisionHandoffTraining
		record.Status = RecordInProgress
	default:
		record.Decision = DecisionNoAction
		record.Status = RecordPending
	}
}

// recentWindow 截取最近 lowWindow 内的采样。
func (c *Controller) recentWindow(ctx *EvalContext) []LoadSample {
	cutoff := ctx.Now.Add(-c.LowWindow)
	var out []LoadSample
	for _, s := range ctx.Window {
		if !s.At.Before(cutoff) && !s.At.After(ctx.Now) {
			out = append(out, s)
		}
	}
	return out
}

// windowComplete 低水位窗口是否完整覆盖（避免冷启动误缩）。
func (c *Controller) windowComplete(window []LoadSample) bool {
	if len(window) < 2 {
		return false
	}
	span := window[len(window)-1].At.Sub(window[0].At)
	return span >= c.LowWindow*9/10
}

func meanRPS(w []LoadSample) float64 {
	if len(w) == 0 {
		return 0
	}
	sum := 0.0
	for _, s := range w {
		sum += s.EquivRPS
	}
	return sum / float64(len(w))
}

// pickPreempt 按优先级（低者先）、最近检查点时效与预计释放 GPU 数
// 选抢占对象；无检查点的 Silver 不可抢占。
func (c *Controller) pickPreempt(ctx *EvalContext, dec *Decision) bool {
	if !ctx.SilverPreemptOn {
		return false
	}
	var best *PreemptCandidate
	for i := range ctx.Candidates {
		cand := &ctx.Candidates[i]
		if !cand.HasCheckpoint || cand.FreeableGPUs < 1 {
			continue // 可恢复检查点后才允许潮汐抢占。
		}
		if best == nil ||
			cand.Priority < best.Priority ||
			(cand.Priority == best.Priority && cand.CheckpointAgeS < best.CheckpointAgeS) ||
			(cand.Priority == best.Priority && cand.CheckpointAgeS == best.CheckpointAgeS && cand.FreeableGPUs > best.FreeableGPUs) {
			best = cand
		}
	}
	if best == nil {
		return false
	}
	dec.PreemptTarget = best.JobUID
	// 截止时间：由设备回收、推理就绪与探针耗时反推的宽限期，
	// 下限为恢复预算。
	dec.PreemptDeadS = c.RestoreBudgetS
	return true
}
