package tidal

import (
	"math"
	"testing"
	"time"
)

const (
	step   = 1 * time.Minute
	perRep = 20.0 // 压测标定的单副本等效 QPS
)

// runReplay 按 1 分钟步长驱动决策器并模拟集群副本变化。
func runReplay(t *testing.T, from time.Time, minutes int, rpsAt func(i int) float64,
	ttftAt func(i int) int, monitoring func(i int) bool,
	cands []PreemptCandidate, preWarmed int) ([]Decision, []int) {
	t.Helper()
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	st := &State{}
	minReady, resident := 2, 1
	ready := 4
	window := []LoadSample{}
	var decisions []Decision
	var readyTrace []int
	for i := 0; i < minutes; i++ {
		now := from.Add(time.Duration(i) * step)
		window = append(window, LoadSample{
			At: now, EquivRPS: rpsAt(i), TTFTP99MS: ttftAt(i),
		})
		if len(window) > 60 {
			window = window[len(window)-60:]
		}
		ctx := &EvalContext{
			Now: now, Window: window,
			ReadyReplicas: ready, PreWarmedReplicas: preWarmed,
			RPSPerReplica: perRep, TTFTLimitMS: 500,
			MinReadyReplicas: minReady, ResidentReplicas: resident,
			MonitoringOK: monitoring(i), ManualFreeze: false,
			SilverPreemptOn: true, Candidates: cands,
		}
		dec := ctl.Evaluate(ctx, st)
		decisions = append(decisions, *dec)
		// 模拟集群执行：扩=立即就绪（预热副本）或经恢复预算（抢占），
		// 缩=摘流后 1 分钟完成。
		switch dec.Action {
		case ActionScaleUp:
			ready += dec.Replicas
		case ActionScaleDown:
			ready--
		}
		if ready < minReady {
			t.Fatalf("ready %d below minReady %d at %s", ready, minReady, now)
		}
		readyTrace = append(readyTrace, ready)
	}
	return decisions, readyTrace
}

func TestDayNightReplay(t *testing.T) {
	from := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	// 昼夜曲线：白天峰值 100（5 副本饱和），夜间低谷 8。
	rps := func(i int) float64 {
		hour := float64(i) / 60.0
		return 54 + 46*math.Sin(2*math.Pi*(hour-9)/24.0)
	}
	decisions, ready := runReplay(t, from, 24*60, rps, func(int) int { return 120 }, func(int) bool { return true }, nil, 1)

	var ups, downs int
	lastScaleIdx := -1 << 30
	for i, d := range decisions {
		switch d.Action {
		case ActionScaleUp:
			ups++
			if i-lastScaleIdx < 10 { // 冷却窗口 10 分钟
				t.Fatalf("oscillation: scale-up %d min after previous scale", i-lastScaleIdx)
			}
			lastScaleIdx = i
		case ActionScaleDown:
			downs++
			if i-lastScaleIdx < 10 {
				t.Fatalf("oscillation: scale-down %d min after previous scale", i-lastScaleIdx)
			}
			lastScaleIdx = i
		}
	}
	if ups == 0 {
		t.Errorf("expected scale-up around daytime peak")
	}
	if downs == 0 {
		t.Errorf("expected scale-down during night low watermark")
	}
	// 夜间（第 30 小时前后）副本数应低于白天峰值。
	peak, trough := 0, 100
	for _, r := range ready {
		if r > peak {
			peak = r
		}
		if r < trough {
			trough = r
		}
	}
	if trough >= peak {
		t.Errorf("no tidal variation: peak=%d trough=%d", peak, trough)
	}
}

func TestCooldownNoOscillation(t *testing.T) {
	from := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	rps := func(i int) float64 {
		// 在扩缩边界附近抖动，验证冷却窗口抑制振荡。
		if i%30 < 15 {
			return 31
		}
		return 29
	}
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	st := &State{}
	ready := 2
	var scaleAt []time.Time
	for i := 0; i < 240; i++ {
		now := from.Add(time.Duration(i) * step)
		window := []LoadSample{{At: now.Add(-15 * time.Minute), EquivRPS: rps(i)}, {At: now, EquivRPS: rps(i)}}
		dec := ctl.Evaluate(&EvalContext{
			Now: now, Window: window, ReadyReplicas: ready,
			PreWarmedReplicas: 0, RPSPerReplica: perRep, TTFTLimitMS: 500,
			MinReadyReplicas: 2, ResidentReplicas: 1,
			MonitoringOK: true, SilverPreemptOn: true,
		}, st)
		if dec.Action == ActionScaleUp || dec.Action == ActionScaleDown {
			scaleAt = append(scaleAt, now)
			ready += dec.Replicas
			if ready < 2 {
				ready = 2
			}
		}
	}
	for i := 1; i < len(scaleAt); i++ {
		if gap := scaleAt[i].Sub(scaleAt[i-1]); gap < 10*time.Minute {
			t.Fatalf("oscillation: scale decisions %s apart (< cooldown)", gap)
		}
	}
}

func TestSpikeTriggersPrewarmThenPreempt(t *testing.T) {
	from := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	cands := []PreemptCandidate{
		{JobUID: "silver-high", Priority: 90, CheckpointAgeS: 120, FreeableGPUs: 2, HasCheckpoint: true},
		{JobUID: "silver-low", Priority: 10, CheckpointAgeS: 300, FreeableGPUs: 4, HasCheckpoint: true},
		{JobUID: "silver-nockpt", Priority: 5, FreeableGPUs: 8},
	}
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	st := &State{}
	// 稳态 40 RPS / 2 副本，随后突发 150 RPS。
	for i := 0; i < 120; i++ {
		now := from.Add(time.Duration(i) * step)
		rps := 40.0
		if i >= 60 {
			rps = 150.0
		}
		window := make([]LoadSample, 0, 30)
		for j := 0; j < 30; j++ {
			window = append(window, LoadSample{At: now.Add(-time.Duration(30-j) * step), EquivRPS: rps, TTFTP99MS: 480})
		}
		dec := ctl.Evaluate(&EvalContext{
			Now: now, Window: window, ReadyReplicas: 2, PreWarmedReplicas: 0,
			RPSPerReplica: perRep, TTFTLimitMS: 500,
			MinReadyReplicas: 2, ResidentReplicas: 1,
			MonitoringOK: true, SilverPreemptOn: true, Candidates: cands,
		}, st)
		if i == 60 {
			if dec.Action != ActionScaleUp {
				t.Fatalf("spike: expected scale-up, got %s (%s)", dec.Action, dec.Reason)
			}
			if !dec.FreezeSilver {
				t.Errorf("spike: silver admission must be frozen")
			}
			if dec.PreemptTarget != "silver-low" {
				t.Errorf("spike: expected preempt silver-low (lowest priority with checkpoint), got %q", dec.PreemptTarget)
			}
			if dec.PreemptDeadS != 15 {
				t.Errorf("spike: preempt deadline should be restore budget 15s, got %d", dec.PreemptDeadS)
			}
		}
	}
}

func TestMonitoringGapFreezesHandoff(t *testing.T) {
	from := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	// 夜间低负载但监控缺失 30 分钟：禁止缩容（冻结让渡）。
	rps := func(i int) float64 { return 8 }
	decisions, _ := runReplay(t, from, 90, rps,
		func(int) int { return 100 },
		func(i int) bool { return i < 30 || i >= 60 }, // 30-60 监控缺失
		nil, 0)
	// 监控正常且低水位窗口完整时（span >= 0.9*15m，第 14 分钟起）允许缩容。
	var sawDownBeforeGap bool
	for i := 14; i < 30; i++ {
		if decisions[i].Action == ActionScaleDown {
			sawDownBeforeGap = true
			break
		}
	}
	if !sawDownBeforeGap {
		t.Errorf("expected scale-down during low watermark before the monitoring gap")
	}
	// 监控缺失窗口内：冻结让渡，禁止缩容。
	for i := 30; i < 60; i++ {
		if decisions[i].Action == ActionScaleDown {
			t.Fatalf("monitoring gap: scale-down at minute %d must be frozen", i)
		}
		if decisions[i].Action != ActionFreeze && decisions[i].Action != ActionHold {
			t.Fatalf("monitoring gap: unexpected action %s at minute %d", decisions[i].Action, i)
		}
	}
}

func TestNodeFailureFreezesAndRecovers(t *testing.T) {
	from := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	// 单节点故障：延迟劣化（TTFT 临警 30-70 分钟），
	// 其中 50-70 分钟监控缺失（故障节点数据不可信）。
	rps := func(i int) float64 { return 60 }
	ttft := func(i int) int {
		if i >= 30 && i < 70 {
			return 490 // 临近警戒线
		}
		return 200
	}
	decisions, _ := runReplay(t, from, 90, rps, ttft,
		func(i int) bool { return i < 50 || i >= 70 }, // 50-70 监控缺失
		[]PreemptCandidate{
			{JobUID: "silver-a", Priority: 50, CheckpointAgeS: 60, FreeableGPUs: 4, HasCheckpoint: true},
		}, 0)
	// 监控正常的 TTFT 告警段（30-50）：扩容并抢占带检查点的 Silver。
	var sawUp bool
	for i := 30; i < 50; i++ {
		if decisions[i].Action == ActionScaleUp {
			sawUp = true
			if decisions[i].PreemptTarget != "silver-a" {
				t.Errorf("failure: expected preempt silver-a, got %q", decisions[i].PreemptTarget)
			}
			break
		}
	}
	if !sawUp {
		t.Errorf("failure: expected scale-up (preempt) during TTFT alert with monitoring")
	}
	// 监控缺失段（50-70）：冻结让渡，禁止缩容。
	for i := 50; i < 70; i++ {
		if decisions[i].Action == ActionScaleDown {
			t.Fatalf("failure: scale-down during monitoring gap at minute %d", i)
		}
		if decisions[i].Action != ActionFreeze && decisions[i].Action != ActionHold {
			t.Fatalf("failure: unexpected action %s at minute %d", decisions[i].Action, i)
		}
	}
}

func TestNoPreemptWithoutCheckpoint(t *testing.T) {
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	st := &State{}
	now := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	window := make([]LoadSample, 0, 30)
	for j := 0; j < 30; j++ {
		window = append(window, LoadSample{At: now.Add(-time.Duration(30-j) * step), EquivRPS: 200, TTFTP99MS: 100})
	}
	// 候选均无检查点：不可抢占，但决策仍应扩容（冻结 Silver 新入场）。
	dec := ctl.Evaluate(&EvalContext{
		Now: now, Window: window, ReadyReplicas: 2, PreWarmedReplicas: 0,
		RPSPerReplica: perRep, TTFTLimitMS: 500,
		MinReadyReplicas: 2, ResidentReplicas: 1,
		MonitoringOK: true, SilverPreemptOn: true,
		Candidates: []PreemptCandidate{{JobUID: "x", FreeableGPUs: 4}},
	}, st)
	if dec.Action != ActionScaleUp {
		t.Fatalf("expected scale-up, got %s", dec.Action)
	}
	if dec.PreemptTarget != "" {
		t.Errorf("no checkpoint: must not preempt, got %q", dec.PreemptTarget)
	}
	if !dec.FreezeSilver {
		t.Errorf("silver admission must be frozen")
	}
}

func TestBurstAfterQuietWindowTriggersScale(t *testing.T) {
	now := time.Now()
	ctx := &EvalContext{
		Now: now, ReadyReplicas: 2, RPSPerReplica: 20, MonitoringOK: true,
		Window: []LoadSample{
			{At: now.Add(-15 * time.Minute), EquivRPS: 2},
			{At: now.Add(-time.Minute), EquivRPS: 2},
			{At: now, EquivRPS: 65},
		},
	}
	controller := New(0, 0, 0, 0, 0)
	decision := controller.Evaluate(ctx, &State{})
	if decision.Action != ActionScaleUp || decision.Replicas != 2 || !decision.FreezeSilver {
		t.Fatalf("expected prompt scale-up and training freeze, got %+v", decision)
	}
	ctx.ReadyReplicas = 0
	decision = controller.Evaluate(ctx, &State{})
	if decision.Action != ActionScaleUp || decision.Replicas != 4 {
		t.Fatalf("expected recovery from zero ready replicas, got %+v", decision)
	}
	ctx.RPSPerReplica = 0
	decision = controller.Evaluate(ctx, &State{})
	if decision.Action != ActionFreeze || !decision.FreezeSilver {
		t.Fatalf("expected invalid capacity to freeze handoff, got %+v", decision)
	}
}

func TestLowWatermarkDoesNotShrinkWithRejectedOrQueuedRequests(t *testing.T) {
	now := time.Now()
	controller := New(0, 0, 0, 0, 0)
	for _, unhealthy := range []LoadSample{
		{EquivRPS: 2, RejectionRate: .1},
		{EquivRPS: 2, QueueDepth: 1},
		{EquivRPS: 2, TTFTP99MS: 900},
	} {
		unhealthy.At = now.Add(-15 * time.Minute)
		ctx := &EvalContext{
			Now: now, ReadyReplicas: 2, MinReadyReplicas: 1,
			RPSPerReplica: 20, MonitoringOK: true, TTFTLimitMS: 1000,
			Window: []LoadSample{unhealthy, {At: now, EquivRPS: 2}},
		}
		if decision := controller.Evaluate(ctx, &State{}); decision.Action != ActionHold {
			t.Fatalf("a healthy final sample cannot override an unhealthy window: %+v, %+v", unhealthy, decision)
		}
	}
}
