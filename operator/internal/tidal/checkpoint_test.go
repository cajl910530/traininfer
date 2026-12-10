package tidal

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func newTestStore(t *testing.T) *FileCheckpointStore {
	t.Helper()
	return NewFileCheckpointStore(t.TempDir())
}

func assertCheckpoint(t *testing.T, cp *HandoffCheckpoint, want PhaseExpect) {
	t.Helper()
	if cp == nil {
		t.Fatalf("expected checkpoint %+v, got nil", want)
	}
	if cp.DecisionID != want.DecisionID {
		t.Errorf("decisionID = %q, want %q", cp.DecisionID, want.DecisionID)
	}
	if cp.Direction != want.Direction {
		t.Errorf("direction = %q, want %q", cp.Direction, want.Direction)
	}
	if cp.PhaseIndex != want.PhaseIndex {
		t.Errorf("phaseIndex = %d, want %d", cp.PhaseIndex, want.PhaseIndex)
	}
	if cp.TotalPhases != want.TotalPhases {
		t.Errorf("totalPhases = %d, want %d", cp.TotalPhases, want.TotalPhases)
	}
	if cp.Phase != want.Phase {
		t.Errorf("phase = %q, want %q", cp.Phase, want.Phase)
	}
	if cp.Attempt != want.Attempt {
		t.Errorf("attempt = %d, want %d", cp.Attempt, want.Attempt)
	}
	if cp.Status != want.Status {
		t.Errorf("status = %q, want %q", cp.Status, want.Status)
	}
	for key, value := range want.PhaseData {
		if got := cp.PhaseData[key]; got != value {
			t.Errorf("phaseData[%q] = %q, want %q", key, got, value)
		}
	}
}

type PhaseExpect struct {
	DecisionID  string
	Direction   string
	Phase       string
	PhaseIndex  int
	TotalPhases int
	Attempt     int
	Status      string
	PhaseData   map[string]string
}

// TestCheckpointSaveLoad 保存→加载→字段一致。
func TestCheckpointSaveLoad(t *testing.T) {
	store := newTestStore(t)
	base := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	cp := &HandoffCheckpoint{
		DecisionID:  "d000001-20261130120000",
		Direction:   DirectionToInference,
		Status:      StatusInProgress,
		Phase:       PhaseCheckpoint,
		PhaseIndex:  2,
		TotalPhases: 5,
		UpdatedAt:   base,
		PhaseData:   map[string]string{"pod_name": "train-abc", "device_id": "gpu-0"},
		Attempt:     1,
		LastError:   "",
	}
	if err := store.Save(cp); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := store.Load(cp.DecisionID)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	assertCheckpoint(t, got, PhaseExpect{
		DecisionID: cp.DecisionID, Direction: cp.Direction, Phase: cp.Phase,
		PhaseIndex: 2, TotalPhases: 5, Attempt: 1, Status: StatusInProgress,
		PhaseData: map[string]string{"pod_name": "train-abc", "device_id": "gpu-0"},
	})
	if !got.UpdatedAt.Equal(base) {
		t.Errorf("updatedAt = %v, want %v", got.UpdatedAt, base)
	}
	// 不存在的 decisionID：(nil, nil)。
	absent, err := store.Load("nope")
	if err != nil || absent != nil {
		t.Fatalf("load(absent) = (%v, %v), want (nil, nil)", absent, err)
	}
}

// TestCheckpointAtomic 并发写不损坏文件。
func TestCheckpointAtomic(t *testing.T) {
	store := newTestStore(t)
	const id = "d000002-20261130120001"
	const workers = 16
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cp := &HandoffCheckpoint{
				DecisionID:  id,
				Direction:   DirectionToTraining,
				Status:      StatusInProgress,
				Phase:       PhaseRelease,
				PhaseIndex:  3,
				TotalPhases: 5,
				UpdatedAt:   time.Now(),
				PhaseData:   map[string]string{"writer": fmt.Sprintf("%02d", w)},
				Attempt:     w + 1,
			}
			if err := store.Save(cp); err != nil {
				t.Errorf("concurrent save %d: %v", w, err)
			}
		}(w)
	}
	wg.Wait()
	got, err := store.Load(id)
	if err != nil {
		t.Fatalf("load after concurrent saves: %v", err)
	}
	if got == nil {
		t.Fatal("expected a checkpoint after concurrent saves")
	}
	if _, ok := got.PhaseData["writer"]; !ok {
		t.Errorf("phaseData lost the writer key: %+v", got.PhaseData)
	}
	// 目录中不应残留临时文件。
	entries, err := os.ReadDir(store.Dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	for _, entry := range entries {
		if len(entry.Name()) > 4 && entry.Name()[len(entry.Name())-4:] == ".tmp" {
			t.Errorf("leftover temp file: %s", entry.Name())
		}
	}
}

// TestCheckpointRecovery 模拟中断（只完成阶段 1/3），加载后从阶段 2 继续。
func TestCheckpointRecovery(t *testing.T) {
	store := newTestStore(t)
	const id = "d000003-20261130120002"
	ran := map[string]int{}
	var mu sync.Mutex
	record := func(name string) (map[string]string, error) {
		mu.Lock()
		defer mu.Unlock()
		ran[name]++
		return map[string]string{name: "done"}, nil
	}
	newRunner := func() *HandoffRunner { return NewHandoffRunner(store) }
	makeSpec := func(stopBefore string) *HandoffSpec {
		spec := &HandoffSpec{DecisionID: id, Direction: DirectionToInference, TotalPhases: 3,
			Now: func() time.Time { return time.Now() }}
		for _, name := range []string{"alpha", "beta", "gamma"} {
			name := name
			spec.Phases = append(spec.Phases, Phase{Name: name, Run: func(_ map[string]string) (map[string]string, error) {
				if stopBefore != "" && name == stopBefore {
					return nil, errors.New("interrupted")
				}
				return record(name)
			}})
		}
		return spec
	}

	// 第一轮：在阶段 2（beta）前中断，仅完成阶段 1。
	if _, err := newRunner().Run(makeSpec("beta")); err == nil {
		t.Fatal("expected interruption error on first run")
	}
	if ran["alpha"] != 1 || ran["beta"] != 0 || ran["gamma"] != 0 {
		t.Fatalf("phase runs after interruption = %v, want alpha=1 beta=0 gamma=0", ran)
	}
	cp, err := store.Load(id)
	if err != nil {
		t.Fatalf("load after interruption: %v", err)
	}
	assertCheckpoint(t, cp, PhaseExpect{
		DecisionID: id, Direction: DirectionToInference, Phase: "beta",
		PhaseIndex: 1, TotalPhases: 3, Attempt: 1, Status: StatusInProgress,
		// 中断时仅阶段 1 完成：凭据 alpha 已写入，beta 尚无凭据。
		PhaseData: map[string]string{"alpha": "done"},
	})
	if cp.LastError == "" {
		t.Error("expected LastError to be recorded on interruption")
	}

	// 第二轮（重启恢复）：自中断的阶段 2（beta）继续，已完成的阶段 1 不再执行；
	// 中断时未产出输出的 beta 被重放，恢复时尝试次数递增为 2。
	final, err := newRunner().Run(makeSpec(""))
	if err != nil {
		t.Fatalf("recovery run: %v", err)
	}
	assertCheckpoint(t, final, PhaseExpect{
		DecisionID: id, Direction: DirectionToInference, Phase: "gamma",
		PhaseIndex: 2, TotalPhases: 3, Attempt: 2, Status: StatusCompleted,
	})
	if ran["alpha"] != 1 || ran["beta"] != 1 || ran["gamma"] != 1 {
		t.Fatalf("phase runs after recovery = %v, want alpha=1 beta=1 gamma=1", ran)
	}
	// 完成后检查点被清理。
	absent, err := store.Load(id)
	if err != nil || absent != nil {
		t.Fatalf("load after completion = (%v, %v), want (nil, nil)", absent, err)
	}
}

// TestCheckpointIdempotent 重复执行同一阶段不产生副作用（PhaseData 不覆盖）。
func TestCheckpointIdempotent(t *testing.T) {
	store := newTestStore(t)
	const id = "d000004-20261130120003"
	ran := 0
	first := true
	spec := &HandoffSpec{DecisionID: id, Direction: DirectionToTraining, TotalPhases: 1,
		Now: func() time.Time { return time.Now() }}
	spec.Phases = append(spec.Phases, Phase{Name: "only", Run: func(prev map[string]string) (map[string]string, error) {
		ran++
		if first {
			first = false
			return map[string]string{"checkpoint_path": "/ckpt/first"}, nil
		}
		// 重复执行：返回不同输出，验证不会被采用。
		return map[string]string{"checkpoint_path": "/ckpt/should-not-apply"}, nil
	}})
	if _, err := NewHandoffRunner(store).Run(spec); err != nil {
		t.Fatalf("first run: %v", err)
	}
	// 模拟交接被重复调度（恢复流程重入）：检查点仍处于「阶段 0 已完成、
	// 未完成」的中间态，PhaseData 已含该阶段输出。重复执行必须幂等跳过：
	// 不重放阶段、不覆盖已有输出。
	replanted := &HandoffCheckpoint{
		DecisionID: id, Direction: DirectionToTraining, Status: StatusInProgress,
		Phase: "only", PhaseIndex: 0, TotalPhases: 1,
		PhaseData: map[string]string{"only": "/ckpt/first", "checkpoint_path": "/ckpt/first"}, Attempt: 1,
		UpdatedAt: time.Now(),
	}
	if err := store.Save(replanted); err != nil {
		t.Fatalf("replant checkpoint: %v", err)
	}
	final, err := NewHandoffRunner(store).Run(spec)
	if err != nil {
		t.Fatalf("replay run: %v", err)
	}
	if ran != 1 {
		t.Fatalf("phase executed %d times, want 1 (idempotent skip)", ran)
	}
	// 幂等跳过后，既有输出（凭据 + 数据）均不被覆盖。
	if final.PhaseData["only"] != "/ckpt/first" {
		t.Errorf("phase credential overwritten on replay: %v", final.PhaseData)
	}
	if final.PhaseData["checkpoint_path"] != "/ckpt/first" {
		t.Errorf("phaseData overwritten on replay: %v", final.PhaseData)
	}
	if final.Status != StatusCompleted {
		t.Errorf("final status = %q, want completed", final.Status)
	}
	// 完成并清理后，再次重跑（全新尝试）：无历史可跳过，阶段正常执行。
	final2, err := NewHandoffRunner(store).Run(spec)
	if err != nil {
		t.Fatalf("fresh run after completion: %v", err)
	}
	if ran != 2 {
		t.Fatalf("fresh run after completion executed phase %d times total, want 2", ran)
	}
	if final2.Status != StatusCompleted || final2.Attempt != 1 {
		t.Errorf("fresh run after completion = status %q attempt %d, want completed attempt=1",
			final2.Status, final2.Attempt)
	}
}

// TestCheckpointDelete 完成后删除，Load 返回 nil。
func TestCheckpointDelete(t *testing.T) {
	store := newTestStore(t)
	const id = "d000005-20261130120004"
	cp := &HandoffCheckpoint{
		DecisionID: id, Direction: DirectionToInference, Status: StatusCompleted,
		Phase: "done", PhaseIndex: 0, TotalPhases: 1,
		PhaseData: map[string]string{}, Attempt: 1, UpdatedAt: time.Now(),
	}
	if err := store.Save(cp); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := store.Load(id); err != nil {
		t.Fatalf("load before delete: %v", err)
	}
	if err := store.Delete(id); err != nil {
		t.Fatalf("delete: %v", err)
	}
	got, err := store.Load(id)
	if err != nil {
		t.Fatalf("load after delete: %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil after delete, got %+v", got)
	}
	// 重复删除幂等。
	if err := store.Delete(id); err != nil {
		t.Fatalf("second delete: %v", err)
	}
}

// TestRunHandoffExecutor 验证 RunHandoff 的阶段接线：按方向执行全部阶段、
// 完成后清理检查点。
func TestRunHandoffExecutor(t *testing.T) {
	store := newTestStore(t)
	const id = "d000006-20261130120005"
	var order []string
	exec := mapExecutor{fn: func(phase string, _ map[string]string) (map[string]string, error) {
		order = append(order, phase)
		return map[string]string{"output_of_" + phase: "ok"}, nil
	}}
	cp, err := RunHandoff(store, id, DirectionToInference, exec, time.Now)
	if err != nil {
		t.Fatalf("run handoff: %v", err)
	}
	want := []string{PhasePrepare, PhaseScaleInfer, PhaseCheckpoint, PhaseRelease, PhaseRecover}
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Fatalf("phase order = %v, want %v", order, want)
	}
	if cp.Status != StatusCompleted {
		t.Errorf("status = %q, want completed", cp.Status)
	}
	if _, err := store.Load(id); err != nil {
		t.Fatalf("load after completion: %v", err)
	}
	got, _ := store.Load(id)
	if got != nil {
		t.Errorf("checkpoint not cleaned after completion: %+v", got)
	}
	// 未知方向报错。
	if _, err := RunHandoff(store, "x", "bogus", exec, time.Now); err == nil {
		t.Error("expected error for unknown direction")
	}
}

type mapExecutor struct {
	fn func(string, map[string]string) (map[string]string, error)
}

func (e mapExecutor) Run(phase string, data map[string]string) (map[string]string, error) {
	return e.fn(phase, data)
}
