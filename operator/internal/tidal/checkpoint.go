package tidal

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// 交接方向（规格 8 节：低水位让渡 / 高水位抢占恢复）。
const (
	DirectionToInference = "to_inference" // 推理扩容：抢占 Silver 训练，释放 GPU
	DirectionToTraining  = "to_training"  // 训练回归：缩容推理，归还 GPU
)

// 检查点状态。
const (
	StatusInProgress = "in_progress"
	StatusCompleted  = "completed"
)

// HandoffCheckpoint 一次潮汐交接的阶段级持久化状态。
//
// 规格依据：LLD 第 6 节「交接执行分阶段落盘，重启后自中断阶段恢复」。
// PhaseData 记录每个阶段的输出（pod_name / device_id / checkpoint_path 等），
// 既用于恢复时的幂等跳过，也用于审计。
type HandoffCheckpoint struct {
	DecisionID  string            `json:"decisionId"`
	Direction   string            `json:"direction"`
	Status      string            `json:"status"`
	Phase       string            `json:"phase"`
	PhaseIndex  int               `json:"phaseIndex"`
	TotalPhases int               `json:"totalPhases"`
	UpdatedAt   time.Time         `json:"updatedAt"`
	PhaseData   map[string]string `json:"phaseData"`
	Attempt     int               `json:"attempt"`
	LastError   string            `json:"lastError,omitempty"`
	CompletedAt time.Time         `json:"completedAt,omitempty"`
}

// CheckpointStore 交接检查点的持久化接口。
type CheckpointStore interface {
	Save(cp *HandoffCheckpoint) error
	Load(decisionID string) (*HandoffCheckpoint, error)
	Delete(decisionID string) error
}

// FileCheckpointStore 将检查点以 JSON 文件形式持久化到 dir 下：
// {dir}/{decisionID}.json。写操作为「临时文件 + rename」原子写，
// 避免进程中断留下半写文件。
type FileCheckpointStore struct {
	Dir string
	mu  sync.Mutex
	now func() time.Time
}

// NewFileCheckpointStore 以 dir 构造文件检查点存储。
func NewFileCheckpointStore(dir string) *FileCheckpointStore {
	return &FileCheckpointStore{Dir: dir, now: time.Now}
}

func (s *FileCheckpointStore) pathFor(decisionID string) string {
	return filepath.Join(s.Dir, decisionID+".json")
}

// Save 原子写入检查点（临时文件 + rename）。
func (s *FileCheckpointStore) Save(cp *HandoffCheckpoint) error {
	if cp == nil {
		return errors.New("checkpoint is nil")
	}
	if cp.DecisionID == "" {
		return errors.New("decisionID is required")
	}
	if cp.PhaseData == nil {
		cp.PhaseData = map[string]string{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 0o750：本地检查点数据目录，无需全局可读（控制器以非 root 运行）。
	if err := os.MkdirAll(s.Dir, 0o750); err != nil {
		return err
	}
	body, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	final := s.pathFor(cp.DecisionID)
	tmp, err := os.CreateTemp(s.Dir, cp.DecisionID+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName) // 失败时清理临时文件；rename 成功后 tmpName 已失效。
	}
	if _, err := tmp.Write(body); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, final); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

// Load 读取检查点；文件不存在时返回 (nil, nil)。
func (s *FileCheckpointStore) Load(decisionID string) (*HandoffCheckpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, err := os.ReadFile(s.pathFor(decisionID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var cp HandoffCheckpoint
	if err := json.Unmarshal(body, &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

// Delete 删除检查点文件；不存在时静默成功。
func (s *FileCheckpointStore) Delete(decisionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Remove(s.pathFor(decisionID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// Phase 交接中的一个可重放阶段。
type Phase struct {
	Name string
	Run  func(data map[string]string) (map[string]string, error)
}

// HandoffSpec 一次交接的完整阶段序列与元数据。
type HandoffSpec struct {
	DecisionID  string
	Direction   string
	TotalPhases int
	Phases      []Phase
	// Now 注入当前时间，便于测试；零值时使用 time.Now。
	Now func() time.Time
}

// HandoffRunner 按阶段驱动交接执行，并在每阶段边界落盘检查点。
//
// 语义（最小侵入的恢复机制）：
//   - 每开始一个阶段前检查 PhaseData 是否已有该阶段输出：有则跳过（幂等）。
//   - 每完成一个阶段立即 Save，更新 Phase / PhaseIndex / PhaseData / Attempt。
//   - 恢复：Load 到未完成检查点后，从 PhaseIndex+1 继续。
//   - 全部阶段完成后将 Status 置为 completed 并落盘，最后 Delete 清理。
//   - 任一步骤失败：记录 LastError 后保存并向上返回错误，检查点保留供恢复。
type HandoffRunner struct {
	Store CheckpointStore
	Now   func() time.Time
}

// NewHandoffRunner 构造运行器。
func NewHandoffRunner(store CheckpointStore) *HandoffRunner {
	return &HandoffRunner{Store: store, Now: time.Now}
}

func (r *HandoffRunner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Run 执行（或恢复）一次交接。返回最终状态与错误。
func (r *HandoffRunner) Run(spec *HandoffSpec) (*HandoffCheckpoint, error) {
	if r.Store == nil {
		return nil, errors.New("checkpoint store is required")
	}
	if spec == nil || spec.DecisionID == "" || len(spec.Phases) == 0 {
		return nil, errors.New("handoff spec requires a decision id and at least one phase")
	}
	if spec.TotalPhases == 0 {
		spec.TotalPhases = len(spec.Phases)
	}
	now := spec.Now
	if now == nil {
		now = r.now
	}

	cp, err := r.Store.Load(spec.DecisionID)
	if err != nil {
		return nil, err
	}
	if cp == nil || cp.Status == StatusCompleted {
		// 新交接，或上一轮已完成但文件仍残留：从头开始。
		cp = &HandoffCheckpoint{
			DecisionID:  spec.DecisionID,
			Direction:   spec.Direction,
			Status:      StatusInProgress,
			TotalPhases: spec.TotalPhases,
			PhaseData:   map[string]string{},
			Attempt:     1,
			UpdatedAt:   now(),
		}
	} else {
		// 恢复自中断阶段：失败的那个阶段重跑（重放），其后的阶段继续；
		// 尝试次数递增（用于幂等与审计）。
		attempt := cp.Attempt + 1
		cp.Status = StatusInProgress
		cp.Attempt = attempt
	}
	cp.TotalPhases = spec.TotalPhases

	for i, phase := range spec.Phases {
		if _, done := cp.PhaseData[phase.Name]; done {
			// 该阶段输出已存在：幂等跳过，仅推进状态。
			cp.Phase = phase.Name
			cp.PhaseIndex = i
			cp.UpdatedAt = now()
			if err := r.Store.Save(cp); err != nil {
				return cp, err
			}
			continue
		}
		cp.Phase = phase.Name
		cp.PhaseIndex = i
		produced, err := phase.Run(cp.PhaseData)
		if err != nil {
			cp.LastError = err.Error()
			cp.UpdatedAt = now()
			if saveErr := r.Store.Save(cp); saveErr != nil {
				return cp, saveErr
			}
			return cp, err
		}
		for k, v := range produced {
			cp.PhaseData[k] = v
		}
		// 以阶段名标记该阶段已完成，作为恢复时的幂等凭据
		//（与具体输出键解耦，避免阶段产出键名冲突）。
		cp.PhaseData[phase.Name] = encodePhaseOutput(produced)
		cp.LastError = ""
		cp.UpdatedAt = now()
		if err := r.Store.Save(cp); err != nil {
			return cp, err
		}
	}

	cp.Status = StatusCompleted
	cp.CompletedAt = now()
	cp.UpdatedAt = now()
	if err := r.Store.Save(cp); err != nil {
		return cp, err
	}
	if err := r.Store.Delete(spec.DecisionID); err != nil {
		return cp, err
	}
	return cp, nil
}

// encodePhaseOutput 将阶段输出编码为单个字符串，存入 PhaseData[阶段名]
// 作为幂等凭据：空输出记为空串，单值直接取值，多值以 JSON 对象编码。
func encodePhaseOutput(produced map[string]string) string {
	if len(produced) == 0 {
		return ""
	}
	if len(produced) == 1 {
		for _, v := range produced {
			return v
		}
	}
	body, err := json.Marshal(produced)
	if err != nil {
		return ""
	}
	return string(body)
}
