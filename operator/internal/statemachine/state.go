// Package statemachine 实现作业生命期状态机与 CAS 状态迁移。
//
// 规格依据：
//   - 规格 v1.2 第 4.1 节：Pending → Admitting → Initializing → Running →
//     Succeeded；异常进入 Recovering，达重试上限进入 Failed；取消与抢占
//     进入 Draining。
//   - LLD 第 5.1 节：每次转换以资源版本比较并交换和控制器租约约束，
//     旧 epoch 的命令、回执与待提交版本一律拒绝。
package statemachine

import (
	"fmt"

	v1 "traininfer.io/operator/api/v1"
)

// 允许的迁移表。
var allowed = map[v1.Phase]map[v1.Phase]bool{
	v1.PhasePending:      {v1.PhaseAdmitting: true, v1.PhaseFailed: true},
	v1.PhaseAdmitting:    {v1.PhaseInitializing: true, v1.PhaseFailed: true},
	v1.PhaseInitializing: {v1.PhaseRunning: true, v1.PhaseFailed: true, v1.PhaseRecovering: true},
	v1.PhaseRunning: {
		v1.PhaseSucceeded: true, v1.PhaseRecovering: true,
		v1.PhaseDraining: true, v1.PhaseFailed: true,
	},
	v1.PhaseRecovering: {
		v1.PhaseRunning: true, v1.PhaseFailed: true,
		v1.PhaseDraining: true,
	},
	v1.PhaseDraining: {
		v1.PhaseSucceeded: true, v1.PhaseFailed: true, v1.PhaseRecovering: true,
	},
	v1.PhaseSucceeded: {},
	v1.PhaseFailed:    {},
}

// JobState 控制器侧作业权威状态（CRD 的内存投影）。
type JobState struct {
	UID                     string
	ResourceVersion         int64
	ObservedGeneration      int64
	Phase                   v1.Phase
	Epoch                   int64
	Step                    int64
	CommittedWeightVersion  int64
	LastCommittedCheckpoint int64
	ActiveOp                *v1.ActiveOperation
	Conditions              []v1.Condition
	Retries                 int
	MaxRetries              int
	countedRanks            map[string]map[int32]bool
}

// ErrStaleResourceVersion CAS 失败。
type ErrStaleResourceVersion struct{ Have, Want int64 }

func (e ErrStaleResourceVersion) Error() string {
	return fmt.Sprintf("stale resourceVersion: have %d, want %d", e.Have, e.Want)
}

// ErrInvalidTransition 非法迁移。
type ErrInvalidTransition struct{ From, To v1.Phase }

func (e ErrInvalidTransition) Error() string {
	return fmt.Sprintf("invalid transition %s -> %s", e.From, e.To)
}

// CanTransition 查询迁移合法性。
func CanTransition(from, to v1.Phase) bool {
	next, ok := allowed[from]
	return ok && next[to]
}

// CASTransition 以资源版本比较并交换推进阶段。
// wantVersion 必须等于当前 ResourceVersion；成功后版本递增。
func (s *JobState) CASTransition(wantVersion int64, to v1.Phase) error {
	if wantVersion != s.ResourceVersion {
		return ErrStaleResourceVersion{Have: wantVersion, Want: s.ResourceVersion}
	}
	if !CanTransition(s.Phase, to) {
		return ErrInvalidTransition{From: s.Phase, To: to}
	}
	s.Phase = to
	s.ResourceVersion++
	return nil
}

// InvalidateEpoch 失效当前 epoch：封锁采样与训练入口，
// 停止旧进程，epoch 递增（LLD 5.1 第 6 条）。
func (s *JobState) InvalidateEpoch(reason string) {
	s.Epoch++
	s.ActiveOp = nil
	s.SetCondition("EpochInvalidated", "True", reason)
}

// SetCondition 更新或追加条件（同名覆盖）。
func (s *JobState) SetCondition(condType, status, reason string) {
	for i := range s.Conditions {
		if s.Conditions[i].Type == condType {
			s.Conditions[i].Status = status
			s.Conditions[i].Reason = reason
			return
		}
	}
	s.Conditions = append(s.Conditions, v1.Condition{Type: condType, Status: status, Reason: reason})
}

// AcceptAck 校验并计入一个阶段回执：
// 旧 epoch 回执拒绝；成员校验；重复回执只计一次（commandId+rank 去重）。
func (s *JobState) AcceptAck(commandID string, epoch int64, rank int32) (counted bool, err error) {
	if epoch != s.Epoch {
		return false, fmt.Errorf("STALE_EPOCH: ack epoch %d != active %d", epoch, s.Epoch)
	}
	if s.ActiveOp == nil || s.ActiveOp.CommandID != commandID {
		return false, fmt.Errorf("no active operation %q", commandID)
	}
	member := false
	for _, m := range s.ActiveOp.Members {
		if m == rank {
			member = true
			break
		}
	}
	if !member {
		return false, fmt.Errorf("rank %d not a member of operation %s", rank, commandID)
	}
	if s.countedRanks == nil {
		s.countedRanks = map[string]map[int32]bool{}
	}
	if s.countedRanks[commandID] == nil {
		s.countedRanks[commandID] = map[int32]bool{}
	}
	if s.countedRanks[commandID][rank] {
		return false, nil // 重复回执只计一次。
	}
	s.countedRanks[commandID][rank] = true
	return true, nil
}

// CountedRanks 返回活动操作已计数的 rank 集合。
func (s *JobState) CountedRanks(commandID string) []int32 {
	var out []int32
	for r := range s.countedRanks[commandID] {
		out = append(out, r)
	}
	return out
}

// ForgetOperation 操作完成后清退去重记录。
func (s *JobState) ForgetOperation(commandID string) {
	delete(s.countedRanks, commandID)
}
