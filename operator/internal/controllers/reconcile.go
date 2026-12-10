// Package controllers 将准入、成组编排与状态机装配为作业 Reconciler。
//
// M2 交付的是内存态 Reconciler（无外部依赖，可单测）；接入真实
// Kubernetes API/Volcano 时以同等语义替换 Store 与事件后端。
//
// 规格依据（规格 v1.2 第 4 节 / LLD 第 5.1 节）：
//   - 控制器持有 leader lease 后读取 CRD 并推进活动操作；
//   - 准入（schema/拓扑/引擎矩阵/容量）不通过 → Failed；
//   - 异常进入 Recovering 并失效 epoch，达重试上限 → Failed。
package controllers

import (
	"fmt"

	v1 "traininfer.io/operator/api/v1"
	"traininfer.io/operator/internal/lease"
	"traininfer.io/operator/internal/scheduler"
	"traininfer.io/operator/internal/statemachine"
)

// Store 作业与队列容量的内存存储（M3+ 换 API 对象）。
type Store struct {
	Jobs  map[string]*v1.TrainInferJob
	Queue *scheduler.QueueCapacity
}

// NewStore 构造内存存储。
func NewStore(q *scheduler.QueueCapacity) *Store {
	return &Store{Jobs: map[string]*v1.TrainInferJob{}, Queue: q}
}

// Reconciler 作业协调器。
type Reconciler struct {
	store  *Store
	lease  *lease.Manager
	holder string
}

// NewReconciler 构造协调器（须已持有 lease）。
func NewReconciler(store *Store, lm *lease.Manager, holder string) *Reconciler {
	return &Reconciler{store: store, lease: lm, holder: holder}
}

// state 从 CRD 投影内部状态（ResourceVersion 用 spec 的 observedGeneration
// 占位；真实实现使用 API 资源版本）。
func (r *Reconciler) state(job *v1.TrainInferJob) *statemachine.JobState {
	return &statemachine.JobState{
		UID:                     job.Metadata.Name,
		ResourceVersion:         job.Status.ObservedGeneration,
		ObservedGeneration:      job.Status.ObservedGeneration,
		Phase:                   phaseOf(job),
		Epoch:                   job.Status.Epoch,
		Step:                    job.Status.Step,
		CommittedWeightVersion:  job.Status.CommittedWeightVersion,
		LastCommittedCheckpoint: job.Status.LastCommittedCheckpoint,
		ActiveOp:                job.Status.ActiveOperation,
		Retries:                 job.Status.Retries,
		Conditions:              job.Status.Conditions,
		MaxRetries:              job.Spec.Policy.MaxRetries,
	}
}

func phaseOf(job *v1.TrainInferJob) v1.Phase {
	if job.Status.Phase == "" {
		return v1.PhasePending
	}
	return job.Status.Phase
}

func writeBack(s *statemachine.JobState, job *v1.TrainInferJob) {
	job.Status.Phase = s.Phase
	job.Status.Epoch = s.Epoch
	job.Status.Step = s.Step
	job.Status.CommittedWeightVersion = s.CommittedWeightVersion
	job.Status.LastCommittedCheckpoint = s.LastCommittedCheckpoint
	job.Status.ActiveOperation = s.ActiveOp
	job.Status.Retries = s.Retries
	job.Status.Conditions = s.Conditions
	job.Status.ObservedGeneration = s.ResourceVersion
}

// Reconcile 对单个作业执行一次协调。
func (r *Reconciler) Reconcile(name string) error {
	job, ok := r.store.Jobs[name]
	if !ok {
		return fmt.Errorf("job %q not found", name)
	}
	if err := r.lease.Renew(r.holder); err != nil {
		return fmt.Errorf("lease lost: %w", err)
	}
	s := r.state(job)

	switch s.Phase {
	case v1.PhasePending:
		// 准入：schema/拓扑/引擎 + 成组容量。
		if err := job.Validate(); err != nil {
			s.CASTransition(s.ResourceVersion, v1.PhaseFailed)
			s.SetCondition("AdmissionRejected", "True", err.Error())
			writeBack(s, job)
			return nil
		}
		g, err := scheduler.BuildGang(job)
		if err != nil {
			s.CASTransition(s.ResourceVersion, v1.PhaseFailed)
			s.SetCondition("GangBuildFailed", "True", err.Error())
			writeBack(s, job)
			return nil
		}
		if err := scheduler.Admit(g, r.store.Queue); err != nil {
			// 容量不足：暂停启动，保持 Admitting（不失败）。
			s.CASTransition(s.ResourceVersion, v1.PhaseAdmitting)
			s.SetCondition("GangSuspended", "True", err.Error())
			writeBack(s, job)
			return nil
		}
		s.CASTransition(s.ResourceVersion, v1.PhaseAdmitting)
		s.SetCondition("Admitted", "True", "admission passed")
	case v1.PhaseAdmitting:
		// 成组容量持续检查：任一必要 rank 缺失时保持 Admitting（暂停启动）。
		g, gerr := scheduler.BuildGang(job)
		if gerr == nil {
			if err := scheduler.Admit(g, r.store.Queue); err != nil {
				s.SetCondition("GangSuspended", "True", err.Error())
				writeBack(s, job)
				return nil
			}
		}
		s.CASTransition(s.ResourceVersion, v1.PhaseInitializing)
		s.SetCondition("GangAdmitted", "True", "all required ranks ready")
	case v1.PhaseInitializing:
		s.CASTransition(s.ResourceVersion, v1.PhaseRunning)
		s.SetCondition("Running", "True", "phases started")
	case v1.PhaseRunning, v1.PhaseRecovering, v1.PhaseDraining:
		// 阶段推进由阶段回执驱动（AcceptAck + 收齐判定），此处仅保活。
	}

	writeBack(s, job)
	return nil
}

// OnFault 处理阶段异常：重试上限内进 Recovering 并失效 epoch，
// 否则 Failed。
func (r *Reconciler) OnFault(name, reason string) error {
	job, ok := r.store.Jobs[name]
	if !ok {
		return fmt.Errorf("job %q not found", name)
	}
	s := r.state(job)
	if s.Phase != v1.PhaseRunning && s.Phase != v1.PhaseRecovering {
		return fmt.Errorf("job %q not faultable in phase %s", name, s.Phase)
	}
	if s.Phase == v1.PhaseRunning {
		if err := s.CASTransition(s.ResourceVersion, v1.PhaseRecovering); err != nil {
			return err
		}
	}
	if s.Retries < s.MaxRetries {
		s.Retries++
		s.InvalidateEpoch(reason)
		s.SetCondition("Recovering", "True", reason)
	} else {
		if err := s.CASTransition(s.ResourceVersion, v1.PhaseFailed); err != nil {
			return err
		}
		s.SetCondition("RetryLimitExceeded", "True", reason)
	}
	writeBack(s, job)
	return nil
}

// OnCancel 处理取消：Running/Recovering → Draining。
func (r *Reconciler) OnCancel(name string) error {
	job, ok := r.store.Jobs[name]
	if !ok {
		return fmt.Errorf("job %q not found", name)
	}
	s := r.state(job)
	if s.Phase != v1.PhaseRunning && s.Phase != v1.PhaseRecovering {
		return fmt.Errorf("job %q not cancellable in phase %s", name, s.Phase)
	}
	s.CASTransition(s.ResourceVersion, v1.PhaseDraining)
	s.SetCondition("Draining", "True", "cancel requested")
	writeBack(s, job)
	return nil
}

// SetJob 登记作业（测试/创建入口）。
func (r *Reconciler) SetJob(job *v1.TrainInferJob) {
	r.store.Jobs[job.Metadata.Name] = job
}
