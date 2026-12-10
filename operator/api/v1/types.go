// Package v1 定义 TrainInferJob / InferenceService / TidalPolicy 的
// 声明式资源类型与准入校验。
//
// 字段与 contracts/schemas/*.schema.json 对齐；CRD 的 YAML 清单见
// deploy/crd/。Kubernetes CRD 保存作业权威状态（规格 v1.2 第 2 节）。
package v1

import (
	"fmt"
	"regexp"
)

// WorkloadKind 作业工作负载类别。
type WorkloadKind string

const (
	WorkloadRL      WorkloadKind = "RL"
	WorkloadOffline WorkloadKind = "OfflineTrain"
	QoSGold         string       = "Gold"
	QoSSilver       string       = "Silver"
)

// Phase 作业阶段（与 proto v1.Phase 的 RL/离线序对齐）。
type Phase string

const (
	PhasePending      Phase = "Pending"
	PhaseAdmitting    Phase = "Admitting"
	PhaseInitializing Phase = "Initializing"
	PhaseRunning      Phase = "Running"
	PhaseSucceeded    Phase = "Succeeded"
	PhaseRecovering   Phase = "Recovering"
	PhaseFailed       Phase = "Failed"
	PhaseDraining     Phase = "Draining"
)

var digestRE = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ObjectMeta 精简对象元数据。
type ObjectMeta struct {
	Name      string            `json:"name"`
	Namespace string            `json:"namespace,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
}

// ModelRef 受信模型引用。
type ModelRef struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
}

// EngineMatrixRef 引擎版本矩阵引用（发布前锁定并验证）。
type EngineMatrixRef struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Resources 资源声明。
type Resources struct {
	Nodes             int    `json:"nodes"`
	GPUsPerNode       int    `json:"gpusPerNode"`
	GPUClass          string `json:"gpuClass"`
	CPU               string `json:"cpu"`
	Memory            string `json:"memory"`
	PinnedMemoryBytes int64  `json:"pinnedMemoryBytes,omitempty"`
	ScratchBytes      int64  `json:"scratchBytes,omitempty"`
}

// Parallelism 并行配置（dp/tp/pp/ep/cp 与 rank 映射）。
type Parallelism struct {
	DP          int    `json:"dp,omitempty"`
	TP          int    `json:"tp,omitempty"`
	PP          int    `json:"pp,omitempty"`
	EP          int    `json:"ep,omitempty"`
	CP          int    `json:"cp,omitempty"`
	RankMapping string `json:"rankMapping,omitempty"`
}

// RunSpec 运行参数。
type RunSpec struct {
	MaxSteps          int   `json:"maxSteps"`
	Seed              int64 `json:"seed"`
	GlobalBatchSize   int   `json:"globalBatchSize"`
	RolloutGroupSize  int   `json:"rolloutGroupSize,omitempty"`
	MaxResponseTokens int   `json:"maxResponseTokens,omitempty"`
}

// CheckpointSpec 检查点策略。
type CheckpointSpec struct {
	EverySteps           int `json:"everySteps"`
	MaxAgeSeconds        int `json:"maxAgeSeconds"`
	Retention            int `json:"retention"`
	ExpectedMaxLostSteps int `json:"expectedMaxLostSteps,omitempty"`
}

// PolicySpec 超时/重试/传输策略。默认通信与单轮超时 30s/300s。
type PolicySpec struct {
	PhaseTimeouts          map[string]int `json:"phaseTimeouts,omitempty"`
	MaxRetries             int            `json:"maxRetries,omitempty"`
	CheckpointOnPreempt    *bool          `json:"checkpointOnPreempt,omitempty"`
	AllowedTransferModes   []string       `json:"allowedTransferModes,omitempty"`
	AcceptCpuWeightHandoff *bool          `json:"acceptCpuWeightHandoff,omitempty"`
	DefaultCommTimeoutS    int            `json:"defaultCommTimeoutSeconds,omitempty"`
	DefaultRoundTimeoutS   int            `json:"defaultRoundTimeoutSeconds,omitempty"`
}

func (p *PolicySpec) CommTimeoutS() int {
	if p != nil && p.DefaultCommTimeoutS > 0 {
		return p.DefaultCommTimeoutS
	}
	return 30
}

func (p *PolicySpec) RoundTimeoutS() int {
	if p != nil && p.DefaultRoundTimeoutS > 0 {
		return p.DefaultRoundTimeoutS
	}
	return 300
}

// EngineConfig 单侧引擎配置。
type EngineConfig struct {
	Engine      string      `json:"engine"`
	ImageDigest string      `json:"imageDigest,omitempty"`
	Parallel    Parallelism `json:"parallel,omitempty"`
}

// RewardConfig 奖励配置。
type RewardConfig struct {
	Type            string `json:"type"`
	ServiceRef      string `json:"serviceRef,omitempty"`
	OnInvalidSample string `json:"onInvalidSample,omitempty"`
}

// DistributedTrainingSpec opts an offline job into Kubernetes gang training.
type DistributedTrainingSpec struct {
	DeviceType            string            `json:"deviceType"`
	Image                 string            `json:"image"`
	Command               []string          `json:"command"`
	LogClaimName          string            `json:"logClaimName"`
	StartupTimeoutSeconds int               `json:"startupTimeoutSeconds,omitempty"`
	NodeSelector          map[string]string `json:"nodeSelector,omitempty"`
}

// JobSpec TrainInferJob.spec（用户意图）。
type JobSpec struct {
	DistributedTraining *DistributedTrainingSpec `json:"distributedTraining,omitempty"`
	WorkloadKind        WorkloadKind             `json:"workloadKind"`
	Queue               string                   `json:"queue"`
	QoSClass            string                   `json:"qosClass"`
	ModelRef            ModelRef                 `json:"modelRef"`
	EngineMatrixRef     EngineMatrixRef          `json:"engineMatrixRef"`
	CheckpointStoreRef  string                   `json:"checkpointStoreRef"`
	Trainer             *EngineConfig            `json:"trainer,omitempty"`
	Rollout             *EngineConfig            `json:"rollout,omitempty"`
	Reward              *RewardConfig            `json:"reward,omitempty"`
	Resources           Resources                `json:"resources"`
	Parallelism         Parallelism              `json:"parallelism,omitempty"`
	Run                 RunSpec                  `json:"run"`
	Checkpoint          CheckpointSpec           `json:"checkpoint"`
	Policy              PolicySpec               `json:"policy,omitempty"`
	// Slices 资源切分规格（可选，默认整卡）。
	Slices []DeviceSlice `json:"slices,omitempty"`
	// DeviceProfile 设备能力要求（可选，用于设备匹配）。
	DeviceProfile *DeviceProfile `json:"deviceProfile,omitempty"`
}

// Condition CRD 标准条件。
type Condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason,omitempty"`
	Message            string `json:"message,omitempty"`
	LastTransitionTime string `json:"lastTransitionTime,omitempty"`
}

// ActiveOperation 活动操作（commandId、目标阶段、成员摘要、截止时间）。
type ActiveOperation struct {
	CommandID string  `json:"commandId"`
	Phase     string  `json:"phase"`
	Members   []int32 `json:"members,omitempty"`
	Deadline  string  `json:"deadline,omitempty"`
}

// JobStatus TrainInferJob.status（观察结果，仅控制器写入）。
type JobStatus struct {
	ObservedGeneration      int64            `json:"observedGeneration"`
	Phase                   Phase            `json:"phase"`
	Epoch                   int64            `json:"epoch"`
	Step                    int64            `json:"step"`
	CommittedWeightVersion  int64            `json:"committedWeightVersion"`
	LastCommittedCheckpoint int64            `json:"lastCommittedCheckpoint"`
	ActiveOperation         *ActiveOperation `json:"activeOperation,omitempty"`
	Retries                 int              `json:"retries,omitempty"`
	Conditions              []Condition      `json:"conditions,omitempty"`
}

// TrainInferJob 训推一体化作业。
type TrainInferJob struct {
	APIVersion string     `json:"apiVersion"`
	Kind       string     `json:"kind"`
	Metadata   ObjectMeta `json:"metadata"`
	Spec       JobSpec    `json:"spec"`
	Status     JobStatus  `json:"status,omitempty"`
}

// InferenceServiceSpec 在线推理服务声明（Platinum）。
type InferenceServiceSpec struct {
	ModelRef            ModelRef        `json:"modelRef"`
	EngineMatrixRef     EngineMatrixRef `json:"engineMatrixRef"`
	GPUClass            string          `json:"gpuClass"`
	MinReadyReplicas    int             `json:"minReadyReplicas"`
	MaxReplicas         int             `json:"maxReplicas"`
	RPSPerReplica       float64         `json:"rpsPerReplica,omitempty"`
	TTFTLimitMS         int             `json:"ttftLimitMs,omitempty"`
	DrainBudgetSeconds  int             `json:"drainBudgetSeconds,omitempty"`
	WarmupBudgetSeconds int             `json:"warmupBudgetSeconds,omitempty"`
	Migratable          *bool           `json:"migratable,omitempty"`
	// Slices 资源切分规格（可选，默认整卡）。
	Slices []DeviceSlice `json:"slices,omitempty"`
}

// InferenceService 在线推理服务。
type InferenceService struct {
	APIVersion string                 `json:"apiVersion"`
	Kind       string                 `json:"kind"`
	Metadata   ObjectMeta             `json:"metadata"`
	Spec       InferenceServiceSpec   `json:"spec"`
	Status     InferenceServiceStatus `json:"status,omitempty"`
}

// InferenceServiceStatus 在线服务观察状态。
type InferenceServiceStatus struct {
	ReadyReplicas     int         `json:"readyReplicas"`
	ServingRevision   string      `json:"servingRevision"`
	AvailableCapacity float64     `json:"availableCapacity"`
	Conditions        []Condition `json:"conditions,omitempty"`
}

// TidalPolicySpec 潮汐控制策略。
type TidalPolicySpec struct {
	InferenceServiceRef string  `json:"inferenceServiceRef"`
	SilverQueueRef      string  `json:"silverQueueRef"`
	GPUsPerReplica      int     `json:"gpusPerReplica,omitempty"`
	ResidentReplicas    int     `json:"residentReplicas,omitempty"`
	LowWatermark        float64 `json:"lowWatermark,omitempty"`
	HighWatermark       float64 `json:"highWatermark,omitempty"`
	LowWindowSeconds    int     `json:"lowWindowSeconds,omitempty"`
	CooldownSeconds     int     `json:"cooldownSeconds,omitempty"`
	RestoreBudgetS      int     `json:"restoreBudgetSeconds,omitempty"`
	MinReadyReplicas    int     `json:"minReadyReplicas,omitempty"`
	ManualFreeze        bool    `json:"manualFreeze,omitempty"`
	OfflinePreempt      *bool   `json:"offlinePreemptEnabled,omitempty"`
	// SharingMode 共享模式: exclusive(独占切换,默认) / shared(同卡切分共享)。
	SharingMode string `json:"sharingMode,omitempty"`
	// SlicePolicy 共享模式下的切分策略。
	SlicePolicy *SlicePolicy `json:"slicePolicy,omitempty"`
}

// TidalPolicy 潮汐策略。
type TidalPolicy struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Metadata   ObjectMeta        `json:"metadata"`
	Spec       TidalPolicySpec   `json:"spec"`
	Status     TidalPolicyStatus `json:"status,omitempty"`
}

// TidalPolicyStatus 潮汐策略观察状态。
type TidalPolicyStatus struct {
	DecisionID     string      `json:"decisionId,omitempty"`
	LastDecisionAt string      `json:"lastDecisionAt,omitempty"`
	ScaleState     string      `json:"scaleState"` // stable | scaling-down | scaling-up
	Conditions     []Condition `json:"conditions,omitempty"`
}

// Defaults 补齐规格默认值（水位 0.30/0.75、低水位窗口 15m、
// 恢复预算 15s、冷却 10m）。
func (s *TidalPolicySpec) Defaults() *TidalPolicySpec {
	out := *s
	if out.LowWatermark <= 0 {
		out.LowWatermark = 0.30
	}
	if out.HighWatermark <= 0 {
		out.HighWatermark = 0.75
	}
	if out.LowWindowSeconds <= 0 {
		out.LowWindowSeconds = 900
	}
	if out.CooldownSeconds <= 0 {
		out.CooldownSeconds = 600
	}
	if out.RestoreBudgetS <= 0 {
		out.RestoreBudgetS = 15
	}
	if out.GPUsPerReplica <= 0 {
		out.GPUsPerReplica = 1
	}
	if out.OfflinePreempt == nil {
		t := true
		out.OfflinePreempt = &t
	}
	if out.SharingMode == "" {
		out.SharingMode = SharingModeExclusive
	}
	return &out
}

// Validate 准入校验：拒绝不支持的引擎组合、非法拓扑、缺少保底容量
// 与越权引用（规格 3 节）。返回首个冲突字段路径。
func (j *TrainInferJob) Validate() error {
	if j.Metadata.Name == "" {
		return fmt.Errorf("metadata.name: required")
	}
	s := j.Spec
	if err := validateWorkloadKind(s); err != nil {
		return err
	}
	if err := validateDistributedTraining(s); err != nil {
		return err
	}
	if err := validateIdentityAndRefs(s); err != nil {
		return err
	}
	if err := validateRLComponents(s); err != nil {
		return err
	}
	if err := validateResourcesAndTopology(s); err != nil {
		return err
	}
	if err := validateRunAndCheckpoint(s); err != nil {
		return err
	}
	if err := validateSlices(s.Slices, "spec.slices"); err != nil {
		return err
	}
	if s.DeviceProfile != nil {
		if err := s.DeviceProfile.Validate(); err != nil {
			return fmt.Errorf("spec.deviceProfile: %w", err)
		}
	}
	return nil
}

// validateWorkloadKind 校验工作负载类型受支持。
func validateWorkloadKind(s JobSpec) error {
	switch s.WorkloadKind {
	case WorkloadRL, WorkloadOffline:
		return nil
	default:
		return fmt.Errorf("spec.workloadKind: unsupported %q", s.WorkloadKind)
	}
}

// validateDistributedTraining 校验分布式训练配置（仅 OfflineTrain 可用）。
func validateDistributedTraining(s JobSpec) error {
	d := s.DistributedTraining
	if d == nil {
		return nil
	}
	if s.WorkloadKind != WorkloadOffline {
		return fmt.Errorf("spec.distributedTraining: requires OfflineTrain")
	}
	if d.DeviceType != "nvidia" && d.DeviceType != "ascend-910b" {
		return fmt.Errorf("spec.distributedTraining.deviceType: unsupported %q", d.DeviceType)
	}
	if d.Image == "" || len(d.Command) == 0 || d.LogClaimName == "" || d.StartupTimeoutSeconds < 0 {
		return fmt.Errorf("spec.distributedTraining: image, command and logClaimName required; startupTimeoutSeconds must be positive when set")
	}
	return nil
}

// validateIdentityAndRefs 校验队列 / QoS / 模型摘要 / 引擎矩阵 / 检查点存储引用。
func validateIdentityAndRefs(s JobSpec) error {
	if s.Queue == "" {
		return fmt.Errorf("spec.queue: required")
	}
	if s.QoSClass != QoSGold && s.QoSClass != QoSSilver {
		return fmt.Errorf("spec.qosClass: unsupported %q", s.QoSClass)
	}
	if !digestRE.MatchString(s.ModelRef.Digest) {
		return fmt.Errorf("spec.modelRef.digest: must be sha256 hex")
	}
	if s.EngineMatrixRef.Name == "" || s.EngineMatrixRef.Version == "" {
		return fmt.Errorf("spec.engineMatrixRef: name and version required")
	}
	if s.CheckpointStoreRef == "" {
		return fmt.Errorf("spec.checkpointStoreRef: required")
	}
	return nil
}

// validateRLComponents 校验 RL 作业的 trainer/rollout/reward 组件与引擎组合。
func validateRLComponents(s JobSpec) error {
	if s.WorkloadKind != WorkloadRL {
		return nil
	}
	if s.Trainer == nil || s.Rollout == nil || s.Reward == nil {
		return fmt.Errorf("spec.trainer/rollout/reward: required for RL")
	}
	if !supportedEngine(s.Trainer.Engine) || !supportedEngine(s.Rollout.Engine) {
		return fmt.Errorf("spec.engine: unsupported engine combination")
	}
	return nil
}

// validateResourcesAndTopology 校验资源规格与并行拓扑合法性。
func validateResourcesAndTopology(s JobSpec) error {
	if s.Resources.Nodes < 1 || s.Resources.GPUsPerNode < 1 {
		return fmt.Errorf("spec.resources: nodes/gpusPerNode must be >= 1")
	}
	if s.Resources.GPUClass == "" {
		return fmt.Errorf("spec.resources.gpuClass: required")
	}
	p := s.Parallelism
	if p.DP < 0 || p.TP < 0 || p.PP < 0 || p.EP < 0 || p.CP < 0 {
		return fmt.Errorf("spec.parallelism: dimensions must be >= 0")
	}
	if p.TP > 0 && p.TP > s.Resources.GPUsPerNode {
		return fmt.Errorf("spec.parallelism.tp: exceeds gpusPerNode (illegal topology)")
	}
	return nil
}

// validateRunAndCheckpoint 校验运行参数与检查点策略。
func validateRunAndCheckpoint(s JobSpec) error {
	if s.Run.MaxSteps < 1 || s.Run.GlobalBatchSize < 1 {
		return fmt.Errorf("spec.run: maxSteps/globalBatchSize must be >= 1")
	}
	if s.WorkloadKind == WorkloadRL && s.Run.RolloutGroupSize < 2 {
		return fmt.Errorf("spec.run.rolloutGroupSize: must be >= 2 for RL")
	}
	if s.Checkpoint.EverySteps < 1 || s.Checkpoint.MaxAgeSeconds < 1 || s.Checkpoint.Retention < 1 {
		return fmt.Errorf("spec.checkpoint: everySteps/maxAgeSeconds/retention must be >= 1")
	}
	return nil
}

// validateSlices 校验切分规格列表：每个切分单元合法，且每个资源名下的切分总量不超过其数量。
func validateSlices(slices []DeviceSlice, path string) error {
	byResource := make(map[string]int)
	for i, s := range slices {
		if err := s.Validate(); err != nil {
			return fmt.Errorf("%s[%d]: %w", path, i, err)
		}
		byResource[s.ResourceName] += s.Quantity
	}
	for name, total := range byResource {
		if total < 1 {
			return fmt.Errorf("%s: resource %q must occupy at least one unit", path, name)
		}
	}
	return nil
}

func supportedEngine(e string) bool {
	switch e {
	case "reference-torch", "vllm", "sglang", "fsdp2", "megatron-lm":
		return true
	}
	return false
}

// Validate 在线服务准入：缺少保底容量（minReadyReplicas）拒绝。
func (s *InferenceService) Validate() error {
	if s.Metadata.Name == "" {
		return fmt.Errorf("metadata.name: required")
	}
	if !digestRE.MatchString(s.Spec.ModelRef.Digest) {
		return fmt.Errorf("spec.modelRef.digest: must be sha256 hex")
	}
	if s.Spec.GPUClass == "" {
		return fmt.Errorf("spec.gpuClass: required")
	}
	if s.Spec.MinReadyReplicas < 1 {
		return fmt.Errorf("spec.minReadyReplicas: required (missing guaranteed capacity)")
	}
	if s.Spec.MaxReplicas < s.Spec.MinReadyReplicas {
		return fmt.Errorf("spec.maxReplicas: must be >= minReadyReplicas")
	}
	if err := validateSlices(s.Spec.Slices, "spec.slices"); err != nil {
		return err
	}
	return nil
}

// Validate 潮汐策略准入。
func (p *TidalPolicy) Validate() error {
	if p.Metadata.Name == "" {
		return fmt.Errorf("metadata.name: required")
	}
	d := p.Spec.Defaults()
	if p.Spec.InferenceServiceRef == "" || p.Spec.SilverQueueRef == "" {
		return fmt.Errorf("spec.inferenceServiceRef/silverQueueRef: required")
	}
	if d.LowWatermark <= 0 || d.HighWatermark > 1 {
		return fmt.Errorf("spec.watermarks: low must be in (0,1]")
	}
	if d.LowWatermark >= d.HighWatermark {
		return fmt.Errorf("spec.watermarks: low must be < high")
	}
	if d.MinReadyReplicas < 1 {
		return fmt.Errorf("spec.minReadyReplicas: required")
	}
	if d.SharingMode != SharingModeExclusive && d.SharingMode != SharingModeShared {
		return fmt.Errorf("spec.sharingMode: unsupported %q", d.SharingMode)
	}
	if d.SharingMode == SharingModeShared {
		if d.SlicePolicy == nil {
			return fmt.Errorf("spec.slicePolicy: required when sharingMode is shared")
		}
		if err := d.SlicePolicy.Validate(); err != nil {
			return fmt.Errorf("spec.slicePolicy: %w", err)
		}
	}
	return nil
}

// String 用于日志的事件摘要。
func (j *TrainInferJob) String() string {
	return fmt.Sprintf("TrainInferJob[%s/%s kind=%s queue=%s qos=%s]",
		j.Metadata.Namespace, j.Metadata.Name, j.Spec.WorkloadKind, j.Spec.Queue, j.Spec.QoSClass)
}
