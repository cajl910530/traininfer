// Package scheduler 实现 Volcano 资源编排：成组入场（gang scheduling）、
// 队列配额与 QoS 准入。
//
// 规格依据（LLD 2.1/2.3）：
//   - Gold 以完整 GPU 节点组入场，任一必要 rank 缺失时暂停启动；
//   - Silver 使用弹性设备池，支持可恢复检查点后才允许潮汐抢占。
package scheduler

import (
	"fmt"

	v1 "traininfer.io/operator/api/v1"
)

// GangSpec 成组入场规格（Volcano PodGroup 的领域投影）。
type GangSpec struct {
	Queue        string
	QoSClass     string
	PodGroupName string
	MinMembers   int // = nodes * gpusPerNode（Gold 整机成组）
	Nodes        int
	GPUsPerNode  int
	GPUClass     string
	CPU          string
	Memory       string
	PinnedBytes  int64
	ScratchBytes int64
	// 抢占语义：Silver 仅在具备可恢复检查点后允许被抢占。
	Preemptible   bool
	PreemptPolicy string // "checkpoint" | "none"
}

// BuildGang 从作业声明构建 gang 规格。
func BuildGang(job *v1.TrainInferJob) (*GangSpec, error) {
	if err := job.Validate(); err != nil {
		return nil, fmt.Errorf("admission: %w", err)
	}
	s := job.Spec
	g := &GangSpec{
		Queue:        s.Queue,
		QoSClass:     s.QoSClass,
		PodGroupName: fmt.Sprintf("%s-%s", job.Metadata.Namespace, job.Metadata.Name),
		MinMembers:   s.Resources.Nodes * s.Resources.GPUsPerNode,
		Nodes:        s.Resources.Nodes,
		GPUsPerNode:  s.Resources.GPUsPerNode,
		GPUClass:     s.Resources.GPUClass,
		CPU:          s.Resources.CPU,
		Memory:       s.Resources.Memory,
		PinnedBytes:  s.Resources.PinnedMemoryBytes,
		ScratchBytes: s.Resources.ScratchBytes,
	}
	if s.QoSClass == v1.QoSSilver {
		g.Preemptible = true
		g.PreemptPolicy = "checkpoint" // 检查点协作抢占（规格 1 节 Silver）
	}
	return g, nil
}

// QueueCapacity 队列可用容量（租户配额投影）。
type QueueCapacity struct {
	Name         string
	FreeGPUs     int
	FreeCPUCores int
	FreeMemory   string
	QoSCheck     func(class string) bool
}

// Admit 队列准入：配额、QoS 与成组最小成员数检查。
// Gold 任一必要 rank 缺失时拒绝入场（暂停启动）。
func Admit(g *GangSpec, q *QueueCapacity) error {
	if q == nil {
		return fmt.Errorf("queue %q unknown", g.Queue)
	}
	if q.Name != g.Queue {
		return fmt.Errorf("queue mismatch: gang %q vs capacity %q", g.Queue, q.Name)
	}
	if q.QoSCheck != nil && !q.QoSCheck(g.QoSClass) {
		return fmt.Errorf("qos %q not allowed in queue %q", g.QoSClass, q.Name)
	}
	if q.FreeGPUs < g.MinMembers {
		return fmt.Errorf(
			"gang admission: need %d GPUs (nodes=%d x gpusPerNode=%d), queue free %d; "+
				"suspend start until all required ranks available",
			g.MinMembers, g.Nodes, g.GPUsPerNode, q.FreeGPUs)
	}
	return nil
}

// SuspendStart 任一必要 rank 缺失时的入场判定（Gold 成组语义）。
func SuspendStart(readyRanks int, g *GangSpec) bool {
	return readyRanks < g.MinMembers
}
