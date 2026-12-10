package gateway

import (
	"context"
	"fmt"
	"net/http"
	"time"

	v1 "traininfer.io/operator/api/v1"
)

// ProbeConfig 探活配置。
type ProbeConfig struct {
	Interval time.Duration // 探活间隔，默认 10s
	Timeout  time.Duration // 单次探活超时，默认 3s
}

// DefaultProbeConfig 返回默认探活配置。
func DefaultProbeConfig() ProbeConfig {
	return ProbeConfig{Interval: 10 * time.Second, Timeout: 3 * time.Second}
}

// Prober 探活器：定期探测所有节点 /v1/models，维护状态机。
type Prober struct {
	registry *Registry
	config   ProbeConfig
	client   *http.Client
	cancel   context.CancelFunc
	done     chan struct{}
}

// NewProber 创建探活器。
func NewProber(registry *Registry, config ProbeConfig) *Prober {
	return &Prober{
		registry: registry,
		config:   config,
		client:   &http.Client{Timeout: config.Timeout},
	}
}

// Start 启动探活 loop（非阻塞）。
func (p *Prober) Start(ctx context.Context) {
	ctx, p.cancel = context.WithCancel(ctx)
	p.done = make(chan struct{})
	go func() {
		defer close(p.done)
		ticker := time.NewTicker(p.config.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.probeAll()
			}
		}
	}()
}

// Stop 停止探活 loop。
func (p *Prober) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
	if p.done != nil {
		<-p.done
	}
}

// ProbeOnce 手动触发一次探活（API 用）。
func (p *Prober) ProbeOnce(id string) (v1.NodeStatus, error) {
	node, ok := p.registry.Get(id)
	if !ok {
		return "", fmt.Errorf("node %q not found", id)
	}
	err := p.probeNode(node)
	p.applyResult(node, err)
	updated, _ := p.registry.Get(id)
	return updated.Status, err
}

func (p *Prober) probeAll() {
	nodes := p.registry.Snapshot()
	for _, node := range nodes {
		err := p.probeNode(node)
		p.applyResult(node, err)
	}
}

// probeNode 调 /v1/models（轻量，不触发推理）。
// 返回 nil error 表示健康；非 200 或传输错误均视为失败。
func (p *Prober) probeNode(node *v1.InferenceNode) error {
	req, err := http.NewRequest("GET", node.Endpoint+"/v1/models", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if node.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+node.APIKey)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("probe got status %d", resp.StatusCode)
	}
	return nil
}

// applyResult 探活结果 → 状态机转移：
//   - 成功: failCount 重置, successCount++, down/degraded 连续成功×2 → ready
//   - 失败: successCount 重置, failCount++, 失败×3 → down, 失败×1-2 → degraded
func (p *Prober) applyResult(node *v1.InferenceNode, probeErr error) {
	if probeErr == nil {
		newStatus, newSuccess := NewStatusAfterSuccess(node.Status, node.SuccessCount)
		p.registry.UpdateStatus(node.ID, newStatus, 0, newSuccess)
	} else {
		newStatus, newFail := NewStatusAfterFailure(node.Status, node.FailCount)
		p.registry.UpdateStatus(node.ID, newStatus, newFail, 0)
	}
}
