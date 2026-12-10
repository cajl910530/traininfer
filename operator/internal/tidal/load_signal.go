// Package tidal —— load-signal-writer 的纯核心逻辑（可跨包测试）。
//
// 数据流：Inference Gateway (GET /metrics) → load-signal-writer →
// Deployment annotation（traininfer.io/load-rps）→ tidal-controller 消费。
//
// 本文件把「抓取 /metrics → 解析计数器 → 跨采样计算 RPS」从
// cmd/load-signal-writer/main.go 抽出为纯函数，使其可被 internal/tidal
// 的闭环 e2e 测试直接驱动（Part A），同时保持 main 侧行为不变（main
// 侧的 counterState/observe/fetchCounter/parseCounter 委托到这里）。
package tidal

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// RequestCounterMetric 是网关 /metrics 暴露的请求计数器名称。
const RequestCounterMetric = "traininfer_gateway_requests_total"

// CounterState 维护上一次采样到的计数器值与时间戳，用于在两次采样间计算速率。
//
// 设计为「零值即可用」：首次 Observe 自动建立基线（Seen=false），
// 因此调用方无需初始化字段（与 cmd/load-signal-writer 旧实现一致）。
// 字段导出以便生产/测试侧直接读取基线状态（行为不变，仅可见性）。
type CounterState struct {
	Seen     bool
	Value    float64
	Observed time.Time
}

// Observe 记录一次新的计数器观测值。
// 返回 (rps, ok)：
//   - 首个采样没有可比较的基线，ok=false（不产生 RPS，等待下一个区间）。
//   - 计数器发生重置（新值 < 旧值），ok=false（视为进程重启，丢弃本次采样，
//     用新值作为新的基线）。
//   - 否则 rps = (当前 - 基线) / 间隔秒数，ok=true。
func (s *CounterState) Observe(value float64, now time.Time) (rps float64, ok bool) {
	if s == nil {
		return 0, false
	}
	if !s.Seen {
		s.Seen, s.Value, s.Observed = true, value, now
		return 0, false
	}
	elapsed := now.Sub(s.Observed).Seconds()
	if elapsed <= 0 {
		// 同一时刻重复采样，无法求速率；保留原基线，下次再试。
		return 0, false
	}
	if value < s.Value {
		// 计数器重置：丢弃本次差值，用新值作为基线。
		s.Value, s.Observed = value, now
		return 0, false
	}
	rps = (value - s.Value) / elapsed
	s.Value, s.Observed = value, now
	return rps, true
}

// ParseCounter 从 Prometheus 文本格式中提取指定计数器（无标签或首条）的数值。
// 跳过 # HELP / # TYPE 行；接受 "name value" 与 "name{label=\"x\"} value"。
func ParseCounter(body string, name string) (float64, bool) {
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// 去掉值部分，只看指标名（可能带 {labels}）。
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		labelEnd := strings.IndexByte(fields[0], '{')
		metricPart := fields[0]
		if labelEnd >= 0 {
			metricPart = fields[0][:labelEnd]
		}
		if metricPart != name {
			continue
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return 0, false
		}
		return v, true
	}
	return 0, false
}

// FetchCounter 抓取 metrics 端点并解析出计数器当前值。
// body 限制 1MiB；超时由传入的 client 控制（与代码库其余抓取逻辑一致）。
func FetchCounter(client *http.Client, url string, name string) (float64, error) {
	resp, err := client.Get(url)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, errHTTP{resp.StatusCode}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, err
	}
	value, ok := ParseCounter(string(body), name)
	if !ok {
		return 0, errMetricNotFound{name}
	}
	return value, nil
}

// errHTTP 非 200 响应的错误（Error() 文案与旧实现保持一致）。
type errHTTP struct{ code int }

func (e errHTTP) Error() string { return "metrics endpoint returned HTTP " + strconv.Itoa(e.code) }

// errMetricNotFound 指标缺失的错误（Error() 文案与旧实现保持一致）。
type errMetricNotFound struct{ name string }

func (e errMetricNotFound) Error() string {
	return "metric " + strconv.Quote(e.name) + " not found in metrics body"
}

// AnnotateLoadRPS 把 RPS 写入目标 Deployment 的 traininfer.io/load-rps 注解。
// 采用 GET → 修改 → UPDATE；值相同则跳过写（幂等）。
func AnnotateLoadRPS(client kubernetes.Interface, namespace, deployment string, rps float64, logf func(msg string, kv ...any)) error {
	value := strconv.FormatFloat(rps, 'f', -1, 64)
	fresh, err := client.AppsV1().Deployments(namespace).Get(context.Background(), deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if fresh.Annotations != nil && fresh.Annotations[LoadRPSAnnotation] == value {
		return nil // 已是目标值，幂等跳过。
	}
	if fresh.Annotations == nil {
		fresh.Annotations = make(map[string]string)
	}
	fresh.Annotations[LoadRPSAnnotation] = value
	if _, err := client.AppsV1().Deployments(namespace).Update(context.Background(), fresh, metav1.UpdateOptions{}); err != nil {
		return err
	}
	if logf != nil {
		logf("annotated", "deployment", deployment, "rps", value)
	}
	return nil
}

// RunOnce 执行一轮「抓取计数器 → 计算 RPS → 写注解」，是 load-signal-writer
// 的核心循环体（cmd/load-signal-writer/main.go 的 runOnce 委托到此处）。
//
// 抽出到共享包是为了让 internal/tidal 的闭环 e2e 测试能直接驱动生产者侧
// （Part A），与消费者侧的 Reconciler 在同一进程内串起完整信号链。
//
// 返回 (rps, wrote, err)：wrote 表示本轮是否实际写入了注解。
func RunOnce(client *http.Client, metricsURL string, k8s kubernetes.Interface,
	namespace, deployment string, state *CounterState, now time.Time,
	dryRun bool, logf func(msg string, kv ...any)) (rps float64, wrote bool, err error) {
	value, err := FetchCounter(client, metricsURL, RequestCounterMetric)
	if err != nil {
		return 0, false, err
	}
	rps, ok := state.Observe(value, now)
	if !ok {
		// 首采样或计数器重置：本轮不写注解，等待下一个区间。
		return 0, false, nil
	}
	if dryRun {
		if logf != nil {
			logf("dry-run: would annotate", "deployment", deployment, "rps", strconv.FormatFloat(rps, 'f', -1, 64))
		}
		return rps, false, nil
	}
	if err := AnnotateLoadRPS(k8s, namespace, deployment, rps, logf); err != nil {
		return rps, false, err
	}
	return rps, true, nil
}
