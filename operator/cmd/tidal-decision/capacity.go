package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"traininfer.io/operator/internal/tidal"
)

// fetchCapacity 从 console 的 /api/capacity 端点拉取与 want 匹配的容量记录。
//
// 返回 (record, rejectReason, err)：
//   - 命中（HTTP 200）→ record 非 nil，rejectReason 为空；
//   - 未命中（HTTP 404）→ record 为 nil，rejectReason 为控制台给出的原因码；
//   - 其它错误（网络/超时/非 200/404 状态码/解码失败）→ err 非 nil。
func fetchCapacity(u string, want *tidal.CapacityKey) (*tidal.CapacityRecord, string, error) {
	q := url.Values{}
	q.Set("model", want.Model)
	q.Set("pool", want.Pool)
	q.Set("modelRevision", want.ModelRevision)
	q.Set("gpusPerReplica", fmt.Sprintf("%d", want.GPUsPerReplica))
	target := u
	if existing := q.Encode(); existing != "" {
		sep := "?"
		if containsQuery(u) {
			sep = "&"
		}
		target = u + sep + existing
	}

	client := http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(target)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<18+1))
	if err != nil {
		return nil, "", err
	}
	if len(body) > 1<<18 {
		return nil, "", fmt.Errorf("capacity response exceeds 256 KiB")
	}

	switch resp.StatusCode {
	case http.StatusOK:
		var rec tidal.CapacityRecord
		if err := json.Unmarshal(body, &rec); err != nil {
			return nil, "", fmt.Errorf("decode capacity record: %w", err)
		}
		return &rec, "", nil
	case http.StatusNotFound:
		return nil, capacityRejectReason(body), nil
	default:
		return nil, "", fmt.Errorf("capacity server returned HTTP %d", resp.StatusCode)
	}
}

// containsQuery 判断 URL 是否已携带查询串。
func containsQuery(u string) bool {
	if i := bytes.IndexByte([]byte(u), '?'); i >= 0 {
		return true
	}
	return false
}

// capacityRejectReason 从 404 响应体中提取机器可读的原因码。
// 兼容 console 的统一错误格式 {"error":{"code":...,"details":{...,"reasonCode":...}}}
// 与旧格式 {"error":"..."}；缺失时回退到状态码描述。
func capacityRejectReason(body []byte) string {
	var generic struct {
		Error struct {
			Code       string         `json:"code"`
			Details    map[string]any `json:"details"`
			Message    string         `json:"message"`
			Reason     string         `json:"reason"`
			ReasonCode string         `json:"reasonCode"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &generic) == nil {
		e := generic.Error
		if e.ReasonCode != "" {
			return e.ReasonCode
		}
		if e.Reason != "" {
			return e.Reason
		}
		if e.Details != nil {
			if rc, ok := e.Details["reasonCode"].(string); ok && rc != "" {
				return rc
			}
		}
		if e.Code != "" {
			return e.Code
		}
		if e.Message != "" {
			return e.Message
		}
	}
	// 旧格式：顶层 "error" 为字符串。
	var legacy struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &legacy) == nil && legacy.Error != "" {
		return legacy.Error
	}
	return "not_found"
}

// withLiveCapacity 读取输入请求体，若 context 携带 capacityKey 则从 console
// 拉取匹配的容量记录并回填 ctx.RPSPerReplica（替代人工常量）；缺失/过期/不匹配
// 时置 RPSPerReplica=0 并禁用监控，让既有 freeze 分支接管。
//
// 兼容旧模式：capacityKey 为空时原样返回输入，不发起任何 HTTP 请求。
func withLiveCapacity(input io.Reader, u string, maxAge time.Duration) (io.Reader, error) {
	req, err := readRequest(input)
	if err != nil {
		return nil, err
	}
	if req.Context.CapacityKey == nil {
		body, err := json.Marshal(req)
		return bytes.NewReader(body), err
	}

	now := time.Now().UTC()
	rec, rejectReason, fetchErr := fetchCapacity(u, req.Context.CapacityKey)
	switch {
	case fetchErr != nil:
		req.Context.RPSPerReplica = 0
		req.Context.MonitoringOK = false
		req.Context.CapacityReject = "fetch failed: " + fetchErr.Error()
	case rec == nil:
		// 404：控制台判定无匹配记录。
		req.Context.RPSPerReplica = 0
		req.Context.MonitoringOK = false
		req.Context.CapacityReject = rejectReason
	default:
		if matchErr := rec.Match(req.Context.CapacityKey); matchErr != nil {
			req.Context.RPSPerReplica = 0
			req.Context.MonitoringOK = false
			req.Context.CapacityReject = "key mismatch: " + matchErr.Error()
			break
		}
		if verr := rec.Validate(); verr != nil {
			req.Context.RPSPerReplica = 0
			req.Context.MonitoringOK = false
			req.Context.CapacityReject = "invalid: " + verr.Error()
			break
		}
		if rec.IsExpired(now) {
			req.Context.RPSPerReplica = 0
			req.Context.MonitoringOK = false
			req.Context.CapacityReject = "expired"
			req.Context.CapacityRecordID = rec.RecordID
			break
		}
		if maxAge > 0 && now.Sub(rec.RecordedAt) > maxAge {
			req.Context.RPSPerReplica = 0
			req.Context.MonitoringOK = false
			req.Context.CapacityReject = "stale: exceeds max-age"
			req.Context.CapacityRecordID = rec.RecordID
			break
		}
		// 命中：以记录口径替代人工常量。
		req.Context.RPSPerReplica = rec.RPSPerReplica
		req.Context.CapacityRecordID = rec.RecordID
		req.Context.CapacityReject = ""
	}
	body, err := json.Marshal(req)
	return bytes.NewReader(body), err
}
