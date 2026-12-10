package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"traininfer.io/operator/internal/tidal"
)

func metricsFresh(samples []tidal.LoadSample, now time.Time, maxAge time.Duration) bool {
	if len(samples) == 0 || now.Sub(samples[len(samples)-1].At) > maxAge {
		return false
	}
	for index, sample := range samples {
		if sample.At.IsZero() || sample.At.After(now) || sample.EquivRPS < 0 ||
			sample.TTFTP99MS < 0 || sample.QueueDepth < 0 || sample.InFlight < 0 ||
			sample.RejectionRate < 0 || sample.RejectionRate > 1 {
			return false
		}
		if index > 0 {
			// nolint:gosec // index > 0 保证 index-1 >= 0，无越界风险
			gap := sample.At.Sub(samples[index-1].At)
			if gap <= 0 || gap > maxAge {
				return false
			}
		}
	}
	return true
}

func collectLoad(url string) ([]tidal.LoadSample, error) {
	client := http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metrics server returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<18+1))
	if err != nil {
		return nil, err
	}
	if len(body) > 1<<18 {
		return nil, errors.New("metrics response exceeds 256 KiB")
	}
	var data struct{ Window []tidal.LoadSample }
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, err
	}
	return data.Window, nil
}

func withLiveMetrics(input io.Reader, url string, maxAge time.Duration) (io.Reader, error) {
	req, err := readRequest(input)
	if err != nil {
		return nil, err
	}
	window, fetchErr := collectLoad(url)
	req.Context.Now = time.Now().UTC()
	req.Context.Window = nil
	req.Context.MonitoringOK = fetchErr == nil && metricsFresh(window, req.Context.Now, maxAge)
	if req.Context.MonitoringOK {
		req.Context.Window = window
	}
	body, err := json.Marshal(req)
	return bytes.NewReader(body), err
}
