package einoruntime

import (
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"iot-platform/internal/model"
)

type chartPoint struct {
	ts  int64
	val float64
}

func buildPropertyHistoryChartAndEvidence(args, result string) (map[string]any, string) {
	var in struct {
		DeviceID     string `json:"deviceId"`
		PropertyCode string `json:"propertyCode"`
	}
	_ = json.Unmarshal([]byte(args), &in)
	var rows []struct {
		Timestamp int64 `json:"timestamp"`
		Value     any   `json:"value"`
	}
	if err := json.Unmarshal([]byte(result), &rows); err != nil || len(rows) < 2 {
		return nil, ""
	}
	pts := make([]chartPoint, 0, len(rows))
	for _, row := range rows {
		if row.Timestamp <= 0 {
			continue
		}
		v, ok := toNumericValue(row.Value)
		if !ok {
			continue
		}
		pts = append(pts, chartPoint{ts: row.Timestamp, val: v})
	}
	if len(pts) < 2 {
		return nil, ""
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].ts < pts[j].ts })
	minIdx, maxIdx := 0, 0
	for i := 1; i < len(pts); i++ {
		if pts[i].val < pts[minIdx].val {
			minIdx = i
		}
		if pts[i].val > pts[maxIdx].val {
			maxIdx = i
		}
	}
	sampled := downsampleChartPoints(pts, 80, minIdx, maxIdx)
	wire := make([][2]any, len(sampled))
	for i, p := range sampled {
		wire[i] = [2]any{p.ts, math.Round(p.val*1000) / 1000}
	}
	minVal := math.Round(pts[minIdx].val*1000) / 1000
	maxVal := math.Round(pts[maxIdx].val*1000) / 1000
	firstVal := math.Round(pts[0].val*1000) / 1000
	latestVal := math.Round(pts[len(pts)-1].val*1000) / 1000
	chart := map[string]any{
		"deviceId": in.DeviceID,
		"property": in.PropertyCode,
		"count":    len(pts),
		"min":      minVal,
		"max":      maxVal,
		"first":    firstVal,
		"latest":   latestVal,
		"points":   wire,
	}

	// Build compact, chronologically ordered evidence in model.ReportZone (CST)
	// so both ops-assistant and trend_expert read timestamps matching the UI chart.
	formatTS := func(ms int64) string {
		return time.UnixMilli(ms).In(model.ReportZone).Format("2006-01-02 15:04:05")
	}
	evPoints := downsampleChartPoints(pts, 40, minIdx, maxIdx)
	evSamples := make([][2]any, len(evPoints))
	for i, p := range evPoints {
		evSamples[i] = [2]any{formatTS(p.ts), math.Round(p.val*1000) / 1000}
	}
	evJSON, _ := json.Marshal(map[string]any{
		"deviceId":  in.DeviceID,
		"property":  in.PropertyCode,
		"count":     len(pts),
		"startTime": formatTS(pts[0].ts),
		"endTime":   formatTS(pts[len(pts)-1].ts),
		"first":     firstVal,
		"latest":    latestVal,
		"delta":     math.Round((latestVal-firstVal)*1000) / 1000,
		"min":       minVal,
		"minTime":   formatTS(pts[minIdx].ts),
		"max":       maxVal,
		"maxTime":   formatTS(pts[maxIdx].ts),
		"samples":   evSamples,
	})
	return chart, string(evJSON)
}

func downsampleChartPoints(pts []chartPoint, maxPoints, minIdx, maxIdx int) []chartPoint {
	if len(pts) <= maxPoints {
		return pts
	}
	keep := map[int]bool{0: true, len(pts) - 1: true, minIdx: true, maxIdx: true}
	step := float64(len(pts)-1) / float64(maxPoints-1)
	for i := 1; i < maxPoints-1; i++ {
		idx := int(math.Round(float64(i) * step))
		if idx >= 0 && idx < len(pts) {
			keep[idx] = true
		}
	}
	indices := make([]int, 0, len(keep))
	for idx := range keep {
		indices = append(indices, idx)
	}
	sort.Ints(indices)
	out := make([]chartPoint, 0, len(indices))
	for _, idx := range indices {
		out = append(out, pts[idx])
	}
	return out
}

func toNumericValue(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, !math.IsNaN(n) && !math.IsInf(n, 0)
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}
