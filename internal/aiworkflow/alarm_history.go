package aiworkflow

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"

	"iot-platform/internal/model"
)

// defaultAlarmHistoryProperties 用于尚未在物模型中声明数值属性的产品。
var defaultAlarmHistoryProperties = []string{"temperature", "smoke", "water_pressure", "voltage", "current", "gas"}

const (
	alarmHistoryLimit       = 1000
	alarmHistoryRecentLimit = 30
	alarmHistoryRecentMs    = 10 * 60 * 1000
	alarmHistoryHourMs      = 60 * 60 * 1000
	alarmHistoryDayMs       = 24 * 60 * 60 * 1000
	// alarmHistoryMaxProperties 限制单条告警最多读取的历史属性数量。
	alarmHistoryMaxProperties = 12
)

// alarmHistoryProperties 挑选告警研判需要读取的属性：优先取产品物模型中的数值属性，
// 按“触发规则引用属性 → 带告警阈值属性 → 其他属性”排序；无物模型时回退到默认监测属性。
func alarmHistoryProperties(product *model.Product, ruleFields []string) []model.ThingField {
	if product == nil || product.ThingModel == nil {
		out := make([]model.ThingField, 0, len(defaultAlarmHistoryProperties))
		for _, name := range defaultAlarmHistoryProperties {
			out = append(out, model.ThingField{Identifier: name})
		}
		return out
	}
	named := map[string]bool{}
	for _, field := range ruleFields {
		named[strings.TrimPrefix(field, "properties.")] = true
	}
	out := []model.ThingField{}
	for _, field := range product.ThingModel.Properties {
		if field.Numeric() || field.DataType == "boolean" && named[field.Identifier] {
			out = append(out, field)
		}
	}
	rank := func(f model.ThingField) int {
		switch {
		case named[f.Identifier]:
			return 0
		case f.AlarmHigh != nil || f.AlarmLow != nil:
			return 1
		}
		return 2
	}
	sort.SliceStable(out, func(i, j int) bool { return rank(out[i]) < rank(out[j]) })
	if len(out) > alarmHistoryMaxProperties {
		out = out[:alarmHistoryMaxProperties]
	}
	if len(out) == 0 {
		return alarmHistoryProperties(nil, nil)
	}
	return out
}

// alarmPropertyHistory 对每个属性仅查询一次最近 24 小时历史并浓缩为最新值、近期点位
// 及分时段统计，同时附带物模型单位、有效量程与告警阈值。这样每个属性只发一次查询，
// 且可将提示词控制在模型上下文预算内，避免重复拉取重叠时间窗口。
func (e *Service) alarmPropertyHistory(ctx context.Context, alarm model.Alarm, product *model.Product, ruleFields []string) []map[string]any {
	end := alarm.LastTriggeredAt
	fields := alarmHistoryProperties(product, ruleFields)
	if len(fields) == 0 {
		return []map[string]any{}
	}
	results := make([]map[string]any, len(fields))
	sem := make(chan struct{}, min(4, len(fields)))
	var wg sync.WaitGroup
	for i, field := range fields {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, f model.ThingField) {
			defer wg.Done()
			defer func() { <-sem }()
			items, err := e.engine.Repo.PropertyHistory(ctx, alarm.TenantID, alarm.DeviceID, f.Identifier, end-alarmHistoryDayMs, end, alarmHistoryLimit)
			if err != nil || len(items) == 0 {
				return
			}
			if summary := summarizePropertyHistory(f.Identifier, items, end); summary != nil {
				for key, value := range thingFieldSemantics(f) {
					summary[key] = value
				}
				results[idx] = summary
			}
		}(i, field)
	}
	wg.Wait()
	out := make([]map[string]any, 0, len(fields))
	for _, summary := range results {
		if summary != nil {
			out = append(out, summary)
		}
	}
	return out
}

// thingFieldSemantics 提取单个属性的物模型语义信息。
func thingFieldSemantics(field model.ThingField) map[string]any {
	out := map[string]any{}
	if field.Name != "" {
		out["name"] = field.Name
	}
	if field.Unit != "" {
		out["unit"] = field.Unit
	}
	for key, value := range map[string]*float64{"min": field.Min, "max": field.Max, "alarmLow": field.AlarmLow, "alarmHigh": field.AlarmHigh} {
		if value != nil {
			out[key] = *value
		}
	}
	return out
}

type historyPoint struct {
	ts    int64
	value any
}

func summarizePropertyHistory(property string, items []map[string]any, end int64) map[string]any {
	points := make([]historyPoint, 0, len(items))
	for _, item := range items {
		ts, ok := historyMillis(item["timestamp"])
		if !ok {
			continue
		}
		points = append(points, historyPoint{ts: ts, value: item["value"]})
	}
	if len(points) == 0 {
		return nil
	}
	sort.Slice(points, func(i, j int) bool { return points[i].ts < points[j].ts })
	recent := []map[string]any{}
	for _, point := range points {
		if point.ts >= end-alarmHistoryRecentMs {
			recent = append(recent, map[string]any{"timestamp": point.ts, "value": point.value})
		}
	}
	if len(recent) > alarmHistoryRecentLimit {
		recent = recent[len(recent)-alarmHistoryRecentLimit:]
	}
	latest := points[len(points)-1]
	summary := map[string]any{
		"contextType": "propertyHistory",
		"property":    property,
		"latest":      map[string]any{"timestamp": latest.ts, "value": latest.value},
		"recent10m":   recent,
		"stats1h":     historyStats(points, end-alarmHistoryHourMs),
		"stats24h":    historyStats(points, end-alarmHistoryDayMs),
	}
	if len(points) >= alarmHistoryLimit {
		summary["truncated"] = fmt.Sprintf("24 小时内数据超过 %d 条，仅统计最近 %d 条", alarmHistoryLimit, alarmHistoryLimit)
	}
	return summary
}

// historyStats 汇总 since 之后的数据点：数值型计算最小/最大/均值，其余类型（如烟感布尔值）统计各值出现次数。
func historyStats(points []historyPoint, since int64) map[string]any {
	count := 0
	numeric := 0
	minimum, maximum, sum := math.Inf(1), math.Inf(-1), 0.0
	counts := map[string]int{}
	for _, point := range points {
		if point.ts < since {
			continue
		}
		count++
		if number, ok := toFloat(point.value); ok {
			numeric++
			minimum, maximum, sum = math.Min(minimum, number), math.Max(maximum, number), sum+number
			continue
		}
		if len(counts) < 16 {
			counts[fmt.Sprint(point.value)]++
		}
	}
	stats := map[string]any{"count": count}
	if numeric > 0 {
		stats["min"], stats["max"] = minimum, maximum
		stats["mean"] = math.Round(sum/float64(numeric)*1000) / 1000
	}
	if len(counts) > 0 {
		stats["valueCounts"] = counts
	}
	return stats
}

func historyMillis(value any) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case float64:
		return int64(v), true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		return n, err == nil
	}
	return 0, false
}
