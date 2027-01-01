package core

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

const directAlarmRulePrefix = "device-report:"

func (e *Engine) raiseDirectAlarm(ctx context.Context, msg model.StandardMessage) error {
	now := e.Clock.Now().UnixMilli()
	alarmType, level := directAlarmMetadata(msg)
	a := model.Alarm{
		ID: idgen.Prefixed("alarm"), TenantID: msg.TenantID, RuleID: directAlarmRulePrefix + alarmType, TriggerID: msg.MessageID, LastTriggerMessageAt: msg.Timestamp,
		DeviceID: msg.DeviceID, DeviceName: e.alarmDeviceName(ctx, msg.TenantID, msg.DeviceID), AlarmType: alarmType, AlarmLevel: level, Status: "ACTIVE", Source: "device",
		CityCode: tag(msg, "cityCode", "unknown"), DistrictCode: tag(msg, "districtCode", "unknown"),
		BuildingID: tag(msg, "buildingId", "unknown"), DeviceType: tag(msg, "deviceType", msg.ProductID),
		AreaID: tag(msg, "areaId", ""), FirstTriggeredAt: now, LastTriggeredAt: now, TriggerCount: 1,
		Content: alarmContent(msg), Details: map[string]any{"message": msg, "direct": true},
	}
	a.Location = e.alarmLocation(ctx, msg.TenantID, msg.DeviceID, "")
	saved, created, err := e.Repo.UpsertAlarm(ctx, a)
	if err != nil {
		return err
	}
	if created {
		e.publishNewAlarm(ctx, saved)
	}
	if e.SubmitRaw != nil {
		e.wakeOutbox()
	} else {
		e.flushOutbox(ctx)
	}
	return nil
}

func firstMessageValue(msg model.StandardMessage, keys ...string) any {
	for _, key := range keys {
		if value, ok := messageValue(msg, key); ok {
			return value
		}
	}
	return nil
}

func messageValue(msg model.StandardMessage, key string) (any, bool) {
	for _, source := range directMessageSources(msg) {
		if value, ok := source[key]; ok {
			return value, true
		}
	}
	return nil, false
}

func directMessageSources(msg model.StandardMessage) []map[string]any {
	sources := []map[string]any{msg.Properties, msg.Event, msg.Raw}
	if payload := messageMap(msg.Raw["payload"]); payload != nil {
		sources = append(sources, payload)
		if alarm := messageMap(payload["alarm"]); alarm != nil {
			sources = append(sources, alarm)
		}
	}
	if alarm := messageMap(msg.Event["alarm"]); alarm != nil {
		sources = append(sources, alarm)
	}
	return sources
}

func messageMap(value any) map[string]any {
	switch item := value.(type) {
	case map[string]any:
		return item
	case json.RawMessage:
		var out map[string]any
		if json.Unmarshal(item, &out) == nil {
			return out
		}
	case []byte:
		var out map[string]any
		if json.Unmarshal(item, &out) == nil {
			return out
		}
	case string:
		var out map[string]any
		if json.Unmarshal([]byte(item), &out) == nil {
			return out
		}
	}
	return nil
}

func messageFlag(msg model.StandardMessage, key string) bool {
	value, ok := messageValue(msg, key)
	return ok && truthy(value)
}

func truthy(value any) bool {
	switch item := value.(type) {
	case bool:
		return item
	case float64:
		return item != 0
	case float32:
		return item != 0
	case int:
		return item != 0
	case int64:
		return item != 0
	case uint:
		return item != 0
	case uint64:
		return item != 0
	case string:
		return strings.EqualFold(strings.TrimSpace(item), "true") || strings.TrimSpace(item) == "1" || strings.EqualFold(strings.TrimSpace(item), "yes") || strings.EqualFold(strings.TrimSpace(item), "on")
	default:
		return false
	}
}

func normalizeAlarmToken(value any) string {
	if value == nil {
		return ""
	}
	text := strings.ToUpper(strings.TrimSpace(fmt.Sprint(value)))
	if text == "" || text == "<NIL>" || text == "TRUE" || text == "FALSE" {
		return ""
	}
	text = strings.NewReplacer(" ", "_", "-", "_").Replace(text)
	var out strings.Builder
	for _, r := range text {
		if r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '.' {
			out.WriteRune(r)
		}
	}
	normalized := strings.Trim(out.String(), "_.")
	if runes := []rune(normalized); len(runes) > 64 {
		normalized = string(runes[:64])
	}
	return normalized
}

// maxAlarmContent 限制从设备上报中复制的告警描述最大长度。
const maxAlarmContent = 500

// alarmContent 提取设备随告警上报的描述文本；若上报中未提供，则回退使用
// 第一个非空兜底值（例如规则描述或规则名称）。
func alarmContent(msg model.StandardMessage, fallbacks ...string) string {
	for _, key := range []string{"content", "alarmContent", "alarm_content", "description", "alarmDesc", "alarm_desc"} {
		value, ok := messageValue(msg, key)
		if !ok {
			continue
		}
		if text, ok := value.(string); ok && strings.TrimSpace(text) != "" {
			return model.TruncateRunes(strings.TrimSpace(text), maxAlarmContent)
		}
	}
	for _, text := range fallbacks {
		if text = strings.TrimSpace(text); text != "" {
			return model.TruncateRunes(text, maxAlarmContent)
		}
	}
	return ""
}

func directAlarmMetadata(msg model.StandardMessage) (string, string) {
	alarmType := normalizeAlarmToken(firstMessageValue(msg, "alarmType", "alarm_type"))
	if alarmType == "" {
		switch {
		case messageFlag(msg, "fireAlarm"):
			alarmType = "FIRE"
		case messageFlag(msg, "smoke") || messageFlag(msg, "smokeDetected"):
			alarmType = "SMOKE_DETECTED"
		case messageFlag(msg, "fault") || messageFlag(msg, "powerFault") || messageFlag(msg, "sensorFault"):
			alarmType = "DEVICE_FAULT"
		case messageFlag(msg, "offline"):
			alarmType = "DEVICE_OFFLINE"
		default:
			alarmType = "MANUAL_ALARM"
		}
	}
	level := normalizeAlarmToken(firstMessageValue(msg, "alarmLevel", "alarm_level", "level"))
	switch level {
	case "CRITICAL", "HIGH", "MEDIUM", "LOW", "INFO":
	default:
		level = "HIGH"
	}
	return alarmType, level
}

// 正常标志仅清除其所属类别；缺失标志不构成恢复证据。
var directRecoveryFlags = []struct {
	alarmType string
	keys      []string
}{
	{"FIRE", []string{"fireAlarm"}},
	{"SMOKE_DETECTED", []string{"smoke", "smokeDetected"}},
	{"DEVICE_FAULT", []string{"fault", "powerFault", "openCircuit", "shortCircuit", "removed", "sensorFault", "upgradeFault"}},
	{"DEVICE_OFFLINE", []string{"offline"}},
	{"MANUAL_ALARM", []string{"alarm"}},
}

// 未知值和缺失值均不能作为恢复证据。仅接受协议明确表达的否定值。
func explicitlyCleared(value any) bool {
	switch v := value.(type) {
	case bool:
		return !v
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "false", "0", "no", "off":
			return true
		}
	case float64, float32, int, int64, uint, uint64:
		return !truthy(v)
	}
	return false
}

func recoveryFlagsCleared(msg model.StandardMessage, keys []string) bool {
	found := false
	for _, key := range keys {
		if value, ok := messageValue(msg, key); ok {
			if !explicitlyCleared(value) {
				return false
			}
			found = true
		}
	}
	return found
}

func clearedDirectAlarmTypes(msg model.StandardMessage) []string {
	if msg.MessageType != model.PropertyReport && msg.MessageType != model.StateChange {
		return nil
	}
	// 旧版协议仅上报聚合对象，不含可靠的部件标识。
	if _, legacy := msg.Event["objects"]; legacy && msg.Event["type"] == "COMPONENT_STATUS" {
		return nil
	}
	var types []string
	for _, rule := range directRecoveryFlags {
		if recoveryFlagsCleared(msg, rule.keys) {
			types = append(types, rule.alarmType)
		}
	}
	return types
}

func (e *Engine) recoverDirectAlarms(ctx context.Context, msg model.StandardMessage) error {
	clearedTypes := clearedDirectAlarmTypes(msg)
	if len(clearedTypes) == 0 {
		return nil
	}
	return e.recoverOpenAlarms(ctx, ports.AlarmFilter{
		TenantID:         msg.TenantID,
		DeviceID:         msg.DeviceID,
		RuleIDPrefix:     directAlarmRulePrefix,
		ExcludeComponent: true,
		AlarmTypes:       clearedTypes,
	}, func(listed model.Alarm) bool {
		return !strings.Contains(listed.RuleID, ":external:") && msg.Timestamp >= listed.TriggerMessageTime()
	})
}
