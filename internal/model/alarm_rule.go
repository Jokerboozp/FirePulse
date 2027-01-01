package model

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// HigherPriorityThan 遵循 OpenPointAlarms 中的优先级排序规则。
func (a Alarm) HigherPriorityThan(b Alarm) bool {
	levelRank := func(lv string) int {
		switch strings.ToUpper(lv) {
		case "CRITICAL":
			return 4
		case "HIGH":
			return 3
		case "MEDIUM":
			return 2
		case "LOW":
			return 1
		default:
			return 0
		}
	}

	if ra, rb := levelRank(a.AlarmLevel), levelRank(b.AlarmLevel); ra != rb {
		return ra > rb
	}
	if a.LastTriggeredAt != b.LastTriggeredAt {
		return a.LastTriggeredAt > b.LastTriggeredAt
	}
	return a.ID > b.ID
}

// ParseHHMM 将规则、通知和巡检共用的 HH:MM 转为从午夜起算的分钟数。
func ParseHHMM(v string) (int, bool) {
	v = strings.TrimSpace(v)
	if len(v) != 5 || v[2] != ':' {
		return 0, false
	}
	h, err1 := strconv.Atoi(v[:2])
	m, err2 := strconv.Atoi(v[3:])
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, false
	}
	return h*60 + m, true
}

type RuleCondition struct {
	Field    string `json:"field"`
	Operator string `json:"operator"`
	Value    any    `json:"value"`
}

type RuleAction struct {
	Type            string `json:"type"`
	Page            string `json:"page,omitempty"`
	DeviceID        string `json:"deviceId,omitempty"`
	WindowMinutes   int64  `json:"windowMinutes,omitempty"`
	DurationMinutes int64  `json:"durationMinutes,omitempty"`
	DurationSeconds int64  `json:"durationSeconds,omitempty"`
}

type AlarmRule struct {
	ID              string          `json:"id"`
	TenantID        string          `json:"tenantId"`
	ProductID       string          `json:"productId,omitempty"`
	Name            string          `json:"name"`
	Description     string          `json:"description,omitempty"`
	AlarmType       string          `json:"alarmType"`
	Level           string          `json:"level"`
	Conditions      []RuleCondition `json:"conditions"`
	Match           string          `json:"match"`
	DurationSeconds int64           `json:"durationSeconds"`
	CooldownSeconds int64           `json:"cooldownSeconds,omitempty"`
	ActiveStart     string          `json:"activeStart,omitempty"`
	ActiveEnd       string          `json:"activeEnd,omitempty"`
	Recovery        []RuleCondition `json:"recovery,omitempty"`
	Actions         []RuleAction    `json:"actions,omitempty"`
	Expression      string          `json:"expression,omitempty"`
	Enabled         bool            `json:"enabled"`
	Version         int             `json:"version"`
	CreatedAt       int64           `json:"createdAt"`
	UpdatedAt       int64           `json:"updatedAt"`
}

type UIActionEvent struct {
	ID          string     `json:"id"`
	TenantID    string     `json:"tenantId"`
	RuleID      string     `json:"ruleId"`
	AlarmID     string     `json:"alarmId"`
	DeviceID    string     `json:"deviceId"`
	FloorID     string     `json:"floorId,omitempty"`
	PointID     string     `json:"pointId,omitempty"`
	Action      RuleAction `json:"action"`
	TriggeredAt int64      `json:"triggeredAt"`
}

type Alarm struct {
	// Version 为持久化记录的乐观并发版本号。
	Version           int64          `json:"-"`
	ComponentID       string         `json:"componentId,omitempty"`
	ComponentName     string         `json:"componentName,omitempty"`
	ComponentLocation string         `json:"componentLocation,omitempty"`
	ID                string         `json:"alarmId"`
	TenantID          string         `json:"tenantId"`
	RuleID            string         `json:"ruleId"`
	TriggerID         string         `json:"triggerId,omitempty"`
	DeviceID          string         `json:"deviceId"`
	DeviceName        string         `json:"deviceName,omitempty"`
	AlarmType         string         `json:"alarmType"`
	Content           string         `json:"content,omitempty"`
	AlarmLevel        string         `json:"alarmLevel"`
	Status            string         `json:"status"`
	Source            string         `json:"source"`
	CityCode          string         `json:"cityCode"`
	DistrictCode      string         `json:"districtCode"`
	BuildingID        string         `json:"buildingId"`
	DeviceType        string         `json:"deviceType"`
	AreaID            string         `json:"areaId,omitempty"`
	FirstTriggeredAt  int64          `json:"firstTriggeredAt"`
	LastTriggeredAt   int64          `json:"lastTriggeredAt"`
	TriggerCount      int            `json:"triggerCount"`
	RecoveredAt       int64          `json:"recoveredAt,omitempty"`
	AckedAt           int64          `json:"ackedAt,omitempty"`
	ClosedAt          int64          `json:"closedAt,omitempty"`
	Confidence        float64        `json:"confidence,omitempty"`
	MultiSource       bool           `json:"multiSource"`
	Details           map[string]any `json:"details,omitempty"`
	// LastTriggerMessageAt 记录最近触发报文的设备时间，独立于平台受理时间。
	LastTriggerMessageAt int64 `json:"lastTriggerMessageAt,omitempty"`
	// Disposition 记录现场核实结论。
	Disposition *AlarmDisposition `json:"disposition,omitempty"`
	// Location 为触发告警时设备或部件所处的点位位置。
	Location *AlarmLocation `json:"location,omitempty"`
	// Attachments 为处置告警过程中添加的照片和文档附件。
	Attachments []AlarmAttachment `json:"attachments,omitempty"`
}

// 告警核实结论常量。
const (
	DispositionRealFire    = "REAL_FIRE"
	DispositionFalseAlarm  = "FALSE_ALARM"
	DispositionTest        = "TEST"
	DispositionMaintenance = "MAINTENANCE"
	DispositionFault       = "FAULT"
)

// AlarmDisposition 表示现场核实告警后的结论记录。
type AlarmDisposition struct {
	Result            string `json:"result"`
	RootCauseCategory string `json:"rootCauseCategory,omitempty"`
	RootCauseDetail   string `json:"rootCauseDetail,omitempty"`
	Notes             string `json:"notes,omitempty"`
	Handler           string `json:"handler"`
	ArrivedAt         int64  `json:"arrivedAt,omitempty"`
	DispatchID        string `json:"dispatchId,omitempty"`
	VerifiedAt        int64  `json:"verifiedAt"`
	// 核实当下由平台复制保存的 AI 研判快照，用于对比 AI 研判质量与现场核实结果。
	AITopCategory     string `json:"aiTopCategory,omitempty"`
	AIFalsePrediction string `json:"aiFalsePrediction,omitempty"`
	AIAnalysisAt      int64  `json:"aiAnalysisAt,omitempty"`
	AIRiskLevel       string `json:"aiRiskLevel,omitempty"`
	AIPromptVersion   string `json:"aiPromptVersion,omitempty"`
}

// ValidDispositionResult 判断给定的核实结论是否为合法枚举值。
func ValidDispositionResult(v string) bool {
	switch v {
	case DispositionRealFire, DispositionFalseAlarm, DispositionTest, DispositionMaintenance, DispositionFault:
		return true
	}
	return false
}

var fireAlarmTypes = map[string]bool{"FIRE": true, "FIRE_RISK": true, "SMOKE_DETECTED": true, "FLAME_DETECTED": true, "ELECTRICAL_FIRE": true, "MANUAL_ALARM": true, "GAS_LEAK": true}

// RequiresVerification 判断告警在关闭前是否必须填写核实结论（紧急级别及火警类告警）。
func (a Alarm) RequiresVerification() bool {
	return strings.EqualFold(a.AlarmLevel, "CRITICAL") || fireAlarmTypes[strings.ToUpper(a.AlarmType)]
}

// ErrDispositionRequired 拒绝在未核实的情况下关闭火警或紧急告警。
var ErrDispositionRequired error = Invalid("火警及紧急告警须先填写核实结论再关闭")

func (a Alarm) MQTTTopic(eventType string) string {
	clean := func(v string) string {
		v = strings.Trim(strings.ReplaceAll(v, "/", "_"), " ")
		if v == "" {
			return "unknown"
		}
		return v
	}
	return fmt.Sprintf("/iot/alarm/%s/%s/%s/%s/%s/%s", clean(eventType), clean(a.CityCode), clean(a.DistrictCode), clean(a.BuildingID), clean(a.DeviceType), clean(a.DeviceID))
}

// OutboxEvent 是与产生它的状态变更在同一事务中提交的总线事件，随后由引擎中继发布。
type OutboxEvent struct {
	Seq     int64
	Topic   string
	Key     string
	Payload []byte
}

func sanitizeJSONValue(v any) any {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return x
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil
		}
		return x
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, item := range x {
			out[k] = sanitizeJSONValue(item)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = sanitizeJSONValue(item)
		}
		return out
	default:
		if _, err := json.Marshal(v); err != nil {
			return nil
		}
		return v
	}
}

func marshalAlarmEventPayload(alarm Alarm) []byte {
	if payload, err := json.Marshal(alarm); err == nil {
		return payload
	}
	if math.IsNaN(alarm.Confidence) || math.IsInf(alarm.Confidence, 0) {
		alarm.Confidence = 0
	}
	if alarm.Location != nil {
		loc := *alarm.Location
		if loc.X != nil && (math.IsNaN(*loc.X) || math.IsInf(*loc.X, 0)) {
			loc.X = nil
		}
		if loc.Y != nil && (math.IsNaN(*loc.Y) || math.IsInf(*loc.Y, 0)) {
			loc.Y = nil
		}
		alarm.Location = &loc
	}
	if alarm.Details != nil {
		if cleaned, ok := sanitizeJSONValue(alarm.Details).(map[string]any); ok {
			alarm.Details = cleaned
		} else {
			alarm.Details = nil
		}
	}
	if payload, err := json.Marshal(alarm); err == nil {
		return payload
	}
	alarm.Details = nil
	payload, _ := json.Marshal(alarm)
	return payload
}

// TriggerMessageTime 兼容升级前仅在告警详情中保存的消息时间。
func (a Alarm) TriggerMessageTime() int64 {
	if a.LastTriggerMessageAt > 0 {
		return a.LastTriggerMessageAt
	}
	switch m := a.Details["message"].(type) {
	case StandardMessage:
		return m.Timestamp
	case map[string]any:
		if ts, ok := m["timestamp"].(float64); ok {
			return int64(ts)
		}
	}
	return 0
}

// AlarmReportEvent 为单次已受理上报生成事件快照：保留本次上报的详情与时间，并合并已持久化告警的标识与累计触发次数。
func AlarmReportEvent(saved, report Alarm) OutboxEvent {
	report.ID = saved.ID
	report.FirstTriggeredAt = saved.FirstTriggeredAt
	report.TriggerCount = saved.TriggerCount
	report.Status = saved.Status
	return OutboxEvent{Topic: TopicAlarmReported, Key: saved.ID, Payload: marshalAlarmEventPayload(report)}
}

// AlarmRecoveredEvent 为已流转至 RECOVERED 状态的告警生成事件快照，用于通过事务发件箱投递到 TopicAlarmRecovered。
func AlarmRecoveredEvent(alarm Alarm) OutboxEvent {
	return OutboxEvent{Topic: TopicAlarmRecovered, Key: alarm.ID, Payload: marshalAlarmEventPayload(alarm)}
}
