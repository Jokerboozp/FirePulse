package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// ComponentStatus 表示部件的局部状态观测：未提及的部件或告警类型保持原状态；ID 在父设备内保持稳定。
type ComponentStatus struct {
	ID        string          `json:"id"`
	Name      string          `json:"name,omitempty"`
	Location  string          `json:"location,omitempty"`
	Timestamp int64           `json:"timestamp"`
	Alarms    map[string]bool `json:"alarms"`
}

var componentAlarmType = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

func MessageComponents(msg StandardMessage) ([]ComponentStatus, error) {
	value, exists := msg.Event["components"]
	if !exists {
		return nil, nil
	}
	if msg.MessageType != AlarmReport && msg.MessageType != StateChange && msg.MessageType != EventReport {
		return nil, errors.New("component status requires alarm, state or event message")
	}
	b, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var components []ComponentStatus
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err = d.Decode(&components); err != nil {
		return nil, fmt.Errorf("invalid components: %w", err)
	}
	if len(components) == 0 || len(components) > 256 {
		return nil, errors.New("components must contain 1..256 objects")
	}
	var raw []struct {
		Alarms map[string]json.RawMessage `json:"alarms"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for i := range components {
		c := &components[i]
		if strings.TrimSpace(c.ID) != c.ID || c.ID == "" || len(c.ID) > 128 || strings.ContainsAny(c.ID, "\x00\r\n") || seen[c.ID] || len(c.Name) > 256 || len(c.Location) > 512 {
			return nil, errors.New("component identity is invalid or duplicated")
		}
		seen[c.ID] = true
		if c.Timestamp == 0 {
			c.Timestamp = msg.Timestamp
		}
		if c.Timestamp <= 0 || c.Timestamp > 253402300799999 || (msg.Timestamp > 0 && c.Timestamp > msg.Timestamp+300000) {
			return nil, errors.New("invalid component timestamp")
		}
		if len(c.Alarms) == 0 || len(c.Alarms) > 32 {
			return nil, errors.New("component alarms must contain 1..32 explicit boolean states")
		}
		// encoding/json 会把 null 解码为 bool 类型的 false，此处拒绝该歧义输入。
		for kind := range c.Alarms {
			if !componentAlarmType.MatchString(kind) || string(raw[i].Alarms[kind]) == "null" {
				return nil, errors.New("invalid component alarm type or boolean")
			}
		}
	}
	return components, nil
}

// 水位线与告警状态迁移必须原子提交。AlarmID 指向最近一次告警生命周期（含已恢复/已关闭记录），并非设备 ID。
type ComponentAlarmState struct {
	Timestamp int64  `json:"timestamp"`
	MessageID string `json:"messageId"`
	Active    bool   `json:"active"`
	AlarmID   string `json:"alarmId"`
	Event     string `json:"event,omitempty"`
}

func (next ComponentAlarmState) Supersedes(old ComponentAlarmState) bool {
	if next.Timestamp < old.Timestamp || (next.MessageID == old.MessageID && old.MessageID != "") {
		return false
	}
	// 秒级精度的消防设备时钟可能冲突：同时间戳的正常状态不得清除已触发告警，仅更晚的显式正常状态可恢复。
	return next.Timestamp != old.Timestamp || (!old.Active && next.Active)
}

// TransitionComponentAlarm 由持久化仓储与内存仓储共同复用，计算部件告警状态迁移。
func TransitionComponentAlarm(candidate, old Alarm, state ComponentAlarmState) (Alarm, string) {
	active := old.Status == "ACTIVE" || old.Status == "ACKED"
	if state.Active {
		if active {
			old.LastTriggeredAt = candidate.LastTriggeredAt
			old.TriggerCount++
			old.TriggerID = candidate.TriggerID
			old.Details = candidate.Details
			if candidate.ComponentName != "" {
				old.ComponentName = candidate.ComponentName
			}
			if candidate.ComponentLocation != "" {
				old.ComponentLocation = candidate.ComponentLocation
			}
			return old, ""
		}
		return candidate, "raised"
	}
	if active {
		old.Status = "RECOVERED"
		old.RecoveredAt = candidate.LastTriggeredAt
		return old, "recovered"
	}
	return old, ""
}
