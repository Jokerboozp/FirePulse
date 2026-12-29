package core

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sort"

	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
)

func (e *Engine) applyComponentAlarms(ctx context.Context, msg model.StandardMessage, components []model.ComponentStatus, suppressNew bool) error {
	if len(components) == 0 {
		return nil
	}
	// A controller reports up to hundreds of components in one message; the
	// device name and cameras are the same for all of them, and pending
	// outbox events are drained once after every component is stored.
	deviceName := e.alarmDeviceName(ctx, msg.TenantID, msg.DeviceID)
	defer e.flushOutbox(ctx)
	var alarmType, level string
	if msg.MessageType == model.AlarmReport {
		alarmType, level = directAlarmMetadata(msg)
	}
	for _, component := range components {
		if len(component.Alarms) == 0 {
			continue
		}
		location := e.alarmLocation(ctx, msg.TenantID, msg.DeviceID, component.ID)
		kinds := make([]string, 0, len(component.Alarms))
		for kind := range component.Alarms {
			kinds = append(kinds, kind)
		}
		sort.Strings(kinds)
		for _, kind := range kinds {
			if suppressNew && component.Alarms[kind] {
				continue
			}
			now := e.Clock.Now().UnixMilli()
			a := model.Alarm{ID: idgen.Prefixed("alarm"), TenantID: msg.TenantID, DeviceID: msg.DeviceID, DeviceName: deviceName,
				RuleID: fmt.Sprintf("%s%s:component:%x", directAlarmRulePrefix, kind, sha256.Sum256([]byte(component.ID))), TriggerID: msg.MessageID,
				ComponentID: component.ID, ComponentName: component.Name, ComponentLocation: component.Location,
				Content:   componentAlarmContent(component),
				AlarmType: kind, AlarmLevel: "HIGH", Status: "ACTIVE", Source: "device", FirstTriggeredAt: now, LastTriggeredAt: now, TriggerCount: 1,
				CityCode: tag(msg, "cityCode", "unknown"), DistrictCode: tag(msg, "districtCode", "unknown"), BuildingID: tag(msg, "buildingId", "unknown"), AreaID: tag(msg, "areaId", ""), DeviceType: tag(msg, "deviceType", msg.ProductID),
				Details: map[string]any{"message": msg, "component": component, "direct": true}}
			if msg.MessageType == model.AlarmReport && alarmType == kind {
				a.AlarmLevel = level
				if len(components) == 1 {
					a.Content = alarmContent(msg, a.Content)
				}
			}
			a.Location = location
			saved, event, err := e.Repo.ApplyComponentAlarm(ctx, a, model.ComponentAlarmState{Timestamp: component.Timestamp, MessageID: msg.MessageID, Active: component.Alarms[kind]})
			if err != nil {
				return err
			}
			if event == "recovered" {
				// TopicAlarmRecovered is committed atomically in the outbox by
				// ApplyComponentAlarm and drained by defer e.flushOutbox(ctx).
				e.publishRealtime(ctx, model.TopicAlarmRecovered, saved.MQTTTopic("recovered"), mustJSON(saved))
			} else if event != "" {
				payload := mustJSON(saved)
				if err = e.Bus.Publish(ctx, model.TopicAlarmRaised, saved.ID, payload); err != nil {
					return err
				}
				e.publishRealtime(ctx, model.TopicAlarmRaised, saved.MQTTTopic(event), payload)
			}
		}
	}
	return nil
}

// componentAlarmContent names the component and where it is installed.
func componentAlarmContent(component model.ComponentStatus) string {
	name := component.Name
	if name == "" {
		name = component.ID
	}
	if component.Location == "" {
		return name
	}
	return name + "（" + component.Location + "）"
}
