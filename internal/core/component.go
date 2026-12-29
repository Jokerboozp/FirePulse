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
	// 控制器单条报文可能携带数百个部件；它们的设备名与联动摄像头相同，
	// 且在全部部件落库后只需统一排空一次发件箱事件。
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
				// TopicAlarmRecovered 已由 ApplyComponentAlarm 原子写入发件箱，
				// 并通过 defer e.flushOutbox(ctx) 统一排空投递。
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

// componentAlarmContent 拼接部件名称及其安装位置。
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
