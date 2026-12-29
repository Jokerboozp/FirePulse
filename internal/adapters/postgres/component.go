package postgres

import (
	"context"
	"encoding/json"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) ApplyComponentAlarm(ctx context.Context, candidate model.Alarm, state model.ComponentAlarmState) (model.Alarm, string, error) {
	var (
		outAlarm model.Alarm
		outEvent string
	)
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&componentAlarmStateRow{
			TenantID: candidate.TenantID,
			DeviceID: candidate.DeviceID,
			RuleID:   candidate.RuleID,
			Body:     json.RawMessage(`{}`),
		}).Error; err != nil {
			return err
		}
		var stateRow componentAlarmStateRow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("body").
			Where("tenant_id = ? AND device_id = ? AND rule_id = ?", candidate.TenantID, candidate.DeviceID, candidate.RuleID).
			First(&stateRow).Error; err != nil {
			return err
		}
		var previous model.ComponentAlarmState
		if err := json.Unmarshal(stateRow.Body, &previous); err != nil {
			return err
		}
		var old model.Alarm
		if previous.AlarmID != "" {
			var alarmRow alarmRecordRow
			err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
				Select("body").
				Where("tenant_id = ? AND id = ?", candidate.TenantID, previous.AlarmID).
				First(&alarmRow).Error
			if isNoRows(err) {
				previous.AlarmID = ""
			} else if err != nil {
				return err
			} else if err = json.Unmarshal(alarmRow.Body, &old); err != nil {
				return err
			}
		}
		if state.MessageID == previous.MessageID && state.Timestamp == previous.Timestamp {
			outAlarm, outEvent = old, previous.Event
			return nil
		}
		if !state.Supersedes(previous) {
			outAlarm, outEvent = old, ""
			return nil
		}
		alarm, event := model.TransitionComponentAlarm(candidate, old, state)
		if alarm.ID != "" {
			b, err := json.Marshal(alarm)
			if err != nil {
				return err
			}
			if err = tx.Exec(`INSERT INTO alarm_record(tenant_id,id,rule_id,device_id,status,level,source,last_triggered_at,body) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(tenant_id,id) DO UPDATE SET status=excluded.status,last_triggered_at=excluded.last_triggered_at,body=excluded.body,version=alarm_record.version+1`,
				alarm.TenantID, alarm.ID, alarm.RuleID, alarm.DeviceID, alarm.Status, alarm.AlarmLevel, alarm.Source, alarm.LastTriggeredAt, b,
			).Error; err != nil {
				return err
			}
			if state.Active {
				if err = insertOutbox(ctx, tx, model.AlarmReportEvent(alarm, candidate)); err != nil {
					return err
				}
			} else if event == "recovered" {
				if err = insertOutbox(ctx, tx, model.AlarmRecoveredEvent(alarm)); err != nil {
					return err
				}
			}
		}
		state.AlarmID = alarm.ID
		state.Event = event
		b, _ := json.Marshal(state)
		if err := tx.Model(&componentAlarmStateRow{}).
			Where("tenant_id = ? AND device_id = ? AND rule_id = ?", candidate.TenantID, candidate.DeviceID, candidate.RuleID).
			Update("body", json.RawMessage(b)).Error; err != nil {
			return err
		}
		outAlarm, outEvent = alarm, event
		return nil
	})
	if err != nil {
		return candidate, "", err
	}
	return outAlarm, outEvent, nil
}
