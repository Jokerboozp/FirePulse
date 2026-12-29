package ports

import (
	"context"

	"iot-platform/internal/model"
)

// PointAlarms 表示单个设备或部件维度下的未关闭告警汇总。
type PointAlarms struct {
	Count int
	Top   model.Alarm
}

// AlarmStore 管理告警记录及其事务发件箱事件。
type AlarmStore interface {
	ApplyComponentAlarm(context.Context, model.Alarm, model.ComponentAlarmState) (model.Alarm, string, error)
	UpsertAlarm(context.Context, model.Alarm) (model.Alarm, bool, error)
	// 告警 Upsert、ApplyComponentAlarm 与 UpdateAlarmIfWithOutbox 均将发件箱事件与告警写入原子提交。
	// DrainOutbox 按序发布待发事件，发布成功后立即删除，遇首个失败即停止。
	DrainOutbox(ctx context.Context, limit int, publish func(model.OutboxEvent) error) (int, error)
	GetAlarm(context.Context, string, string) (model.Alarm, error)
	OpenPointAlarms(context.Context, string, []string) ([]PointAlarms, error)
	ListAlarms(context.Context, AlarmFilter) ([]model.Alarm, error)
	CountAlarms(context.Context, AlarmFilter) (int, error)
	HasOpenAlarm(context.Context, string, string) (bool, error)
	UpdateAlarm(context.Context, model.Alarm) error
	// UpdateAlarmIf 仅在存储版本号等于 v.Version 时执行写入。
	UpdateAlarmIf(context.Context, model.Alarm) (bool, error)
	// UpdateAlarmIfWithOutbox 仅在存储版本号等于 v.Version 时写入，并在同一事务中提交发件箱事件。
	UpdateAlarmIfWithOutbox(context.Context, model.Alarm, ...model.OutboxEvent) (bool, error)
}
