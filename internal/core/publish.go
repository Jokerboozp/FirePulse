package core

import (
	"context"
	"iot-platform/internal/logkey"

	"iot-platform/internal/model"
)

// publishEvent 将事件投递到内部总线与实时通道。
// 持久化状态已经生效，投递失败不会回滚状态，但会记录日志与指标以便观测通知丢失。
func (e *Engine) publishEvent(ctx context.Context, topic, key, realtimeTopic string, payload []byte) {
	if err := e.Bus.Publish(ctx, topic, key, payload); err != nil {
		e.deliveryFailed("bus", topic, err)
	}
	e.publishRealtime(ctx, topic, realtimeTopic, payload)
}

func (e *Engine) publishRealtime(ctx context.Context, topic, realtimeTopic string, payload []byte) {
	if e.Realtime == nil {
		return
	}
	if err := e.Realtime.Publish(ctx, realtimeTopic, payload, 1, false); err != nil {
		e.deliveryFailed("realtime", topic, err)
	}
}

func (e *Engine) deliveryFailed(channel, topic string, err error) {
	if e.Metrics != nil {
		e.Metrics.Inc("event_publish_failed_total")
	}
	if e.Log != nil {
		e.Log.Warn("event delivery failed", "channel", channel, "topic", topic, "error", err)
	}
}

// RecordAudit 写入一条审计日志。由于被审计的操作已经完成，写入失败仅记录错误而不会导致原操作失败。
func (e *Engine) RecordAudit(ctx context.Context, entry model.AuditLog) {
	if entry.ID == "" {
		entry.ID = model.NewAuditID()
	}
	if err := e.Repo.SaveAudit(ctx, entry); err != nil {
		if e.Metrics != nil {
			e.Metrics.Inc("audit_write_failed_total")
		}
		if e.Log != nil {
			e.Log.Error("audit write failed", logkey.Tenant, entry.TenantID, "action", entry.Action, "error", err)
		}
	}
}
