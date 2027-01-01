package core

import (
	"context"
	"fmt"
	"iot-platform/internal/model"
)

// IngestMQTT 回执只确认已完成的阶段，独立于发布端 broker 的 PUBACK。
// 若发布回执失败，持久化收件箱会以相同的 raw ID 重试该操作；IngestRaw 具备幂等性。
func (e *Engine) IngestMQTT(ctx context.Context, raw model.RawMessage) error {
	index, _, err := e.IngestRaw(ctx, raw)
	if err != nil {
		return err
	}
	clientID, _ := raw.Metadata["clientMessageId"].(string)
	if clientID == "" {
		clientID = raw.MessageID
	}
	receipt := map[string]any{"id": clientID, "rawMessageId": index.MessageID, "payloadHash": index.PayloadHash, "status": "queued"}
	metric := "mqtt_queue_receipt_total"
	if index.ArchivedAt > 0 {
		receipt["status"] = "archived"
		receipt["archivedAt"] = index.ArchivedAt
		metric = "mqtt_archive_receipt_total"
	}
	if err = e.Realtime.Publish(ctx, fmt.Sprintf("/iot/down/%s/%s/%s/receipt", raw.TenantID, raw.ProductID, raw.DeviceID), mustJSON(receipt), 1, false); err != nil {
		return err
	}
	if e.Metrics != nil {
		e.Metrics.Inc(metric)
	}
	return nil
}
