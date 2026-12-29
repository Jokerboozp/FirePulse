package postgres

import (
	"context"
	"encoding/json"

	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

// 占位记录仅保存不可变的路由与解析元数据，不重复存储载荷副本，
// 用于在任一存储层归档前拦截冲突写入。
func (r *Repository) ReserveRawMessage(ctx context.Context, v model.RawMessage) (model.RawMessage, bool, error) {
	metadata := v
	metadata.Payload = nil
	body, err := json.Marshal(metadata)
	if err != nil {
		return v, false, err
	}
	res := r.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).
		Create(&rawIngestReservationRow{
			TenantID:    v.TenantID,
			MessageID:   v.MessageID,
			PayloadHash: v.PayloadHash(),
			Metadata:    body,
		})
	if res.Error != nil {
		return v, false, res.Error
	}
	if res.RowsAffected == 1 {
		return v, true, nil
	}
	var existing rawIngestReservationRow
	if err = r.db.WithContext(ctx).
		Select("payload_hash", "metadata").
		Where("tenant_id = ? AND message_id = ?", v.TenantID, v.MessageID).
		First(&existing).Error; err != nil {
		return v, false, err
	}
	if err = json.Unmarshal(existing.Metadata, &metadata); err != nil {
		return v, false, err
	}
	if existing.PayloadHash != v.PayloadHash() || metadata.ProductID != v.ProductID || metadata.DeviceID != v.DeviceID {
		return v, false, model.ErrRawConflict
	}
	metadata.Payload = v.Payload
	return metadata, false, nil
}
