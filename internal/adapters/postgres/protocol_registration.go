package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) RegisterProtocolDevice(ctx context.Context, expected model.DeviceAccessProfile, id, name string) (model.ManagedDevice, bool, error) {
	var (
		out     model.ManagedDevice
		created bool
	)
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var profRow deviceAccessProfileRow
		if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).
			Select("body").
			Where("tenant_id = ? AND id = ?", expected.TenantID, expected.ID).
			First(&profRow).Error; err != nil {
			return err
		}
		var current model.DeviceAccessProfile
		if err := json.Unmarshal(profRow.Body, &current); err != nil {
			return err
		}
		var prodRow iotProductRow
		if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).
			Select("body").
			Where("tenant_id = ? AND id = ?", current.TenantID, current.ProductID).
			First(&prodRow).Error; err != nil {
			return err
		}
		var product model.Product
		if err := json.Unmarshal(prodRow.Body, &product); err != nil {
			return err
		}
		d, err := model.ProtocolRegistrationDevice(expected, current, product, id, name, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		if current.EdgeNodeID != "" {
			return model.ErrProtocolRegistration
		}
		body, err := json.Marshal(d)
		if err != nil {
			return err
		}
		res := tx.Exec(`INSERT INTO device_registry(tenant_id,id,product_id,status,access_key,secret_hash,body) VALUES($1,$2,$3,$4,$5,'',$6) ON CONFLICT DO NOTHING`,
			d.TenantID, d.ID, d.ProductID, d.Status, d.AccessKey, body)
		if res.Error != nil {
			return res.Error
		}
		created = res.RowsAffected == 1
		if !created {
			// 无仲裁列的 DO NOTHING 同时吸收主键与 access_key 冲突；并发注册同一设备时两者都可能先被检测到。
			d, err = r.scanManagedDevice(tx.Raw(`SELECT body,secret_hash FROM device_registry WHERE tenant_id=$1 AND id=$2 FOR SHARE`, d.TenantID, d.ID).Row())
			if errors.Is(err, model.ErrNotFound) {
				return fmt.Errorf("%w: access key is already assigned to another device", model.ErrProtocolRegistration)
			}
			if err != nil {
				return err
			}
			if err = model.RegisteredProtocolDevice(d, current); err != nil {
				return err
			}
		}
		out = d
		return nil
	})
	if err != nil {
		return model.ManagedDevice{}, false, err
	}
	return out, created, nil
}
