package postgres

import (
	"context"
	"encoding/json"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) saveGuardedAccessProfile(ctx context.Context, v model.DeviceAccessProfile, body []byte) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`SELECT pg_advisory_xact_lock(728194601)`).Error; err != nil {
			return err
		}
		var exists int
		if err := tx.Raw(`SELECT 1 FROM iot_product WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, v.TenantID, v.ProductID).Row().Scan(&exists); err != nil {
			return err
		}
		var binding productProtocolBindingRow
		if err := tx.Select("protocol_id", "version").
			Where("tenant_id = ? AND product_id = ?", v.TenantID, v.ProductID).
			First(&binding).Error; isNoRows(err) {
			return model.ErrBindingChanged
		} else if err != nil {
			return err
		}
		if binding.ProtocolID != v.ProtocolID || binding.Version != v.ProtocolVersion {
			return model.ErrBindingChanged
		}
		var prevRow deviceAccessProfileRow
		safeDisable := false
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("body").
			Where("tenant_id = ? AND id = ?", v.TenantID, v.ID).
			First(&prevRow).Error; err == nil {
			var old model.DeviceAccessProfile
			if err = json.Unmarshal(prevRow.Body, &old); err != nil {
				return err
			}
			if old.ProductID != v.ProductID || old.DeviceID != v.DeviceID {
				return model.ErrOnboardingChanged
			}
			safeDisable = model.AccessProfileDisable(old, v)
		} else if !isNoRows(err) {
			return err
		}
		var conflict bool
		if v.DeviceID == "" {
			if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM device_registry WHERE tenant_id=$1 AND product_id=$2)`, v.TenantID, v.ProductID).Row().Scan(&conflict); err != nil {
				return err
			}
			if conflict && !safeDisable {
				return model.ErrOnboardingChanged
			}
		}
		if v.Enabled && v.Mode == "listener" && v.ConnectionMode != "dial" {
			if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM device_access_profile WHERE enabled AND NOT(tenant_id=$1 AND id=$2) AND body->>'mode'='listener' AND COALESCE(body->>'connectionMode','')!='dial' AND body->>'network'=$3 AND (body->>'port')::int=$4)`, v.TenantID, v.ID, v.Network, v.Port).Row().Scan(&conflict); err != nil {
				return err
			}
			if conflict {
				return model.ErrBindingChanged
			}
		}
		return tx.Exec(`INSERT INTO device_access_profile(tenant_id,id,device_id,product_id,enabled,body) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(tenant_id,id) DO UPDATE SET enabled=excluded.enabled,body=excluded.body,updated_at=now()`, v.TenantID, v.ID, v.DeviceID, v.ProductID, v.Enabled, body).Error
	})
}
