package postgres

import (
	"context"
	"encoding/json"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) ListManagedDeviceChildren(ctx context.Context, tenant, parent string, limit, offset int) ([]model.ManagedDevice, int, error) {
	return r.listChildren(ctx, tenant, parent, false, nil, limit, offset)
}

func (r *Repository) ListManagedDeviceChildrenForDevices(ctx context.Context, tenant, parent string, ids []string, limit, offset int) ([]model.ManagedDevice, int, error) {
	return r.listChildren(ctx, tenant, parent, true, ids, limit, offset)
}

func (r *Repository) listChildren(ctx context.Context, tenant, parent string, restrict bool, ids []string, limit, offset int) ([]model.ManagedDevice, int, error) {
	var total int
	if err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM device_registry WHERE tenant_id=$1 AND body->>'gatewayId'=$2 AND (NOT $3::boolean OR id=ANY($4::text[]))`,
		tenant, parent, restrict, pgTextArray(ids)).Row().Scan(&total); err != nil {
		return nil, 0, err
	}
	limit = max(1, min(limit, 100))
	items, err := r.queryManagedDevices(ctx, limit, `SELECT body,secret_hash FROM device_registry WHERE tenant_id=$1 AND body->>'gatewayId'=$2 AND (NOT $3::boolean OR id=ANY($4::text[])) ORDER BY id LIMIT $5 OFFSET $6`,
		tenant, parent, restrict, pgTextArray(ids), limit, max(0, offset))
	return items, total, err
}

func (r *Repository) RegisterProtocolChild(ctx context.Context, expected model.DeviceAccessProfile, parentID string, identity model.ChildIdentity) (model.ManagedDevice, bool, error) {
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
		parent, err := r.scanManagedDevice(tx.Raw(`SELECT body,secret_hash FROM device_registry WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, expected.TenantID, parentID).Row())
		if err != nil {
			return err
		}
		var parentProd iotProductRow
		if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).
			Select("status").
			Where("tenant_id = ? AND id = ?", expected.TenantID, parent.ProductID).
			First(&parentProd).Error; err != nil {
			return err
		}
		if parentProd.Status != "ENABLED" {
			return model.ErrProtocolRegistration
		}
		var productID string
		for _, v := range current.ChildProducts {
			if v.Type == identity.Type {
				productID = v.ProductID
			}
		}
		var childProd iotProductRow
		if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).
			Select("body").
			Where("tenant_id = ? AND id = ?", expected.TenantID, productID).
			First(&childProd).Error; err != nil {
			return err
		}
		var product model.Product
		if err := json.Unmarshal(childProd.Body, &product); err != nil {
			return err
		}
		d, err := model.ProtocolChildDevice(expected, current, parent, product, identity, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		var status string
		if err = tx.Raw(`SELECT r.status FROM product_protocol_binding b JOIN protocol_release r ON r.tenant_id=b.tenant_id AND r.protocol_id=b.protocol_id AND r.version=b.version WHERE b.tenant_id=$1 AND b.product_id=$2 FOR SHARE OF b,r`, d.TenantID, d.ProductID).Row().Scan(&status); err != nil {
			return err
		}
		if status != "PUBLISHED" {
			return model.ErrProtocolRegistration
		}
		body, err := json.Marshal(d)
		if err != nil {
			return err
		}
		res := tx.Exec(`INSERT INTO device_registry(tenant_id,id,product_id,status,access_key,secret_hash,body) VALUES($1,$2,$3,$4,$5,'',$6) ON CONFLICT(tenant_id,id) DO NOTHING`,
			d.TenantID, d.ID, d.ProductID, d.Status, d.AccessKey, body)
		if res.Error != nil {
			return res.Error
		}
		created = res.RowsAffected == 1
		if !created {
			old, e := r.scanManagedDevice(tx.Raw(`SELECT body,secret_hash FROM device_registry WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, d.TenantID, d.ID).Row())
			if e != nil {
				return e
			}
			if e = model.ExistingProtocolChild(old, d); e != nil {
				return e
			}
			if identity.Name != "" && old.Name != identity.Name {
				old.Name = identity.Name
				old.UpdatedAt = d.UpdatedAt
				body, _ = json.Marshal(old)
				if err := tx.Model(&deviceRegistryRow{}).Where("tenant_id = ? AND id = ?", old.TenantID, old.ID).Update("body", json.RawMessage(body)).Error; err != nil {
					return err
				}
			}
			d = old
		}
		if parent.DeviceRole != "GATEWAY" {
			parent.DeviceRole = "GATEWAY"
			body, _ = json.Marshal(parent)
			if err := tx.Model(&deviceRegistryRow{}).Where("tenant_id = ? AND id = ?", parent.TenantID, parent.ID).Update("body", json.RawMessage(body)).Error; err != nil {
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
