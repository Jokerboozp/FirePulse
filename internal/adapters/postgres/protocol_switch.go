package postgres

import (
	"context"
	"encoding/json"
	"strconv"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

const (
	saveProductSQL         = `INSERT INTO iot_product(tenant_id,id,status,protocol_package_id,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,id) DO UPDATE SET status=excluded.status,protocol_package_id=excluded.protocol_package_id,body=excluded.body,updated_at=now()`
	saveProtocolPackageSQL = `INSERT INTO protocol_package(tenant_id,id,status,parser_type,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,id) DO UPDATE SET status=excluded.status,parser_type=excluded.parser_type,body=excluded.body,updated_at=now()`
	saveBindingSQL         = `INSERT INTO product_protocol_binding(tenant_id,product_id,protocol_id,version,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,product_id) DO UPDATE SET protocol_id=excluded.protocol_id,version=excluded.version,body=excluded.body,updated_at=now()`
)

func (r *Repository) SwitchProductProtocol(ctx context.Context, v model.ProtocolSwitch) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if v.Create || v.Product.Listener != nil {
			if err := tx.Exec(`SELECT pg_advisory_xact_lock(728194601)`).Error; err != nil {
				return err
			}
			if v.Create {
				body, e := json.Marshal(v.Product)
				if e != nil {
					return e
				}
				res := tx.Exec(`INSERT INTO iot_product(tenant_id,id,status,protocol_package_id,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,id) DO NOTHING`, v.Product.TenantID, v.Product.ID, v.Product.Status, v.Product.ProtocolPackageID, body)
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected != 1 {
					return model.ErrOnboardingChanged
				}
			}
		}
		// 锁定产品模板，确保并发切换协议时均基于同一绑定状态进行比较。
		var prodRow iotProductRow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("body").
			Where("tenant_id = ? AND id = ?", v.Product.TenantID, v.Product.ID).
			First(&prodRow).Error; isNoRows(err) {
			return model.ErrNotFound
		} else if err != nil {
			return err
		}
		if v.ExpectedProduct != nil {
			var old model.Product
			if err := json.Unmarshal(prodRow.Body, &old); err != nil {
				return err
			}
			if !model.SameTemplateSnapshot(old, *v.ExpectedProduct, nil, nil) {
				return model.ErrBindingChanged
			}
		}
		if next, ok := v.Product.ListenerProfile(); ok {
			var used bool
			if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM iot_product WHERE (tenant_id,id)<>($1,$2) AND status='ENABLED' AND body->'listener'->>'enabled'='true' AND LOWER(COALESCE(NULLIF(BTRIM(body->'listener'->>'network'),''), CASE WHEN UPPER(COALESCE(body->>'transport',''))='UDP' THEN 'udp' ELSE 'tcp' END))=$3 AND body->'listener'->>'port'=$4 UNION ALL SELECT 1 FROM device_access_profile WHERE enabled AND body->>'mode'='listener' AND COALESCE(body->>'connectionMode','')!='dial' AND LOWER(COALESCE(body->>'network',''))=$3 AND body->>'port'=$4)`,
				next.TenantID, next.ProductID, next.Network, strconv.Itoa(next.Port)).Row().Scan(&used); err != nil {
				return err
			}
			if used {
				return model.Conflict("监听端口已占用")
			}
		}
		if v.RequireUnused {
			var used bool
			if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM device_registry WHERE tenant_id=$1 AND product_id=$2)`, v.Product.TenantID, v.Product.ID).Row().Scan(&used); err != nil {
				return err
			}
			if used {
				return model.ErrOnboardingChanged
			}
		}
		var bindRow productProtocolBindingRow
		err := tx.Select("protocol_id", "version").
			Where("tenant_id = ? AND product_id = ?", v.Product.TenantID, v.Product.ID).
			First(&bindRow).Error
		found := err == nil
		if err != nil && !isNoRows(err) {
			return err
		}
		if found != (v.Expected != nil) || found && (bindRow.ProtocolID != v.Expected.ProtocolID || bindRow.Version != v.Expected.Version) {
			return model.ErrBindingChanged
		}
		body := func(value any) []byte { data, _ := json.Marshal(value); return data }
		if err := tx.Exec(saveProtocolPackageSQL, v.Package.TenantID, v.Package.ID, v.Package.Status, v.Package.ParserType, body(v.Package)).Error; err != nil {
			return err
		}
		if err := tx.Exec(saveProductSQL, v.Product.TenantID, v.Product.ID, v.Product.Status, v.Product.ProtocolPackageID, body(v.Product)).Error; err != nil {
			return err
		}
		return tx.Exec(saveBindingSQL, v.Binding.TenantID, v.Binding.ProductID, v.Binding.ProtocolID, v.Binding.Version, body(v.Binding)).Error
	})
}
