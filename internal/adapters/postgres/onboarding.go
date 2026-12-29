package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) SaveOnboarding(ctx context.Context, b model.OnboardingBundle) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 仅预留监听端口时需要跨租户、跨副本串行化；其余行由主键/唯一键保护，普通设备登记可并发执行。
		if v := b.Profile; v != nil && !b.ReuseProfile && v.ConnectionMode != "dial" && v.Mode == "listener" {
			if err := tx.Exec(`SELECT pg_advisory_xact_lock(728194601)`).Error; err != nil {
				return err
			}
		}
		exec := func(sqlStmt string, args ...any) error { return tx.Exec(sqlStmt, args...).Error }
		body := func(v any) []byte { data, _ := json.Marshal(v); return data }
		if p := b.Product; p != nil {
			if err := exec(`INSERT INTO iot_product(tenant_id,id,status,protocol_package_id,body) VALUES($1,$2,$3,$4,$5)`, p.TenantID, p.ID, p.Status, p.ProtocolPackageID, body(p)); err != nil {
				return err
			}
			if v := b.Release; v != nil {
				pkg := model.ProtocolPackage{TenantID: v.TenantID, ID: p.ProtocolPackageID, Name: v.ProtocolID, Version: v.Version, Protocol: v.ProtocolID, Transport: v.Transport, PayloadFormat: v.PayloadFormat, ParserType: v.ParserType, Status: v.Status, Config: v.Config, CreatedAt: v.CreatedAt, UpdatedAt: v.CreatedAt}
				if err := exec(`INSERT INTO protocol_package(tenant_id,id,status,parser_type,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, pkg.TenantID, pkg.ID, pkg.Status, pkg.ParserType, body(pkg)); err != nil {
					return err
				}
			}
		}
		// 共享锁可防止产品在事务提交前被停用，同时不会阻塞同一产品下的并发设备登记。
		var prodRow iotProductRow
		if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Select("status").
			Where("tenant_id = ? AND id = ?", b.Device.TenantID, b.Device.ProductID).
			First(&prodRow).Error; err != nil {
			return err
		}
		if prodRow.Status != "ENABLED" {
			return errors.New("product is disabled")
		}
		if v := b.Release; v != nil {
			definition := model.ProtocolDefinition{TenantID: v.TenantID, ID: v.ProtocolID, Name: v.ProtocolID, CreatedAt: v.CreatedAt, UpdatedAt: v.CreatedAt}
			if err := exec(`INSERT INTO protocol_definition(tenant_id,id,body) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, v.TenantID, v.ProtocolID, body(definition)); err != nil {
				return err
			}
			if err := exec(`INSERT INTO protocol_release(tenant_id,protocol_id,version,status,parser_type,body) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, v.TenantID, v.ProtocolID, v.Version, v.Status, v.ParserType, body(v)); err != nil {
				return err
			}
			var relRow protocolReleaseRow
			if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Select("body").
				Where("tenant_id = ? AND protocol_id = ? AND version = ?", v.TenantID, v.ProtocolID, v.Version).
				First(&relRow).Error; err != nil {
				return err
			}
			var saved model.ProtocolRelease
			if err := json.Unmarshal(relRow.Body, &saved); err != nil {
				return err
			}
			if saved.Status != "PUBLISHED" || saved.ParserType != v.ParserType {
				return errors.New("protocol release changed; test again")
			}
		}
		if v := b.Binding; v != nil {
			if err := exec(`INSERT INTO product_protocol_binding(tenant_id,product_id,protocol_id,version,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, v.TenantID, v.ProductID, v.ProtocolID, v.Version, body(v)); err != nil {
				return err
			}
		}
		if v := b.Profile; v != nil {
			var bindRow productProtocolBindingRow
			if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Select("protocol_id", "version").
				Where("tenant_id = ? AND product_id = ?", v.TenantID, v.ProductID).
				First(&bindRow).Error; err != nil {
				return err
			}
			if bindRow.ProtocolID != v.ProtocolID || bindRow.Version != v.ProtocolVersion {
				return errors.New("product binding changed; test again")
			}
			if b.ReuseProfile {
				var profRow deviceAccessProfileRow
				if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Select("body").
					Where("tenant_id = ? AND id = ?", v.TenantID, v.ID).
					First(&profRow).Error; err != nil {
					return err
				}
				var old model.DeviceAccessProfile
				if err := json.Unmarshal(profRow.Body, &old); err != nil {
					return err
				}
				if !old.Enabled || old.ProductID != v.ProductID || old.Host != v.Host || old.Port != v.Port || old.Network != v.Network {
					return errors.New("listener changed; test again")
				}
			}
			if v.ConnectionMode != "dial" && v.Mode == "listener" && !b.ReuseProfile {
				var used bool
				if err := tx.Raw(`SELECT EXISTS(
				SELECT 1 FROM device_access_profile
				WHERE enabled AND COALESCE(body->>'connectionMode','')!='dial' AND body->>'mode'='listener'
				  AND LOWER(COALESCE(body->>'network',''))=$1 AND body->>'port'=$2
				UNION ALL
				SELECT 1 FROM iot_product
				WHERE status='ENABLED' AND body->'listener'->>'enabled'='true'
				  AND LOWER(COALESCE(NULLIF(BTRIM(body->'listener'->>'network'),''), CASE WHEN UPPER(COALESCE(body->>'transport',''))='UDP' THEN 'udp' ELSE 'tcp' END))=$1
				  AND body->'listener'->>'port'=$2
			)`, strings.ToLower(strings.TrimSpace(v.Network)), strconv.Itoa(v.Port)).Row().Scan(&used); err != nil {
					return err
				}
				if used {
					return errors.New("listener port is already reserved")
				}
			}
			if !b.ReuseProfile {
				if err := exec(`INSERT INTO device_access_profile(tenant_id,id,device_id,product_id,enabled,body) VALUES($1,$2,$3,$4,$5,$6)`, v.TenantID, v.ID, v.DeviceID, v.ProductID, v.Enabled, body(v)); err != nil {
					return err
				}
			}
		}
		d := b.Device
		return exec(`INSERT INTO device_registry(tenant_id,id,product_id,status,access_key,secret_hash,body) VALUES($1,$2,$3,$4,$5,$6,$7)`, d.TenantID, d.ID, d.ProductID, d.Status, d.AccessKey, d.SecretHash, body(d))
	})
}
