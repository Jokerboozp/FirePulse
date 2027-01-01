package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

// DeleteProtocolRelease 校验活跃绑定关系，并仅删除指定的协议版本。
func (r *Repository) DeleteProtocolRelease(ctx context.Context, tenant, protocolID, version string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var relRow protocolReleaseRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("version").
			Where("tenant_id = ? AND protocol_id = ? AND version = ?", tenant, protocolID, version).
			First(&relRow).Error
		if isNoRows(err) {
			return model.ErrNotFound
		}
		if err != nil {
			return err
		}
		var inUse bool
		checks := []string{
			`SELECT EXISTS(SELECT 1 FROM product_protocol_binding WHERE tenant_id=$1 AND ((protocol_id=$2 AND version=$3) OR (body->>'previousVersion'=$3 AND (body->>'previousProtocolId'=$2 OR (COALESCE(body->>'previousProtocolId','')='' AND protocol_id=$2)))))`,
			`SELECT EXISTS(SELECT 1 FROM device_access_profile WHERE tenant_id=$1 AND body->>'protocolId'=$2 AND body->>'protocolVersion'=$3)`,
		}
		for _, query := range checks {
			if err = tx.Raw(query, tenant, protocolID, version).Row().Scan(&inUse); err != nil {
				return err
			}
			if inUse {
				return model.ErrResourceInUse
			}
		}
		return tx.Where("tenant_id = ? AND protocol_id = ? AND version = ?", tenant, protocolID, version).Delete(&protocolReleaseRow{}).Error
	})
}

func (r *Repository) DeleteDedicatedProfile(ctx context.Context, tenant, id, deviceID string) error {
	if deviceID == "" {
		return model.ErrResourceInUse
	}
	return r.deleteResource(ctx, tenant, "profile", id, deviceID)
}

// DeleteResource 将引用检查与数据库清理放在同一事务内执行。
func (r *Repository) DeleteResource(ctx context.Context, tenant, kind, id string) error {
	return r.deleteResource(ctx, tenant, kind, id, "")
}

func (r *Repository) deleteResource(ctx context.Context, tenant, kind, id, detachID string) error {
	lookup := map[string]struct{ table, column string }{
		"device": {"device_registry", "id"}, "product": {"iot_product", "id"},
		"profile": {"device_access_profile", "id"}, "protocol": {"protocol_definition", "id"},
		"alarm":     {"alarm_record", "id"},
		"knowledge": {"ai_knowledge_doc", "id"},
	}
	target, ok := lookup[kind]
	if !ok {
		return model.ErrNotFound
	}
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var exists bool
		if err := tx.Raw(fmt.Sprintf("SELECT EXISTS(SELECT 1 FROM %s WHERE tenant_id=$1 AND %s=$2)", target.table, target.column), tenant, id).Row().Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return model.ErrNotFound
		}
		if kind == "profile" && detachID != "" {
			var profRow deviceAccessProfileRow
			err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
				Select("body").
				Where("tenant_id = ? AND id = ?", tenant, id).
				First(&profRow).Error
			if isNoRows(err) {
				return model.ErrNotFound
			}
			if err != nil {
				return err
			}
			var profile model.DeviceAccessProfile
			if err = json.Unmarshal(profRow.Body, &profile); err != nil {
				return err
			}
			if !profile.CanDetachFrom(detachID) {
				return model.ErrResourceInUse
			}
			// 保留设备凭据与其他无关字段修改；若仍有其他设备引用此接入配置，下方校验会回滚本次变更。
			if err = tx.Exec(`UPDATE device_registry
				SET body=(body-'connectorProfileId') || jsonb_build_object('updatedAt',$5::bigint), updated_at=now()
				WHERE tenant_id=$1 AND id=$2 AND product_id=$3 AND body->>'connectorProfileId'=$4`,
				tenant, detachID, profile.ProductID, id, time.Now().UnixMilli()).Error; err != nil {
				return err
			}
		}
		checks := map[string][]string{
			"device": {
				"SELECT EXISTS(SELECT 1 FROM device_registry WHERE tenant_id=$1 AND body->>'gatewayId'=$2)",
				"SELECT EXISTS(SELECT 1 FROM device_access_profile WHERE tenant_id=$1 AND device_id=$2)",
				"SELECT EXISTS(SELECT 1 FROM alarm_record WHERE tenant_id=$1 AND device_id=$2 AND status IN ('ACTIVE','ACKED'))",
			},
			"product": {
				"SELECT EXISTS(SELECT 1 FROM device_registry WHERE tenant_id=$1 AND product_id=$2)",
				"SELECT EXISTS(SELECT 1 FROM device_access_profile WHERE tenant_id=$1 AND (product_id=$2 OR EXISTS(SELECT 1 FROM jsonb_array_elements(COALESCE(body->'childProducts','[]'::jsonb)) elem WHERE elem->>'productId'=$2)))",
				"SELECT EXISTS(SELECT 1 FROM ai_knowledge_doc WHERE tenant_id=$1 AND product_id=$2)",
				"SELECT EXISTS(SELECT 1 FROM ai_workflow_knowledge_binding WHERE tenant_id=$1 AND jsonb_exists(body->'productIds', $2))",
				"SELECT EXISTS(SELECT 1 FROM alarm_rule WHERE tenant_id=$1 AND body->>'productId'=$2)",
			},
			"profile": {
				"SELECT EXISTS(SELECT 1 FROM device_access_profile WHERE tenant_id=$1 AND id=$2 AND enabled=true)",
				"SELECT EXISTS(SELECT 1 FROM device_registry WHERE tenant_id=$1 AND body->>'connectorProfileId'=$2)",
			},
			"protocol": {
				"SELECT EXISTS(SELECT 1 FROM product_protocol_binding WHERE tenant_id=$1 AND (protocol_id=$2 OR body->>'previousProtocolId'=$2))",
				"SELECT EXISTS(SELECT 1 FROM device_access_profile WHERE tenant_id=$1 AND body->>'protocolId'=$2)",
				"SELECT EXISTS(SELECT 1 FROM iot_product WHERE tenant_id=$1 AND protocol_package_id=$2)",
			},
			"alarm": {"SELECT EXISTS(SELECT 1 FROM alarm_record WHERE tenant_id=$1 AND id=$2 AND status IN ('ACTIVE','ACKED'))"},
		}
		for _, query := range checks[kind] {
			if err := tx.Raw(query, tenant, id).Row().Scan(&exists); err != nil {
				return err
			}
			if exists {
				return model.ErrResourceInUse
			}
		}
		if kind == "product" {
			if err := tx.Where("tenant_id = ? AND product_id = ?", tenant, id).Delete(&productProtocolBindingRow{}).Error; err != nil {
				return err
			}
		}
		if kind == "device" {
			for _, table := range []string{"device_state", "component_alarm_state", "alarm_rule_pending", "device_signal"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE tenant_id=$1 AND device_id=$2", tenant, id).Error; err != nil {
					return err
				}
			}
			if err := tx.Exec("DELETE FROM site_record WHERE tenant_id=$1 AND kind='point' AND device_id=$2", tenant, id).Error; err != nil {
				return err
			}
		}
		if kind == "protocol" {
			if err := tx.Where("tenant_id = ? AND protocol_id = ?", tenant, id).Delete(&protocolReleaseRow{}).Error; err != nil {
				return err
			}
		}
		if kind == "alarm" {
			if err := tx.Where("tenant_id = ? AND alarm_id = ?", tenant, id).Delete(&alarmAIAnalysisRow{}).Error; err != nil {
				return err
			}
			if err := tx.Exec("DELETE FROM component_alarm_state WHERE tenant_id=$1 AND body->>'alarmId'=$2", tenant, id).Error; err != nil {
				return err
			}
			return tx.Exec(`WITH d AS (DELETE FROM alarm_record WHERE tenant_id=$1 AND id=$2 RETURNING tenant_id, id, body->'attachments' AS att)
INSERT INTO object_cleanup(bucket, object_key)
SELECT '`+model.AlarmAttachmentBucket+`', d.tenant_id || '/alarms/' || d.id || '/' || (a->>'id')
FROM d CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(d.att) = 'array' THEN d.att ELSE '[]'::jsonb END) a
ON CONFLICT DO NOTHING`, tenant, id).Error
		}
		return tx.Exec(fmt.Sprintf("DELETE FROM %s WHERE tenant_id=$1 AND %s=$2", target.table, target.column), tenant, id).Error
	})
}
