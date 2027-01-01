package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func (r *Repository) CreateRule(ctx context.Context, v model.AlarmRule) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	res := r.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "id"}},
		DoNothing: true,
	}).Create(&alarmRuleRow{
		TenantID: v.TenantID, ID: v.ID, ProductID: v.ProductID, Enabled: v.Enabled, Body: b,
	})
	if res.Error == nil && res.RowsAffected == 0 {
		return model.Conflict("规则 ID 已存在")
	}
	return res.Error
}

func (r *Repository) SaveRule(ctx context.Context, v model.AlarmRule) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO alarm_rule(tenant_id,id,product_id,enabled,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,id) DO UPDATE SET product_id=excluded.product_id,enabled=excluded.enabled,body=excluded.body,updated_at=now()`, v.TenantID, v.ID, v.ProductID, v.Enabled, b).Error
}

func (r *Repository) ListRules(ctx context.Context, tenant string) ([]model.AlarmRule, error) {
	return queryJSON[model.AlarmRule](ctx, r.db, 0, `SELECT body FROM alarm_rule WHERE ($1='' OR tenant_id=$1) ORDER BY updated_at DESC,id DESC`, tenant)
}

func (r *Repository) ListRulesPage(ctx context.Context, tenant string, filter ports.RuleFilter, limit, offset int) ([]model.AlarmRule, int, error) {
	limit, offset = normalizePage(limit, offset)
	const where = ` FROM alarm_rule WHERE ($1='' OR tenant_id=$1)
 AND ($2::boolean IS NULL OR enabled=$2)
 AND ($3::text='' OR strpos(lower(id),lower($3))>0 OR strpos(lower(body->>'name'),lower($3))>0
 OR strpos(lower(body->>'description'),lower($3))>0 OR strpos(lower(body->>'alarmType'),lower($3))>0
 OR upper(body->>'alarmType')=ANY($4::text[]))`
	args := []any{tenant, filter.Enabled, filter.Keyword, pgTextArray(model.MatchingAlarmTypes(filter.Keyword))}
	var total int
	if err := r.db.WithContext(ctx).Raw("SELECT count(*)"+where, args...).Row().Scan(&total); err != nil {
		return nil, 0, err
	}
	items, err := queryJSON[model.AlarmRule](ctx, r.db, limit, "SELECT body"+where+" ORDER BY updated_at DESC,id DESC LIMIT $5 OFFSET $6", append(args, limit, offset)...)
	return items, total, err
}

// DeleteRule 在单个事务内同时删除告警规则及其持续时间计时器。
func (r *Repository) DeleteRule(ctx context.Context, tenant, id string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("tenant_id = ? AND rule_id = ?", tenant, id).Delete(&alarmRulePendingRow{}).Error; err != nil {
			return err
		}
		res := tx.Where("tenant_id = ? AND id = ?", tenant, id).Delete(&alarmRuleRow{})
		if res.Error == nil && res.RowsAffected == 0 {
			return model.ErrNotFound
		}
		return res.Error
	})
}

func (r *Repository) SaveRulePending(ctx context.Context, tenant, ruleID, deviceID string, since int64) error {
	return r.db.WithContext(ctx).Exec(`INSERT INTO alarm_rule_pending(tenant_id,rule_id,device_id,since_at) VALUES($1,$2,$3,$4) ON CONFLICT(tenant_id,rule_id,device_id) DO UPDATE SET since_at=LEAST(alarm_rule_pending.since_at, EXCLUDED.since_at), updated_at=now()`, tenant, ruleID, deviceID, since).Error
}

func (r *Repository) GetRulePending(ctx context.Context, tenant, ruleID, deviceID string) (int64, bool, error) {
	var row alarmRulePendingRow
	err := r.db.WithContext(ctx).Select("since_at").
		Where("tenant_id = ? AND rule_id = ? AND device_id = ?", tenant, ruleID, deviceID).
		First(&row).Error
	if isNoRows(err) {
		return 0, false, nil
	}
	return row.SinceAt, err == nil, err
}

func (r *Repository) DeleteRulePending(ctx context.Context, tenant, ruleID, deviceID string) error {
	return r.db.WithContext(ctx).
		Where("tenant_id = ? AND rule_id = ? AND device_id = ?", tenant, ruleID, deviceID).
		Delete(&alarmRulePendingRow{}).Error
}

func (r *Repository) DeleteRulePendings(ctx context.Context, tenant, ruleID string) error {
	return r.db.WithContext(ctx).
		Where("tenant_id = ? AND rule_id = ?", tenant, ruleID).
		Delete(&alarmRulePendingRow{}).Error
}

func (r *Repository) UpsertAlarm(ctx context.Context, v model.Alarm) (model.Alarm, bool, error) {
	var (
		out     model.Alarm
		created bool
	)
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row alarmRecordRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("body").
			Where("tenant_id = ? AND device_id = ? AND rule_id = ? AND status IN ?", v.TenantID, v.DeviceID, v.RuleID, []string{"ACTIVE", "ACKED"}).
			First(&row).Error
		if err == nil {
			var old model.Alarm
			if err = json.Unmarshal(row.Body, &old); err != nil {
				return err
			}
			if v.TriggerID != "" && old.TriggerID == v.TriggerID {
				out = old
				return nil
			}
			old.LastTriggerMessageAt = max(old.TriggerMessageTime(), v.LastTriggerMessageAt)
			old.LastTriggeredAt = v.LastTriggeredAt
			if v.TriggerID != "" {
				old.TriggerID = v.TriggerID
			}
			old.TriggerCount++
			if v.Confidence > old.Confidence {
				old.Confidence = v.Confidence
			}
			body, _ := json.Marshal(old)
			if err = tx.Exec(`UPDATE alarm_record SET last_triggered_at=$3,body=$4,version=version+1 WHERE tenant_id=$1 AND id=$2`, old.TenantID, old.ID, old.LastTriggeredAt, body).Error; err != nil {
				return err
			}
			if err = insertOutbox(ctx, tx, model.AlarmReportEvent(old, v)); err != nil {
				return err
			}
			out = old
			return nil
		}
		if !isNoRows(err) {
			return err
		}
		if v.TriggerID != "" {
			var settled alarmRecordRow
			sErr := tx.Select("body").
				Where("tenant_id = ? AND device_id = ? AND rule_id = ? AND body->>'triggerId' = ?", v.TenantID, v.DeviceID, v.RuleID, v.TriggerID).
				Order("last_triggered_at DESC").
				First(&settled).Error
			if sErr == nil {
				var old model.Alarm
				if err = json.Unmarshal(settled.Body, &old); err != nil {
					return err
				}
				out = old
				return nil
			}
			if !isNoRows(sErr) {
				return sErr
			}
		}
		body, _ := json.Marshal(v)
		if err = tx.Exec(`INSERT INTO alarm_record(tenant_id,id,rule_id,device_id,status,level,source,last_triggered_at,body) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			v.TenantID, v.ID, v.RuleID, v.DeviceID, v.Status, v.AlarmLevel, v.Source, v.LastTriggeredAt, body).Error; err != nil {
			return err
		}
		if err = insertOutbox(ctx, tx, model.AlarmReportEvent(v, v)); err != nil {
			return err
		}
		out, created = v, true
		return nil
	})
	if err != nil {
		return v, false, err
	}
	return out, created, nil
}

func insertOutbox(ctx context.Context, tx *gorm.DB, v model.OutboxEvent) error {
	return tx.WithContext(ctx).Create(&eventOutboxRow{
		Topic: v.Topic, EventKey: v.Key, Payload: v.Payload,
	}).Error
}

// DrainOutbox 锁定一批记录（并发中继自动跳过），并在同一事务内删除已发布的行。
func (r *Repository) DrainOutbox(ctx context.Context, limit int, publish func(model.OutboxEvent) error) (int, error) {
	var (
		sentCount  int
		publishErr error
	)
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []eventOutboxRow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Order("seq").Limit(limit).Find(&rows).Error; err != nil {
			return err
		}
		var sent []int64
		for _, row := range rows {
			ev := model.OutboxEvent{Seq: row.Seq, Topic: row.Topic, Key: row.EventKey, Payload: row.Payload}
			if publishErr = publish(ev); publishErr != nil {
				break
			}
			sent = append(sent, row.Seq)
		}
		if len(sent) > 0 {
			if err := tx.Where("seq = ANY(?::bigint[])", pgInt64Array(sent)).Delete(&eventOutboxRow{}).Error; err != nil {
				return err
			}
			sentCount = len(sent)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return sentCount, publishErr
}

func (r *Repository) GetAlarm(ctx context.Context, tenant, id string) (model.Alarm, error) {
	var row alarmRecordRow
	err := r.db.WithContext(ctx).Select("body", "version").
		Where("tenant_id = ? AND id = ?", tenant, id).
		First(&row).Error
	if isNoRows(err) {
		return model.Alarm{}, model.ErrNotFound
	}
	if err != nil {
		return model.Alarm{}, err
	}
	var v model.Alarm
	err = json.Unmarshal(row.Body, &v)
	v.Version = row.Version
	return v, err
}

// alarmFilterSQL 仅将实际设置的筛选条件拼入查询。
// 若采用固定的 "($n=” OR column=$n)" 写法，PostgreSQL 可能将预编译语句切换为全表扫描的通用执行计划；
// 在 1,000 个设备 ID 的权限范围内，这会使单页耗时从走索引的 3.5ms 恶化至 142ms。
func alarmFilterSQL(f ports.AlarmFilter) (string, []any) {
	var conditions []string
	var args []any
	add := func(condition string, value any) {
		args = append(args, value)
		conditions = append(conditions, fmt.Sprintf(condition, len(args)))
	}
	if f.TenantID != "" {
		add("tenant_id=$%d", f.TenantID)
	}
	if f.DeviceID != "" {
		add("device_id=$%d", f.DeviceID)
	}
	if f.OpenOnly {
		conditions = append(conditions, "status IN ('ACTIVE','ACKED')")
	}
	if f.Status != "" {
		add("status=$%d", f.Status)
	}
	if f.Level != "" {
		add("level=$%d", f.Level)
	}
	if f.Source != "" {
		add("source=$%d", f.Source)
	}
	if f.RuleID != "" {
		add("rule_id=$%d", f.RuleID)
	}
	if f.RuleIDPrefix != "" {
		add("starts_with(rule_id,$%d)", f.RuleIDPrefix)
	}
	if f.ExcludeComponent {
		conditions = append(conditions, "COALESCE(body->>'componentId','')=''")
	}
	if f.Start != 0 {
		add("last_triggered_at >= $%d", f.Start)
	}
	if f.End != 0 {
		add("last_triggered_at <= $%d", f.End)
	}
	if f.DeviceIDs != nil {
		add("device_id=ANY($%d::text[])", pgTextArray(f.DeviceIDs))
	}
	if f.AlarmType != "" {
		add("body->>'alarmType'=$%d", f.AlarmType)
	}
	if len(f.AlarmTypes) > 0 {
		add("body->>'alarmType'=ANY($%d::text[])", pgTextArray(f.AlarmTypes))
	}
	if f.RootCauseCategory != "" {
		add("body->'disposition'->>'rootCauseCategory'=$%d", f.RootCauseCategory)
	}
	if len(conditions) == 0 {
		return "", args
	}
	return " WHERE " + strings.Join(conditions, " AND "), args
}

func (r *Repository) ListAlarms(ctx context.Context, f ports.AlarmFilter) ([]model.Alarm, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	where, args := alarmFilterSQL(f)
	args = append(args, limit, f.Offset)
	projection := "body"
	if f.Summary {
		projection = "body - 'details'"
	}
	return queryJSON[model.Alarm](ctx, r.db, limit, fmt.Sprintf(`SELECT %s FROM alarm_record%s ORDER BY last_triggered_at DESC,id DESC LIMIT $%d OFFSET $%d`, projection, where, len(args)-1, len(args)), args...)
}

func (r *Repository) CountAlarms(ctx context.Context, f ports.AlarmFilter) (int, error) {
	var total int
	where, args := alarmFilterSQL(f)
	err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM alarm_record`+where, args...).Row().Scan(&total)
	return total, err
}

func (r *Repository) UpdateAlarm(ctx context.Context, v model.Alarm) error {
	b, _ := json.Marshal(v)
	res := r.db.WithContext(ctx).Exec(`UPDATE alarm_record SET status=$3,level=$4,last_triggered_at=$5,body=$6,version=version+1 WHERE tenant_id=$1 AND id=$2`, v.TenantID, v.ID, v.Status, v.AlarmLevel, v.LastTriggeredAt, b)
	if res.Error == nil && res.RowsAffected == 0 {
		return model.ErrNotFound
	}
	return res.Error
}

// UpdateAlarmIf 仅在库中版本匹配 v.Version 时执行写入。
func (r *Repository) UpdateAlarmIf(ctx context.Context, v model.Alarm) (bool, error) {
	return r.UpdateAlarmIfWithOutbox(ctx, v)
}

func updateAlarmVersioned(ctx context.Context, db *gorm.DB, v model.Alarm, body []byte) (bool, error) {
	res := db.WithContext(ctx).Exec(`UPDATE alarm_record SET status=$3,level=$4,last_triggered_at=$5,body=$6,version=version+1 WHERE tenant_id=$1 AND id=$2 AND version=$7`, v.TenantID, v.ID, v.Status, v.AlarmLevel, v.LastTriggeredAt, body, v.Version)
	if res.Error != nil || res.RowsAffected == 1 {
		return res.Error == nil, res.Error
	}
	var exists bool
	err := db.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM alarm_record WHERE tenant_id=$1 AND id=$2)`, v.TenantID, v.ID).Row().Scan(&exists)
	if err == nil && !exists {
		err = model.ErrNotFound
	}
	return false, err
}

// UpdateAlarmIfWithOutbox 仅在库中版本匹配 v.Version 时执行写入，并在同一事务内提交关联的发件箱事件。
func (r *Repository) UpdateAlarmIfWithOutbox(ctx context.Context, v model.Alarm, events ...model.OutboxEvent) (bool, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return false, err
	}
	if len(events) == 0 {
		return updateAlarmVersioned(ctx, r.db, v, b)
	}
	var updated bool
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var u bool
		var txErr error
		u, txErr = updateAlarmVersioned(ctx, tx, v, b)
		if txErr != nil || !u {
			return txErr
		}
		for _, ev := range events {
			if txErr = insertOutbox(ctx, tx, ev); txErr != nil {
				return txErr
			}
		}
		updated = true
		return nil
	})
	return updated, err
}
