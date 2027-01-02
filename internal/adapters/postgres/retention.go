package postgres

import (
	"context"
	"fmt"
	"time"

	"iot-platform/internal/model"
)

// retentionTables 定义每张可清理表的时间列、是否为 Unix 毫秒时间戳，
// 以及无论数据多旧都绝不清理的保护条件（未处理消息、未发布原始消息及仍处于活动状态的告警）。
var retentionTables = map[string]struct {
	column string
	millis bool
	guard  string
}{
	model.RetentionStandardMessages: {"processed_at", true, "processed_at > 0"},
	model.RetentionRawIndex:         {"received_at", true, "published_at > 0"},
	model.RetentionRawLog:           {"received_at", true, ""},
	model.RetentionReservations:     {"created_at", false, ""},
	model.RetentionStateEvents:      {"created_at", false, ""},
	model.RetentionAlarms:           {"last_triggered_at", true, "status IN ('CLOSED','RECOVERED','SUPPRESSED')"},
	model.RetentionAudit:            {"created_at", true, ""},
	model.RetentionAIToolCalls:      {"created_at", false, ""},
	model.RetentionAIRuns:           {"started_at", true, ""},
	model.RetentionAIConversations:  {"updated_at", true, ""},
	model.RetentionNotifications:    {"created_at", true, "status IN ('SENT','FAILED','CANCELLED')"},
	model.RetentionStandardKeys:     {"created_at", true, ""},
	// 超过一天的指令已进入终态：ObservedOutcome 会在 30 秒无应答后将其判定为 UNKNOWN。
	model.RetentionDeviceCommands: {"created_at", true, ""},
	// 草稿、模板准备记录及可重试的 PARTIAL_FAILED 批次予以保留；
	// 先清理已完成批次，其明细行在后续轮次跟随清理。
	model.RetentionOnboarding: {"updated_at", true, `((kind IN ('device-batch','device-credential-expiry') AND status='COMPLETED')
 OR (kind LIKE 'device-batch-row:%' AND NOT EXISTS (SELECT 1 FROM onboarding_record b WHERE b.tenant_id=onboarding_record.tenant_id AND b.kind='device-batch' AND 'device-batch-row:'||b.id=onboarding_record.kind)))`},
	model.RetentionReplays: {"created_at", false, "status IN ('COMPLETED','FAILED','CANCELLED','INTERRUPTED')"},
	// 最近一次成功的健康巡检用于支撑 AI 概览展示，予以保留。
	model.RetentionHealthInspections: {"started_at", true, `(status<>'running' AND NOT (status='succeeded' AND started_at >= (SELECT max(j.started_at) FROM health_inspection_job j WHERE j.tenant_id=health_inspection_job.tenant_id AND j.status='succeeded')))`},
	model.RetentionRuleFlowTraces:    {"ts", true, ""},
}

func retentionBound(millis bool, at time.Time) any {
	if millis {
		return at.UnixMilli()
	}
	return at
}

// PurgeRange 删除 table 中时间落在 [from, to) 区间内至多 limit 行记录；from 为零值时无下界。
// 通过 ctid 选取目标行，使单条语句即可借助时间索引安全删除受限批次。
func (r *Repository) PurgeRange(ctx context.Context, table string, from, to time.Time, limit int) (int64, error) {
	spec, ok := retentionTables[table]
	if !ok {
		return 0, fmt.Errorf("unknown retention table %q", table)
	}
	if limit <= 0 {
		limit = 5000
	}
	args := []any{retentionBound(spec.millis, to), limit}
	where := spec.column + " < $1"
	if !from.IsZero() {
		args = append(args, retentionBound(spec.millis, from))
		where += " AND " + spec.column + " >= $3"
	}
	if spec.guard != "" {
		where += " AND " + spec.guard
	}
	// ctid 仅在单张物理表内唯一，因此分区表需逐个分区清理。
	leaves, err := r.leafTables(ctx, table)
	if err != nil {
		return 0, err
	}
	var deleted int64
	for _, leaf := range leaves {
		args[1] = int64(limit) - deleted
		name := quoteIdent(leaf)
		batch := `DELETE FROM ` + name + ` WHERE ctid = ANY(ARRAY(SELECT ctid FROM ` + name + ` WHERE ` + where + ` LIMIT $2))`
		var n int64
		if table == model.RetentionAlarms {
			// 随被清理的告警在同一语句中同步清理附件对象回收队列与部件告警状态引用。
			err = r.db.WithContext(ctx).Raw(`WITH d AS (`+batch+` RETURNING tenant_id, id, body->'attachments' AS att),
c AS (DELETE FROM component_alarm_state s USING d WHERE s.tenant_id = d.tenant_id AND s.body->>'alarmId' = d.id),
q AS (INSERT INTO object_cleanup(bucket, object_key)
  SELECT '`+model.AlarmAttachmentBucket+`', d.tenant_id || '/alarms/' || d.id || '/' || (a->>'id')
  FROM d CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(d.att) = 'array' THEN d.att ELSE '[]'::jsonb END) a
  ON CONFLICT DO NOTHING)
SELECT count(*) FROM d`, args...).Row().Scan(&n)
		} else {
			res := r.db.WithContext(ctx).Exec(batch, args...)
			err = res.Error
			n = res.RowsAffected
		}
		if err != nil {
			return deleted, err
		}
		if deleted += n; deleted >= int64(limit) {
			break
		}
	}
	return deleted, nil
}
