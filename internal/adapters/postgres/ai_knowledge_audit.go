package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func (r *Repository) SaveAIAnalysis(ctx context.Context, v model.AIAnalysis) error {
	b, _ := json.Marshal(v)
	return r.db.WithContext(ctx).Exec(`INSERT INTO alarm_ai_analysis(tenant_id,alarm_id,knowledge_scope,body) VALUES($1,$2,$3,$4) ON CONFLICT(tenant_id,alarm_id,knowledge_scope) DO UPDATE SET body=excluded.body,created_at=now()`,
		v.TenantID, v.AlarmID, v.KnowledgeScope, b).Error
}

func (r *Repository) GetAIAnalysis(ctx context.Context, tenant, id, knowledgeScope string) (model.AIAnalysis, error) {
	v, err := queryJSONOne[model.AIAnalysis](ctx, r.db, `SELECT body FROM alarm_ai_analysis WHERE tenant_id=$1 AND alarm_id=$2 AND knowledge_scope=$3`, tenant, id, knowledgeScope)
	if err == nil {
		v.KnowledgeScope = knowledgeScope // 迁移前的记录正文中没有该字段，以列值为准。
	}
	return v, err
}

func (r *Repository) CreateAlarmAnalysisJob(ctx context.Context, v model.AlarmAnalysisJob) (bool, error) {
	b, _ := json.Marshal(v)
	var created bool
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 每条告警及知识范围仅保留最新任务；运行中任务上的部分唯一索引可使并发启动自动变为无操作。
		if err := tx.Where("tenant_id = ? AND alarm_id = ? AND knowledge_scope = ? AND status <> ?", v.TenantID, v.AlarmID, v.KnowledgeScope, "running").
			Delete(&alarmAnalysisJobRow{}).Error; err != nil {
			return err
		}
		res := tx.Exec(`INSERT INTO alarm_analysis_job(tenant_id,id,alarm_id,knowledge_scope,status,started_at,updated_at,body) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`,
			v.TenantID, v.ID, v.AlarmID, v.KnowledgeScope, v.Status, v.StartedAt, v.UpdatedAt, b)
		if res.Error != nil {
			return res.Error
		}
		created = res.RowsAffected == 1
		return nil
	})
	return created, err
}

func (r *Repository) UpdateRunningAlarmAnalysisJob(ctx context.Context, v model.AlarmAnalysisJob) (bool, error) {
	b, _ := json.Marshal(v)
	res := r.db.WithContext(ctx).Model(&alarmAnalysisJobRow{}).
		Where("tenant_id = ? AND id = ? AND status = ?", v.TenantID, v.ID, "running").
		Updates(map[string]any{"status": v.Status, "updated_at": v.UpdatedAt, "body": json.RawMessage(b)})
	return res.Error == nil && res.RowsAffected == 1, res.Error
}

func (r *Repository) LatestAlarmAnalysisJob(ctx context.Context, tenant, alarmID, knowledgeScope string) (model.AlarmAnalysisJob, error) {
	return queryJSONOne[model.AlarmAnalysisJob](ctx, r.db, `SELECT body FROM alarm_analysis_job WHERE tenant_id=$1 AND alarm_id=$2 AND knowledge_scope=$3 ORDER BY started_at DESC, updated_at DESC LIMIT 1`, tenant, alarmID, knowledgeScope)
}

func (r *Repository) SaveKnowledgeDoc(ctx context.Context, v model.KnowledgeDoc) error {
	if v.Tags == nil {
		v.Tags = []string{}
	}
	b, _ := json.Marshal(v.Metadata)
	return r.db.WithContext(ctx).Exec(`INSERT INTO ai_knowledge_doc(id,tenant_id,workflow_id,product_id,category,tags,object_bucket,object_key,filename,status,metadata) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(id) DO UPDATE SET workflow_id=excluded.workflow_id,product_id=excluded.product_id,category=excluded.category,tags=excluded.tags,status=excluded.status,metadata=excluded.metadata`,
		v.ID, v.TenantID, v.WorkflowID, v.ProductID, v.Category, pgTextArray(v.Tags), v.ObjectBucket, v.ObjectKey, v.Filename, v.Status, b).Error
}

func (r *Repository) ListKnowledgeDocs(ctx context.Context, tenant string) ([]model.KnowledgeDoc, error) {
	return r.queryKnowledgeDocs(ctx, `SELECT id,tenant_id,coalesce(workflow_id,''),coalesce(product_id,''),coalesce(category,''),coalesce(tags,'{}'),object_bucket,object_key,filename,status,metadata,(extract(epoch from created_at)*1000)::bigint FROM ai_knowledge_doc WHERE tenant_id=$1 ORDER BY created_at DESC,id DESC`, tenant)
}

func (r *Repository) GetKnowledgeDoc(ctx context.Context, tenant, id string) (model.KnowledgeDoc, error) {
	docs, err := r.queryKnowledgeDocs(ctx, `SELECT id,tenant_id,coalesce(workflow_id,''),coalesce(product_id,''),coalesce(category,''),coalesce(tags,'{}'),object_bucket,object_key,filename,status,metadata,(extract(epoch from created_at)*1000)::bigint FROM ai_knowledge_doc WHERE tenant_id=$1 AND id=$2`, tenant, id)
	if err != nil {
		return model.KnowledgeDoc{}, err
	}
	if len(docs) == 0 {
		return model.KnowledgeDoc{}, model.ErrNotFound
	}
	return docs[0], nil
}

// ListAllKnowledgeDocs 仅用于知识库索引重建，在切换 Embedding 模型后重新向量化所有租户的文档。
func (r *Repository) ListAllKnowledgeDocs(ctx context.Context) ([]model.KnowledgeDoc, error) {
	return r.queryKnowledgeDocs(ctx, `SELECT id,tenant_id,coalesce(workflow_id,''),coalesce(product_id,''),coalesce(category,''),coalesce(tags,'{}'),object_bucket,object_key,filename,status,metadata,(extract(epoch from created_at)*1000)::bigint FROM ai_knowledge_doc ORDER BY created_at,id`)
}

// knowledgeIndexLock 为知识库索引咨询锁：索引重建独占持有，单文档索引任务共享持有。
const knowledgeIndexLock = 728194603

// TryKnowledgeReindexLock 持有会话级独占咨询锁，确保同一时刻只有一个 API 副本重建共享知识库索引，且不会并发运行文档索引任务。
func (r *Repository) TryKnowledgeReindexLock(ctx context.Context) (func(), bool, error) {
	return r.tryAdvisoryLock(ctx, `SELECT pg_try_advisory_lock($1)`, `SELECT pg_advisory_unlock($1)`)
}

// TryKnowledgeDocumentLock 以共享方式持有同一咨询锁，允许各副本并发索引文档，但在全量重建期间互斥等待。
func (r *Repository) TryKnowledgeDocumentLock(ctx context.Context) (func(), bool, error) {
	return r.tryAdvisoryLock(ctx, `SELECT pg_try_advisory_lock_shared($1)`, `SELECT pg_advisory_unlock_shared($1)`)
}

func (r *Repository) tryAdvisoryLock(ctx context.Context, lock, unlock string) (func(), bool, error) {
	sqlDB, err := r.db.DB()
	if err != nil {
		return nil, false, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return nil, false, err
	}
	var locked bool
	if err = conn.QueryRowContext(ctx, lock, int64(knowledgeIndexLock)).Scan(&locked); err != nil || !locked {
		_ = conn.Close()
		return nil, false, err
	}
	return func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, unlock, int64(knowledgeIndexLock))
		_ = conn.Close()
	}, true, nil
}

func (r *Repository) queryKnowledgeDocs(ctx context.Context, query string, args ...any) ([]model.KnowledgeDoc, error) {
	rows, err := r.db.WithContext(ctx).Raw(query, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.KnowledgeDoc{}
	for rows.Next() {
		var v model.KnowledgeDoc
		var tags pgTextArray
		var metadata []byte
		if err = rows.Scan(&v.ID, &v.TenantID, &v.WorkflowID, &v.ProductID, &v.Category, &tags, &v.ObjectBucket, &v.ObjectKey, &v.Filename, &v.Status, &metadata, &v.CreatedAt); err != nil {
			return nil, err
		}
		v.Tags = nonNil([]string(tags))
		if len(metadata) > 0 {
			if err = json.Unmarshal(metadata, &v.Metadata); err != nil {
				return nil, err
			}
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (r *Repository) ListKnowledgeDocsPage(ctx context.Context, tenant string, limit, offset int) ([]model.KnowledgeDoc, int, error) {
	limit, offset = normalizePage(limit, offset)
	var total int64
	if err := r.db.WithContext(ctx).Model(&aiKnowledgeDocRow{}).Where("tenant_id = ?", tenant).Count(&total).Error; err != nil {
		return nil, 0, err
	}
	items, err := r.queryKnowledgeDocs(ctx, `SELECT id,tenant_id,coalesce(workflow_id,''),coalesce(product_id,''),coalesce(category,''),coalesce(tags,'{}'),object_bucket,object_key,filename,status,metadata,(extract(epoch from created_at)*1000)::bigint FROM ai_knowledge_doc WHERE tenant_id=$1 ORDER BY created_at DESC,id DESC LIMIT $2 OFFSET $3`, tenant, limit, offset)
	return items, int(total), err
}

// KnowledgeDocSummary 在数据库内聚合统计，避免总数受当前分页影响；分块数仅统计已索引文档。
func (r *Repository) KnowledgeDocSummary(ctx context.Context, tenant string) (model.KnowledgeSummary, error) {
	var v model.KnowledgeSummary
	err := r.db.WithContext(ctx).Raw(`SELECT count(*),
  count(*) FILTER (WHERE status='INDEXED'),
  count(*) FILTER (WHERE status='INDEX_FAILED'),
  coalesce(sum(CASE WHEN status='INDEXED' AND jsonb_typeof(metadata->'chunks')='number' THEN (metadata->>'chunks')::numeric END),0)::bigint,
  coalesce(sum(CASE WHEN jsonb_typeof(metadata->'size')='number' THEN (metadata->>'size')::numeric END),0)::bigint
FROM ai_knowledge_doc WHERE tenant_id=$1`, tenant).Row().Scan(&v.Documents, &v.Indexed, &v.Failed, &v.Chunks, &v.Bytes)
	return v, err
}

func (r *Repository) SaveWorkflowKnowledgeBinding(ctx context.Context, v model.WorkflowKnowledgeBinding) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO ai_workflow_knowledge_binding(tenant_id,workflow_id,body) VALUES($1,$2,$3) ON CONFLICT(tenant_id,workflow_id) DO UPDATE SET body=excluded.body,updated_at=now()`, v.TenantID, v.WorkflowID, b).Error
}

func (r *Repository) GetWorkflowKnowledgeBinding(ctx context.Context, tenant, workflowID string) (model.WorkflowKnowledgeBinding, error) {
	v, err := queryJSONOne[model.WorkflowKnowledgeBinding](ctx, r.db, `SELECT body FROM ai_workflow_knowledge_binding WHERE tenant_id=$1 AND workflow_id=$2`, tenant, workflowID)
	if errors.Is(err, model.ErrNotFound) {
		return v, nil
	}
	return v, err
}

const replayQuotaLock int64 = 728194605

func replayActive(status string) bool {
	return status == "PENDING" || status == "RUNNING"
}

func (r *Repository) SaveReplay(ctx context.Context, v model.ReplayRequest) error {
	b, _ := json.Marshal(v)
	return r.db.WithContext(ctx).Create(&replayTaskRow{ID: v.ID, TenantID: v.TenantID, Status: v.Status, Body: b}).Error
}

const expireStaleReplaySQL = `UPDATE replay_task
SET status = CASE WHEN COALESCE((body->>'cancelRequested')::boolean, false) THEN 'CANCELLED' ELSE 'INTERRUPTED' END,
    body = jsonb_set(
      jsonb_set(
        body,
        '{status}',
        to_jsonb(CASE WHEN COALESCE((body->>'cancelRequested')::boolean, false) THEN 'CANCELLED'::text ELSE 'INTERRUPTED'::text END),
        true
      ),
      '{completedAt}',
      to_jsonb($2::bigint),
      true
    ),
    updated_at = now()
WHERE ($3 = '' OR id = $3)
  AND status IN ('PENDING', 'RUNNING')
  AND GREATEST(
        COALESCE((body->>'heartbeatAt')::bigint, 0),
        COALESCE((body->>'createdAt')::bigint, (EXTRACT(EPOCH FROM created_at) * 1000)::bigint)
      ) < $1`

func (r *Repository) ReserveReplay(ctx context.Context, req model.ReplayRequest, maxPerTenant, maxTotal int, now, staleBefore int64) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`SELECT pg_advisory_xact_lock($1)`, replayQuotaLock).Error; err != nil {
			return err
		}
		if err := tx.Exec(expireStaleReplaySQL, staleBefore, now, "").Error; err != nil {
			return err
		}
		var totalActive, tenantActive int
		if err := tx.Raw(`SELECT COUNT(*), COUNT(*) FILTER (WHERE tenant_id=$1) FROM replay_task WHERE status IN ('PENDING', 'RUNNING')`, req.TenantID).Row().Scan(&totalActive, &tenantActive); err != nil {
			return err
		}
		if (maxPerTenant > 0 && tenantActive >= maxPerTenant) || (maxTotal > 0 && totalActive >= maxTotal) {
			return model.ErrReplayBusy
		}
		b, err := json.Marshal(req)
		if err != nil {
			return err
		}
		return tx.Create(&replayTaskRow{ID: req.ID, TenantID: req.TenantID, Status: req.Status, Body: b}).Error
	})
}

func (r *Repository) UpdateReplayProgress(ctx context.Context, req model.ReplayRequest) (bool, error) {
	var cancelRequested bool
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row replayTaskRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("status", "body").
			Where("id = ?", req.ID).
			First(&row).Error
		if isNoRows(err) {
			return model.ErrNotFound
		}
		if err != nil {
			return err
		}
		var existing model.ReplayRequest
		if err := json.Unmarshal(row.Body, &existing); err != nil {
			return err
		}
		if row.Status == "INTERRUPTED" || row.Status == "CANCELLED" || existing.Status == "INTERRUPTED" || existing.Status == "CANCELLED" {
			cancelRequested = true
			return nil
		}
		if existing.CancelRequested {
			req.CancelRequested = true
			if req.CancelRequestedAt == 0 {
				req.CancelRequestedAt = existing.CancelRequestedAt
			}
		}
		cancelRequested = req.CancelRequested
		out, err := json.Marshal(req)
		if err != nil {
			return err
		}
		return tx.Exec(`UPDATE replay_task SET status=$2,body=$3,updated_at=now() WHERE id=$1`, req.ID, req.Status, out).Error
	})
	return cancelRequested, err
}

func (r *Repository) RequestReplayCancel(ctx context.Context, tenant, id string, now, staleBefore int64) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row replayTaskRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("tenant_id", "status", "body", "created_at").
			Where("id = ?", id).
			First(&row).Error
		if isNoRows(err) {
			return model.ErrNotFound
		}
		if err != nil {
			return err
		}
		if row.TenantID != tenant {
			return model.ErrNotFound
		}
		var existing model.ReplayRequest
		if err := json.Unmarshal(row.Body, &existing); err != nil {
			return err
		}
		if existing.TenantID != "" && existing.TenantID != tenant {
			return model.ErrNotFound
		}
		if !replayActive(row.Status) {
			return model.ErrReplayNotRunning
		}
		existing.CancelRequested = true
		if existing.CancelRequestedAt == 0 {
			existing.CancelRequestedAt = now
		}
		last := max(existing.HeartbeatAt, existing.CreatedAt)
		if last == 0 {
			last = row.CreatedAt.UnixMilli()
		}
		if last < staleBefore {
			existing.Status = "CANCELLED"
			existing.CompletedAt = now
		} else if existing.Status == "" {
			existing.Status = row.Status
		}
		out, err := json.Marshal(existing)
		if err != nil {
			return err
		}
		return tx.Exec(`UPDATE replay_task SET status=$2,body=$3,updated_at=now() WHERE id=$1`, id, existing.Status, out).Error
	})
}

func (r *Repository) ExpireStaleReplay(ctx context.Context, id string, now, staleBefore int64) error {
	return r.db.WithContext(ctx).Exec(expireStaleReplaySQL, staleBefore, now, id).Error
}

func (r *Repository) GetReplay(ctx context.Context, id string) (model.ReplayRequest, error) {
	return queryJSONOne[model.ReplayRequest](ctx, r.db, `SELECT body FROM replay_task WHERE id=$1`, id)
}

func (r *Repository) ListReplays(ctx context.Context, tenant string, limit int) ([]model.ReplayRequest, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	return queryJSON[model.ReplayRequest](ctx, r.db, limit, `SELECT body FROM replay_task WHERE tenant_id=$1 ORDER BY created_at DESC, id DESC LIMIT $2`, tenant, limit)
}

func (r *Repository) SaveAudit(ctx context.Context, v model.AuditLog) error {
	b, err := json.Marshal(v.Details)
	if err != nil {
		return fmt.Errorf("marshal audit log details: %w", err)
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO audit_log(id,tenant_id,actor,action,target_type,target_id,details,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
		v.ID, v.TenantID, v.Actor, v.Action, v.TargetType, v.TargetID, b, v.CreatedAt).Error
}

func (r *Repository) ListAudits(ctx context.Context, f ports.AuditFilter) ([]model.AuditLog, int, error) {
	where := []string{"tenant_id=$1"}
	args := []any{f.TenantID}
	add := func(expr string, v any) {
		args = append(args, v)
		where = append(where, fmt.Sprintf(expr, len(args)))
	}
	if f.Actor != "" {
		add("actor=$%d", f.Actor)
	}
	if f.Action != "" {
		add("action=$%d", f.Action)
	}
	if f.TargetType != "" {
		add("target_type=$%d", f.TargetType)
	}
	if f.TargetID != "" {
		add("target_id=$%d", f.TargetID)
	}
	if f.Start > 0 {
		add("created_at>=$%d", f.Start)
	}
	if f.End > 0 {
		add("created_at<=$%d", f.End)
	}
	cond := strings.Join(where, " AND ")
	var total int
	if err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM audit_log WHERE `+cond, args...).Row().Scan(&total); err != nil {
		return nil, 0, err
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	offset := max(f.Offset, 0)
	args = append(args, limit, offset)
	rows, err := r.db.WithContext(ctx).Raw(fmt.Sprintf(`SELECT id,tenant_id,actor,action,target_type,target_id,details,created_at FROM audit_log WHERE %s ORDER BY created_at DESC, id DESC LIMIT $%d OFFSET $%d`, cond, len(args)-1, len(args)), args...).Rows()
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []model.AuditLog{}
	for rows.Next() {
		var (
			v   model.AuditLog
			raw []byte
		)
		if err = rows.Scan(&v.ID, &v.TenantID, &v.Actor, &v.Action, &v.TargetType, &v.TargetID, &raw, &v.CreatedAt); err != nil {
			return nil, 0, err
		}
		if len(raw) > 0 {
			if err = json.Unmarshal(raw, &v.Details); err != nil {
				return nil, 0, fmt.Errorf("unmarshal audit log %s details: %w", v.ID, err)
			}
		}
		out = append(out, v)
	}
	return out, total, rows.Err()
}

func (r *Repository) SaveAIToolCall(ctx context.Context, v model.AIToolCallLog) error {
	in, err := json.Marshal(v.Input)
	if err != nil {
		return fmt.Errorf("marshal ai tool call input: %w", err)
	}
	outVal := v.Output
	if v.Error != "" {
		outVal = map[string]any{"error": v.Error, "output": v.Output}
	}
	out, err := json.Marshal(outVal)
	if err != nil {
		return fmt.Errorf("marshal ai tool call output: %w", err)
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO ai_tool_call_log(tenant_id,actor,tool,trace_id,input,output,success,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,to_timestamp($8::double precision/1000))`,
		v.TenantID, v.Actor, v.Tool, v.ID, in, out, v.Success, v.CreatedAt).Error
}

func (r *Repository) LoadAIProviderConfig(ctx context.Context) (ports.AIPluginConfig, bool, error) {
	var row aiModelConfigRow
	err := r.db.WithContext(ctx).Select("provider", "model", "config").
		Where("id = ? AND enabled = ?", "__active__", true).
		First(&row).Error
	if isNoRows(err) {
		return ports.AIPluginConfig{}, false, nil
	}
	if err != nil {
		return ports.AIPluginConfig{}, false, err
	}
	var values struct {
		BaseURL        string `json:"baseUrl"`
		APIKey         string `json:"apiKey"`
		MaxTokens      int    `json:"maxTokens"`
		SupportsVision bool   `json:"supportsVision"`
	}
	if len(row.Config) > 0 {
		if err := json.Unmarshal(row.Config, &values); err != nil {
			return ports.AIPluginConfig{}, false, err
		}
	}
	apiKey, err := r.DecryptAISecret(values.APIKey)
	if err != nil {
		return ports.AIPluginConfig{}, false, err
	}
	return ports.AIPluginConfig{Provider: row.Provider, BaseURL: values.BaseURL, Model: row.Model, APIKey: apiKey, MaxTokens: values.MaxTokens, SupportsVision: values.SupportsVision}, true, nil
}

func (r *Repository) SaveAIProviderConfig(ctx context.Context, v ports.AIPluginConfig) error {
	storedKey, err := r.EncryptAISecret(v.APIKey)
	if err != nil {
		return err
	}
	raw, _ := json.Marshal(map[string]any{"baseUrl": v.BaseURL, "apiKey": storedKey, "maxTokens": v.MaxTokens, "supportsVision": v.SupportsVision})
	return r.db.WithContext(ctx).Exec(`
		INSERT INTO ai_model_config(id,tenant_id,provider,model,config,enabled,updated_at)
		VALUES('__active__','__global__',$1,$2,$3,true,now())
		ON CONFLICT(id) DO UPDATE SET tenant_id=EXCLUDED.tenant_id,provider=EXCLUDED.provider,model=EXCLUDED.model,config=EXCLUDED.config,enabled=true,updated_at=now()
	`, v.Provider, v.Model, raw).Error
}

func (r *Repository) ListAIWorkflowManifests(ctx context.Context) ([]ports.StoredAIWorkflowManifest, error) {
	var rows []aiWorkflowManifestRow
	if err := r.db.WithContext(ctx).Select("id", "manifest", "deleted").Order("id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]ports.StoredAIWorkflowManifest, 0, len(rows))
	for _, row := range rows {
		v := ports.StoredAIWorkflowManifest{ID: row.ID, Deleted: row.Deleted}
		if err := json.Unmarshal(row.Manifest, &v.Manifest); err != nil {
			return nil, fmt.Errorf("stored Agent manifest %s is invalid: %w", v.ID, err)
		}
		out = append(out, v)
	}
	return out, nil
}

func (r *Repository) SaveAIWorkflowManifest(ctx context.Context, v ports.StoredAIWorkflowManifest) error {
	raw, err := json.Marshal(v.Manifest)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO ai_workflow_manifest(id,manifest,deleted,updated_at) VALUES($1,$2,$3,now())
		ON CONFLICT(id) DO UPDATE SET manifest=EXCLUDED.manifest,deleted=EXCLUDED.deleted,updated_at=now()`, v.ID, raw, v.Deleted).Error
}

func (r *Repository) Health(ctx context.Context) error {
	sqlDB, err := r.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.PingContext(ctx)
}

func (r *Repository) Close() error {
	if r.marks != nil {
		r.marks.close()
	}
	closeGormDB(r.db)
	return nil
}

func (r *Repository) MarkRawParseResult(ctx context.Context, tenant, id string, receivedAt, at int64, message string) error {
	message = model.SanitizePGText(message)
	if r.marks != nil {
		r.marks.addParsed(tenant, id, receivedAt, at, message)
		return nil
	}
	q, args := withReceivedAt(`UPDATE raw_archive_index SET parse_attempted_at=$3,parse_error=$4 WHERE tenant_id=$1 AND message_id=$2`, []any{tenant, id, at, message}, receivedAt)
	return r.db.WithContext(ctx).Exec(q, args...).Error
}

// withReceivedAt 在已知接收时间时追加分区键条件，使语句只命中 raw_archive_index 的单个按月分区而非扫描全部分区。
func withReceivedAt(q string, args []any, receivedAt int64) (string, []any) {
	if receivedAt <= 0 {
		return q, args
	}
	args = append(args, receivedAt)
	return q + fmt.Sprintf(" AND received_at=$%d", len(args)), args
}

// HasOpenAlarm 读取由触发器维护的活动告警计数器（migration 0012）。
func (r *Repository) HasOpenAlarm(ctx context.Context, tenant, device string) (bool, error) {
	var exists bool
	err := r.db.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM device_open_alarm WHERE tenant_id=$1 AND device_id=$2 AND open_count>0)`, tenant, device).Row().Scan(&exists)
	return exists, err
}

func (r *Repository) LoadDeviceStateWithAlarms(ctx context.Context, tenant, device string) (model.DeviceState, bool, error) {
	var v model.DeviceState
	var body []byte
	var version *int64
	var open bool
	err := r.db.WithContext(ctx).Raw(`SELECT s.body, s.version, EXISTS(SELECT 1 FROM device_open_alarm WHERE tenant_id=$1 AND device_id=$2 AND open_count>0)
FROM (SELECT 1) one LEFT JOIN device_state s ON s.tenant_id=$1 AND s.device_id=$2`, tenant, device).Row().Scan(&body, &version, &open)
	if err != nil {
		return v, false, err
	}
	if version == nil {
		return v, open, model.ErrNotFound
	}
	if err = json.Unmarshal(body, &v); err != nil {
		return v, open, err
	}
	v.Version = *version
	return v, open, nil
}

// CompleteStandardMessage 在同一事务内写入设备状态并标记消息已处理：
// 仅当两步均成功时才提交，因此版本冲突会让消息保持待重试状态，而过期的认领令牌会回滚状态写入。
func (r *Repository) CompleteStandardMessage(ctx context.Context, state *model.DeviceState, tenant, messageID string, token int64) (bool, error) {
	var completed bool
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		mark := `UPDATE standard_message SET processed_at=GREATEST(` + nowMS + `,1),claim_expires_at=0 WHERE tenant_id=$1 AND message_id=$2 AND claim_token=$3 AND processed_at=0`
		var written, marked int64
		var err error
		if state == nil {
			err = tx.Raw(`WITH m AS (`+mark+` RETURNING 1) SELECT 1, (SELECT count(*) FROM m)`, tenant, messageID, token).Row().Scan(&written, &marked)
		} else {
			v := *state
			b, _ := json.Marshal(v)
			write := `UPDATE device_state SET product_id=$6,business_status=$7,last_seen_at=$8,body=$9,offline_check_at=$10,updated_at=now(),version=version+1 WHERE tenant_id=$4 AND device_id=$5 AND version=$11 RETURNING 1`
			if v.Version == 0 {
				write = `INSERT INTO device_state(tenant_id,device_id,product_id,business_status,last_seen_at,body,version,offline_check_at) VALUES($4,$5,$6,$7,$8,$9,1,$10) ON CONFLICT(tenant_id,device_id) DO NOTHING RETURNING 1`
			}
			args := []any{tenant, messageID, token, v.TenantID, v.DeviceID, v.ProductID, v.BusinessStatus, v.LastSeenAt, b, v.OfflineCheckAt()}
			if v.Version != 0 {
				args = append(args, v.Version)
			}
			err = tx.Raw(`WITH s AS (`+write+`), m AS (`+mark+` AND EXISTS (SELECT 1 FROM s) RETURNING 1)
SELECT (SELECT count(*) FROM s), (SELECT count(*) FROM m)`, args...).Row().Scan(&written, &marked)
		}
		if err != nil || written == 0 {
			return err
		}
		if marked == 0 {
			var current int64
			if err = tx.Raw(`SELECT claim_token FROM standard_message WHERE tenant_id=$1 AND message_id=$2`, tenant, messageID).Row().Scan(&current); isNoRows(err) {
				return model.ErrNotFound
			} else if err != nil {
				return err
			}
			return model.ErrStaleClaim
		}
		completed = true
		return nil
	})
	return completed, err
}
