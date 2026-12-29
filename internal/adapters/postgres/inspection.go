package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

// 元数据与有序明细在同一事务内提交；已完成任务不允许覆写。
func (r *Repository) saveInspection(ctx context.Context, v model.HealthInspectionJob, create bool) (bool, error) {
	items := v.Report.Items
	v.Report.ReportID, v.Report.TotalItems, v.Report.Items = v.ID, len(items), nil
	b, err := json.Marshal(v)
	if err != nil {
		return false, err
	}
	var saved bool
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := `UPDATE health_inspection_job SET status=$3,started_at=$4,updated_at=$5,body=$6,checkpoint=CASE WHEN $3='running' THEN checkpoint END WHERE tenant_id=$1 AND id=$2 AND status='running' AND COALESCE((body->>'attempt')::int,0)=COALESCE(($6::jsonb->>'attempt')::int,0)`
		if create {
			query = `INSERT INTO health_inspection_job(tenant_id,id,status,started_at,updated_at,body) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`
		}
		res := tx.Exec(query, v.TenantID, v.ID, v.Status, v.StartedAt, v.UpdatedAt, b)
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		if len(items) > 0 {
			if err := replaceInspectionItems(ctx, tx, v.TenantID, v.ID, !create, items); err != nil {
				return err
			}
		}
		saved = true
		return nil
	})
	return saved, err
}

func replaceInspectionItems(ctx context.Context, tx *gorm.DB, tenant, jobID string, deleteExisting bool, items []model.DeviceHealthItem) error {
	if deleteExisting {
		if err := tx.WithContext(ctx).Where("tenant_id = ? AND job_id = ?", tenant, jobID).Delete(&healthInspectionItemRow{}).Error; err != nil {
			return err
		}
	}
	rows := make([]healthInspectionItemRow, len(items))
	for i := range items {
		body, err := json.Marshal(items[i])
		if err != nil {
			return err
		}
		rows[i] = healthInspectionItemRow{TenantID: tenant, JobID: jobID, Position: i, Body: body}
	}
	return tx.WithContext(ctx).CreateInBatches(rows, 500).Error
}

func (r *Repository) CreateHealthInspectionJob(ctx context.Context, v model.HealthInspectionJob) (bool, error) {
	return r.saveInspection(ctx, v, true)
}

func (r *Repository) UpdateRunningHealthInspectionJob(ctx context.Context, v model.HealthInspectionJob) (bool, error) {
	return r.saveInspection(ctx, v, false)
}

func (r *Repository) LatestHealthInspectionSummary(ctx context.Context, tenant, status string) (model.HealthInspectionJob, error) {
	return queryJSONOne[model.HealthInspectionJob](ctx, r.db, `SELECT body FROM health_inspection_job WHERE tenant_id=$1 AND ($2='' OR status=$2) ORDER BY started_at DESC,updated_at DESC,id DESC LIMIT 1`, tenant, status)
}

func (r *Repository) HealthInspectionPage(ctx context.Context, tenant, id string, limit, offset int) (model.HealthInspectionJob, error) {
	v, err := queryJSONOne[model.HealthInspectionJob](ctx, r.db, `SELECT body FROM health_inspection_job WHERE tenant_id=$1 AND id=$2`, tenant, id)
	if err != nil || limit <= 0 {
		return v, err
	}
	limit = min(limit, 2000)
	offset = max(0, offset)
	items, err := queryJSON[model.DeviceHealthItem](ctx, r.db, limit, `SELECT body FROM health_inspection_item WHERE tenant_id=$1 AND job_id=$2 AND position >= $3 AND position < $3+$4 ORDER BY position`, tenant, id, offset, limit)
	if err != nil {
		return v, err
	}
	v.Report.Items = items
	return v, nil
}

func (r *Repository) TransitionHealthInspectionJob(ctx context.Context, v model.HealthInspectionJob, status string, observed int64) (*model.DeviceHealthReport, bool, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, false, err
	}
	var snapshot []byte
	err = r.db.WithContext(ctx).Raw(`UPDATE health_inspection_job SET status=$3,updated_at=$4,body=$5 WHERE tenant_id=$1 AND id=$2 AND status=$6 AND updated_at=$7 AND ($3<>'running' OR NOT EXISTS(SELECT 1 FROM health_inspection_job other WHERE other.tenant_id=$1 AND other.id<>$2 AND (other.status='running' OR other.started_at > health_inspection_job.started_at))) RETURNING CASE WHEN $3='running' THEN checkpoint END`, v.TenantID, v.ID, v.Status, v.UpdatedAt, body, status, observed).Row().Scan(&snapshot)
	if pgErrorCode(err) == "23505" && strings.Contains(err.Error(), "health_inspection_job_one_running") {
		return nil, false, nil
	}
	if isNoRows(err) {
		return nil, false, nil
	}
	if err != nil || snapshot == nil {
		return nil, err == nil, err
	}
	var report model.DeviceHealthReport
	if err = json.Unmarshal(snapshot, &report); err != nil {
		return nil, false, err
	}
	if len(report.Items) == 0 && report.TotalItems > 0 {
		items, queryErr := queryJSON[model.DeviceHealthItem](ctx, r.db, report.TotalItems, `SELECT body FROM health_inspection_item WHERE tenant_id=$1 AND job_id=$2 ORDER BY position`, v.TenantID, v.ID)
		if queryErr != nil {
			return nil, false, queryErr
		}
		report.Items = items
	}
	return &report, true, nil
}

func (r *Repository) SaveInspectionCheckpoint(ctx context.Context, tenant, id string, attempt int, report model.DeviceHealthReport) (bool, error) {
	if report.TenantID != tenant {
		return false, nil
	}
	items := report.Items
	report.ReportID, report.TotalItems, report.Items = id, len(items), nil
	body, err := json.Marshal(report)
	if err != nil {
		return false, err
	}
	var saved bool
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Exec(`UPDATE health_inspection_job SET checkpoint=$4 WHERE tenant_id=$1 AND id=$2 AND status='running' AND COALESCE((body->>'attempt')::int,0)=$3 AND checkpoint IS NULL`, tenant, id, attempt, body)
		if res.Error != nil || res.RowsAffected != 1 {
			return res.Error
		}
		if len(items) > 0 {
			if err := replaceInspectionItems(ctx, tx, tenant, id, true, items); err != nil {
				return err
			}
		}
		saved = true
		return nil
	})
	return saved, err
}

func (r *Repository) InspectionHistory(ctx context.Context, tenant string, limit, offset int) ([]model.DeviceHealthReport, error) {
	return queryJSON[model.DeviceHealthReport](ctx, r.db, limit, `SELECT (body->'report')-'items'-'aiAdvice' FROM health_inspection_job WHERE tenant_id=$1 AND status='succeeded' ORDER BY started_at DESC,updated_at DESC,id DESC LIMIT $2 OFFSET $3`, tenant, limit, offset)
}

func (r *Repository) DeleteHealthInspectionReport(ctx context.Context, tenant, id string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row healthInspectionJobRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("status").
			Where("tenant_id = ? AND id = ?", tenant, id).
			First(&row).Error
		if isNoRows(err) {
			return model.ErrNotFound
		}
		if err != nil {
			return err
		}
		if row.Status == "running" {
			return fmt.Errorf("巡检任务正在执行中，无法删除")
		}
		if err = tx.Where("tenant_id = ? AND job_id = ?", tenant, id).Delete(&healthInspectionItemRow{}).Error; err != nil {
			return err
		}
		return tx.Where("tenant_id = ? AND id = ?", tenant, id).Delete(&healthInspectionJobRow{}).Error
	})
}
