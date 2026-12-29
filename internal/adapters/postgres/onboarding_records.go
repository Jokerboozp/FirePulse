package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"iot-platform/internal/model"
)

const onboardingColumns = `tenant_id,id,owner_id,kind,status,revision,created_at,updated_at,body`

func rowToOnboardingRecord(row onboardingRecordRow) model.OnboardingRecord {
	return model.OnboardingRecord{
		TenantID:  row.TenantID,
		ID:        row.ID,
		OwnerID:   row.OwnerID,
		Kind:      row.Kind,
		Status:    row.Status,
		Revision:  row.Revision,
		CreatedAt: row.CreatedAt,
		UpdatedAt: row.UpdatedAt,
		Body:      row.Body,
	}
}

func (r *Repository) GetOnboardingRecord(ctx context.Context, tenant, id string) (model.OnboardingRecord, error) {
	var row onboardingRecordRow
	err := r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant, id).First(&row).Error
	if isNoRows(err) {
		return model.OnboardingRecord{}, model.ErrNotFound
	}
	return rowToOnboardingRecord(row), err
}

func (r *Repository) SaveOnboardingRecord(ctx context.Context, v model.OnboardingRecord, expected int64) (model.OnboardingRecord, error) {
	if v.TenantID == "" || v.ID == "" || v.OwnerID == "" || v.Kind == "" || expected < 0 || !json.Valid(v.Body) {
		return v, errors.New("invalid onboarding record")
	}
	now := time.Now().UnixMilli()
	var saved model.OnboardingRecord
	var err error
	if expected == 0 {
		err = r.db.WithContext(ctx).Raw(`INSERT INTO onboarding_record (`+onboardingColumns+`) VALUES($1,$2,$3,$4,$5,1,$6,$6,$7) ON CONFLICT DO NOTHING RETURNING `+onboardingColumns,
			v.TenantID, v.ID, v.OwnerID, v.Kind, v.Status, now, []byte(v.Body),
		).Row().Scan(&saved.TenantID, &saved.ID, &saved.OwnerID, &saved.Kind, &saved.Status, &saved.Revision, &saved.CreatedAt, &saved.UpdatedAt, &saved.Body)
	} else {
		err = r.db.WithContext(ctx).Raw(`UPDATE onboarding_record SET status=$5,revision=revision+1,updated_at=$6,body=$7 WHERE tenant_id=$1 AND id=$2 AND owner_id=$3 AND kind=$4 AND revision=$8 RETURNING `+onboardingColumns,
			v.TenantID, v.ID, v.OwnerID, v.Kind, v.Status, now, []byte(v.Body), expected,
		).Row().Scan(&saved.TenantID, &saved.ID, &saved.OwnerID, &saved.Kind, &saved.Status, &saved.Revision, &saved.CreatedAt, &saved.UpdatedAt, &saved.Body)
	}
	if isNoRows(err) {
		return saved, model.ErrOnboardingChanged
	}
	return saved, err
}

func (r *Repository) ListOnboardingRecords(ctx context.Context, tenant, owner, kind string, limit, offset int) ([]model.OnboardingRecord, int, error) {
	if tenant == "" {
		return nil, 0, errors.New("onboarding tenant is required")
	}
	limit, offset = normalizePage(limit, offset)
	q := r.db.WithContext(ctx).Model(&onboardingRecordRow{}).Where("tenant_id = ?", tenant)
	if owner != "" {
		q = q.Where("owner_id = ?", owner)
	}
	if kind != "" {
		q = q.Where("kind = ?", kind)
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	order := "updated_at DESC, id"
	if strings.HasPrefix(kind, "device-batch-row:") {
		order = "id"
	}
	var rows []onboardingRecordRow
	if err := q.Order(order).Limit(limit).Offset(offset).Find(&rows).Error; err != nil {
		return nil, 0, err
	}
	out := make([]model.OnboardingRecord, len(rows))
	for i, row := range rows {
		out[i] = rowToOnboardingRecord(row)
	}
	return out, int(total), nil
}

func (r *Repository) ListPendingOnboardingRecords(ctx context.Context, kind string, limit int) ([]model.OnboardingRecord, error) {
	limit, _ = normalizePage(limit, 0)
	var rows []onboardingRecordRow
	if err := r.db.WithContext(ctx).
		Where("kind = ? AND status IN ?", kind, []string{"INITIALIZING", "QUEUED", "RUNNING"}).
		Order("updated_at, id").
		Limit(limit).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]model.OnboardingRecord, len(rows))
	for i, row := range rows {
		out[i] = rowToOnboardingRecord(row)
	}
	return out, nil
}
