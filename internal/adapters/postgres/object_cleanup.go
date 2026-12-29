package postgres

import (
	"context"

	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) EnqueueObjectCleanup(ctx context.Context, bucket, key string) error {
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).
		Create(&objectCleanupRow{Bucket: bucket, ObjectKey: key}).Error
}

func (r *Repository) PendingObjectCleanups(ctx context.Context, limit int) ([]model.ObjectRef, error) {
	var rows []objectCleanupRow
	if err := r.db.WithContext(ctx).
		Select("bucket", "object_key").
		Order("created_at, bucket, object_key").
		Limit(limit).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]model.ObjectRef, len(rows))
	for i, row := range rows {
		out[i] = model.ObjectRef{Bucket: row.Bucket, Key: row.ObjectKey}
	}
	return out, nil
}

func (r *Repository) FinishObjectCleanup(ctx context.Context, bucket, key string) error {
	return r.db.WithContext(ctx).
		Where("bucket = ? AND object_key = ?", bucket, key).
		Delete(&objectCleanupRow{}).Error
}
