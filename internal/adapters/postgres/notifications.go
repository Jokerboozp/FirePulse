package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/devicescope"
	"iot-platform/internal/notify"
)

// NotificationStore 实现 notify.Store 接口。
func (r *Repository) NotificationStore() notify.Store { return notificationStore{r} }

type notificationStore struct{ r *Repository }

func (s notificationStore) ListChannels(ctx context.Context, tenant string) ([]notify.Channel, error) {
	rows, err := s.r.db.WithContext(ctx).Raw(`SELECT body,version,updated_at,secret<>'' FROM notification_channel WHERE tenant_id=$1 ORDER BY body->>'name',id`, tenant).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []notify.Channel{}
	for rows.Next() {
		var c notify.Channel
		var body []byte
		if err = rows.Scan(&body, &c.Version, &c.UpdatedAt, &c.SecretSet); err != nil {
			return nil, err
		}
		version, updated, set := c.Version, c.UpdatedAt, c.SecretSet
		if err = json.Unmarshal(body, &c); err != nil {
			return nil, err
		}
		c.Version, c.UpdatedAt, c.SecretSet = version, updated, set
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s notificationStore) GetChannel(ctx context.Context, tenant, id string) (notify.Channel, string, error) {
	var row notificationChannelRow
	err := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant, id).First(&row).Error
	if isNoRows(err) {
		return notify.Channel{}, "", notify.ErrNotFound
	}
	if err != nil {
		return notify.Channel{}, "", err
	}
	var c notify.Channel
	if err = json.Unmarshal(row.Body, &c); err != nil {
		return c, "", err
	}
	c.Version, c.UpdatedAt, c.SecretSet = row.Version, row.UpdatedAt, row.Secret != ""
	return c, row.Secret, nil
}

func (s notificationStore) SaveChannel(ctx context.Context, c notify.Channel, sealed *string) (notify.Channel, error) {
	now := time.Now().UnixMilli()
	c.SecretSet = false
	body, err := json.Marshal(c)
	if err != nil {
		return c, err
	}
	var version int64
	var set bool
	if c.Version == 0 {
		secret := ""
		if sealed != nil {
			secret = *sealed
		}
		err = s.r.db.WithContext(ctx).Raw(`INSERT INTO notification_channel(tenant_id,id,body,secret,version,updated_at) VALUES($1,$2,$3,$4,1,$5) ON CONFLICT DO NOTHING RETURNING version, secret<>''`, c.TenantID, c.ID, body, secret, now).Row().Scan(&version, &set)
	} else {
		err = s.r.db.WithContext(ctx).Raw(`UPDATE notification_channel SET body=$3, secret=COALESCE($4,secret), version=version+1, updated_at=$5 WHERE tenant_id=$1 AND id=$2 AND version=$6 RETURNING version, secret<>''`, c.TenantID, c.ID, body, sealed, now, c.Version).Row().Scan(&version, &set)
	}
	if isNoRows(err) {
		return c, notify.ErrConflict
	}
	if err != nil {
		return c, err
	}
	c.Version, c.UpdatedAt, c.SecretSet = version, now, set
	return c, nil
}

func (s notificationStore) DeleteChannel(ctx context.Context, tenant, id string) error {
	res := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant, id).Delete(&notificationChannelRow{})
	if res.Error == nil && res.RowsAffected == 0 {
		return notify.ErrNotFound
	}
	return res.Error
}

func decodePolicy(body []byte, version, updated int64) (notify.Policy, error) {
	var p notify.Policy
	err := json.Unmarshal(body, &p)
	p.Version, p.UpdatedAt = version, updated
	return p, err
}

func (s notificationStore) ListPolicies(ctx context.Context, tenant string) ([]notify.Policy, error) {
	rows, err := s.r.db.WithContext(ctx).Raw(`SELECT body,version,updated_at FROM notification_policy WHERE tenant_id=$1 ORDER BY body->>'name',id`, tenant).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []notify.Policy{}
	for rows.Next() {
		var body []byte
		var version, updated int64
		if err = rows.Scan(&body, &version, &updated); err != nil {
			return nil, err
		}
		p, err := decodePolicy(body, version, updated)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s notificationStore) GetPolicy(ctx context.Context, tenant, id string) (notify.Policy, error) {
	var row notificationPolicyRow
	err := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant, id).First(&row).Error
	if isNoRows(err) {
		return notify.Policy{}, notify.ErrNotFound
	}
	if err != nil {
		return notify.Policy{}, err
	}
	return decodePolicy(row.Body, row.Version, row.UpdatedAt)
}

func (s notificationStore) SavePolicy(ctx context.Context, p notify.Policy) (notify.Policy, error) {
	now := time.Now().UnixMilli()
	body, err := json.Marshal(p)
	if err != nil {
		return p, err
	}
	var version int64
	if p.Version == 0 {
		err = s.r.db.WithContext(ctx).Raw(`INSERT INTO notification_policy(tenant_id,id,body,version,updated_at) VALUES($1,$2,$3,1,$4) ON CONFLICT DO NOTHING RETURNING version`, p.TenantID, p.ID, body, now).Row().Scan(&version)
	} else {
		err = s.r.db.WithContext(ctx).Raw(`UPDATE notification_policy SET body=$3, version=version+1, updated_at=$4 WHERE tenant_id=$1 AND id=$2 AND version=$5 RETURNING version`, p.TenantID, p.ID, body, now, p.Version).Row().Scan(&version)
	}
	if isNoRows(err) {
		return p, notify.ErrConflict
	}
	if err != nil {
		return p, err
	}
	p.Version, p.UpdatedAt = version, now
	return p, nil
}

func (s notificationStore) DeletePolicy(ctx context.Context, tenant, id string) error {
	res := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant, id).Delete(&notificationPolicyRow{})
	if res.Error == nil && res.RowsAffected == 0 {
		return notify.ErrNotFound
	}
	return res.Error
}

func (s notificationStore) EnqueueTasks(ctx context.Context, tasks []notify.Task) (int, error) {
	if len(tasks) == 0 {
		return 0, nil
	}
	rows := make([]notificationTaskRow, len(tasks))
	for i, t := range tasks {
		rows[i] = notificationTaskRow{
			TenantID: t.TenantID, AlarmID: t.AlarmID, PolicyID: t.PolicyID, PolicyName: t.PolicyName,
			Stage: t.Stage, Kind: t.Kind, ChannelID: t.ChannelID, Status: t.Status,
			NextAt: t.NextAt, CreatedAt: t.CreatedAt, Recipients: json.RawMessage(`[]`),
		}
	}
	if len(rows) <= 500 {
		res := s.r.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&rows)
		return int(res.RowsAffected), res.Error
	}
	var inserted int64
	err := s.r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 500)
		inserted = res.RowsAffected
		return res.Error
	})
	return int(inserted), err
}

const taskColumns = `id,tenant_id,alarm_id,policy_id,policy_name,stage,kind,channel_id,status,attempts,next_at,last_error,recipients,created_at,sent_at,retry_count,retried_by,retried_at,lease_until`

func scanTask(rows *sql.Rows) (notify.Task, error) {
	var t notify.Task
	var recipients []byte
	err := rows.Scan(&t.ID, &t.TenantID, &t.AlarmID, &t.PolicyID, &t.PolicyName, &t.Stage, &t.Kind, &t.ChannelID, &t.Status, &t.Attempts, &t.NextAt, &t.LastError, &recipients, &t.CreatedAt, &t.SentAt, &t.RetryCount, &t.RetriedBy, &t.RetriedAt, &t.LeaseUntil)
	if err == nil {
		err = json.Unmarshal(recipients, &t.Recipients)
	}
	return t, err
}

func (s notificationStore) ClaimDueTasks(ctx context.Context, now, leaseMillis int64, limit int) ([]notify.Task, error) {
	rows, err := s.r.db.WithContext(ctx).Raw(`UPDATE notification_task SET status='SENDING', lease_until=$1::bigint+$2::bigint
WHERE id IN (
  SELECT id FROM notification_task
  WHERE (status='PENDING' AND next_at<=$1) OR (status='SENDING' AND lease_until<=$1)
  ORDER BY next_at LIMIT $3 FOR UPDATE SKIP LOCKED
) RETURNING `+taskColumns, now, leaseMillis, limit).Rows()
	return collectNotificationTasks(rows, err)
}

func (s notificationStore) FinishTask(ctx context.Context, t notify.Task) error {
	if t.Recipients == nil {
		t.Recipients = []string{}
	}
	recipients, _ := json.Marshal(t.Recipients)
	res := s.r.db.WithContext(ctx).Model(&notificationTaskRow{}).
		Where("id = ? AND status = ? AND lease_until = ? AND retry_count = ?", t.ID, "SENDING", t.LeaseUntil, t.RetryCount).
		Updates(map[string]any{
			"status": t.Status, "attempts": t.Attempts, "next_at": t.NextAt,
			"last_error": t.LastError, "recipients": json.RawMessage(recipients),
			"sent_at": t.SentAt, "lease_until": int64(0),
		})
	if res.Error == nil && res.RowsAffected == 0 {
		return notify.ErrConflict
	}
	return res.Error
}

func (s notificationStore) ListAlarmTasks(ctx context.Context, tenant, alarmID string) ([]notify.Task, error) {
	rows, err := s.r.db.WithContext(ctx).Raw(`SELECT `+taskColumns+` FROM notification_task WHERE tenant_id=$1 AND alarm_id=$2 ORDER BY id`, tenant, alarmID).Rows()
	return collectNotificationTasks(rows, err)
}

func (s notificationStore) ListFailedTasks(ctx context.Context, tenant string, before int64, limit int) ([]notify.Task, error) {
	query := `SELECT ` + taskColumns + ` FROM notification_task t WHERE tenant_id=$1 AND status='FAILED' AND ($2::bigint=0 OR id<$2)`
	args := []any{tenant, before, limit}
	if scope, ok := devicescope.FromContext(ctx); ok && !scope.All {
		query += ` AND EXISTS (SELECT 1 FROM alarm_record a WHERE a.tenant_id=t.tenant_id AND a.id=t.alarm_id AND a.device_id=ANY($4::text[]))`
		args = append(args, pgTextArray(scope.DeviceIDs()))
	}
	rows, err := s.r.db.WithContext(ctx).Raw(query+" ORDER BY id DESC LIMIT $3", args...).Rows()
	return collectNotificationTasks(rows, err)
}

func (s notificationStore) RequeueFailedTask(ctx context.Context, tenant, alarm string, id int64, expectedCount int, actor string, now int64) error {
	res := s.r.db.WithContext(ctx).Exec(`UPDATE notification_task SET status='PENDING', attempts=0, next_at=$1, retry_count=retry_count+1, retried_by=$2,retried_at=$1
        WHERE tenant_id=$3 AND alarm_id=$4 AND id=$5 AND status='FAILED' AND retry_count=$6`, now, actor, tenant, alarm, id, expectedCount)
	if res.Error == nil && res.RowsAffected == 0 {
		return notify.ErrConflict
	}
	return res.Error
}

func collectNotificationTasks(rows *sql.Rows, err error) ([]notify.Task, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []notify.Task{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
