package postgres

import (
	"context"
	"errors"
	"time"

	"iot-platform/internal/model"
)

func (r *Repository) AcquireExecutionLease(ctx context.Context, tenant, resource, owner, endpoint string, ttl time.Duration) (model.ExecutionLease, bool, error) {
	var v model.ExecutionLease
	if tenant == "" || resource == "" || owner == "" || ttl < time.Second || ttl > time.Minute {
		return v, false, errors.New("invalid execution lease")
	}
	err := r.db.WithContext(ctx).Raw(`INSERT INTO execution_lease(tenant_id,resource,owner,endpoint,expires_at) VALUES($1,$2,$3,$4,clock_timestamp()+$5*interval '1 millisecond') ON CONFLICT(tenant_id,resource) DO UPDATE SET owner=excluded.owner,endpoint=excluded.endpoint,expires_at=excluded.expires_at,token=CASE WHEN execution_lease.expires_at<=clock_timestamp() THEN execution_lease.token+1 ELSE execution_lease.token END WHERE execution_lease.owner=excluded.owner OR execution_lease.expires_at<=clock_timestamp() RETURNING tenant_id,resource,owner,endpoint,token,(extract(epoch FROM expires_at)*1000)::bigint`,
		tenant, resource, owner, endpoint, ttl.Milliseconds(),
	).Row().Scan(&v.TenantID, &v.Resource, &v.Owner, &v.Endpoint, &v.Token, &v.ExpiresAt)
	if isNoRows(err) {
		return v, false, nil
	}
	return v, err == nil, err
}

func (r *Repository) ReleaseExecutionLease(ctx context.Context, v model.ExecutionLease) error {
	return r.db.WithContext(ctx).Model(&executionLeaseRow{}).
		Where("tenant_id = ? AND resource = ? AND owner = ? AND token = ?", v.TenantID, v.Resource, v.Owner, v.Token).
		Update("expires_at", time.Unix(0, 0).UTC()).Error
}
