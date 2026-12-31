package postgres

import (
	"context"
	"encoding/json"
	"iot-platform/internal/model"
)

func (r *Repository) FlushStates(ctx context.Context, states []model.DeviceState) ([]model.DeviceState, error) {
	bodies := make([]string, len(states))
	versions := make([]int64, len(states))
	checks := make([]int64, len(states))
	for i, v := range states {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		bodies[i] = string(b)
		versions[i] = v.Version
		checks[i] = v.OfflineCheckAt()
	}
	rows, err := r.db.WithContext(ctx).Raw(`WITH updates AS (SELECT b::jsonb AS data,v,c FROM unnest($1::text[],$2::bigint[],$3::bigint[]) AS x(b,v,c))
 UPDATE device_state d SET body=u.data,last_seen_at=(u.data->>'lastSeenAt')::bigint,business_status=u.data->>'businessStatus',offline_check_at=u.c,version=d.version+1,updated_at=now()
 FROM updates u WHERE d.tenant_id=u.data->>'tenantId' AND d.device_id=u.data->>'deviceId' AND d.version=u.v RETURNING d.tenant_id,d.device_id`, pgTextArray(bodies), versions, checks).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	saved := map[string]bool{}
	for rows.Next() {
		var t, d string
		if err = rows.Scan(&t, &d); err != nil {
			return nil, err
		}
		saved[model.DeviceKey(t, d)] = true
	}
	var conflicts []model.DeviceState
	for _, v := range states {
		if !saved[model.DeviceKey(v.TenantID, v.DeviceID)] {
			conflicts = append(conflicts, v)
		}
	}
	return conflicts, rows.Err()
}
