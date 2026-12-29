package postgres

import (
	"context"
	"encoding/json"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// maxTelemetryStatRows 限制单个租户统计查询返回的单设备属性分组行数上限。
const maxTelemetryStatRows = 200000

func (r *Repository) DevicePropertyStats(ctx context.Context, tenant string, start, end int64, ranges []model.PropertyRange) ([]model.DevicePropertyStat, error) {
	products, properties := make([]string, len(ranges)), make([]string, len(ranges))
	lows, highs := make([]*float64, len(ranges)), make([]*float64, len(ranges))
	for i, rg := range ranges {
		products[i], properties[i], lows[i], highs[i] = rg.ProductID, rg.Property, rg.Min, rg.Max
	}
	rows, err := r.db.WithContext(ctx).Raw(`
 WITH r AS (SELECT * FROM unnest($4::text[], $5::text[], $6::float8[], $7::float8[]) AS r(product_id, property, lo, hi)),
 v AS (
  SELECT m.device_id, m.product_id, p.key AS property, (p.value #>> '{}')::float8 AS v
  FROM standard_message m CROSS JOIN LATERAL jsonb_each(CASE WHEN jsonb_typeof(m.properties) = 'object' THEN m.properties ELSE '{}'::jsonb END) p
  WHERE m.tenant_id=$1 AND m.ts >= $2 AND m.ts <= $3
    AND ($2::bigint <= 0 OR m.created_at >= $2 - 86400000)
    AND ($3::bigint <= 0 OR m.created_at <= $3 + 86400000)
    AND jsonb_typeof(m.properties) = 'object' AND jsonb_typeof(p.value)='number'
 )
 SELECT v.device_id, max(v.product_id), v.property, count(*), min(v.v), max(v.v), avg(v.v), coalesce(stddev_pop(v.v), 0),
  count(*) FILTER (WHERE v.v < r.lo OR v.v > r.hi)
 FROM v LEFT JOIN r ON r.product_id=v.product_id AND r.property=v.property
 GROUP BY v.device_id, v.property
 ORDER BY v.device_id, v.property
 LIMIT $8`, tenant, start, end, pgTextArray(products), pgTextArray(properties), pgFloat64PtrArray(lows), pgFloat64PtrArray(highs), maxTelemetryStatRows).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	stats := []model.DevicePropertyStat{}
	for rows.Next() {
		var v model.DevicePropertyStat
		if err := rows.Scan(&v.DeviceID, &v.ProductID, &v.Property, &v.Count, &v.Min, &v.Max, &v.Mean, &v.StdDev, &v.OutOfRange); err != nil {
			return nil, err
		}
		stats = append(stats, v)
	}
	return stats, rows.Err()
}

func (r *Repository) DeviceReportStats(ctx context.Context, tenant string, start, end int64) ([]model.DeviceReportStat, error) {
	rows, err := r.db.WithContext(ctx).Raw(`SELECT device_id, max(product_id), count(*), min(ts), max(ts) FROM standard_message
 WHERE tenant_id=$1 AND ts >= $2 AND ts <= $3 AND ($2::bigint <= 0 OR created_at >= $2 - 86400000) AND ($3::bigint <= 0 OR created_at <= $3 + 86400000) GROUP BY device_id ORDER BY device_id`, tenant, start, end).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	reports := []model.DeviceReportStat{}
	for rows.Next() {
		var v model.DeviceReportStat
		if err := rows.Scan(&v.DeviceID, &v.ProductID, &v.Count, &v.FirstAt, &v.LastAt); err != nil {
			return nil, err
		}
		reports = append(reports, v)
	}
	return reports, rows.Err()
}

func (r *Repository) ReplaceDeviceSignals(ctx context.Context, tenant string, signals []model.DeviceSignal) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("tenant_id = ?", tenant).Delete(&deviceSignalRow{}).Error; err != nil {
			return err
		}
		if len(signals) == 0 {
			return nil
		}
		rows := make([]deviceSignalRow, len(signals))
		for i, s := range signals {
			b, _ := json.Marshal(s.Evidence)
			if s.Evidence == nil {
				b = []byte("{}")
			}
			rows[i] = deviceSignalRow{
				TenantID:    tenant,
				DeviceID:    s.DeviceID,
				SignalType:  s.SignalType,
				Property:    s.Property,
				ProductID:   s.ProductID,
				Strength:    s.Strength,
				WindowStart: s.WindowStart,
				WindowEnd:   s.WindowEnd,
				Evidence:    b,
				UpdatedAt:   s.UpdatedAt,
			}
		}
		return tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 500).Error
	})
}

func (r *Repository) ListDeviceSignals(ctx context.Context, tenant string, deviceIDs []string, limit int) ([]model.DeviceSignal, error) {
	if limit <= 0 || limit > 5000 {
		limit = 500
	}
	q := r.db.WithContext(ctx).Model(&deviceSignalRow{}).Where("tenant_id = ?", tenant)
	if deviceIDs != nil {
		if len(deviceIDs) == 0 {
			return []model.DeviceSignal{}, nil
		}
		q = q.Where("device_id = ANY(?::text[])", pgTextArray(deviceIDs))
	}
	var rows []deviceSignalRow
	if err := q.Order("strength DESC, device_id, signal_type, property").Limit(limit).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]model.DeviceSignal, len(rows))
	for i, row := range rows {
		v := model.DeviceSignal{
			TenantID:    tenant,
			DeviceID:    row.DeviceID,
			ProductID:   row.ProductID,
			SignalType:  row.SignalType,
			Property:    row.Property,
			Strength:    row.Strength,
			WindowStart: row.WindowStart,
			WindowEnd:   row.WindowEnd,
			UpdatedAt:   row.UpdatedAt,
		}
		_ = json.Unmarshal(row.Evidence, &v.Evidence)
		out[i] = v
	}
	return out, nil
}

func (r *Repository) SignalTenants(ctx context.Context) ([]string, error) {
	var out []string
	if err := r.db.WithContext(ctx).Model(&deviceStateRow{}).
		Distinct("tenant_id").
		Order("tenant_id").
		Pluck("tenant_id", &out).Error; err != nil {
		return nil, err
	}
	if out == nil {
		out = []string{}
	}
	return out, nil
}

var (
	_ ports.DeviceSignalStore    = (*Repository)(nil)
	_ ports.DeviceTelemetryStats = (*Repository)(nil)
)
