package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func (r *Repository) SaveManagedDevice(ctx context.Context, v model.ManagedDevice) error {
	b, _ := json.Marshal(v)
	return r.db.WithContext(ctx).Exec(`INSERT INTO device_registry(tenant_id,id,product_id,status,access_key,secret_hash,body) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(tenant_id,id) DO UPDATE SET product_id=excluded.product_id,status=excluded.status,access_key=excluded.access_key,secret_hash=excluded.secret_hash,body=excluded.body,updated_at=now()`,
		v.TenantID, v.ID, v.ProductID, v.Status, v.AccessKey, v.SecretHash, b).Error
}

func (r *Repository) scanManagedDevice(row rowScanner) (model.ManagedDevice, error) {
	var v model.ManagedDevice
	var b []byte
	var hash string
	err := row.Scan(&b, &hash)
	if isNoRows(err) {
		return v, model.ErrNotFound
	}
	if err != nil {
		return v, err
	}
	err = json.Unmarshal(b, &v)
	v.SecretHash = hash
	return v, err
}

func (r *Repository) GetManagedDevice(ctx context.Context, tenant, id string) (model.ManagedDevice, error) {
	return r.scanManagedDevice(r.db.WithContext(ctx).Raw(`SELECT body,secret_hash FROM device_registry WHERE tenant_id=$1 AND id=$2`, tenant, id).Row())
}

func (r *Repository) GetManagedDeviceByAccessKey(ctx context.Context, accessKey string) (model.ManagedDevice, error) {
	return r.scanManagedDevice(r.db.WithContext(ctx).Raw(`SELECT body,secret_hash FROM device_registry WHERE access_key=$1`, accessKey).Row())
}

func (r *Repository) queryManagedDevices(ctx context.Context, capHint int, query string, args ...any) ([]model.ManagedDevice, error) {
	rows, err := r.db.WithContext(ctx).Raw(query, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.ManagedDevice, 0, max(0, capHint))
	for rows.Next() {
		v, err := r.scanManagedDevice(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (r *Repository) ListManagedDevices(ctx context.Context, tenant string) ([]model.ManagedDevice, error) {
	return r.queryManagedDevices(ctx, 0, `SELECT body,secret_hash FROM device_registry WHERE tenant_id=$1 ORDER BY updated_at DESC,id DESC`, tenant)
}

func (r *Repository) CountManagedDeviceChildren(ctx context.Context, tenant string, ids []string) (map[string]int, error) {
	return r.CountManagedDeviceChildrenForDevices(ctx, tenant, ids, nil)
}

func (r *Repository) CountManagedDeviceChildrenForDevices(ctx context.Context, tenant string, ids, children []string) (map[string]int, error) {
	counts := make(map[string]int, len(ids))
	if len(ids) == 0 {
		return counts, nil
	}
	rows, err := r.db.WithContext(ctx).Raw(countManagedDeviceChildrenSQL, tenant, pgTextArray(ids), pgTextArray(children)).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var gatewayID string
		var count int
		if err = rows.Scan(&gatewayID, &count); err != nil {
			return nil, err
		}
		counts[gatewayID] = count
	}
	return counts, rows.Err()
}

func (r *Repository) SaveRawIndex(ctx context.Context, v model.RawArchiveIndex) (bool, error) {
	// 主键包含分区键，因此需要显式校验任意月份分区中是否已存在相同的消息 ID。
	res := r.db.WithContext(ctx).Exec(`INSERT INTO raw_archive_index(tenant_id,product_id,device_id,message_id,protocol,payload_format,object_bucket,object_key,object_offset,payload_hash,payload_size,received_at,archived_at,published_at,publish_attempts,last_publish_error)
SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16 WHERE NOT EXISTS (SELECT 1 FROM raw_archive_index WHERE tenant_id=$1 AND message_id=$4) ON CONFLICT DO NOTHING`,
		v.TenantID, v.ProductID, v.DeviceID, v.MessageID, v.Protocol, v.PayloadFormat, v.ObjectBucket, v.ObjectKey, v.ObjectOffset, v.PayloadHash, v.PayloadSize, v.ReceivedAt, v.ArchivedAt, v.PublishedAt, v.PublishAttempts, v.LastPublishError)
	return res.RowsAffected == 1, res.Error
}

func (r *Repository) SaveRawMessage(ctx context.Context, v model.RawMessage) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	res := r.db.WithContext(ctx).Exec(`INSERT INTO raw_message_log(tenant_id,message_id,product_id,device_id,protocol,payload_format,payload_hash,payload_size,received_at,stored_at,body)
SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11 WHERE NOT EXISTS (SELECT 1 FROM raw_message_log WHERE tenant_id=$1 AND message_id=$2) ON CONFLICT DO NOTHING`,
		v.TenantID, v.MessageID, v.ProductID, v.DeviceID, v.Protocol, v.PayloadFormat, v.PayloadHash(), len(v.Payload), v.ReceivedAt, time.Now().UnixMilli(), body)
	if res.Error == nil && res.RowsAffected == 0 {
		existing, getErr := r.GetRawMessage(ctx, v.TenantID, v.MessageID)
		if getErr != nil {
			return getErr
		}
		if existing.PayloadHash() != v.PayloadHash() || existing.DeviceID != v.DeviceID || existing.ProductID != v.ProductID {
			return model.ErrRawConflict
		}
	}
	return res.Error
}

func (r *Repository) GetRawMessage(ctx context.Context, tenant, messageID string) (model.RawMessage, error) {
	return queryJSONOne[model.RawMessage](ctx, r.db, `SELECT body FROM raw_message_log WHERE tenant_id=$1 AND message_id=$2`, tenant, messageID)
}

func (r *Repository) MarkRawPublished(ctx context.Context, tenant, messageID string, receivedAt, publishedAt int64, lastError string) error {
	if r.marks != nil && lastError == "" && publishedAt > 0 {
		r.marks.addPublished(tenant, messageID, receivedAt, publishedAt)
		return nil
	}
	q, args := `UPDATE raw_archive_index SET publish_attempts=publish_attempts+1,last_publish_error=$4,published_at=CASE WHEN $4='' THEN $3 ELSE published_at END WHERE tenant_id=$1 AND message_id=$2`, []any{tenant, messageID, publishedAt, lastError}
	q, args = withReceivedAt(q, args, receivedAt)
	return r.db.WithContext(ctx).Exec(q, args...).Error
}

func (r *Repository) ListPendingRawIndexes(ctx context.Context, limit int) ([]model.RawArchiveIndex, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := r.db.WithContext(ctx).Raw(`SELECT message_id,tenant_id,product_id,device_id,protocol,payload_format,object_bucket,object_key,object_offset,payload_hash,payload_size,received_at,archived_at,published_at,publish_attempts,last_publish_error,parse_attempted_at,parse_error FROM raw_archive_index WHERE published_at=0 AND publish_attempts < $2 AND archived_at < (extract(epoch FROM now())*1000)::bigint - 30000 * power(2, LEAST(publish_attempts, 16))::bigint ORDER BY publish_attempts, archived_at LIMIT $1`, limit, model.MaxRawPublishAttempts).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.RawArchiveIndex{}
	for rows.Next() {
		var v model.RawArchiveIndex
		if err = scanRawIndex(rows, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (r *Repository) CountStalledRawIndexes(ctx context.Context) (int, error) {
	var n int
	err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM raw_archive_index WHERE published_at=0 AND publish_attempts >= $1`, model.MaxRawPublishAttempts).Row().Scan(&n)
	return n, err
}

type rowScanner interface{ Scan(...any) error }

func scanRawIndex(row rowScanner, v *model.RawArchiveIndex) error {
	return row.Scan(&v.MessageID, &v.TenantID, &v.ProductID, &v.DeviceID, &v.Protocol, &v.PayloadFormat, &v.ObjectBucket, &v.ObjectKey, &v.ObjectOffset, &v.PayloadHash, &v.PayloadSize, &v.ReceivedAt, &v.ArchivedAt, &v.PublishedAt, &v.PublishAttempts, &v.LastPublishError, &v.ParseAttemptedAt, &v.ParseError)
}

func (r *Repository) GetRawIndex(ctx context.Context, tenant, messageID string) (model.RawArchiveIndex, error) {
	var v model.RawArchiveIndex
	err := scanRawIndex(r.db.WithContext(ctx).Raw(`SELECT message_id,tenant_id,product_id,device_id,protocol,payload_format,object_bucket,object_key,object_offset,payload_hash,payload_size,received_at,archived_at,published_at,publish_attempts,last_publish_error,parse_attempted_at,parse_error FROM raw_archive_index WHERE tenant_id=$1 AND message_id=$2`, tenant, messageID).Row(), &v)
	if isNoRows(err) {
		return v, model.ErrNotFound
	}
	return v, err
}

func (r *Repository) GetRawIndexAt(ctx context.Context, tenant, messageID string, receivedAt int64) (model.RawArchiveIndex, error) {
	month := markMonth(receivedAt)
	if month.IsZero() {
		return r.GetRawIndex(ctx, tenant, messageID)
	}
	var v model.RawArchiveIndex
	// 常量时间边界让查询规划器仅扫描该消息所在的按月分区。
	err := scanRawIndex(r.db.WithContext(ctx).Raw(`SELECT message_id,tenant_id,product_id,device_id,protocol,payload_format,object_bucket,object_key,object_offset,payload_hash,payload_size,received_at,archived_at,published_at,publish_attempts,last_publish_error,parse_attempted_at,parse_error FROM raw_archive_index r WHERE tenant_id=$1 AND message_id=$2`+monthRange(month), tenant, messageID).Row(), &v)
	if isNoRows(err) {
		// 传入的时间提示可能来自时钟不一致的调用方，未命中时回退为全分区检索。
		return r.GetRawIndex(ctx, tenant, messageID)
	}
	return v, err
}

func (r *Repository) ListRawIndexes(ctx context.Context, f ports.RawFilter) ([]model.RawArchiveIndex, error) {
	return r.listRawIndexesOrdered(ctx, f, false)
}

func (r *Repository) ListRawIndexesAsc(ctx context.Context, f ports.RawFilter) ([]model.RawArchiveIndex, error) {
	return r.listRawIndexesOrdered(ctx, f, true)
}

func (r *Repository) listRawIndexesOrdered(ctx context.Context, f ports.RawFilter, asc bool) ([]model.RawArchiveIndex, error) {
	from, args := rawFilterSQL(f)
	offset := f.Offset
	if f.After != nil {
		args = append(args, f.After.ReceivedAt, f.After.MessageID)
		cmp := "<"
		if asc {
			cmp = ">"
		}
		from += fmt.Sprintf(" AND (r.received_at, r.message_id) %s ($%d, $%d)", cmp, len(args)-1, len(args))
		offset = 0
	}
	q := `SELECT r.message_id,r.tenant_id,r.product_id,r.device_id,r.protocol,r.payload_format,r.object_bucket,r.object_key,r.object_offset,r.payload_hash,r.payload_size,r.received_at,r.archived_at,r.published_at,r.publish_attempts,r.last_publish_error,r.parse_attempted_at,r.parse_error FROM ` + from
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	args = append(args, limit, offset)
	dir := "DESC"
	if asc {
		dir = "ASC"
	}
	q += fmt.Sprintf(" ORDER BY r.received_at %s,r.message_id %s LIMIT $%d OFFSET $%d", dir, dir, len(args)-1, len(args))
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.RawArchiveIndex{}
	for rows.Next() {
		var v model.RawArchiveIndex
		if err := scanRawIndex(rows, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// ResetStandardMessagesByRaw 删除原始消息已生成的标准消息，以便回放 REINGEST 时能够重新认领并干净地重处理。
func (r *Repository) ResetStandardMessagesByRaw(ctx context.Context, tenant, rawID string) error {
	return r.db.WithContext(ctx).Exec(`WITH d AS (DELETE FROM standard_message WHERE tenant_id=$1 AND raw_message_id=$2 RETURNING message_id)
DELETE FROM standard_message_key WHERE tenant_id=$1 AND message_id IN (SELECT message_id FROM d)`, tenant, rawID).Error
}

func (r *Repository) CountRawIndexes(ctx context.Context, f ports.RawFilter) (int, error) {
	from, args := rawFilterSQL(f)
	var total int
	if f.CountLimit > 0 {
		args = append(args, f.CountLimit)
		err := r.db.WithContext(ctx).Raw(fmt.Sprintf("SELECT count(*) FROM (SELECT 1 FROM %s LIMIT $%d) capped", from, len(args)), args...).Row().Scan(&total)
		return total, err
	}
	err := r.db.WithContext(ctx).Raw("SELECT count(*) FROM "+from, args...).Row().Scan(&total)
	return total, err
}

func (r *Repository) SaveStandardMessage(ctx context.Context, v model.StandardMessage) error {
	_, err := r.SaveStandardMessageIfAbsent(ctx, v)
	return err
}

func (r *Repository) SaveStandardMessageIfAbsent(ctx context.Context, v model.StandardMessage) (bool, error) {
	body, props, event, tags, err := r.standardColumns(v)
	if err != nil {
		return false, err
	}
	res := r.db.WithContext(ctx).Exec(`WITH k AS (`+standardKey+`)
INSERT INTO standard_message(tenant_id,message_id,raw_message_id,product_id,device_id,message_type,ts,properties,event,tags,body,created_at)
SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,k.created_at FROM k`,
		v.TenantID, v.MessageID, v.RawMessageID, v.ProductID, v.DeviceID, v.MessageType, v.Timestamp, props, event, tags, body)
	return res.RowsAffected == 1, res.Error
}

const nowMS = `(extract(epoch FROM clock_timestamp())*1000)::bigint`

// standardKey 占用标准消息 ID：standard_message_key 用于仲裁并发插入，
// 而 NOT EXISTS 用于覆盖超出键表保留期的历史 ID（因分区表主键包含 created_at）。
// 成功占用时返回新行的 created_at，否则不返回行。
const standardKey = `INSERT INTO standard_message_key(tenant_id,message_id,created_at)
SELECT $1,$2,` + nowMS + ` WHERE NOT EXISTS (SELECT 1 FROM standard_message WHERE tenant_id=$1 AND message_id=$2)
ON CONFLICT DO NOTHING RETURNING created_at`

func (r *Repository) ClaimStandardMessage(ctx context.Context, v model.StandardMessage, owner string, lease time.Duration) (model.StandardClaim, error) {
	// 新消息通过单条语句同时落库并认领；仅重投消息才需要执行下方的单独认领更新。
	body, props, event, tags, err := r.standardColumns(v)
	if err != nil {
		return model.StandardClaim{}, err
	}
	var token int64
	err = r.db.WithContext(ctx).Raw(`WITH k AS (`+standardKey+`)
INSERT INTO standard_message(tenant_id,message_id,raw_message_id,product_id,device_id,message_type,ts,properties,event,tags,body,claim_owner,claim_token,claim_expires_at,attempts,created_at)
SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,1,`+nowMS+`+$13,1,k.created_at FROM k RETURNING claim_token`,
		v.TenantID, v.MessageID, v.RawMessageID, v.ProductID, v.DeviceID, v.MessageType, v.Timestamp, props, event, tags, body, owner, lease.Milliseconds()).Row().Scan(&token)
	if err == nil {
		return model.StandardClaim{ShouldProcess: true, Created: true, Token: token}, nil
	}
	if !isNoRows(err) {
		return model.StandardClaim{}, err
	}
	created := false
	// 当消息尚未处理且前一次租约已过期，或当前 owner 发起重试认领时，允许接管；
	// 每次认领都会递增令牌（claim_token），从而隔离较早尝试的延迟提交。
	err = r.db.WithContext(ctx).Raw(`UPDATE standard_message SET claim_owner=$3,claim_token=claim_token+1,claim_expires_at=`+nowMS+`+$4,attempts=attempts+1 WHERE tenant_id=$1 AND message_id=$2 AND processed_at=0 AND (claim_expires_at<=`+nowMS+` OR claim_owner=$3) RETURNING claim_token`,
		v.TenantID, v.MessageID, owner, lease.Milliseconds()).Row().Scan(&token)
	if err == nil {
		return model.StandardClaim{ShouldProcess: true, Created: created, Token: token}, nil
	}
	if !isNoRows(err) {
		return model.StandardClaim{}, err
	}
	var processed, remaining int64
	var holder string
	err = r.db.WithContext(ctx).Raw(`SELECT processed_at,claim_owner,claim_expires_at-`+nowMS+` FROM standard_message WHERE tenant_id=$1 AND message_id=$2`, v.TenantID, v.MessageID).Row().Scan(&processed, &holder, &remaining)
	if isNoRows(err) {
		return model.StandardClaim{}, model.ErrNotFound
	}
	if err != nil || processed > 0 {
		return model.StandardClaim{Created: created}, err
	}
	return model.StandardClaim{Created: created, Busy: true, HeldBy: holder, RetryAfter: time.Duration(max(remaining, 1)) * time.Millisecond}, nil
}

// processed_at 以 Unix 毫秒时间戳记录完成时间，0 仍表示待处理；
// 容量校验与备份窗口均将其作为时间戳读取。
func (r *Repository) MarkStandardMessageProcessed(ctx context.Context, tenant, messageID string, token int64) error {
	res := r.db.WithContext(ctx).Exec(`UPDATE standard_message SET processed_at=GREATEST(`+nowMS+`,1),claim_expires_at=0 WHERE tenant_id=$1 AND message_id=$2 AND claim_token=$3 AND processed_at=0`, tenant, messageID, token)
	if res.Error != nil || res.RowsAffected == 1 {
		return res.Error
	}
	var current int64
	if err := r.db.WithContext(ctx).Raw(`SELECT claim_token FROM standard_message WHERE tenant_id=$1 AND message_id=$2`, tenant, messageID).Row().Scan(&current); isNoRows(err) {
		return model.ErrNotFound
	} else if err != nil {
		return err
	}
	return model.ErrStaleClaim
}

func (r *Repository) GetStandardMessageByRaw(ctx context.Context, tenant, rawID string) (model.StandardMessage, error) {
	return queryJSONOne[model.StandardMessage](ctx, r.db, `SELECT body FROM standard_message WHERE tenant_id=$1 AND raw_message_id=$2 ORDER BY ts DESC LIMIT 1`, tenant, rawID)
}

func (r *Repository) GetLatestMessage(ctx context.Context, tenant, device string) (model.StandardMessage, error) {
	return queryJSONOne[model.StandardMessage](ctx, r.db, `SELECT body FROM standard_message WHERE tenant_id=$1 AND device_id=$2 ORDER BY ts DESC LIMIT 1`, tenant, device)
}

func (r *Repository) PropertyHistory(ctx context.Context, tenant, device, property string, start, end int64, limit int) ([]map[string]any, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := r.db.WithContext(ctx).Raw(`SELECT ts, properties -> $3, message_id FROM standard_message WHERE tenant_id=$1 AND device_id=$2 AND jsonb_exists(properties, $3) AND ts >= $4::bigint AND ($4::bigint <= 0 OR created_at >= $4 - 86400000) AND ($5::bigint=0 OR (ts <= $5 AND created_at <= $5 + 86400000)) ORDER BY ts DESC LIMIT $6`,
		tenant, device, property, start, end, limit).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var ts int64
		var raw []byte
		var id string
		if err := rows.Scan(&ts, &raw, &id); err != nil {
			return nil, err
		}
		var value any
		_ = json.Unmarshal(raw, &value)
		out = append(out, map[string]any{"timestamp": ts, "value": value, "messageId": id})
	}
	slices.Reverse(out)
	return out, rows.Err()
}

func (r *Repository) PropertyHistoryPage(ctx context.Context, tenant, device, property string, start, end int64, limit, offset int) ([]map[string]any, int, error) {
	limit, offset = normalizePage(limit, offset)
	where := `WHERE tenant_id=$1 AND device_id=$2 AND jsonb_exists(properties, $3) AND ts >= $4::bigint AND ($4::bigint <= 0 OR created_at >= $4 - 86400000) AND ($5::bigint=0 OR (ts <= $5 AND created_at <= $5 + 86400000))`
	var total int
	if err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM standard_message `+where, tenant, device, property, start, end).Row().Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := r.db.WithContext(ctx).Raw(`SELECT ts, properties -> $3, message_id FROM standard_message `+where+` ORDER BY ts DESC, message_id DESC LIMIT $6 OFFSET $7`, tenant, device, property, start, end, limit, offset).Rows()
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	items := make([]map[string]any, 0, limit)
	for rows.Next() {
		var ts int64
		var raw []byte
		var id string
		if err := rows.Scan(&ts, &raw, &id); err != nil {
			return nil, 0, err
		}
		var value any
		_ = json.Unmarshal(raw, &value)
		items = append(items, map[string]any{"timestamp": ts, "value": value, "messageId": id})
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	slices.Reverse(items)
	return items, total, nil
}

func (r *Repository) UpsertDeviceState(ctx context.Context, v model.DeviceState) error {
	b, _ := json.Marshal(v)
	return r.db.WithContext(ctx).Exec(`INSERT INTO device_state(tenant_id,device_id,product_id,business_status,last_seen_at,body,version,offline_check_at) VALUES($1,$2,$3,$4,$5,$6,1,$7) ON CONFLICT(tenant_id,device_id) DO UPDATE SET product_id=excluded.product_id,business_status=excluded.business_status,last_seen_at=excluded.last_seen_at,body=excluded.body,offline_check_at=excluded.offline_check_at,updated_at=now(),version=device_state.version+1`,
		v.TenantID, v.DeviceID, v.ProductID, v.BusinessStatus, v.LastSeenAt, b, v.OfflineCheckAt()).Error
}

// UpsertDeviceStateIf 在 v.Version 为 0 且记录不存在时执行插入，否则仅在版本匹配 v.Version 时更新。
func (r *Repository) UpsertDeviceStateIf(ctx context.Context, v model.DeviceState) (bool, error) {
	b, _ := json.Marshal(v)
	var query string
	args := []any{v.TenantID, v.DeviceID, v.ProductID, v.BusinessStatus, v.LastSeenAt, b, v.OfflineCheckAt()}
	if v.Version == 0 {
		query = `INSERT INTO device_state(tenant_id,device_id,product_id,business_status,last_seen_at,body,version,offline_check_at) VALUES($1,$2,$3,$4,$5,$6,1,$7) ON CONFLICT(tenant_id,device_id) DO NOTHING`
	} else {
		query = `UPDATE device_state SET product_id=$3,business_status=$4,last_seen_at=$5,body=$6,offline_check_at=$7,updated_at=now(),version=version+1 WHERE tenant_id=$1 AND device_id=$2 AND version=$8`
		args = append(args, v.Version)
	}
	res := r.db.WithContext(ctx).Exec(query, args...)
	return res.Error == nil && res.RowsAffected == 1, res.Error
}

func (r *Repository) GetDeviceState(ctx context.Context, tenant, device string) (model.DeviceState, error) {
	var row deviceStateRow
	err := r.db.WithContext(ctx).Select("body", "version").
		Where("tenant_id = ? AND device_id = ?", tenant, device).
		First(&row).Error
	if isNoRows(err) {
		return model.DeviceState{}, model.ErrNotFound
	}
	if err != nil {
		return model.DeviceState{}, err
	}
	var v model.DeviceState
	err = json.Unmarshal(row.Body, &v)
	v.Version = row.Version
	return v, err
}

func (r *Repository) GetDeviceStateFresh(ctx context.Context, tenant, device string) (model.DeviceState, error) {
	return r.GetDeviceState(ctx, tenant, device)
}

func (r *Repository) ListDeviceStates(ctx context.Context, tenant string) ([]model.DeviceState, error) {
	return queryJSON[model.DeviceState](ctx, r.db, 0, `SELECT body FROM device_state WHERE ($1='' OR tenant_id=$1)`, tenant)
}

// ListOfflineDue 利用 offline_check_at 上的部分索引仅读取已到期状态，避免扫描所有租户的全部设备。
func (r *Repository) ListOfflineDue(ctx context.Context, now int64, limit int) ([]model.DeviceState, error) {
	var rows []deviceStateRow
	if err := r.db.WithContext(ctx).Select("body", "version").
		Where("offline_check_at > 0 AND offline_check_at < ?", now).
		Order("offline_check_at").
		Limit(limit).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]model.DeviceState, 0, len(rows))
	for _, row := range rows {
		var v model.DeviceState
		if err := json.Unmarshal(row.Body, &v); err != nil {
			return nil, err
		}
		v.Version = row.Version
		out = append(out, v)
	}
	return out, nil
}

func (r *Repository) ListDeviceStatesPage(ctx context.Context, tenant string, limit, offset int) ([]model.DeviceState, int, error) {
	return r.ListDeviceStatesForDevicesPage(ctx, tenant, nil, limit, offset)
}

func (r *Repository) ListDeviceStatesForDevicesPage(ctx context.Context, tenant string, ids []string, limit, offset int) ([]model.DeviceState, int, error) {
	limit, offset = normalizePage(limit, offset)
	var total int
	if err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM device_state WHERE tenant_id=$1 AND ($2::text[] IS NULL OR device_id=ANY($2::text[]))`, tenant, pgTextArray(ids)).Row().Scan(&total); err != nil {
		return nil, 0, err
	}
	items, err := queryJSON[model.DeviceState](ctx, r.db, limit, `SELECT body FROM device_state WHERE tenant_id=$1 AND ($2::text[] IS NULL OR device_id=ANY($2::text[])) ORDER BY last_seen_at DESC,device_id LIMIT $3 OFFSET $4`, tenant, pgTextArray(ids), limit, offset)
	return items, total, err
}

func (r *Repository) ListUnregisteredDeviceStatesPage(ctx context.Context, tenant string, limit, offset int) ([]model.DeviceState, int, error) {
	limit, offset = normalizePage(limit, offset)
	where := `WHERE ds.tenant_id=$1 AND NOT EXISTS (SELECT 1 FROM device_registry dr WHERE dr.tenant_id=ds.tenant_id AND dr.id=ds.device_id)`
	var total int
	if err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM device_state ds `+where, tenant).Row().Scan(&total); err != nil {
		return nil, 0, err
	}
	items, err := queryJSON[model.DeviceState](ctx, r.db, limit, `SELECT ds.body FROM device_state ds `+where+` ORDER BY ds.last_seen_at DESC,ds.device_id LIMIT $2 OFFSET $3`, tenant, limit, offset)
	return items, total, err
}

func (r *Repository) CountDeviceStates(ctx context.Context, tenant string, unregisteredOnly bool) (int, int, error) {
	where := `WHERE ds.tenant_id=$1`
	if unregisteredOnly {
		where += ` AND NOT EXISTS (SELECT 1 FROM device_registry dr WHERE dr.tenant_id=ds.tenant_id AND dr.id=ds.device_id)`
	}
	var total, online int
	if err := r.db.WithContext(ctx).Raw(`SELECT count(*),count(*) FILTER (WHERE ds.business_status IN ('ONLINE','ALARM')) FROM device_state ds `+where, tenant).Row().Scan(&total, &online); err != nil {
		return 0, 0, err
	}
	return total, online, nil
}

func (r *Repository) SaveDeviceStateEvent(ctx context.Context, v model.DeviceState) error {
	b, _ := json.Marshal(v)
	return r.db.WithContext(ctx).Exec(`INSERT INTO device_state_event(tenant_id,device_id,business_status,body) VALUES($1,$2,$3,$4)`, v.TenantID, v.DeviceID, v.BusinessStatus, b).Error
}
