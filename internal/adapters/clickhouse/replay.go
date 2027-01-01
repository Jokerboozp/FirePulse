package clickhouse

import (
	"context"
	"encoding/json"

	"github.com/ClickHouse/clickhouse-go/v2"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
)

// reingest 只用于显式回放。保留原始信封和首次归档时间，更新解析结果。
// 同一批中多次回放同一原文时，以消费顺序最后一次的结果为准。
func reingest(ctx context.Context, c clickhouse.Conn, rows []core.Decoded) error {
	type key = [3]string
	latest := make(map[key]core.Decoded, len(rows))
	var ids []clickhouse.GroupSet
	for _, row := range rows {
		r := row.Raw
		k := key{r.TenantID, r.DeviceID, r.MessageID}
		if _, ok := latest[k]; !ok {
			ids = append(ids, clickhouse.GroupSet{Value: []any{k[0], k[1], k[2]}})
		}
		latest[k] = row
	}
	originals, err := c.Query(ctx, "SELECT tenant,device,id,idx,body FROM fp_raw_message_local FINAL WHERE (tenant,device,id) IN (?)", ids)
	if err != nil {
		return err
	}
	defer originals.Close()
	updates := make([]core.Decoded, 0, len(ids))
	updatedIDs := make([]clickhouse.GroupSet, 0, len(ids))
	for originals.Next() {
		var k key
		var idx, body string
		if err = originals.Scan(&k[0], &k[1], &k[2], &idx, &body); err != nil {
			return err
		}
		row := latest[k]
		var original model.RawArchiveIndex
		if err = json.Unmarshal([]byte(idx), &original); err != nil {
			return err
		}
		if original.ReceivedAt != row.Raw.ReceivedAt {
			continue
		}
		original.Parsed, original.ParsedMessageType, original.Parser = row.Index.Parsed, row.Index.ParsedMessageType, row.Index.Parser
		original.ParseAttemptedAt, original.ParseError = row.Index.ParseAttemptedAt, row.Index.ParseError
		row.Index, row.IdxJSON, row.RawJSON = original, "", body
		updates = append(updates, row)
		updatedIDs = append(updatedIDs, clickhouse.GroupSet{Value: []any{k[0], k[1], k[2]}})
	}
	if err = originals.Err(); err != nil {
		return err
	}
	// 原文可能已因 TTL 过期清理，跳过缺失记录以免阻断整个消费分区的位点提交。
	if len(updates) == 0 {
		return nil
	}

	// 重试时即使块内容相同，也需要重新写入已被修正的副本表。
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"insert_deduplicate": 0, "lightweight_deletes_sync": 2}))
	if err = writeRows(ctx, c, updates); err != nil {
		return err
	}

	// ReplacingMergeTree 只能合并相同排序键。改时间、改 ID 或解析失败
	// 均需移除旧结果。先修正小时桶，最后删除旧行，失败重试时仍可定位旧桶。
	telemetry, err := c.Query(ctx, "SELECT tenant,device,raw_id,id,ts,toUInt32(toStartOfHour(toDateTime(intDiv(ts,1000)))) FROM fp_telemetry_local FINAL WHERE (tenant,device,raw_id) IN (?)", updatedIDs)
	if err != nil {
		return err
	}
	defer telemetry.Close()
	var hours, obsolete []clickhouse.GroupSet
	for telemetry.Next() {
		var k key
		var id string
		var ts int64
		var hour uint32
		if err = telemetry.Scan(&k[0], &k[1], &k[2], &id, &ts, &hour); err != nil {
			return err
		}
		hours = append(hours, clickhouse.GroupSet{Value: []any{k[0], k[1], hour}})
		m := latest[k].Message
		if m == nil || m.Timestamp != ts || m.MessageID != id {
			obsolete = append(obsolete, clickhouse.GroupSet{Value: []any{k[0], k[1], k[2], id, ts}})
		}
	}
	if err = telemetry.Err(); err != nil || len(hours) == 0 {
		return err
	}
	if err = c.Exec(ctx, "DELETE FROM fp_telemetry_hourly_local WHERE (tenant,device,toUInt32(hour)) IN (?)", hours); err != nil {
		return err
	}
	const stale = "(tenant,device,raw_id,id,ts) IN (?)"
	source := "SELECT tenant,device,ts,props FROM fp_telemetry_local FINAL WHERE (tenant,device,toUInt32(toStartOfHour(toDateTime(intDiv(ts,1000))))) IN (?)"
	args := []any{hours}
	if len(obsolete) > 0 {
		source += " AND NOT (" + stale + ")"
		args = append(args, obsolete)
	}
	if err = c.Exec(ctx, "INSERT INTO fp_telemetry_hourly_local "+hourlySelect+" FROM ("+source+")"+hourlyGroup, args...); err != nil {
		return err
	}
	if len(obsolete) > 0 {
		return c.Exec(ctx, "DELETE FROM fp_telemetry_local WHERE "+stale, obsolete)
	}
	return nil
}
