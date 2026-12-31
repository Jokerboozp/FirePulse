package clickhouse

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"github.com/ClickHouse/clickhouse-go/v2"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
	"iot-platform/internal/ruleflow"
	"slices"
	"strings"
)

func query[T any](ctx context.Context, c clickhouse.Conn, q string, args ...any) ([]T, error) {
	rows, err := c.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []T{}
	for rows.Next() {
		var body string
		var v T
		if err = rows.Scan(&body); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(body), &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (r *Repository) targets(t, d string) []clickhouse.Conn {
	if d == "" {
		return r.shards
	}
	return []clickhouse.Conn{r.shards[r.shard(t, d)]}
}
func rawWhere(f ports.RawFilter) (string, []any) {
	q := " FROM fp_raw_message_local FINAL WHERE tenant=?"
	a := []any{f.TenantID}
	add := func(cond string, v any) { q += " AND " + cond; a = append(a, v) }
	for k, v := range map[string]string{"device": f.DeviceID, "product": f.ProductID, "id": f.MessageID, "kind": f.MessageType, "parser": f.Parser, "status": f.ParseStatus} {
		if v != "" {
			add(k+"=?", v)
		}
	}
	for k, v := range map[string]string{"format": f.PayloadFormat, "protocol": f.Protocol} {
		if v != "" {
			add("lower("+k+")=?", strings.ToLower(v))
		}
	}
	if f.Start > 0 {
		add("ts>=?", f.Start)
	}
	if f.End > 0 {
		add("ts<=?", f.End)
	}
	for k, v := range map[string][]string{"device": f.DeviceIDs, "id": f.MessageIDs} {
		if v != nil {
			if len(v) == 0 {
				q += " AND 0"
			} else {
				add(k+" IN (?)", v)
			}
		}
	}
	return q, a
}
func (r *Repository) CountRawIndexes(ctx context.Context, f ports.RawFilter) (int, error) {
	q, a := rawWhere(f)
	total := 0
	for _, c := range r.targets(f.TenantID, f.DeviceID) {
		var n uint64
		if err := c.QueryRow(ctx, "SELECT count()"+q, a...).Scan(&n); err != nil {
			return 0, err
		}
		total += int(n)
		if f.CountLimit > 0 && total >= f.CountLimit {
			return f.CountLimit, nil
		}
	}
	return total, nil
}
func (r *Repository) ListRawIndexes(ctx context.Context, f ports.RawFilter) ([]model.RawArchiveIndex, error) {
	return r.list(ctx, f, false)
}
func (r *Repository) ListRawIndexesAsc(ctx context.Context, f ports.RawFilter) ([]model.RawArchiveIndex, error) {
	return r.list(ctx, f, true)
}
func (r *Repository) list(ctx context.Context, f ports.RawFilter, asc bool) ([]model.RawArchiveIndex, error) {
	q, a := rawWhere(f)
	order, op := " DESC", "<"
	if asc {
		order, op = " ASC", ">"
	}
	if f.After != nil {
		q += " AND (ts,id)" + op + "(?,?)"
		a = append(a, f.After.ReceivedAt, f.After.MessageID)
		f.Offset = 0
	}
	q += " ORDER BY ts" + order + ",id" + order
	if f.Limit > 0 {
		q += fmt.Sprintf(" LIMIT %d", f.Limit+max(f.Offset, 0))
	}
	out := []model.RawArchiveIndex{}
	for _, c := range r.targets(f.TenantID, f.DeviceID) {
		v, err := query[model.RawArchiveIndex](ctx, c, "SELECT idx"+q, a...)
		if err != nil {
			return nil, err
		}
		out = append(out, v...)
	}
	slices.SortFunc(out, func(x, y model.RawArchiveIndex) int {
		if !asc {
			x, y = y, x
		}
		if c := cmp.Compare(x.ReceivedAt, y.ReceivedAt); c != 0 {
			return c
		}
		return cmp.Compare(x.MessageID, y.MessageID)
	})
	out = out[min(len(out), max(f.Offset, 0)):]
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}
func (r *Repository) GetRawIndex(ctx context.Context, t, id string) (model.RawArchiveIndex, error) {
	if id == "" {
		return model.RawArchiveIndex{}, model.ErrNotFound
	}
	v, e := r.ListRawIndexes(ctx, ports.RawFilter{TenantID: t, MessageID: id, Limit: 1})
	if e != nil {
		return model.RawArchiveIndex{}, e
	}
	if len(v) == 0 {
		return model.RawArchiveIndex{}, model.ErrNotFound
	}
	return v[0], nil
}
func (r *Repository) GetRawIndexAt(ctx context.Context, t, id string, _ int64) (model.RawArchiveIndex, error) {
	return r.GetRawIndex(ctx, t, id)
}
func (r *Repository) GetRaw(ctx context.Context, x model.RawArchiveIndex) (model.RawMessage, error) {
	v, e := query[model.RawMessage](ctx, r.shards[r.shard(x.TenantID, x.DeviceID)], "SELECT body FROM fp_raw_message_local FINAL WHERE tenant=? AND device=? AND id=? ORDER BY ts DESC LIMIT 1", x.TenantID, x.DeviceID, x.MessageID)
	if e != nil {
		return model.RawMessage{}, e
	}
	if len(v) == 0 {
		return model.RawMessage{}, model.ErrNotFound
	}
	return v[0], nil
}
func (r *Repository) GetStandardMessagesByRawIDs(ctx context.Context, t string, ids []string) (map[string]model.StandardMessage, error) {
	out := map[string]model.StandardMessage{}
	if len(ids) == 0 {
		return out, nil
	}
	for _, c := range r.shards {
		v, e := query[model.StandardMessage](ctx, c, "SELECT body FROM fp_telemetry_local FINAL WHERE tenant=? AND raw_id IN (?) ORDER BY ts,id", t, ids)
		if e != nil {
			return nil, e
		}
		for _, m := range v {
			out[m.RawMessageID] = m
		}
	}
	return out, nil
}
func (r *Repository) GetStandardMessageByRaw(ctx context.Context, t, id string) (model.StandardMessage, error) {
	v, e := r.GetStandardMessagesByRawIDs(ctx, t, []string{id})
	m, ok := v[id]
	if !ok && e == nil {
		e = model.ErrNotFound
	}
	return m, e
}
func (r *Repository) ListDeviceMessages(ctx context.Context, t, d string, k model.MessageType, l, o int) ([]model.StandardMessage, int, error) {
	c := r.shards[r.shard(t, d)]
	q := " FROM fp_telemetry_local FINAL WHERE tenant=? AND device=?"
	a := []any{t, d}
	if k != "" {
		q += " AND kind=?"
		a = append(a, string(k))
	}
	var n uint64
	if err := c.QueryRow(ctx, "SELECT count()"+q, a...).Scan(&n); err != nil {
		return nil, 0, err
	}
	v, e := query[model.StandardMessage](ctx, c, "SELECT body"+q+" ORDER BY ts DESC,id DESC LIMIT ? OFFSET ?", append(a, max(1, l), max(0, o))...)
	return v, int(n), e
}
func (r *Repository) GetLatestMessage(ctx context.Context, t, d string) (model.StandardMessage, error) {
	v, e := query[model.StandardMessage](ctx, r.shards[r.shard(t, d)], "SELECT body FROM fp_telemetry_local FINAL WHERE tenant=? AND device=? ORDER BY ts DESC,id DESC LIMIT 1", t, d)
	if e != nil {
		return model.StandardMessage{}, e
	}
	if len(v) == 0 {
		return model.StandardMessage{}, model.ErrNotFound
	}
	return v[0], nil
}
func (r *Repository) ListRecentDeviceMessages(ctx context.Context, t string, ids []string, l int) (map[string][]model.StandardMessage, error) {
	out := map[string][]model.StandardMessage{}
	if len(ids) == 0 {
		return out, nil
	}
	for _, c := range r.shards {
		v, e := query[model.StandardMessage](ctx, c, "SELECT body FROM fp_telemetry_local FINAL WHERE tenant=? AND device IN (?) ORDER BY ts DESC,id DESC LIMIT ? BY device", t, ids, l)
		if e != nil {
			return nil, e
		}
		for _, m := range v {
			out[m.DeviceID] = append(out[m.DeviceID], m)
		}
	}
	return out, nil
}
func (r *Repository) PropertyHistory(ctx context.Context, t, d, p string, start, end int64, l int) ([]map[string]any, error) {
	v, _, e := r.PropertyHistoryPage(ctx, t, d, p, start, end, l, 0)
	return v, e
}
func (r *Repository) PropertyHistoryPage(ctx context.Context, t, d, p string, start, end int64, l, o int) ([]map[string]any, int, error) {
	c := r.shards[r.shard(t, d)]
	q := " FROM fp_telemetry_local FINAL WHERE tenant=? AND device=? AND ts>=? AND JSONHas(body,'properties',?)"
	a := []any{t, d, start, p}
	if end > 0 {
		q += " AND ts<=?"
		a = append(a, end)
	}
	var n uint64
	if err := c.QueryRow(ctx, "SELECT count()"+q, a...).Scan(&n); err != nil {
		return nil, 0, err
	}
	if l <= 0 {
		l = 200
	} else if l > 5000 {
		l = 5000
	}
	v, e := query[model.StandardMessage](ctx, c, "SELECT body"+q+" ORDER BY ts DESC,id DESC LIMIT ? OFFSET ?", append(a, l, max(0, o))...)
	slices.Reverse(v)
	out := []map[string]any{}
	for _, m := range v {
		out = append(out, map[string]any{"timestamp": m.Timestamp, "value": m.Properties[p], "messageId": m.MessageID})
	}
	return out, int(n), e
}
func (r *Repository) InspectionSamples(ctx context.Context, t string, ids []string, now int64, telemetry, communication bool) (map[string]model.InspectionSamples, error) {
	out, err := r.Repository.InspectionSamples(ctx, t, ids, now, false, communication)
	if err != nil || !telemetry || len(ids) == 0 {
		return out, err
	}
	for _, c := range r.shards {
		q := "SELECT body FROM fp_telemetry_local FINAL WHERE tenant=? AND device IN (?) AND ts BETWEEN ? AND ? AND JSONLength(body,'properties')>0"
		a := []any{t, ids, now - 604800000, now}
		v, e := query[model.StandardMessage](ctx, c, "("+q+" ORDER BY ts DESC,id DESC LIMIT 20 BY device) UNION DISTINCT ("+q+" AND ts<? ORDER BY ts,id LIMIT 1 BY device,intDiv(?-ts-1,86400000))", append(append(a, a...), now, now)...)
		if e != nil {
			return nil, e
		}
		for _, m := range v {
			x := out[m.DeviceID]
			x.Messages = append(x.Messages, m)
			out[m.DeviceID] = x
		}
	}
	for _, x := range out {
		slices.SortFunc(x.Messages, func(a, b model.StandardMessage) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
	}
	return out, nil
}
func (r *Repository) DeviceReportStats(ctx context.Context, t string, start, end int64) ([]model.DeviceReportStat, error) {
	out := []model.DeviceReportStat{}
	for _, c := range r.shards {
		rows, e := c.Query(ctx, "SELECT device,max(product),toInt64(count()),min(ts),max(ts) FROM fp_telemetry_local FINAL WHERE tenant=? AND ts BETWEEN ? AND ? GROUP BY device", t, start, end)
		if e != nil {
			return nil, e
		}
		for rows.Next() {
			var v model.DeviceReportStat
			if e = rows.Scan(&v.DeviceID, &v.ProductID, &v.Count, &v.FirstAt, &v.LastAt); e != nil {
				rows.Close()
				return nil, e
			}
			out = append(out, v)
		}
		rows.Close()
		if e = rows.Err(); e != nil {
			return nil, e
		}
	}
	return out, nil
}
func (r *Repository) DevicePropertyStats(ctx context.Context, t string, start, end int64, ranges []model.PropertyRange) ([]model.DevicePropertyStat, error) {
	out := []model.DevicePropertyStat{}
	conds := []string{"0"}
	args := []any{}
	for _, rg := range ranges {
		if rg.Min != nil {
			conds = append(conds, "(product=? AND k=? AND v<?)")
			args = append(args, rg.ProductID, rg.Property, *rg.Min)
		}
		if rg.Max != nil {
			conds = append(conds, "(product=? AND k=? AND v>?)")
			args = append(args, rg.ProductID, rg.Property, *rg.Max)
		}
	}
	for _, c := range r.shards {
		rows, e := c.Query(ctx, "SELECT device,max(product),k,toInt64(count()),min(v),max(v),avg(v),stddevPop(v),toInt64(countIf("+strings.Join(conds, " OR ")+")) FROM (SELECT device,product,props FROM fp_telemetry_local FINAL WHERE tenant=? AND ts BETWEEN ? AND ?) ARRAY JOIN mapKeys(props) AS k,mapValues(props) AS v GROUP BY device,k LIMIT 200000", append(args, t, start, end)...)
		if e != nil {
			return nil, e
		}
		for rows.Next() {
			var v model.DevicePropertyStat
			if e = rows.Scan(&v.DeviceID, &v.ProductID, &v.Property, &v.Count, &v.Min, &v.Max, &v.Mean, &v.StdDev, &v.OutOfRange); e != nil {
				rows.Close()
				return nil, e
			}
			out = append(out, v)
		}
		rows.Close()
		if e = rows.Err(); e != nil {
			return nil, e
		}
	}
	return out, nil
}

func (r *Repository) WriteTrace(ctx context.Context, t string, v ruleflow.Trace) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	c := r.shards[r.shard(t, v.Device)]
	return c.AsyncInsert(clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"async_insert_busy_timeout_ms": 20, "async_insert_use_adaptive_busy_timeout": 0})), "INSERT INTO fp_flow_trace_local VALUES (?,?,?,?,?)", false, t, v.Device, v.Flow, v.At, string(b))
}
func (r *Repository) Traces(ctx context.Context, t, id string) ([]ruleflow.Trace, error) {
	out := []ruleflow.Trace{}
	for _, c := range r.shards {
		v, e := query[ruleflow.Trace](ctx, c, "SELECT body FROM fp_flow_trace_local WHERE tenant=? AND (?='' OR flow=?) ORDER BY ts DESC LIMIT 100", t, id, id)
		if e != nil {
			return nil, e
		}
		out = append(out, v...)
	}
	slices.SortFunc(out, func(a, b ruleflow.Trace) int { return cmp.Compare(b.At, a.At) })
	return out[:min(100, len(out))], nil
}
