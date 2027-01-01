package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/go-faster/city"
	"iot-platform/internal/config"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
	"slices"
	"strings"
	"sync"
	"time"
)

type Repository struct {
	ports.Repository
	shards []clickhouse.Conn
}

func Open(ctx context.Context, p config.Plane, base ports.Repository) (*Repository, error) {
	r := &Repository{Repository: base}
	ddl := append([]string{}, schema...)
	for i, d := range map[int]int{0: p.RawDays, 1: p.TelemetryDays, 2: p.TelemetryDays, 4: p.TraceDays} {
		ddl[i] = fmt.Sprintf(ddl[i], d)
	}
	if p.Cluster != "" {
		for _, table := range []string{"fp_raw_message", "fp_telemetry", "fp_telemetry_hourly", "fp_flow_trace"} {
			ddl = append(ddl, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %[1]s AS %[1]s_local ENGINE=Distributed('%[2]s',currentDatabase(),'%[1]s_local',cityHash64(concat(tenant,':',device)))", table, p.Cluster))
		}
	}
	for _, shard := range p.Shards {
		replicas := strings.Split(shard, "|")
		options := clickhouse.Options{Addr: replicas, Auth: clickhouse.Auth{Database: p.CHDatabase, Username: p.CHUser, Password: p.CHPassword}, Compression: &clickhouse.Compression{Method: clickhouse.CompressionLZ4}, DialTimeout: 5 * time.Second, MaxOpenConns: 8, MaxIdleConns: 4}
		for _, addr := range replicas {
			setup := options
			setup.Addr = []string{addr}
			if err := createTables(ctx, setup, ddl, len(replicas) > 1); err != nil {
				r.CloseShards()
				return nil, fmt.Errorf("schema %s: %w", addr, err)
			}
		}
		c, err := clickhouse.Open(&options)
		if err != nil {
			r.CloseShards()
			return nil, err
		}
		r.shards = append(r.shards, c)
	}
	return r, nil
}
func (r *Repository) CloseShards() {
	for _, c := range r.shards {
		c.Close()
	}
}
func shard(t, d string, n int) int          { return int(city.CH64([]byte(t+":"+d)) % uint64(n)) }
func (r *Repository) shard(t, d string) int { return shard(t, d, len(r.shards)) }

func write(ctx context.Context, c clickhouse.Conn, rows []core.Decoded) error {
	// 回放仅针对已归档的原文。先写完本批新数据，再按消费顺序批量修正，
	// 避免实时上报与回放交错时为每条报文单独重建小时统计。
	var replay []core.Decoded
	n := 0
	for i := range rows {
		if rows[i].Replay {
			replay = append(replay, rows[i])
			continue
		}
		if i != n {
			rows[n] = rows[i]
		}
		n++
	}
	if n > 0 {
		if err := writeRows(ctx, c, rows[:n]); err != nil {
			return err
		}
	}
	for batch := range slices.Chunk(replay, 256) {
		if err := reingest(ctx, c, batch); err != nil {
			return err
		}
	}
	return nil
}

func writeRows(ctx context.Context, c clickhouse.Conn, rows []core.Decoded) error {
	rawDone, err := existing(ctx, c, rows, false)
	if err != nil {
		return err
	}
	stdDone, err := existing(ctx, c, rows, true)
	if err != nil {
		return err
	}
	writeRaw := func() error {
		b, err := c.PrepareBatch(ctx, "INSERT INTO fp_raw_message_local")
		if err != nil {
			return err
		}
		defer b.Abort()
		for _, row := range rows {
			r, x := row.Raw, row.Index
			if rawDone[[3]string{r.TenantID, r.DeviceID, r.MessageID}] {
				continue
			}
			body := row.RawJSON
			if body == "" {
				rawBytes, err := json.Marshal(r)
				if err != nil {
					return err
				}
				body = string(rawBytes)
			}
			idx := row.IdxJSON
			if idx == "" {
				idxBytes, err := json.Marshal(x)
				if err != nil {
					return err
				}
				idx = string(idxBytes)
			}
			status := "FAILED"
			if row.Message != nil {
				status = "PARSED"
			}
			if err = b.Append(r.TenantID, r.DeviceID, r.ProductID, r.MessageID, r.ReceivedAt, r.Protocol, r.PayloadFormat, status, x.ParsedMessageType, x.Parser, idx, body); err != nil {
				return err
			}
		}
		if b.Rows() == 0 {
			return b.Abort()
		}
		return b.Send()
	}
	writeTel := func() error {
		t, err := c.PrepareBatch(ctx, "INSERT INTO fp_telemetry_local")
		if err != nil {
			return err
		}
		defer t.Abort()
		for _, row := range rows {
			m := row.Message
			if m == nil || stdDone[[3]string{m.TenantID, m.DeviceID, m.MessageID}] {
				continue
			}
			body := row.MsgJSON
			if body == "" {
				msgBytes, err := json.Marshal(m)
				if err != nil {
					return err
				}
				body = string(msgBytes)
			}
			nums := make(map[string]float64, len(m.Properties))
			for k, v := range m.Properties {
				if f, ok := v.(float64); ok {
					nums[k] = f
				}
			}
			if err = t.Append(m.TenantID, m.DeviceID, m.ProductID, m.MessageID, m.RawMessageID, m.Timestamp, string(m.MessageType), nums, body); err != nil {
				return err
			}
		}
		if t.Rows() == 0 {
			return t.Abort()
		}
		return t.Send()
	}
	var wg sync.WaitGroup
	var rawErr, telErr error
	wg.Go(func() { rawErr = writeRaw() })
	wg.Go(func() { telErr = writeTel() })
	wg.Wait()
	if rawErr != nil {
		return rawErr
	}
	return telErr
}
func (r *Repository) PutRaw(context.Context, model.RawMessage) (model.RawArchiveIndex, error) {
	return model.RawArchiveIndex{}, fmt.Errorf("use distributed ingest")
}

const hourlySelect = `SELECT tenant,device,k AS property,toStartOfHour(toDateTime(intDiv(ts,1000))) AS hour,min(v) AS lo,max(v) AS hi,sum(v) AS total,count() AS samples`
const hourlyGroup = ` ARRAY JOIN mapKeys(props) AS k,mapValues(props) AS v GROUP BY tenant,device,property,hour`

var schema = []string{
	`CREATE TABLE IF NOT EXISTS fp_raw_message_local(tenant String,device String,product String,id String,ts Int64,protocol String,format String,status LowCardinality(String),kind String,parser String,idx String,body String CODEC(ZSTD),INDEX idx_msg_id id TYPE bloom_filter(0.01) GRANULARITY 2,INDEX idx_parse_status status TYPE set(8) GRANULARITY 2) ENGINE=ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime(intDiv(ts,1000))) ORDER BY (tenant,device,ts,id) TTL toDateTime(intDiv(ts,1000))+INTERVAL %d DAY`,
	`CREATE TABLE IF NOT EXISTS fp_telemetry_local(tenant String,device String,product String,id String,raw_id String,ts Int64,kind LowCardinality(String),props Map(String,Float64),body String CODEC(ZSTD),INDEX idx_raw_id raw_id TYPE bloom_filter(0.01) GRANULARITY 2,INDEX idx_msg_id id TYPE bloom_filter(0.01) GRANULARITY 2) ENGINE=ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime(intDiv(ts,1000))) ORDER BY (tenant,device,ts,id) TTL toDateTime(intDiv(ts,1000))+INTERVAL %d DAY`,
	`CREATE TABLE IF NOT EXISTS fp_telemetry_hourly_local(tenant String,device String,property String,hour DateTime,lo SimpleAggregateFunction(min,Float64),hi SimpleAggregateFunction(max,Float64),total SimpleAggregateFunction(sum,Float64),samples SimpleAggregateFunction(sum,UInt64)) ENGINE=AggregatingMergeTree ORDER BY (tenant,device,property,hour) TTL hour+INTERVAL %d DAY`,
	`CREATE MATERIALIZED VIEW IF NOT EXISTS fp_telemetry_hourly_mv TO fp_telemetry_hourly_local AS ` + hourlySelect + ` FROM fp_telemetry_local` + hourlyGroup,
	`CREATE TABLE IF NOT EXISTS fp_flow_trace_local(tenant String,device String,flow String,ts Int64,body String) ENGINE=MergeTree ORDER BY (tenant,flow,device,ts) TTL toDateTime(intDiv(ts,1000))+INTERVAL %d DAY`,
}

// After reassignment an offset may be replayed after only one of the two
// inserts succeeded. Check the two tables independently. ReplacingMergeTree
// alone cannot undo a second contribution to the hourly materialized view.
func existing(ctx context.Context, c clickhouse.Conn, rows []core.Decoded, telemetry bool) (map[[3]string]bool, error) {
	table := "fp_raw_message_local"
	if telemetry {
		table = "fp_telemetry_local"
	}
	keys := map[string][]string{}
	out := map[[3]string]bool{}
	for _, v := range rows {
		if !v.Recovered || v.Replay {
			continue
		}
		id := v.Raw.MessageID
		if telemetry {
			if v.Message == nil {
				continue
			}
			id = v.Message.MessageID
		}
		keys[v.Raw.TenantID] = append(keys[v.Raw.TenantID], id)
	}
	for t, ids := range keys {
		batch, e := ext.NewTable("recovery_ids", ext.Column("id", "String"))
		if e != nil {
			return nil, e
		}
		for _, id := range ids {
			if e = batch.Append(id); e != nil {
				return nil, e
			}
		}
		rs, e := c.Query(clickhouse.Context(ctx, clickhouse.WithExternalTable(batch)), "SELECT device,id FROM "+table+" WHERE tenant=? AND id IN (SELECT id FROM recovery_ids)", t)
		if e != nil {
			return nil, e
		}
		for rs.Next() {
			var d, id string
			if e = rs.Scan(&d, &id); e != nil {
				rs.Close()
				return nil, e
			}
			out[[3]string{t, d, id}] = true
		}
		rs.Close()
		if e = rs.Err(); e != nil {
			return nil, e
		}
	}
	return out, nil
}

// ExistingRaw 返回已归档到 fp_raw_message_local 的原始报文键集合，
// 供分区恢复重投时跳过已执行过的告警与规则副作用。
func (r *Repository) ExistingRaw(ctx context.Context, raws []model.RawMessage) (map[[3]string]bool, error) {
	out := map[[3]string]bool{}
	if len(raws) == 0 || len(r.shards) == 0 {
		return out, nil
	}
	byShard := make([]map[string][]string, len(r.shards))
	for _, raw := range raws {
		s := r.shard(raw.TenantID, raw.DeviceID)
		if byShard[s] == nil {
			byShard[s] = map[string][]string{}
		}
		byShard[s][raw.TenantID] = append(byShard[s][raw.TenantID], raw.MessageID)
	}
	for s, keys := range byShard {
		for t, ids := range keys {
			batch, e := ext.NewTable("recovery_ids", ext.Column("id", "String"))
			if e != nil {
				return nil, e
			}
			for _, id := range ids {
				if e = batch.Append(id); e != nil {
					return nil, e
				}
			}
			rs, e := r.shards[s].Query(clickhouse.Context(ctx, clickhouse.WithExternalTable(batch)), "SELECT device,id FROM fp_raw_message_local WHERE tenant=? AND id IN (SELECT id FROM recovery_ids)", t)
			if e != nil {
				return nil, e
			}
			for rs.Next() {
				var d, id string
				if e = rs.Scan(&d, &id); e != nil {
					rs.Close()
					return nil, e
				}
				out[[3]string{t, d, id}] = true
			}
			rs.Close()
			if e = rs.Err(); e != nil {
				return nil, e
			}
		}
	}
	return out, nil
}
func (r *Repository) Health(ctx context.Context) error {
	if err := r.Repository.Health(ctx); err != nil {
		return err
	}
	for _, c := range r.shards {
		if err := c.Ping(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Replicated engines use the Keeper path and replica name configured by the
// server. Each replica needs its own local materialized view.
func createTables(ctx context.Context, opt clickhouse.Options, ddl []string, replicated bool) error {
	c, err := clickhouse.Open(&opt)
	if err != nil {
		return err
	}
	defer c.Close()
	for _, q := range ddl {
		if replicated && strings.Contains(q, "MergeTree") {
			q = strings.Replace(q, "ENGINE=", "ENGINE=Replicated", 1)
		}
		if err := c.Exec(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
