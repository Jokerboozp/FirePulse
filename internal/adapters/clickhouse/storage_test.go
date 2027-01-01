package clickhouse

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"iot-platform/internal/config"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
)

func TestReplayReplacesDerivedData(t *testing.T) {
	addr := os.Getenv("IOT_TEST_CLICKHOUSE_ADDR")
	if addr == "" {
		t.Skip("IOT_TEST_CLICKHOUSE_ADDR is not set")
	}
	ctx := t.Context()
	admin, err := clickhouse.Open(&clickhouse.Options{Addr: []string{addr}})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	db := fmt.Sprintf("fp_test_%d", time.Now().UnixNano())
	if err = admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := admin.Exec(ctx, "DROP DATABASE "+db+" SYNC"); err != nil {
			t.Error(err)
		}
	}()
	r, err := Open(ctx, config.Plane{CHDatabase: db, CHUser: "default", Shards: []string{addr}, RawDays: 7, TelemetryDays: 30, TraceDays: 14}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.CloseShards()
	c := r.shards[0]
	now := time.Now().UnixMilli()
	row := func(id string, ts int64, value float64) core.Decoded {
		return core.Decoded{
			Raw:     model.RawMessage{TenantID: "t", DeviceID: "d", MessageID: id, ReceivedAt: now, ProtocolVersion: "1", Payload: []byte("{}")},
			Index:   model.RawArchiveIndex{TenantID: "t", DeviceID: "d", MessageID: id, ReceivedAt: now, ArchivedAt: now, Parsed: true, Parser: "v1"},
			Message: &model.StandardMessage{TenantID: "t", DeviceID: "d", MessageID: "m-" + id, RawMessageID: id, Timestamp: ts, Properties: map[string]any{"temp": value}},
		}
	}
	first := row("r", now, 10)
	if err := write(ctx, c, []core.Decoded{first}); err != nil {
		t.Fatal(err)
	}
	first.Recovered = true
	companion := row("other", now, 5)
	check := func(ts int64, value float64) {
		t.Helper()
		v := row("r", ts, value)
		v.Replay, v.Recovered = true, true
		v.Raw.ProtocolVersion, v.Index.Parser, v.Index.ArchivedAt = "2", "v2", now+1
		want := 2
		if value == 0 {
			v.Message, v.Index.Parsed, v.Index.ParseError = nil, false, "failed"
			want = 1
		}
		if err := write(ctx, c, []core.Decoded{first, v, companion}); err != nil {
			t.Fatal(err)
		}
		companion.Recovered = true
		idx, err := r.GetRawIndex(ctx, "t", "r")
		if err != nil || idx.ArchivedAt != now || idx.Parser != "v2" || idx.Parsed != v.Index.Parsed || idx.ParseError != v.Index.ParseError {
			t.Fatalf("index=%+v err=%v", idx, err)
		}
		raw, err := r.GetRaw(ctx, idx)
		if err != nil || raw.ProtocolVersion != "1" {
			t.Fatalf("original protocol=%q err=%v", raw.ProtocolVersion, err)
		}
		msgs, count, err := r.ListDeviceMessages(ctx, "t", "d", "", 10, 0)
		if err != nil || count != want {
			t.Fatalf("got %d messages, want %d err=%v", count, want, err)
		}
		for _, m := range msgs {
			if m.RawMessageID == "r" && (value == 0 || m.Timestamp != ts || m.Properties["temp"] != value) {
				t.Fatalf("unexpected telemetry: %+v", m)
			}
		}
		var total float64
		var samples uint64
		if err := c.QueryRow(ctx, "SELECT sum(total),sum(samples) FROM fp_telemetry_hourly_local").Scan(&total, &samples); err != nil || total != 5+value || samples != uint64(want) {
			t.Fatalf("hourly total=%v samples=%d err=%v", total, samples, err)
		}
	}
	check(now, 20)
	check(now, 20)
	check(now-7200000, 30)
	check(now, 0)
	check(now, 40)

	// 已过期或不存在的原文回放不得阻断批次提交。
	expired := row("expired-raw", now-8*86400000, 15)
	expired.Replay = true
	if err := write(ctx, c, []core.Decoded{expired}); err != nil {
		t.Fatalf("expired raw replay should not fail batch: %v", err)
	}
	// ExistingRaw 应识别已落库的原文键，供分区恢复跳过重复副作用。
	found, err := r.ExistingRaw(ctx, []model.RawMessage{first.Raw, expired.Raw})
	if err != nil {
		t.Fatal(err)
	}
	if !found[[3]string{"t", "d", "r"}] || found[[3]string{"t", "d", "expired-raw"}] {
		t.Fatalf("unexpected ExistingRaw result: %+v", found)
	}
}
