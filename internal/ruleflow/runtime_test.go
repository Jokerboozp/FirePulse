package ruleflow

import (
	"context"
	"encoding/json"
	"errors"
	"iot-platform/internal/adapters/memory"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"iot-platform/internal/onboarding"
	"os"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestSpatialDryRunIsolationAndBoundaries(t *testing.T) {
	f := Flow{Tenant: "a", Name: "复合火警", Nodes: []Node{
		{ID: "in", Type: "trigger.telemetry"},
		{ID: "filter", Type: "logic.filter", Config: Config{Expression: "smoke_density >= 0.35 || messageType == 'ALARM_REPORT'"}},
		{ID: "near", Type: "logic.spatial_check", Config: Config{Scope: "SAME_FLOOR", Exclude: true, Within: 60, Condition: "deviceCategory == 'heat_detector' && temperature >= 55"}},
		{ID: "fire", Type: "action.alarm"},
		{ID: "delay", Type: "flow.delay", Config: Config{Duration: 30}},
		{ID: "clip", Type: "action.camera", Config: Config{Mode: "CLIP"}},
	}, Edges: []Edge{{"a", "in", "out", "filter"}, {"b", "filter", "true", "near"}, {"c", "near", "matched", "fire"}, {"d", "fire", "out", "delay"}, {"e", "delay", "out", "clip"}}}
	p, err := Compile(f)
	if err != nil {
		t.Fatal(err)
	}
	if p.Async["fire"] || !p.Async["clip"] || !p.Async["delay"] {
		t.Fatal("invalid fast path")
	}
	s := &Service{}
	in := Frame{Source: "trigger.telemetry", Message: model.StandardMessage{TenantID: "a", DeviceID: "smoke", Properties: map[string]any{"smoke_density": 0.5}}, Location: model.AlarmLocation{BuildingID: "b", FloorID: "f"}, At: 100000}
	heat := in
	heat.Message = model.StandardMessage{TenantID: "other", DeviceID: "heat", Properties: map[string]any{"deviceCategory": "heat_detector", "temperature": 59.0}}
	check := func(want int) {
		t.Helper()
		tr, e := s.DryRun(context.Background(), p, in)
		if e != nil || len(tr) != want {
			t.Fatalf("want %d nodes, got %+v %v", want, tr, e)
		}
	}
	s.remember(heat)
	check(3)
	heat.Message.TenantID = "a"
	heat.Location.FloorID = "other"
	s.remember(heat)
	check(3)
	heat.Location.FloorID = "f"
	heat.At = 1
	s.remember(heat)
	check(3)
	heat.At = in.At
	s.remember(heat)
	check(6)
	f.Edges = append(f.Edges, Edge{"loop", "clip", "out", "filter"})
	if _, e := Compile(f); e == nil {
		t.Fatal("cycle accepted")
	}
	f.Edges = f.Edges[:5]
	f.Nodes[1].Config.Expression = "exec('shell')"
	if _, e := Compile(f); e == nil {
		t.Fatal("function accepted")
	}
	f.Nodes[1].Config.Expression = "temperature >= 45"
	for _, bad := range []string{"https://127.0.0.1/", "https://169.254.169.254/", "https://10.0.0.1/"} {
		f.Nodes[5] = Node{ID: "clip", Type: "action.northbound", Config: Config{URL: bad}}
		if _, e := Compile(f); e == nil {
			t.Fatalf("ssrf webhook %s accepted", bad)
		}
	}
}

func TestLoopGuardSwitchWindowAndTransform(t *testing.T) {
	f := Flow{Tenant: "a", Name: "多级分支与防循环", Nodes: []Node{
		{ID: "t1", Type: "trigger.telemetry"},
		{ID: "sw", Type: "logic.switch", Config: Config{Cases: []string{"temperature >= 75", "temperature >= 55"}}},
		{ID: "win", Type: "logic.window", Config: Config{Expression: "temperature >= 55", Count: 2, Within: 60, Cooldown: 30}},
		{ID: "xf", Type: "flow.transform", Config: Config{Fields: map[string]string{"summary": "{{deviceName}}:{{temperature}}"}}},
		{ID: "al", Type: "action.alarm", Config: Config{Level: "CRITICAL", AlarmType: "FIRE"}},
	}, Edges: []Edge{
		{"e1", "t1", "out", "sw"},
		{"e2", "sw", "case_1", "xf"},
		{"e3", "xf", "out", "al"},
		{"e4", "sw", "case_2", "win"},
		{"e5", "win", "pass", "al"},
	}}
	p, err := Compile(f)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{MaxHops: 3}
	ctx := context.Background()
	high := Frame{Source: "trigger.telemetry", Name: "温感1号", At: 100000, Message: model.StandardMessage{TenantID: "a", DeviceID: "d1", Properties: map[string]any{"temperature": 80.0}}}
	if empty, err := s.DryRun(ctx, p, Frame{Source: "trigger.device_state"}); err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("unmatched trigger must return an empty trace array: %#v err=%v", empty, err)
	}
	tr, err := s.DryRun(ctx, p, high)
	if err != nil || len(tr) != 4 || tr[1].Port != "case_1" || tr[2].Output["summary"] != "温感1号:80" || tr[3].Port != "out" {
		t.Fatalf("switch/transform unexpected: %+v %v", tr, err)
	}
	// Single-pass template rendering must not recursively expand placeholders from property values.
	inject := Frame{Name: "设备A", Message: model.StandardMessage{DeviceID: "d1", Properties: map[string]any{"msg": "{{secret}}", "secret": "LEAK"}}}
	if got := inject.render("val={{msg}}"); got != "val={{secret}}" {
		t.Fatalf("recursive template expansion occurred: %q", got)
	}
	// HopCount >= MaxHops must abort with LOOP_ABORTED.
	high.Hops = 3
	tr, err = s.DryRun(ctx, p, high)
	if err != nil || len(tr) != 4 || tr[3].Port != "LOOP_ABORTED" {
		t.Fatalf("expected LOOP_ABORTED at hop 3, got %+v %v", tr, err)
	}
	// Window count=2 requires 2 hits within 60s, then cooldown suppresses 3rd hit within 30s.
	mid := Frame{Source: "trigger.telemetry", At: 200000, Message: model.StandardMessage{TenantID: "a", DeviceID: "d2", Properties: map[string]any{"temperature": 60.0}}}
	if ok, e := s.window(p, p.ByID["win"], mid, false); e != nil || ok {
		t.Fatalf("first window hit should not pass: %v %v", ok, e)
	}
	mid.At = 210000
	if ok, e := s.window(p, p.ByID["win"], mid, false); e != nil || !ok {
		t.Fatalf("second window hit should pass: %v %v", ok, e)
	}
	mid.At = 220000
	if ok, e := s.window(p, p.ByID["win"], mid, false); e != nil || ok {
		t.Fatalf("cooldown hit should be suppressed: %v %v", ok, e)
	}
}

func BenchmarkStage1HotPath(b *testing.B) {
	f := Flow{Tenant: "a", Name: "热路径基准", Nodes: []Node{
		{ID: "in", Type: "trigger.telemetry"},
		{ID: "filter", Type: "logic.filter", Config: Config{Expression: "temperature >= 75"}},
		{ID: "al", Type: "action.alarm"},
	}, Edges: []Edge{{"e1", "in", "out", "filter"}, {"e2", "filter", "true", "al"}}}
	p, err := Compile(f)
	if err != nil {
		b.Fatal(err)
	}
	s := &Service{}
	plans := map[string][]*Plan{"a": {p}}
	s.plans.Store(&plans)
	msg := model.StandardMessage{TenantID: "a", DeviceID: "d1", MessageType: model.PropertyReport, Properties: map[string]any{"temperature": 24.0}}
	ctx := context.Background()
	b.ResetTimer()
	for b.Loop() {
		if err := s.Dispatch(ctx, msg, "trigger.telemetry", "", "", 0); err != nil {
			b.Fatal(err)
		}
	}
}

func TestDeltaWindowSurvivesShadowSync(t *testing.T) {
	s := &Service{}
	p := &Plan{Flow: Flow{ID: "flow", Tenant: "t", Revision: 1}}
	n := Node{ID: "jump", Type: "logic.window", Config: Config{Property: "temp", Within: 60, Delta: 10}}
	f := Frame{Message: model.StandardMessage{DeviceID: "d", Properties: map[string]any{"temp": 20.0}}, At: time.Now().UnixMilli() - 10000}
	if ok, err := s.window(p, n, f, false); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := s.SyncShadows(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.At += 10000
	f.Message.Properties["temp"] = 40.0
	if ok, err := s.window(p, n, f, false); !ok || err != nil {
		t.Fatal("missed jump", err)
	}
}

func TestDeviceCommandActionRespectsDispatchStatusAndEmptyData(t *testing.T) {
	for _, empty := range []bool{false, true} {
		ctx := t.Context()
		r := memory.NewRepository()
		if err := r.SaveProduct(ctx, model.Product{ID: "p", TenantID: "t", Status: "ENABLED"}); err != nil {
			t.Fatal(err)
		}
		if err := r.SaveManagedDevice(ctx, model.ManagedDevice{ID: "d", TenantID: "t", ProductID: "p", Status: "ENABLED", SecretHash: "test", Connector: "MQTT"}); err != nil {
			t.Fatal(err)
		}
		calls := 0
		svc := &onboarding.Service{Repo: r, PublishCommand: func(context.Context, string, []byte, byte, bool) error {
			calls++
			if !empty {
				return errors.New("broker offline")
			}
			return nil
		}}
		s := &Service{Command: svc.SendCommand}
		data := map[string]any{}
		if !empty {
			data["x"] = 1.0
		}
		n := Node{ID: "n", Type: "action.device_cmd", Config: Config{Device: "d", Command: "read", Data: data}}
		raw, err := json.Marshal(n)
		if err != nil {
			t.Fatal(err)
		}
		var saved Node
		if err := json.Unmarshal(raw, &saved); err != nil {
			t.Fatal(err)
		}
		p, err := Compile(Flow{ID: "f", Name: "f", Tenant: "t", Nodes: []Node{{ID: "s", Type: "trigger.telemetry"}, saved}, Edges: []Edge{{"e", "s", "out", "n"}}})
		if err != nil {
			t.Fatal(err)
		}
		port, err := s.act(ctx, p, saved, &Frame{Message: model.StandardMessage{TenantID: "t", MessageID: "m"}})
		if empty && (port != "success" || err != nil || calls != 1) {
			t.Fatalf("empty data command failed after JSON round-trip: port=%s calls=%d err=%v", port, calls, err)
		}
		if !empty && (port != "fail" || err == nil) {
			t.Fatalf("UNKNOWN command status must take fail branch: port=%s err=%v", port, err)
		}
	}
}

func TestAlarmEventProductFilter(t *testing.T) {
	ctx := t.Context()
	r := memory.NewRepository()
	if err := r.SaveProduct(ctx, model.Product{TenantID: "t", ID: "p", Category: "heat_detector"}); err != nil {
		t.Fatal(err)
	}
	if err := r.SaveManagedDevice(ctx, model.ManagedDevice{TenantID: "t", ID: "d", ProductID: "p"}); err != nil {
		t.Fatal(err)
	}
	s := Service{Engine: &core.Engine{Repo: r}}
	p, err := Compile(Flow{Tenant: "t", Name: "告警联动", Nodes: []Node{{ID: "in", Type: "trigger.alarm_event", Config: Config{Product: "p", Category: "heat_detector"}}, {ID: "out", Type: "action.alarm"}}, Edges: []Edge{{"edge", "in", "out", "out"}}})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		f := s.Frame(ctx, model.StandardMessage{TenantID: "t", DeviceID: "d"}, "trigger.alarm_event", "ACTIVE")
		tr, err := s.DryRun(ctx, p, f)
		if err != nil || len(tr) != 2 {
			t.Fatalf("alarm product: %+v %v", tr, err)
		}
	}
}

func TestCameraFailureSurvivesTaskRetry(t *testing.T) {
	dsn := os.Getenv("IOT_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("IOT_TEST_POSTGRES_DSN not configured")
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	tx := db.Begin()
	defer tx.Rollback()
	if err := tx.Exec(`CREATE TEMP TABLE rule_flow_timer AS SELECT 'job'::text AS id, 1 AS attempts, 0 AS completed_at, '{}'::jsonb AS effects`).Error; err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	repo := memory.NewRepository()
	a, _, err := repo.UpsertAlarm(ctx, model.Alarm{ID: "a", TenantID: "t", DeviceID: "d"})
	if err != nil {
		t.Fatal(err)
	}
	shots := 0
	s := Service{DB: tx, Engine: &core.Engine{Repo: repo, CaptureAlarmSnapshot: func(context.Context, model.Alarm) error {
		shots++
		return errors.New("offline")
	}}}
	frame := Frame{taskID: "job", attempt: 1, AlarmID: a.ID}
	plan := &Plan{Flow: Flow{Tenant: "t"}}
	cam := Node{ID: "cam", Type: "action.camera", Config: Config{Mode: "SNAPSHOT"}}
	for i := 0; i < 2; i++ {
		port, err := s.executeAction(ctx, plan, cam, &frame)
		if port != "out" || err == nil || err.Error() != "offline" || shots != 1 {
			t.Fatalf("camera: port=%s err=%v shots=%d", port, err, shots)
		}
	}
}
