package ruleflow

import (
	"context"
	"encoding/json"
	"errors"
	"iot-platform/internal/adapters/local"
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
	f := Frame{Message: model.StandardMessage{DeviceID: "d", Properties: map[string]any{"temp": 20}}, At: time.Now().UnixMilli() - 10000}
	if ok, err := s.window(p, n, f, false); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := s.SyncShadows(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.At += 10000
	f.Message.Properties["temp"] = json.Number("40")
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

func TestNodeREDBidirectionalConversionTransformAndDynamicCmd(t *testing.T) {
	ctx := t.Context()
	orig := Flow{
		ID:          "flow_fire_01",
		Tenant:      "t1",
		Name:        "烟温复合联动",
		Description: "同层复合确认并下发排风",
		Status:      "ENABLED",
		Revision:    3,
		Extras:      []map[string]any{{"id": "c1", "type": "comment", "name": "核心火警链路", "x": 120.0, "y": 40.0}},
		Nodes: []Node{
			{ID: "n_in", Type: "trigger.telemetry", Name: "烟感上报", Position: map[string]float64{"x": 120, "y": 120}, Config: Config{Category: "smoke_detector"}},
			{ID: "n_xf", Type: "flow.transform", Name: "类型保持映射", Position: map[string]float64{"x": 340, "y": 120}, Config: Config{Fields: map[string]string{"tempCopy": "{{temperature}}", "targetFan": "num:2"}}},
			{ID: "n_flt", Type: "logic.filter", Name: "数值二次判断", Position: map[string]float64{"x": 560, "y": 120}, Config: Config{Expression: "tempCopy >= 60 && smoke_density >= 0.3"}},
			{ID: "n_cmd", Type: "action.device_cmd", Name: "触发设备自检", Position: map[string]float64{"x": 780, "y": 120}, Config: Config{Device: "@trigger", Command: "start_fan", Data: map[string]any{"speed": "{{targetFan}}", "dev": "{{deviceId}}"}}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "n_in", Port: "out", Target: "n_xf"},
			{ID: "e2", Source: "n_xf", Port: "out", Target: "n_flt"},
			{ID: "e3", Source: "n_flt", Port: "true", Target: "n_cmd"},
		},
	}
	oldGone := Flow{ID: "flow_deleted", Tenant: "t1", Name: "待删流", Status: "DISABLED", Revision: 1}
	rev, nrItems := ToNodeRED([]Flow{orig, oldGone})
	if rev == "" || len(nrItems) != 7 {
		t.Fatalf("unexpected Node-RED export: rev=%s len=%d", rev, len(nrItems))
	}
	// Simulate deleting oldGone tab in Node-RED editor while deploying orig tab.
	filtered := make([]map[string]any, 0, len(nrItems))
	for _, it := range nrItems {
		if it["id"] == "flow_deleted" || it["z"] == "flow_deleted" {
			continue
		}
		filtered = append(filtered, it)
	}
	toSave, toDelete, err := FromNodeRED("t1", filtered, []Flow{orig, oldGone})
	if err != nil || len(toSave) != 1 || len(toDelete) != 1 || toDelete[0].ID != "flow_deleted" {
		t.Fatalf("FromNodeRED mismatch: save=%d del=%d err=%v", len(toSave), len(toDelete), err)
	}
	round := toSave[0]
	if round.Status != "ENABLED" || round.Revision != 3 || len(round.Extras) != 1 || len(round.Edges) != 3 {
		t.Fatalf("round-trip lost metadata: %+v", round)
	}
	plan, err := Compile(round)
	if err != nil {
		t.Fatalf("compile round-trip flow: %v", err)
	}

	var gotTarget string
	var gotCmd model.DeviceCommand
	svc := &Service{
		Command: func(_ context.Context, _ string, deviceID string, cmd model.DeviceCommand) (model.DeviceCommand, error) {
			gotTarget = deviceID
			gotCmd = cmd
			cmd.Status = "SENT"
			return cmd, nil
		},
	}
	frame := Frame{
		Source:   "trigger.telemetry",
		Category: "smoke_detector",
		Name:     "1层烟感",
		At:       1000,
		Message: model.StandardMessage{
			TenantID:  "t1",
			DeviceID:  "dev_smoke_01",
			MessageID: "m1",
			Properties: map[string]any{
				"temperature":   65.5,
				"smoke_density": 0.42,
			},
		},
	}
	traces, err := svc.DryRun(ctx, plan, frame)
	if err != nil || len(traces) != 4 || traces[2].Port != "true" {
		t.Fatalf("non-destructive typed transform failed downstream filter: %+v err=%v", traces, err)
	}
	port, err := svc.act(ctx, plan, plan.ByID["n_cmd"], &Frame{
		Message: model.StandardMessage{
			TenantID:   "t1",
			DeviceID:   "dev_smoke_01",
			MessageID:  "m1",
			Properties: traces[1].Output,
		},
	})
	if err != nil || port != "success" || gotTarget != "dev_smoke_01" || gotCmd.Data["speed"] != 2.0 || gotCmd.Data["dev"] != "dev_smoke_01" {
		t.Fatalf("dynamic @trigger command failed: port=%s target=%s data=%#v err=%v", port, gotTarget, gotCmd.Data, err)
	}
}

func TestCronScopeSnapshotAndCloseFlowAlarms(t *testing.T) {
	ctx := t.Context()
	repo := memory.NewRepository()
	if err := repo.SaveProduct(ctx, model.Product{TenantID: "t1", ID: "p_smoke", Category: "smoke_detector", Status: "ENABLED"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveManagedDevice(ctx, model.ManagedDevice{TenantID: "t1", ID: "d1", Name: "烟感1", ProductID: "p_smoke", Status: "ENABLED"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveStandardMessage(ctx, model.StandardMessage{
		TenantID:    "t1",
		ProductID:   "p_smoke",
		DeviceID:    "d1",
		MessageID:   "msg_1",
		MessageType: model.PropertyReport,
		Timestamp:   1000,
		Properties:  map[string]any{"battery": 15.0},
	}); err != nil {
		t.Fatal(err)
	}
	eng := core.New(repo, nil, local.NewBus(), local.NewDiscardRealtime(), nil, nil)
	svc := &Service{Engine: eng}

	// Verify dynamic Cron compiles without hardcoded deviceIds and selects matching category devices.
	cronFlow := Flow{
		ID:     "flow_cron_bat",
		Tenant: "t1",
		Name:   "低电量定时巡查",
		Nodes: []Node{
			{ID: "c1", Type: "trigger.cron", Config: Config{Cron: "0 8 * * *", Category: "smoke_detector"}},
			{ID: "f1", Type: "logic.filter", Config: Config{Expression: "battery < 20"}},
			{ID: "a1", Type: "action.alarm", Config: Config{Level: "LOW", AlarmType: "FAULT", Title: "{{deviceName}} 低电量"}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "c1", Port: "out", Target: "f1"},
			{ID: "e2", Source: "f1", Port: "true", Target: "a1"},
		},
	}
	if _, err := Compile(cronFlow); err != nil {
		t.Fatalf("dynamic cron should compile: %v", err)
	}
	var cached []model.ManagedDevice
	loaded := false
	targets, err := svc.cronTargets(ctx, "t1", cronFlow.Nodes[0].Config, &cached, &loaded, map[string]string{})
	if err != nil || len(targets) != 1 || targets[0].ID != "d1" {
		t.Fatalf("unexpected cron targets: %+v err=%v", targets, err)
	}

	// Raise a flow alarm, then verify CloseFlowAlarms recovers it and resets device status.
	alarmRule := model.AlarmRule{TenantID: "t1", ID: "flow_flow_cron_bat_a1", Name: "低电量", Level: "LOW", AlarmType: "FAULT"}
	alarm, err := eng.ApplyFlowAlarm(ctx, 0, alarmRule, model.StandardMessage{
		TenantID:  "t1",
		ProductID: "p_smoke",
		DeviceID:  "d1",
		MessageID: "msg_alarm",
		Timestamp: 2000,
	}, false)
	if err != nil || alarm.ID == "" {
		t.Fatalf("raise flow alarm: %+v err=%v", alarm, err)
	}
	if err := eng.CloseFlowAlarms(ctx, "t1", "flow_cron"); err != nil {
		t.Fatal(err)
	}
	if stillActive, err := repo.GetAlarm(ctx, "t1", alarm.ID); err != nil || stillActive.Status != "ACTIVE" {
		t.Fatalf("overlapping flow prefix recovered another flow's alarm: %v %v", stillActive, err)
	}
	if err := eng.CloseFlowAlarms(ctx, "t1", "flow_cron_bat", "a1"); err != nil {
		t.Fatalf("CloseFlowAlarms: %v", err)
	}
	updated, err := repo.GetAlarm(ctx, "t1", alarm.ID)
	if err != nil || updated.Status != "RECOVERED" {
		t.Fatalf("expected flow alarm RECOVERED, got %+v err=%v", updated, err)
	}
}

func TestNodeREDDeploymentTransaction(t *testing.T) {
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
	if err := tx.Exec(`CREATE TEMP TABLE rule_flow (
		tenant_id text NOT NULL, id text NOT NULL CHECK (id <> 'fail'), revision integer NOT NULL,
		body jsonb NOT NULL, PRIMARY KEY (tenant_id, id))`).Error; err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: tx}
	ctx := t.Context()
	flow := func(tenant, id string) Flow {
		return Flow{Tenant: tenant, ID: id, Name: id, Status: "ENABLED", Nodes: []Node{{ID: "input", Type: "trigger.telemetry"}}}
	}
	saved, rev, err := s.Deploy(ctx, "t", NodeREDRevision(nil), []Flow{flow("t", "a"), flow("t", "b")}, nil)
	if err != nil || len(saved) != 2 || rev != NodeREDRevision(saved) {
		t.Fatalf("initial deployment: %v %v", saved, err)
	}
	if _, err := s.Save(ctx, flow("other", "a")); err != nil {
		t.Fatal(err)
	}
	changed := saved[1]
	changed.Name = "changed"
	// 删除 a、修改 b 后，最后一次插入触发数据库约束失败。
	if _, _, err := s.Deploy(ctx, "t", rev, []Flow{changed, flow("t", "fail")}, saved[:1]); err == nil {
		t.Fatal("expected final insert to fail")
	}
	current, err := s.List(ctx, "t")
	if err != nil || NodeREDRevision(current) != rev || current[1].Name != "b" {
		t.Fatalf("partial deployment persisted: %v %v", current, err)
	}
	_, items := ToNodeRED(current)
	saves, deletes, err := FromNodeRED("t", items, current)
	if err != nil {
		t.Fatal(err)
	}
	saves[1].Name = "changed"
	written, next, err := s.Deploy(ctx, "t", rev, saves, deletes)
	if err != nil || len(written) != 1 || written[0].ID != "b" || written[0].Revision != 2 {
		t.Fatalf("unchanged workspace must retain revision: %v %v", written, err)
	}
	if _, err := s.Save(ctx, flow("t", "draft")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Deploy(ctx, "t", next, nil, current[:1]); !errors.Is(err, model.ErrConcurrentUpdate) {
		t.Fatalf("stale snapshot applied: %v", err)
	}
	current, err = s.List(ctx, "t")
	if err != nil || len(current) != 3 || current[0].Revision != 1 {
		t.Fatalf("stale deployment changed data: %v %v", current, err)
	}
	if _, empty, err := s.Deploy(ctx, "t", NodeREDRevision(current), nil, current); err != nil || empty != NodeREDRevision(nil) {
		t.Fatalf("explicit clear failed: %v", err)
	}
	if other, err := s.List(ctx, "other"); err != nil || len(other) != 1 {
		t.Fatalf("affected another tenant: %v %v", other, err)
	}
}

func TestNodeREDRoundTripMultiTabAndExtras(t *testing.T) {
	existing := []Flow{
		{
			ID:          "flow_a",
			Tenant:      "t1",
			Name:        "烟温复合火警",
			Description: "主楼复合火警规则",
			Status:      "ENABLED",
			Origin:      "MANUAL",
			Revision:    3,
			Extras: []map[string]any{
				{"id": "grp_1", "type": "group", "name": "火警判断区", "x": 100.0, "y": 80.0, "w": 420.0, "h": 180.0},
				{"id": "cmt_1", "type": "comment", "name": "防误报说明", "info": "60秒内双探测器确认", "x": 160.0, "y": 40.0},
			},
			Nodes: []Node{
				{ID: "n_in", Type: "trigger.telemetry", Name: "烟感输入", Group: "grp_1", Position: map[string]float64{"x": 140, "y": 140}, Config: Config{Category: "smoke_detector"}},
				{ID: "n_sw", Type: "logic.switch", Name: "分级路由", Group: "grp_1", Position: map[string]float64{"x": 360, "y": 140}, Config: Config{Cases: []string{"smoke_density >= 0.5", "smoke_density >= 0.25"}}},
				{ID: "n_alm1", Type: "action.alarm", Name: "高危火警", Position: map[string]float64{"x": 620, "y": 100}, Config: Config{Level: "CRITICAL", AlarmType: "FIRE", Title: "{{deviceName}} 紧急火警"}},
				{ID: "n_alm2", Type: "action.alarm", Name: "预警", Position: map[string]float64{"x": 620, "y": 200}, Config: Config{Level: "MEDIUM", AlarmType: "FIRE", Title: "{{deviceName}} 烟雾预警"}},
			},
			Edges: []Edge{
				{ID: "e1", Source: "n_in", Port: "out", Target: "n_sw"},
				{ID: "e2", Source: "n_sw", Port: "case_1", Target: "n_alm1"},
				{ID: "e3", Source: "n_sw", Port: "case_2", Target: "n_alm2"},
			},
		},
		{
			ID:       "flow_old",
			Tenant:   "t1",
			Name:     "待删除旧流",
			Status:   "DISABLED",
			Revision: 1,
			Nodes: []Node{
				{ID: "n1", Type: "trigger.telemetry"},
				{ID: "n2", Type: "action.alarm", Config: Config{Level: "LOW", AlarmType: "FAULT", Title: "t"}},
			},
			Edges: []Edge{{ID: "e1", Source: "n1", Port: "out", Target: "n2"}},
		},
	}

	for _, invalid := range [][]map[string]any{
		nil, {{}}, {{"type": "tab"}}, {{"type": "tab", "id": "flow_a"}},
		{{"type": "tab", "id": "new"}, {"type": "trigger.telemetry", "id": "in", "z": "missing"}},
		{{"type": "tab", "id": "new"}, {"type": "trigger.telemetry", "id": "in", "z": "new", "wires": []any{[]any{"in"}}}},
		{{"type": "tab", "id": "new"}, {"type": "trigger.telemetry", "id": "in", "z": "new", "wires": []any{[]any{"missing"}}}},
	} {
		if _, deletes, err := FromNodeRED("t1", invalid, existing); err == nil || len(deletes) != 0 {
			t.Fatalf("invalid workspace led to deletion: %v", invalid)
		}
	}
	if _, deletes, err := FromNodeRED("t1", []map[string]any{}, existing); err != nil || len(deletes) != len(existing) {
		t.Fatalf("explicit deletion failed: %v", err)
	}
	rev, nrItems := ToNodeRED(existing[:1])
	if rev == "" || len(nrItems) != 1+2+4 {
		t.Fatalf("unexpected ToNodeRED output: rev=%s len=%d", rev, len(nrItems))
	}
	for _, item := range nrItems {
		if item["type"] == "logic.switch" {
			item["casesText"] = "smoke_density >= 0.75\nsmoke_density >= 0.25"
		}
	}
	// Simulate user adding a new Node-RED dotted-ID tab + keeping an empty scratch tab (which should not error).
	nrItems = append(nrItems,
		map[string]any{"id": "ab12.cd34", "type": "tab", "label": "新建水压流", "disabled": true, "info": ""},
		map[string]any{"id": "n1.1", "type": "trigger.telemetry", "z": "ab12.cd34", "name": "水压", "x": 120.0, "y": 100.0, "wires": []any{[]any{"n2.2"}}},
		map[string]any{"id": "n2.2", "type": "action.device_cmd", "z": "ab12.cd34", "deviceId": "@trigger", "command": "open_valve", "dataJson": `{"open":true}`, "x": 360.0, "y": 100.0, "wires": []any{}},
		map[string]any{"id": "empty.tab", "type": "tab", "label": "空白草稿页", "disabled": false},
	)

	toSave, toDelete, err := FromNodeRED("t1", nrItems, existing)
	if err != nil {
		t.Fatalf("FromNodeRED failed: %v", err)
	}
	if len(toSave) != 2 || len(toDelete) != 1 || toDelete[0].ID != "flow_old" {
		t.Fatalf("unexpected save/delete split: save=%d delete=%+v", len(toSave), toDelete)
	}
	if toSave[0].Status != "ENABLED" || toSave[0].Revision != 3 || len(toSave[0].Extras) != 2 {
		t.Fatalf("first flow metadata/extras lost: %+v", toSave[0])
	}
	if toSave[0].Nodes[1].Config.Cases[0] != "smoke_density >= 0.75" {
		t.Fatal("editor changes shadowed by old switch rules")
	}
	if _, err := Compile(toSave[0]); err != nil {
		t.Fatalf("round-tripped flow 0 failed compile: %v", err)
	}
	if toSave[1].ID != "ab12_cd34" || toSave[1].Status != "DISABLED" {
		t.Fatalf("dotted tab ID or status mismatch: %+v", toSave[1])
	}
	if _, err := Compile(toSave[1]); err != nil {
		t.Fatalf("round-tripped flow 1 failed compile: %v", err)
	}
}

func TestTransformSimultaneousRenameAndNegativeScale(t *testing.T) {
	computes, err := parseComputesText(formatComputesText([]FieldCompute{{Target: "inverted", Source: "a", Scale: -0.5}}))
	if err != nil {
		t.Fatal(err)
	}
	f := Frame{Message: model.StandardMessage{Properties: map[string]any{"a": 1, "b": 2, "x": 3, "y": 4}}}
	props := f.transformProperties(Config{Rename: map[string]string{"a": "b", "b": "a", "x": "y", "y": "z"}, Computes: computes})
	if props["a"] != 2 || props["b"] != 1 || props["x"] != nil || props["y"] != 3 || props["z"] != 4 || props["inverted"] != -1.0 || f.Message.Properties["a"] != 1 {
		t.Fatalf("rename lost values or mutated input: %v", props)
	}
}

func TestDataCleanDedupTransformAndForwardLoopGuards(t *testing.T) {
	ctx := t.Context()
	minP, maxP := 0.0, 2500.0
	round3 := 3
	etlFlow := Flow{
		ID:     "flow_etl_water",
		Tenant: "t1",
		Name:   "水压清洗转换与双路转发",
		Status: "ENABLED",
		Nodes: []Node{
			{ID: "n_in", Type: "trigger.telemetry", Name: "水压接入", Config: Config{Category: "water_pressure"}},
			{ID: "n_clean", Type: "flow.clean", Name: "异常清洗", Config: Config{
				DropNulls:   true,
				DropFields:  []string{"raw_hex"},
				Defaults:    map[string]any{"unit": "MPa"},
				RangePolicy: "DROP_MSG",
				Ranges:      []FieldRange{{Field: "pressure", Min: &minP, Max: &maxP}},
			}},
			{ID: "n_dedup", Type: "flow.dedup", Name: "死区去重", Config: Config{
				Property:   "pressure",
				Deadband:   5.0,
				MaxSilence: 300,
			}},
			{ID: "n_xf", Type: "flow.transform", Name: "单位换算与富化", Config: Config{
				Rename:   map[string]string{"batt": "battery_pct"},
				Computes: []FieldCompute{{Target: "pressure_mpa", Source: "pressure", Scale: 0.001, Round: &round3}},
				Fields:   map[string]string{"building": "{{buildingName}}", "floor": "{{floorName}}"},
			}},
			{ID: "n_kafka", Type: "output.kafka", Name: "有效数据入湖", Config: Config{
				Topic:       "iot.water.cleaned",
				KeyTemplate: "{{tenantId}}:{{deviceId}}",
				Envelope:    true,
			}},
			{ID: "n_dirty", Type: "output.mqtt", Name: "脏数据隔离通道", Config: Config{
				Topic: "iot/dirty/{{productId}}/{{deviceId}}",
				QoS:   1,
			}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "n_in", Port: "out", Target: "n_clean"},
			{ID: "e2", Source: "n_clean", Port: "clean", Target: "n_dedup"},
			{ID: "e3", Source: "n_clean", Port: "dirty", Target: "n_dirty"},
			{ID: "e4", Source: "n_dedup", Port: "out", Target: "n_xf"},
			{ID: "e5", Source: "n_xf", Port: "out", Target: "n_kafka"},
		},
	}

	// 1. Node-RED 序列化/反序列化往返校验（含左边界裁剪坐标自动向右安全平移补偿）
	clipped := Flow{
		ID: "flow_clipped", Tenant: "t1", Name: "裁剪修复验证", Status: "DISABLED", Revision: 1,
		Nodes: []Node{
			{ID: "n1", Type: "trigger.telemetry", Position: map[string]float64{"x": 40, "y": 60}},
			{ID: "n2", Type: "flow.clean", Position: map[string]float64{"x": 280, "y": 60}},
		},
		Edges: []Edge{{ID: "e1", Source: "n1", Port: "out", Target: "n2"}},
	}
	_, clippedItems := ToNodeRED([]Flow{clipped})
	x1, y1 := floatVal(clippedItems[1], "x"), floatVal(clippedItems[1], "y")
	x2 := floatVal(clippedItems[2], "x")
	if x1 < 185 || y1 < 90 || x2-x1 != 240 {
		t.Fatalf("clipped coordinates were not shifted safely into canvas: n1=(%v,%v) n2.x=%v", x1, y1, x2)
	}

	_, nrItems := ToNodeRED([]Flow{etlFlow})
	saved, deleted, err := FromNodeRED("t1", nrItems, []Flow{etlFlow})
	if err != nil || len(saved) != 1 || len(deleted) != 0 {
		t.Fatalf("ETL Node-RED round-trip failed: saved=%d deleted=%d err=%v", len(saved), len(deleted), err)
	}
	plan, err := Compile(saved[0])
	if err != nil {
		t.Fatalf("compile round-tripped ETL flow: %v", err)
	}

	var kafkaTopic, kafkaKey string
	var kafkaPayload map[string]any
	var mqttTopic string
	svc := &Service{
		Send: func(_ context.Context, cfg Config, f Frame) error {
			switch cfg.Mode {
			case "KAFKA":
				kafkaTopic, kafkaKey = cfg.Topic, cfg.KeyTemplate
				kafkaPayload, _ = f.OutboundPayload(cfg.Envelope).(map[string]any)
			case "MQTT":
				mqttTopic = cfg.Topic
			}
			return nil
		},
	}

	// 2. 清洗 + 转换 DryRun 验证（空值/黑名单剔除、默认值填充、kPa->MPa 换算与空间标签注入）
	validFrame := Frame{
		Source:   "trigger.telemetry",
		Category: "water_pressure",
		Name:     "东区水压表",
		Location: model.AlarmLocation{BuildingName: "1号楼", FloorName: "B1泵房"},
		At:       100_000,
		Message: model.StandardMessage{
			TenantID:  "t1",
			ProductID: "prod_wp",
			DeviceID:  "wp_01",
			Properties: map[string]any{
				"pressure": 425.6,
				"batt":     91.0,
				"raw_hex":  "AA55",
				"empty":    "   ",
			},
		},
	}
	traces, err := svc.DryRun(ctx, plan, validFrame)
	if err != nil || len(traces) != 5 || traces[1].Port != "clean" {
		t.Fatalf("expected clean path 5 traces, got %+v err=%v", traces, err)
	}
	xfOut := traces[3].Output
	if _, hasRaw := xfOut["raw_hex"]; hasRaw {
		t.Fatalf("blacklisted raw_hex not stripped: %#v", xfOut)
	}
	if _, hasEmpty := xfOut["empty"]; hasEmpty {
		t.Fatalf("blank field not stripped: %#v", xfOut)
	}
	if xfOut["unit"] != "MPa" || xfOut["battery_pct"] != 91.0 || xfOut["pressure_mpa"] != 0.426 || xfOut["building"] != "1号楼" {
		t.Fatalf("unexpected cleaned/transformed output: %#v", xfOut)
	}
	if port, err := svc.act(ctx, plan, plan.ByID["n_kafka"], &Frame{
		Category: "water_pressure",
		Name:     "东区水压表",
		Location: validFrame.Location,
		At:       validFrame.At,
		Message: model.StandardMessage{
			TenantID:   "t1",
			ProductID:  "prod_wp",
			DeviceID:   "wp_01",
			Properties: xfOut,
		},
	}); err != nil || port != "success" || kafkaTopic != "iot.water.cleaned" || kafkaKey != "t1:wp_01" || kafkaPayload["deviceId"] != "wp_01" {
		t.Fatalf("kafka forward failed: port=%s topic=%s key=%s payload=%#v err=%v", port, kafkaTopic, kafkaKey, kafkaPayload, err)
	}

	// 3. 越界脏数据走 dirty 隔离端口并渲染动态 MQTT Topic
	dirtyFrame := validFrame
	dirtyFrame.Message.Properties = map[string]any{"pressure": -15.0, "raw_hex": "FFFF"}
	dirtyTraces, err := svc.DryRun(ctx, plan, dirtyFrame)
	if err != nil || len(dirtyTraces) != 3 || dirtyTraces[1].Port != "dirty" || dirtyTraces[2].Node != "n_dirty" {
		t.Fatalf("expected dirty branch, got %+v err=%v", dirtyTraces, err)
	}
	if port, err := svc.act(ctx, plan, plan.ByID["n_dirty"], &dirtyFrame); err != nil || port != "success" || mqttTopic != "iot/dirty/prod_wp/wp_01" {
		t.Fatalf("dirty MQTT forward failed: port=%s topic=%s err=%v", port, mqttTopic, err)
	}

	// 4. CLAMP 钳位策略验证
	clampOut, clampPort := cleanProperties(map[string]any{"pressure": 9999.0}, Config{
		RangePolicy: "CLAMP",
		Ranges:      []FieldRange{{Field: "pressure", Min: &minP, Max: &maxP}},
	})
	if clampPort != "clean" || clampOut["pressure"] != 2500.0 {
		t.Fatalf("CLAMP policy failed: port=%s out=%#v", clampPort, clampOut)
	}

	// 5. 死区去重（Report-by-Exception）与最大静默保活验证
	dedupNode := plan.ByID["n_dedup"]
	f1 := validFrame
	f1.Message.Properties = map[string]any{"pressure": 400.0}
	if pass := svc.dedup(plan, dedupNode, f1, false); !pass {
		t.Fatal("first dedup sample must pass")
	}
	f2 := f1
	f2.At += 30_000
	f2.Message.Properties = map[string]any{"pressure": 403.5} // |403.5 - 400| <= 5.0 -> suppress
	if pass := svc.dedup(plan, dedupNode, f2, false); pass {
		t.Fatal("within-deadband sample inside maxSilence must be suppressed")
	}
	if !svc.dedup(plan, dedupNode, f2, true) || svc.dedup(plan, dedupNode, f2, false) {
		t.Fatal("dry run must be independent of live deduplication")
	}
	f3 := f2
	f3.At = f1.At + 301_000 // > 300s maxSilence -> heartbeat pass
	if pass := svc.dedup(plan, dedupNode, f3, false); !pass {
		t.Fatal("sample after maxSilence must pass as keepalive")
	}

	// 6. Kafka / MQTT 回环防护校验（严禁投递回平台内部上行或控制队列）
	for _, badKafka := range []string{"fp.raw.ingest", "fp.flow.jobs", "fp.alarm.events", "fp.custom", "bad/topic"} {
		if err := ValidateKafkaTopic(badKafka); err == nil {
			t.Fatalf("reserved/invalid Kafka topic %q should be rejected", badKafka)
		}
	}
	for _, goodKafka := range []string{"iot.water.cleaned", "fp.northbound.ods_telemetry"} {
		if err := ValidateKafkaTopic(goodKafka); err != nil {
			t.Fatalf("valid Kafka topic %q rejected: %v", goodKafka, err)
		}
	}
	for _, badMQTT := range []string{"/iot/up/t1/p1/d1", "iot/raw/gateway1", "/external/raw/1", "/iot/alarm/raised", "iot/clean/+/data", "iot/clean/#"} {
		if err := ValidateMQTTTopic(badMQTT); err == nil {
			t.Fatalf("loop/wildcard MQTT topic %q should be rejected", badMQTT)
		}
	}
	for _, goodMQTT := range []string{"iot/clean/{{productId}}/{{deviceId}}", "northbound/telemetry/water"} {
		if err := ValidateMQTTTopic(goodMQTT); err != nil {
			t.Fatalf("valid MQTT topic %q rejected: %v", goodMQTT, err)
		}
	}
}
