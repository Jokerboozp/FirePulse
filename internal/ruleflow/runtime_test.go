package ruleflow

import (
	"context"
	"iot-platform/internal/model"
	"testing"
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
