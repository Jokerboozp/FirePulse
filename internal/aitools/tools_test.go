package aitools_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cloudwego/eino/components/tool"
	"github.com/golang-jwt/jwt/v5"

	"iot-platform/internal/adapters/knowledge"
	"iot-platform/internal/adapters/local"
	"iot-platform/internal/adapters/memory"
	"iot-platform/internal/aitools"
	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
)

func newTestEngine(t *testing.T) (*core.Engine, *memory.Repository) {
	t.Helper()
	repo := memory.NewRepository()
	archive, err := local.NewArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	engine := core.New(devicescope.Wrap(repo), archive, local.NewBus(), local.NewDiscardRealtime(), parser.NewRegistry(), nil)
	return engine, repo
}

func TestBuildEinoToolsAndScopeEnforcement(t *testing.T) {
	engine, repo := newTestEngine(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()
	_ = repo.UpsertDeviceState(ctx, model.DeviceState{TenantID: "t1", ProductID: "p1", DeviceID: "dev-1", ConnectionStatus: "ONLINE", BusinessStatus: "ONLINE", LastSeenAt: now})
	_ = repo.UpsertDeviceState(ctx, model.DeviceState{TenantID: "t1", ProductID: "p1", DeviceID: "dev-2", ConnectionStatus: "OFFLINE", BusinessStatus: "OFFLINE", LastSeenAt: now})
	_ = repo.SaveProduct(ctx, model.Product{
		TenantID: "t1", ID: "p1", Name: "无线烟感", Category: "smoke_detector",
		ThingModel: &model.ThingModel{Properties: []model.ThingField{{Identifier: "smoke_density", Name: "烟雾浓度", Unit: "dB/m"}}},
	})
	_ = repo.SaveStandardMessage(ctx, model.StandardMessage{
		TenantID: "t1", ProductID: "p1", DeviceID: "dev-1", MessageID: "m-latest", Timestamp: now,
		Properties: map[string]any{"smoke_density": 0.18, "battery": 96.0},
	})

	tools, err := aitools.BuildEinoTools(engine, []string{
		"mcp__iot__query_device_latest",
		"query_system_overview",
		"mcp__iot__query_device_latest", // 重复项应自动去重
	})
	if err != nil {
		t.Fatalf("BuildEinoTools failed: %v", err)
	}
	if len(tools) != 2 {
		t.Fatalf("got %d tools, want 2", len(tools))
	}
	invokable, ok := tools[0].(tool.InvokableTool)
	if !ok {
		t.Fatalf("tool %T is not InvokableTool", tools[0])
	}
	info, err := invokable.Info(ctx)
	if err != nil || info.Name != aitools.ToolQueryDeviceLatest {
		t.Fatalf("tool info = %+v, err = %v", info, err)
	}

	// 无认证 Claims 时，严格作用域校验必须拒绝调用。
	if _, err := invokable.InvokableRun(ctx, `{"deviceId":"dev-1"}`); err == nil {
		t.Fatal("expected error without authenticated claims")
	}

	// 仅授权 dev-1 与 query_device_latest 作用域的 Claims。
	claims := auth.Claims{
		TenantID:         "t1",
		Username:         "alice",
		TokenUse:         auth.TokenWorkflowMCP,
		Scopes:           []string{auth.ScopeQueryDeviceLatest},
		RunID:            "run-1",
		RegisteredClaims: jwt.RegisteredClaims{Audience: jwt.ClaimStrings{auth.MCPAudience}},
	}
	scopedCtx := auth.ContextWithClaims(ctx, claims)
	scopedCtx = devicescope.With(scopedCtx, devicescope.Scope{Tenant: "t1", IDs: map[string]bool{"dev-1": true}})

	out, err := invokable.InvokableRun(scopedCtx, `{"deviceId":"dev-1"}`)
	if err != nil {
		t.Fatalf("authorized tool call failed: %v", err)
	}
	if out == "" || !strings.Contains(out, `"smoke_density":0.18`) || !strings.Contains(out, `(dB/m)`) {
		t.Fatalf("expected telemetry snapshot and unit in query_device_latest output, got %s", out)
	}
	tmOut, err := aitools.QueryProductThingModel(scopedCtx, engine, aitools.Options{StrictScope: true}, aitools.ProductThingModelInput{ProductID: "p1"})
	if err != nil || tmOut["total"] != 1 {
		t.Fatalf("QueryProductThingModel failed: out=%+v err=%v", tmOut, err)
	}

	// 超出 devicescope 范围的设备必须被拒绝。
	if _, err := invokable.InvokableRun(scopedCtx, `{"deviceId":"dev-2"}`); err == nil {
		t.Fatal("expected error for device outside device scope")
	}

	// 缺少 ScopeQuerySystemOverview 时总览工具必须被拒绝。
	overviewTool := tools[1].(tool.InvokableTool)
	if _, err := overviewTool.InvokableRun(scopedCtx, `{}`); err == nil {
		t.Fatal("expected scope rejection for query_system_overview")
	}
}

func TestReadOnlyFireToolsAndDeviceScope(t *testing.T) {
	engine, repo := newTestEngine(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	_ = repo.SaveProduct(ctx, model.Product{ID: "p-smoke", TenantID: "t1", Name: "烟感", Category: "smoke_detector"})
	_ = repo.SaveProduct(ctx, model.Product{ID: "p-water", TenantID: "t1", Name: "水压", Category: "water_pressure"})
	_ = repo.SaveManagedDevice(ctx, model.ManagedDevice{ID: "dev-1", TenantID: "t1", ProductID: "p-smoke", Name: "A栋烟感1", Status: "ENABLED", GatewayID: "gw-1", AccessKey: "ak-dev-1"})
	_ = repo.SaveManagedDevice(ctx, model.ManagedDevice{ID: "dev-2", TenantID: "t1", ProductID: "p-water", Name: "B栋水压2", Status: "ENABLED", AccessKey: "ak-dev-2"})
	_ = repo.UpsertDeviceState(ctx, model.DeviceState{TenantID: "t1", ProductID: "p-smoke", DeviceID: "dev-1", BusinessStatus: "ONLINE", DataStatus: "FRESH", LastSeenAt: now})
	_ = repo.UpsertDeviceState(ctx, model.DeviceState{TenantID: "t1", ProductID: "p-water", DeviceID: "dev-2", BusinessStatus: "OFFLINE", DataStatus: "STALE", LastSeenAt: now - 3600_000})

	_, _ = repo.SaveSiteState(ctx, "t1", model.SiteState{}, model.SiteState{
		Revision: 1,
		Units:    []model.SiteUnit{{SiteRecord: model.SiteRecord{ID: "u1"}, Name: "园区A"}},
		Buildings: []model.SiteBuilding{
			{SiteRecord: model.SiteRecord{ID: "b1"}, UnitID: "u1", Name: "1号楼"},
			{SiteRecord: model.SiteRecord{ID: "b2"}, UnitID: "u1", Name: "2号楼"},
		},
		Floors: []model.SiteFloor{
			{SiteRecord: model.SiteRecord{ID: "f1"}, BuildingID: "b1", Name: "1F", Level: 1},
			{SiteRecord: model.SiteRecord{ID: "f2"}, BuildingID: "b2", Name: "2F", Level: 2},
		},
		Points: []model.SitePoint{
			{SiteRecord: model.SiteRecord{ID: "pt1"}, UnitID: "u1", BuildingID: "b1", FloorID: "f1", DeviceID: "dev-1"},
			{SiteRecord: model.SiteRecord{ID: "pt2"}, UnitID: "u1", BuildingID: "b2", FloorID: "f2", DeviceID: "dev-2"},
		},
	})

	// 预置一条含 20 条高风险项的已完成巡检报告（返回结果须截断为 15 条）。
	items := make([]model.DeviceHealthItem, 0, 20)
	for i := range 20 {
		items = append(items, model.DeviceHealthItem{
			DeviceID: fmt.Sprintf("dev-%02d", i), DeviceName: fmt.Sprintf("设备%02d", i),
			ProductID: "p-smoke", BusinessStatus: "OFFLINE", Severity: "HIGH", Findings: []string{"设备已离线"},
		})
	}
	_, _ = repo.CreateHealthInspectionJob(ctx, model.HealthInspectionJob{
		ID: "insp-1", TenantID: "t1", Status: "succeeded", StartedAt: now, UpdatedAt: now, FinishedAt: now,
		Report: model.DeviceHealthReport{
			TenantID: "t1", GeneratedAt: now, Summary: "共 20 台异常", AIAdvice: "优先排查离线网关",
			Counts: map[string]int{"total": 20, "attention": 20, "HIGH": 20},
			Items:  items,
		},
	})

	allScopes := auth.Claims{
		TenantID: "t1", Username: "admin", TokenUse: auth.TokenWorkflowMCP, RunID: "run-2",
		Scopes:           auth.MCPToolScopes(),
		RegisteredClaims: jwt.RegisteredClaims{Audience: jwt.ClaimStrings{auth.MCPAudience}},
	}
	fullCtx := devicescope.With(auth.ContextWithClaims(ctx, allScopes), devicescope.Scope{Tenant: "t1", All: true})
	limitedCtx := devicescope.With(auth.ContextWithClaims(ctx, allScopes), devicescope.Scope{Tenant: "t1", IDs: map[string]bool{"dev-1": true}})

	einoTools, err := aitools.BuildEinoTools(engine, []string{
		"mcp__iot__query_devices",
		"mcp__iot__query_site_topology",
		"mcp__iot__query_inspection_summary",
	})
	if err != nil || len(einoTools) != 3 {
		t.Fatalf("BuildEinoTools = %d, err=%v", len(einoTools), err)
	}

	// 1. query_devices：受限用户即使不传筛选条件也只能看到 dev-1。
	devTool := einoTools[0].(tool.InvokableTool)
	raw, err := devTool.InvokableRun(limitedCtx, `{}`)
	if err != nil {
		t.Fatalf("query_devices limited failed: %v", err)
	}
	if !strings.Contains(raw, `"dev-1"`) || strings.Contains(raw, `"dev-2"`) {
		t.Fatalf("query_devices leaked out-of-scope device: %s", raw)
	}
	// 全量用户按 category=water_pressure 和 buildingId=b2 筛选时只返回 dev-2。
	raw, err = devTool.InvokableRun(fullCtx, `{"category":"water_pressure","buildingId":"b2"}`)
	if err != nil {
		t.Fatalf("query_devices filtered failed: %v", err)
	}
	if !strings.Contains(raw, `"dev-2"`) || strings.Contains(raw, `"dev-1"`) {
		t.Fatalf("query_devices filter mismatch: %s", raw)
	}

	// 2. query_site_topology：受限用户仅可见 b1（不可见 b2）。
	topoTool := einoTools[1].(tool.InvokableTool)
	raw, err = topoTool.InvokableRun(limitedCtx, `{}`)
	if err != nil {
		t.Fatalf("query_site_topology limited failed: %v", err)
	}
	if !strings.Contains(raw, `"1号楼"`) || strings.Contains(raw, `"2号楼"`) {
		t.Fatalf("query_site_topology leaked unauthorized building: %s", raw)
	}

	// 3. query_inspection_summary：拒绝受限用户；全量用户最多返回前 15 条高风险隐患。
	inspTool := einoTools[2].(tool.InvokableTool)
	if _, err := inspTool.InvokableRun(limitedCtx, `{}`); err == nil {
		t.Fatal("query_inspection_summary must reject limited device scope")
	}
	raw, err = inspTool.InvokableRun(fullCtx, `{}`)
	if err != nil {
		t.Fatalf("query_inspection_summary full failed: %v", err)
	}
	var inspOut struct {
		Found       bool             `json:"found"`
		AIAdvice    string           `json:"aiAdvice"`
		TopFindings []map[string]any `json:"topFindings"`
	}
	if err := json.Unmarshal([]byte(raw), &inspOut); err != nil || !inspOut.Found || len(inspOut.TopFindings) != 15 || inspOut.AIAdvice != "优先排查离线网关" {
		t.Fatalf("unexpected inspection summary: %s (err=%v)", raw, err)
	}

	// 4. 根因分类规范化。
	if got := model.NormalizeRootCauseCategory("施工扬尘"); got != "CONSTRUCTION_DUST" {
		t.Fatalf("NormalizeRootCauseCategory(施工扬尘) = %q", got)
	}
	if got := model.NormalizeRootCauseCategory("管网微漏"); got != "PIPE_MICRO_LEAK" {
		t.Fatalf("NormalizeRootCauseCategory(管网微漏) = %q", got)
	}
	if got := model.NormalizeRootCauseCategory("自定义根因"); got != "自定义根因" {
		t.Fatalf("NormalizeRootCauseCategory(自定义根因) = %q", got)
	}
	stats := model.SummarizeAIAnalysis([]model.AIAnalysisOutcome{
		{TopCategory: "CONSTRUCTION_DUST", VerifiedCategory: "施工扬尘", RiskLevel: "LOW", Result: model.DispositionFalseAlarm, Count: 2},
	})
	if stats.TopComparable != 2 || stats.TopHits != 2 {
		t.Fatalf("SummarizeAIAnalysis did not normalize categories: %+v", stats)
	}
}

func TestQueryKnowledgeBaseEnforcesBindingFiltersAndComponentPoints(t *testing.T) {
	engine, repo := newTestEngine(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// 1. 仅绑定部件的点位仍应将设备映射到对应单位/建筑。
	_ = repo.SaveProduct(ctx, model.Product{ID: "p-panel", TenantID: "t1", Name: "火灾报警主机", Category: "fire_panel"})
	_ = repo.SaveManagedDevice(ctx, model.ManagedDevice{ID: "panel-1", TenantID: "t1", ProductID: "p-panel", Name: "1号楼主机", Status: "ENABLED", AccessKey: "ak-panel-1"})
	_ = repo.UpsertDeviceState(ctx, model.DeviceState{TenantID: "t1", ProductID: "p-panel", DeviceID: "panel-1", BusinessStatus: "ONLINE", LastSeenAt: now})
	_, _ = repo.SaveSiteState(ctx, "t1", model.SiteState{}, model.SiteState{
		Revision:  1,
		Units:     []model.SiteUnit{{SiteRecord: model.SiteRecord{ID: "u1"}, Name: "园区A"}},
		Buildings: []model.SiteBuilding{{SiteRecord: model.SiteRecord{ID: "b1"}, UnitID: "u1", Name: "1号楼"}},
		Floors:    []model.SiteFloor{{SiteRecord: model.SiteRecord{ID: "f1"}, BuildingID: "b1", Name: "1F", Level: 1}},
		Points: []model.SitePoint{
			{SiteRecord: model.SiteRecord{ID: "pt-comp"}, UnitID: "u1", BuildingID: "b1", FloorID: "f1", DeviceID: "panel-1", ComponentID: "loop1-addr01"},
		},
	})

	claims := auth.Claims{
		TenantID: "t1", Username: "admin", TokenUse: auth.TokenWorkflowMCP, RunID: "run-kb-1",
		Scopes:           auth.MCPToolScopes(),
		Knowledge:        &auth.KnowledgeScope{WorkflowID: "ops-assistant", TopK: 5, MinScore: 0.1},
		RegisteredClaims: jwt.RegisteredClaims{Audience: jwt.ClaimStrings{auth.MCPAudience}},
	}
	fullCtx := devicescope.With(auth.ContextWithClaims(ctx, claims), devicescope.Scope{Tenant: "t1", All: true})

	devRes, err := aitools.QueryDevices(fullCtx, engine, aitools.Options{StrictScope: true}, aitools.DevicesQueryInput{SiteID: "u1", BuildingID: "b1"})
	if err != nil {
		t.Fatalf("QueryDevices failed: %v", err)
	}
	devItems := devRes["items"].([]map[string]any)
	if len(devItems) != 1 || devItems[0]["deviceId"] != "panel-1" || devItems[0]["location"] != "园区A / 1号楼 / 1F" {
		t.Fatalf("component-only device not matched or located: %+v", devItems)
	}

	// 2. query_knowledge_base 必须应用管理员配置的 ProductIDs/Categories/Tags 绑定过滤。
	kb := knowledge.NewLocal()
	engine.KB = kb
	for _, doc := range []ports.KnowledgeIndexInput{
		{TenantID: "t1", WorkflowID: "ops-assistant", ProductID: "p-smoke", Category: "sop", Tags: []string{"certified"}, DocumentID: "doc-allowed", ChunkID: "c1", Content: []byte("消防 烟感 误报 排查 手册")},
		{TenantID: "t1", WorkflowID: "ops-assistant", ProductID: "p-other", Category: "draft", Tags: []string{"internal"}, DocumentID: "doc-blocked", ChunkID: "c2", Content: []byte("消防 烟感 误报 内部 草稿")},
	} {
		if err := kb.IndexKnowledge(ctx, doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.SaveWorkflowKnowledgeBinding(ctx, model.WorkflowKnowledgeBinding{
		TenantID:      "t1",
		WorkflowID:    "ops-assistant",
		RetrievalMode: "auto",
		TopK:          5,
		MinScore:      0.1,
		ProductIDs:    []string{"p-smoke"},
		Categories:    []string{"sop"},
		Tags:          []string{"certified"},
	}); err != nil {
		t.Fatal(err)
	}

	hits, err := aitools.QueryKnowledgeBase(fullCtx, engine, aitools.Options{StrictScope: true}, aitools.KnowledgeBaseInput{
		Question:   "消防 烟感 误报",
		WorkflowID: "ops-assistant",
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("QueryKnowledgeBase failed: %v", err)
	}
	if len(hits) != 1 || hits[0].DocumentID != "doc-allowed" {
		t.Fatalf("binding filters bypassed: got %+v", hits)
	}

	// 非严格（浏览器）模式下 workflowId 为空必须报错，不得扩大检索到租户内全部工作流。
	browserCtx := auth.ContextWithClaims(ctx, auth.Claims{TenantID: "t1", Username: "admin", Role: "admin"})
	if _, err := aitools.QueryKnowledgeBase(browserCtx, engine, aitools.Options{StrictScope: false}, aitools.KnowledgeBaseInput{
		Question:   "消防 烟感 误报",
		WorkflowID: "   ",
	}); err == nil {
		t.Fatal("expected error for empty workflowId in non-strict mode")
	}

	// 严格工作流 MCP 令牌若未授予 Knowledge 范围，即使入参指定了 workflowId 也必须拒绝。
	noKnowledgeClaims := claims
	noKnowledgeClaims.Knowledge = nil
	noKnowledgeCtx := devicescope.With(auth.ContextWithClaims(ctx, noKnowledgeClaims), devicescope.Scope{Tenant: "t1", All: true})
	if _, err := aitools.QueryKnowledgeBase(noKnowledgeCtx, engine, aitools.Options{StrictScope: true}, aitools.KnowledgeBaseInput{
		Question:   "消防 烟感 误报",
		WorkflowID: "ops-assistant",
	}); err == nil {
		t.Fatal("expected error for workflow MCP token without Knowledge scope")
	}

	// 已禁用知识库检索的工作流绑定在浏览器模式下也必须被拒绝。
	if err := repo.SaveWorkflowKnowledgeBinding(ctx, model.WorkflowKnowledgeBinding{
		TenantID: "t1", WorkflowID: "ops-assistant", RetrievalMode: "disabled",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := aitools.QueryKnowledgeBase(browserCtx, engine, aitools.Options{StrictScope: false}, aitools.KnowledgeBaseInput{
		Question:   "消防 烟感 误报",
		WorkflowID: "ops-assistant",
	}); err == nil {
		t.Fatal("expected disabled workflow knowledge binding to be rejected")
	}
}

type samplePluginModule struct {
	plugin.StaticModule
}

func (samplePluginModule) ReadOnlyTools() []plugin.ReadOnlyToolSpec {
	return []plugin.ReadOnlyToolSpec{{
		Name:        "query_fire_extinguisher_pressure",
		Description: "查询灭火系统压力摘要",
		Parameters:  []plugin.ToolParam{{Name: "zone", Type: "string", Description: "区域"}},
		Invoke: func(_ context.Context, args map[string]any) (any, error) {
			return map[string]any{"zone": args["zone"], "ok": true}, nil
		},
	}}
}

func TestPluginRegisteredReadOnlyToolAndModuleTrimming(t *testing.T) {
	ctx := context.Background()
	engine, _ := newTestEngine(t)
	reg := plugin.NewRegistry([]string{"-sites", "-knowledge"})
	for _, m := range plugin.DefaultModules() {
		reg.RegisterModule(m)
	}
	reg.RegisterModule(samplePluginModule{
		StaticModule: plugin.StaticModule{ModuleID: "hydrant-ext", ModuleName: "水系统扩展"},
	})
	engine.Plugins = reg

	tools, err := aitools.BuildEinoTools(engine, []string{
		aitools.ToolQuerySiteTopology,
		aitools.ToolQueryKnowledgeBase,
		"query_fire_extinguisher_pressure",
	})
	if err != nil {
		t.Fatalf("BuildEinoTools failed: %v", err)
	}
	if len(tools) != 1 {
		t.Fatalf("expected disabled builtin tools trimmed and 1 plugin tool kept, got %d", len(tools))
	}
	info, err := tools[0].Info(ctx)
	if err != nil || info.Name != "query_fire_extinguisher_pressure" {
		t.Fatalf("unexpected plugin tool info: %+v err=%v", info, err)
	}
	invokable := tools[0].(interface {
		InvokableRun(context.Context, string, ...tool.Option) (string, error)
	})
	// 缺少作用域时必须被严格作用域门禁拦截。
	if _, err := invokable.InvokableRun(ctx, `{"zone":"B1"}`); err == nil {
		t.Fatal("expected unauthenticated plugin tool call to fail")
	}
	claims := auth.Claims{
		TenantID: "t1", Username: "admin", TokenUse: auth.TokenWorkflowMCP, RunID: "run-plugin-1",
		Scopes:           []string{"query_fire_extinguisher_pressure"},
		RegisteredClaims: jwt.RegisteredClaims{Audience: jwt.ClaimStrings{auth.MCPAudience}},
	}
	out, err := invokable.InvokableRun(auth.ContextWithClaims(ctx, claims), `{"zone":"B1"}`)
	if err != nil || !strings.Contains(out, `"zone":"B1"`) {
		t.Fatalf("plugin tool run failed: out=%q err=%v", out, err)
	}
}
