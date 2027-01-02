// Package plugin 提供物联网消防 AI 平台的轻量级“编译期注册 + 运行期配置开关”微内核。
//
// 插件以普通 Go 实现注册，通过 IOT_ENABLED_PLUGINS 控制启停
// （空值表示默认全部启用；"-id" 表示禁用指定插件；显式正向 ID 列表表示仅启用所列插件）。
package plugin

import (
	"context"
	"iot-platform/internal/model"
	"strings"
	"time"
)

// ModulePlugin 表示平台的可选业务模块（如 sites、notifications、knowledge、ai-assistant、inspection）。
type ModulePlugin interface {
	ID() string
	Name() string
	MenuIDs() []string
}

// ToolParam 描述插件注册的只读工具中的一个类型化参数。
type ToolParam struct {
	Name        string
	Type        string // "string" | "number" | "boolean"
	Description string
	Required    bool
}

// ReadOnlyToolSpec 描述由 ModulePlugin 提供的受控只读 AI/MCP 工具。
// 实现必须遵守 ctx 中的租户与 devicescope 约束，严禁修改状态或控制设备。
type ReadOnlyToolSpec struct {
	Name        string
	Scope       string // 可选的显式 MCP 权限范围；默认取 "mcp:tool:" + Name
	Description string
	Parameters  []ToolParam
	Invoke      func(ctx context.Context, args map[string]any) (any, error)
}

// ToolRegistrar 是 ModulePlugin 的可选扩展接口，用于在模块启用时注册只读 AI/MCP 工具。
type ToolRegistrar interface {
	ReadOnlyTools() []ReadOnlyToolSpec
}

// JobRunner 负责调度与宿主进程生命周期绑定的后台任务。
type JobRunner interface {
	RunSingleton(name string, interval time.Duration, fn func(context.Context) error)
	Go(fn func(context.Context))
}

// JobRegistrar 是 ModulePlugin 的可选扩展接口，用于在模块启用时注册模块级后台任务。
type JobRegistrar interface {
	RegisterJobs(runner JobRunner)
}

// EvidenceBlock 是由 DiagnosisProvider 生成的单个具名证据块，用于云端 AI 告警原因归因。
type EvidenceBlock struct {
	Key   string `json:"key"`
	Title string `json:"title,omitempty"`
	Data  any    `json:"data"`
}

// DiagnosisRequest 向 DiagnosisProvider 传递告警与租户上下文信息。
type DiagnosisRequest struct {
	TenantID       string
	AlarmID        string
	DeviceID       string
	ProductID      string
	DeviceCategory string
	SiteID         string
	BuildingID     string
	FloorID        string
	AlarmType      string
	AlarmLevel     string
	TriggeredAt    int64
	Details        map[string]any
	Metadata       map[string]any
}

// DiagnosisProvider 是可插拔的告警归因证据收集器。
type DiagnosisProvider interface {
	ID() string
	Name() string
	Match(req DiagnosisRequest) bool
	Collect(ctx context.Context, req DiagnosisRequest) (EvidenceBlock, error)
}

// InspectionDevice 封装单台待巡检设备的配置、状态与采样数据。
type InspectionDevice struct {
	Device     model.ManagedDevice
	Product    model.Product
	State      model.DeviceState
	HasState   bool
	BuildingID string
	Samples    model.InspectionSamples
}

// InspectionRequest 定义一次确定性智能巡检扫描的范围与输入。
type InspectionRequest struct {
	Page []InspectionDevice // 已按租户与目标条件过滤后的只读分页设备数据

	TenantID       string
	SiteID         string
	BuildingID     string
	DeviceCategory string
	Checkers       []string // 可选的显式巡检器 ID 子集
	Now            int64
}

// InspectionFinding 是在云端 AI 跨设备聚合之前，由确定性 InspectionChecker 产出的结构化隐患/缺陷。
type InspectionFinding struct {
	CheckerID      string         `json:"checkerId"`
	Severity       string         `json:"severity"` // HIGH | MEDIUM | LOW
	Category       string         `json:"category"` // offline_comm | sensor_stuck | degradation_trend | alarm_noise
	DeviceID       string         `json:"deviceId"`
	DeviceName     string         `json:"deviceName,omitempty"`
	ProductID      string         `json:"productId,omitempty"`
	DeviceCategory string         `json:"deviceCategory,omitempty"`
	BuildingID     string         `json:"buildingId,omitempty"`
	FloorID        string         `json:"floorId,omitempty"`
	Summary        string         `json:"summary"`
	Evidence       map[string]any `json:"evidence,omitempty"`
}

// InspectionChecker 是可插拔的确定性全量设备巡检规则接口。
type InspectionChecker interface {
	ID() string
	Name() string
	Check(ctx context.Context, req InspectionRequest) ([]InspectionFinding, error)
}

// PluginMeta 是 /api/v1/capabilities 返回的公开能力描述符。
type PluginMeta struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Enabled bool     `json:"enabled"`
	Menus   []string `json:"menus,omitempty"`
}

// Capabilities 是向前端宣告的运行期功能集合。
type Capabilities struct {
	Modules            []PluginMeta `json:"modules"`
	EnabledMenus       []string     `json:"enabledMenus"`
	DiagnosisProviders []PluginMeta `json:"diagnosisProviders"`
	InspectionCheckers []PluginMeta `json:"inspectionCheckers"`
}

// Registry 维护编译期注册并受运行期开关过滤的各类插件。
type Registry struct {
	allowOnly map[string]bool
	disabled  map[string]bool

	modules   []ModulePlugin
	diagnosis []DiagnosisProvider
	checkers  []InspectionChecker
}

// NewRegistry 根据 enabledConfig（通常来自 IOT_ENABLED_PLUGINS 的 config.Config.EnabledPlugins）
// 构建插件注册表。
//
// 语义约定：
//   - 空切片：启用所有已注册插件。
//   - 以 "-" 开头的条目：禁用对应插件 ID（其余默认启用）。
//   - 正向条目（无 "-" 前缀）：仅启用明确列出的插件 ID。
func NewRegistry(enabledConfig []string) *Registry {
	r := &Registry{
		allowOnly: map[string]bool{},
		disabled:  map[string]bool{},
	}
	for _, raw := range enabledConfig {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if strings.HasPrefix(id, "-") {
			r.disabled[strings.TrimSpace(strings.TrimPrefix(id, "-"))] = true
		} else {
			r.allowOnly[id] = true
		}
	}
	return r
}

// Enabled 返回指定模块插件 ID 在当前配置下是否启用。
func (r *Registry) Enabled(id string) bool {
	if r == nil || id == "core" {
		return true
	}
	if r.disabled[id] {
		return false
	}
	if len(r.allowOnly) > 0 {
		if r.allowOnly[id] {
			return true
		}
		var subIDs []string
		switch id {
		case "ai-diagnosis":
			subIDs = r.diagnosisIDs()
		case "ai-inspection":
			subIDs = r.inspectionIDs()
		}
		for _, sub := range subIDs {
			if r.allowOnly[sub] && !r.disabled[sub] {
				return true
			}
		}
		return false
	}
	return true
}

func (r *Registry) subPluginEnabled(parentModuleID, subID string, siblingIDs []string) bool {
	if r == nil {
		return true
	}
	if r.disabled[parentModuleID] || r.disabled[subID] {
		return false
	}
	if len(r.allowOnly) == 0 {
		return true
	}
	if r.allowOnly[subID] {
		return true
	}
	// 若用户显式白名单指定了一个或多个同级子插件，则仅启用这些白名单子插件；
	// 否则继承父模块的启用状态，使 IOT_ENABLED_PLUGINS=sites,ai-diagnosis 保持所有归因提供器开启。
	for _, sibling := range siblingIDs {
		if r.allowOnly[sibling] {
			return false
		}
	}
	return r.Enabled(parentModuleID)
}

func (r *Registry) RegisterModule(m ModulePlugin) {
	if m == nil {
		return
	}
	for i, existing := range r.modules {
		if existing.ID() == m.ID() {
			r.modules[i] = m
			return
		}
	}
	r.modules = append(r.modules, m)
}

func (r *Registry) RegisterDiagnosis(p DiagnosisProvider) {
	if p != nil {
		r.diagnosis = append(r.diagnosis, p)
	}
}

func (r *Registry) RegisterInspection(c InspectionChecker) {
	if c != nil {
		r.checkers = append(r.checkers, c)
	}
}

func (r *Registry) diagnosisIDs() []string {
	ids := make([]string, 0, len(r.diagnosis))
	for _, p := range r.diagnosis {
		ids = append(ids, p.ID())
	}
	return ids
}

func (r *Registry) inspectionIDs() []string {
	ids := make([]string, 0, len(r.checkers))
	for _, c := range r.checkers {
		ids = append(ids, c.ID())
	}
	return ids
}

func (r *Registry) ActiveDiagnosisProviders() []DiagnosisProvider {
	if r == nil {
		return nil
	}
	siblings := r.diagnosisIDs()
	out := make([]DiagnosisProvider, 0, len(r.diagnosis))
	for _, p := range r.diagnosis {
		if r.subPluginEnabled("ai-diagnosis", p.ID(), siblings) {
			out = append(out, p)
		}
	}
	return out
}

func (r *Registry) ActiveInspectionCheckers() []InspectionChecker {
	if r == nil {
		return nil
	}
	siblings := r.inspectionIDs()
	out := make([]InspectionChecker, 0, len(r.checkers))
	for _, c := range r.checkers {
		if r.subPluginEnabled("ai-inspection", c.ID(), siblings) {
			out = append(out, c)
		}
	}
	return out
}

// ActiveReadOnlyTools 收集所有已启用且实现 ToolRegistrar 的 ModulePlugin 注册的只读 AI/MCP 工具。
func (r *Registry) ActiveReadOnlyTools() []ReadOnlyToolSpec {
	if r == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []ReadOnlyToolSpec
	for _, m := range r.modules {
		if m.ID() != "core" && !r.Enabled(m.ID()) {
			continue
		}
		reg, ok := m.(ToolRegistrar)
		if !ok {
			continue
		}
		for _, spec := range reg.ReadOnlyTools() {
			name := strings.TrimSpace(spec.Name)
			if name == "" || spec.Invoke == nil || seen[name] {
				continue
			}
			seen[name] = true
			spec.Name = name
			out = append(out, spec)
		}
	}
	return out
}

// StartModuleJobs 对已启用且实现 JobRegistrar 的 ModulePlugin 调用 RegisterJobs，
// 使后台任务自动跟随 IOT_ENABLED_PLUGINS 配置启停。
func (r *Registry) StartModuleJobs(runner JobRunner) {
	if r == nil || runner == nil {
		return
	}
	for _, m := range r.modules {
		if m.ID() != "core" && !r.Enabled(m.ID()) {
			continue
		}
		if reg, ok := m.(JobRegistrar); ok {
			reg.RegisterJobs(runner)
		}
	}
}

// StaticModule 是面向内置模块的便捷 ModulePlugin 描述实现。
type StaticModule struct {
	ModuleID   string
	ModuleName string
	Menus      []string
}

func (m StaticModule) ID() string        { return m.ModuleID }
func (m StaticModule) Name() string      { return m.ModuleName }
func (m StaticModule) MenuIDs() []string { return m.Menus }

// DefaultModules 返回消防平台标准模块列表。
func DefaultModules() []ModulePlugin {
	return []ModulePlugin{
		StaticModule{ModuleID: "core", ModuleName: "设备与告警核心", Menus: []string{"dashboard", "alarms", "devices", "products", "protocols", "rules", "access"}},
		StaticModule{ModuleID: "rule-flow", ModuleName: "数据流编排", Menus: []string{"dataFlows"}},
		StaticModule{ModuleID: "raw-ingest", ModuleName: "原始报文与模拟测试", Menus: []string{"raw", "integration"}},
		StaticModule{ModuleID: "sites", ModuleName: "单位建筑与楼层点位", Menus: []string{"sites", "floorplan"}},
		StaticModule{ModuleID: "cameras", ModuleName: "视频监控与国标接入", Menus: []string{"cameras"}},
		StaticModule{ModuleID: "notifications", ModuleName: "告警通知与升级", Menus: []string{"notifications"}},
		StaticModule{ModuleID: "ai-diagnosis", ModuleName: "云端 AI 告警归因与助手", Menus: []string{"ai", "aiProviders"}},
		StaticModule{ModuleID: "ai-inspection", ModuleName: "两段式智能巡检", Menus: []string{"inspection", "aiProviders"}},
		StaticModule{ModuleID: "knowledge", ModuleName: "消防知识库 RAG", Menus: []string{"knowledge", "aiProviders"}},
	}
}

// Capabilities 构建供 /api/v1/capabilities 返回的公开能力清单。
func (r *Registry) Capabilities() Capabilities {
	caps := Capabilities{
		Modules:            []PluginMeta{},
		EnabledMenus:       []string{},
		DiagnosisProviders: []PluginMeta{},
		InspectionCheckers: []PluginMeta{},
	}
	if r == nil {
		return caps
	}
	seenMenu := map[string]bool{}
	for _, m := range r.modules {
		on := m.ID() == "core" || r.Enabled(m.ID())
		caps.Modules = append(caps.Modules, PluginMeta{
			ID:      m.ID(),
			Name:    m.Name(),
			Enabled: on,
			Menus:   m.MenuIDs(),
		})
		if on {
			for _, menu := range m.MenuIDs() {
				if !seenMenu[menu] {
					seenMenu[menu] = true
					caps.EnabledMenus = append(caps.EnabledMenus, menu)
				}
			}
		}
	}
	diagIDs := r.diagnosisIDs()
	for _, p := range r.diagnosis {
		caps.DiagnosisProviders = append(caps.DiagnosisProviders, PluginMeta{
			ID:      p.ID(),
			Name:    p.Name(),
			Enabled: r.subPluginEnabled("ai-diagnosis", p.ID(), diagIDs),
		})
	}
	checkIDs := r.inspectionIDs()
	for _, c := range r.checkers {
		caps.InspectionCheckers = append(caps.InspectionCheckers, PluginMeta{
			ID:      c.ID(),
			Name:    c.Name(),
			Enabled: r.subPluginEnabled("ai-inspection", c.ID(), checkIDs),
		})
	}
	return caps
}
