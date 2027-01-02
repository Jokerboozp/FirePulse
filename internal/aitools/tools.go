package aitools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/aioutput"
	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
)

// 同时暴露给进程内 Eino 智能体与 /mcp 服务的工具名称常量。
const (
	ToolQuerySystemOverview    = "query_system_overview"
	ToolQueryDeviceLatest      = "query_device_latest"
	ToolQueryDevices           = "query_devices"
	ToolQueryProductThingModel = "query_product_thing_model"
	ToolQuerySiteTopology      = "query_site_topology"
	ToolQueryInspectionSummary = "query_inspection_summary"
	ToolQueryAlarmList         = "query_alarm_list"
	ToolQueryAlarmDetail       = "query_alarm_detail"
	ToolQueryPropertyHistory   = "query_property_history"
	ToolQuerySimilarAlarms     = "query_similar_alarms"
	ToolQueryKnowledgeBase     = "query_knowledge_base"
	ToolCreateRuleDraft        = "create_rule_draft"
)

// CanonicalName 去除历史 "mcp__iot__" 前缀，使清单中的工具名在进程内 Eino 智能体与 MCP 调用方间保持一致。
func CanonicalName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.TrimPrefix(name, "mcp__iot__")
	return name
}

// Options 控制工具调用时的作用域校验与查询上限策略。
type Options struct {
	// StrictScope 强制校验逐工具权限作用域并限制返回条数（用于进程内 Eino 与受控 MCP 工作流运行）。
	StrictScope bool
}

// SystemOverviewInput 为 query_system_overview 的空入参结构。
type SystemOverviewInput struct{}

// DeviceLatestInput 查询单台设备的最新状态与实时遥测快照。
type DeviceLatestInput struct {
	DeviceID string `json:"deviceId" jsonschema:"required,description=设备 ID"`
}

// DeviceLatestOutput 合并设备在线/业务状态与最新标准消息遥测属性值及物模型单位映射。
type DeviceLatestOutput struct {
	model.DeviceState
	DeviceName    string            `json:"deviceName,omitempty"`
	Category      string            `json:"category,omitempty"`
	MessageAt     int64             `json:"messageAt,omitempty"`
	Properties    map[string]any    `json:"properties,omitempty"`
	Event         map[string]any    `json:"event,omitempty"`
	PropertyUnits map[string]string `json:"propertyUnits,omitempty"`
}

// ProductThingModelInput 按产品 ID 或消防品类查询产品物模型（属性、事件、指令与故障码词典）。
type ProductThingModelInput struct {
	ProductID string `json:"productId,omitempty" jsonschema:"description=产品 ID；留空时返回全部产品（或按 category 过滤）"`
	Category  string `json:"category,omitempty" jsonschema:"description=消防设备品类，如 smoke_detector/water_pressure/electrical_fire"`
}

// DevicesQueryInput 按条件筛选当前租户下的已授权设备。
type DevicesQueryInput struct {
	Q          string `json:"q,omitempty" jsonschema:"description=设备名称或 ID 关键词"`
	Status     string `json:"status,omitempty" jsonschema:"description=业务状态：ONLINE/OFFLINE/ALARM/SUSPECTED_OFFLINE/NEVER_SEEN"`
	ProductID  string `json:"productId,omitempty" jsonschema:"description=产品 ID"`
	Category   string `json:"category,omitempty" jsonschema:"description=消防设备品类，如 smoke_detector/water_pressure/electrical_fire"`
	SiteID     string `json:"siteId,omitempty" jsonschema:"description=单位 ID"`
	BuildingID string `json:"buildingId,omitempty" jsonschema:"description=建筑 ID"`
	Limit      int    `json:"limit,omitempty" jsonschema:"description=返回条数，默认 20，最多 50"`
}

// SiteTopologyInput 为 query_site_topology 的空入参结构。
type SiteTopologyInput struct{}

// InspectionSummaryInput 为 query_inspection_summary 的空入参结构。
type InspectionSummaryInput struct{}

// AlarmListInput 按条件筛选当前租户的告警列表。
type AlarmListInput struct {
	DeviceID string `json:"deviceId,omitempty" jsonschema:"description=设备 ID"`
	Status   string `json:"status,omitempty" jsonschema:"description=告警状态，如 ACTIVE/ACKED/RECOVERED/CLOSED"`
	Level    string `json:"level,omitempty" jsonschema:"description=告警等级"`
	Start    int64  `json:"start,omitempty" jsonschema:"description=开始时间（毫秒时间戳）"`
	End      int64  `json:"end,omitempty" jsonschema:"description=结束时间（毫秒时间戳）"`
	Limit    int    `json:"limit,omitempty" jsonschema:"description=默认 20，最多 50"`
	Offset   int    `json:"offset,omitempty" jsonschema:"description=分页偏移量"`
}

// AlarmDetailInput 查询单条告警的完整详情。
type AlarmDetailInput struct {
	AlarmID string `json:"alarmId" jsonschema:"required,description=告警 ID"`
}

// PropertyHistoryInput 查询设备单个属性的历史遥测样本。
type PropertyHistoryInput struct {
	DeviceID     string `json:"deviceId" jsonschema:"required,description=设备 ID"`
	PropertyCode string `json:"propertyCode" jsonschema:"required,description=属性编码"`
	Start        int64  `json:"start" jsonschema:"required,description=开始时间（毫秒时间戳）"`
	End          int64  `json:"end" jsonschema:"required,description=结束时间（毫秒时间戳）"`
	Limit        int    `json:"limit,omitempty" jsonschema:"description=返回条数上限"`
}

// SimilarAlarmsInput 查询同一设备的历史告警。
type SimilarAlarmsInput struct {
	DeviceID  string `json:"deviceId" jsonschema:"required,description=设备 ID"`
	AlarmType string `json:"alarmType,omitempty" jsonschema:"description=告警类型，如 SMOKE_DETECTED；为空时不限类型"`
	Limit     int    `json:"limit,omitempty" jsonschema:"description=默认 20，最多 50"`
	Offset    int    `json:"offset,omitempty" jsonschema:"description=分页偏移量"`
}

// KnowledgeBaseInput 检索绑定到当前工作流的知识文档。
type KnowledgeBaseInput struct {
	Question   string  `json:"question" jsonschema:"required,description=检索问题"`
	WorkflowID string  `json:"workflowId" jsonschema:"required,description=当前智能体工作流 ID"`
	Limit      int     `json:"limit,omitempty" jsonschema:"description=返回条数上限"`
	MinScore   float64 `json:"minScore,omitempty" jsonschema:"description=最低相关性阈值"`
}

// CreateRuleDraftInput 校验并保存待人工确认的禁用规则草稿。
type CreateRuleDraftInput struct {
	RuleJSON  string `json:"ruleJson" jsonschema:"required,description=规则 JSON 对象文本"`
	InputText string `json:"inputText,omitempty" jsonschema:"description=用户原始需求，用于审计"`
}

// QuerySystemOverview 返回调用方可见的产品、设备、告警、规则与知识文档统计信息。
func QuerySystemOverview(ctx context.Context, engine *core.Engine, opts Options, _ SystemOverviewInput) (map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQuerySystemOverview, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	v, err := BuildSystemOverview(ctx, engine, tenant)
	recordAudit(ctx, engine, ToolQuerySystemOverview, map[string]any{}, v, err)
	return v, err
}

// QueryDeviceLatest 返回单台设备的最新在线与业务状态、最新遥测属性快照及物模型字段单位。
func QueryDeviceLatest(ctx context.Context, engine *core.Engine, opts Options, in DeviceLatestInput) (DeviceLatestOutput, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQueryDeviceLatest, opts.StrictScope)
	if err != nil {
		return DeviceLatestOutput{}, err
	}
	st, err := engine.Repo.GetDeviceState(ctx, tenant, in.DeviceID)
	if err != nil {
		recordAudit(ctx, engine, ToolQueryDeviceLatest, map[string]any{"deviceId": in.DeviceID}, nil, err)
		return DeviceLatestOutput{}, err
	}
	out := DeviceLatestOutput{DeviceState: st}
	if dev, devErr := engine.Repo.GetManagedDevice(ctx, tenant, in.DeviceID); devErr == nil {
		out.DeviceName = dev.Name
		if out.ProductID == "" {
			out.ProductID = dev.ProductID
		}
	}
	if msg, msgErr := engine.Repo.GetLatestMessage(ctx, tenant, in.DeviceID); msgErr == nil {
		out.Properties = msg.Properties
		out.Event = msg.Event
		out.MessageAt = msg.Timestamp
		if out.ProductID == "" {
			out.ProductID = msg.ProductID
		}
	}
	if out.ProductID != "" {
		if prod, prodErr := engine.Repo.GetProduct(ctx, tenant, out.ProductID); prodErr == nil {
			out.Category = prod.Category
			if prod.ThingModel != nil && len(prod.ThingModel.Properties) > 0 {
				units := make(map[string]string, len(prod.ThingModel.Properties))
				for _, prop := range prod.ThingModel.Properties {
					if prop.Identifier == "" {
						continue
					}
					label := prop.Name
					if prop.Unit != "" {
						label = strings.TrimSpace(label + " (" + prop.Unit + ")")
					}
					if label != "" {
						units[prop.Identifier] = label
					}
				}
				if len(units) > 0 {
					out.PropertyUnits = units
				}
			}
		}
	}
	recordAudit(ctx, engine, ToolQueryDeviceLatest, map[string]any{"deviceId": in.DeviceID}, out, nil)
	return out, nil
}

// QueryProductThingModel 查询当前租户产品的物模型定义（属性、事件、控制指令及故障码词典）。
func QueryProductThingModel(ctx context.Context, engine *core.Engine, opts Options, in ProductThingModelInput) (map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQueryDeviceLatest, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	productID := strings.TrimSpace(in.ProductID)
	category := strings.TrimSpace(in.Category)
	auditIn := map[string]any{"productId": productID, "category": category}
	products, err := engine.Repo.ListProducts(ctx, tenant)
	if err != nil {
		recordAudit(ctx, engine, ToolQueryProductThingModel, auditIn, nil, err)
		return nil, err
	}
	items := make([]map[string]any, 0, len(products))
	for _, p := range products {
		if productID != "" && p.ID != productID {
			continue
		}
		if category != "" && !strings.EqualFold(p.Category, category) {
			continue
		}
		entry := map[string]any{
			"id":          p.ID,
			"name":        p.Name,
			"category":    p.Category,
			"transport":   p.Transport,
			"status":      p.Status,
			"description": p.Description,
		}
		if p.ThingModel != nil {
			entry["thingModel"] = p.ThingModel
		}
		if fc, ok := p.Metadata["faultCodes"]; ok && fc != nil {
			entry["faultCodes"] = fc
		}
		items = append(items, entry)
		if len(items) >= 30 {
			break
		}
	}
	res := map[string]any{"items": items, "total": len(items)}
	recordAudit(ctx, engine, ToolQueryProductThingModel, auditIn, res, nil)
	return res, nil
}

// QueryDevices 在调用方的租户与设备范围内按条件返回已授权设备的精简摘要。
func QueryDevices(ctx context.Context, engine *core.Engine, opts Options, in DevicesQueryInput) (map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQueryDeviceLatest, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	q := strings.TrimSpace(in.Q)
	status := strings.ToUpper(strings.TrimSpace(in.Status))
	productID := strings.TrimSpace(in.ProductID)
	category := strings.TrimSpace(in.Category)
	siteID := strings.TrimSpace(in.SiteID)
	buildingID := strings.TrimSpace(in.BuildingID)
	limit := BoundedLimit(in.Limit, 20, 50)
	auditIn := map[string]any{"q": q, "status": status, "productId": productID, "category": category, "siteId": siteID, "buildingId": buildingID, "limit": limit}

	var (
		products  []model.Product
		prodErr   error
		siteState model.SiteState
		siteErr   error
		wg        sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		products, prodErr = engine.Repo.ListProducts(ctx, tenant)
	}()
	go func() {
		defer wg.Done()
		siteState, siteErr = engine.Repo.LoadSiteState(ctx, tenant)
	}()
	wg.Wait()
	if prodErr != nil {
		recordAudit(ctx, engine, ToolQueryDevices, auditIn, nil, prodErr)
		return nil, prodErr
	}
	if siteErr != nil && (siteID != "" || buildingID != "") {
		recordAudit(ctx, engine, ToolQueryDevices, auditIn, nil, siteErr)
		return nil, siteErr
	}

	productByID := make(map[string]model.Product, len(products))
	for _, p := range products {
		productByID[p.ID] = p
	}

	filter := ports.DeviceFilter{
		TenantID: tenant,
		Query:    q,
		Runtime:  status,
	}
	if productID != "" || category != "" {
		filter.RestrictProducts = true
		matched := []string{}
		for _, p := range products {
			if productID != "" && p.ID != productID {
				continue
			}
			if category != "" && !strings.EqualFold(p.Category, category) {
				continue
			}
			matched = append(matched, p.ID)
		}
		if len(matched) == 0 && productID != "" && category == "" {
			matched = append(matched, productID)
		}
		filter.ProductIDs = matched
	}
	unitNames := make(map[string]string, len(siteState.Units))
	for _, u := range siteState.Units {
		unitNames[u.ID] = u.Name
	}
	buildingNames := make(map[string]string, len(siteState.Buildings))
	for _, b := range siteState.Buildings {
		buildingNames[b.ID] = b.Name
	}
	floorNames := make(map[string]string, len(siteState.Floors))
	for _, fl := range siteState.Floors {
		floorNames[fl.ID] = fl.Name
	}
	devicePoint := make(map[string]model.SitePoint, len(siteState.Points))
	siteAllowed := map[string]bool{}
	for _, p := range siteState.Points {
		if p.DeviceID == "" || !devicescope.Allowed(ctx, tenant, p.DeviceID) {
			continue
		}
		if existing, ok := devicePoint[p.DeviceID]; !ok || (existing.ComponentID != "" && p.ComponentID == "") {
			devicePoint[p.DeviceID] = p
		}
		if (siteID == "" || p.UnitID == siteID) && (buildingID == "" || p.BuildingID == buildingID) {
			siteAllowed[p.DeviceID] = true
		}
	}

	if siteID != "" || buildingID != "" {
		if len(siteAllowed) == 0 {
			out := map[string]any{"items": []map[string]any{}, "total": 0, "limit": limit}
			recordAudit(ctx, engine, ToolQueryDevices, auditIn, out, nil)
			return out, nil
		}
		allowedIDs := make([]string, 0, len(siteAllowed))
		for id := range siteAllowed {
			allowedIDs = append(allowedIDs, id)
		}
		slices.Sort(allowedIDs)
		filter.RestrictDevices = true
		filter.DeviceIDs = allowedIDs
	}
	devices, total, err := engine.Repo.ListManagedDevicesFiltered(ctx, filter, limit, 0)
	if err != nil {
		recordAudit(ctx, engine, ToolQueryDevices, auditIn, nil, err)
		return nil, err
	}

	ids := make([]string, 0, len(devices))
	for _, d := range devices {
		ids = append(ids, d.ID)
	}
	states := map[string]model.DeviceState{}
	if len(ids) > 0 {
		states, err = engine.Repo.GetDeviceStatesByIDs(ctx, tenant, ids)
		if err != nil {
			recordAudit(ctx, engine, ToolQueryDevices, auditIn, nil, err)
			return nil, err
		}
	}

	items := make([]map[string]any, 0, len(devices))
	for _, d := range devices {
		st := states[d.ID]
		businessStatus := st.BusinessStatus
		if businessStatus == "" {
			businessStatus = "NEVER_SEEN"
		}
		location := ""
		if pt, ok := devicePoint[d.ID]; ok {
			parts := []string{}
			if name := strings.TrimSpace(unitNames[pt.UnitID]); name != "" {
				parts = append(parts, name)
			}
			if name := strings.TrimSpace(buildingNames[pt.BuildingID]); name != "" {
				parts = append(parts, name)
			}
			if name := strings.TrimSpace(floorNames[pt.FloorID]); name != "" {
				parts = append(parts, name)
			}
			location = strings.Join(parts, " / ")
		}
		items = append(items, map[string]any{
			"deviceId":       d.ID,
			"name":           d.Name,
			"productId":      d.ProductID,
			"category":       productByID[d.ProductID].Category,
			"businessStatus": businessStatus,
			"dataStatus":     st.DataStatus,
			"gatewayId":      d.GatewayID,
			"location":       location,
			"lastSeenAt":     st.LastSeenAt,
		})
	}
	out := map[string]any{"items": items, "total": total, "limit": limit}
	recordAudit(ctx, engine, ToolQueryDevices, auditIn, out, nil)
	return out, nil
}

// QuerySiteTopology 返回调用方租户与设备范围内已授权的单位、建筑、楼层拓扑及点位/设备统计。
func QuerySiteTopology(ctx context.Context, engine *core.Engine, opts Options, _ SiteTopologyInput) (map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQuerySystemOverview, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	state, err := engine.Repo.LoadSiteState(ctx, tenant)
	if err != nil {
		recordAudit(ctx, engine, ToolQuerySiteTopology, map[string]any{}, nil, err)
		return nil, err
	}
	limited := devicescope.Limited(ctx)
	unitPoints, bldgPoints, floorPoints := map[string]int{}, map[string]int{}, map[string]int{}
	unitDevs, bldgDevs, floorDevs := map[string]map[string]bool{}, map[string]map[string]bool{}, map[string]map[string]bool{}
	allDevs := map[string]bool{}
	totalPoints := 0

	addDev := func(m map[string]map[string]bool, key, devID string) {
		if key == "" || devID == "" {
			return
		}
		if m[key] == nil {
			m[key] = map[string]bool{}
		}
		m[key][devID] = true
	}
	for _, p := range state.Points {
		if !devicescope.Allowed(ctx, tenant, p.DeviceID) {
			continue
		}
		totalPoints++
		if p.DeviceID != "" {
			allDevs[p.DeviceID] = true
		}
		if p.UnitID != "" {
			unitPoints[p.UnitID]++
			addDev(unitDevs, p.UnitID, p.DeviceID)
		}
		if p.BuildingID != "" {
			bldgPoints[p.BuildingID]++
			addDev(bldgDevs, p.BuildingID, p.DeviceID)
		}
		if p.FloorID != "" {
			floorPoints[p.FloorID]++
			addDev(floorDevs, p.FloorID, p.DeviceID)
		}
	}

	floorsByBuilding := map[string][]map[string]any{}
	visibleFloors := 0
	for _, fl := range state.Floors {
		if limited && floorPoints[fl.ID] == 0 {
			continue
		}
		visibleFloors++
		floorsByBuilding[fl.BuildingID] = append(floorsByBuilding[fl.BuildingID], map[string]any{
			"id":          fl.ID,
			"name":        fl.Name,
			"level":       fl.Level,
			"pointCount":  floorPoints[fl.ID],
			"deviceCount": len(floorDevs[fl.ID]),
		})
	}

	buildingsByUnit := map[string][]map[string]any{}
	visibleBuildings := 0
	for _, b := range state.Buildings {
		floors := floorsByBuilding[b.ID]
		if limited && bldgPoints[b.ID] == 0 && len(floors) == 0 {
			continue
		}
		visibleBuildings++
		if floors == nil {
			floors = []map[string]any{}
		}
		buildingsByUnit[b.UnitID] = append(buildingsByUnit[b.UnitID], map[string]any{
			"id":          b.ID,
			"name":        b.Name,
			"aboveFloors": b.AboveFloors,
			"belowFloors": b.BelowFloors,
			"pointCount":  bldgPoints[b.ID],
			"deviceCount": len(bldgDevs[b.ID]),
			"floors":      floors,
		})
	}

	units := make([]map[string]any, 0, len(state.Units))
	for _, u := range state.Units {
		buildings := buildingsByUnit[u.ID]
		if limited && unitPoints[u.ID] == 0 && len(buildings) == 0 {
			continue
		}
		if buildings == nil {
			buildings = []map[string]any{}
		}
		units = append(units, map[string]any{
			"id":            u.ID,
			"name":          u.Name,
			"code":          u.Code,
			"address":       u.Address,
			"buildingCount": len(buildings),
			"pointCount":    unitPoints[u.ID],
			"deviceCount":   len(unitDevs[u.ID]),
			"buildings":     buildings,
		})
	}

	out := map[string]any{
		"tenantId":      tenant,
		"unitCount":     len(units),
		"buildingCount": visibleBuildings,
		"floorCount":    visibleFloors,
		"pointCount":    totalPoints,
		"deviceCount":   len(allDevs),
		"units":         units,
	}
	recordAudit(ctx, engine, ToolQuerySiteTopology, map[string]any{}, out, nil)
	return out, nil
}

// QueryInspectionSummary 返回调用方租户及权限范围内最近一次已完成的智能巡检摘要与前 15 条高风险隐患。
func QueryInspectionSummary(ctx context.Context, engine *core.Engine, opts Options, _ InspectionSummaryInput) (map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQuerySystemOverview, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	if scope, ok := devicescope.FromContext(ctx); ok && (!scope.All || scope.Tenant != tenant) {
		err = errors.New("仅全量设备范围用户可查询智能巡检报告摘要")
		recordAudit(ctx, engine, ToolQueryInspectionSummary, map[string]any{}, nil, err)
		return nil, err
	}
	job, err := engine.Repo.LatestHealthInspectionSummary(ctx, tenant, "succeeded")
	if err != nil {
		if errors.Is(err, model.ErrNotFound) {
			out := map[string]any{"found": false, "message": "暂无已完成的智能巡检报告"}
			recordAudit(ctx, engine, ToolQueryInspectionSummary, map[string]any{}, out, nil)
			return out, nil
		}
		recordAudit(ctx, engine, ToolQueryInspectionSummary, map[string]any{}, nil, err)
		return nil, err
	}
	const topFindingsCap = 15
	topFindings := []map[string]any{}
	if page, pageErr := engine.Repo.HealthInspectionPage(ctx, tenant, job.ID, topFindingsCap, 0); pageErr == nil {
		for _, item := range page.Report.Items {
			if strings.EqualFold(item.Severity, "INFO") {
				continue
			}
			topFindings = append(topFindings, map[string]any{
				"deviceId":         item.DeviceID,
				"deviceName":       item.DeviceName,
				"productId":        item.ProductID,
				"deviceCategory":   item.DeviceCategory,
				"buildingId":       item.BuildingID,
				"businessStatus":   item.BusinessStatus,
				"severity":         item.Severity,
				"activeAlarmCount": item.ActiveAlarmCount,
				"findings":         item.Findings,
			})
			if len(topFindings) >= topFindingsCap {
				break
			}
		}
	}
	out := map[string]any{
		"found":       true,
		"reportId":    job.ID,
		"generatedAt": job.Report.GeneratedAt,
		"summary":     job.Report.Summary,
		"counts":      job.Report.Counts,
		"aiAdvice":    job.Report.AIAdvice,
		"topFindings": topFindings,
		"warnings":    job.Report.Warnings,
	}
	recordAudit(ctx, engine, ToolQueryInspectionSummary, map[string]any{}, out, nil)
	return out, nil
}

// QueryAlarmList 分页返回告警摘要列表。
func QueryAlarmList(ctx context.Context, engine *core.Engine, opts Options, in AlarmListInput) (map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQueryAlarmList, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	filter := ports.AlarmFilter{
		TenantID: tenant,
		DeviceID: in.DeviceID,
		Status:   in.Status,
		Level:    in.Level,
		Start:    in.Start,
		End:      in.End,
	}
	v, err := alarmPage(ctx, engine, filter, "", in.Limit, in.Offset)
	recordAudit(ctx, engine, ToolQueryAlarmList, map[string]any{"deviceId": filter.DeviceID, "status": filter.Status, "level": filter.Level}, v, err)
	return v, err
}

// QueryAlarmDetail 在调用方权限范围内返回单条告警的完整详情。
func QueryAlarmDetail(ctx context.Context, engine *core.Engine, opts Options, in AlarmDetailInput) (model.Alarm, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQueryAlarmDetail, opts.StrictScope)
	if err != nil {
		return model.Alarm{}, err
	}
	// 带范围过滤的仓储对未授权设备的告警与不存在的告警返回一致错误，避免越权探测。
	v, err := engine.Repo.GetAlarm(ctx, tenant, in.AlarmID)
	if err != nil {
		err = errors.New("告警不存在或无访问权限")
	}
	recordAudit(ctx, engine, ToolQueryAlarmDetail, map[string]any{"alarmId": in.AlarmID}, v, err)
	return v, err
}

// QueryPropertyHistory 返回单个设备属性的历史遥测样本。
func QueryPropertyHistory(ctx context.Context, engine *core.Engine, opts Options, in PropertyHistoryInput) ([]map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQueryPropertyHistory, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 1000
	}
	if opts.StrictScope {
		limit = BoundedLimit(in.Limit, 200, 500)
	}
	end := in.End
	if end == 0 {
		end = time.Now().UnixMilli()
	}
	v, err := engine.Repo.PropertyHistory(ctx, tenant, in.DeviceID, in.PropertyCode, in.Start, end, limit)
	recordAudit(ctx, engine, ToolQueryPropertyHistory, map[string]any{"deviceId": in.DeviceID, "propertyCode": in.PropertyCode}, v, err)
	return v, err
}

// QuerySimilarAlarms 返回同一设备的历史告警摘要。
func QuerySimilarAlarms(ctx context.Context, engine *core.Engine, opts Options, in SimilarAlarmsInput) (map[string]any, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQuerySimilarAlarms, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	alarmType := strings.ToUpper(strings.TrimSpace(in.AlarmType))
	v, err := alarmPage(ctx, engine, ports.AlarmFilter{TenantID: tenant, DeviceID: in.DeviceID}, alarmType, in.Limit, in.Offset)
	recordAudit(ctx, engine, ToolQuerySimilarAlarms, map[string]any{"deviceId": in.DeviceID, "alarmType": alarmType}, v, err)
	return v, err
}

// QueryKnowledgeBase 检索绑定到当前 Agent 工作流的知识文档。
func QueryKnowledgeBase(ctx context.Context, engine *core.Engine, opts Options, in KnowledgeBaseInput) ([]ports.KnowledgeHit, error) {
	tenant, err := tenantForTool(ctx, auth.ScopeQueryKnowledgeBase, opts.StrictScope)
	if err != nil {
		return nil, err
	}
	if engine.KB == nil {
		return nil, errors.New("knowledge base disabled")
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 5
	}
	if opts.StrictScope {
		limit = BoundedLimit(in.Limit, 5, 20)
	}
	workflowID := strings.TrimSpace(in.WorkflowID)
	minScore := in.MinScore
	if c, ok := auth.ClaimsFromContext(ctx); ok && c.TokenUse == auth.TokenWorkflowMCP {
		if c.Knowledge == nil || strings.TrimSpace(c.Knowledge.WorkflowID) == "" {
			scopeErr := errors.New("当前运行未获此工作流的知识库访问范围")
			recordAudit(ctx, engine, ToolQueryKnowledgeBase, map[string]any{"question": in.Question, "workflowId": workflowID, "limit": limit, "minScore": minScore}, nil, scopeErr)
			return nil, scopeErr
		}
		workflowID = strings.TrimSpace(c.Knowledge.WorkflowID)
		if c.Knowledge.TopK > 0 && limit > c.Knowledge.TopK {
			limit = c.Knowledge.TopK
		}
		if minScore < c.Knowledge.MinScore {
			minScore = c.Knowledge.MinScore
		}
	}
	if workflowID == "" {
		wfErr := errors.New("workflowId is required")
		recordAudit(ctx, engine, ToolQueryKnowledgeBase, map[string]any{"question": in.Question, "workflowId": workflowID, "limit": limit, "minScore": minScore}, nil, wfErr)
		return nil, wfErr
	}
	var productIDs, categories, tags []string
	if engine.Repo != nil {
		binding, bindErr := engine.Repo.GetWorkflowKnowledgeBinding(ctx, tenant, workflowID)
		if bindErr != nil {
			bindErr = fmt.Errorf("读取智能体知识策略失败：%w", bindErr)
			recordAudit(ctx, engine, ToolQueryKnowledgeBase, map[string]any{"question": in.Question, "workflowId": workflowID, "limit": limit, "minScore": minScore}, nil, bindErr)
			return nil, bindErr
		}
		if binding.WorkflowID != "" {
			if binding.RetrievalMode == "disabled" {
				disabledErr := errors.New("当前智能体已禁用知识库检索")
				recordAudit(ctx, engine, ToolQueryKnowledgeBase, map[string]any{"question": in.Question, "workflowId": workflowID, "limit": limit, "minScore": minScore}, nil, disabledErr)
				return nil, disabledErr
			}
			if binding.TopK > 0 && limit > binding.TopK {
				limit = binding.TopK
			}
			if minScore < binding.MinScore {
				minScore = binding.MinScore
			}
			productIDs = binding.ProductIDs
			categories = binding.Categories
			tags = binding.Tags
		}
	}
	input := map[string]any{"question": in.Question, "workflowId": workflowID, "limit": limit, "minScore": minScore}
	if filtered, ok := engine.KB.(ports.FilteredKnowledgeBase); ok {
		v, searchErr := filtered.SearchKnowledge(ctx, ports.KnowledgeSearchRequest{
			TenantID:   tenant,
			WorkflowID: workflowID,
			Question:   in.Question,
			Limit:      limit,
			MinScore:   minScore,
			ProductIDs: productIDs,
			Categories: categories,
			Tags:       tags,
		})
		recordAudit(ctx, engine, ToolQueryKnowledgeBase, input, v, searchErr)
		return v, searchErr
	}
	searchErr := fmt.Errorf("workflow-bound knowledge search is not supported by the configured index")
	recordAudit(ctx, engine, ToolQueryKnowledgeBase, input, nil, searchErr)
	return nil, searchErr
}

// CreateRuleDraft 校验并持久化一条需人工确认启用的禁用告警规则草稿。
func CreateRuleDraft(ctx context.Context, engine *core.Engine, opts Options, in CreateRuleDraftInput) (map[string]any, error) {
	var (
		tenant string
		err    error
	)
	if opts.StrictScope {
		tenant, err = tenantForTool(ctx, auth.ScopeCreateRuleDraft, true)
	} else {
		// 浏览器会话在此处不携带细粒度操作权限，因此受控 AI 运行之外仅内置管理员可保存规则草稿。
		tenant, err = builtinAdminTenant(ctx)
	}
	if err != nil {
		return nil, err
	}
	ruleJSON := strings.TrimSpace(in.RuleJSON)
	inputText := strings.TrimSpace(in.InputText)
	if ruleJSON == "" {
		return nil, errors.New("ruleJson is required")
	}
	if len(ruleJSON) > 65536 {
		return nil, errors.New("ruleJson exceeds 65536 bytes")
	}
	v, draftErr := aioutput.DecodeRuleDraft(ruleJSON)
	if draftErr == nil {
		v.TenantID, v.Enabled, v.Expression = tenant, false, ""
		v.ID, v.Version = idgen.Prefixed("rule_draft"), 1
		_, _, draftErr = engine.ValidateRuleDraft(ctx, v)
		if draftErr == nil {
			now := time.Now().UnixMilli()
			v.CreatedAt, v.UpdatedAt = now, now
			draftErr = engine.Repo.CreateRule(ctx, v)
			if draftErr == nil {
				engine.RulesChanged(tenant)
			}
		}
	}
	output := map[string]any{"kind": "ruleDraft", "draft": v, "persisted": draftErr == nil, "requiresHumanApproval": true}
	recordAudit(ctx, engine, ToolCreateRuleDraft, map[string]any{"inputText": inputText}, output, draftErr)
	if draftErr != nil {
		return nil, draftErr
	}
	return output, nil
}

const (
	alarmPageLimit = 20
	alarmPageMax   = 50
)

func alarmPage(ctx context.Context, engine *core.Engine, filter ports.AlarmFilter, alarmType string, limit, offset int) (map[string]any, error) {
	limit = BoundedLimit(limit, alarmPageLimit, alarmPageMax)
	offset = max(offset, 0)
	filter.Summary = true
	filter.AlarmType = alarmType
	if alarmType != "" && filter.Start == 0 {
		filter.Start = time.Now().Add(-90 * 24 * time.Hour).UnixMilli()
	}
	filter.Limit, filter.Offset = limit, offset
	var (
		items             []model.Alarm
		total             int
		listErr, countErr error
		wg                sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		items, listErr = engine.Repo.ListAlarms(ctx, filter)
	}()
	go func() {
		defer wg.Done()
		total, countErr = engine.Repo.CountAlarms(ctx, filter)
	}()
	wg.Wait()
	if listErr != nil {
		return nil, listErr
	}
	if countErr != nil {
		return nil, countErr
	}
	next := offset + len(items)
	if next >= total {
		next = -1
	}
	return map[string]any{"items": items, "total": total, "nextOffset": next}, nil
}

func tenantForTool(ctx context.Context, scope string, strict bool) (string, error) {
	c, ok := auth.ClaimsFromContext(ctx)
	if !ok || c.TenantID == "" {
		return "", fmt.Errorf("authenticated tenant context is required")
	}
	if strict && (c.TokenUse != auth.TokenWorkflowMCP || !c.HasAudience(auth.MCPAudience) || !c.HasScope(scope)) {
		return "", fmt.Errorf("AI run token is not authorized for %s", scope)
	}
	return c.TenantID, nil
}

func BoundedLimit(value, fallback, maximum int) int {
	if value <= 0 {
		return fallback
	}
	if value > maximum {
		return maximum
	}
	return value
}

func builtinAdminTenant(ctx context.Context) (string, error) {
	c, ok := auth.ClaimsFromContext(ctx)
	if !ok || c.TenantID == "" || c.TokenUse != "" || c.Role != "admin" {
		return "", fmt.Errorf("rule drafts outside a scoped AI run require the built-in administrator")
	}
	return c.TenantID, nil
}

const auditOutputLimit = 4 << 10

func AuditOutput(v any) any {
	encoded, err := json.Marshal(v)
	if err != nil || len(encoded) <= auditOutputLimit {
		return v
	}
	summary := map[string]any{"truncated": true, "bytes": len(encoded)}
	var list []json.RawMessage
	if json.Unmarshal(encoded, &list) == nil {
		summary["items"] = len(list)
	} else {
		var object map[string]json.RawMessage
		if json.Unmarshal(encoded, &object) == nil {
			if json.Unmarshal(object["items"], &list) == nil {
				summary["items"] = len(list)
			}
			if total, ok := object["total"]; ok {
				summary["total"] = total
			}
		}
	}
	return summary
}

// BuiltinToolEnabled 判断内置 AI 工具所属模块在 engine.Plugins 中是否已启用（未安装注册表时默认启用）。
func BuiltinToolEnabled(engine *core.Engine, name string) bool {
	if engine == nil || engine.Plugins == nil {
		return true
	}
	switch CanonicalName(name) {
	case ToolQuerySiteTopology:
		return engine.Plugins.Enabled("sites")
	case ToolQueryInspectionSummary:
		return engine.Plugins.Enabled("ai-inspection")
	case ToolQueryKnowledgeBase:
		return engine.Plugins.Enabled("knowledge")
	default:
		return true
	}
}

// PluginReadOnlyTools 返回已启用 ModulePlugin 注册的只读工具列表。
func PluginReadOnlyTools(engine *core.Engine) []plugin.ReadOnlyToolSpec {
	if engine == nil || engine.Plugins == nil {
		return nil
	}
	return engine.Plugins.ActiveReadOnlyTools()
}

// InvokePluginReadOnlyTool 经由与内置工具一致的租户、严格作用域与审计边界执行插件注册的只读工具。
func InvokePluginReadOnlyTool(ctx context.Context, engine *core.Engine, opts Options, spec plugin.ReadOnlyToolSpec, args map[string]any) (any, error) {
	if args == nil {
		args = map[string]any{}
	}
	scope := strings.TrimSpace(spec.Scope)
	if scope == "" {
		scope = spec.Name
	}
	if _, err := tenantForTool(ctx, scope, opts.StrictScope); err != nil {
		recordAudit(ctx, engine, spec.Name, args, nil, err)
		return nil, err
	}
	v, err := spec.Invoke(ctx, args)
	recordAudit(ctx, engine, spec.Name, args, v, err)
	return v, err
}

func recordAudit(ctx context.Context, engine *core.Engine, tool string, input map[string]any, v any, err error) {
	if engine == nil || engine.Repo == nil {
		return
	}
	c, _ := auth.ClaimsFromContext(ctx)
	traceID := fmt.Sprintf("tool_%d", time.Now().UnixNano())
	if c.RunID != "" {
		traceID = c.RunID
	}
	entry := model.AIToolCallLog{
		ID:        traceID,
		TenantID:  c.TenantID,
		Actor:     c.Username,
		Tool:      tool,
		Input:     input,
		Output:    AuditOutput(v),
		Success:   err == nil,
		CreatedAt: time.Now().UnixMilli(),
	}
	if err != nil {
		entry.Error = err.Error()
	}
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = engine.Repo.SaveAIToolCall(auditCtx, entry)
}
