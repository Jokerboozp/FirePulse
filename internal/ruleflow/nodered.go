package ruleflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

var knownFlowNodeTypes = map[string]bool{
	"trigger.telemetry":    true,
	"trigger.device_state": true,
	"trigger.alarm_event":  true,
	"trigger.cron":         true,
	"logic.filter":         true,
	"logic.switch":         true,
	"logic.window":         true,
	"logic.spatial_check":  true,
	"flow.delay":           true,
	"flow.transform":       true,
	"action.alarm":         true,
	"action.camera":        true,
	"action.device_cmd":    true,
	"action.northbound":    true,
}

// KnownNodeType 判断是否为平台支持的业务规则节点类型。
func KnownNodeType(t string) bool { return knownFlowNodeTypes[t] }

// NodeREDRevision 计算租户全部联动流的组合版本摘要，用于 Node-RED 乐观并发部署校验。
func NodeREDRevision(flows []Flow) string {
	h := sha256.New()
	sorted := slices.Clone(flows)
	slices.SortFunc(sorted, func(a, b Flow) int { return strings.Compare(a.ID, b.ID) })
	for _, f := range sorted {
		fmt.Fprintf(h, "%s:%d:%s;", f.ID, f.Revision, f.Status)
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:12])
}

// ToNodeRED 将平台规则流集合无损转换为 Node-RED v2 /flows 数据结构（tab + visual extras + wired nodes）。
func ToNodeRED(flows []Flow) (string, []map[string]any) {
	rev := NodeREDRevision(flows)
	items := make([]map[string]any, 0, len(flows)*5)
	for _, f := range flows {
		tab := map[string]any{
			"id":       f.ID,
			"type":     "tab",
			"label":    f.Name,
			"disabled": f.Status != "ENABLED",
			"info":     f.Description,
		}
		items = append(items, tab)
		for _, extra := range f.Extras {
			cloned := maps.Clone(extra)
			cloned["z"] = f.ID
			items = append(items, cloned)
		}
		edgesBySource := map[string][]Edge{}
		for _, e := range f.Edges {
			edgesBySource[e.Source] = append(edgesBySource[e.Source], e)
		}
		for idx, n := range f.Nodes {
			ports := OutputPorts(n.Type, n.Config)
			wires := make([][]string, len(ports))
			for i := range wires {
				wires[i] = []string{}
			}
			portIndex := make(map[string]int, len(ports))
			for i, p := range ports {
				portIndex[p] = i
			}
			for _, e := range edgesBySource[n.ID] {
				if pi, ok := portIndex[e.Port]; ok {
					wires[pi] = append(wires[pi], e.Target)
				} else if len(wires) > 0 {
					wires[0] = append(wires[0], e.Target)
				}
			}
			x := n.Position["x"]
			y := n.Position["y"]
			if x == 0 && y == 0 {
				x = float64(140 + (idx%4)*240)
				y = float64(100 + (idx/4)*120)
			}
			item := flattenNodeToNodeRED(f.ID, n, x, y, len(ports), wires)
			items = append(items, item)
		}
	}
	return rev, items
}

func flattenNodeToNodeRED(tabID string, n Node, x, y float64, outputs int, wires [][]string) map[string]any {
	c := n.Config
	casesText := strings.Join(c.Cases, "\n")
	devicesText := strings.Join(c.Devices, ",")
	fieldsJSON := "{}"
	if len(c.Fields) > 0 {
		if b, err := json.Marshal(c.Fields); err == nil {
			fieldsJSON = string(b)
		}
	}
	dataJSON := "{}"
	if len(c.Data) > 0 {
		if b, err := json.Marshal(c.Data); err == nil {
			dataJSON = string(b)
		}
	}
	headersJSON := "{}"
	if len(c.Headers) > 0 {
		if b, err := json.Marshal(c.Headers); err == nil {
			headersJSON = string(b)
		}
	}
	item := map[string]any{
		"id":                   n.ID,
		"type":                 n.Type,
		"z":                    tabID,
		"name":                 n.Name,
		"info":                 n.Info,
		"x":                    x,
		"y":                    y,
		"outputs":              outputs,
		"wires":                wires,
		"productId":            c.Product,
		"deviceCategory":       c.Category,
		"deviceIds":            devicesText,
		"unitId":               c.Unit,
		"buildingId":           c.Building,
		"floorId":              c.Floor,
		"event":                c.Event,
		"timeoutMinutes":       c.Timeout,
		"cron":                 c.Cron,
		"expression":           c.Expression,
		"activeStart":          c.ActiveStart,
		"activeEnd":            c.ActiveEnd,
		"casesText":            casesText,
		"cases":                c.Cases,
		"condition":            c.Condition,
		"scope":                c.Scope,
		"withinSeconds":        c.Within,
		"minMatchedDevices":    c.Minimum,
		"excludeTriggerDevice": c.Exclude,
		"durationSeconds":      c.Duration,
		"cooldownSeconds":      c.Cooldown,
		"count":                c.Count,
		"property":             c.Property,
		"delta":                c.Delta,
		"recheck":              c.Recheck,
		"fieldsJson":           fieldsJSON,
		"replace":              c.Replace,
		"level":                c.Level,
		"alarmType":            c.AlarmType,
		"titleTemplate":        c.Title,
		"mode":                 c.Mode,
		"alarmNodeId":          c.AlarmNode,
		"deviceId":             c.Device,
		"command":              c.Command,
		"dataJson":             dataJSON,
		"url":                  c.URL,
		"headersJson":          headersJSON,
		"envelope":             c.Envelope,
	}
	if n.Group != "" {
		item["g"] = n.Group
	}
	if n.Disabled {
		item["d"] = true
	}
	return item
}

// SanitizeNodeREDID 将 Node-RED 随机编号（如 "a1b2c3.d4e5"）规范化为符合编译器 ident 约束的编号。
func SanitizeNodeREDID(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		case r == '.':
			b.WriteByte('_')
		}
	}
	out := b.String()
	if len(out) > 80 {
		out = out[:80]
	}
	return out
}

// FromNodeRED 解析 Node-RED 部署提交的 flows 数组，拆分为待保存流与待删除流。
func FromNodeRED(tenant string, items []map[string]any, existing []Flow) ([]Flow, []Flow, error) {
	existingByID := make(map[string]Flow, len(existing))
	for _, f := range existing {
		existingByID[f.ID] = f
	}
	type tabDraft struct {
		id       string
		rawID    string
		name     string
		info     string
		disabled bool
		nodes    []map[string]any
		extras   []map[string]any
	}
	var tabOrder []string
	tabs := map[string]*tabDraft{}
	rawToCleanTab := map[string]string{}

	for _, item := range items {
		if strVal(item, "type") != "tab" {
			continue
		}
		rawID := strVal(item, "id")
		cleanID := SanitizeNodeREDID(rawID)
		if cleanID == "" {
			continue
		}
		if _, dup := tabs[cleanID]; dup {
			return nil, nil, fmt.Errorf("存在重复的工作区标签编号 %q", cleanID)
		}
		name := strings.TrimSpace(strVal(item, "label"))
		if name == "" {
			name = "未命名联动流"
		}
		tabs[cleanID] = &tabDraft{
			id:       cleanID,
			rawID:    rawID,
			name:     name,
			info:     strVal(item, "info"),
			disabled: boolVal(item, "disabled"),
		}
		rawToCleanTab[rawID] = cleanID
		rawToCleanTab[cleanID] = cleanID
		tabOrder = append(tabOrder, cleanID)
	}

	for _, item := range items {
		typ := strVal(item, "type")
		if typ == "" || typ == "tab" || typ == "subflow" {
			continue
		}
		z := rawToCleanTab[strVal(item, "z")]
		tab := tabs[z]
		if tab == nil {
			continue
		}
		if typ == "comment" || typ == "group" {
			cloned := maps.Clone(item)
			cloned["id"] = SanitizeNodeREDID(strVal(item, "id"))
			cloned["z"] = tab.id
			tab.extras = append(tab.extras, cloned)
			continue
		}
		if !KnownNodeType(typ) {
			return nil, nil, fmt.Errorf("工作区「%s」包含不支持的节点类型 %q", tab.name, typ)
		}
		tab.nodes = append(tab.nodes, item)
	}

	seenExisting := map[string]bool{}
	var toSave []Flow
	for _, tabID := range tabOrder {
		tab := tabs[tabID]
		prev, existed := existingByID[tab.id]
		if len(tab.nodes) == 0 {
			// 新建的空白画布标签页允许暂存不触发空流报错；已有流被清空节点则视为删除。
			continue
		}
		if existed {
			seenExisting[tab.id] = true
		}
		flow, err := buildFlowFromTab(tenant, tab.id, tab.name, tab.info, tab.disabled, tab.nodes, tab.extras, prev, existed)
		if err != nil {
			return nil, nil, fmt.Errorf("流「%s」解析失败：%w", tab.name, err)
		}
		toSave = append(toSave, flow)
	}

	var toDelete []Flow
	for _, prev := range existing {
		if !seenExisting[prev.ID] {
			toDelete = append(toDelete, prev)
		}
	}
	return toSave, toDelete, nil
}

func buildFlowFromTab(
	tenant, id, name, info string,
	disabled bool,
	rawNodes []map[string]any,
	extras []map[string]any,
	prev Flow,
	existed bool,
) (Flow, error) {
	status := "ENABLED"
	if disabled {
		status = "DISABLED"
	}
	f := Flow{
		ID:          id,
		Tenant:      tenant,
		Name:        name,
		Description: info,
		Status:      status,
		Origin:      "MANUAL",
		Extras:      extras,
	}
	if existed {
		f.Revision = prev.Revision
		if prev.Origin != "" {
			f.Origin = prev.Origin
		}
	}

	idMap := make(map[string]string, len(rawNodes))
	for _, rn := range rawNodes {
		rawID := strVal(rn, "id")
		cleanID := SanitizeNodeREDID(rawID)
		if cleanID == "" {
			return f, fmt.Errorf("节点缺少有效编号")
		}
		idMap[rawID] = cleanID
		idMap[cleanID] = cleanID
	}

	edgeSeq := 0
	for _, rn := range rawNodes {
		rawID := strVal(rn, "id")
		nodeID := idMap[rawID]
		typ := strVal(rn, "type")
		cfg, err := parseNodeREDConfig(typ, rn, idMap)
		if err != nil {
			return f, fmt.Errorf("节点 %s (%s): %w", firstNonEmpty(strVal(rn, "name"), nodeID), typ, err)
		}
		node := Node{
			ID:       nodeID,
			Type:     typ,
			Name:     strings.TrimSpace(strVal(rn, "name")),
			Info:     strVal(rn, "info"),
			Group:    SanitizeNodeREDID(strVal(rn, "g")),
			Disabled: boolVal(rn, "d"),
			Position: map[string]float64{"x": floatVal(rn, "x"), "y": floatVal(rn, "y")},
			Config:   cfg,
		}
		f.Nodes = append(f.Nodes, node)

		ports := OutputPorts(typ, cfg)
		wires := parseWires(rn["wires"])
		for portIdx, targets := range wires {
			if portIdx >= len(ports) {
				break
			}
			portName := ports[portIdx]
			seenTarget := map[string]bool{}
			for _, rawTarget := range targets {
				targetID := idMap[rawTarget]
				if targetID == "" || targetID == nodeID || seenTarget[targetID] {
					continue
				}
				seenTarget[targetID] = true
				edgeSeq++
				f.Edges = append(f.Edges, Edge{
					ID:     fmt.Sprintf("e_%s_%d", nodeID, edgeSeq),
					Source: nodeID,
					Port:   portName,
					Target: targetID,
				})
			}
		}
	}
	return f, nil
}

func parseNodeREDConfig(typ string, rn map[string]any, idMap map[string]string) (Config, error) {
	var c Config
	if nested, ok := rn["config"].(map[string]any); ok && len(nested) > 0 {
		if b, err := json.Marshal(nested); err == nil {
			_ = json.Unmarshal(b, &c)
		}
	}
	setStr := func(dst *string, key string) {
		if v, ok := rn[key]; ok {
			*dst = strings.TrimSpace(fmt.Sprint(v))
		}
	}
	setStr(&c.Product, "productId")
	setStr(&c.Category, "deviceCategory")
	setStr(&c.Unit, "unitId")
	setStr(&c.Building, "buildingId")
	setStr(&c.Floor, "floorId")
	setStr(&c.Event, "event")
	setStr(&c.Cron, "cron")
	setStr(&c.Expression, "expression")
	setStr(&c.ActiveStart, "activeStart")
	setStr(&c.ActiveEnd, "activeEnd")
	setStr(&c.Condition, "condition")
	setStr(&c.Scope, "scope")
	setStr(&c.Property, "property")
	setStr(&c.Level, "level")
	setStr(&c.AlarmType, "alarmType")
	setStr(&c.Title, "titleTemplate")
	setStr(&c.Mode, "mode")
	setStr(&c.AlarmNode, "alarmNodeId")
	if c.AlarmNode != "" {
		if mapped := idMap[c.AlarmNode]; mapped != "" {
			c.AlarmNode = mapped
		} else {
			c.AlarmNode = SanitizeNodeREDID(c.AlarmNode)
		}
	}
	setStr(&c.Device, "deviceId")
	setStr(&c.Command, "command")
	setStr(&c.URL, "url")

	if _, ok := rn["timeoutMinutes"]; ok {
		c.Timeout = int64(floatVal(rn, "timeoutMinutes"))
	}
	if _, ok := rn["withinSeconds"]; ok {
		c.Within = int64(floatVal(rn, "withinSeconds"))
	}
	if _, ok := rn["minMatchedDevices"]; ok {
		c.Minimum = int(floatVal(rn, "minMatchedDevices"))
	}
	if _, ok := rn["durationSeconds"]; ok {
		c.Duration = int64(floatVal(rn, "durationSeconds"))
	}
	if _, ok := rn["cooldownSeconds"]; ok {
		c.Cooldown = int64(floatVal(rn, "cooldownSeconds"))
	}
	if _, ok := rn["count"]; ok {
		c.Count = int(floatVal(rn, "count"))
	}
	if _, ok := rn["delta"]; ok {
		c.Delta = floatVal(rn, "delta")
	}
	if _, ok := rn["excludeTriggerDevice"]; ok {
		c.Exclude = boolVal(rn, "excludeTriggerDevice")
	}
	if _, ok := rn["recheck"]; ok {
		c.Recheck = boolVal(rn, "recheck")
	}
	if _, ok := rn["replace"]; ok {
		c.Replace = boolVal(rn, "replace")
	}
	if _, ok := rn["envelope"]; ok {
		c.Envelope = boolVal(rn, "envelope")
	}

	if rawDevices, ok := rn["deviceIds"]; ok {
		switch typed := rawDevices.(type) {
		case []any:
			c.Devices = nil
			for _, item := range typed {
				if s := strings.TrimSpace(fmt.Sprint(item)); s != "" {
					c.Devices = append(c.Devices, s)
				}
			}
		case []string:
			c.Devices = typed
		case string:
			c.Devices = splitNonEmpty(typed, func(r rune) bool { return r == ',' || r == '，' || r == '\n' })
		}
	}

	if rawCases, ok := rn["cases"]; ok {
		switch typed := rawCases.(type) {
		case []any:
			c.Cases = nil
			for _, item := range typed {
				if s := strings.TrimSpace(fmt.Sprint(item)); s != "" {
					c.Cases = append(c.Cases, s)
				}
			}
		case []string:
			if len(typed) > 0 {
				c.Cases = typed
			}
		}
	}
	if len(c.Cases) == 0 {
		if text := strings.TrimSpace(strVal(rn, "casesText")); text != "" {
			c.Cases = splitNonEmpty(text, func(r rune) bool { return r == '\n' })
		}
	}

	if rawFields := strings.TrimSpace(strVal(rn, "fieldsJson")); rawFields != "" && rawFields != "{}" {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(rawFields), &parsed); err != nil {
			return c, fmt.Errorf("字段映射 JSON 格式无效")
		}
		c.Fields = make(map[string]string, len(parsed))
		for k, v := range parsed {
			if strings.TrimSpace(k) != "" {
				c.Fields[strings.TrimSpace(k)] = fmt.Sprint(v)
			}
		}
	}
	if typ == "action.device_cmd" {
		if rawData := strings.TrimSpace(strVal(rn, "dataJson")); rawData != "" {
			var parsed map[string]any
			if err := json.Unmarshal([]byte(rawData), &parsed); err != nil {
				return c, fmt.Errorf("指令参数 JSON 格式无效")
			}
			c.Data = parsed
		}
		if c.Data == nil {
			c.Data = map[string]any{}
		}
	}
	if rawHeaders := strings.TrimSpace(strVal(rn, "headersJson")); rawHeaders != "" && rawHeaders != "{}" {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(rawHeaders), &parsed); err != nil {
			return c, fmt.Errorf("自定义请求头 JSON 格式无效")
		}
		c.Headers = parsed
	}
	return c, nil
}

// SceneTemplate 描述内置的消防物联网典型联动场景模板。
type SceneTemplate struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Category    string `json:"category"`
	Description string `json:"description"`
	Flow        Flow   `json:"flow"`
}

// BuiltinSceneTemplates 返回供 Node-RED 一键导入的 6 类消防典型场景模板。
func BuiltinSceneTemplates() []SceneTemplate {
	return []SceneTemplate{
		{
			ID:          "composite_smoke_heat_video",
			Title:       "同楼层烟温复合火警确认 + 视频取证",
			Category:    "火灾确认",
			Description: "烟感浓度超标后，自动复核同楼层 60 秒内是否有温感异常升温；命中复合确认立即升为紧急火警，延时 5 秒自动录制现场 30 秒视频存证；单点异常仅触发中等级预警。",
			Flow: Flow{
				Name:        "同楼层烟温复合火警确认",
				Description: "防误报复合确认：烟雾触发 + 同层邻近温感复核 + 视频录证",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_in", Type: "trigger.telemetry", Name: "烟感遥测上报", Position: map[string]float64{"x": 130, "y": 160}, Config: Config{Category: "smoke_detector"}},
					{ID: "n_smoke", Type: "logic.filter", Name: "烟雾浓度 >= 0.35", Position: map[string]float64{"x": 360, "y": 160}, Config: Config{Expression: "smoke_density >= 0.35"}},
					{ID: "n_spatial", Type: "logic.spatial_check", Name: "同楼层温感 >= 55℃", Position: map[string]float64{"x": 600, "y": 140}, Config: Config{Scope: "SAME_FLOOR", Condition: "temperature >= 55", Within: 60, Minimum: 1, Exclude: true}},
					{ID: "n_fire", Type: "action.alarm", Name: "触发紧急复合火警", Position: map[string]float64{"x": 860, "y": 100}, Config: Config{Level: "CRITICAL", AlarmType: "FIRE", Title: "{{floorPath}} {{deviceName}} 烟温复合确认火警"}},
					{ID: "n_warn", Type: "action.alarm", Name: "单点烟雾预警", Position: map[string]float64{"x": 860, "y": 220}, Config: Config{Level: "MEDIUM", AlarmType: "FIRE", Title: "{{deviceName}} 单点烟雾异常（待现场复核）"}},
					{ID: "n_ai", Type: "action.northbound", Name: "云端 AI 根因研判", Position: map[string]float64{"x": 1110, "y": 100}, Config: Config{Mode: "AI_DIAGNOSIS"}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_in", Port: "out", Target: "n_smoke"},
					{ID: "e2", Source: "n_smoke", Port: "true", Target: "n_spatial"},
					{ID: "e3", Source: "n_spatial", Port: "matched", Target: "n_fire"},
					{ID: "e4", Source: "n_spatial", Port: "unmatched", Target: "n_warn"},
					{ID: "e5", Source: "n_fire", Port: "out", Target: "n_ai"},
				},
			},
		},
		{
			ID:          "water_pressure_debounce_recover",
			Title:       "消防管网水压欠压防抖告警与自动消警",
			Category:    "消防水系统",
			Description: "管网水压低于 150 kPa 持续 30 秒触发高等级水压欠压告警并推送平台通知；水压回升至 200 kPa 以上自动恢复消警。",
			Flow: Flow{
				Name:        "消防管网欠压防抖与自动恢复",
				Description: "水压持续 30s < 150kPa 告警，>= 200kPa 自动恢复",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_in", Type: "trigger.telemetry", Name: "管网水压上报", Position: map[string]float64{"x": 130, "y": 160}},
					{ID: "n_sw", Type: "logic.switch", Name: "水压区间路由", Position: map[string]float64{"x": 360, "y": 160}, Config: Config{Cases: []string{"pressure < 150", "pressure >= 200"}}},
					{ID: "n_win", Type: "logic.window", Name: "持续 30s 防抖", Position: map[string]float64{"x": 600, "y": 110}, Config: Config{Expression: "pressure < 150", Duration: 30, Cooldown: 120}},
					{ID: "n_alm", Type: "action.alarm", Name: "触发管网欠压告警", Position: map[string]float64{"x": 840, "y": 110}, Config: Config{Level: "HIGH", AlarmType: "FAULT", Title: "{{deviceName}} 消防管网水压欠压 ({{pressure}} kPa)"}},
					{ID: "n_ntf", Type: "action.northbound", Name: "推送告警通知", Position: map[string]float64{"x": 1080, "y": 110}, Config: Config{Mode: "NOTIFY"}},
					{ID: "n_rec", Type: "action.alarm", Name: "水压正常自动消警", Position: map[string]float64{"x": 600, "y": 230}, Config: Config{Mode: "RECOVER", AlarmNode: "n_alm"}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_in", Port: "out", Target: "n_sw"},
					{ID: "e2", Source: "n_sw", Port: "case_1", Target: "n_win"},
					{ID: "e3", Source: "n_win", Port: "pass", Target: "n_alm"},
					{ID: "e4", Source: "n_alm", Port: "out", Target: "n_ntf"},
					{ID: "e5", Source: "n_sw", Port: "case_2", Target: "n_rec"},
				},
			},
		},
		{
			ID:          "unacked_timeout_escalation",
			Title:       "火警 3 分钟超时未接警自动升级 + AI 归因",
			Category:    "值守SLA",
			Description: "任何告警触发后超过 3 分钟仍未人工接警确认，自动触发告警通知催办并启动云端 AI 根因研判辅助值班员快速决策。",
			Flow: Flow{
				Name:        "超时未接警自动升级与 AI 研判",
				Description: "3 分钟 SLA 超时未接警自动升级通知与 AI 研判",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_evt", Type: "trigger.alarm_event", Name: "3分钟超时未接警", Position: map[string]float64{"x": 140, "y": 160}, Config: Config{Event: "UNACKED_TIMEOUT", Timeout: 3}},
					{ID: "n_high", Type: "logic.filter", Name: "仅高危/火警等级", Position: map[string]float64{"x": 400, "y": 160}, Config: Config{Expression: "alarmType == \"FIRE\" || alarmLevel == \"CRITICAL\" || alarmLevel == \"HIGH\""}},
					{ID: "n_notify", Type: "action.northbound", Name: "升级发送告警通知", Position: map[string]float64{"x": 660, "y": 120}, Config: Config{Mode: "NOTIFY"}},
					{ID: "n_diag", Type: "action.northbound", Name: "启动云端 AI 归因", Position: map[string]float64{"x": 660, "y": 210}, Config: Config{Mode: "AI_DIAGNOSIS"}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_evt", Port: "out", Target: "n_high"},
					{ID: "e2", Source: "n_high", Port: "true", Target: "n_notify"},
					{ID: "e3", Source: "n_high", Port: "true", Target: "n_diag"},
				},
			},
		},
		{
			ID:          "electrical_leakage_surge",
			Title:       "电气火灾剩余电流激增与超温复合监测",
			Category:    "电气火灾",
			Description: "监测配电箱剩余电流 >= 500mA 或线缆温度 60 秒内骤升 15℃ 以上，自动加工摘要字段并触发紧急电气火灾告警。",
			Flow: Flow{
				Name:        "电气火灾漏电与温升监测",
				Description: "剩余电流超限或线缆温度骤升告警",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_in", Type: "trigger.telemetry", Name: "电气火灾探测器", Position: map[string]float64{"x": 130, "y": 160}},
					{ID: "n_leak", Type: "logic.filter", Name: "剩余电流 >= 500mA", Position: map[string]float64{"x": 380, "y": 110}, Config: Config{Expression: "residual_current >= 500"}},
					{ID: "n_jump", Type: "logic.window", Name: "60s 温升跳变 >= 15℃", Position: map[string]float64{"x": 380, "y": 220}, Config: Config{Property: "cable_temp", Delta: 15, Within: 60, Cooldown: 120}},
					{ID: "n_xf", Type: "flow.transform", Name: "组装现场摘要", Position: map[string]float64{"x": 640, "y": 160}, Config: Config{Fields: map[string]string{"summary": "{{floorPath}} {{deviceName}} 漏电={{residual_current}}mA 线温={{cable_temp}}℃"}}},
					{ID: "n_alm", Type: "action.alarm", Name: "触发紧急电气火警", Position: map[string]float64{"x": 890, "y": 160}, Config: Config{Level: "CRITICAL", AlarmType: "ELECTRICAL", Title: "{{summary}}"}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_in", Port: "out", Target: "n_leak"},
					{ID: "e2", Source: "n_in", Port: "out", Target: "n_jump"},
					{ID: "e3", Source: "n_leak", Port: "true", Target: "n_xf"},
					{ID: "e4", Source: "n_jump", Port: "pass", Target: "n_xf"},
					{ID: "e5", Source: "n_xf", Port: "out", Target: "n_alm"},
				},
			},
		},
		{
			ID:          "morning_battery_cron_check",
			Title:       "每日晨间无线烟感低电量定时巡查",
			Category:    "定时运维",
			Description: "每天早上 08:30 自动读取烟感品类设备的最新遥测快照，电量低于 20% 自动生成设备低电量维护告警。",
			Flow: Flow{
				Name:        "每日晨间无线烟感低电量巡查",
				Description: "北京时间每日 08:30 按品类自动核查电池电量",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_cron", Type: "trigger.cron", Name: "每日 08:30 巡查", Position: map[string]float64{"x": 140, "y": 160}, Config: Config{Cron: "30 8 * * *", Category: "smoke_detector"}},
					{ID: "n_bat", Type: "logic.filter", Name: "电池电量 < 20%", Position: map[string]float64{"x": 400, "y": 160}, Config: Config{Expression: "battery < 20"}},
					{ID: "n_alm", Type: "action.alarm", Name: "生成低电量维护告警", Position: map[string]float64{"x": 660, "y": 160}, Config: Config{Level: "LOW", AlarmType: "FAULT", Title: "{{deviceName}} 电池电量过低 ({{battery}}%)，请安排更换"}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_cron", Port: "out", Target: "n_bat"},
					{ID: "e2", Source: "n_bat", Port: "true", Target: "n_alm"},
				},
			},
		},
		{
			ID:          "offline_delay_recheck",
			Title:       "重点消防主机离线延时复核告警",
			Category:    "设备在线",
			Description: "设备离线后等待 90 秒避免网络闪断误报，延时结束后触发高优先级设备离线故障告警并发送通知。",
			Flow: Flow{
				Name:        "重点设备离线 90s 延时告警",
				Description: "过滤瞬时网络抖动，持续离线触发告警通知",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_st", Type: "trigger.device_state", Name: "设备离线触发", Position: map[string]float64{"x": 140, "y": 160}, Config: Config{Event: "OFFLINE"}},
					{ID: "n_wait", Type: "flow.delay", Name: "延时等待 90s", Position: map[string]float64{"x": 390, "y": 160}, Config: Config{Duration: 90, Recheck: false}},
					{ID: "n_alm", Type: "action.alarm", Name: "触发离线故障告警", Position: map[string]float64{"x": 640, "y": 160}, Config: Config{Level: "HIGH", AlarmType: "OFFLINE", Title: "{{deviceName}} 通信离线超过 90 秒"}},
					{ID: "n_ntf", Type: "action.northbound", Name: "发送离线告警通知", Position: map[string]float64{"x": 890, "y": 160}, Config: Config{Mode: "NOTIFY"}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_st", Port: "out", Target: "n_wait"},
					{ID: "e2", Source: "n_wait", Port: "out", Target: "n_alm"},
					{ID: "e3", Source: "n_alm", Port: "out", Target: "n_ntf"},
				},
			},
		},
	}
}

func strVal(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func floatVal(m map[string]any, key string) float64 {
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f
	default:
		return 0
	}
}

func boolVal(m map[string]any, key string) bool {
	v, ok := m[key]
	if !ok || v == nil {
		return false
	}
	switch b := v.(type) {
	case bool:
		return b
	case string:
		s := strings.ToLower(strings.TrimSpace(b))
		return s == "true" || s == "1"
	case float64:
		return b != 0
	default:
		return false
	}
}

func parseWires(raw any) [][]string {
	outer, ok := raw.([]any)
	if !ok {
		if typed, ok := raw.([][]string); ok {
			return typed
		}
		return nil
	}
	out := make([][]string, 0, len(outer))
	for _, portEntry := range outer {
		var portTargets []string
		if inner, ok := portEntry.([]any); ok {
			for _, t := range inner {
				if s := strings.TrimSpace(fmt.Sprint(t)); s != "" {
					portTargets = append(portTargets, s)
				}
			}
		} else if inner, ok := portEntry.([]string); ok {
			portTargets = inner
		}
		out = append(out, portTargets)
	}
	return out
}

func splitNonEmpty(s string, sep func(rune) bool) []string {
	parts := strings.FieldsFunc(s, sep)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return b
}
