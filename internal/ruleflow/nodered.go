package ruleflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

var knownFlowNodeTypes = map[string]bool{
	// 数据源输入
	"trigger.telemetry":    true,
	"trigger.device_state": true,
	"trigger.cron":         true,
	// 数据清洗与转换
	"flow.clean":     true,
	"flow.dedup":     true,
	"flow.transform": true,
	"flow.delay":     true,
	// 条件过滤与分流
	"logic.filter":        true,
	"logic.switch":        true,
	"logic.window":        true,
	"logic.spatial_check": true,
	// 北向数据输出 / 转发
	"output.kafka": true,
	"output.mqtt":  true,
	"output.http":  true,
	// 兼容旧版节点编译
	"trigger.alarm_event": true,
	"action.alarm":        true,
	"action.camera":       true,
	"action.device_cmd":   true,
	"action.northbound":   true,
}

// KnownNodeType 判断是否为平台支持的数据流节点类型。
func KnownNodeType(t string) bool { return knownFlowNodeTypes[t] }

// NodeREDRevision 计算租户全部数据流的组合版本摘要，用于 Node-RED 乐观并发部署校验。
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

// ToNodeRED 将平台数据流集合无损转换为 Node-RED v2 /flows 数据结构（tab + visual extras + wired nodes）。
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

		coords := make([][2]float64, len(f.Nodes))
		var shiftX, shiftY float64
		for idx, n := range f.Nodes {
			x := n.Position["x"]
			y := n.Position["y"]
			if x == 0 && y == 0 {
				x = float64(200 + (idx%4)*270)
				y = float64(150 + (idx/4)*110)
			}
			coords[idx] = [2]float64{x, y}
			// Node-RED 节点以 (x, y) 为中心渲染，输入节点左侧还带有试运行方钮，需保证中心坐标留足左上安全边距。
			minSafeX := 140.0
			if strings.HasPrefix(n.Type, "trigger.") {
				minSafeX = 185.0
			}
			if needX := minSafeX - x; needX > shiftX {
				shiftX = needX
			}
			if needY := 90.0 - y; needY > shiftY {
				shiftY = needY
			}
		}

		for _, extra := range f.Extras {
			cloned := maps.Clone(extra)
			cloned["z"] = f.ID
			if shiftX > 0 {
				if _, ok := cloned["x"]; ok {
					cloned["x"] = floatVal(cloned, "x") + shiftX
				}
			}
			if shiftY > 0 {
				if _, ok := cloned["y"]; ok {
					cloned["y"] = floatVal(cloned, "y") + shiftY
				}
			}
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
			x := coords[idx][0] + shiftX
			y := coords[idx][1] + shiftY
			item := flattenNodeToNodeRED(f.ID, n, x, y, len(ports), wires)
			items = append(items, item)
		}
	}
	return rev, items
}

func marshalOrEmptyJSON(v any, nonEmpty bool) string {
	if !nonEmpty {
		return "{}"
	}
	if b, err := json.Marshal(v); err == nil {
		return string(b)
	}
	return "{}"
}

func formatRangesText(ranges []FieldRange) string {
	if len(ranges) == 0 {
		return ""
	}
	lines := make([]string, 0, len(ranges))
	for _, rg := range ranges {
		minStr, maxStr := "", ""
		if rg.Min != nil {
			minStr = strconv.FormatFloat(*rg.Min, 'f', -1, 64)
		}
		if rg.Max != nil {
			maxStr = strconv.FormatFloat(*rg.Max, 'f', -1, 64)
		}
		lines = append(lines, fmt.Sprintf("%s: %s..%s", rg.Field, minStr, maxStr))
	}
	return strings.Join(lines, "\n")
}

func parseRangesText(text string) ([]FieldRange, error) {
	lines := splitNonEmpty(text, func(r rune) bool { return r == '\n' || r == ';' })
	out := make([]FieldRange, 0, len(lines))
	for _, line := range lines {
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			return nil, fmt.Errorf("量程规则 %q 格式应为 字段名: 最小值..最大值（如 temperature: -40..150）", line)
		}
		field := strings.TrimSpace(line[:colon])
		spec := strings.TrimSpace(line[colon+1:])
		dots := strings.Index(spec, "..")
		if field == "" || dots < 0 {
			return nil, fmt.Errorf("量程规则 %q 缺少 .. 区间分隔符", line)
		}
		minPart := strings.TrimSpace(spec[:dots])
		maxPart := strings.TrimSpace(spec[dots+2:])
		var rg FieldRange
		rg.Field = field
		if minPart != "" {
			v, err := strconv.ParseFloat(minPart, 64)
			if err != nil {
				return nil, fmt.Errorf("字段 %q 的最小量程 %q 不是有效数字", field, minPart)
			}
			rg.Min = &v
		}
		if maxPart != "" {
			v, err := strconv.ParseFloat(maxPart, 64)
			if err != nil {
				return nil, fmt.Errorf("字段 %q 的最大量程 %q 不是有效数字", field, maxPart)
			}
			rg.Max = &v
		}
		if rg.Min == nil && rg.Max == nil {
			return nil, fmt.Errorf("字段 %q 至少需要填写最小或最大量程之一", field)
		}
		out = append(out, rg)
	}
	return out, nil
}

func formatComputesText(computes []FieldCompute) string {
	if len(computes) == 0 {
		return ""
	}
	lines := make([]string, 0, len(computes))
	for _, cp := range computes {
		scale := cp.Scale
		if scale == 0 {
			scale = 1
		}
		var b strings.Builder
		fmt.Fprintf(&b, "%s = %s", cp.Target, cp.Source)
		if scale != 1 {
			fmt.Fprintf(&b, " * %s", strconv.FormatFloat(scale, 'f', -1, 64))
		}
		if cp.Offset > 0 {
			fmt.Fprintf(&b, " + %s", strconv.FormatFloat(cp.Offset, 'f', -1, 64))
		} else if cp.Offset < 0 {
			fmt.Fprintf(&b, " - %s", strconv.FormatFloat(-cp.Offset, 'f', -1, 64))
		}
		if cp.Round != nil {
			fmt.Fprintf(&b, " @%d", *cp.Round)
		}
		lines = append(lines, b.String())
	}
	return strings.Join(lines, "\n")
}

// parseComputesText 解析形如 `pressure_mpa = pressure * 0.001 @3` 或 `temp_f = temperature * 1.8 + 32 @1` 的换算公式。
func parseComputesText(text string) ([]FieldCompute, error) {
	lines := splitNonEmpty(text, func(r rune) bool { return r == '\n' || r == ';' })
	out := make([]FieldCompute, 0, len(lines))
	for _, line := range lines {
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("换算公式 %q 缺少 '='（示例：pressure_mpa = pressure * 0.001 @3）", line)
		}
		target := strings.TrimSpace(line[:eq])
		rhs := strings.TrimSpace(line[eq+1:])
		var roundPtr *int
		if at := strings.LastIndexByte(rhs, '@'); at > 0 {
			rVal, err := strconv.Atoi(strings.TrimSpace(rhs[at+1:]))
			if err != nil || rVal < 0 || rVal > 8 {
				return nil, fmt.Errorf("换算公式 %q 的小数保留位数须为 @0 ~ @8", line)
			}
			roundPtr = &rVal
			rhs = strings.TrimSpace(rhs[:at])
		}
		offset := 0.0
		// 查找末尾 + / - 偏移项
		for idx := len(rhs) - 1; idx > 0; idx-- {
			if rhs[idx] == '+' || rhs[idx] == '-' {
				// 排除科学计数法如 1e-3
				prev := rhs[idx-1]
				prefix := strings.TrimSpace(rhs[:idx])
				if prev == 'e' || prev == 'E' || strings.HasSuffix(prefix, "*") || strings.HasSuffix(prefix, "/") {
					continue
				}
				offVal, err := strconv.ParseFloat(strings.ReplaceAll(rhs[idx:], " ", ""), 64)
				if err == nil {
					offset = offVal
					rhs = strings.TrimSpace(rhs[:idx])
				}
				break
			}
		}
		scale := 1.0
		source := rhs
		if mul := strings.IndexByte(rhs, '*'); mul > 0 {
			source = strings.TrimSpace(rhs[:mul])
			sv, err := strconv.ParseFloat(strings.TrimSpace(rhs[mul+1:]), 64)
			if err != nil {
				return nil, fmt.Errorf("换算公式 %q 的乘法系数无效", line)
			}
			scale = sv
		} else if div := strings.IndexByte(rhs, '/'); div > 0 {
			source = strings.TrimSpace(rhs[:div])
			dv, err := strconv.ParseFloat(strings.TrimSpace(rhs[div+1:]), 64)
			if err != nil || dv == 0 {
				return nil, fmt.Errorf("换算公式 %q 的除数无效或为零", line)
			}
			scale = 1.0 / dv
		}
		if scale == 0 || math.IsNaN(scale) || math.IsInf(scale, 0) || math.IsNaN(offset) || math.IsInf(offset, 0) {
			return nil, fmt.Errorf("换算公式 %q 的系数须为非零有限数，偏移量须为有限数", line)
		}
		if target == "" || source == "" {
			return nil, fmt.Errorf("换算公式 %q 缺少目标字段或源字段名", line)
		}
		out = append(out, FieldCompute{
			Target: target,
			Source: source,
			Scale:  scale,
			Offset: offset,
			Round:  roundPtr,
		})
	}
	return out, nil
}

func flattenNodeToNodeRED(tabID string, n Node, x, y float64, outputs int, wires [][]string) map[string]any {
	c := n.Config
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
		"deviceIds":            strings.Join(c.Devices, ","),
		"unitId":               c.Unit,
		"buildingId":           c.Building,
		"floorId":              c.Floor,
		"event":                c.Event,
		"timeoutMinutes":       c.Timeout,
		"cron":                 c.Cron,
		"expression":           c.Expression,
		"activeStart":          c.ActiveStart,
		"activeEnd":            c.ActiveEnd,
		"casesText":            strings.Join(c.Cases, "\n"),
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
		"deadband":             c.Deadband,
		"maxSilenceSeconds":    c.MaxSilence,
		"recheck":              c.Recheck,
		"keepFields":           strings.Join(c.KeepFields, ", "),
		"dropFields":           strings.Join(c.DropFields, ", "),
		"dropNulls":            c.DropNulls,
		"defaultsJson":         marshalOrEmptyJSON(c.Defaults, len(c.Defaults) > 0),
		"rangePolicy":          firstNonEmpty(c.RangePolicy, "DROP_MSG"),
		"rangesText":           formatRangesText(c.Ranges),
		"renameJson":           marshalOrEmptyJSON(c.Rename, len(c.Rename) > 0),
		"computesText":         formatComputesText(c.Computes),
		"fieldsJson":           marshalOrEmptyJSON(c.Fields, len(c.Fields) > 0),
		"replace":              c.Replace,
		"topic":                c.Topic,
		"keyTemplate":          c.KeyTemplate,
		"brokers":              c.Brokers,
		"qos":                  c.QoS,
		"retained":             c.Retained,
		"username":             c.Username,
		"password":             c.Password,
		"method":               firstNonEmpty(c.Method, "POST"),
		"url":                  c.URL,
		"headersJson":          marshalOrEmptyJSON(c.Headers, len(c.Headers) > 0),
		"envelope":             c.Envelope,
		"level":                c.Level,
		"alarmType":            c.AlarmType,
		"titleTemplate":        c.Title,
		"mode":                 c.Mode,
		"alarmNodeId":          c.AlarmNode,
		"deviceId":             c.Device,
		"command":              c.Command,
		"dataJson":             marshalOrEmptyJSON(c.Data, len(c.Data) > 0),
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
	if items == nil {
		return nil, nil, fmt.Errorf("缺少工作区列表")
	}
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
			return nil, nil, fmt.Errorf("工作区缺少有效编号")
		}
		if _, dup := tabs[cleanID]; dup {
			return nil, nil, fmt.Errorf("存在重复的工作区标签编号 %q", cleanID)
		}
		name := strings.TrimSpace(strVal(item, "label"))
		if name == "" {
			name = "未命名数据流"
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

	if len(items) > 0 && len(tabs) == 0 {
		return nil, nil, fmt.Errorf("未找到有效的工作区标签")
	}

	for _, item := range items {
		typ := strVal(item, "type")
		if typ == "tab" || typ == "global-config" {
			continue
		}
		z := rawToCleanTab[strVal(item, "z")]
		tab := tabs[z]
		if tab == nil {
			return nil, nil, fmt.Errorf("节点 %q 缺少有效的所属工作区", strVal(item, "id"))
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
			if existed {
				return nil, nil, fmt.Errorf("工作区「%s」已清空，如需删除请关闭标签页后再部署", tab.name)
			}
			continue
		}
		if existed {
			seenExisting[tab.id] = true
		}
		flow, err := buildFlowFromTab(tenant, tab.id, tab.name, tab.info, tab.disabled, tab.nodes, tab.extras, prev, existed)
		if err != nil {
			return nil, nil, fmt.Errorf("数据流「%s」解析失败：%w", tab.name, err)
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
		wires, err := parseWires(rn["wires"])
		if err != nil {
			return f, fmt.Errorf("节点 %s: %w", nodeID, err)
		}
		for portIdx, targets := range wires {
			if len(targets) == 0 {
				continue
			}
			if portIdx >= len(ports) {
				return f, fmt.Errorf("节点 %s 的连线超出输出端口范围", nodeID)
			}
			portName := ports[portIdx]
			seenTarget := map[string]bool{}
			for _, rawTarget := range targets {
				targetID := idMap[rawTarget]
				if targetID == "" || targetID == nodeID {
					return f, fmt.Errorf("节点 %s 的连线目标 %q 无效", nodeID, rawTarget)
				}
				if seenTarget[targetID] {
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

func parseCSVFieldList(raw any) []string {
	switch typed := raw.(type) {
	case []any:
		var out []string
		for _, item := range typed {
			if s := strings.TrimSpace(fmt.Sprint(item)); s != "" {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return typed
	case string:
		return splitNonEmpty(typed, func(r rune) bool { return r == ',' || r == '，' || r == '\n' })
	default:
		return nil
	}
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
	setStr(&c.RangePolicy, "rangePolicy")
	setStr(&c.Topic, "topic")
	setStr(&c.KeyTemplate, "keyTemplate")
	setStr(&c.Brokers, "brokers")
	setStr(&c.Username, "username")
	setStr(&c.Password, "password")
	setStr(&c.Method, "method")
	setStr(&c.URL, "url")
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
	if _, ok := rn["deadband"]; ok {
		c.Deadband = floatVal(rn, "deadband")
	}
	if _, ok := rn["maxSilenceSeconds"]; ok {
		c.MaxSilence = int64(floatVal(rn, "maxSilenceSeconds"))
	}
	if _, ok := rn["qos"]; ok {
		c.QoS = int(floatVal(rn, "qos"))
	}
	if _, ok := rn["retained"]; ok {
		c.Retained = boolVal(rn, "retained")
	}
	if _, ok := rn["dropNulls"]; ok {
		c.DropNulls = boolVal(rn, "dropNulls")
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
		c.Devices = parseCSVFieldList(rawDevices)
	}
	if rawKeep, ok := rn["keepFields"]; ok {
		c.KeepFields = parseCSVFieldList(rawKeep)
	}
	if rawDrop, ok := rn["dropFields"]; ok {
		c.DropFields = parseCSVFieldList(rawDrop)
	}

	if rawDefaults := strings.TrimSpace(strVal(rn, "defaultsJson")); rawDefaults != "" && rawDefaults != "{}" {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(rawDefaults), &parsed); err != nil {
			return c, fmt.Errorf("缺省默认值 JSON 格式无效")
		}
		c.Defaults = parsed
	}
	if rawRangesText := strings.TrimSpace(strVal(rn, "rangesText")); rawRangesText != "" {
		ranges, err := parseRangesText(rawRangesText)
		if err != nil {
			return c, err
		}
		c.Ranges = ranges
	}
	if rawRename := strings.TrimSpace(strVal(rn, "renameJson")); rawRename != "" && rawRename != "{}" {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(rawRename), &parsed); err != nil {
			return c, fmt.Errorf("字段重命名 JSON 格式无效")
		}
		c.Rename = parsed
	}
	if rawComputesText := strings.TrimSpace(strVal(rn, "computesText")); rawComputesText != "" {
		computes, err := parseComputesText(rawComputesText)
		if err != nil {
			return c, err
		}
		c.Computes = computes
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
	if text, ok := rn["casesText"].(string); ok && typ == "logic.switch" {
		c.Cases = splitNonEmpty(text, func(r rune) bool { return r == '\n' })
	}

	if rawFields := strings.TrimSpace(strVal(rn, "fieldsJson")); rawFields != "" && rawFields != "{}" {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(rawFields), &parsed); err != nil {
			return c, fmt.Errorf("转换附加字段 JSON 格式无效")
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

// SceneTemplate 描述内置的设备数据清洗、转换与北向流转（ETL）场景模板。
type SceneTemplate struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Category    string `json:"category"`
	Description string `json:"description"`
	Flow        Flow   `json:"flow"`
}

func floatPtr(v float64) *float64 { return &v }
func intPtr(v int) *int           { return &v }

// BuiltinSceneTemplates 返回供 Node-RED 一键导入的 6 类设备数据清洗、转换与消息转发模板。
func BuiltinSceneTemplates() []SceneTemplate {
	return []SceneTemplate{
		{
			ID:          "clean_convert_to_kafka",
			Title:       "设备遥测异常值清洗 + 单位换算 → 转发 Kafka",
			Category:    "数据清洗入湖",
			Description: "自动剔除空值与传感器量程越界乱码（-40~150℃、0~2500kPa），将水压 kPa 换算为 MPa、漏电 mA 换算为 A，并补充建筑楼层空间标签后投递至 Kafka Topic。",
			Flow: Flow{
				Name:        "遥测数据清洗换算入 Kafka",
				Description: "清洗空值与越界乱码 → 单位换算与空间元数据富化 → 写入 Kafka",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_in", Type: "trigger.telemetry", Name: "全量设备遥测接入", Position: map[string]float64{"x": 200, "y": 160}},
					{ID: "n_clean", Type: "flow.clean", Name: "空值与量程越界清洗", Position: map[string]float64{"x": 470, "y": 160}, Config: Config{
						DropNulls:   true,
						DropFields:  []string{"raw_hex", "debug_seq"},
						RangePolicy: "DROP_MSG",
						Ranges: []FieldRange{
							{Field: "temperature", Min: floatPtr(-40), Max: floatPtr(150)},
							{Field: "pressure", Min: floatPtr(0), Max: floatPtr(2500)},
						},
					}},
					{ID: "n_xf", Type: "flow.transform", Name: "单位换算与空间标签注入", Position: map[string]float64{"x": 740, "y": 150}, Config: Config{
						Computes: []FieldCompute{
							{Target: "pressure_mpa", Source: "pressure", Scale: 0.001, Round: intPtr(3)},
							{Target: "residual_current_a", Source: "residual_current", Scale: 0.001, Round: intPtr(3)},
						},
						Fields: map[string]string{
							"building": "{{buildingName}}",
							"floor":    "{{floorName}}",
						},
					}},
					{ID: "n_kafka", Type: "output.kafka", Name: "写入 Kafka 清洗主题", Position: map[string]float64{"x": 1010, "y": 150}, Config: Config{
						Topic:       "iot.telemetry.cleaned",
						KeyTemplate: "{{deviceId}}",
						Envelope:    true,
					}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_in", Port: "out", Target: "n_clean"},
					{ID: "e2", Source: "n_clean", Port: "clean", Target: "n_xf"},
					{ID: "e3", Source: "n_xf", Port: "out", Target: "n_kafka"},
				},
			},
		},
		{
			ID:          "rbe_dedup_to_mqtt",
			Title:       "高频传感器死区去重降噪 (RBE) → 转发 MQTT",
			Category:    "降噪转发",
			Description: "抑制传感器高频无变化重复上报：仅当温度变化 >= 0.5℃ 或静默满 300 秒才放行，并按产品与设备动态主题发布到 MQTT 总线，可削减 80% 以上冗余流量。",
			Flow: Flow{
				Name:        "高频温度死区去重转发 MQTT",
				Description: "温度变化 >= 0.5℃ 或每 5 分钟保活放行一次 → 发布至 MQTT",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_in", Type: "trigger.telemetry", Name: "温感/烟感遥测接入", Position: map[string]float64{"x": 200, "y": 160}},
					{ID: "n_rbe", Type: "flow.dedup", Name: "温度死区 ±0.5℃ 去重", Position: map[string]float64{"x": 470, "y": 160}, Config: Config{
						Property:   "temperature",
						Deadband:   0.5,
						MaxSilence: 300,
					}},
					{ID: "n_mqtt", Type: "output.mqtt", Name: "发布至下游 MQTT", Position: map[string]float64{"x": 740, "y": 160}, Config: Config{
						Topic:    "iot/cleaned/{{productId}}/{{deviceId}}",
						QoS:      1,
						Envelope: true,
					}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_in", Port: "out", Target: "n_rbe"},
					{ID: "e2", Source: "n_rbe", Port: "out", Target: "n_mqtt"},
				},
			},
		},
		{
			ID:          "category_route_multi_kafka",
			Title:       "多品类数据按条件分流路由 → 不同 Kafka Topic",
			Category:    "多路分流",
			Description: "先统一剔除空字段，再按设备品类与测点特征将水系统、电气火灾、烟感数据自动分流投递至各自独立的下游 Kafka 业务主题。",
			Flow: Flow{
				Name:        "多品类遥测条件分流至 Kafka",
				Description: "按品类与测点多路分流写入不同 Kafka Topic",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_in", Type: "trigger.telemetry", Name: "汇聚设备上报", Position: map[string]float64{"x": 200, "y": 180}},
					{ID: "n_clean", Type: "flow.clean", Name: "清理空值字段", Position: map[string]float64{"x": 450, "y": 180}, Config: Config{DropNulls: true}},
					{ID: "n_sw", Type: "logic.switch", Name: "按品类分流路由", Position: map[string]float64{"x": 700, "y": 180}, Config: Config{
						Cases: []string{
							`deviceCategory == "water_pressure"`,
							`deviceCategory == "electrical_fire"`,
						},
					}},
					{ID: "n_k1", Type: "output.kafka", Name: "水系统主题", Position: map[string]float64{"x": 970, "y": 100}, Config: Config{Topic: "iot.ods.water", KeyTemplate: "{{deviceId}}", Envelope: true}},
					{ID: "n_k2", Type: "output.kafka", Name: "电气监控主题", Position: map[string]float64{"x": 970, "y": 180}, Config: Config{Topic: "iot.ods.electrical", KeyTemplate: "{{deviceId}}", Envelope: true}},
					{ID: "n_k3", Type: "output.kafka", Name: "通用烟感/其他主题", Position: map[string]float64{"x": 970, "y": 260}, Config: Config{Topic: "iot.ods.general", KeyTemplate: "{{deviceId}}", Envelope: true}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_in", Port: "out", Target: "n_clean"},
					{ID: "e2", Source: "n_clean", Port: "clean", Target: "n_sw"},
					{ID: "e3", Source: "n_sw", Port: "case_1", Target: "n_k1"},
					{ID: "e4", Source: "n_sw", Port: "case_2", Target: "n_k2"},
					{ID: "e5", Source: "n_sw", Port: "default", Target: "n_k3"},
				},
			},
		},
		{
			ID:          "dirty_quarantine_pipeline",
			Title:       "脏数据隔离双通道（有效数据入库 + 越界乱码进隔离 Topic）",
			Category:    "质量治理",
			Description: "对传感器物理量程做严格校验：量程内的合规数据转发至正式业务 Kafka Topic，超出物理极限的硬件故障乱码自动分流至脏数据隔离 Topic 供排查。",
			Flow: Flow{
				Name:        "传感器脏数据隔离双通道",
				Description: "合规数据与越界脏数据双路隔离投递",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_in", Type: "trigger.telemetry", Name: "传感器原始遥测", Position: map[string]float64{"x": 200, "y": 170}},
					{ID: "n_clean", Type: "flow.clean", Name: "物理量程合规校验", Position: map[string]float64{"x": 470, "y": 170}, Config: Config{
						DropNulls:   true,
						RangePolicy: "DROP_MSG",
						Ranges: []FieldRange{
							{Field: "temperature", Min: floatPtr(-30), Max: floatPtr(125)},
							{Field: "battery", Min: floatPtr(0), Max: floatPtr(100)},
						},
					}},
					{ID: "n_ok", Type: "output.kafka", Name: "合规数据 → 正式 Topic", Position: map[string]float64{"x": 760, "y": 120}, Config: Config{Topic: "iot.telemetry.valid", KeyTemplate: "{{deviceId}}", Envelope: true}},
					{ID: "n_bad", Type: "output.kafka", Name: "越界脏数据 → 隔离 Topic", Position: map[string]float64{"x": 760, "y": 230}, Config: Config{Topic: "iot.telemetry.quarantine", KeyTemplate: "{{deviceId}}", Envelope: true}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_in", Port: "out", Target: "n_clean"},
					{ID: "e2", Source: "n_clean", Port: "clean", Target: "n_ok"},
					{ID: "e3", Source: "n_clean", Port: "dirty", Target: "n_bad"},
				},
			},
		},
		{
			ID:          "device_status_sync_mqtt",
			Title:       "设备上下线状态变更标准化 → 实时同步至 MQTT",
			Category:    "状态同步",
			Description: "监听设备上线/离线状态变更事件，统一重命名并注入设备名称与建筑位置字段后，以 Retained 保留消息同步至第三方平台 MQTT 状态主题。",
			Flow: Flow{
				Name:        "设备上下线状态同步至 MQTT",
				Description: "设备状态变更标准化并作为 Retained 消息发布",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_st", Type: "trigger.device_state", Name: "监听全部状态变更", Position: map[string]float64{"x": 200, "y": 160}},
					{ID: "n_xf", Type: "flow.transform", Name: "标准化状态载荷", Position: map[string]float64{"x": 470, "y": 160}, Config: Config{
						Replace: true,
						Fields: map[string]string{
							"deviceId":   "{{deviceId}}",
							"deviceName": "{{deviceName}}",
							"productId":  "{{productId}}",
							"status":     "{{businessStatus}}",
							"location":   "{{floorPath}}",
							"updatedAt":  "num:{{timestamp}}",
						},
					}},
					{ID: "n_mqtt", Type: "output.mqtt", Name: "同步 MQTT 状态主题", Position: map[string]float64{"x": 750, "y": 160}, Config: Config{
						Topic:    "iot/state/{{productId}}/{{deviceId}}",
						QoS:      1,
						Retained: true,
						Envelope: false,
					}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_st", Port: "out", Target: "n_xf"},
					{ID: "e2", Source: "n_xf", Port: "out", Target: "n_mqtt"},
				},
			},
		},
		{
			ID:          "cron_snapshot_to_kafka",
			Title:       "定时采集设备最新快照 → 过滤有效测点汇聚至 Kafka",
			Category:    "定时汇聚",
			Description: "每 15 分钟自动拉取目标品类设备的最新遥测快照，过滤掉从未上报数据的空设备后，统一重命名字段并批量推送至数据仓库 Kafka Topic。",
			Flow: Flow{
				Name:        "每 15 分钟设备快照汇聚入湖",
				Description: "定时读取最新测点快照 → 过滤与字段标准化 → 推送 Kafka",
				Status:      "DISABLED",
				Nodes: []Node{
					{ID: "n_cron", Type: "trigger.cron", Name: "每 15 分钟采集快照", Position: map[string]float64{"x": 200, "y": 160}, Config: Config{Cron: "*/15 * * * *", Category: "smoke_detector"}},
					{ID: "n_flt", Type: "logic.filter", Name: "过滤已上报电量设备", Position: map[string]float64{"x": 470, "y": 160}, Config: Config{Expression: "battery >= 0"}},
					{ID: "n_xf", Type: "flow.transform", Name: "字段重命名标准化", Position: map[string]float64{"x": 740, "y": 150}, Config: Config{
						Rename: map[string]string{"battery": "battery_pct", "smoke_density": "smoke_dbm"},
						Fields: map[string]string{"device_name": "{{deviceName}}", "unit_name": "{{unitName}}"},
					}},
					{ID: "n_kf", Type: "output.kafka", Name: "推送数据湖 Kafka", Position: map[string]float64{"x": 1010, "y": 150}, Config: Config{
						Topic:       "iot.dwd.device_snapshot_15m",
						KeyTemplate: "{{deviceId}}",
						Envelope:    true,
					}},
				},
				Edges: []Edge{
					{ID: "e1", Source: "n_cron", Port: "out", Target: "n_flt"},
					{ID: "e2", Source: "n_flt", Port: "true", Target: "n_xf"},
					{ID: "e3", Source: "n_xf", Port: "out", Target: "n_kf"},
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

func parseWires(raw any) ([][]string, error) {
	switch wires := raw.(type) {
	case nil:
		return nil, nil
	case [][]string:
		return wires, nil
	case []any:
		out := make([][]string, len(wires))
		for i, port := range wires {
			switch targets := port.(type) {
			case []string:
				out[i] = targets
			case []any:
				for _, target := range targets {
					id, ok := target.(string)
					if !ok || strings.TrimSpace(id) == "" {
						return nil, fmt.Errorf("连线目标编号无效")
					}
					out[i] = append(out[i], strings.TrimSpace(id))
				}
			default:
				return nil, fmt.Errorf("端口连线必须为数组")
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("节点连线必须为数组")
	}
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
