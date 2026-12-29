package aiworkflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iot-platform/internal/core"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
)

// 告警研判上下文：按数据来源分块，每块设定独立字节预算，防止单个大块挤占其余块；
// 总量远低于 30 KiB 工作流输入上限，为指令文本与知识证据预留空间。
const (
	alarmContextSiteWindowMs  = 2 * 60 * 60 * 1000
	alarmContextHistoryWindow = 90 * 24 * time.Hour
	alarmContextHistoryScan   = 2000
	alarmContextSiteAlarms    = 20
	alarmContextSimilarAlarms = 20
)

var alarmContextBudgets = map[string]int{
	"alarm":              4 << 10,
	"device":             1536,
	"propertyHistory":    8 << 10,
	"location":           512,
	"siteAlarms":         2560,
	"rule":               1536,
	"dispositionHistory": 1 << 10,
	"similarAlarms":      2560,
	"deviceSignals":      1 << 10,
	"domainEvidence":     4 << 10,
}

// alarmContextOrder 定义各上下文块在提示词中的排列顺序。
var alarmContextOrder = []string{"alarm", "device", "propertyHistory", "location", "siteAlarms", "rule", "domainEvidence", "dispositionHistory", "similarAlarms", "deviceSignals"}

// alarmContext 保存传递给告警研判模型的已核实上下文数据。
type alarmContext struct {
	blocks    map[string]any
	providers []model.PluginResult
	// omitted 记录因超出预算被截断或省略的上下文块名称。
	omitted []string
	// symptoms 为用于知识库检索的简短事实描述（如“温度 85℃ 持续上升”）。
	symptoms []string
}

// buildAlarmContext 收集单条告警的研判上下文。所有查询均经由带权限范围的仓储执行，
// 因此周边告警仅包含调用方可见的设备；可选块读取失败时直接省略该块。
func (e *Service) buildAlarmContext(ctx context.Context, alarm model.Alarm) alarmContext {
	c := alarmContext{blocks: map[string]any{}}
	c.blocks["alarm"] = alarmSummary(alarm, true)
	var product *model.Product
	if device, err := e.engine.Repo.GetManagedDevice(ctx, alarm.TenantID, alarm.DeviceID); err == nil {
		block := map[string]any{"id": device.ID, "name": device.Name, "productId": device.ProductID, "deviceRole": device.DeviceRole, "status": device.Status}
		if device.GatewayID != "" {
			block["gatewayId"] = device.GatewayID
		}
		if len(device.Tags) > 0 {
			block["tags"] = device.Tags
		}
		if p, err := e.engine.Repo.GetProduct(ctx, alarm.TenantID, device.ProductID); err == nil {
			product = &p
			block["productName"], block["category"] = p.Name, p.Category
		}
		c.blocks["device"] = block
	}
	var ruleFields []string
	if rule, ok := e.engine.RuleByID(ctx, alarm.TenantID, alarm.RuleID); ok && alarm.RuleID != "" {
		for _, condition := range rule.Conditions {
			ruleFields = append(ruleFields, condition.Field)
		}
		block := map[string]any{"id": rule.ID, "name": rule.Name, "alarmType": rule.AlarmType, "level": rule.Level, "match": rule.Match, "conditions": rule.Conditions}
		if rule.Description != "" {
			block["description"] = rule.Description
		}
		if len(rule.Recovery) > 0 {
			block["recovery"] = rule.Recovery
		}
		if rule.Expression != "" {
			block["expression"] = rule.Expression
		}
		if rule.DurationSeconds > 0 {
			block["durationSeconds"] = rule.DurationSeconds
		}
		c.blocks["rule"] = block
	}
	var (
		history        []map[string]any
		siteAlarms     map[string]any
		dispositions   map[string]any
		similarItems   []map[string]any
		hasSimilar     bool
		signals        []map[string]any
		domainEvidence []plugin.EvidenceBlock
		providers      []model.PluginResult
	)
	scanCache := &diagnosisScanCache{
		repo:           e.engine.Repo,
		loadCtx:        ctx,
		tenantID:       alarm.TenantID,
		deviceID:       alarm.DeviceID,
		excludeAlarmID: alarm.ID,
		now:            diagnosisNow(alarm.LastTriggeredAt),
	}
	ctx = withDiagnosisScanCache(ctx, scanCache)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		history = e.alarmPropertyHistory(ctx, alarm, product, ruleFields)
	}()
	if alarm.Location != nil {
		c.blocks["location"] = alarm.Location
		wg.Add(1)
		go func() {
			defer wg.Done()
			siteAlarms = e.alarmsNearby(ctx, alarm)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		dispositions = e.alarmDispositionHistory(ctx, alarm)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		if similar, err := e.engine.Repo.ListAlarms(ctx, ports.AlarmFilter{TenantID: alarm.TenantID, DeviceID: alarm.DeviceID, AlarmType: alarm.AlarmType, Summary: true, Limit: alarmContextSimilarAlarms + 1}); err == nil {
			items := []map[string]any{}
			for _, item := range similar {
				if item.ID != alarm.ID && item.AlarmType == alarm.AlarmType && len(items) < alarmContextSimilarAlarms {
					items = append(items, alarmSummary(item, false))
				}
			}
			similarItems, hasSimilar = items, true
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		signals = e.deviceSignalsContext(ctx, alarm.TenantID, alarm.DeviceID)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		domainEvidence, providers = e.collectDomainEvidence(ctx, alarm, product)
	}()
	wg.Wait()

	if len(history) > 0 {
		c.blocks["propertyHistory"] = history
		c.symptoms = alarmSymptoms(history)
	}
	if siteAlarms != nil {
		c.blocks["siteAlarms"] = siteAlarms
	}
	if dispositions != nil {
		c.blocks["dispositionHistory"] = dispositions
	}
	if hasSimilar {
		c.blocks["similarAlarms"] = similarItems
	}
	if signals != nil {
		c.blocks["deviceSignals"] = signals
	}
	c.providers = providers
	if len(domainEvidence) > 0 {
		c.blocks["domainEvidence"] = domainEvidence
	}
	c.fitBudgets()
	return c
}

type diagnosisProductKey struct{}
type diagnosisAlarmKey struct{}
type diagnosisScanCacheKey struct{}

type alarmWindowSnapshot struct {
	once      sync.Once
	alarms    []model.Alarm
	truncated bool
	err       error
}

// diagnosisScanCache 在单次 buildAlarmContext 调用内，为并发执行的
// alarmDispositionHistory 与各 DiagnosisProvider 共享有界告警窗口扫描结果。
type diagnosisScanCache struct {
	repo           ports.Repository
	loadCtx        context.Context
	tenantID       string
	deviceID       string
	excludeAlarmID string
	now            int64
	shareTenant2h  bool

	device90d alarmWindowSnapshot
	tenant2h  alarmWindowSnapshot
}

func withDiagnosisScanCache(ctx context.Context, cache *diagnosisScanCache) context.Context {
	if cache == nil {
		return ctx
	}
	return context.WithValue(ctx, diagnosisScanCacheKey{}, cache)
}

func diagnosisScanCacheFrom(ctx context.Context) *diagnosisScanCache {
	c, _ := ctx.Value(diagnosisScanCacheKey{}).(*diagnosisScanCache)
	return c
}

func (c *diagnosisScanCache) matchesDevice(tenantID, deviceID, alarmID string, now int64) bool {
	return c != nil && c.tenantID == tenantID && c.deviceID == deviceID && c.excludeAlarmID == alarmID && c.now == now
}

func (c *diagnosisScanCache) matchesTenant2h(tenantID, alarmID string, now int64) bool {
	return c != nil && c.shareTenant2h && c.tenantID == tenantID && c.excludeAlarmID == alarmID && c.now == now
}

func (c *diagnosisScanCache) loadWindow(slot *alarmWindowSnapshot, filter ports.AlarmFilter) ([]model.Alarm, bool, error) {
	slot.once.Do(func() {
		fetchCtx, cancel := context.WithTimeout(c.loadCtx, 5*time.Second)
		defer cancel()
		var list []model.Alarm
		truncated, err := scanAlarmWindow(fetchCtx, c.repo, filter, c.excludeAlarmID, alarmContextHistoryScan, func(a model.Alarm) bool {
			list = append(list, a)
			return true
		})
		slot.alarms, slot.truncated, slot.err = list, truncated, err
	})
	return slot.alarms, slot.truncated, slot.err
}

func (c *diagnosisScanCache) deviceWindow90d(ctx context.Context) ([]model.Alarm, bool, error) {
	since := time.UnixMilli(c.now).Add(-alarmContextHistoryWindow).UnixMilli()
	alarms, truncated, err := c.loadWindow(&c.device90d, ports.AlarmFilter{TenantID: c.tenantID, DeviceID: c.deviceID, Start: since, End: c.now})
	if err == nil && ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	return alarms, truncated, err
}

func (c *diagnosisScanCache) tenantWindow2h(ctx context.Context) ([]model.Alarm, bool, error) {
	since := c.now - alarmContextSiteWindowMs
	alarms, truncated, err := c.loadWindow(&c.tenant2h, ports.AlarmFilter{TenantID: c.tenantID, Start: since, End: c.now})
	if err == nil && ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	return alarms, truncated, err
}

func withDiagnosisProduct(ctx context.Context, product *model.Product) context.Context {
	if product == nil {
		return ctx
	}
	return context.WithValue(ctx, diagnosisProductKey{}, product)
}

func diagnosisProductFrom(ctx context.Context, productID string) (*model.Product, bool) {
	p, ok := ctx.Value(diagnosisProductKey{}).(*model.Product)
	return p, ok && p != nil && p.ID == productID
}

func withDiagnosisAlarm(ctx context.Context, alarm *model.Alarm) context.Context {
	if alarm == nil {
		return ctx
	}
	return context.WithValue(ctx, diagnosisAlarmKey{}, alarm)
}

func diagnosisAlarmFrom(ctx context.Context, alarmID string) (*model.Alarm, bool) {
	a, ok := ctx.Value(diagnosisAlarmKey{}).(*model.Alarm)
	return a, ok && a != nil && a.ID == alarmID
}

func (e *Service) collectDomainEvidence(ctx context.Context, alarm model.Alarm, product *model.Product) ([]plugin.EvidenceBlock, []model.PluginResult) {
	ctx = withDiagnosisAlarm(withDiagnosisProduct(ctx, product), &alarm)
	var providers []plugin.DiagnosisProvider
	if e.Plugins != nil {
		providers = e.Plugins.ActiveDiagnosisProviders()
	} else {
		providers = defaultDiagnosisProviders(e.engine)
	}
	req := plugin.DiagnosisRequest{
		TenantID:    alarm.TenantID,
		AlarmID:     alarm.ID,
		DeviceID:    alarm.DeviceID,
		AlarmType:   alarm.AlarmType,
		AlarmLevel:  alarm.AlarmLevel,
		TriggeredAt: alarm.LastTriggeredAt,
		Details:     alarm.Details,
	}
	if alarm.Location != nil {
		req.SiteID = alarm.Location.UnitID
		req.BuildingID = alarm.Location.BuildingID
		req.FloorID = alarm.Location.FloorID
	}
	if product != nil {
		req.ProductID = product.ID
		req.DeviceCategory = product.Category
		req.Metadata = product.Metadata
	}
	matched := make([]plugin.DiagnosisProvider, 0, len(providers))
	hasWater, hasSpatial := false, false
	for _, provider := range providers {
		if provider.Match(req) {
			matched = append(matched, provider)
			switch provider.ID() {
			case "water_system_correlation":
				hasWater = true
			case "spatial_storm_correlation":
				hasSpatial = true
			}
		}
	}
	if cache := diagnosisScanCacheFrom(ctx); cache != nil && hasWater && hasSpatial {
		cache.shareTenant2h = true
	}
	statuses := make([]model.PluginResult, len(matched))
	results := make([]plugin.EvidenceBlock, len(matched))
	var wg sync.WaitGroup
	for i, provider := range matched {
		wg.Add(1)
		go func(idx int, p plugin.DiagnosisProvider) {
			defer wg.Done()
			pCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			block, err := p.Collect(pCtx, req)
			statuses[idx] = model.PluginResult{ID: p.ID(), Name: p.Name(), Status: "empty"}
			if err != nil {
				statuses[idx].Status = "failed"
				statuses[idx].Error = "读取证据失败"
				if errors.Is(err, context.DeadlineExceeded) {
					statuses[idx].Error = "读取证据超时"
				}
				return
			}
			if block.Key == "" || block.Data == nil {
				return
			}
			statuses[idx].Status = "ok"
			statuses[idx].Count = 1
			results[idx] = block
		}(i, provider)
	}
	wg.Wait()
	out := make([]plugin.EvidenceBlock, 0, len(matched))
	for _, block := range results {
		if block.Key != "" && block.Data != nil {
			out = append(out, block)
		}
	}
	return out, statuses
}

// payload 按提示词顺序输出各上下文块。
func (c alarmContext) payload() []map[string]any {
	out := []map[string]any{}
	for _, name := range alarmContextOrder {
		if block, ok := c.blocks[name]; ok {
			out = append(out, map[string]any{"contextType": name, "data": block})
		}
	}
	if len(c.omitted) > 0 {
		out = append(out, map[string]any{"contextType": "omitted", "data": "以下数据超出长度预算已截断或省略：" + strings.Join(c.omitted, "、")})
	}
	return out
}

// fitBudgets 对超预算的列表块从末尾截断，对其余超预算块直接丢弃。
func (c *alarmContext) fitBudgets() {
	for _, name := range alarmContextOrder {
		block, ok := c.blocks[name]
		if !ok {
			continue
		}
		budget := alarmContextBudgets[name]
		if jsonSize(block) <= budget {
			continue
		}
		c.omitted = append(c.omitted, name)
		switch list := block.(type) {
		case []plugin.EvidenceBlock:
			// 注水法预算分配：小块保持原始体积，剩余预算优先流向大块后再执行裁剪。
			sizes := make([]int, len(list))
			for i, b := range list {
				sizes[i] = jsonSize(b)
			}
			alloc := waterFillBudgets(sizes, max(0, budget-(len(list)+1)))
			kept := list[:0]
			for i, b := range list {
				blockBudget := alloc[i]
				if data, ok := b.Data.(map[string]any); ok && jsonSize(b) > blockBudget {
					for _, key := range []string{"thingModelProperties", "recentCases", "peers", "points"} {
						entries, _ := data[key].([]map[string]any)
						for len(entries) > 0 && jsonSize(b) > blockBudget {
							if key == "points" && len(entries) > 2 {
								entries = append(entries[:len(entries)/2], entries[len(entries)-1])
							} else {
								entries = entries[:len(entries)-1]
							}
							data[key] = entries
						}
					}
				}
				if jsonSize(b) <= blockBudget {
					kept = append(kept, b)
				}
			}
			if len(kept) > 0 {
				c.blocks[name] = kept
			} else {
				delete(c.blocks, name)
			}
		case []map[string]any:
			keep := sort.Search(len(list), func(i int) bool { return jsonSize(list[:i+1]) > budget })
			c.blocks[name] = list[:keep]
		case map[string]any:
			if items, ok := list["items"].([]map[string]any); ok {
				keep := sort.Search(len(items), func(i int) bool {
					list["items"] = items[:i+1]
					return jsonSize(list) > budget
				})
				list["items"] = items[:keep]
				if jsonSize(list) <= budget {
					continue
				}
			}
			delete(c.blocks, name)
		default:
			delete(c.blocks, name)
		}
	}
}

func waterFillBudgets(sizes []int, totalBudget int) []int {
	n := len(sizes)
	alloc := make([]int, n)
	if n == 0 || totalBudget <= 0 {
		return alloc
	}
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int { return sizes[a] - sizes[b] })
	remaining := totalBudget
	for pos, idx := range order {
		share := remaining / (n - pos)
		if sizes[idx] <= share {
			alloc[idx] = sizes[idx]
			remaining -= sizes[idx]
		} else {
			alloc[idx] = share
			remaining -= share
		}
	}
	return alloc
}

func jsonSize(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		return 1 << 30
	}
	return len(b)
}

// alarmSummary 保留告警核心事实而不携带原始报文；details 为 true 时为当前研判告警保留小型明细字段。
func alarmSummary(a model.Alarm, details bool) map[string]any {
	out := map[string]any{"alarmId": a.ID, "deviceId": a.DeviceID, "alarmType": a.AlarmType, "alarmLevel": a.AlarmLevel, "status": a.Status, "source": a.Source,
		"firstTriggeredAt": a.FirstTriggeredAt, "lastTriggeredAt": a.LastTriggeredAt, "triggerCount": a.TriggerCount}
	for key, value := range map[string]string{"deviceName": a.DeviceName, "content": a.Content, "deviceType": a.DeviceType, "componentId": a.ComponentID, "componentName": a.ComponentName, "componentLocation": a.ComponentLocation} {
		if value != "" {
			out[key] = value
		}
	}
	if a.Confidence > 0 {
		out["confidence"] = a.Confidence
	}
	if a.RecoveredAt > 0 {
		out["recoveredAt"] = a.RecoveredAt
	}
	if a.Disposition != nil {
		out["disposition"] = map[string]any{"result": a.Disposition.Result, "verifiedAt": a.Disposition.VerifiedAt}
	}
	if details && len(a.Details) > 0 {
		kept := map[string]any{}
		for key, value := range a.Details {
			if jsonSize(value) <= 512 {
				kept[key] = value
			}
		}
		if len(kept) > 0 {
			out["details"] = kept
		}
	}
	return out
}

// alarmsNearby 查询告警发生前 2 小时内同楼层（或同建筑）其他设备的告警，按时间倒序排列。
func (e *Service) alarmsNearby(ctx context.Context, alarm model.Alarm) map[string]any {
	locator := e.engine.Locator
	if locator == nil {
		return nil
	}
	devices := locator.DevicesNear(ctx, alarm.TenantID, *alarm.Location, alarm.DeviceID)
	scope := "同楼层"
	if alarm.Location.FloorID == "" {
		scope = "同建筑"
	}
	out := map[string]any{"scope": scope, "devicesNearby": len(devices), "windowMinutes": alarmContextSiteWindowMs / 60000, "items": []map[string]any{}}
	if len(devices) == 0 {
		return out
	}
	filter := ports.AlarmFilter{TenantID: alarm.TenantID, DeviceIDs: devices, Start: alarm.LastTriggeredAt - alarmContextSiteWindowMs, End: alarm.LastTriggeredAt, Summary: true, Limit: alarmContextSiteAlarms}
	alarms, err := e.engine.Repo.ListAlarms(ctx, filter)
	if err != nil {
		return nil
	}
	items := make([]map[string]any, 0, len(alarms))
	for _, item := range alarms {
		summary := alarmSummary(item, false)
		if item.Location != nil {
			summary["pointName"] = item.Location.PointName
		}
		items = append(items, summary)
	}
	out["items"] = items
	if total, err := e.engine.Repo.CountAlarms(ctx, filter); err == nil {
		out["total"] = total
	}
	return out
}

var errAlarmScanLimit = errors.New("alarm scan limit")

// alarmDispositionHistory 统计该设备近 90 天同类告警的现场人工核实结果。
func (e *Service) alarmDispositionHistory(ctx context.Context, alarm model.Alarm) map[string]any {
	results := map[string]int{}
	total, verified := 0, 0
	var truncated bool
	var err error
	visit := func(a model.Alarm) bool {
		if a.AlarmType != alarm.AlarmType {
			return true
		}
		total++
		if a.Disposition != nil && a.Disposition.Result != "" {
			verified++
			results[a.Disposition.Result]++
		}
		return true
	}
	now := diagnosisNow(alarm.LastTriggeredAt)
	if cache := diagnosisScanCacheFrom(ctx); cache.matchesDevice(alarm.TenantID, alarm.DeviceID, alarm.ID, now) {
		var alarms []model.Alarm
		alarms, truncated, err = cache.deviceWindow90d(ctx)
		if err == nil {
			for _, a := range alarms {
				visit(a)
			}
		}
	} else {
		since := time.UnixMilli(alarm.LastTriggeredAt).Add(-alarmContextHistoryWindow).UnixMilli()
		truncated, err = scanAlarmWindow(ctx, e.engine.Repo, ports.AlarmFilter{TenantID: alarm.TenantID, DeviceID: alarm.DeviceID, Start: since, End: alarm.LastTriggeredAt}, alarm.ID, alarmContextHistoryScan, visit)
	}
	if err != nil {
		return nil
	}
	out := map[string]any{"windowDays": int(alarmContextHistoryWindow.Hours() / 24), "sameTypeAlarms": total, "verified": verified, "byResult": results}
	if truncated {
		out["partial"] = fmt.Sprintf("仅统计最近 %d 条告警", alarmContextHistoryScan)
	}
	return out
}

// alarmSymptoms 提炼告警背后的关键测点现象供知识检索：越阈或超量程属性优先，
// 每条包含最新值、单位与近期变化趋势。
func alarmSymptoms(history []map[string]any) []string {
	type symptom struct {
		text     string
		priority int
	}
	list := []symptom{}
	for _, item := range history {
		latest, _ := item["latest"].(map[string]any)
		value, ok := toFloat(latest["value"])
		if !ok {
			continue
		}
		name, _ := item["name"].(string)
		if name == "" {
			name, _ = item["property"].(string)
		}
		unit, _ := item["unit"].(string)
		text := fmt.Sprintf("%s %g%s", name, value, unit)
		priority := 2
		if high, ok := item["alarmHigh"].(float64); ok && value >= high {
			text, priority = text+" 超过告警阈值", 0
		} else if low, ok := item["alarmLow"].(float64); ok && value <= low {
			text, priority = text+" 低于告警阈值", 0
		} else if maximum, ok := item["max"].(float64); ok && value > maximum {
			priority = 1
		} else if minimum, ok := item["min"].(float64); ok && value < minimum {
			priority = 1
		}
		if stats, ok := item["stats1h"].(map[string]any); ok {
			if mean, ok := stats["mean"].(float64); ok && mean != 0 {
				switch change := (value - mean) / math.Abs(mean); {
				case change > 0.1:
					text += " 持续上升"
				case change < -0.1:
					text += " 持续下降"
				}
			}
		}
		list = append(list, symptom{text, priority})
	}
	out := []string{}
	for priority := 0; priority <= 2 && len(out) < 3; priority++ {
		for _, s := range list {
			if s.priority == priority && len(out) < 3 {
				out = append(out, s.text)
			}
		}
	}
	return out
}

// deviceSignalsContext 查询设备当前的健康异常信号供 AI 研判使用。
func (e *Service) deviceSignalsContext(ctx context.Context, tenant, device string) []map[string]any {
	if e.engine.DeviceSignals == nil {
		return nil
	}
	signals, err := e.engine.DeviceSignals.ListDeviceSignals(ctx, tenant, []string{device}, 10)
	if err != nil || len(signals) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(signals))
	for _, s := range signals {
		item := map[string]any{"signalType": s.SignalType, "name": core.SignalTypeNames[s.SignalType], "strength": s.Strength, "evidence": s.Evidence, "windowEnd": s.WindowEnd}
		if s.Property != "" {
			item["property"] = s.Property
		}
		out = append(out, item)
	}
	return out
}

// fitPrompt 使用 render 渲染上下文；若超出总预算，则按 alarmContextOrder 逆序从低优先级块开始整块丢弃，
// 始终保留 alarm 主块。
func (c *alarmContext) fitPrompt(render func([]map[string]any) string, maxBytes, maxUnits int) string {
	blocks := make(map[string]any, len(c.blocks))
	for name, block := range c.blocks {
		blocks[name] = block
	}
	fitted := alarmContext{blocks: blocks, omitted: append([]string(nil), c.omitted...)}
	prompt := render(fitted.payload())
	for i := len(alarmContextOrder) - 1; i > 0 && !core.WithinAIInputBudget(prompt, maxBytes, maxUnits); i-- {
		name := alarmContextOrder[i]
		if _, ok := fitted.blocks[name]; !ok {
			continue
		}
		delete(fitted.blocks, name)
		if !slices.Contains(fitted.omitted, name) {
			fitted.omitted = append(fitted.omitted, name)
		}
		prompt = render(fitted.payload())
	}
	c.blocks = fitted.blocks
	c.omitted = fitted.omitted
	return prompt
}
