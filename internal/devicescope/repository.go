package devicescope

import (
	"context"
	"sort"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// Repository 将请求级设备范围约束应用到设备、状态、告警及原始报文查询中。
type Repository struct{ ports.Repository }

func (r *Repository) scopedIDs(ctx context.Context, tenant string, ids []string) []string {
	if !Limited(ctx) {
		return ids
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if Allowed(ctx, tenant, id) {
			out = append(out, id)
		}
	}
	return out
}

func (r *Repository) GetDeviceStatesByIDs(ctx context.Context, tenant string, ids []string) (map[string]model.DeviceState, error) {
	return r.Repository.GetDeviceStatesByIDs(ctx, tenant, r.scopedIDs(ctx, tenant, ids))
}

func (r *Repository) GetStandardMessagesByRawIDs(ctx context.Context, tenant string, ids []string) (map[string]model.StandardMessage, error) {
	items, err := r.Repository.GetStandardMessagesByRawIDs(ctx, tenant, ids)
	if err != nil || !Limited(ctx) {
		return items, err
	}
	for id, item := range items {
		if !Allowed(ctx, tenant, item.DeviceID) {
			delete(items, id)
		}
	}
	return items, nil
}

func (r *Repository) ListRecentDeviceMessages(ctx context.Context, tenant string, deviceIDs []string, perDeviceLimit int) (map[string][]model.StandardMessage, error) {
	allowed := r.scopedIDs(ctx, tenant, deviceIDs)
	if len(allowed) == 0 {
		return map[string][]model.StandardMessage{}, nil
	}
	return r.Repository.ListRecentDeviceMessages(ctx, tenant, allowed, perDeviceLimit)
}

// Wrap 为仓储包装按请求的设备范围校验；重复包装为空操作。
// 进程在引擎与 API 启动前统一包装一次。当请求上下文中不含范围时，
// 包装器直接透传调用，保持原样行为。
func Wrap(repo ports.Repository) ports.Repository {
	if _, ok := repo.(*Repository); ok {
		return repo
	}
	return &Repository{Repository: repo}
}

// 过滤在分页与总数统计之前执行。包装器实例共享，而范围仅存在于已认证的请求上下文中；
// 后台接入与内部维护任务继续沿用原有仓储行为。
func (r *Repository) ListManagedDevices(ctx context.Context, t string) ([]model.ManagedDevice, error) {
	if !Limited(ctx) {
		return r.Repository.ListManagedDevices(ctx, t)
	}
	// 受限用户仅按页从存储读取自己获授权的设备。
	out := []model.ManagedDevice{}
	for offset := 0; ; {
		rows, total, err := r.ListManagedDevicesFiltered(ctx, ports.DeviceFilter{TenantID: t}, listPage, offset)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return out, nil
		}
		out = append(out, rows...)
		offset += len(rows)
		if offset >= total {
			return out, nil
		}
	}
}

// listPage 是读取受限用户设备列表时使用的分页大小。
const listPage = 500

// GrantedIDs 按稳定顺序列出请求在租户 t 下获授权的设备 ID。
func GrantedIDs(ctx context.Context, t string) []string {
	v, _ := FromContext(ctx)
	if v.Tenant != t {
		return []string{}
	}
	return v.DeviceIDs()
}

// 受限用户将设备授权集合直接传入存储层，在单次查询中完成过滤、计数与分页，
// 避免加载整个租户的设备注册表。
func (r *Repository) ListManagedDevicesFiltered(ctx context.Context, f ports.DeviceFilter, l, o int) ([]model.ManagedDevice, int, error) {
	if !Limited(ctx) {
		return r.Repository.ListManagedDevicesFiltered(ctx, f, l, o)
	}
	if f.RestrictDevices {
		f.DeviceIDs = r.scopedIDs(ctx, f.TenantID, f.DeviceIDs)
	} else {
		f.RestrictDevices, f.DeviceIDs = true, GrantedIDs(ctx, f.TenantID)
	}
	rows, total, e := r.Repository.ListManagedDevicesFiltered(ctx, f, l, o)
	for i := range rows {
		if !Allowed(ctx, f.TenantID, rows[i].GatewayID) {
			rows[i].GatewayID = ""
		}
	}
	return rows, total, e
}

func (r *Repository) ListManagedDeviceChildren(ctx context.Context, t, id string, l, o int) ([]model.ManagedDevice, int, error) {
	if !Allowed(ctx, t, id) {
		return nil, 0, ErrDenied
	}
	if !Limited(ctx) {
		return r.Repository.ListManagedDeviceChildren(ctx, t, id, l, o)
	}
	return r.Repository.ListManagedDeviceChildrenForDevices(ctx, t, id, GrantedIDs(ctx, t), l, o)
}

func (r *Repository) ListManagedDeviceChildrenForDevices(ctx context.Context, t, id string, ids []string, l, o int) ([]model.ManagedDevice, int, error) {
	if !Allowed(ctx, t, id) {
		return nil, 0, ErrDenied
	}
	if Limited(ctx) {
		ids = r.scopedIDs(ctx, t, ids)
	}
	return r.Repository.ListManagedDeviceChildrenForDevices(ctx, t, id, ids, l, o)
}

func (r *Repository) CountManagedDeviceChildren(ctx context.Context, t string, ids []string) (map[string]int, error) {
	if !Limited(ctx) {
		return r.Repository.CountManagedDeviceChildren(ctx, t, ids)
	}
	return r.Repository.CountManagedDeviceChildrenForDevices(ctx, t, r.scopedIDs(ctx, t, ids), GrantedIDs(ctx, t))
}

func (r *Repository) ListDeviceStates(ctx context.Context, t string) ([]model.DeviceState, error) {
	if !Limited(ctx) {
		return r.Repository.ListDeviceStates(ctx, t)
	}
	// 仅读取获授权设备的状态，并沿用存储层的最新时间倒序排序。
	states, e := r.Repository.GetDeviceStatesByIDs(ctx, t, GrantedIDs(ctx, t))
	out := make([]model.DeviceState, 0, len(states))
	for _, v := range states {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LastSeenAt != out[j].LastSeenAt {
			return out[i].LastSeenAt > out[j].LastSeenAt
		}
		return out[i].DeviceID < out[j].DeviceID
	})
	return out, e
}

func (r *Repository) ListDeviceStatesPage(ctx context.Context, t string, l, o int) ([]model.DeviceState, int, error) {
	if !Limited(ctx) {
		return r.Repository.ListDeviceStatesPage(ctx, t, l, o)
	}
	return r.Repository.ListDeviceStatesForDevicesPage(ctx, t, GrantedIDs(ctx, t), l, o)
}

func (r *Repository) ListUnregisteredDeviceStatesPage(ctx context.Context, t string, l, o int) ([]model.DeviceState, int, error) {
	if !Limited(ctx) {
		return r.Repository.ListUnregisteredDeviceStatesPage(ctx, t, l, o)
	}
	// 显式授权仅指向已登记设备。
	return []model.DeviceState{}, 0, nil
}

func (r *Repository) CountDeviceStates(ctx context.Context, t string, unregistered bool) (int, int, error) {
	if !Limited(ctx) {
		return r.Repository.CountDeviceStates(ctx, t, unregistered)
	}
	if unregistered {
		return 0, 0, nil
	}
	// 仅针对获授权设备在存储层完成统计。
	overview, err := r.Repository.DeviceOverviewCounts(ctx, t, true, GrantedIDs(ctx, t))
	online := overview.BusinessStatus["ONLINE"] + overview.BusinessStatus["ALARM"]
	return overview.Reported + overview.DiscoveredUnregistered, online, err
}

// scopedDevices 将列表查询收窄至请求获授权的设备集合，以便存储层在单次查询中
// 完成过滤、计数与分页；ok=false 表示无匹配结果。
func (r *Repository) scopedDevices(ctx context.Context, tenant, device string, ids []string) ([]string, bool) {
	if device != "" && !Allowed(ctx, tenant, device) {
		return nil, false
	}
	if ids == nil {
		if device != "" {
			return nil, true
		}
		v, _ := FromContext(ctx)
		ids = v.DeviceIDs()
	}
	ids = r.scopedIDs(ctx, tenant, ids)
	return ids, len(ids) > 0
}

func (r *Repository) scopeAlarmFilter(ctx context.Context, f ports.AlarmFilter) (ports.AlarmFilter, bool) {
	if !Limited(ctx) {
		return f, true
	}
	var ok bool
	f.DeviceIDs, ok = r.scopedDevices(ctx, f.TenantID, f.DeviceID, f.DeviceIDs)
	return f, ok
}

func (r *Repository) scopeRawFilter(ctx context.Context, f ports.RawFilter) (ports.RawFilter, bool) {
	if !Limited(ctx) {
		return f, true
	}
	var ok bool
	f.DeviceIDs, ok = r.scopedDevices(ctx, f.TenantID, f.DeviceID, f.DeviceIDs)
	return f, ok
}

func (r *Repository) OpenPointAlarms(ctx context.Context, tenant string, ids []string) ([]ports.PointAlarms, error) {
	return r.Repository.OpenPointAlarms(ctx, tenant, r.scopedIDs(ctx, tenant, ids))
}

func (r *Repository) ListAlarms(ctx context.Context, f ports.AlarmFilter) ([]model.Alarm, error) {
	var ok bool
	if f, ok = r.scopeAlarmFilter(ctx, f); !ok {
		return []model.Alarm{}, nil
	}
	return r.Repository.ListAlarms(ctx, f)
}

func (r *Repository) AlarmDispositionStats(ctx context.Context, f ports.AlarmFilter) (model.AlarmDispositionStats, error) {
	var ok bool
	if f, ok = r.scopeAlarmFilter(ctx, f); !ok {
		return model.SummarizeAlarms(nil), nil
	}
	return r.Repository.AlarmDispositionStats(ctx, f)
}

func (r *Repository) AlarmBreakdown(ctx context.Context, f ports.AlarmFilter) (model.AlarmBreakdown, error) {
	var ok bool
	if f, ok = r.scopeAlarmFilter(ctx, f); !ok {
		return model.BreakdownAlarms(nil), nil
	}
	return r.Repository.AlarmBreakdown(ctx, f)
}

func (r *Repository) EachAlarm(ctx context.Context, f ports.AlarmFilter, fn func(model.Alarm) error) error {
	var ok bool
	if f, ok = r.scopeAlarmFilter(ctx, f); !ok {
		return nil
	}
	return r.Repository.EachAlarm(ctx, f, fn)
}

func (r *Repository) AlarmOverviewCounts(ctx context.Context, f ports.AlarmFilter, since int64) (model.AlarmOverview, error) {
	var ok bool
	if f, ok = r.scopeAlarmFilter(ctx, f); !ok {
		return model.NewAlarmOverview(), nil
	}
	return r.Repository.AlarmOverviewCounts(ctx, f, since)
}

func (r *Repository) AIAnalysisOutcomes(ctx context.Context, f ports.AlarmFilter, promptVersion string) ([]model.AIAnalysisOutcome, error) {
	var ok bool
	if f, ok = r.scopeAlarmFilter(ctx, f); !ok {
		return []model.AIAnalysisOutcome{}, nil
	}
	return r.Repository.AIAnalysisOutcomes(ctx, f, promptVersion)
}

func (r *Repository) DeviceOverviewCounts(ctx context.Context, t string, restrict bool, ids []string) (model.DeviceOverview, error) {
	if Limited(ctx) {
		if restrict {
			ids = r.scopedIDs(ctx, t, ids)
		} else {
			restrict, ids = true, GrantedIDs(ctx, t)
		}
	}
	return r.Repository.DeviceOverviewCounts(ctx, t, restrict, ids)
}

func (r *Repository) CountAlarms(ctx context.Context, f ports.AlarmFilter) (int, error) {
	var ok bool
	if f, ok = r.scopeAlarmFilter(ctx, f); !ok {
		return 0, nil
	}
	return r.Repository.CountAlarms(ctx, f)
}

func (r *Repository) ListRawIndexes(ctx context.Context, f ports.RawFilter) ([]model.RawArchiveIndex, error) {
	var ok bool
	if f, ok = r.scopeRawFilter(ctx, f); !ok {
		return []model.RawArchiveIndex{}, nil
	}
	return r.Repository.ListRawIndexes(ctx, f)
}

func (r *Repository) CountRawIndexes(ctx context.Context, f ports.RawFilter) (int, error) {
	var ok bool
	if f, ok = r.scopeRawFilter(ctx, f); !ok {
		return 0, nil
	}
	return r.Repository.CountRawIndexes(ctx, f)
}

func (r *Repository) ListRawIndexesAsc(ctx context.Context, f ports.RawFilter) ([]model.RawArchiveIndex, error) {
	var ok bool
	if f, ok = r.scopeRawFilter(ctx, f); !ok {
		return []model.RawArchiveIndex{}, nil
	}
	if lister, ok := r.Repository.(interface {
		ListRawIndexesAsc(context.Context, ports.RawFilter) ([]model.RawArchiveIndex, error)
	}); ok {
		return lister.ListRawIndexesAsc(ctx, f)
	}
	return r.Repository.ListRawIndexes(ctx, f)
}

func (r *Repository) ResetStandardMessagesByRaw(ctx context.Context, tenant, rawID string) error {
	if resetter, ok := r.Repository.(interface {
		ResetStandardMessagesByRaw(context.Context, string, string) error
	}); ok {
		return resetter.ResetStandardMessagesByRaw(ctx, tenant, rawID)
	}
	return nil
}

func (r *Repository) DashboardCounts(ctx context.Context, t string, start, end int64) ([]model.DashboardCount, error) {
	if !Limited(ctx) {
		return r.Repository.DashboardCounts(ctx, t, start, end)
	}
	scope, _ := FromContext(ctx)
	if scope.Tenant != t {
		return []model.DashboardCount{}, nil
	}
	return r.Repository.DashboardCountsForDevices(ctx, t, start, end, scope.DeviceIDs())
}

func (r *Repository) GetManagedDevice(ctx context.Context, t, id string) (model.ManagedDevice, error) {
	v, e := r.Repository.GetManagedDevice(ctx, t, id)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.ID) {
		return model.ManagedDevice{}, ErrDenied
	}
	if Limited(ctx) && v.GatewayID != "" && !Allowed(ctx, t, v.GatewayID) {
		v.GatewayID = ""
	}
	return v, nil
}

func (r *Repository) GetDeviceState(ctx context.Context, t, id string) (model.DeviceState, error) {
	v, e := r.Repository.GetDeviceState(ctx, t, id)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.DeviceID) {
		return model.DeviceState{}, ErrDenied
	}
	return v, nil
}

func (r *Repository) GetLatestMessage(ctx context.Context, t, id string) (model.StandardMessage, error) {
	v, e := r.Repository.GetLatestMessage(ctx, t, id)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.DeviceID) {
		return model.StandardMessage{}, ErrDenied
	}
	return v, nil
}

func (r *Repository) GetRawIndexAt(ctx context.Context, t, id string, receivedAt int64) (model.RawArchiveIndex, error) {
	v, e := r.Repository.GetRawIndexAt(ctx, t, id, receivedAt)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.DeviceID) {
		return model.RawArchiveIndex{}, ErrDenied
	}
	return v, nil
}

func (r *Repository) GetRawIndex(ctx context.Context, t, id string) (model.RawArchiveIndex, error) {
	v, e := r.Repository.GetRawIndex(ctx, t, id)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.DeviceID) {
		return model.RawArchiveIndex{}, ErrDenied
	}
	return v, nil
}

func (r *Repository) GetStandardMessageByRaw(ctx context.Context, t, id string) (model.StandardMessage, error) {
	v, e := r.Repository.GetStandardMessageByRaw(ctx, t, id)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.DeviceID) {
		return model.StandardMessage{}, ErrDenied
	}
	return v, nil
}

func (r *Repository) GetAlarm(ctx context.Context, t, id string) (model.Alarm, error) {
	v, e := r.Repository.GetAlarm(ctx, t, id)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.DeviceID) {
		return model.Alarm{}, ErrDenied
	}
	return v, nil
}

func (r *Repository) SaveManagedDevice(ctx context.Context, v model.ManagedDevice) error {
	if !Allowed(ctx, v.TenantID, v.ID) {
		return ErrDenied
	}
	return r.Repository.SaveManagedDevice(ctx, v)
}

func (r *Repository) UpsertDeviceState(ctx context.Context, v model.DeviceState) error {
	if !Allowed(ctx, v.TenantID, v.DeviceID) {
		return ErrDenied
	}
	return r.Repository.UpsertDeviceState(ctx, v)
}

func (r *Repository) GetDeviceStateFresh(ctx context.Context, t, id string) (model.DeviceState, error) {
	v, e := r.Repository.GetDeviceStateFresh(ctx, t, id)
	if e != nil {
		return v, e
	}
	if !Allowed(ctx, t, v.DeviceID) {
		return model.DeviceState{}, ErrDenied
	}
	return v, nil
}

func (r *Repository) UpsertDeviceStateIf(ctx context.Context, v model.DeviceState) (bool, error) {
	if !Allowed(ctx, v.TenantID, v.DeviceID) {
		return false, ErrDenied
	}
	return r.Repository.UpsertDeviceStateIf(ctx, v)
}

func (r *Repository) UpdateAlarmIf(ctx context.Context, v model.Alarm) (bool, error) {
	if !Allowed(ctx, v.TenantID, v.DeviceID) {
		return false, ErrDenied
	}
	return r.Repository.UpdateAlarmIf(ctx, v)
}

func (r *Repository) UpdateAlarmIfWithOutbox(ctx context.Context, v model.Alarm, events ...model.OutboxEvent) (bool, error) {
	if !Allowed(ctx, v.TenantID, v.DeviceID) {
		return false, ErrDenied
	}
	return r.Repository.UpdateAlarmIfWithOutbox(ctx, v, events...)
}

func (r *Repository) UpdateAlarm(ctx context.Context, v model.Alarm) error {
	if !Allowed(ctx, v.TenantID, v.DeviceID) {
		return ErrDenied
	}
	return r.Repository.UpdateAlarm(ctx, v)
}

func (r *Repository) PropertyHistoryPage(ctx context.Context, t, d, p string, start, end int64, l, o int) ([]map[string]any, int, error) {
	if !Allowed(ctx, t, d) {
		return nil, 0, ErrDenied
	}
	return r.Repository.PropertyHistoryPage(ctx, t, d, p, start, end, l, o)
}

// MCP 历史查询同样会调用此非分页仓储方法。
func (r *Repository) PropertyHistory(ctx context.Context, t, d, p string, start, end int64, limit int) ([]map[string]any, error) {
	if !Allowed(ctx, t, d) {
		return nil, ErrDenied
	}
	return r.Repository.PropertyHistory(ctx, t, d, p, start, end, limit)
}

func (r *Repository) CountManagedDeviceChildrenForDevices(ctx context.Context, tenant string, parents, children []string) (map[string]int, error) {
	if Limited(ctx) {
		if children == nil {
			children = GrantedIDs(ctx, tenant)
		} else {
			children = r.scopedIDs(ctx, tenant, children)
		}
	}
	return r.Repository.CountManagedDeviceChildrenForDevices(ctx, tenant, r.scopedIDs(ctx, tenant, parents), children)
}

func (r *Repository) ListDeviceStatesForDevicesPage(ctx context.Context, t string, ids []string, l, o int) ([]model.DeviceState, int, error) {
	if Limited(ctx) {
		if ids == nil {
			ids = GrantedIDs(ctx, t)
		} else {
			ids = r.scopedIDs(ctx, t, ids)
		}
	}
	return r.Repository.ListDeviceStatesForDevicesPage(ctx, t, ids, l, o)
}

func (r *Repository) HasOpenAlarm(ctx context.Context, tenant, device string) (bool, error) {
	if !Allowed(ctx, tenant, device) {
		return false, ErrDenied
	}
	return r.Repository.HasOpenAlarm(ctx, tenant, device)
}

// Unscoped 返回去除范围包装的底层仓储，供需要查看全租户数据的读取场景使用
// （例如授予设备权限时拉取可选设备列表）。
func Unscoped(repo ports.Repository) ports.Repository {
	if r, ok := repo.(*Repository); ok {
		return r.Repository
	}
	return repo
}

func wholeTenantAllowed(ctx context.Context, tenant string) bool {
	scope, ok := FromContext(ctx)
	return !ok || (scope.All && scope.Tenant == tenant)
}

// 已保存的巡检快照包含全租户的设备隐患结果。
func (r *Repository) TransitionHealthInspectionJob(ctx context.Context, job model.HealthInspectionJob, status string, observed int64) (*model.DeviceHealthReport, bool, error) {
	if !wholeTenantAllowed(ctx, job.TenantID) {
		return nil, false, ErrDenied
	}
	return r.Repository.TransitionHealthInspectionJob(ctx, job, status, observed)
}

func (r *Repository) InspectionSamples(ctx context.Context, tenant string, ids []string, now int64, telemetry, communication bool) (map[string]model.InspectionSamples, error) {
	return r.Repository.InspectionSamples(ctx, tenant, r.scopedIDs(ctx, tenant, ids), now, telemetry, communication)
}

func (r *Repository) InspectionHistory(ctx context.Context, tenant string, limit, offset int) ([]model.DeviceHealthReport, error) {
	if !wholeTenantAllowed(ctx, tenant) {
		return nil, ErrDenied
	}
	return r.Repository.InspectionHistory(ctx, tenant, limit, offset)
}

func (r *Repository) DeleteHealthInspectionReport(ctx context.Context, tenant, id string) error {
	if !wholeTenantAllowed(ctx, tenant) {
		return ErrDenied
	}
	return r.Repository.DeleteHealthInspectionReport(ctx, tenant, id)
}

func redactRuleActions(ctx context.Context, tenant string, rules []model.AlarmRule) []model.AlarmRule {
	if !Limited(ctx) {
		return rules
	}
	out := make([]model.AlarmRule, len(rules))
	copy(out, rules)
	for i := range out {
		if len(out[i].Actions) == 0 {
			continue
		}
		actions := make([]model.RuleAction, len(out[i].Actions))
		copy(actions, out[i].Actions)
		for j := range actions {
			if actions[j].DeviceID != "" && !Allowed(ctx, tenant, actions[j].DeviceID) {
				actions[j].DeviceID = ""
			}
		}
		out[i].Actions = actions
	}
	return out
}

func (r *Repository) ListRules(ctx context.Context, tenant string) ([]model.AlarmRule, error) {
	rules, err := r.Repository.ListRules(ctx, tenant)
	if err != nil {
		return nil, err
	}
	return redactRuleActions(ctx, tenant, rules), nil
}

func (r *Repository) ListRulesPage(ctx context.Context, tenant string, filter ports.RuleFilter, limit, offset int) ([]model.AlarmRule, int, error) {
	rules, total, err := r.Repository.ListRulesPage(ctx, tenant, filter, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	return redactRuleActions(ctx, tenant, rules), total, nil
}
