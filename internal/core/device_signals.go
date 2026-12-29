package core

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"iot-platform/internal/idgen"
	"iot-platform/internal/logkey"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// 设备健康信号由 jobs 角色根据上报数据确定性计算，无需大模型参与：
// 包括数值长时间不变（死值）、上报间隔偏离配置周期、数值超出物模型有效范围，
// 以及均值在同产品模板设备中显著离群的设备。
const (
	defaultSignalWindow    = 24 * time.Hour
	defaultSignalTenantRun = 2 * time.Minute
	// 某数值属性连续携带相同值的上报次数达到该阈值时判定为死值。
	signalStuckMinReports = 10
	// 判定上报周期偏离所需的最少上报次数，以及平均间隔相对配置间隔的偏离比例阈值。
	signalDriftMinReports = 3
	signalDriftRatio      = 0.5
	// 超出有效范围的样本需至少占该属性总上报次数的此比例。
	signalOutOfRangeShare = 0.05
	// 同型号离群检测要求同模板至少具备该数量设备，且修正 Z 分数
	// （基于中位数与绝对中位差 MAD，Iglewicz & Hoaglin 方法）不低于 signalPeerZ，
	// 防止单个极端离群值拉高离散度从而掩盖自身异常。
	signalPeerMinDevices = 5
	signalPeerZ          = 3.5
	// signalAlarmStrength 是开启信号告警后，触发告警所需的最低信号强度。
	signalAlarmStrength = 0.5
	// SignalAlarmType 与 signalAlarmSource 标识由设备健康信号产生的告警。
	SignalAlarmType   = "DEVICE_HEALTH"
	signalAlarmSource = "device-signal"
	signalStatePage   = 500
)

// DeviceSignalOptions 配置设备健康信号定时任务参数。
type DeviceSignalOptions struct {
	// Window 指定回溯读取上报数据的时间窗口；为 0 时默认 24 小时。
	Window time.Duration
	// TenantTimeout 限制单个租户的计算超时时间；为 0 时默认 2 分钟。
	TenantTimeout time.Duration
	// RaiseAlarms 为 true 时将强信号转为 DEVICE_HEALTH 告警；默认仅记录信号不告警。
	RaiseAlarms bool
}

// ComputeDeviceSignalsOnce 重算全部租户的设备健康信号；失败或超时的租户保留其既有信号。
func (e *Engine) ComputeDeviceSignalsOnce(ctx context.Context) error {
	if e.DeviceSignals == nil || e.TelemetryStats == nil {
		return nil
	}
	tenants, err := e.DeviceSignals.SignalTenants(ctx)
	if err != nil {
		return err
	}
	var failed error
	for _, tenant := range tenants {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		timeout := e.SignalOptions.TenantTimeout
		if timeout <= 0 {
			timeout = defaultSignalTenantRun
		}
		tenantCtx, cancel := context.WithTimeout(ctx, timeout)
		started := time.Now()
		signals, err := e.ComputeTenantSignals(tenantCtx, tenant)
		if err == nil {
			err = e.DeviceSignals.ReplaceDeviceSignals(tenantCtx, tenant, signals)
		}
		if err == nil && e.SignalOptions.RaiseAlarms {
			err = e.syncSignalAlarms(tenantCtx, tenant, signals)
		}
		cancel()
		if err != nil {
			failed = fmt.Errorf("tenant %s device signals: %w", tenant, err)
			if e.Log != nil {
				e.Log.Warn("device signals failed", logkey.Tenant, tenant, "error", err)
			}
			continue
		}
		if e.Log != nil {
			e.Log.Debug("device signals computed", logkey.Tenant, tenant, "signals", len(signals), "duration", time.Since(started))
		}
	}
	return failed
}

// ComputeTenantSignals 基于时间窗口内的上报统计推导单个租户的设备健康信号。
func (e *Engine) ComputeTenantSignals(ctx context.Context, tenant string) ([]model.DeviceSignal, error) {
	window := e.SignalOptions.Window
	if window <= 0 {
		window = defaultSignalWindow
	}
	now := e.Clock.Now()
	start, end := now.Add(-window).UnixMilli(), now.UnixMilli()
	products, err := e.Repo.ListProducts(ctx, tenant)
	if err != nil {
		return nil, err
	}
	productByID := map[string]model.Product{}
	ranges := []model.PropertyRange{}
	for _, p := range products {
		productByID[p.ID] = p
		if p.ThingModel == nil {
			continue
		}
		for _, f := range p.ThingModel.Properties {
			if f.Numeric() && (f.Min != nil || f.Max != nil) {
				ranges = append(ranges, model.PropertyRange{ProductID: p.ID, Property: f.Identifier, Min: f.Min, Max: f.Max})
			}
		}
	}
	stats, err := e.TelemetryStats.DevicePropertyStats(ctx, tenant, start, end, ranges)
	if err != nil {
		return nil, err
	}
	reports, err := e.TelemetryStats.DeviceReportStats(ctx, tenant, start, end)
	if err != nil {
		return nil, err
	}
	signals := []model.DeviceSignal{}
	add := func(device, product, signalType, property string, strength float64, evidence map[string]any) {
		signals = append(signals, model.DeviceSignal{TenantID: tenant, DeviceID: device, ProductID: product, SignalType: signalType, Property: property,
			Strength: math.Round(min(max(strength, 0), 1)*1000) / 1000, WindowStart: start, WindowEnd: end, Evidence: evidence, UpdatedAt: end})
	}
	peers := map[[2]string][]model.DevicePropertyStat{}
	for _, s := range stats {
		if s.Count >= signalStuckMinReports && s.StdDev == 0 {
			add(s.DeviceID, s.ProductID, model.SignalStuckValue, s.Property, float64(s.Count)/50, map[string]any{"reports": s.Count, "value": s.Min})
		}
		if s.Count > 0 && s.OutOfRange > 0 {
			if share := float64(s.OutOfRange) / float64(s.Count); share >= signalOutOfRangeShare {
				add(s.DeviceID, s.ProductID, model.SignalOutOfRange, s.Property, share, map[string]any{"reports": s.Count, "outOfRange": s.OutOfRange, "min": s.Min, "max": s.Max})
			}
		}
		peers[[2]string{s.ProductID, s.Property}] = append(peers[[2]string{s.ProductID, s.Property}], s)
	}
	for key, group := range peers {
		if len(group) < signalPeerMinDevices {
			continue
		}
		means := make([]float64, len(group))
		for i, s := range group {
			means[i] = s.Mean
		}
		median := medianOf(means)
		deviations := make([]float64, len(group))
		for i, v := range means {
			deviations[i] = math.Abs(v - median)
		}
		mad := medianOf(deviations)
		if mad == 0 {
			continue
		}
		for _, s := range group {
			if z := 0.6745 * math.Abs(s.Mean-median) / mad; z >= signalPeerZ {
				add(s.DeviceID, key[0], model.SignalPeerOutlier, key[1], z/(2*signalPeerZ), map[string]any{"mean": s.Mean, "peerMedian": median, "zScore": math.Round(z*100) / 100, "peers": len(group)})
			}
		}
	}
	intervals, err := e.expectedIntervals(ctx, tenant, reports, productByID)
	if err != nil {
		return nil, err
	}
	for _, r := range reports {
		expected := intervals[r.DeviceID]
		if r.Count < signalDriftMinReports || expected <= 0 {
			continue
		}
		average := float64(r.LastAt-r.FirstAt) / float64(r.Count-1) / 1000
		if ratio := average / float64(expected); math.Abs(ratio-1) >= signalDriftRatio {
			add(r.DeviceID, r.ProductID, model.SignalReportDrift, "", math.Abs(ratio-1)/2, map[string]any{"reports": r.Count, "averageIntervalSec": math.Round(average), "expectedIntervalSec": expected})
		}
	}
	sort.Slice(signals, func(i, j int) bool {
		a, b := signals[i], signals[j]
		if a.DeviceID != b.DeviceID {
			return a.DeviceID < b.DeviceID
		}
		if a.SignalType != b.SignalType {
			return a.SignalType < b.SignalType
		}
		return a.Property < b.Property
	})
	return signals, nil
}

// expectedIntervals 从各上报设备的状态读取配置的上报间隔，未配置时回退到产品模板默认值。
func (e *Engine) expectedIntervals(ctx context.Context, tenant string, reports []model.DeviceReportStat, products map[string]model.Product) (map[string]int64, error) {
	out := make(map[string]int64, len(reports))
	for i := 0; i < len(reports); i += signalStatePage {
		batch := reports[i:min(i+signalStatePage, len(reports))]
		ids := make([]string, len(batch))
		for j, r := range batch {
			ids[j] = r.DeviceID
		}
		states, err := e.Repo.GetDeviceStatesByIDs(ctx, tenant, ids)
		if err != nil {
			return nil, err
		}
		for _, r := range batch {
			if state, ok := states[r.DeviceID]; ok && state.ReportIntervalSec > 0 {
				out[r.DeviceID] = state.ReportIntervalSec
				continue
			}
			product := products[r.ProductID]
			out[r.DeviceID], _ = EffectiveDeviceTiming(&product, nil)
		}
	}
	return out, nil
}

func signalRuleID(s model.DeviceSignal) string {
	return signalAlarmSource + ":" + s.SignalType + ":" + s.Property
}

// SignalTypeNames 定义信号类型的中文名称，用于告警内容、巡检结论与 AI 分析上下文。
var SignalTypeNames = map[string]string{model.SignalStuckValue: "数值长时间不变", model.SignalReportDrift: "上报周期偏离", model.SignalOutOfRange: "数值超出有效范围", model.SignalPeerOutlier: "与同型号设备差异显著"}

// syncSignalAlarms 为每条强信号产生 DEVICE_HEALTH 告警，并自动恢复已消失信号对应的告警。
func (e *Engine) syncSignalAlarms(ctx context.Context, tenant string, signals []model.DeviceSignal) error {
	strong := map[string]model.DeviceSignal{}
	for _, s := range signals {
		if s.Strength >= signalAlarmStrength {
			strong[s.DeviceID+"\x00"+signalRuleID(s)] = s
		}
	}
	open := map[string]bool{}
	err := e.Repo.EachAlarm(ctx, ports.AlarmFilter{TenantID: tenant, Source: signalAlarmSource, Summary: true}, func(a model.Alarm) error {
		if a.Status != "ACTIVE" && a.Status != "ACKED" {
			return nil
		}
		key := a.DeviceID + "\x00" + a.RuleID
		if _, ok := strong[key]; ok {
			open[key] = true
			return nil
		}
		_, err := e.SetAlarmStatus(ctx, tenant, a.ID, "RECOVERED", "device-signals")
		return err
	})
	if err != nil {
		return err
	}
	for key, s := range strong {
		if open[key] {
			continue
		}
		now := e.Clock.Now().UnixMilli()
		name := SignalTypeNames[s.SignalType]
		content := name
		if s.Property != "" {
			content = s.Property + " " + name
		}
		a := model.Alarm{ID: idgen.Prefixed("alarm"), TenantID: tenant, RuleID: signalRuleID(s), DeviceID: s.DeviceID, DeviceName: e.alarmDeviceName(ctx, tenant, s.DeviceID), AlarmType: SignalAlarmType, AlarmLevel: "LOW", Status: "ACTIVE",
			Source: signalAlarmSource, DeviceType: s.ProductID, FirstTriggeredAt: now, LastTriggeredAt: now, TriggerCount: 1, Content: content, Details: map[string]any{"signal": s}}
		a.Location = e.alarmLocation(ctx, tenant, s.DeviceID, "")
		saved, created, err := e.Repo.UpsertAlarm(ctx, a)
		if err != nil {
			return err
		}
		if !created {
			continue
		}
		if err := e.syncDeviceBusinessStatus(ctx, tenant, s.ProductID, s.DeviceID); err != nil {
			return err
		}
		payload, _ := json.Marshal(saved)
		e.publishEvent(ctx, model.TopicAlarmRaised, saved.ID, saved.MQTTTopic("raised"), payload)
	}
	return nil
}

func medianOf(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}
