package model

import "strings"

// DeviceOverview 统计单个租户下已登记设备及其最新状态，空值统一归入 "UNKNOWN"。
type DeviceOverview struct {
	Total                  int            `json:"total"`
	ByStatus               map[string]int `json:"byStatus"`
	ByRole                 map[string]int `json:"byRole"`
	AutoRegistered         int            `json:"autoRegistered"`
	Reported               int            `json:"reported"`
	DiscoveredUnregistered int            `json:"discoveredUnregistered"`
	ConnectionStatus       map[string]int `json:"connectionStatus"`
	DataStatus             map[string]int `json:"dataStatus"`
	BusinessStatus         map[string]int `json:"businessStatus"`
	LatestSeenAt           int64          `json:"latestSeenAt"`
}

// AlarmOverview 统计符合筛选条件的告警；Recent 统计在指定时间及之后触发的告警数。
type AlarmOverview struct {
	Total          int            `json:"total"`
	Active         int            `json:"active"`
	HighRiskActive int            `json:"highRiskActive"`
	Recent         int            `json:"recent"`
	ByStatus       map[string]int `json:"byStatus"`
	ByLevel        map[string]int `json:"byLevel"`
	BySource       map[string]int `json:"bySource"`
}

// HighRiskAlarmLevels 定义计入高风险统计的告警等级列表。
var HighRiskAlarmLevels = []string{"HIGH", "CRITICAL", "EMERGENCY"}

// OverviewKey 规范化聚合统计的键值。
func OverviewKey(value string) string {
	if value = strings.TrimSpace(value); value == "" {
		return "UNKNOWN"
	}
	return value
}

func NewDeviceOverview() DeviceOverview {
	return DeviceOverview{ByStatus: map[string]int{}, ByRole: map[string]int{}, ConnectionStatus: map[string]int{}, DataStatus: map[string]int{}, BusinessStatus: map[string]int{}}
}

func NewAlarmOverview() AlarmOverview {
	return AlarmOverview{ByStatus: map[string]int{}, ByLevel: map[string]int{}, BySource: map[string]int{}}
}

// AddAlarm 将单条告警累加进总览统计；支持数据库聚合的存储实现返回一致结果。
func (o *AlarmOverview) AddAlarm(a Alarm, since int64) {
	o.Total++
	o.ByStatus[OverviewKey(a.Status)]++
	o.ByLevel[OverviewKey(a.AlarmLevel)]++
	o.BySource[OverviewKey(a.Source)]++
	if a.Status == "ACTIVE" {
		o.Active++
		for _, level := range HighRiskAlarmLevels {
			if a.AlarmLevel == level {
				o.HighRiskActive++
			}
		}
	}
	if a.LastTriggeredAt >= since {
		o.Recent++
	}
}
