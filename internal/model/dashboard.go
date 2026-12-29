package model

// DashboardCount 仅包含聚合计数数据，不含设备凭据或告警载荷。
type DashboardCount struct {
	Kind  string `json:"kind"`
	Key   string `json:"key"`
	Name  string `json:"name,omitempty"`
	Count int    `json:"count"`
}
