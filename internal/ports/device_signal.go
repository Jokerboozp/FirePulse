package ports

import (
	"context"

	"iot-platform/internal/model"
)

// DeviceSignalStore 保存各租户设备的最新健康信号。
type DeviceSignalStore interface {
	// ReplaceDeviceSignals 原子替换指定租户的全部健康信号。
	ReplaceDeviceSignals(ctx context.Context, tenant string, signals []model.DeviceSignal) error
	// ListDeviceSignals 按信号强度从高到低返回；deviceIDs 为 nil 时查询整个租户。
	ListDeviceSignals(ctx context.Context, tenant string, deviceIDs []string, limit int) ([]model.DeviceSignal, error)
	// SignalTenants 返回存在设备状态的租户列表。
	SignalTenants(ctx context.Context) ([]string, error)
}

// DeviceTelemetryStats 在存储层（PostgreSQL 或内存）按设备聚合 [start, end] 内的数值属性与上报次数，
// 避免健康信号计算逐条扫描原始消息。
type DeviceTelemetryStats interface {
	DevicePropertyStats(ctx context.Context, tenant string, start, end int64, ranges []model.PropertyRange) ([]model.DevicePropertyStat, error)
	DeviceReportStats(ctx context.Context, tenant string, start, end int64) ([]model.DeviceReportStat, error)
}
