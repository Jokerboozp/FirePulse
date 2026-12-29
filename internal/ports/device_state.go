package ports

import (
	"context"

	"iot-platform/internal/model"
)

// DeviceStateStore 保存设备运行期状态及其变更事件。
type DeviceStateStore interface {
	ListDeviceStateEvents(context.Context, string, string, int, int) ([]model.DeviceStateEvent, int, error)
	UpsertDeviceState(context.Context, model.DeviceState) error
	GetDeviceState(context.Context, string, string) (model.DeviceState, error)
	// GetDeviceStateFresh 绕过缓存直接读取持久化记录及其 Version。
	GetDeviceStateFresh(context.Context, string, string) (model.DeviceState, error)
	// UpsertDeviceStateIf 仅在存储版本号等于 v.Version 时写入（0 表示不存在时插入），并返回是否写入成功。
	UpsertDeviceStateIf(context.Context, model.DeviceState) (bool, error)
	GetDeviceStatesByIDs(context.Context, string, []string) (map[string]model.DeviceState, error)
	// ListOfflineDue 返回所有租户中已设置 OfflineCheckAt 且早于 now 的至多 limit 条设备状态。
	ListOfflineDue(ctx context.Context, now int64, limit int) ([]model.DeviceState, error)
	ListDeviceStates(context.Context, string) ([]model.DeviceState, error)
	ListDeviceStatesPage(context.Context, string, int, int) ([]model.DeviceState, int, error)
	ListDeviceStatesForDevicesPage(context.Context, string, []string, int, int) ([]model.DeviceState, int, error)
	ListUnregisteredDeviceStatesPage(context.Context, string, int, int) ([]model.DeviceState, int, error)
	CountDeviceStates(context.Context, string, bool) (int, int, error)
	SaveDeviceStateEvent(context.Context, model.DeviceState) error
	// LoadDeviceStateWithAlarms 在单次往返中读取设备状态（不存在返回 model.ErrNotFound）及其是否存在未关闭告警。
	LoadDeviceStateWithAlarms(context.Context, string, string) (model.DeviceState, bool, error)
}
