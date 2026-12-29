package ports

import (
	"context"

	"iot-platform/internal/model"
)

// DeviceStore 管理设备台账、凭据、命令及协议自动注册；仅需部分能力的调用方应依赖下方更窄的子接口。
type DeviceStore interface {
	DeviceRegistry
	DeviceChildren
	DeviceCredentials
	DeviceCommands
	RegisterProtocolDevice(context.Context, model.DeviceAccessProfile, string, string) (model.ManagedDevice, bool, error)
	RegisterProtocolChild(context.Context, model.DeviceAccessProfile, string, model.ChildIdentity) (model.ManagedDevice, bool, error)
}

// DeviceRegistry 负责设备台账的读写查询。
type DeviceRegistry interface {
	SaveManagedDevice(context.Context, model.ManagedDevice) error
	GetManagedDevice(context.Context, string, string) (model.ManagedDevice, error)
	GetManagedDeviceByAccessKey(context.Context, string) (model.ManagedDevice, error)
	ListManagedDevices(context.Context, string) ([]model.ManagedDevice, error)
	// ListManagedDevicesFiltered 先过滤再分页，并返回过滤后的总数。
	ListManagedDevicesFiltered(context.Context, DeviceFilter, int, int) ([]model.ManagedDevice, int, error)
}

// DeviceChildren 负责查询与统计网关下的子设备。
type DeviceChildren interface {
	ListManagedDeviceChildren(context.Context, string, string, int, int) ([]model.ManagedDevice, int, error)
	// ListManagedDeviceChildrenForDevices 在授权设备列表 deviceIDs 范围内分页查询父设备的子设备；空列表不匹配任何设备。
	ListManagedDeviceChildrenForDevices(ctx context.Context, tenant, parent string, deviceIDs []string, limit, offset int) ([]model.ManagedDevice, int, error)
	CountManagedDeviceChildren(context.Context, string, []string) (map[string]int, error)
	// 子设备范围参数为 nil 表示不限范围，非 nil 空切片表示无权限匹配任何子设备。
	CountManagedDeviceChildrenForDevices(context.Context, string, []string, []string) (map[string]int, error)
}

// DeviceCredentials 负责轮换设备凭据并跟踪旧凭据在消息代理侧的吊销进度。
type DeviceCredentials interface {
	ChangeDeviceCredential(context.Context, string, string, string, string, int64) (model.ManagedDevice, model.CredentialRevocation, error)
	ListCredentialRevocations(context.Context, string, string, bool) ([]model.CredentialRevocation, error)
	UpdateCredentialRevocation(context.Context, model.CredentialRevocation) error
}

// DeviceCommands 管理下发给设备的命令及其执行结果。
type DeviceCommands interface {
	GetDeviceCommand(context.Context, string, string) (model.DeviceCommand, error)
	CreateDeviceCommand(context.Context, model.DeviceCommand) (model.DeviceCommand, bool, error)
	UpdateDeviceCommandDispatch(context.Context, string, string, string, string, int64) error
	CompleteDeviceCommand(context.Context, string, string, string, map[string]any, int64) error
	ListDeviceCommands(context.Context, string, string, int, int) ([]model.DeviceCommand, int, error)
}
