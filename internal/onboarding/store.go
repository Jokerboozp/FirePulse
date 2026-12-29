package onboarding

import (
	"context"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// Store 定义接入服务所需的仓储能力子集：模板与接入记录、设备台账与凭据、
// 模板引用的协议与接入配置、原始与解析报文证据、验收命令下发，以及后台任务执行租约。
type Store interface {
	ports.ProductStore
	ports.OnboardingStore
	ports.DeviceRegistry
	ports.DeviceCredentials
	CreateDeviceCommand(context.Context, model.DeviceCommand) (model.DeviceCommand, bool, error)
	UpdateDeviceCommandDispatch(context.Context, string, string, string, string, int64) error
	GetProtocolPackage(context.Context, string, string) (model.ProtocolPackage, error)
	CreateProtocolRelease(context.Context, model.ProtocolRelease) error
	GetProtocolRelease(context.Context, string, string, string) (model.ProtocolRelease, error)
	GetProductProtocolBinding(context.Context, string, string) (model.ProductProtocolBinding, error)
	GetDeviceAccessProfile(context.Context, string, string) (model.DeviceAccessProfile, error)
	ListDeviceAccessProfiles(context.Context, string) ([]model.DeviceAccessProfile, error)
	GetStandardMessageByRaw(context.Context, string, string) (model.StandardMessage, error)
	GetStandardMessagesByRawIDs(context.Context, string, []string) (map[string]model.StandardMessage, error)
	ListRawIndexes(context.Context, ports.RawFilter) ([]model.RawArchiveIndex, error)
	AcquireExecutionLease(context.Context, string, string, string, string, time.Duration) (model.ExecutionLease, bool, error)
	ReleaseExecutionLease(context.Context, model.ExecutionLease) error
}
