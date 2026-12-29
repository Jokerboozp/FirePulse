package ports

import (
	"context"

	"iot-platform/internal/model"
)

// ProtocolStore 管理协议包、协议定义、发布版本、模板协议绑定及设备接入配置。
type ProtocolStore interface {
	SaveProtocolPackage(context.Context, model.ProtocolPackage) error
	GetProtocolPackage(context.Context, string, string) (model.ProtocolPackage, error)
	ListProtocolPackages(context.Context, string) ([]model.ProtocolPackage, error)

	SaveProtocolDefinition(context.Context, model.ProtocolDefinition) error
	GetProtocolDefinition(context.Context, string, string) (model.ProtocolDefinition, error)
	ListProtocolDefinitions(context.Context, string) ([]model.ProtocolDefinition, error)

	CreateProtocolRelease(context.Context, model.ProtocolRelease) error
	GetProtocolRelease(context.Context, string, string, string) (model.ProtocolRelease, error)
	ListProtocolReleases(context.Context, string, string) ([]model.ProtocolRelease, error)
	UpdateProtocolReleaseStatus(context.Context, string, string, string, string, int64) error

	SaveProductProtocolBinding(context.Context, model.ProductProtocolBinding) error
	GetProductProtocolBinding(context.Context, string, string) (model.ProductProtocolBinding, error)
	GetProductProtocolBindingsByIDs(context.Context, string, []string) (map[string]model.ProductProtocolBinding, error)
	SwitchProductProtocol(context.Context, model.ProtocolSwitch) error

	SaveDeviceAccessProfile(context.Context, model.DeviceAccessProfile, ...model.AccessProfileSaveOptions) error
	GetDeviceAccessProfile(context.Context, string, string) (model.DeviceAccessProfile, error)
	ListDeviceAccessProfiles(context.Context, string) ([]model.DeviceAccessProfile, error)
}
