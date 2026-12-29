package onboarding

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/protocolworker"
)

// newID 返回指定前缀加 12 位随机十六进制字符组成的标识。
func newID(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + hex.EncodeToString(b)
}

// DeviceSave 表示 SaveDevice 的执行结果。
type DeviceSave struct {
	Device  model.ManagedDevice
	Product model.Product
	// Created 为 true 表示该设备尚未登记；SaveDevice 仅做校验，由调用方走登记流程创建。
	Created bool
	// TimingChanged 为 true 表示已有设备的上报周期或离线容忍时长发生变化，须重算设备状态。
	TimingChanged bool
}

// SaveDevice 校验在设备台账中直接编辑的设备并保存已有设备变更。
// 凭据、平台连接与注册来源保留原值；子设备必须指向已登记的主设备并继承其连接；
// 直连设备只能选择所属模板的接入点。规则违规返回面向用户的 model.Invalid 或 model.Conflict。
func (s *Service) SaveDevice(ctx context.Context, v model.ManagedDevice) (DeviceSave, error) {
	if v.ID == "" {
		v.ID = newID("device_")
	}
	if v.Name == "" || v.ProductID == "" {
		return DeviceSave{}, model.Invalid("name and productId are required")
	}
	if err := model.ValidateDeviceTiming(v.ReportIntervalSec, v.OfflineToleranceSec); err != nil {
		return DeviceSave{}, model.Invalid(err.Error())
	}
	product, err := s.Repo.GetProduct(ctx, v.TenantID, v.ProductID)
	if errors.Is(err, model.ErrNotFound) {
		return DeviceSave{}, model.Invalid("product not found")
	}
	if err != nil {
		return DeviceSave{}, err
	}
	now := time.Now().UnixMilli()
	result := DeviceSave{Product: product}
	if old, err := s.Repo.GetManagedDevice(ctx, v.TenantID, v.ID); err == nil {
		result.TimingChanged = old.MaintenanceUntil != v.MaintenanceUntil || old.ReportIntervalSec != v.ReportIntervalSec || old.OfflineToleranceSec != v.OfflineToleranceSec
		if old.RegistrationSource == "PROTOCOL_CHILD_AUTO" {
			if v.ProductID != old.ProductID || v.GatewayID != old.GatewayID || v.DeviceRole != "CHILD" {
				return DeviceSave{}, model.Invalid("自动注册子设备的产品与主设备归属不可直接改写")
			}
		}
		if v.ProductID != old.ProductID {
			return DeviceSave{}, model.Conflict("已登记设备不能直接更换设备模板，请从目标模板重新接入")
		}
		v.AccessKey, v.SecretHash, v.SecretHint, v.CreatedAt = old.AccessKey, old.SecretHash, old.SecretHint, old.CreatedAt
		// 平台连接相关字段保留原值；接入点与子设备地址允许重选，但编辑时不会被置空。
		v.Connector, v.ChildType, v.OnboardingRequestHash = old.Connector, old.ChildType, old.OnboardingRequestHash
		if v.ConnectorProfileID == "" {
			v.ConnectorProfileID = old.ConnectorProfileID
		}
		if v.ChildAddress == "" {
			v.ChildAddress = old.ChildAddress
		}
		if v.RegistrationSource == "" {
			v.RegistrationSource = old.RegistrationSource
		}
		if old.AutoRegistered {
			v.AutoRegistered = true
		}
	} else if errors.Is(err, model.ErrNotFound) {
		result.Created = true
		v.CreatedAt = now
	} else {
		return DeviceSave{}, err
	}
	if v.Status == "" {
		v.Status = "ENABLED"
	}
	if v.DeviceRole == "" {
		if product.Category == "gateway" {
			v.DeviceRole = "GATEWAY"
		} else {
			v.DeviceRole = "DIRECT"
		}
	}
	if v.DeviceRole != "DIRECT" && v.DeviceRole != "GATEWAY" && v.DeviceRole != "CHILD" {
		return DeviceSave{}, model.Invalid("deviceRole must be DIRECT, GATEWAY or CHILD")
	}
	if v.RegistrationSource == "" {
		v.RegistrationSource = "MANUAL"
	}
	if v.Tags == nil {
		v.Tags = map[string]string{}
	}
	if v.DeviceRole == "CHILD" {
		if v.GatewayID == "" || v.GatewayID == v.ID {
			return DeviceSave{}, model.Invalid("a child device must reference a different gateway")
		}
		gateway, err := s.Repo.GetManagedDevice(ctx, v.TenantID, v.GatewayID)
		if errors.Is(err, model.ErrNotFound) {
			return DeviceSave{}, model.Invalid("gateway not found")
		}
		if err != nil {
			return DeviceSave{}, err
		}
		// 父设备本身必须已登记为主设备（gateway），仅凭模板分类不足以授予主设备身份。
		if !gateway.IsGateway() {
			return DeviceSave{}, model.Invalid("selected parent device is not a gateway")
		}
		// 子设备复用所属主设备的物理连接，调用方不能将其绑定到租户内其他无关监听。
		if requested := v.ConnectorProfileID; requested != "" && requested != gateway.ConnectorProfileID {
			return DeviceSave{}, model.Invalid("子设备只能继承所属主设备的连接")
		}
		v.ConnectorProfileID = gateway.ConnectorProfileID
	} else {
		v.GatewayID = ""
		if requested := v.ConnectorProfileID; requested != "" {
			profiles, err := s.Repo.ListDeviceAccessProfiles(ctx, v.TenantID)
			if err != nil {
				return DeviceSave{}, err
			}
			valid := false
			for _, candidate := range profiles {
				if candidate.ID == requested && candidate.ProductID == v.ProductID && (candidate.DeviceID == "" || candidate.DeviceID == v.ID) {
					valid = true
					break
				}
			}
			if !valid {
				return DeviceSave{}, model.Invalid("接入点不可用，请重新选择当前设备模板的接入点")
			}
		}
	}
	result.Device = v
	if result.Created {
		return result, nil
	}
	v.UpdatedAt = now
	if err := s.Repo.SaveManagedDevice(ctx, v); err != nil {
		return DeviceSave{}, err
	}
	result.Device = v
	return result, nil
}

// ProductSave 表示产品模板保存前的预处理结果。
type ProductSave struct {
	Previous *model.Product
	Product  model.Product
	Protocol model.ProtocolPackage
	Created  bool
	// TimingChanged 为 true 表示已有模板的上报周期或离线容忍时长发生变化，须重算旗下设备状态。
	TimingChanged bool
}

// PrepareProduct 在调用方联合提交产品模板与协议绑定前校验编辑内容。
func (s *Service) PrepareProduct(ctx context.Context, v model.Product, resolve func(context.Context, string, string) (model.ProtocolPackage, error)) (ProductSave, error) {
	v.PreparationStatus = ""
	v.Reusable = false
	if v.ID == "" {
		v.ID = newID("product_")
	}
	if v.Name == "" || v.ProtocolPackageID == "" {
		return ProductSave{}, model.Invalid("name and protocolPackageId are required")
	}
	if err := ValidateThingModel(v.ThingModel); err != nil {
		return ProductSave{}, model.Invalid(err.Error())
	}
	if err := model.ValidateDeviceTiming(v.ReportIntervalSec, v.OfflineToleranceSec); err != nil {
		return ProductSave{}, model.Invalid(err.Error())
	}
	if v.VerificationRules != nil {
		rules, err := NormalizeVerificationRules(*v.VerificationRules)
		if err != nil {
			return ProductSave{}, err
		}
		v.VerificationRules = &rules
	}
	now := time.Now().UnixMilli()
	result := ProductSave{}
	if old, err := s.Repo.GetProduct(ctx, v.TenantID, v.ID); err == nil {
		v.CreatedAt = old.CreatedAt
		result.TimingChanged = old.ReportIntervalSec != v.ReportIntervalSec || old.OfflineToleranceSec != v.OfflineToleranceSec
		if v.UpdatedAt != 0 && v.UpdatedAt != old.UpdatedAt {
			return ProductSave{}, model.ErrBindingChanged
		}
		result.Previous = &old
		if v.VerificationRules == nil {
			v.VerificationRules = old.VerificationRules
		}
	} else if errors.Is(err, model.ErrNotFound) {
		result.Created = true
	} else {
		return ProductSave{}, err
	}
	pkg, err := resolve(ctx, v.TenantID, v.ProtocolPackageID)
	if err != nil {
		// 编辑已有产品且未更换协议时（如仅调整启停状态、描述或离线周期），允许保留历史协议配置。
		if result.Previous == nil || result.Previous.ProtocolPackageID != v.ProtocolPackageID {
			return ProductSave{}, model.Invalid("协议不可用，请选择内置标准上报或已发布的协议版本")
		}
		if v.Transport == "" {
			v.Transport = result.Previous.Transport
		}
		if v.PayloadFormat == "" {
			v.PayloadFormat = result.Previous.PayloadFormat
		}
	} else {
		result.Protocol = pkg
		if v.Transport == "" {
			v.Transport = pkg.Transport
		}
		if v.PayloadFormat == "" {
			v.PayloadFormat = pkg.PayloadFormat
		}
	}
	if v.Status == "" {
		v.Status = "ENABLED"
	}
	if v.Listener != nil && v.Listener.Enabled {
		if v.Listener.Port < 1 || v.Listener.Port > 65535 {
			return ProductSave{}, model.Invalid("监听端口必须在 1 到 65535 之间")
		}
		if v.Listener.FrameMaxBytes < 0 || v.Listener.FrameMaxBytes > protocolworker.MaxFrameBytes {
			return ProductSave{}, model.Invalid("监听帧长度上限必须在 0 到 65536 字节之间")
		}
		if profile, ok := v.ListenerProfile(); ok {
			v.Listener.Network = profile.Network
			v.Listener.Host = profile.Host

		}
	}
	if v.CreatedAt == 0 {
		v.CreatedAt = now
	}
	v.UpdatedAt = now
	result.Product = v
	return result, nil
}
