package core

import (
	"context"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// EffectiveDeviceTiming 解析设备的上报间隔与离线容忍时长：
// 优先使用设备自身配置，其次使用产品模板配置，最后回退到默认值。
func EffectiveDeviceTiming(product *model.Product, device *model.ManagedDevice) (int64, int64) {
	interval, tolerance := int64(model.DefaultReportIntervalSec), int64(model.DefaultOfflineToleranceSec)
	if product != nil {
		if product.ReportIntervalSec > 0 {
			interval = product.ReportIntervalSec
		}
		if product.OfflineToleranceSec > 0 {
			tolerance = product.OfflineToleranceSec
		}
	}
	if device != nil {
		if device.ReportIntervalSec > 0 {
			interval = device.ReportIntervalSec
		}
		if device.OfflineToleranceSec > 0 {
			tolerance = device.OfflineToleranceSec
		}
	}
	return interval, tolerance
}

// deviceTiming 在初始化设备状态时读取其上报时序配置。
// 后续报文直接沿用状态中保存的配置；配置变更由 ApplyDeviceTiming 同步，
// 从而避免消息热路径重复查询设备注册表。
func (e *Engine) deviceTiming(ctx context.Context, tenant, productID, deviceID string) (int64, int64) {
	var product *model.Product
	if p, err := e.cachedProduct(ctx, tenant, productID); err == nil {
		product = &p
	}
	var device *model.ManagedDevice
	if d, err := e.Repo.GetManagedDevice(ctx, tenant, deviceID); err == nil {
		device = &d
	}
	return EffectiveDeviceTiming(product, device)
}

// deviceTimingPage 为 ApplyDeviceTiming 每次分页读取的设备数量。
const deviceTimingPage = 500

// ApplyDeviceTiming 将当前上报时序配置写入单个设备的既有状态，
// 或在 deviceID 为空时写入该产品模板下全部设备的既有状态。
// 离线检查时间随之更新，并返回实际发生变更的状态数量。
func (e *Engine) ApplyDeviceTiming(ctx context.Context, tenant, productID, deviceID string) (int, error) {
	e.ProtocolsChanged(tenant)
	var product *model.Product
	if p, err := e.Repo.GetProduct(ctx, tenant, productID); err == nil {
		product = &p
	}
	changed := 0
	apply := func(devices []model.ManagedDevice) error {
		for _, device := range devices {
			interval, tolerance := EffectiveDeviceTiming(product, &device)
			unlock := e.lockDeviceState(tenant, device.ID)
			before, after, written, err := e.mutateDeviceState(ctx, tenant, device.ID, func(state *model.DeviceState, found bool) (bool, error) {
				if found && state.OfflineRetryAt > 0 && state.OfflineRetryAt != device.MaintenanceUntil {
					state.OfflineRetryAt = max(int64(1), device.MaintenanceUntil)
					state.ReportIntervalSec, state.OfflineToleranceSec = interval, tolerance
					return true, nil
				}
				if !found || state.ReportIntervalSec == interval && state.OfflineToleranceSec == tolerance {
					return false, nil
				}
				state.ReportIntervalSec, state.OfflineToleranceSec = interval, tolerance
				return true, nil
			})
			unlock()
			if err != nil {
				return err
			}
			if written {
				changed++
				e.publishStateChange(ctx, before, after)
			}
		}
		return nil
	}
	if deviceID != "" {
		device, err := e.Repo.GetManagedDevice(ctx, tenant, deviceID)
		if err != nil {
			return 0, err
		}
		return changed, apply([]model.ManagedDevice{device})
	}
	for offset := 0; ; offset += deviceTimingPage {
		devices, _, err := e.Repo.ListManagedDevicesFiltered(ctx, ports.DeviceFilter{TenantID: tenant, RestrictProducts: true, ProductIDs: []string{productID}}, deviceTimingPage, offset)
		if err != nil {
			return changed, err
		}
		if err = apply(devices); err != nil {
			return changed, err
		}
		if len(devices) < deviceTimingPage {
			return changed, nil
		}
	}
}
