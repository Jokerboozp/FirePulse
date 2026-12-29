package model

import (
	"encoding/json"
	"strings"
)

// UsesPlatformCredentials 区分需鉴权的 HTTP/MQTT 接入与协议直连。
// 设备显式指定的连接器优先于产品传输方式；两者均未指定时默认使用托管 HTTP API。
func (d ManagedDevice) UsesPlatformCredentials(product Product) bool {
	if d.IsChild() {
		return false
	}
	transport := d.Connector
	if transport == "" {
		transport = product.Transport
	}
	switch strings.ToUpper(transport) {
	case "TCP", "UDP", "TCP_UDP", "TCP_CHILD", "MODBUS_TCP", "MODBUS_RTU_TCP", "MODBUS_RTU":
		return false
	default:
		return true
	}
}

// Public 在协议设备的界面展示与接入导出中隐藏仓储内部的唯一密钥；该密钥并非协议鉴权密钥。
func (d ManagedDevice) Public(product Product) ManagedDevice {
	if !d.UsesPlatformCredentials(product) {
		d.AccessKey, d.SecretHash, d.SecretHint = "", "", ""
	}
	d.OnboardingRequestHash = ""
	return d
}

// systemTagKeys 是字段结构化前保存在 Tags 中的系统键，不可用作用户自定义标签。
var systemTagKeys = []string{"connector", "connectorProfileId", "childAddress", "childType", "onboardingRequestHash"}

// SystemTag 判断标签键是否为平台保留字段。
func SystemTag(key string) bool {
	for _, v := range systemTagKeys {
		if v == key {
			return true
		}
	}
	return false
}

// UnmarshalJSON 同时兼容字段结构化之前写入的报文（如未迁移记录、缓存和备份），并将旧系统键从 Tags 中移除。
func (d *ManagedDevice) UnmarshalJSON(data []byte) error {
	type plain ManagedDevice
	if err := json.Unmarshal(data, (*plain)(d)); err != nil {
		return err
	}
	d.NormalizeConnectionTags()
	return nil
}

// NormalizeConnectionTags 在请求包装了额外字段而无法直接触发 UnmarshalJSON 时，兼容还原历史标签表示。
func (d *ManagedDevice) NormalizeConnectionTags() {
	for key, field := range map[string]*string{"connector": &d.Connector, "connectorProfileId": &d.ConnectorProfileID, "childAddress": &d.ChildAddress, "childType": &d.ChildType, "onboardingRequestHash": &d.OnboardingRequestHash} {
		if value, ok := d.Tags[key]; ok {
			if *field == "" {
				*field = value
			}
			delete(d.Tags, key)
		}
	}
}

// IsChild 判断设备是否通过网关接入（角色为子设备或已挂载到网关）。
func (d ManagedDevice) IsChild() bool { return d.DeviceRole == "CHILD" || d.GatewayID != "" }

// IsGateway 判断设备是否为可挂载子设备的顶级网关。
func (d ManagedDevice) IsGateway() bool { return d.DeviceRole == "GATEWAY" && d.GatewayID == "" }
