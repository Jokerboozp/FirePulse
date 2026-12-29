package model

import (
	"bytes"
	"encoding/json"
	"sort"
)

// ErrBindingChanged 表示产品模板的协议绑定在读取后已被其他操作修改。
var ErrBindingChanged error = Conflict("产品协议绑定已被其他操作修改，请刷新后重试")

// ProtocolSwitch 用于切换解析某产品模板数据的协议版本。
// Binding 是该版本的唯一数据源，模板的协议引用及兼容协议包记录会随其原子写入。
type ProtocolSwitch struct {
	Create          bool
	ExpectedProduct *Product
	Product         Product
	Package         ProtocolPackage
	Binding         ProductProtocolBinding
	// Expected 为切换前读取到的原绑定；nil 表示此前无绑定。
	Expected *ProductProtocolBinding
	// RequireUnused 防止首次直接绑定与设备接入并发竞争。
	RequireUnused bool
}

// SameTemplateSnapshot 仅比对配置快照，忽略瞬时监听器运行健康状态。
func SameTemplateSnapshot(current, expected Product, profiles, expectedProfiles []DeviceAccessProfile) bool {
	current.PreparationStatus = ""
	current.Reusable = false
	expected.PreparationStatus = ""
	expected.Reusable = false
	a, _ := json.Marshal(current)
	b, _ := json.Marshal(expected)
	if !bytes.Equal(a, b) {
		return false
	}
	normalize := func(input []DeviceAccessProfile) []DeviceAccessProfile {
		output := make([]DeviceAccessProfile, 0, len(input))
		for _, p := range input {
			if p.DeviceID == "" {
				p.RuntimeStatus = ""
				p.LastError = ""
				p.LastSuccessAt = 0
				p.LastErrorAt = 0
				output = append(output, p)
			}
		}
		sort.Slice(output, func(i, j int) bool { return output[i].ID < output[j].ID })
		return output
	}
	a, _ = json.Marshal(normalize(profiles))
	b, _ = json.Marshal(normalize(expectedProfiles))
	return bytes.Equal(a, b)
}
