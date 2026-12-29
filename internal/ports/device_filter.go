package ports

import (
	"strings"

	"iot-platform/internal/model"
)

// DeviceFilter 在服务端筛选托管设备列表，空字段不施加过滤约束。
type DeviceFilter struct {
	TenantID string
	// Role 匹配存储的 DIRECT、GATEWAY 或 CHILD 角色；空角色视为 DIRECT。
	Role string
	// RestrictProducts 将结果限定在 ProductIDs 范围内；此时空列表不匹配任何设备。
	RestrictProducts bool
	ProductIDs       []string
	// RestrictDevices 将结果限定在 DeviceIDs（用户设备授权范围）内；此时空列表不匹配任何设备。
	RestrictDevices bool
	DeviceIDs       []string
	// Query 按设备 ID 或名称做大小写不敏感匹配。
	Query string
	// Status 匹配设备启用状态；Runtime 匹配业务运行状态，无状态记录的设备视为 NEVER_SEEN。
	Status  string
	Runtime string
	// Tag 支持按 "key=value" 精确匹配，或匹配任意等于 Tag 的标签键或标签值。
	Tag string
}

func (f DeviceFilter) EffectiveRole(d model.ManagedDevice) string {
	if d.DeviceRole == "" {
		return "DIRECT"
	}
	return d.DeviceRole
}

// Matches 按与 SQL 查询一致的规则在内存中匹配设备。
func (f DeviceFilter) Matches(d model.ManagedDevice, state *model.DeviceState) bool {
	if f.TenantID != "" && d.TenantID != f.TenantID {
		return false
	}
	if f.Role != "" && f.EffectiveRole(d) != f.Role {
		return false
	}
	if f.RestrictProducts {
		found := false
		for _, id := range f.ProductIDs {
			if id == d.ProductID {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if f.RestrictDevices {
		found := false
		for _, id := range f.DeviceIDs {
			if id == d.ID {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if q := strings.ToLower(strings.TrimSpace(f.Query)); q != "" && !strings.Contains(strings.ToLower(d.ID), q) && !strings.Contains(strings.ToLower(d.Name), q) {
		return false
	}
	if f.Status != "" && d.Status != f.Status {
		return false
	}
	if f.Runtime != "" {
		business := "NEVER_SEEN"
		if state != nil && state.BusinessStatus != "" {
			business = state.BusinessStatus
		}
		if business != f.Runtime {
			return false
		}
	}
	if tag := strings.TrimSpace(f.Tag); tag != "" {
		if k, v, hasEq := strings.Cut(tag, "="); hasEq {
			got, ok := d.Tags[k]
			if !ok || got != v {
				return false
			}
		} else {
			matched := false
			if _, ok := d.Tags[tag]; ok {
				matched = true
			} else {
				for _, tv := range d.Tags {
					if tv == tag {
						matched = true
						break
					}
				}
			}
			if !matched {
				return false
			}
		}
	}
	return true
}
