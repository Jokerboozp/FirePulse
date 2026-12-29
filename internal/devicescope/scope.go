// Package devicescope 将请求可读取与修改的资源限制在用户获授权的设备范围内。
// 范围通过请求上下文传递；Repository 包装器将其应用于所有设备、状态、告警及原始报文查询，
// 当上下文中不存在范围时直接透传，保证后台接入与运维任务仍可访问全租户数据。
package devicescope

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"iot-platform/internal/model"
	"iot-platform/internal/sites"
)

// UnitIndex 用于解析单位级授权：记录每个已布点设备所属的单位及各单位下的设备列表。
// 同一租户与站点版本共享一份索引，避免按用户重复拷贝单位授权数据。
type UnitIndex struct {
	unitOf  map[string]string
	devices map[string][]string
}

// NewUnitIndex 为租户站点中的设备布点构建单位索引。
func NewUnitIndex(state model.SiteState) *UnitIndex {
	index := &UnitIndex{unitOf: sites.DeviceUnits(state), devices: map[string][]string{}}
	for device, unit := range index.unitOf {
		index.devices[unit] = append(index.devices[unit], device)
	}
	for _, list := range index.devices {
		slices.Sort(list)
	}
	return index
}

// With 返回携带设备范围 v 的上下文。
func With(ctx context.Context, v Scope) context.Context { return context.WithValue(ctx, scopeKey{}, v) }

type scopeKey struct{}

// Scope 表示请求可访问的设备范围：全部设备、逐个授权的设备，以及位于获授权单位下的设备。
// 单位授权通过租户共享的站点索引动态解析，无需复制到每个用户的设备列表中。
type Scope struct {
	Tenant string
	All    bool
	IDs    map[string]bool
	Units  map[string]bool
	Sites  *UnitIndex
}

// Has 返回该范围是否覆盖设备 id。
func (v Scope) Has(id string) bool {
	if v.All || v.IDs[id] {
		return true
	}
	if len(v.Units) == 0 || v.Sites == nil {
		return false
	}
	unit, placed := v.Sites.unitOf[id]
	return placed && v.Units[unit]
}

// AllowedFloors 返回该范围可见的楼层 ID 集合：包含获授权单位下的所有楼层，
// 以及包含任意获授权设备的楼层。
func (v Scope) AllowedFloors(state model.SiteState) map[string]bool {
	bldgUnit := make(map[string]string, len(state.Buildings))
	for _, b := range state.Buildings {
		bldgUnit[b.ID] = b.UnitID
	}
	floors := map[string]bool{}
	for _, fl := range state.Floors {
		if u := bldgUnit[fl.BuildingID]; u != "" && v.Units[u] {
			floors[fl.ID] = true
		}
	}
	for _, pt := range state.Points {
		if pt.FloorID != "" && v.Has(pt.DeviceID) {
			floors[pt.FloorID] = true
		}
	}
	return floors
}

// DeviceIDs 返回已排序且去重的获授权设备 ID 列表（含获授权单位下的布点设备）；
// 覆盖全部设备的范围返回空切片。
func (v Scope) DeviceIDs() []string {
	ids := make([]string, 0, len(v.IDs))
	for id, allowed := range v.IDs {
		if allowed {
			ids = append(ids, id)
		}
	}
	if v.Sites != nil {
		for unit, allowed := range v.Units {
			if allowed {
				ids = append(ids, v.Sites.devices[unit]...)
			}
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// FromContext 返回请求上下文中携带的设备范围（若存在）。
func FromContext(ctx context.Context) (Scope, bool) {
	v, ok := ctx.Value(scopeKey{}).(Scope)
	return v, ok
}

// Allowed 返回 ctx 是否有权访问租户 tenant 下的设备 id；无范围约束时允许所有设备。
func Allowed(ctx context.Context, tenant, id string) bool {
	v, ok := FromContext(ctx)
	return !ok || (tenant == v.Tenant && v.Has(id))
}

// Limited 返回 ctx 是否携带未覆盖全部设备的受限范围。
func Limited(ctx context.Context) bool { v, ok := FromContext(ctx); return ok && !v.All }

// ErrDenied 将范围外设备对外表现为不存在，避免信息泄露。
var ErrDenied = errors.New("设备不存在或无访问权限")

// Audience 标识收集跨设备证据时所使用的有效设备授权集合。
// 空字符串表示全租户级结果（含历史记录）。
func Audience(ctx context.Context) string {
	scope, ok := FromContext(ctx)
	if !ok || scope.All {
		return ""
	}
	data, _ := json.Marshal(scope.DeviceIDs())
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}
func CanViewEvidence(ctx context.Context, audience string) bool {
	return !Limited(ctx) || audience == Audience(ctx)
}
