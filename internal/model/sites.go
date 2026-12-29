package model

import "slices"

// 场所（Sites）描述设备的安装位置：消防重点单位（被管理机构或场所）、建筑、楼层（可附平面图），
// 以及将设备或其部件标注到楼层的点位。设备的归属单位取自其设备级点位（ComponentID 为空），
// 用户与角色设备范围中的按单位授权即基于该关联。

// SiteRecord 承载场所记录的标识与乐观并发控制字段。
type SiteRecord struct {
	ID        string `json:"id"`
	Version   int64  `json:"version"`
	CreatedAt int64  `json:"createdAt"`
	UpdatedAt int64  `json:"updatedAt"`
	UpdatedBy string `json:"updatedBy,omitempty"`
}

type SiteUnit struct {
	SiteRecord
	Name    string `json:"name"`
	Code    string `json:"code,omitempty"`
	Address string `json:"address,omitempty"`
	Contact string `json:"contact,omitempty"`
	Phone   string `json:"phone,omitempty"`
	Notes   string `json:"notes,omitempty"`
}

type SiteBuilding struct {
	SiteRecord
	UnitID      string `json:"unitId"`
	Name        string `json:"name"`
	Address     string `json:"address,omitempty"`
	AboveFloors int    `json:"aboveFloors,omitempty"`
	BelowFloors int    `json:"belowFloors,omitempty"`
	Notes       string `json:"notes,omitempty"`
}

// FloorPlan 表示楼层平面图，以租户、楼层及 SHA256 派生的对象键存于对象存储中。
type FloorPlan struct {
	ContentType string `json:"contentType"`
	SHA256      string `json:"sha256"`
	Size        int64  `json:"size"`
	Width       int    `json:"width"`
	Height      int    `json:"height"`
	UploadedAt  int64  `json:"uploadedAt"`
}

type SiteFloor struct {
	SiteRecord
	BuildingID string `json:"buildingId"`
	Name       string `json:"name"`
	// Level 用于楼层排序，负数表示地下室。
	Level int        `json:"level"`
	Plan  *FloorPlan `json:"plan,omitempty"`
}

// SitePoint 将设备或其单个部件标注到单位及可选的楼层平面图上。
// X 和 Y 为相对平面图宽高的比例坐标，替换同布局底图后标注点位仍可保持对齐。
type SitePoint struct {
	SiteRecord
	UnitID      string   `json:"unitId"`
	BuildingID  string   `json:"buildingId,omitempty"`
	FloorID     string   `json:"floorId,omitempty"`
	DeviceID    string   `json:"deviceId"`
	ComponentID string   `json:"componentId,omitempty"`
	Name        string   `json:"name,omitempty"`
	X           *float64 `json:"x,omitempty"`
	Y           *float64 `json:"y,omitempty"`
}

// SiteState 表示单个租户的全部场所数据，采用乐观并发控制持久化。
type SiteState struct {
	Revision  int64          `json:"revision"`
	Units     []SiteUnit     `json:"units"`
	Buildings []SiteBuilding `json:"buildings"`
	Floors    []SiteFloor    `json:"floors"`
	Points    []SitePoint    `json:"points"`
}

// Clone 复制各记录切片，使修改不会影响共享快照；记录仅整条替换，不原地修改。
func (s SiteState) Clone() SiteState {
	s.Units = slices.Clone(s.Units)
	s.Buildings = slices.Clone(s.Buildings)
	s.Floors = slices.Clone(s.Floors)
	s.Points = slices.Clone(s.Points)
	return s
}

// SiteChange 表示一条待写入或删除的场所记录变更；Value 为 nil 表示删除。
type SiteChange struct {
	Kind, ID string
	Value    any
}

// SiteChanges 计算 base 与 next 之间的差异记录；按值比较，未变更的记录自动跳过。
func SiteChanges(base, next SiteState) []SiteChange {
	var out []SiteChange
	out = diffSites(out, "unit", base.Units, next.Units, func(v SiteUnit) string { return v.ID })
	out = diffSites(out, "building", base.Buildings, next.Buildings, func(v SiteBuilding) string { return v.ID })
	out = diffSites(out, "floor", base.Floors, next.Floors, func(v SiteFloor) string { return v.ID })
	return diffSites(out, "point", base.Points, next.Points, func(v SitePoint) string { return v.ID })
}

func diffSites[T comparable](out []SiteChange, kind string, base, next []T, id func(T) string) []SiteChange {
	old := make(map[string]T, len(base))
	for _, v := range base {
		old[id(v)] = v
	}
	for _, v := range next {
		key := id(v)
		previous, exists := old[key]
		delete(old, key)
		if !exists || previous != v {
			out = append(out, SiteChange{Kind: kind, ID: key, Value: v})
		}
	}
	for key := range old {
		out = append(out, SiteChange{Kind: kind, ID: key})
	}
	return out
}

// AlarmLocation 是告警触发时复制到告警中的场所位置快照，避免后续场所调整改写历史告警位置。
type AlarmLocation struct {
	UnitID       string   `json:"unitId"`
	UnitName     string   `json:"unitName"`
	BuildingID   string   `json:"buildingId,omitempty"`
	BuildingName string   `json:"buildingName,omitempty"`
	FloorID      string   `json:"floorId,omitempty"`
	FloorName    string   `json:"floorName,omitempty"`
	PointID      string   `json:"pointId"`
	PointName    string   `json:"pointName,omitempty"`
	X            *float64 `json:"x,omitempty"`
	Y            *float64 `json:"y,omitempty"`
	// Current 标记该位置是在读取时按当前点位补查所得（告警触发时设备尚未标注点位）。
	Current bool `json:"current,omitempty"`
}
