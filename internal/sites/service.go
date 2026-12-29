// Package sites 管理设备安装位置层级：单位、建筑、含平面图的楼层，以及设备与部件点位。
package sites

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

var (
	ErrValidation = errors.New("单位建筑数据无效")
	ErrNotFound   = errors.New("单位建筑记录不存在")
	ErrConflict   = errors.New("单位建筑数据冲突")
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrValidation, fmt.Sprintf(format, args...))
}
func missing(label string) error { return fmt.Errorf("%w: %s不存在", ErrNotFound, label) }
func conflict(message string) error {
	return fmt.Errorf("%w: %s", ErrConflict, message)
}

// Service 基于租户完整的单位建筑状态快照校验并应用每次变更。
type Service struct {
	store  ports.SiteStore
	now    func() time.Time
	mu     sync.Mutex
	cache  map[string]model.SiteState
	points map[string]pointIndex
}

// pointIndex 按设备索引快照中的点位下标，避免告警定位时扫描租户全量点位。
type pointIndex struct {
	revision int64
	byDevice map[string][]int
}

func New(store ports.SiteStore) *Service {
	return &Service{store: store, now: time.Now, cache: map[string]model.SiteState{}, points: map[string]pointIndex{}}
}

// Snapshot 返回租户的只读单位建筑状态快照（调用方不得修改）；版本号未变时直接复用缓存。
func (s *Service) Snapshot(ctx context.Context, tenant string) (model.SiteState, error) {
	revision, err := s.store.SiteRevision(ctx, tenant)
	if err != nil {
		return model.SiteState{}, err
	}
	s.mu.Lock()
	cached, ok := s.cache[tenant]
	s.mu.Unlock()
	if ok && cached.Revision == revision {
		return cached, nil
	}
	state, err := s.store.LoadSiteState(ctx, tenant)
	if err != nil {
		return state, err
	}
	s.remember(tenant, state)
	return state, nil
}

// maxCachedTenants 限制快照缓存容纳的租户数量上限。
const maxCachedTenants = 4096

// remember 缓存租户快照（若已有更新版本则不覆盖）。
func (s *Service) remember(tenant string, state model.SiteState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	previous, exists := s.cache[tenant]
	if !exists && state.Revision == 0 {
		// 尚未保存任何数据的租户无需缓存，避免未认证请求中的随机租户名占满缓存。
		return
	}
	if !exists && len(s.cache) >= maxCachedTenants {
		for evict := range s.cache {
			delete(s.cache, evict)
			delete(s.points, evict)
			break
		}
	}
	if !exists || previous.Revision <= state.Revision {
		s.cache[tenant] = state
	}
}

// Revision 返回租户当前单位建筑数据的版本号。
func (s *Service) Revision(ctx context.Context, tenant string) (int64, error) {
	return s.store.SiteRevision(ctx, tenant)
}

// apply 在发生并发提交冲突时重新加载快照并重试变更。
func (s *Service) apply(ctx context.Context, tenant string, change func(*model.SiteState, int64) (any, error)) (any, error) {
	if strings.TrimSpace(tenant) == "" {
		return nil, invalid("租户不能为空")
	}
	for attempt := 0; attempt < 8; attempt++ {
		// 变更在缓存快照的副本上执行，仓储层仅写入与基线快照存在差异的记录。
		base, err := s.Snapshot(ctx, tenant)
		if err != nil {
			return nil, err
		}
		next := base.Clone()
		result, err := change(&next, s.now().UnixMilli())
		if err != nil {
			return nil, err
		}
		saved, err := s.store.SaveSiteState(ctx, tenant, base, next)
		if err != nil {
			return nil, err
		}
		if saved {
			next.Revision = base.Revision + 1
			s.remember(tenant, next)
			return result, nil
		}
	}
	return nil, conflict("数据正在被其他操作更新，请刷新重试")
}

func text(value *string, label string, required bool, max int) error {
	*value = strings.TrimSpace(*value)
	if required && *value == "" {
		return invalid("%s不能为空", label)
	}
	if utf8.RuneCountInString(*value) > max {
		return invalid("%s不能超过 %d 个字符", label, max)
	}
	return nil
}

func texts(checks ...func() error) error {
	for _, check := range checks {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

// stamp 为待保存记录填充元信息：新建时生成 ID 与初始版本，编辑时校验并递增版本号。
func stamp(in *model.SiteRecord, old *model.SiteRecord, actor string, now int64) error {
	if old == nil {
		*in = model.SiteRecord{ID: idgen.NewString(), Version: 1, CreatedAt: now, UpdatedAt: now, UpdatedBy: actor}
		return nil
	}
	if in.Version != old.Version {
		return conflict("记录已更新，请刷新后重试")
	}
	*in = *old
	in.Version++
	in.UpdatedAt, in.UpdatedBy = now, actor
	return nil
}

func find[T any](items []T, id string, record func(*T) *model.SiteRecord) int {
	for i := range items {
		if record(&items[i]).ID == id {
			return i
		}
	}
	return -1
}

func unitRecord(v *model.SiteUnit) *model.SiteRecord         { return &v.SiteRecord }
func buildingRecord(v *model.SiteBuilding) *model.SiteRecord { return &v.SiteRecord }
func floorRecord(v *model.SiteFloor) *model.SiteRecord       { return &v.SiteRecord }
func pointRecord(v *model.SitePoint) *model.SiteRecord       { return &v.SiteRecord }

func findExisting[T any](items []T, id, label string, record func(*T) *model.SiteRecord) (int, error) {
	if id == "" {
		return -1, nil
	}
	index := find(items, id, record)
	if index < 0 {
		return -1, missing(label)
	}
	return index, nil
}

func upsertStamped[T any](items *[]T, index int, item *T, record func(*T) *model.SiteRecord, actor string, now int64) error {
	var old *model.SiteRecord
	if index >= 0 {
		old = record(&(*items)[index])
	}
	if err := stamp(record(item), old, actor, now); err != nil {
		return err
	}
	if index >= 0 {
		(*items)[index] = *item
	} else {
		*items = append(*items, *item)
	}
	return nil
}

func findVersioned[T any](items []T, id string, version int64, label string, record func(*T) *model.SiteRecord) (int, error) {
	index := find(items, id, record)
	if index < 0 {
		return -1, missing(label)
	}
	if err := requireVersion(*record(&items[index]), version); err != nil {
		return -1, err
	}
	return index, nil
}

// SaveUnit 在 in.ID 为空时新建单位，否则更新已有单位。
func (s *Service) SaveUnit(ctx context.Context, tenant, actor string, in model.SiteUnit) (model.SiteUnit, error) {
	if err := texts(func() error { return text(&in.Name, "单位名称", true, 100) }, func() error { return text(&in.Code, "单位编码", false, 64) },
		func() error { return text(&in.Address, "地址", false, 200) }, func() error { return text(&in.Contact, "联系人", false, 50) },
		func() error { return text(&in.Phone, "联系电话", false, 32) }, func() error { return text(&in.Notes, "备注", false, 500) }); err != nil {
		return in, err
	}
	result, err := s.apply(ctx, tenant, func(state *model.SiteState, now int64) (any, error) {
		v := in
		index, err := findExisting(state.Units, v.ID, "单位", unitRecord)
		if err != nil {
			return nil, err
		}
		for _, other := range state.Units {
			if other.ID != v.ID && (other.Name == v.Name || (v.Code != "" && other.Code == v.Code)) {
				return nil, conflict("单位名称或编码已存在")
			}
		}
		if err := upsertStamped(&state.Units, index, &v, unitRecord, actor, now); err != nil {
			return nil, err
		}
		return v, nil
	})
	if err != nil {
		return in, err
	}
	return result.(model.SiteUnit), nil
}

func requireVersion(record model.SiteRecord, version int64) error {
	if record.Version != version {
		return conflict("记录已更新，请刷新后重试")
	}
	return nil
}

// DeleteUnit 删除名下无建筑且无设备点位的单位。
func (s *Service) DeleteUnit(ctx context.Context, tenant, id string, version int64) error {
	_, err := s.apply(ctx, tenant, func(state *model.SiteState, _ int64) (any, error) {
		index, err := findVersioned(state.Units, id, version, "单位", unitRecord)
		if err != nil {
			return nil, err
		}
		for _, b := range state.Buildings {
			if b.UnitID == id {
				return nil, conflict("请先删除该单位下的建筑")
			}
		}
		for _, p := range state.Points {
			if p.UnitID == id {
				return nil, conflict("请先删除该单位下的设备点位")
			}
		}
		state.Units = slices.Delete(state.Units, index, index+1)
		return nil, nil
	})
	return err
}

func (s *Service) SaveBuilding(ctx context.Context, tenant, actor string, in model.SiteBuilding) (model.SiteBuilding, error) {
	if err := texts(func() error { return text(&in.Name, "建筑名称", true, 100) }, func() error { return text(&in.Address, "地址", false, 200) },
		func() error { return text(&in.Notes, "备注", false, 500) }); err != nil {
		return in, err
	}
	if in.AboveFloors < 0 || in.AboveFloors > 300 || in.BelowFloors < 0 || in.BelowFloors > 20 {
		return in, invalid("地上层数为 0 至 300，地下层数为 0 至 20")
	}
	result, err := s.apply(ctx, tenant, func(state *model.SiteState, now int64) (any, error) {
		v := in
		if find(state.Units, v.UnitID, unitRecord) < 0 {
			return nil, missing("所属单位")
		}
		index, err := findExisting(state.Buildings, v.ID, "建筑", buildingRecord)
		if err != nil {
			return nil, err
		}
		if index >= 0 && state.Buildings[index].UnitID != v.UnitID && hasBuildingPoints(state, v.ID) {
			return nil, conflict("建筑下已有设备点位，不能改到其他单位")
		}
		for _, other := range state.Buildings {
			if other.ID != v.ID && other.UnitID == v.UnitID && other.Name == v.Name {
				return nil, conflict("同一单位下建筑名称重复")
			}
		}
		if err := upsertStamped(&state.Buildings, index, &v, buildingRecord, actor, now); err != nil {
			return nil, err
		}
		return v, nil
	})
	if err != nil {
		return in, err
	}
	return result.(model.SiteBuilding), nil
}

func hasBuildingPoints(state *model.SiteState, id string) bool {
	for _, p := range state.Points {
		if p.BuildingID == id {
			return true
		}
	}
	return false
}

func (s *Service) DeleteBuilding(ctx context.Context, tenant, id string, version int64) error {
	_, err := s.apply(ctx, tenant, func(state *model.SiteState, _ int64) (any, error) {
		index, err := findVersioned(state.Buildings, id, version, "建筑", buildingRecord)
		if err != nil {
			return nil, err
		}
		for _, f := range state.Floors {
			if f.BuildingID == id {
				return nil, conflict("请先删除该建筑下的楼层")
			}
		}
		if hasBuildingPoints(state, id) {
			return nil, conflict("请先删除该建筑下的设备点位")
		}
		state.Buildings = slices.Delete(state.Buildings, index, index+1)
		return nil, nil
	})
	return err
}

// SaveFloor 编辑楼层名称与序号；平面图通过独立接口设置。
func (s *Service) SaveFloor(ctx context.Context, tenant, actor string, in model.SiteFloor) (model.SiteFloor, error) {
	if err := text(&in.Name, "楼层名称", true, 50); err != nil {
		return in, err
	}
	if in.Level < -20 || in.Level > 300 {
		return in, invalid("楼层序号为 -20 至 300")
	}
	result, err := s.apply(ctx, tenant, func(state *model.SiteState, now int64) (any, error) {
		v := in
		if find(state.Buildings, v.BuildingID, buildingRecord) < 0 {
			return nil, missing("所属建筑")
		}
		index, err := findExisting(state.Floors, v.ID, "楼层", floorRecord)
		if err != nil {
			return nil, err
		}
		if index >= 0 {
			if state.Floors[index].BuildingID != v.BuildingID {
				return nil, invalid("楼层不能改到其他建筑")
			}
			v.Plan = state.Floors[index].Plan
		} else {
			v.Plan = nil
		}
		for _, other := range state.Floors {
			if other.ID != v.ID && other.BuildingID == v.BuildingID && other.Name == v.Name {
				return nil, conflict("同一建筑下楼层名称重复")
			}
		}
		if err := upsertStamped(&state.Floors, index, &v, floorRecord, actor, now); err != nil {
			return nil, err
		}
		return v, nil
	})
	if err != nil {
		return in, err
	}
	return result.(model.SiteFloor), nil
}

// SetFloorPlan 记录上传的楼层平面图，并返回更新后的楼层及被替换的旧平面图（如有）。
func (s *Service) SetFloorPlan(ctx context.Context, tenant, actor, id string, version int64, plan model.FloorPlan) (model.SiteFloor, *model.FloorPlan, error) {
	var previous *model.FloorPlan
	result, err := s.apply(ctx, tenant, func(state *model.SiteState, now int64) (any, error) {
		index, err := findVersioned(state.Floors, id, version, "楼层", floorRecord)
		if err != nil {
			return nil, err
		}
		v := state.Floors[index]
		previous = v.Plan
		plan.UploadedAt = now
		v.Plan = &plan
		v.Version++
		v.UpdatedAt, v.UpdatedBy = now, actor
		state.Floors[index] = v
		return v, nil
	})
	if err != nil {
		return model.SiteFloor{}, nil, err
	}
	return result.(model.SiteFloor), previous, nil
}

// DeleteFloor 删除无设备点位的楼层，并返回其原有平面图以便调用方清理图片文件。
func (s *Service) DeleteFloor(ctx context.Context, tenant, id string, version int64) (*model.FloorPlan, error) {
	var plan *model.FloorPlan
	_, err := s.apply(ctx, tenant, func(state *model.SiteState, _ int64) (any, error) {
		index, err := findVersioned(state.Floors, id, version, "楼层", floorRecord)
		if err != nil {
			return nil, err
		}
		for _, p := range state.Points {
			if p.FloorID == id {
				return nil, conflict("请先删除该楼层上的设备点位")
			}
		}
		plan = state.Floors[index].Plan
		state.Floors = slices.Delete(state.Floors, index, index+1)
		return nil, nil
	})
	return plan, err
}

func validFraction(v *float64) bool {
	return v != nil && !math.IsNaN(*v) && *v >= 0 && *v <= 1
}

// placePoint 根据楼层或建筑补齐所属建筑与单位，并校验平面图坐标。
func placePoint(state *model.SiteState, v *model.SitePoint) error {
	if v.FloorID != "" {
		index := find(state.Floors, v.FloorID, floorRecord)
		if index < 0 {
			return missing("楼层")
		}
		floor := state.Floors[index]
		if v.BuildingID != "" && v.BuildingID != floor.BuildingID {
			return invalid("楼层不属于所选建筑")
		}
		v.BuildingID = floor.BuildingID
	}
	if v.BuildingID != "" {
		index := find(state.Buildings, v.BuildingID, buildingRecord)
		if index < 0 {
			return missing("建筑")
		}
		if v.UnitID != "" && v.UnitID != state.Buildings[index].UnitID {
			return invalid("建筑不属于所选单位")
		}
		v.UnitID = state.Buildings[index].UnitID
	}
	if find(state.Units, v.UnitID, unitRecord) < 0 {
		return missing("所属单位")
	}
	if (v.X == nil) != (v.Y == nil) {
		return invalid("平面图坐标需要同时提供横向和纵向位置")
	}
	if v.X != nil {
		if !validFraction(v.X) || !validFraction(v.Y) {
			return invalid("平面图坐标须在 0 至 1 之间")
		}
		floor := find(state.Floors, v.FloorID, floorRecord)
		if floor < 0 || state.Floors[floor].Plan == nil {
			return invalid("请先为楼层上传平面图再标注位置")
		}
	}
	return nil
}

func (s *Service) SavePoint(ctx context.Context, tenant, actor string, in model.SitePoint) (model.SitePoint, error) {
	if err := texts(func() error { return text(&in.DeviceID, "设备编号", true, 128) }, func() error { return text(&in.ComponentID, "部件编号", false, 128) },
		func() error { return text(&in.Name, "点位名称", false, 100) }); err != nil {
		return in, err
	}
	result, err := s.apply(ctx, tenant, func(state *model.SiteState, now int64) (any, error) {
		v := in
		if err := placePoint(state, &v); err != nil {
			return nil, err
		}
		index, err := findExisting(state.Points, v.ID, "点位", pointRecord)
		if err != nil {
			return nil, err
		}
		for _, other := range state.Points {
			if other.ID != v.ID && other.DeviceID == v.DeviceID && other.ComponentID == v.ComponentID {
				return nil, conflict("该设备或部件已有点位")
			}
		}
		if err := upsertStamped(&state.Points, index, &v, pointRecord, actor, now); err != nil {
			return nil, err
		}
		return v, nil
	})
	if err != nil {
		return in, err
	}
	return result.(model.SitePoint), nil
}

func (s *Service) DeletePoint(ctx context.Context, tenant, id string, version int64) (model.SitePoint, error) {
	var removed model.SitePoint
	_, err := s.apply(ctx, tenant, func(state *model.SiteState, _ int64) (any, error) {
		index, err := findVersioned(state.Points, id, version, "点位", pointRecord)
		if err != nil {
			return nil, err
		}
		removed = state.Points[index]
		state.Points = slices.Delete(state.Points, index, index+1)
		return nil, nil
	})
	return removed, err
}

// DeviceUnits 返回已布点设备到所属单位的映射；设备级点位优先于部件点位，
// 仅通过部件布点的设备（如消防主机控制器）则继承部件所属单位。
func DeviceUnits(state model.SiteState) map[string]string {
	out := make(map[string]string, len(state.Points))
	for _, p := range state.Points {
		if p.ComponentID == "" {
			out[p.DeviceID] = p.UnitID
		} else if _, exists := out[p.DeviceID]; !exists {
			out[p.DeviceID] = p.UnitID
		}
	}
	return out
}

// Locate 返回指定部件的位置，未单独布点时回退到所属设备的位置。
func Locate(state model.SiteState, deviceID, componentID string) *model.AlarmLocation {
	var candidates []int
	for i := range state.Points {
		if state.Points[i].DeviceID == deviceID {
			candidates = append(candidates, i)
		}
	}
	return locate(state, candidates, componentID)
}

// locate 从设备的点位候选下标（按 state.Points 升序）中优先匹配部件点位，否则回退到设备级点位。
func locate(state model.SiteState, candidates []int, componentID string) *model.AlarmLocation {
	var point *model.SitePoint
	for _, i := range candidates {
		p := &state.Points[i]
		if p.ComponentID == componentID {
			point = p
			break
		}
		if p.ComponentID == "" && point == nil {
			point = p
		}
	}
	if point == nil {
		return nil
	}
	location := &model.AlarmLocation{UnitID: point.UnitID, BuildingID: point.BuildingID, FloorID: point.FloorID, PointID: point.ID, PointName: point.Name}
	if point.FloorID != "" && point.X != nil && point.Y != nil {
		x, y := *point.X, *point.Y
		location.X, location.Y = &x, &y
	}
	if i := find(state.Units, point.UnitID, unitRecord); i >= 0 {
		location.UnitName = state.Units[i].Name
	}
	if i := find(state.Buildings, point.BuildingID, buildingRecord); i >= 0 {
		location.BuildingName = state.Buildings[i].Name
	}
	if i := find(state.Floors, point.FloorID, floorRecord); i >= 0 {
		location.FloorName = state.Floors[i].Name
	}
	return location
}

// AlarmLocation 解析设备或部件的安装位置；存储异常时返回 nil，避免阻断告警流程。
func (s *Service) AlarmLocation(ctx context.Context, tenant, deviceID, componentID string) *model.AlarmLocation {
	state, err := s.Snapshot(ctx, tenant)
	if err != nil {
		return nil
	}
	if state.Revision == 0 {
		return Locate(state, deviceID, componentID)
	}
	s.mu.Lock()
	index, ok := s.points[tenant]
	if !ok || index.revision != state.Revision {
		index = pointIndex{revision: state.Revision, byDevice: make(map[string][]int, len(state.Points))}
		for i, p := range state.Points {
			index.byDevice[p.DeviceID] = append(index.byDevice[p.DeviceID], i)
		}
		if !ok && len(s.points) >= maxCachedTenants {
			for evict := range s.points {
				delete(s.points, evict)
				break
			}
		}
		s.points[tenant] = index
	}
	s.mu.Unlock()
	return locate(state, index.byDevice[deviceID], componentID)
}

// SortState 按展示顺序整理记录：单位与建筑按名称升序，楼层按序号降序，点位按设备与部件升序。
func SortState(state *model.SiteState) {
	sort.SliceStable(state.Units, func(i, j int) bool { return state.Units[i].Name < state.Units[j].Name })
	sort.SliceStable(state.Buildings, func(i, j int) bool { return state.Buildings[i].Name < state.Buildings[j].Name })
	sort.SliceStable(state.Floors, func(i, j int) bool { return state.Floors[i].Level > state.Floors[j].Level })
	sort.SliceStable(state.Points, func(i, j int) bool {
		if state.Points[i].DeviceID != state.Points[j].DeviceID {
			return state.Points[i].DeviceID < state.Points[j].DeviceID
		}
		return state.Points[i].ComponentID < state.Points[j].ComponentID
	})
}

// maxNearbyDevices 限制单次告警周边关联查询返回的设备数量上限。
const maxNearbyDevices = 500

// DevicesNear 返回与 loc 同楼层的其他设备；loc 无楼层时退回同建筑。
// 无建筑归属的位置不返回周边设备：整个单位范围过大，不适合作为联动依据。
func (s *Service) DevicesNear(ctx context.Context, tenant string, loc model.AlarmLocation, exclude string) []string {
	if loc.BuildingID == "" {
		return nil
	}
	state, err := s.Snapshot(ctx, tenant)
	if err != nil {
		return nil
	}
	seen := map[string]bool{exclude: true}
	out := []string{}
	for _, p := range state.Points {
		if p.BuildingID != loc.BuildingID || loc.FloorID != "" && p.FloorID != loc.FloorID || seen[p.DeviceID] {
			continue
		}
		seen[p.DeviceID] = true
		if out = append(out, p.DeviceID); len(out) == maxNearbyDevices {
			break
		}
	}
	return out
}
