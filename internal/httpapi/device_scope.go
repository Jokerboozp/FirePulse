package httpapi

import (
	"net/http"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"

	"iot-platform/internal/devicescope"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
	"iot-platform/internal/sites"
)

// scopeFor 结合随访问控制状态缓存的租户站点索引，为已解析用户（见 resolveUserDeviceScope）构造设备范围。
func (a cachedAccess) scopeFor(u model.PlatformUser, p map[string]bool, tenant string) devicescope.Scope {
	v := devicescope.Scope{Tenant: tenant, IDs: map[string]bool{}}
	if !p["menu:devices"] && !p["menu:floorplan"] {
		return v
	}
	v.All = u.DeviceScope == "all"
	if u.DeviceScope == "selected" {
		for _, id := range u.DeviceIDs {
			v.IDs[id] = true
		}
		if len(u.UnitIDs) > 0 {
			v.Units = make(map[string]bool, len(u.UnitIDs))
			for _, id := range u.UnitIDs {
				v.Units[id] = true
			}
			v.Sites = a.sites
		}
	}
	return v
}

func (s *Server) unscopedRepo() ports.Repository { return devicescope.Unscoped(s.engine.Repo) }

func (s *Server) accessDeviceOptions(w http.ResponseWriter, r *http.Request) {
	rows, e := s.unscopedRepo().ListManagedDevices(r.Context(), claims(r).TenantID)
	if e != nil {
		s.fail(w, r, e, "读取设备选项失败")
		return
	}
	out := []map[string]string{}
	for _, v := range rows {
		out = append(out, map[string]string{"id": v.ID, "name": v.Name, "deviceRole": v.DeviceRole})
	}
	// 单位可整体授权：包含该单位下放置的全部设备。
	units := []map[string]any{}
	if state, err := s.sites.Snapshot(r.Context(), claims(r).TenantID); err == nil {
		count := map[string]int{}
		for _, unit := range sites.DeviceUnits(state) {
			count[unit]++
		}
		for _, u := range state.Units {
			units = append(units, map[string]any{"id": u.ID, "name": u.Name, "devices": count[u.ID]})
		}
	}
	write(w, 200, map[string]any{"items": out, "units": units, "tenantId": claims(r).TenantID})
}

// scopeDecision 表示按调用方设备范围校验请求后的判定结果。
type scopeDecision int

const (
	scopeAllowed scopeDecision = iota
	// scopeHidden：请求指定的设备或告警超出调用方设备范围。
	scopeHidden
	// scopeForbidden：该操作需要覆盖全部设备的访问范围。
	scopeForbidden
)

func (s *Server) scopeRequest(c *gin.Context, v devicescope.Scope) scopeDecision {
	path := c.FullPath()
	// 各草稿处理函数在暴露草稿正文前，会自行解析归属者并校验所存草稿类型对应的精确权限与原始账户范围。
	if strings.HasPrefix(path, "/api/v1/onboarding/drafts") {
		return scopeAllowed
	}
	ctx := c.Request.Context()
	t := v.Tenant
	if strings.HasPrefix(path, "/api/v1/device-registry/:id") || strings.HasPrefix(path, "/api/v1/discovered-devices/:id") {
		if !devicescope.Allowed(ctx, t, c.Param("id")) {
			return scopeHidden
		}
	}
	if id := c.Param("deviceId"); id != "" && !devicescope.Allowed(ctx, t, id) {
		return scopeHidden
	}
	alarmID := c.Param("alarmId")
	if strings.HasPrefix(path, "/api/v1/alarms/:id") {
		alarmID = c.Param("id")
	}
	if alarmID != "" {
		if _, e := s.engine.Repo.GetAlarm(ctx, t, alarmID); e != nil {
			return scopeHidden
		}
	}
	if !v.All {
		if strings.HasPrefix(path, "/api/v1/ai/health-inspection") {
			return scopeForbidden
		}
		// 租户级任务与配置可能暴露其他设备，其对应菜单也已从有效权限列表中移除。
		// 新增设备仅限可查看全部设备的用户操作。
		if strings.HasPrefix(path, "/api/v1/onboarding") {
			return scopeForbidden
		}
		if strings.HasPrefix(path, "/api/v1/replays") || strings.HasSuffix(path, "/replay") {
			return scopeForbidden
		}
		if c.Request.Method != "GET" && (path == "/api/v1/device-registry" || path == "/api/v1/device-states" || path == "/api/v1/raw-messages") {
			return scopeForbidden
		}
	}
	return scopeAllowed
}

// 为本次请求解析设备范围副本：显式用户范围（含历史空范围）优先于角色范围，仅显式 inherit 时继承角色授权。
func resolveUserDeviceScope(state model.AccessState, user model.PlatformUser) model.PlatformUser {
	if user.DeviceScope != "inherit" {
		return user
	}
	user.DeviceScope, user.DeviceIDs, user.UnitIDs = "none", []string{}, nil
	assigned := make(map[string]bool, len(user.RoleIDs))
	for _, id := range user.RoleIDs {
		assigned[id] = true
	}
	ids, units := map[string]bool{}, map[string]bool{}
	for _, role := range state.Roles {
		if !assigned[role.ID] {
			continue
		}
		switch role.DeviceScope {
		case "all":
			user.DeviceScope = "all"
			return user
		case "selected":
			for _, id := range role.DeviceIDs {
				ids[id] = true
			}
			for _, id := range role.UnitIDs {
				units[id] = true
			}
		}
	}
	if len(ids) > 0 || len(units) > 0 {
		user.DeviceScope = "selected"
		for id := range ids {
			user.DeviceIDs = append(user.DeviceIDs, id)
		}
		sort.Strings(user.DeviceIDs)
		for id := range units {
			user.UnitIDs = append(user.UnitIDs, id)
		}
		sort.Strings(user.UnitIDs)
	}
	return user
}
