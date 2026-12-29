package httpapi

import (
	"encoding/json"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/model"
	"net/http"
	"strings"
)

// 鉴权轮询在每次请求时都会重新计算角色权限与设备范围；
// 托管账户绝不下发可复用的租户级 Broker 凭据。
func (s *Server) userEvents(w http.ResponseWriter, r *http.Request) {
	c := claims(r)
	alarms := []model.Alarm{}
	states := []model.DeviceState{}
	uiActions := []model.UIActionEvent{}
	p := map[string]bool{"*": true}
	var e error
	if c.TokenUse == "user" {
		_, p, _, e = s.managedIdentity(r.Context(), c)
		if e != nil {
			problem(w, 401, "会话已失效")
			return
		}
	} else if c.TokenUse != "" || c.Role != "admin" {
		problem(w, 403, "此接口用于已登录用户消息")
		return
	}
	wantAlarms := p["*"] || p["menu:alarms"] || p["menu:dashboard"] || p["menu:floorplan"]
	wantStates := p["*"] || p["menu:devices"] || p["menu:raw"] || p["menu:floorplan"]
	permissions := permissionList(p)
	accessVersion := requestAccessVersion(r.Context(), c)
	access := eventAccess(c.TenantID+"\x00"+c.Username+"\x00"+accessVersion, permissions)
	// 传入有效游标时仅返回自该游标之后发生变更的行；其余请求返回全量快照。
	since, delta := s.events.revisions.since(r.URL.Query().Get("since"), access)
	var seq int64
	deviceTotal := 0
	truncated := false
	if wantAlarms || wantStates {
		// 可见全部设备的用户读取到的数据完全一致，因此按租户共享一份快照；
		// 受限用户的快照按其自身设备范围加载，仅在其视图内私有。
		view := access
		if scope, scoped := devicescope.FromContext(r.Context()); !scoped || scope.All {
			view = "all"
		}
		snapshot, err := s.events.snapshot(r.Context(), s.engine.Repo, c.TenantID, view)
		if err != nil {
			problem(w, 503, "读取消息失败")
			return
		}
		seq = snapshot.seq
		truncated = len(snapshot.alarms) >= eventSnapshotLimit || len(snapshot.states) >= eventSnapshotLimit
		if delta && since > seq {
			delta = false
		}
		if wantAlarms {
			alarms = scopedEventAlarms(r.Context(), c.TenantID, changedRows(snapshot.alarms, snapshot.alarmRevs, since, delta))
			for _, act := range s.engine.RecentUIActions(r.Context(), c.TenantID) {
				targetDevice := strings.TrimSpace(act.Action.DeviceID)
				if targetDevice == "" {
					targetDevice = act.DeviceID
				}
				if (act.DeviceID == "" || devicescope.Allowed(r.Context(), c.TenantID, act.DeviceID)) &&
					(targetDevice == "" || devicescope.Allowed(r.Context(), c.TenantID, targetDevice)) {
					uiActions = append(uiActions, act)
				}
			}
		}
		if wantStates {
			deviceTotal = snapshot.stateTotal
			states = scopedEventStates(r.Context(), c.TenantID, changedRows(snapshot.states, snapshot.stateRevs, since, delta))
		}
	}
	body, err := json.Marshal(map[string]any{"alarms": alarms, "devices": states, "uiActions": uiActions, "deviceTotal": deviceTotal, "permissions": permissions, "accessVersion": accessVersion, "delta": delta, "truncated": truncated, "snapshotLimit": eventSnapshotLimit, "cursor": s.events.revisions.cursor(seq, access)})
	if err != nil {
		s.fail(w, r, err, "读取消息失败")
		return
	}
	// 页面每隔数秒轮询一次；视图无变化时返回 304 且不带响应体。
	tag := eventETag(body)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("ETag", tag)
	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(append(body, '\n'))
}

// changedRows 在增量模式下仅保留修订号大于 since 的行。
func changedRows[T any](rows []T, revs []int64, since int64, delta bool) []T {
	if !delta {
		return rows
	}
	out := []T{}
	for i, row := range rows {
		if i < len(revs) && revs[i] > since {
			out = append(out, row)
		}
	}
	return out
}
