package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"iot-platform/internal/cameras"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/model"
)

func (s *Server) SetCameras(svc *cameras.Service) {
	if s.cameras != nil && s.cameras != svc {
		s.cameras.Close()
	}
	s.cameras = svc
}

func (s *Server) cameraRoutes() {
	// GB/T 28181 device management
	s.router.GET("/api/v1/cameras/gb-devices", s.authorize("viewer"), s.endpoint(s.listGBDevices))
	s.router.POST("/api/v1/cameras/gb-devices", s.authorize("operator"), s.endpoint(s.saveGBDevice))
	s.router.PUT("/api/v1/cameras/gb-devices/:id", s.authorize("operator"), s.endpoint(s.saveGBDevice, "id"))
	s.router.DELETE("/api/v1/cameras/gb-devices/:id", s.authorize("operator"), s.endpoint(s.deleteGBDevice, "id"))
	s.router.POST("/api/v1/cameras/gb-devices/:id/sync-catalog", s.authorize("operator"), s.endpoint(s.syncGBCatalog, "id"))

	// Media proxy endpoints authenticated by short-lived signed PlayToken (must register before /:id)
	s.router.POST("/api/v1/cameras/stream/webrtc", s.endpoint(s.cameraStreamWebRTC))
	s.router.GET("/api/v1/cameras/stream/flv", s.endpoint(s.cameraStreamFLV))

	// Camera inventory & alarm bindings
	s.router.GET("/api/v1/cameras", s.authorize("viewer"), s.endpoint(s.listCameras))
	s.router.POST("/api/v1/cameras", s.authorize("operator"), s.endpoint(s.saveCamera))
	s.router.GET("/api/v1/cameras/:id", s.authorize("viewer"), s.endpoint(s.getCamera, "id"))
	s.router.PUT("/api/v1/cameras/:id", s.authorize("operator"), s.endpoint(s.saveCamera, "id"))
	s.router.DELETE("/api/v1/cameras/:id", s.authorize("operator"), s.endpoint(s.deleteCamera, "id"))
	s.router.POST("/api/v1/cameras/:id/test", s.authorize("operator"), s.endpoint(s.testCamera, "id"))
	s.router.GET("/api/v1/cameras/:id/bindings", s.authorize("viewer"), s.endpoint(s.listCameraBindings, "id"))
	s.router.PUT("/api/v1/cameras/:id/bindings", s.authorize("operator"), s.endpoint(s.replaceCameraBindings, "id"))
	s.router.POST("/api/v1/cameras/:id/play-session", s.authorize("viewer"), s.endpoint(s.startCameraPlaySession, "id"))
	s.router.POST("/api/v1/cameras/:id/ptz", s.authorize("operator"), s.endpoint(s.controlCameraPTZ, "id"))
	s.router.GET("/api/v1/cameras/:id/recordings", s.authorize("viewer"), s.endpoint(s.listCameraRecordings, "id"))
	s.router.POST("/api/v1/cameras/:id/playback-session", s.authorize("viewer"), s.endpoint(s.startCameraPlaybackSession, "id"))

	// Alarm linkage & snapshot-to-attachment
	s.router.GET("/api/v1/alarms/:id/cameras", s.authorize("viewer"), s.endpoint(s.alarmLinkedCameras, "id"))
	s.router.POST("/api/v1/alarms/:id/cameras/:cameraId/snapshot", s.authorize("operator"), s.endpoint(s.captureAlarmCameraSnapshot, "id", "cameraId"))
	s.router.POST("/api/v1/alarms/:id/cameras/:cameraId/record-clip", s.authorize("operator"), s.endpoint(s.recordAlarmCameraClip, "id", "cameraId"))

	// Internal ZLMediaKit webhook callbacks (authenticated via IOT_ZLM_SECRET)
	s.router.POST("/internal/zlm/hooks/:event", s.endpoint(s.zlmHook, "event"))
}

func (s *Server) cameraProblem(w http.ResponseWriter, r *http.Request, err error, fallback string) {
	var ve cameras.ValidationError
	switch {
	case errors.As(err, &ve):
		problem(w, 422, ve.Error())
	case errors.Is(err, cameras.ErrNotFound):
		problem(w, 404, "摄像头或国标设备不存在")
	case errors.Is(err, cameras.ErrConflict):
		problem(w, 409, "国标设备编号或通道已存在")
	case errors.Is(err, cameras.ErrMediaUnavailable), errors.Is(err, cameras.ErrGBUnavailable):
		problem(w, 503, err.Error())
	case errors.Is(err, cameras.ErrDeviceOffline):
		problem(w, 422, err.Error())
	default:
		s.fail(w, r, err, fallback)
	}
}

func (s *Server) requireCameras(w http.ResponseWriter) bool {
	if s.cameras == nil {
		problem(w, 503, "摄像头模块未初始化")
		return false
	}
	return true
}

// scopedAllowedFloors returns the set of floor IDs visible to a limited user:
// any floor under an authorized unit, plus any floor containing an authorized device.
func (s *Server) scopedAllowedFloors(ctx context.Context, tenantID string, scope devicescope.Scope) map[string]bool {
	if s.sites == nil || scope.Tenant != tenantID {
		return nil
	}
	state, err := s.sites.Snapshot(ctx, tenantID)
	if err != nil {
		return nil
	}
	return scope.AllowedFloors(state)
}

// cameraAccessible checks whether the caller's devicescope permits accessing cam.
func (s *Server) cameraAccessible(ctx context.Context, tenantID string, cam cameras.Camera) bool {
	scope, ok := devicescope.FromContext(ctx)
	if !ok || scope.All {
		return true
	}
	if scope.Tenant != tenantID {
		return false
	}
	if cam.SiteID != "" && scope.Units[cam.SiteID] {
		return true
	}
	if cam.FloorID != "" && s.scopedAllowedFloors(ctx, tenantID, scope)[cam.FloorID] {
		return true
	}
	bindings, err := s.cameras.ListBindings(ctx, tenantID, cam.ID)
	if err != nil {
		return false
	}
	return cameras.CameraBindingsMatchScope(scope, bindings)
}

func (s *Server) cameraMatchesAlarm(ctx context.Context, tenantID, cameraID string, alarm model.Alarm) bool {
	floorID, buildingID, unitID := s.resolveAlarmLocation(ctx, alarm)
	linked, err := s.cameras.MatchAlarmCameras(ctx, tenantID, alarm.DeviceID, floorID, buildingID, unitID)
	if err != nil {
		return false
	}
	for _, item := range linked {
		if item.ID == cameraID {
			return true
		}
	}
	return false
}

func (s *Server) loadAccessibleCamera(w http.ResponseWriter, r *http.Request) (cameras.Camera, bool) {
	if !s.requireCameras(w) {
		return cameras.Camera{}, false
	}
	tenant := claims(r).TenantID
	cam, err := s.cameras.GetCamera(r.Context(), tenant, r.PathValue("id"))
	if err != nil {
		s.cameraProblem(w, r, err, "读取摄像头失败")
		return cameras.Camera{}, false
	}
	if !s.cameraAccessible(r.Context(), tenant, cam) {
		problem(w, 404, "摄像头不存在")
		return cameras.Camera{}, false
	}
	return cam, true
}

func (s *Server) authenticatePlayToken(w http.ResponseWriter, r *http.Request) (cameras.PlayTokenClaims, bool) {
	if !s.requireCameras(w) {
		return cameras.PlayTokenClaims{}, false
	}
	if !s.cameras.MediaConfigured() {
		problem(w, 503, cameras.ErrMediaUnavailable.Error())
		return cameras.PlayTokenClaims{}, false
	}
	tk, err := s.cameras.VerifyPlayToken(strings.TrimSpace(r.URL.Query().Get("token")))
	if err != nil {
		problem(w, 401, err.Error())
		return cameras.PlayTokenClaims{}, false
	}
	return tk, true
}

func requireAllDeviceScope(w http.ResponseWriter, r *http.Request) bool {
	if scope, ok := devicescope.FromContext(r.Context()); ok && !scope.All {
		problemCode(w, http.StatusForbidden, codeDeviceScopeDenied, "该操作需要可访问全部设备的账户")
		return false
	}
	return true
}

// --- GB/T 28181 Devices ---

func (s *Server) listGBDevices(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) {
		return
	}
	tenant := claims(r).TenantID
	items, err := s.cameras.ListGBDevices(r.Context(), tenant)
	if err != nil {
		s.cameraProblem(w, r, err, "读取国标设备列表失败")
		return
	}
	if scope, ok := devicescope.FromContext(r.Context()); ok && !scope.All {
		filtered := make([]cameras.GBDevice, 0, len(items))
		for _, item := range items {
			if item.SiteID != "" && scope.Units[item.SiteID] {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	cfg := s.cameras.Config()
	write(w, 200, map[string]any{
		"items": items,
		"sipInfo": map[string]any{
			"enabled":   s.cameras.GB28181Configured(),
			"sipId":     cfg.SIPID,
			"sipDomain": cfg.SIPDomain,
			"sipHost":   cfg.SIPHost,
			"sipPort":   cfg.SIPPort,
		},
	})
}

func (s *Server) saveGBDevice(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) || !requireAllDeviceScope(w, r) {
		return
	}
	var in cameras.SaveGBDeviceInput
	if decode(w, r, &in) != nil {
		return
	}
	if id := r.PathValue("id"); id != "" {
		in.ID = id
	}
	saved, err := s.cameras.SaveGBDevice(r.Context(), claims(r).TenantID, in)
	if err != nil {
		s.cameraProblem(w, r, err, "保存国标设备失败")
		return
	}
	status := http.StatusOK
	if r.Method == http.MethodPost {
		status = http.StatusCreated
	}
	write(w, status, saved)
}

func (s *Server) deleteGBDevice(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) || !requireAllDeviceScope(w, r) {
		return
	}
	if err := s.cameras.DeleteGBDevice(r.Context(), claims(r).TenantID, r.PathValue("id")); err != nil {
		s.cameraProblem(w, r, err, "删除国标设备失败")
		return
	}
	write(w, 200, map[string]bool{"deleted": true})
}

func (s *Server) syncGBCatalog(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) || !requireAllDeviceScope(w, r) {
		return
	}
	if err := s.cameras.SyncGBCatalog(r.Context(), claims(r).TenantID, r.PathValue("id")); err != nil {
		s.cameraProblem(w, r, err, "同步国标通道目录失败")
		return
	}
	write(w, 200, map[string]any{"status": "sent", "message": "已下发目录查询指令，通道将自动同步"})
}

// --- Cameras ---

func (s *Server) listCameras(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) {
		return
	}
	q := r.URL.Query()
	tenant := claims(r).TenantID
	items, err := s.cameras.ListCameras(r.Context(), cameras.CameraFilter{
		TenantID:   tenant,
		SiteID:     strings.TrimSpace(q.Get("siteId")),
		BuildingID: strings.TrimSpace(q.Get("buildingId")),
		FloorID:    strings.TrimSpace(q.Get("floorId")),
		AccessType: strings.TrimSpace(q.Get("accessType")),
		GBDeviceID: strings.TrimSpace(q.Get("gbDeviceId")),
		Keyword:    strings.TrimSpace(q.Get("q")),
	})
	if err != nil {
		s.cameraProblem(w, r, err, "读取摄像头列表失败")
		return
	}
	items, err = s.cameras.FilterScopedCameras(r.Context(), tenant, items, func(ctx context.Context, tid string) map[string]bool {
		if scope, ok := devicescope.FromContext(ctx); ok {
			return s.scopedAllowedFloors(ctx, tid, scope)
		}
		return nil
	})
	if err != nil {
		s.cameraProblem(w, r, err, "读取摄像头联动绑定失败")
		return
	}
	write(w, 200, map[string]any{
		"items":           items,
		"mediaConfigured": s.cameras.MediaConfigured(),
		"gb28181Enabled":  s.cameras.GB28181Configured(),
	})
}

func (s *Server) getCamera(w http.ResponseWriter, r *http.Request) {
	cam, ok := s.loadAccessibleCamera(w, r)
	if !ok {
		return
	}
	write(w, 200, cam)
}

func (s *Server) saveCamera(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) || !requireAllDeviceScope(w, r) {
		return
	}
	// The camera form omits coordinates. Only the floor plan sends an explicit null pair to remove a marker.
	var body struct {
		cameras.SaveCameraInput
		X json.RawMessage `json:"x"`
		Y json.RawMessage `json:"y"`
	}
	if decode(w, r, &body) != nil {
		return
	}
	in := body.SaveCameraInput
	if body.X != nil || body.Y != nil {
		if json.Unmarshal(body.X, &in.X) != nil || json.Unmarshal(body.Y, &in.Y) != nil {
			problem(w, 422, "平面图坐标 X 与 Y 须同时提供数字或同时置空")
			return
		}
		in.ClearPosition = in.X == nil && in.Y == nil
	}
	if id := r.PathValue("id"); id != "" {
		in.ID = id
	}
	saved, err := s.cameras.SaveCamera(r.Context(), claims(r).TenantID, in)
	if err != nil {
		s.cameraProblem(w, r, err, "保存摄像头失败")
		return
	}
	status := http.StatusOK
	if r.Method == http.MethodPost {
		status = http.StatusCreated
	}
	write(w, status, saved)
}

func (s *Server) deleteCamera(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) || !requireAllDeviceScope(w, r) {
		return
	}
	if err := s.cameras.DeleteCamera(r.Context(), claims(r).TenantID, r.PathValue("id")); err != nil {
		s.cameraProblem(w, r, err, "删除摄像头失败")
		return
	}
	write(w, 200, map[string]bool{"deleted": true})
}

func (s *Server) testCamera(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) || !requireAllDeviceScope(w, r) {
		return
	}
	cam, err := s.cameras.TestCamera(r.Context(), claims(r).TenantID, r.PathValue("id"))
	if err != nil {
		s.cameraProblem(w, r, err, "测试摄像头连通性失败")
		return
	}
	write(w, 200, cam)
}

// --- Camera Bindings ---

func (s *Server) listCameraBindings(w http.ResponseWriter, r *http.Request) {
	cam, ok := s.loadAccessibleCamera(w, r)
	if !ok {
		return
	}
	items, err := s.cameras.ListBindings(r.Context(), claims(r).TenantID, cam.ID)
	if err != nil {
		s.cameraProblem(w, r, err, "读取摄像头联动绑定失败")
		return
	}
	write(w, 200, map[string]any{"items": items})
}

func (s *Server) replaceCameraBindings(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) || !requireAllDeviceScope(w, r) {
		return
	}
	var in struct {
		Bindings []cameras.BindingInput `json:"bindings"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	items, err := s.cameras.ReplaceBindings(r.Context(), claims(r).TenantID, r.PathValue("id"), in.Bindings)
	if err != nil {
		s.cameraProblem(w, r, err, "保存摄像头联动绑定失败")
		return
	}
	write(w, 200, map[string]any{"items": items})
}

// --- Alarm Linkage & Play Session ---

func (s *Server) resolveAlarmLocation(ctx context.Context, alarm model.Alarm) (floorID, buildingID, unitID string) {
	if alarm.Location != nil {
		return alarm.Location.FloorID, alarm.Location.BuildingID, alarm.Location.UnitID
	}
	if s.sites == nil {
		return "", "", ""
	}
	if loc := s.sites.AlarmLocation(ctx, alarm.TenantID, alarm.DeviceID, alarm.ComponentID); loc != nil {
		return loc.FloorID, loc.BuildingID, loc.UnitID
	}
	return "", "", ""
}

func (s *Server) alarmLinkedCameras(w http.ResponseWriter, r *http.Request) {
	if !s.requireCameras(w) {
		return
	}
	tenant := claims(r).TenantID
	alarm, err := s.engine.Repo.GetAlarm(r.Context(), tenant, r.PathValue("id"))
	if err != nil {
		if errors.Is(err, devicescope.ErrDenied) {
			scopeDenied(w, r, "无权访问该设备的告警")
			return
		}
		problem(w, 404, "告警不存在")
		return
	}
	floorID, buildingID, unitID := s.resolveAlarmLocation(r.Context(), alarm)
	linked, err := s.cameras.MatchAlarmCameras(r.Context(), tenant, alarm.DeviceID, floorID, buildingID, unitID)
	if err != nil {
		s.cameraProblem(w, r, err, "查询告警联动摄像头失败")
		return
	}
	write(w, 200, map[string]any{
		"alarmId":         alarm.ID,
		"deviceId":        alarm.DeviceID,
		"items":           linked,
		"mediaConfigured": s.cameras.MediaConfigured(),
	})
}

func decodeCameraBody(w http.ResponseWriter, r *http.Request, v any, limit int64, optional bool) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			problem(w, 413, "请求体过大")
		} else {
			problem(w, 400, "无法读取请求体")
		}
		return false
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 && optional {
		return true
	}
	if len(body) == 0 || body[0] != '{' || json.Unmarshal(body, v) != nil {
		problem(w, 400, "无效的摄像头请求参数")
		return false
	}
	return true
}
