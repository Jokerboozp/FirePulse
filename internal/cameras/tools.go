package cameras

import (
	"context"
	"errors"
	"strings"
	"time"

	"iot-platform/internal/auth"
	"iot-platform/internal/plugin"
)

// ModulePlugin returns the ModulePlugin + JobRegistrar + ToolRegistrar wrapper for plugin.Registry.
func (s *Service) ModulePlugin() plugin.ModulePlugin {
	return &cameraModulePlugin{svc: s}
}

type cameraModulePlugin struct{ svc *Service }

func (p *cameraModulePlugin) ID() string        { return "cameras" }
func (p *cameraModulePlugin) Name() string      { return "视频监控与国标接入" }
func (p *cameraModulePlugin) MenuIDs() []string { return []string{"cameras"} }

func (p *cameraModulePlugin) RegisterJobs(runner plugin.JobRunner) {
	if p.svc == nil || p.svc.store == nil {
		return
	}
	runner.RunSingleton("gb28181-offline-scan", 30*time.Second, func(ctx context.Context) error {
		return p.svc.MarkExpiredGBDevicesOffline(ctx)
	})
}

func (p *cameraModulePlugin) ReadOnlyTools() []plugin.ReadOnlyToolSpec {
	if p.svc == nil {
		return nil
	}
	return []plugin.ReadOnlyToolSpec{
		{
			Name:        "query_cameras",
			Scope:       auth.ScopeQueryCameras,
			Description: "查询当前授权范围内的消防视频监控摄像头台账与在线状态统计（按状态、单位、建筑、楼层或关键词筛选，最多返回 50 条）",
			Parameters: []plugin.ToolParam{
				{Name: "status", Type: "string", Description: "摄像头状态筛选：online / offline / unknown"},
				{Name: "siteId", Type: "string", Description: "单位 ID"},
				{Name: "buildingId", Type: "string", Description: "建筑 ID"},
				{Name: "floorId", Type: "string", Description: "楼层 ID"},
				{Name: "keyword", Type: "string", Description: "摄像头名称或编号关键词"},
			},
			Invoke: p.svc.toolQueryCameras,
		},
		{
			Name:        "query_alarm_cameras",
			Scope:       auth.ScopeQueryCameras,
			Description: "查询某条告警关联的消防监控摄像头清单（按精确设备→同楼层→同建筑→同单位四级联动规则匹配）",
			Parameters: []plugin.ToolParam{
				{Name: "alarmId", Type: "string", Description: "告警 ID", Required: true},
			},
			Invoke: p.svc.toolQueryAlarmCameras,
		},
	}
}

func (s *Service) toolQueryCameras(ctx context.Context, args map[string]any) (any, error) {
	c, ok := auth.ClaimsFromContext(ctx)
	if !ok || c.TenantID == "" {
		return nil, errors.New("缺少租户认证信息")
	}
	strArg := func(k string) string {
		if v, ok := args[k].(string); ok {
			return strings.TrimSpace(v)
		}
		return ""
	}
	statusFilter := strings.ToLower(strArg("status"))
	items, err := s.ListCameras(ctx, CameraFilter{
		TenantID:   c.TenantID,
		SiteID:     strArg("siteId"),
		BuildingID: strArg("buildingId"),
		FloorID:    strArg("floorId"),
		Keyword:    strArg("keyword"),
	})
	if err != nil {
		return nil, err
	}
	items, err = s.FilterScopedCameras(ctx, c.TenantID, items, s.allowedFloors)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{"total": 0, "online": 0, "offline": 0, "unknown": 0}
	out := make([]map[string]any, 0, min(len(items), 50))
	for _, cam := range items {
		st := strings.ToLower(strings.TrimSpace(cam.Status))
		if st == "" {
			st = StatusUnknown
		}
		if statusFilter != "" && st != statusFilter {
			continue
		}
		counts["total"]++
		if st == StatusOnline || st == StatusOffline {
			counts[st]++
		} else {
			counts["unknown"]++
		}
		if len(out) < 50 {
			out = append(out, map[string]any{
				"id":          cam.ID,
				"name":        cam.Name,
				"code":        cam.Code,
				"accessType":  cam.AccessType,
				"status":      st,
				"enabled":     cam.Enabled,
				"siteId":      cam.SiteID,
				"buildingId":  cam.BuildingID,
				"floorId":     cam.FloorID,
				"lastError":   cam.LastError,
				"lastChecked": cam.LastCheckedAt,
			})
		}
	}
	return map[string]any{
		"counts":          counts,
		"items":           out,
		"mediaConfigured": s.MediaConfigured(),
		"gb28181Enabled":  s.GB28181Configured(),
	}, nil
}

func (s *Service) toolQueryAlarmCameras(ctx context.Context, args map[string]any) (any, error) {
	c, ok := auth.ClaimsFromContext(ctx)
	if !ok || c.TenantID == "" {
		return nil, errors.New("缺少租户认证信息")
	}
	alarmID, _ := args["alarmId"].(string)
	alarmID = strings.TrimSpace(alarmID)
	if alarmID == "" {
		return nil, Invalid("alarmId 不能为空")
	}
	if s.alarmLookup == nil {
		return nil, errors.New("告警联动查询服务未就绪")
	}
	deviceID, floorID, buildingID, unitID, err := s.alarmLookup(ctx, c.TenantID, alarmID)
	if err != nil {
		return nil, err
	}
	linked, err := s.MatchAlarmCameras(ctx, c.TenantID, deviceID, floorID, buildingID, unitID)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(linked))
	for _, item := range linked {
		out = append(out, map[string]any{
			"id":          item.ID,
			"name":        item.Name,
			"accessType":  item.AccessType,
			"status":      item.Status,
			"matchSource": item.MatchSource,
			"priority":    item.Priority,
			"autoPopup":   item.AutoPopup,
		})
	}
	return map[string]any{"alarmId": alarmID, "deviceId": deviceID, "items": out, "mediaConfigured": s.MediaConfigured()}, nil
}
