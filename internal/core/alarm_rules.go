package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// clearDuration 清除持续时长规则的首次命中记录；未配置持续时长的规则从不落库，
// 因此每条消息不会产生额外查询开销。
func (e *Engine) clearDuration(ctx context.Context, rule model.AlarmRule, msg model.StandardMessage) error {
	if rule.DurationSeconds <= 0 {
		return nil
	}
	return e.Repo.DeleteRulePending(ctx, rule.TenantID, rule.ID, msg.DeviceID)
}

func (e *Engine) durationSatisfied(ctx context.Context, rule model.AlarmRule, msg model.StandardMessage) (bool, error) {
	tsMs := msg.Timestamp
	if tsMs <= 0 {
		tsMs = e.Clock.Now().UnixMilli()
	}
	since, found, err := e.Repo.GetRulePending(ctx, rule.TenantID, rule.ID, msg.DeviceID)
	if err != nil {
		return false, err
	}
	if !found {
		return false, e.Repo.SaveRulePending(ctx, rule.TenantID, rule.ID, msg.DeviceID, tsMs)
	}
	// 兼容升级前以秒为单位持久化的历史计时记录。
	if tsMs >= 1e11 && since >= 1e9 && since < 1e11 {
		since *= 1000
	}
	return tsMs-since >= rule.DurationSeconds*1000, nil
}

// ruleInCooldown 判断同一规则与设备最近已恢复或已关闭的告警是否仍处于 CooldownSeconds 冷却期内。
func (e *Engine) ruleInCooldown(ctx context.Context, rule model.AlarmRule, deviceID string, nowMs int64) bool {
	if rule.CooldownSeconds <= 0 {
		return false
	}
	alarms, err := e.Repo.ListAlarms(ctx, ports.AlarmFilter{
		TenantID: rule.TenantID,
		DeviceID: deviceID,
		RuleID:   rule.ID,
		Summary:  true,
		Limit:    1,
	})
	if err != nil || len(alarms) == 0 {
		return false
	}
	latest := alarms[0]
	if latest.Status == "ACTIVE" || latest.Status == "ACKED" {
		return false
	}
	return nowMs-max(latest.LastTriggeredAt, latest.RecoveredAt, latest.ClosedAt) < rule.CooldownSeconds*1000
}

func (e *Engine) activeAlarmTriggerCount(ctx context.Context, tenant, deviceID, ruleID string) (int, bool, error) {
	alarms, err := e.Repo.ListAlarms(ctx, ports.AlarmFilter{
		TenantID: tenant,
		DeviceID: deviceID,
		RuleID:   ruleID,
		Summary:  true,
		Limit:    1,
	})
	if err != nil || len(alarms) == 0 {
		return 0, false, err
	}
	if alarms[0].Status == "ACTIVE" || alarms[0].Status == "ACKED" {
		return alarms[0].TriggerCount, true, nil
	}
	return 0, false, nil
}

func (e *Engine) raiseRuleAlarm(ctx context.Context, rule model.AlarmRule, msg model.StandardMessage) (model.Alarm, bool, error) {
	now := e.Clock.Now().UnixMilli()
	var prevCount int
	var hadOpen bool
	if len(rule.Actions) > 0 {
		var err error
		prevCount, hadOpen, err = e.activeAlarmTriggerCount(ctx, msg.TenantID, msg.DeviceID, rule.ID)
		if err != nil {
			return model.Alarm{}, false, err
		}
	}
	a := model.Alarm{ID: idgen.Prefixed("alarm"), TenantID: msg.TenantID, RuleID: rule.ID, TriggerID: msg.MessageID, LastTriggerMessageAt: msg.Timestamp, DeviceID: msg.DeviceID, DeviceName: e.alarmDeviceName(ctx, msg.TenantID, msg.DeviceID), AlarmType: rule.AlarmType, AlarmLevel: rule.Level, Status: "ACTIVE", Source: "device", CityCode: tag(msg, "cityCode", "unknown"), DistrictCode: tag(msg, "districtCode", "unknown"), BuildingID: tag(msg, "buildingId", "unknown"), DeviceType: tag(msg, "deviceType", msg.ProductID), AreaID: tag(msg, "areaId", ""), FirstTriggeredAt: now, LastTriggeredAt: now, TriggerCount: 1, Content: alarmContent(msg, rule.Description, rule.Name), Details: map[string]any{"message": msg, "ruleName": rule.Name}}
	if hops, ok := ctx.Value(flowHopKey{}).(int); ok {
		a.Details["flowHopCount"] = hops
	}
	a.Location = e.alarmLocation(ctx, msg.TenantID, msg.DeviceID, "")
	saved, created, err := e.Repo.UpsertAlarm(ctx, a)
	if err != nil {
		return saved, false, err
	}
	reportChanged := created
	if !reportChanged && len(rule.Actions) > 0 {
		if hadOpen {
			reportChanged = saved.TriggerCount > prevCount
		} else {
			reportChanged = saved.TriggerCount > 1
		}
	}
	// 若规则要求联动摄像头抓拍，先于告警事件发布启动抓拍并短暂等待（最多 3 秒），
	// 使即时通知与自动多模态 AI 研判能够附带刚抓拍的画面，同时避免摄像头不可达时阻塞接入流水线。
	var snapDone <-chan struct{}
	if reportChanged && e.CaptureAlarmSnapshot != nil {
		for _, action := range rule.Actions {
			if strings.EqualFold(strings.TrimSpace(action.Type), "CAPTURE_CAMERA_SNAPSHOT") {
				snapDone = e.captureCameraSnapshotByRule(rule, saved)
				break
			}
		}
	}
	if snapDone != nil {
		timer := time.NewTimer(3 * time.Second)
		select {
		case <-snapDone:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
	if created {
		e.publishNewAlarm(ctx, saved)
		if e.SubmitRaw != nil || ctx.Value(flowHopKey{}) != nil {
			if err := e.syncDeviceBusinessStatus(ctx, msg.TenantID, msg.ProductID, msg.DeviceID); err != nil {
				return saved, created, err
			}
		}
	}
	if e.SubmitRaw != nil {
		e.wakeOutbox()
	} else {
		e.flushOutbox(ctx)
	}
	// 告警处于 ACTIVE/ACKED 期间会对记录去重，但新到达的匹配消息仍须执行规则联动动作；
	// 完全重复的消息保持相同的触发 ID 与触发次数，不得重复执行联动动作。
	if reportChanged {
		e.executeRuleActions(ctx, rule, saved, msg, now, snapDone != nil)
	}
	return saved, created, nil
}

func (e *Engine) publishNewAlarm(ctx context.Context, saved model.Alarm) {
	if e.Metrics != nil {
		e.Metrics.Inc("alarm_trigger_total")
	}
	e.publishEvent(ctx, model.TopicAlarmRaised, saved.ID, saved.MQTTTopic("raised"), mustJSON(saved))
}

func (e *Engine) executeRuleActions(ctx context.Context, rule model.AlarmRule, saved model.Alarm, msg model.StandardMessage, now int64, snapshotStarted bool) {
	for _, action := range rule.Actions {
		actType := strings.ToUpper(strings.TrimSpace(action.Type))
		targetDeviceID := strings.TrimSpace(action.DeviceID)
		if targetDeviceID == "" {
			targetDeviceID = msg.DeviceID
		}
		var floorID, pointID string
		switch actType {
		case "DISABLE_DEVICE":
			if targetDeviceID != "" {
				e.disableDeviceByRule(ctx, msg.TenantID, targetDeviceID, rule)
			}
		case "MAINTENANCE_SILENCE":
			if targetDeviceID != "" {
				e.silenceDeviceByRule(ctx, msg.TenantID, targetDeviceID, rule, action.DurationMinutes, now)
			}
		case "SNAPSHOT_EVIDENCE":
			e.snapshotEvidenceByRule(ctx, rule, saved, targetDeviceID, action.WindowMinutes, now)
		case "CAPTURE_CAMERA_SNAPSHOT":
			if !snapshotStarted {
				e.captureCameraSnapshotByRule(rule, saved)
			}
		case "RECORD_CAMERA_CLIP":
			e.recordCameraClipByRule(rule, saved, int(action.DurationSeconds))
		case "LOCATE_FLOORPLAN":
			loc := saved.Location
			if targetDeviceID != "" && targetDeviceID != msg.DeviceID {
				loc = e.alarmLocation(ctx, msg.TenantID, targetDeviceID, "")
			}
			if loc != nil {
				floorID = loc.FloorID
				pointID = loc.PointID
			}
		}
		event := model.UIActionEvent{
			ID:          idgen.Prefixed("ui_action"),
			TenantID:    msg.TenantID,
			RuleID:      rule.ID,
			AlarmID:     saved.ID,
			DeviceID:    msg.DeviceID,
			FloorID:     floorID,
			PointID:     pointID,
			Action:      action,
			TriggeredAt: now,
		}
		e.recordUIAction(event)
		actionPayload, _ := json.Marshal(event)
		e.publishEvent(ctx, model.TopicUIAction, event.ID, fmt.Sprintf("/iot/ui-action/%s", msg.TenantID), actionPayload)
	}
}

func (e *Engine) disableDeviceByRule(ctx context.Context, tenantID, deviceID string, rule model.AlarmRule) {
	dev, err := e.Repo.GetManagedDevice(ctx, tenantID, deviceID)
	if err != nil {
		if e.Log != nil {
			e.Log.Warn("rule action disable device skipped: device not found", "tenantId", tenantID, "deviceId", deviceID, "ruleId", rule.ID, "err", err)
		}
		return
	}
	if strings.EqualFold(dev.Status, "DISABLED") {
		return
	}
	dev.Status = "DISABLED"
	dev.UpdatedAt = e.Clock.Now().UnixMilli()
	if err := e.Repo.SaveManagedDevice(ctx, dev); err != nil {
		if e.Log != nil {
			e.Log.Warn("rule action disable device failed", "tenantId", tenantID, "deviceId", deviceID, "ruleId", rule.ID, "err", err)
		}
		return
	}
	if err := e.MarkGatewayAndChildrenDisabled(ctx, dev); err != nil && e.Log != nil {
		e.Log.Warn("rule action mark device disabled failed", "tenantId", tenantID, "deviceId", deviceID, "ruleId", rule.ID, "err", err)
	}
	e.RecordAudit(ctx, model.AuditLog{
		TenantID:   tenantID,
		Actor:      "rule:" + rule.ID,
		Action:     "rule.action.disable_device",
		TargetType: "device",
		TargetID:   deviceID,
		Details:    map[string]any{"ruleId": rule.ID, "ruleName": rule.Name},
		CreatedAt:  e.Clock.Now().UnixMilli(),
	})
}

func (e *Engine) silenceDeviceByRule(ctx context.Context, tenantID, deviceID string, rule model.AlarmRule, durationMinutes, now int64) {
	dev, err := e.Repo.GetManagedDevice(ctx, tenantID, deviceID)
	if err != nil {
		if e.Log != nil {
			e.Log.Warn("rule action maintenance silence skipped: device not found", "tenantId", tenantID, "deviceId", deviceID, "ruleId", rule.ID, "err", err)
		}
		return
	}
	mins := durationMinutes
	if mins <= 0 {
		mins = 60
	}
	if mins > 7*24*60 {
		mins = 7 * 24 * 60
	}
	until := now + mins*60*1000
	if dev.MaintenanceUntil >= until {
		return
	}
	dev.MaintenanceUntil = until
	dev.MaintenanceReason = "规则联动静默：" + rule.Name
	dev.UpdatedAt = now
	if err := e.Repo.SaveManagedDevice(ctx, dev); err != nil {
		if e.Log != nil {
			e.Log.Warn("rule action maintenance silence failed", "tenantId", tenantID, "deviceId", deviceID, "ruleId", rule.ID, "err", err)
		}
		return
	}
	e.RecordAudit(ctx, model.AuditLog{
		TenantID:   tenantID,
		Actor:      "rule:" + rule.ID,
		Action:     "rule.action.maintenance_silence",
		TargetType: "device",
		TargetID:   deviceID,
		Details:    map[string]any{"ruleId": rule.ID, "ruleName": rule.Name, "durationMinutes": mins, "until": until},
		CreatedAt:  now,
	})
}

func (e *Engine) snapshotEvidenceByRule(ctx context.Context, rule model.AlarmRule, saved model.Alarm, targetDeviceID string, windowMinutes, now int64) {
	if e.Archive == nil || saved.ID == "" {
		return
	}
	if len(saved.Attachments) >= model.MaxAlarmAttachments {
		return
	}
	mins := windowMinutes
	if mins <= 0 {
		mins = 30
	}
	if mins > 7*24*60 {
		mins = 7 * 24 * 60
	}
	startMs := now - mins*60*1000
	snapshot := map[string]any{
		"capturedAt":    now,
		"windowMinutes": mins,
		"windowStart":   startMs,
		"windowEnd":     now,
		"rule": map[string]any{
			"id":          rule.ID,
			"name":        rule.Name,
			"alarmType":   rule.AlarmType,
			"level":       rule.Level,
			"description": rule.Description,
		},
		"alarm": map[string]any{
			"alarmId":          saved.ID,
			"deviceId":         saved.DeviceID,
			"deviceName":       saved.DeviceName,
			"status":           saved.Status,
			"content":          saved.Content,
			"firstTriggeredAt": saved.FirstTriggeredAt,
			"lastTriggeredAt":  saved.LastTriggeredAt,
			"triggerCount":     saved.TriggerCount,
			"location":         saved.Location,
		},
		"targetDeviceId": targetDeviceID,
	}
	if targetDeviceID != "" {
		if dev, err := e.Repo.GetManagedDevice(ctx, saved.TenantID, targetDeviceID); err == nil {
			snapshot["device"] = map[string]any{
				"id":        dev.ID,
				"name":      dev.Name,
				"productId": dev.ProductID,
				"status":    dev.Status,
				"tags":      dev.Tags,
			}
		}
		if st, err := e.Repo.GetDeviceState(ctx, saved.TenantID, targetDeviceID); err == nil {
			snapshot["deviceState"] = st
		}
		if recent, err := e.Repo.ListRecentDeviceMessages(ctx, saved.TenantID, []string{targetDeviceID}, 50); err == nil {
			snapshot["recentTelemetry"] = recent[targetDeviceID]
		}
		if raws, err := e.Repo.ListRawIndexes(ctx, ports.RawFilter{
			TenantID: saved.TenantID,
			DeviceID: targetDeviceID,
			Start:    startMs,
			End:      now,
			Limit:    50,
		}); err == nil {
			snapshot["rawMessageIndexes"] = raws
		}
	}
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return
	}
	data = append(data, '\n')
	digest := sha256.Sum256(data)
	attID := NewAlarmAttachmentID()
	devPart := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_").Replace(targetDeviceID)
	if devPart == "" {
		devPart = "device"
	}
	name := fmt.Sprintf("复盘证据_%s_%s.json", devPart, time.UnixMilli(now).Format("20060102_150405"))
	att := model.AlarmAttachment{
		ID:          attID,
		Name:        name,
		ContentType: "application/json",
		Size:        int64(len(data)),
		SHA256:      hex.EncodeToString(digest[:]),
	}
	key := model.AlarmAttachmentKey(saved.TenantID, saved.ID, attID)
	if _, err := e.Archive.PutObject(ctx, model.AlarmAttachmentBucket, key, bytes.NewReader(data), att.Size, att.ContentType); err != nil {
		if e.Log != nil {
			e.Log.Warn("rule action snapshot evidence store failed", "tenantId", saved.TenantID, "alarmId", saved.ID, "err", err)
		}
		return
	}
	if _, err := e.AddAlarmAttachment(ctx, saved.TenantID, saved.ID, att, "rule:"+rule.ID); err != nil {
		e.DeleteObjectLater(ctx, model.AlarmAttachmentBucket, key)
		if e.Log != nil {
			e.Log.Warn("rule action snapshot evidence attach failed", "tenantId", saved.TenantID, "alarmId", saved.ID, "err", err)
		}
	}
}

func (e *Engine) captureCameraSnapshotByRule(rule model.AlarmRule, saved model.Alarm) <-chan struct{} {
	if e.CaptureAlarmSnapshot == nil || saved.ID == "" {
		return nil
	}
	if len(saved.Attachments) >= model.MaxAlarmAttachments {
		return nil
	}
	key := saved.TenantID + "\x00" + saved.ID
	if _, loaded := e.snapshotInflight.LoadOrStore(key, struct{}{}); loaded {
		return nil
	}
	baseCtx := e.runCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer e.snapshotInflight.Delete(key)
		snapCtx, cancel := context.WithTimeout(baseCtx, 12*time.Second)
		defer cancel()
		if err := e.CaptureAlarmSnapshot(snapCtx, saved); err != nil && e.Log != nil {
			e.Log.Warn("rule action capture camera snapshot failed", "tenantId", saved.TenantID, "alarmId", saved.ID, "ruleId", rule.ID, "err", err)
		}
	}()
	return done
}

func (e *Engine) recordCameraClipByRule(rule model.AlarmRule, saved model.Alarm, seconds int) {
	if e.RecordAlarmClip == nil || saved.ID == "" {
		return
	}
	if len(saved.Attachments) >= model.MaxAlarmAttachments {
		return
	}
	if seconds <= 0 {
		seconds = 30
	}
	if seconds > 60 {
		seconds = 60
	}
	key := saved.TenantID + "\x00" + saved.ID
	if _, loaded := e.clipInflight.LoadOrStore(key, struct{}{}); loaded {
		return
	}
	baseCtx := e.runCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	go func() {
		defer e.clipInflight.Delete(key)
		clipCtx, cancel := context.WithTimeout(baseCtx, 15*time.Second)
		defer cancel()
		if err := e.RecordAlarmClip(clipCtx, saved, seconds); err != nil && e.Log != nil {
			e.Log.Warn("rule action record camera clip failed", "tenantId", saved.TenantID, "alarmId", saved.ID, "ruleId", rule.ID, "err", err)
		}
	}()
}

const (
	uiActionRetention    = 5 * time.Minute
	uiActionMaxPerTenant = 20
)

func (e *Engine) recordUIAction(event model.UIActionEvent) {
	cutoff := e.Clock.Now().Add(-uiActionRetention).UnixMilli()
	e.uiActionsMu.Lock()
	defer e.uiActionsMu.Unlock()
	if e.uiActions == nil {
		e.uiActions = map[string][]model.UIActionEvent{}
	}
	list := e.uiActions[event.TenantID]
	kept := list[:0]
	for _, item := range list {
		if item.TriggeredAt >= cutoff {
			kept = append(kept, item)
		}
	}
	kept = append(kept, event)
	if len(kept) > uiActionMaxPerTenant {
		kept = append([]model.UIActionEvent(nil), kept[len(kept)-uiActionMaxPerTenant:]...)
	}
	e.uiActions[event.TenantID] = kept
}

// RecentUIActions 返回租户近期的规则 UI 联动动作，使前端在未部署可选 MQTT broker 时
// 也能通过 HTTP 轮询接收 OPEN_PAGE 等联动指令，并兼容基于 PostgreSQL 的 worker/api 拆分部署。
func (e *Engine) RecentUIActions(ctx context.Context, tenantID string) []model.UIActionEvent {
	cutoff := e.Clock.Now().Add(-uiActionRetention).UnixMilli()
	if reader, ok := e.Repo.(interface {
		RecentUIActions(context.Context, string, int64, int) ([]model.UIActionEvent, error)
	}); ok {
		if items, err := reader.RecentUIActions(ctx, tenantID, cutoff, uiActionMaxPerTenant); err == nil {
			return items
		}
	}
	e.uiActionsMu.RLock()
	defer e.uiActionsMu.RUnlock()
	list := e.uiActions[tenantID]
	if len(list) == 0 {
		return nil
	}
	out := make([]model.UIActionEvent, 0, len(list))
	for _, item := range list {
		if item.TriggeredAt >= cutoff {
			out = append(out, item)
		}
	}
	return out
}

const alarmRecoveryBatchSize = 200

func (e *Engine) recoverAlarm(ctx context.Context, tenant, alarmID string, match func(model.Alarm) bool) (model.Alarm, bool, error) {
	a, written, err := e.mutateAlarmWithOutbox(ctx, tenant, alarmID, func(a *model.Alarm) (bool, []model.OutboxEvent, error) {
		// 每次版本冲突重试都按最新触发时间判断，避免覆盖并发收到的新告警。
		if (a.Status != "ACTIVE" && a.Status != "ACKED") || (match != nil && !match(*a)) {
			return false, nil, nil
		}
		a.Status = "RECOVERED"
		a.RecoveredAt = e.Clock.Now().UnixMilli()
		return true, []model.OutboxEvent{model.AlarmRecoveredEvent(*a)}, nil
	})
	if err != nil || !written {
		return a, false, err
	}
	e.publishRealtime(ctx, model.TopicAlarmRecovered, a.MQTTTopic("recovered"), mustJSON(a))
	return a, true, nil
}

func (e *Engine) recoverMatchingAlarms(ctx context.Context, filter ports.AlarmFilter, match func(model.Alarm) bool, onRecovered func(model.Alarm)) error {
	if filter.Limit <= 0 {
		filter.Limit = alarmRecoveryBatchSize
	}
	offset := 0
	for {
		page := filter
		page.Offset = offset
		alarms, err := e.Repo.ListAlarms(ctx, page)
		if err != nil {
			return err
		}
		if len(alarms) == 0 {
			return nil
		}
		removed := false
		for _, listed := range alarms {
			if match != nil && !match(listed) {
				continue
			}
			alarm, written, err := e.recoverAlarm(ctx, listed.TenantID, listed.ID, match)
			if err != nil {
				return err
			}
			// 详情可能包含摘要中没有的时间信息，跳过的记录仍占据当前页。
			removed = removed || written || (alarm.Status != "ACTIVE" && alarm.Status != "ACKED")
			if written && onRecovered != nil {
				onRecovered(alarm)
			}
		}
		if !removed {
			if len(alarms) < filter.Limit {
				return nil
			}
			offset += len(alarms)
			continue
		}
		if offset == 0 && len(alarms) < filter.Limit {
			return nil
		}
		offset = 0
	}
}

func (e *Engine) recoverOpenAlarms(ctx context.Context, base ports.AlarmFilter, match func(model.Alarm) bool) error {
	recovered := false
	defer func() {
		if recovered {
			if e.SubmitRaw != nil {
				e.wakeOutbox()
			} else {
				e.flushOutbox(ctx)
			}
		}
	}()
	base.Summary = true
	base.Limit = alarmRecoveryBatchSize
	// 已确认告警仍属于未关闭告警：恢复报文必须像处理直报与部件告警一样将其恢复，
	// 否则设备状态会一直滞留在 ALARM。
	for _, status := range []string{"ACTIVE", "ACKED"} {
		filter := base
		filter.Status = status
		if err := e.recoverMatchingAlarms(ctx, filter, match, func(model.Alarm) { recovered = true }); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) recoverRuleAlarm(ctx context.Context, rule model.AlarmRule, msg model.StandardMessage) error {
	return e.recoverOpenAlarms(ctx, ports.AlarmFilter{
		TenantID: msg.TenantID,
		DeviceID: msg.DeviceID,
		RuleID:   rule.ID,
	}, func(listed model.Alarm) bool {
		return listed.RuleID == rule.ID && msg.Timestamp >= listed.TriggerMessageTime()
	})
}

// DeleteRule 删除规则并关闭该规则已无法再自动恢复的活动告警，历史告警记录予以保留。
//
// 每一步均保持可重试收敛的状态：先停用规则避免产生新告警，在规则仍存在时恢复其关联告警，
// 最后再一并删除规则及其持续时长计时记录。
func (e *Engine) DeleteRule(ctx context.Context, tenant, ruleID string) error {
	rules, err := e.Repo.ListRules(ctx, tenant)
	if err != nil {
		return err
	}
	index := slices.IndexFunc(rules, func(r model.AlarmRule) bool { return r.ID == ruleID })
	if index < 0 {
		return model.ErrNotFound
	}
	if rule := rules[index]; rule.Enabled {
		rule.Enabled = false
		if err = e.Repo.SaveRule(ctx, rule); err != nil {
			return err
		}
	}
	e.RulesChanged(tenant)
	if err = e.closeRuleAlarms(ctx, tenant, ruleID); err != nil {
		return err
	}
	defer e.RulesChanged(tenant)
	return e.Repo.DeleteRule(ctx, tenant, ruleID)
}

// DisableRule 在停用规则前清除其持续时长状态并关闭活动/已确认告警，历史告警记录予以保留。
func (e *Engine) DisableRule(ctx context.Context, tenant, ruleID string) error {
	defer e.RulesChanged(tenant)
	if err := e.Repo.DeleteRulePendings(ctx, tenant, ruleID); err != nil {
		return err
	}
	return e.closeRuleAlarms(ctx, tenant, ruleID)
}

func (e *Engine) closeRuleAlarms(ctx context.Context, tenant, ruleID string) error {
	const batchSize = 1000
	affectedDevices := make(map[string]struct{})
	defer func() {
		if len(affectedDevices) > 0 {
			if e.SubmitRaw != nil {
				e.wakeOutbox()
			} else {
				e.flushOutbox(ctx)
			}
		}
	}()
	externalPrefix := ruleID + ":external:"
	for _, status := range []string{"ACTIVE", "ACKED"} {
		filters := []ports.AlarmFilter{
			{TenantID: tenant, Status: status, RuleID: ruleID, Summary: true, Limit: batchSize},
			{TenantID: tenant, Status: status, RuleIDPrefix: externalPrefix, Summary: true, Limit: batchSize},
		}
		for _, filter := range filters {
			err := e.recoverMatchingAlarms(ctx, filter, func(listed model.Alarm) bool {
				return listed.RuleID == ruleID || strings.HasPrefix(listed.RuleID, externalPrefix)
			}, func(alarm model.Alarm) {
				affectedDevices[alarm.DeviceID] = struct{}{}
			})
			if err != nil {
				return err
			}
		}
	}
	for deviceID := range affectedDevices {
		if err := e.syncDeviceBusinessStatus(ctx, tenant, "", deviceID); err != nil {
			return err
		}
	}
	return nil
}

// CloseFlowAlarms 在联动流停用、删除或移除告警动作节点时自动恢复关联未关闭告警并重算设备状态。
func (e *Engine) CloseFlowAlarms(ctx context.Context, tenant, flowID string, nodeIDs ...string) error {
	if e == nil || e.Repo == nil || tenant == "" || flowID == "" {
		return nil
	}
	if len(nodeIDs) > 0 {
		for _, nodeID := range nodeIDs {
			if nodeID == "" {
				continue
			}
			if err := e.closeRuleAlarms(ctx, tenant, "flow_"+flowID+"_"+nodeID); err != nil {
				return err
			}
		}
		return nil
	}
	const batchSize = 1000
	prefix := "flow_" + flowID + "_"
	affectedDevices := make(map[string]struct{})
	defer func() {
		if len(affectedDevices) > 0 {
			if e.SubmitRaw != nil {
				e.wakeOutbox()
			} else {
				e.flushOutbox(ctx)
			}
		}
	}()
	for _, status := range []string{"ACTIVE", "ACKED"} {
		err := e.recoverMatchingAlarms(ctx, ports.AlarmFilter{
			TenantID:     tenant,
			Status:       status,
			RuleIDPrefix: prefix,
			Summary:      true,
			Limit:        batchSize,
		}, func(listed model.Alarm) bool {
			return strings.HasPrefix(listed.RuleID, prefix)
		}, func(alarm model.Alarm) {
			affectedDevices[alarm.DeviceID] = struct{}{}
		})
		if err != nil {
			return err
		}
	}
	for deviceID := range affectedDevices {
		if err := e.syncDeviceBusinessStatus(ctx, tenant, "", deviceID); err != nil {
			return err
		}
	}
	return nil
}

type flowHopKey struct{}

// ApplyFlowAlarm shares the ordinary alarm lifecycle, including maintenance
// suppression. Delayed executions recheck the device before raising an alarm.
func (e *Engine) ApplyFlowAlarm(ctx context.Context, hops int, r model.AlarmRule, m model.StandardMessage, recovering bool) (model.Alarm, error) {
	if recovering {
		if err := e.recoverRuleAlarm(ctx, r, m); err != nil {
			return model.Alarm{}, err
		}
		return model.Alarm{}, e.syncDeviceBusinessStatus(ctx, m.TenantID, m.ProductID, m.DeviceID)
	}
	d, disabled, err := e.pipelineDevice(ctx, m)
	if err != nil {
		return model.Alarm{}, err
	}
	var nowMs int64
	if e.Clock != nil {
		nowMs = e.Clock.Now().UnixMilli()
	}
	if disabled || (nowMs > 0 && d.MaintenanceUntil > nowMs) {
		return model.Alarm{}, nil
	}
	a, _, err := e.raiseRuleAlarm(context.WithValue(ctx, flowHopKey{}, hops+1), r, m)
	return a, err
}
