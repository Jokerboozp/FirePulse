package core

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"iot-platform/internal/idgen"
	"iot-platform/internal/logkey"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func (e *Engine) nowMilli() int64 {
	if e.Clock != nil {
		return e.Clock.Now().UnixMilli()
	}
	return time.Now().UnixMilli()
}

// DeviceOrGatewayDisabled 判断设备自身或其所属主网关是否处于 DISABLED 状态。
func (e *Engine) DeviceOrGatewayDisabled(ctx context.Context, tenant, deviceID string) bool {
	_, disabled, _ := e.loadManagedDeviceDisabled(ctx, tenant, deviceID)
	return disabled
}

func (e *Engine) loadManagedDeviceDisabled(ctx context.Context, tenant, deviceID string) (model.ManagedDevice, bool, error) {
	if e.Repo == nil || tenant == "" || deviceID == "" {
		return model.ManagedDevice{}, false, model.ErrNotFound
	}
	dev, err := e.Repo.GetManagedDevice(ctx, tenant, deviceID)
	if err != nil {
		return model.ManagedDevice{}, false, err
	}
	if dev.Status == "DISABLED" {
		return dev, true, nil
	}
	if dev.GatewayID != "" {
		if gw, gwErr := e.Repo.GetManagedDevice(ctx, tenant, dev.GatewayID); gwErr == nil && gw.Status == "DISABLED" {
			return dev, true, nil
		}
	}
	return dev, false, nil
}

// MarkDeviceDisabled 将已停用设备（或已停用网关下的子设备）强制置为 OFFLINE/DISCONNECTED，
// 不受历史未关闭告警的影响。
func (e *Engine) MarkDeviceDisabled(ctx context.Context, tenant, productID, deviceID, reason string) error {
	if e == nil || e.Repo == nil || tenant == "" || deviceID == "" {
		return nil
	}
	unlock := e.lockDeviceState(tenant, deviceID)
	before, after, written, err := e.markDeviceDisabledLocked(ctx, tenant, productID, deviceID, reason)
	unlock()
	if err == nil && written {
		e.publishStateChange(ctx, before, after)
	}
	return err
}

// markDeviceDisabledLocked 在调用方已持有 lockDeviceState(tenant, deviceID) 时更新停用设备状态。
// 调用方必须先释放锁再调用 publishStateChange，避免 MQTT 回环消息重入同一桶锁导致死锁。
func (e *Engine) markDeviceDisabledLocked(ctx context.Context, tenant, productID, deviceID, reason string) (before, after model.DeviceState, written bool, err error) {
	now := e.nowMilli()
	if reason == "" {
		reason = "设备已停用"
	}
	return e.mutateDeviceState(ctx, tenant, deviceID, func(current *model.DeviceState, found bool) (bool, error) {
		if found &&
			current.BusinessStatus == "OFFLINE" &&
			current.ConnectionStatus == "DISCONNECTED" &&
			current.StatusSource == "DEVICE_DISABLED" {
			return false, nil
		}
		if !found {
			*current = model.DeviceState{
				TenantID:  tenant,
				ProductID: productID,
				DeviceID:  deviceID,
			}
		} else if current.ProductID == "" {
			current.ProductID = productID
		}
		current.ConnectionStatus = "DISCONNECTED"
		current.DataStatus = "SILENT"
		current.BusinessStatus = "OFFLINE"
		current.LastDisconnectAt = now
		current.OfflineAt = now
		current.OfflineDetectedAt = now
		current.OfflineRetryAt = 0
		current.StatusSource = "DEVICE_DISABLED"
		current.Reason = reason
		return true, nil
	})
}

// MarkGatewayAndChildrenDisabled 将设备置为离线；若该设备为主网关，则级联将其下全部子设备置为离线。
func (e *Engine) MarkGatewayAndChildrenDisabled(ctx context.Context, dev model.ManagedDevice) error {
	if err := e.MarkDeviceDisabled(ctx, dev.TenantID, dev.ProductID, dev.ID, "设备已停用"); err != nil {
		return err
	}
	if !dev.IsGateway() || e.Repo == nil {
		return nil
	}
	for offset := 0; ; {
		children, total, err := e.Repo.ListManagedDeviceChildren(ctx, dev.TenantID, dev.ID, 100, offset)
		if err != nil {
			return err
		}
		for _, child := range children {
			if err := e.MarkDeviceDisabled(ctx, dev.TenantID, child.ProductID, child.ID, "所属主设备已停用"); err != nil {
				return err
			}
		}
		offset += len(children)
		if len(children) == 0 || offset >= total {
			break
		}
	}
	return nil
}

func (e *Engine) touchState(ctx context.Context, msg model.StandardMessage) error {
	if e.DeviceOrGatewayDisabled(ctx, msg.TenantID, msg.DeviceID) {
		return nil
	}
	unlock := e.lockDeviceState(msg.TenantID, msg.DeviceID)
	before, after, written, err := e.mutateDeviceState(ctx, msg.TenantID, msg.DeviceID, func(state *model.DeviceState, found bool) (bool, error) {
		if !found {
			state.ReportIntervalSec, state.OfflineToleranceSec = e.deviceTiming(ctx, msg.TenantID, msg.ProductID, msg.DeviceID)
		}
		return nextMessageState(state, found, msg, false, false), nil
	})
	unlock()
	if err == nil && written {
		e.publishStateChange(ctx, before, after)
	}
	return err
}

// nextMessageState 将一条已处理消息应用到设备状态，并返回是否需要持久化。
// 当 reconcile 为 true 时，业务状态会根据设备是否存在未关闭告警进行校准。
func nextMessageState(state *model.DeviceState, found bool, msg model.StandardMessage, reconcile, open bool) bool {
	if !found {
		interval, tolerance := state.ReportIntervalSec, state.OfflineToleranceSec
		if interval <= 0 {
			interval, tolerance = model.DefaultReportIntervalSec, model.DefaultOfflineToleranceSec
		}
		*state = model.DeviceState{TenantID: msg.TenantID, ProductID: msg.ProductID, DeviceID: msg.DeviceID, ReportIntervalSec: interval, OfflineToleranceSec: tolerance, ConnectionStatus: "UNKNOWN"}
	}
	// 迟到的重传报文仍会归档，但不得回退当前设备状态。
	late := msg.Timestamp < state.LastSeenAt
	if late && !reconcile {
		return false
	}
	previous := *state
	old := state.BusinessStatus
	state.OfflineRetryAt = 0
	state.DataStatus = "ACTIVE"
	if msg.MessageType == model.AlarmReport || strings.EqualFold(old, "ALARM") {
		state.BusinessStatus = "ALARM"
	} else {
		state.BusinessStatus = "ONLINE"
		state.Reason = ""
	}
	state.LastSeenAt = msg.Timestamp
	state.LastMessageID = msg.MessageID
	state.StatusSource = "RAW_MESSAGE"
	if msg.MessageType == model.StateChange {
		if status, ok := msg.Properties["connectionStatus"].(string); ok && (status == "CONNECTED" || status == "DISCONNECTED" || status == "UNKNOWN") {
			state.ConnectionStatus = status
			if status == "CONNECTED" {
				state.LastConnectAt = msg.Timestamp
			} else if status == "DISCONNECTED" {
				state.LastDisconnectAt = msg.Timestamp
			}
		}
	}
	if late {
		*state = previous
	}
	if reconcile {
		if open {
			state.BusinessStatus = "ALARM"
			state.StatusSource = "ACTIVE_ALARM"
			state.Reason = "存在活动告警"
		} else if !late || state.BusinessStatus == "ALARM" {
			state.BusinessStatus = "ONLINE"
			state.StatusSource = "RAW_MESSAGE"
			state.Reason = ""
		}
	}
	return true
}

func (e *Engine) syncDeviceBusinessStatus(ctx context.Context, tenant, product, device string) error {
	if e.DeviceOrGatewayDisabled(ctx, tenant, device) {
		return e.MarkDeviceDisabled(ctx, tenant, product, device, "设备已停用")
	}
	unlock := e.lockDeviceState(tenant, device)
	before, after, written, err := e.mutateDeviceState(ctx, tenant, device, func(state *model.DeviceState, found bool) (bool, error) {
		if !found {
			return false, nil
		}
		open, err := e.Repo.HasOpenAlarm(ctx, tenant, device)
		if err != nil {
			return false, err
		}
		nextStatus, source, reason := "ONLINE", "RAW_MESSAGE", ""
		if open {
			nextStatus, source, reason = "ALARM", "ACTIVE_ALARM", "存在活动告警"
		} else if state.DataStatus == "SILENT" || (state.OfflineAt > 0 && state.LastSeenAt < state.OfflineAt) {
			nextStatus, source, reason = state.OfflineStatus(), "RAW_MESSAGE_TIMEOUT", ""
		}
		if state.ProductID == "" {
			state.ProductID = product
		}
		state.BusinessStatus, state.StatusSource, state.Reason = nextStatus, source, reason
		return true, nil
	})
	unlock()
	if err == nil && written {
		e.publishStateChange(ctx, before, after)
	}
	return err
}

func (e *Engine) handleState(ctx context.Context, b []byte) error {
	var state model.DeviceState
	if err := json.Unmarshal(b, &state); err == nil && state.DeviceID != "" {
		return e.UpdateDeviceState(ctx, state)
	}
	var msg model.StandardMessage
	if err := json.Unmarshal(b, &msg); err != nil {
		return model.Permanent(err)
	}
	return e.touchState(ctx, msg)
}

func (e *Engine) UpdateDeviceState(ctx context.Context, state model.DeviceState) error {
	unlock := e.lockDeviceState(state.TenantID, state.DeviceID)
	before, after, written, err := e.updateDeviceStateLocked(ctx, state)
	unlock()
	if err == nil && written {
		e.publishStateChange(ctx, before, after)
	}
	return err
}

// updateDeviceStateLocked 将入参状态合并到已持久化状态中（入参为零值时保留既有时序与标识字段，
// 并尊重未关闭告警），通过版本号校验抵御并发写入。
// 调用方必须持有 lockDeviceState(state.TenantID, state.DeviceID)。
func (e *Engine) updateDeviceStateLocked(ctx context.Context, state model.DeviceState) (model.DeviceState, model.DeviceState, bool, error) {
	if e.DeviceOrGatewayDisabled(ctx, state.TenantID, state.DeviceID) {
		return e.markDeviceDisabledLocked(ctx, state.TenantID, state.ProductID, state.DeviceID, "设备已停用")
	}
	return e.mutateDeviceState(ctx, state.TenantID, state.DeviceID, func(current *model.DeviceState, found bool) (bool, error) {
		if found {
			// 陈旧快照不得回退最新上报时间或覆盖已更新的业务状态。
			if state.LastSeenAt > 0 && state.LastSeenAt < current.LastSeenAt {
				return false, nil
			}
			latestConnAt := max(current.LastConnectAt, current.LastDisconnectAt)
			if state.LastSeenAt == 0 &&
				((state.LastConnectAt > 0 && state.LastConnectAt < latestConnAt) ||
					(state.LastDisconnectAt > 0 && state.LastDisconnectAt < latestConnAt)) {
				return false, nil
			}
		}
		next := state
		if found {
			next.ProductID = cmp.Or(next.ProductID, current.ProductID)
			next.LastSeenAt = max(next.LastSeenAt, current.LastSeenAt)
			next.LastMessageID = cmp.Or(next.LastMessageID, current.LastMessageID)
			next.ReportIntervalSec = cmp.Or(next.ReportIntervalSec, current.ReportIntervalSec)
			next.OfflineToleranceSec = cmp.Or(next.OfflineToleranceSec, current.OfflineToleranceSec)
			next.OfflineAt = max(next.OfflineAt, current.OfflineAt)
			next.OfflineDetectedAt = max(next.OfflineDetectedAt, current.OfflineDetectedAt)
			next.OfflineRetryAt = cmp.Or(next.OfflineRetryAt, current.OfflineRetryAt)
			next.DataStatus = cmp.Or(next.DataStatus, current.DataStatus)
			next.ConnectionStatus = cmp.Or(next.ConnectionStatus, current.ConnectionStatus)
			next.LastConnectAt = max(next.LastConnectAt, current.LastConnectAt)
			next.LastDisconnectAt = max(next.LastDisconnectAt, current.LastDisconnectAt)
			next.BusinessStatus = cmp.Or(next.BusinessStatus, current.BusinessStatus)
		}
		open, err := e.Repo.HasOpenAlarm(ctx, state.TenantID, state.DeviceID)
		if err != nil {
			return false, err
		}
		if open {
			next.BusinessStatus = "ALARM"
			next.StatusSource = "ACTIVE_ALARM"
			next.Reason = "存在活动告警"
		} else if strings.EqualFold(next.BusinessStatus, "ALARM") {
			// 无未关闭告警时，延迟到达或回环的 ALARM 快照不得把设备改回 ALARM。
			if next.DataStatus == "SILENT" || (next.OfflineAt > 0 && next.LastSeenAt < next.OfflineAt) {
				next.BusinessStatus = next.OfflineStatus()
				next.StatusSource = "RAW_MESSAGE_TIMEOUT"
			} else {
				next.BusinessStatus = "ONLINE"
				next.StatusSource = cmp.Or(current.StatusSource, "RAW_MESSAGE")
			}
			next.Reason = ""
		}
		if found {
			prev := *current
			prev.Version = 0
			cmpNext := next
			cmpNext.Version = 0
			if prev == cmpNext {
				return false, nil
			}
		}
		*current = next
		return true, nil
	})
}

// ScanOffline 将超时静默设备标记为离线。每台设备都会在带版本校验的写入内基于最新状态重新判定，
// 确保列表查询之后才到达的新上报不会被陈旧快照覆盖。
func (e *Engine) ScanOffline(ctx context.Context) error {
	now := e.Clock.Now().UnixMilli()
	for ctx.Err() == nil {
		// 仅分批读取已到达离线检查时刻的设备。
		states, err := e.Repo.ListOfflineDue(ctx, now, offlineScanBatch)
		if err != nil {
			return err
		}
		writtenAny := false
		for _, listed := range states {
			if ctx.Err() != nil {
				break
			}
			unlock := e.lockDeviceState(listed.TenantID, listed.DeviceID)
			var tryOfflineAlarm bool
			before, after, written, err := e.mutateDeviceState(ctx, listed.TenantID, listed.DeviceID, func(s *model.DeviceState, found bool) (bool, error) {
				tryOfflineAlarm = false
				check := s.OfflineCheckAt()
				if !found || check == 0 || check >= now {
					return false, nil
				}
				deadline := s.OfflineDeadline()
				dev, disabled, devErr := e.loadManagedDeviceDisabled(ctx, s.TenantID, s.DeviceID)
				if disabled {
					if s.BusinessStatus == "OFFLINE" && s.ConnectionStatus == "DISCONNECTED" && s.DataStatus == "SILENT" && s.StatusSource == "DEVICE_DISABLED" && s.OfflineRetryAt == 0 {
						return false, nil
					}
					s.ConnectionStatus = "DISCONNECTED"
					s.DataStatus = "SILENT"
					s.BusinessStatus = "OFFLINE"
					s.OfflineAt = deadline
					s.OfflineDetectedAt = now
					s.OfflineRetryAt = 0
					s.StatusSource = "DEVICE_DISABLED"
					if s.Reason == "" {
						s.Reason = "设备已停用"
					}
					return true, nil
				}
				offlineStatus := s.OfflineStatus()
				hasAlarm := strings.EqualFold(s.BusinessStatus, "ALARM")
				if !hasAlarm {
					var alarmErr error
					hasAlarm, alarmErr = e.Repo.HasOpenAlarm(ctx, s.TenantID, s.DeviceID)
					if alarmErr != nil {
						return false, alarmErr
					}
				}
				if hasAlarm && s.DataStatus == "SILENT" && s.OfflineAt == deadline && (s.OfflineRetryAt == 0 || s.OfflineRetryAt >= now) {
					return false, nil
				}
				s.DataStatus = "SILENT"
				s.OfflineAt = deadline
				s.OfflineDetectedAt = now
				s.OfflineRetryAt = 0
				if hasAlarm {
					s.BusinessStatus = "ALARM"
					if s.StatusSource == "" {
						s.StatusSource = "ACTIVE_ALARM"
					}
				} else {
					s.BusinessStatus = offlineStatus
					s.StatusSource = "RAW_MESSAGE_TIMEOUT"
				}
				if !hasAlarm && offlineStatus == "OFFLINE" {
					if devErr != nil && !errors.Is(devErr, model.ErrNotFound) {
						return false, devErr
					}
					if devErr == nil {
						if dev.MaintenanceUntil > now {
							s.OfflineRetryAt = dev.MaintenanceUntil
						}
						gwOffline, gwErr := e.parentGatewayOffline(ctx, s.TenantID, dev)
						if gwErr != nil {
							return false, gwErr
						}
						if gwOffline {
							s.Reason = "所属主设备离线"
							// 主网关恢复后仍需复查该子设备是否已上线，避免持续静默的子设备永远跳过离线扫描。
							recheckWindow := min(max((s.ReportIntervalSec+s.OfflineToleranceSec)*1000, 60_000), 5*60*1000)
							if retryAt := now + recheckWindow; s.OfflineRetryAt < retryAt {
								s.OfflineRetryAt = retryAt
							}
						} else if s.Reason == "所属主设备离线" {
							s.Reason = ""
						}
					} else if s.Reason == "所属主设备离线" {
						s.Reason = ""
					}
					if s.OfflineRetryAt == 0 && s.Reason != "所属主设备离线" && s.ProductID != "" {
						product, prodErr := e.cachedProduct(ctx, s.TenantID, s.ProductID)
						if (prodErr != nil && !errors.Is(prodErr, model.ErrNotFound)) || (prodErr == nil && product.OfflineAlarmEnabled) {
							// 在创建离线告警前先持久化重试截止时间，防止长时间存储故障导致 OfflineCheckAt() == 0。
							s.OfflineRetryAt = now + 30000
							tryOfflineAlarm = true
						}
					}
				} else if s.Reason == "所属主设备离线" {
					s.Reason = ""
				}
				return true, nil
			})
			if err == nil && written && tryOfflineAlarm {
				if alarmErr := e.maybeRaiseOfflineAlarm(ctx, after, now); alarmErr != nil {
					if e.Log != nil {
						e.Log.Warn("raise offline timeout alarm failed; retry already scheduled", logkey.Tenant, after.TenantID, logkey.Device, after.DeviceID, "error", alarmErr)
					}
				} else {
					_, updated, retryCleared, clearErr := e.mutateDeviceState(ctx, after.TenantID, after.DeviceID, func(s *model.DeviceState, found bool) (bool, error) {
						if !found || s.Version != after.Version || s.OfflineRetryAt == 0 {
							return false, nil
						}
						s.OfflineRetryAt = 0
						return true, nil
					})
					if clearErr != nil && e.Log != nil {
						e.Log.Warn("clear offline timeout alarm retry failed", logkey.Tenant, after.TenantID, logkey.Device, after.DeviceID, "error", clearErr)
					}
					if retryCleared {
						after = updated
					}
				}
			}
			unlock()
			if err != nil {
				return err
			}
			if written {
				writtenAny = true
				e.publishStateChange(ctx, before, after)
			}
		}
		if len(states) < offlineScanBatch || !writtenAny {
			return nil
		}
	}
	return ctx.Err()
}

const offlineScanBatch = 1000

// parentGatewayOffline 判断子设备所属主网关是否已离线或静默，以便抑制冗余的子设备离线告警。
func (e *Engine) parentGatewayOffline(ctx context.Context, tenantID string, dev model.ManagedDevice) (bool, error) {
	if dev.DeviceRole != "CHILD" || dev.GatewayID == "" {
		return false, nil
	}
	gw, err := e.Repo.GetDeviceState(ctx, tenantID, dev.GatewayID)
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return gw.BusinessStatus == "OFFLINE" || gw.BusinessStatus == "SUSPECTED_OFFLINE" || gw.DataStatus == "SILENT", nil
}

// OfflineTimeoutRuleID 是产品级超时离线告警使用的内置虚拟规则 ID。
const OfflineTimeoutRuleID = "system:offline-timeout"

func (e *Engine) maybeRaiseOfflineAlarm(ctx context.Context, state model.DeviceState, now int64) error {
	if state.ProductID == "" || state.Reason == "所属主设备离线" {
		return nil
	}
	product, err := e.cachedProduct(ctx, state.TenantID, state.ProductID)
	if err != nil && !errors.Is(err, model.ErrNotFound) {
		return err
	}
	if !product.OfflineAlarmEnabled {
		return nil
	}
	level := strings.ToUpper(strings.TrimSpace(product.OfflineAlarmLevel))
	switch level {
	case "CRITICAL", "HIGH", "MEDIUM", "LOW":
	default:
		level = "MEDIUM"
	}
	a := model.Alarm{
		ID:               idgen.Prefixed("alarm"),
		TenantID:         state.TenantID,
		RuleID:           OfflineTimeoutRuleID,
		TriggerID:        fmt.Sprintf("offline_%s_%d", state.DeviceID, state.OfflineAt),
		DeviceID:         state.DeviceID,
		DeviceName:       e.alarmDeviceName(ctx, state.TenantID, state.DeviceID),
		AlarmType:        "DEVICE_OFFLINE",
		AlarmLevel:       level,
		Status:           "ACTIVE",
		Source:           "system",
		DeviceType:       state.ProductID,
		FirstTriggeredAt: now,
		LastTriggeredAt:  now,
		TriggerCount:     1,
		Content:          "设备超过心跳周期未上报，判定为超时离线",
		Details: map[string]any{
			"lastSeenAt":          state.LastSeenAt,
			"offlineAt":           state.OfflineAt,
			"reportIntervalSec":   state.ReportIntervalSec,
			"offlineToleranceSec": state.OfflineToleranceSec,
		},
	}
	a.Location = e.alarmLocation(ctx, state.TenantID, state.DeviceID, "")
	saved, created, err := e.Repo.UpsertAlarm(ctx, a)
	if err != nil {
		return err
	}
	if created {
		e.publishNewAlarm(ctx, saved)
		e.flushOutbox(ctx)
	}
	return nil
}

func (e *Engine) recoverOfflineTimeoutAlarms(ctx context.Context, tenant, deviceID string) error {
	return e.recoverOpenAlarms(ctx, ports.AlarmFilter{
		TenantID: tenant,
		DeviceID: deviceID,
		RuleID:   OfflineTimeoutRuleID,
	}, func(listed model.Alarm) bool {
		return listed.RuleID == OfflineTimeoutRuleID
	})
}
