package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"iot-platform/internal/model"
)

// processingLease 限制异常退出的 worker 持有的标准消息认领阻塞其他 worker 接管的时长。
const processingLease = 60 * time.Second

// casAttempts 限制单次读-改-写操作的乐观并发重试次数。
const casAttempts = 8

// claimStandard 为当前进程认领 msg。若另一存活 worker 正持有该消息
// （例如分区再均衡期间的原分区持有者），则等待其完成或租约过期，而不是并发处理。
func (e *Engine) claimStandard(ctx context.Context, msg model.StandardMessage) (model.StandardClaim, error) {
	deadline := time.Now().Add(processingLease + 10*time.Second)
	for {
		claim, err := e.Repo.ClaimStandardMessage(ctx, msg, e.Identity(), processingLease)
		if err != nil || !claim.Busy {
			return claim, err
		}
		if time.Now().After(deadline) {
			return claim, fmt.Errorf("standard message %s is still claimed by %s", msg.MessageID, claim.HeldBy)
		}
		e.count("standard_claim_wait_total")
		wait := min(max(claim.RetryAfter, 50*time.Millisecond), 5*time.Second)
		select {
		case <-ctx.Done():
			return claim, ctx.Err()
		case <-time.After(wait):
		}
	}
}

// mutateDeviceState 对最新持久化的设备状态执行 fn，并在期间无其他写入时提交；
// 发生并发冲突时重新读取并重试。fn 返回是否需要写入，方法返回变更前后的状态。
func (e *Engine) mutateDeviceState(ctx context.Context, tenant, device string, fn func(state *model.DeviceState, found bool) (bool, error)) (before, after model.DeviceState, written bool, err error) {
	for attempt := 0; attempt < casAttempts; attempt++ {
		current, getErr := e.Repo.GetDeviceStateFresh(ctx, tenant, device)
		found := getErr == nil
		if getErr != nil && !errors.Is(getErr, model.ErrNotFound) {
			return before, after, false, getErr
		}
		if !found {
			current = model.DeviceState{}
		}
		next := current
		write, fnErr := fn(&next, found)
		if fnErr != nil || !write {
			return current, current, false, fnErr
		}
		next.TenantID, next.DeviceID, next.Version = tenant, device, current.Version
		ok, writeErr := e.Repo.UpsertDeviceStateIf(ctx, next)
		if writeErr != nil {
			return current, current, false, writeErr
		}
		if ok {
			next.Version++
			return current, next, true, nil
		}
		e.count("device_state_conflict_total")
		backoff(ctx, attempt)
	}
	return before, after, false, fmt.Errorf("device %s state: %w", device, model.ErrConcurrentUpdate)
}

// mutateAlarmWithOutbox 在乐观并发控制下对最新持久化告警执行 fn，
// 并将返回的发件箱事件一并原子提交。
func (e *Engine) mutateAlarmWithOutbox(ctx context.Context, tenant, alarmID string, fn func(alarm *model.Alarm) (bool, []model.OutboxEvent, error)) (model.Alarm, bool, error) {
	for attempt := 0; attempt < casAttempts; attempt++ {
		current, err := e.Repo.GetAlarm(ctx, tenant, alarmID)
		if err != nil {
			return current, false, err
		}
		next := current
		write, events, err := fn(&next)
		if err != nil || !write {
			return current, false, err
		}
		next.Version = current.Version
		var ok bool
		if len(events) > 0 {
			ok, err = e.Repo.UpdateAlarmIfWithOutbox(ctx, next, events...)
		} else {
			ok, err = e.Repo.UpdateAlarmIf(ctx, next)
		}
		if err != nil {
			return current, false, err
		}
		if ok {
			next.Version++
			return next, true, nil
		}
		e.count("alarm_conflict_total")
		backoff(ctx, attempt)
	}
	return model.Alarm{}, false, fmt.Errorf("alarm %s: %w", alarmID, model.ErrConcurrentUpdate)
}

func backoff(ctx context.Context, attempt int) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Duration(attempt+1) * 5 * time.Millisecond):
	}
}

func (e *Engine) count(name string) {
	if e.Metrics != nil {
		e.Metrics.Inc(name)
	}
}

// publishStateChange 记录并发布发生变化的业务状态或连接状态。
// 实时 MQTT 推送采用有界超时且尽力而为的策略，避免阻塞的 broker 拖挂设备或模板管理请求。
func (e *Engine) publishStateChange(ctx context.Context, before, after model.DeviceState) {
	if before.BusinessStatus == after.BusinessStatus && before.ConnectionStatus == after.ConnectionStatus {
		return
	}
	_ = e.Repo.SaveDeviceStateEvent(ctx, after)
	if e.OnState != nil {
		if err := e.OnState(ctx, after); err != nil {
			e.Log.Warn("state flow", "error", err)
		}
	}
	if e.Realtime != nil {
		payload := mustJSON(after)
		pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = e.Realtime.Publish(pubCtx, fmt.Sprintf("/iot/device/state/%s/%s/%s", after.TenantID, after.ProductID, after.DeviceID), payload, 1, true)
	}
}
