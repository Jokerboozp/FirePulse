package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"iot-platform/internal/devicescope"
	"sync"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// eventSnapshotTTL 限制轮询告警与设备状态的最大陈旧时间。
// 每个已登录页面都会轮询 /api/v1/events，因此租户数据在窗口内按用户/访问版本只读一次；
// 鉴权过滤在分页之前生效。
const eventSnapshotTTL = 2 * time.Second
const eventSnapshotLimit = 100

// eventSnapshotViews 限制常驻快照视图上限：每个租户全设备用户共享一份，其余每个受限用户视图各占一份。
const eventSnapshotViews = 1024

type eventSnapshot struct {
	alarms     []model.Alarm
	states     []model.DeviceState
	stateTotal int
	// alarmRevs 与 stateRevs 保存各行版本号；seq 为快照加载时的租户版本号。
	alarmRevs []int64
	stateRevs []int64
	seq       int64
	err       error
	loadedAt  time.Time
	ready     chan struct{}
}

type eventSnapshots struct {
	mu        sync.Mutex
	tenants   map[string]*eventSnapshot
	now       func() time.Time
	revisions *eventRevisions
}

func newEventSnapshots() *eventSnapshots {
	return &eventSnapshots{tenants: map[string]*eventSnapshot{}, now: time.Now, revisions: newEventRevisions()}
}

// eventSnapshotStore 读取事件快照所需的告警与设备状态。
type eventSnapshotStore interface {
	ports.AlarmStore
	ports.DeviceStateStore
}

// snapshot 返回带行版本号的租户共享事件快照。
func (c *eventSnapshots) snapshot(ctx context.Context, repo eventSnapshotStore, tenant string, view ...string) (*eventSnapshot, error) {
	key := tenant
	if len(view) > 0 {
		key += "\x00" + view[0]
	}
	c.mu.Lock()
	entry := c.tenants[key]
	if entry != nil {
		select {
		case <-entry.ready:
			if entry.err == nil && c.now().Sub(entry.loadedAt) < eventSnapshotTTL {
				c.mu.Unlock()
				return entry, nil
			}
			entry = nil
		default:
		}
	}
	if entry == nil {
		entry = &eventSnapshot{ready: make(chan struct{})}
		// 限制常驻视图及其版本映射规模，优先淘汰最早加载完成的视图。
		for len(c.tenants) >= eventSnapshotViews {
			oldest, found := "", false
			var oldestAt time.Time
			for k, v := range c.tenants {
				select {
				case <-v.ready:
					if !found || v.loadedAt.Before(oldestAt) {
						oldest, oldestAt, found = k, v.loadedAt, true
					}
				default:
				}
			}
			if !found {
				c.mu.Unlock()
				return nil, errors.New("event snapshot capacity exhausted")
			}
			delete(c.tenants, oldest)
			c.revisions.mu.Lock()
			delete(c.revisions.tenants, oldest)
			c.revisions.mu.Unlock()
		}
		c.tenants[key] = entry
		c.mu.Unlock()
		// 该加载过程被多个请求共享，不得随首个调用方取消而中断。
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		entry.alarms, entry.states, entry.stateTotal, entry.err = loadEventSnapshot(loadCtx, repo, tenant)
		cancel()
		if entry.err == nil {
			entry.alarmRevs, entry.stateRevs, entry.seq = c.revisions.observe(key, entry.alarms, entry.states)
		}
		entry.loadedAt = c.now()
		close(entry.ready)
	} else {
		c.mu.Unlock()
	}
	select {
	case <-entry.ready:
		return entry, entry.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func loadEventSnapshot(ctx context.Context, repo eventSnapshotStore, tenant string) ([]model.Alarm, []model.DeviceState, int, error) {
	alarms, err := repo.ListAlarms(ctx, ports.AlarmFilter{TenantID: tenant, Status: "ACTIVE", Limit: eventSnapshotLimit, Summary: true})
	if err != nil {
		return nil, nil, 0, err
	}
	states, total, err := repo.ListDeviceStatesPage(ctx, tenant, eventSnapshotLimit, 0)
	if err != nil {
		return nil, nil, 0, err
	}
	// 事件负载仅作通知使用；完整详情仍由带权限校验的详情与分页列表接口提供。
	for i := range alarms {
		alarms[i].Details = nil
	}

	return alarms, states, total, nil
}

func scopedEventAlarms(ctx context.Context, tenant string, rows []model.Alarm) []model.Alarm {
	out := []model.Alarm{}
	for _, v := range rows {
		if devicescope.Allowed(ctx, tenant, v.DeviceID) {
			out = append(out, v)
		}
	}
	return out
}

func scopedEventStates(ctx context.Context, tenant string, rows []model.DeviceState) []model.DeviceState {
	out := []model.DeviceState{}
	for _, v := range rows {
		if devicescope.Allowed(ctx, tenant, v.DeviceID) {
			out = append(out, v)
		}
	}
	return out
}

func eventETag(body []byte) string {
	sum := sha256.Sum256(body)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}
