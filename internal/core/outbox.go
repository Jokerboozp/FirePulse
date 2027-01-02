package core

import (
	"context"
	"time"

	"iot-platform/internal/model"
)

const outboxBatch = 100

// 分布式处理节点唤醒后台中继，单机在当前请求内投递。
func (e *Engine) dispatchOutbox(ctx context.Context) {
	if e.SubmitRaw != nil {
		e.wakeOutbox()
		return
	}
	e.flushOutbox(ctx)
}

// flushOutbox 发布随告警变更一并提交的发件箱事件。投递语义为至少一次，
// 消费端按告警与触发标识做幂等去重。若已有排空任务在运行，唤醒信号会让中继在本次结束后再执行一轮。
func (e *Engine) flushOutbox(ctx context.Context) {
	if e.Bus == nil {
		return
	}
	if !e.outboxMu.TryLock() {
		e.wakeOutbox()
		return
	}
	defer e.outboxMu.Unlock()
	for {
		n, err := e.Repo.DrainOutbox(ctx, outboxBatch, func(v model.OutboxEvent) error {
			return e.Bus.Publish(ctx, v.Topic, v.Key, v.Payload)
		})
		if err != nil {
			if ctx.Err() == nil && e.Log != nil {
				e.Log.Warn("publish outbox events", "error", err)
			}
			return
		}
		if n == outboxBatch {
			continue
		}
		select {
		case <-e.outboxWake:
			continue
		default:
			return
		}
	}
}

func (e *Engine) wakeOutbox() {
	select {
	case e.outboxWake <- struct{}{}:
	default:
	}
}

// StartOutboxRelay 启动后台发件箱中继，供分布式处理节点异步排空告警事件。
func (e *Engine) StartOutboxRelay(ctx context.Context) { go e.relayOutbox(ctx) }

// relayOutbox 定期重试因发布失败或进程重启而滞留的发件箱事件。
func (e *Engine) relayOutbox(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		e.flushOutbox(ctx)
		select {
		case <-ctx.Done():
			return
		case <-e.outboxWake:
		case <-ticker.C:
		}
	}
}
