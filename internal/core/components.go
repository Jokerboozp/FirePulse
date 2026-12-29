package core

import (
	"context"
	"time"

	"iot-platform/internal/model"
)

// Components 控制当前进程启用哪些消费者与后台任务。
// 单体进程启用全部组件；拆分角色时各自启用对应的子集。
type Components struct {
	Parser    bool
	Processor bool
	Jobs      bool
	// OfflineScan 为设备离线扫描间隔（仅 jobs 角色生效）。
	OfflineScan time.Duration
	// DeviceSignals 为设备健康信号计算间隔（仅 jobs 角色生效）；
	// 该任务同时需要配置 Engine.DeviceSignals 和 Engine.TelemetryStats。
	DeviceSignals time.Duration
}

// AllComponents 返回单进程全量组件配置。
func AllComponents() Components {
	return Components{Parser: true, Processor: true, Jobs: true, OfflineScan: 30 * time.Second}
}

// Start 启动全部组件，与单体进程模式一致。
func (e *Engine) Start(ctx context.Context) error { return e.StartWith(ctx, AllComponents()) }

// StartWith 订阅所选消费者并启动所选后台任务。
// 后台任务以集群级单例运行：每个 jobs 进程为各任务竞争租约，
// 因此增加 jobs 副本只会增加热备节点，不会重复执行任务。
func (e *Engine) StartWith(ctx context.Context, c Components) error {
	e.runCtx = ctx
	type sub struct {
		topic, group string
		handler      func(context.Context, []byte) error
	}
	var subs []sub
	if c.Parser {
		subs = append(subs, sub{model.TopicRaw, model.GroupParser, e.handleRaw})
	}
	if c.Processor {
		subs = append(subs,
			sub{model.TopicDeviceBusiness, model.GroupProcessor, e.handleStandard},
			sub{model.TopicDeviceState, model.GroupState, e.handleState},
		)
	}
	// 告警事件仍会发布以供业务通知消费，但绝不自动触发 AI 分析；
	// 只有显式的运维接口才能启动分析任务。
	for _, s := range subs {
		if err := e.Bus.Subscribe(ctx, s.topic, s.group, s.handler); err != nil {
			return err
		}
	}
	if c.Processor || c.Jobs {
		// 发件箱记录采用 SKIP LOCKED 排空，因此每个 processor 或 jobs 副本都可安全中继。
		go e.relayOutbox(ctx)
	}
	if c.Jobs {
		interval := c.OfflineScan
		if interval <= 0 {
			interval = 30 * time.Second
		}
		e.RunSingleton(ctx, "raw-publish-retry", 5*time.Second, e.retryPendingRawOnce)
		e.RunSingleton(ctx, "offline-scan", interval, e.ScanOffline)
		if c.DeviceSignals > 0 && e.DeviceSignals != nil && e.TelemetryStats != nil {
			e.RunSingleton(ctx, "device-signals", c.DeviceSignals, e.ComputeDeviceSignalsOnce)
		}
	}
	return nil
}
