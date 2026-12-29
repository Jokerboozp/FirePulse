package core

import (
	"context"
	"errors"
	"time"

	"iot-platform/internal/auth"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// Deps 是进程注入到引擎中的外部依赖集合。
type Deps struct {
	RawStore             ports.RawMessageStore
	Metrics              interface{ Inc(string) }
	AIRuns               ports.AIRunStore
	AIConversations      ports.AIConversationStore
	DeviceSignals        ports.DeviceSignalStore
	TelemetryStats       ports.DeviceTelemetryStats
	SignalOptions        DeviceSignalOptions
	AI                   ports.AIClient
	AIWorkflows          ports.AIWorkflowRuntime
	MCPTokens            *auth.Manager
	BusinessRunTimeout   time.Duration
	ChatRunTimeout       time.Duration
	KB                   ports.KnowledgeBase
	KnowledgeReindex     *KnowledgeReindexer
	CaptureAlarmSnapshot func(ctx context.Context, alarm model.Alarm) error
	RecordAlarmClip      func(ctx context.Context, alarm model.Alarm, seconds int) error
}

// errInstalledLate 表示引擎启动后才调用 Install：后台读取协程会与字段写入产生数据竞争。
var errInstalledLate = errors.New("engine dependencies must be installed before the engine starts")

// Install 将 d 中的依赖注入引擎，必须在 StartWith 之前调用。
func (e *Engine) Install(d Deps) error {
	if e.runCtx != nil {
		return errInstalledLate
	}
	if d.RawStore != nil {
		e.RawStore = d.RawStore
	}
	e.Metrics = d.Metrics
	e.AIRuns, e.AIConversations = d.AIRuns, d.AIConversations
	e.DeviceSignals, e.TelemetryStats, e.SignalOptions = d.DeviceSignals, d.TelemetryStats, d.SignalOptions
	e.AI, e.AIWorkflows = d.AI, d.AIWorkflows
	e.MCPTokens = d.MCPTokens
	e.BusinessRunTimeout, e.ChatRunTimeout = d.BusinessRunTimeout, d.ChatRunTimeout
	e.KB, e.KnowledgeReindex = d.KB, d.KnowledgeReindex
	e.CaptureAlarmSnapshot = d.CaptureAlarmSnapshot
	e.RecordAlarmClip = d.RecordAlarmClip
	return nil
}
