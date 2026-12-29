package aiworkflow

import (
	"context"
	"errors"
	"strings"
	"time"

	"iot-platform/internal/metrics"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// AIRunMeta 描述单次运行的审计元数据；仅统计提示词字节数，不保存正文。
type AIRunMeta struct {
	TenantID, Actor, WorkflowID, PromptVersion, Model string
	InputBytes                                        int
	StartedAt                                         time.Time
}

// aiRunMetrics 由指标注册表实现；测试中使用的简易计数器只接收运行计数。
type aiRunMetrics interface {
	Add(string, uint64)
	Observe(string, float64)
}

// RecordAIRun 持久化运行记录并更新 AI 指标。记账失败只记日志，不影响本次运行结果。
func (e *Service) RecordAIRun(meta AIRunMeta, result ports.AIWorkflowResult, runErr error) {
	// 耗时与 StartedAt 统一使用系统墙钟时间，而非引擎时钟。
	now := time.Now()
	record := model.AIRunRecord{RunID: result.RunID, TenantID: meta.TenantID, Actor: meta.Actor, WorkflowID: meta.WorkflowID, PromptVersion: meta.PromptVersion,
		Model: meta.Model, InputBytes: meta.InputBytes, OutputBytes: len(result.Answer), Usage: result.Usage, UsageReported: result.UsageReported, ToolCalls: result.ToolCalls,
		DurationMs: max(0, now.Sub(meta.StartedAt).Milliseconds()), Status: AIRunStatus(runErr), StartedAt: meta.StartedAt.UnixMilli(), FinishedAt: now.UnixMilli()}
	if result.Model != "" {
		record.Model = result.Model
	}
	// 运行记录同时拼接平台提示词版本与 Agent 清单版本，便于质量复盘区分清单变更。
	if result.WorkflowVersion != "" {
		record.PromptVersion = strings.TrimPrefix(record.PromptVersion+"@"+result.WorkflowVersion, "@")
	}
	if record.WorkflowID == "" {
		record.WorkflowID = result.WorkflowID
	}
	if runErr != nil {
		record.Error = model.TruncateRunes(ports.PublicAIError(runErr), 512)
	}
	if e.engine.Metrics != nil {
		e.engine.Metrics.Inc(metrics.Series("ai_run_total", "workflow", record.WorkflowID, "status", record.Status))
		if m, ok := e.engine.Metrics.(aiRunMetrics); ok {
			m.Observe(metrics.Series("ai_run_duration_seconds", "workflow", record.WorkflowID), float64(record.DurationMs)/1000)
			for kind, value := range map[string]int64{"input": record.Usage.InputTokens, "output": record.Usage.OutputTokens, "cache_read": record.Usage.CacheReadTokens, "reasoning": record.Usage.ReasoningTokens} {
				if value > 0 {
					m.Add(metrics.Series("ai_tokens_total", "workflow", record.WorkflowID, "kind", kind), uint64(value))
				}
			}
		}
	}
	if e.engine.AIRuns == nil || record.RunID == "" || record.TenantID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.engine.AIRuns.SaveAIRun(ctx, record); err != nil && e.engine.Log != nil {
		e.engine.Log.Warn("save AI run record failed", "runId", record.RunID, "workflow", record.WorkflowID, "error", err)
	}
}

// AIRunStatus 将运行错误归类为运行记录状态。
func AIRunStatus(err error) string {
	switch {
	case err == nil:
		return model.AIRunSucceeded
	case errors.Is(err, ports.ErrAIWorkflowStopped), errors.Is(err, context.Canceled):
		return model.AIRunStopped
	case errors.Is(err, context.DeadlineExceeded):
		return model.AIRunTimeout
	default:
		return model.AIRunFailed
	}
}
