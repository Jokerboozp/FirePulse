package einoruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	einomodel "github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"

	"iot-platform/internal/aitools"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// One observer owns the entire tree. Never attach a second usage callback
// to Runner: ADK can copy the same stream to its event and history readers.
type runObserver struct {
	runID, workflowID string
	emit              func(ports.AIWorkflowEvent) error
	cancel            context.CancelCauseFunc
	check             func(context.Context) error
	reviewMode        string

	sendMu  sync.Mutex
	sendErr error

	mu                        sync.Mutex
	usage                     model.AIUsage
	calls, reported, maxCalls int
	toolCalls, delegations    int
	draftBusy, draftSaved     bool
	evidence                  map[string]string
}

func (o *runObserver) stage(ctx context.Context, role, status string, d time.Duration) {
	slog.InfoContext(ctx, "AI expert finished", "runId", o.runID, "role", role, "status", status, "durationMs", d.Milliseconds())
}

func (o *runObserver) authorize(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.check != nil {
		if err := o.check(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			o.cancel(err)
			return err
		}
	}
	return nil
}

type meteredModel struct {
	einomodel.BaseChatModel
	observer *runObserver
	reserve  int
}

func (m meteredModel) start(ctx context.Context) error {
	o := m.observer
	if err := o.authorize(ctx); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.calls >= o.maxCalls-m.reserve {
		return errors.New("模型调用次数已达本次任务上限")
	}
	o.calls++
	return nil
}

func (m meteredModel) Generate(ctx context.Context, in []*schema.Message, opts ...einomodel.Option) (*schema.Message, error) {
	if err := m.start(ctx); err != nil {
		return nil, err
	}
	msg, err := m.BaseChatModel.Generate(ctx, in, opts...)
	m.observer.record(msg)
	return msg, err
}

func (m meteredModel) Stream(ctx context.Context, in []*schema.Message, opts ...einomodel.Option) (*schema.StreamReader[*schema.Message], error) {
	if err := m.start(ctx); err != nil {
		return nil, err
	}
	sr, err := m.BaseChatModel.Stream(ctx, in, opts...)
	if err != nil {
		return nil, err
	}
	var prev model.AIUsage
	var counted bool
	return schema.StreamReaderWithConvert(sr, func(msg *schema.Message) (*schema.Message, error) {
		if hasUsage(msg) {
			m.observer.recordStreamUsage(&prev, usageFromMeta(msg), &counted)
		}
		return msg, nil
	}), nil
}

func hasUsage(msg *schema.Message) bool {
	if msg == nil || msg.ResponseMeta == nil || msg.ResponseMeta.Usage == nil {
		return false
	}
	u := msg.ResponseMeta.Usage
	return u.TotalTokens > 0 || u.PromptTokens > 0 || u.CompletionTokens > 0
}

func usageFromMeta(msg *schema.Message) model.AIUsage {
	u := msg.ResponseMeta.Usage
	return model.AIUsage{
		InputTokens:     int64(u.PromptTokens),
		OutputTokens:    int64(u.CompletionTokens),
		CacheReadTokens: int64(u.PromptTokenDetails.CachedTokens),
		ReasoningTokens: int64(u.CompletionTokensDetails.ReasoningTokens),
	}
}

func (o *runObserver) record(msg *schema.Message) {
	if !hasUsage(msg) {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.reported++
	o.usage.Add(usageFromMeta(msg))
}

// recordStreamUsage applies monotonic per-call usage updates so providers that
// emit prompt usage early and completion usage on the final chunk never lose
// output tokens or double-count identical chunks.
func (o *runObserver) recordStreamUsage(prev *model.AIUsage, cur model.AIUsage, counted *bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !*counted {
		*counted = true
		o.reported++
	}
	delta := model.AIUsage{
		InputTokens:     max(0, cur.InputTokens-prev.InputTokens),
		OutputTokens:    max(0, cur.OutputTokens-prev.OutputTokens),
		CacheReadTokens: max(0, cur.CacheReadTokens-prev.CacheReadTokens),
		ReasoningTokens: max(0, cur.ReasoningTokens-prev.ReasoningTokens),
	}
	o.usage.Add(delta)
	prev.InputTokens = max(prev.InputTokens, cur.InputTokens)
	prev.OutputTokens = max(prev.OutputTokens, cur.OutputTokens)
	prev.CacheReadTokens = max(prev.CacheReadTokens, cur.CacheReadTokens)
	prev.ReasoningTokens = max(prev.ReasoningTokens, cur.ReasoningTokens)
}

func (o *runObserver) snapshot() (usage model.AIUsage, reportedComplete bool, hasAnyUsage bool, toolCalls int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.usage, o.reported > 0 && o.reported == o.calls, o.reported > 0, o.toolCalls
}

func (o *runObserver) writeErr() error {
	o.sendMu.Lock()
	defer o.sendMu.Unlock()
	return o.sendErr
}

type observedTool struct {
	tool.InvokableTool
	name   string
	expert bool
	o      *runObserver
}

func (t observedTool) InvokableRun(ctx context.Context, args string, opts ...tool.Option) (string, error) {
	o := t.o
	if err := o.authorize(ctx); err != nil {
		return "", err
	}
	draft := t.name == aitools.ToolCreateRuleDraft
	o.mu.Lock()
	if o.toolCalls >= 8 || t.expert && o.delegations >= 2 {
		o.mu.Unlock()
		return "", errors.New("本次工具调用已达上限")
	}
	if draft && (o.draftBusy || o.draftSaved) {
		o.mu.Unlock()
		return "", errors.New("本次已提交规则草稿")
	}
	if draft {
		o.draftBusy = true
	}
	if t.expert {
		o.delegations++
	}
	o.toolCalls++
	id := fmt.Sprintf("call_%d", o.toolCalls)
	o.mu.Unlock()

	start := time.Now()
	data := map[string]any{}
	if !draft && !t.expert {
		data["inputSummary"] = summarizeText(args, 160)
	} else if t.expert {
		data["agentName"] = t.name
	}
	o.send(ports.AIWorkflowEvent{Type: "tool.started", Tool: t.name, CallID: id, Data: data})
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	result, err := t.InvokableTool.InvokableRun(ctx, args, opts...)
	success := err == nil
	// Optional experts may fail without turning a read-only investigation into
	// a failed root run. Preserve the failed tool event and never send raw errors.
	if t.expert && err != nil && ctx.Err() == nil {
		result = "该专家未能完成分析，请仅依据已有证据回答并说明局限。"
		err = nil
	}
	data = map[string]any{"durationMs": time.Since(start).Milliseconds()}
	if t.expert {
		data["agentName"] = t.name
		status := "完成"
		if !success {
			status = "失败"
		}
		o.stage(ctx, t.name, status, time.Since(start))
	}
	if draft {
		o.mu.Lock()
		o.draftBusy = false
		o.draftSaved = success
		o.mu.Unlock()
		if success {
			var parsed struct {
				Persisted bool           `json:"persisted"`
				Draft     map[string]any `json:"draft"`
			}
			if json.Unmarshal([]byte(result), &parsed) == nil && parsed.Persisted {
				data["clientAction"] = map[string]any{"type": "RULE_DRAFT_READY", "persisted": true, "draft": parsed.Draft}
			}
		}
	}
	if !success {
		data["error"] = "工具执行失败"
	} else if !t.expert && !draft {
		data["outputSummary"] = summarizeText(result, 200)
		if t.name == aitools.ToolQueryPropertyHistory {
			if chart := buildPropertyHistoryChart(args, result); chart != nil {
				data["chart"] = chart
			}
		}
		if o.evidence != nil && len(result) > 2 {
			stored := result
			if len(stored) > 12<<10 {
				stored = model.TruncateRunes(stored, 4000) + "\n...(已截断，仅保留前段样本)"
			}
			o.mu.Lock()
			o.evidence[id] = stored
			o.mu.Unlock()
			result = "本次可委派的证据编号 " + id + "\n" + result
		}
	}
	o.send(ports.AIWorkflowEvent{Type: "tool.completed", Tool: t.name, CallID: id, Success: &success, Data: data})
	return result, err
}

func (o *runObserver) sendTextDelta(text string) {
	o.send(ports.AIWorkflowEvent{Type: "text.delta", Delta: text})
}

func (o *runObserver) send(e ports.AIWorkflowEvent) {
	if o.emit == nil {
		return
	}
	o.sendMu.Lock()
	defer o.sendMu.Unlock()
	if o.sendErr != nil {
		return
	}
	e.RunID, e.WorkflowID = o.runID, o.workflowID
	if err := o.emit(e); err != nil {
		o.sendErr = err
		o.cancel(err)
	}
}

func summarizeText(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	return string(r[:maxRunes]) + "…"
}

type chartPoint struct {
	ts  int64
	val float64
}

func buildPropertyHistoryChart(args, result string) map[string]any {
	var in struct {
		DeviceID     string `json:"deviceId"`
		PropertyCode string `json:"propertyCode"`
	}
	_ = json.Unmarshal([]byte(args), &in)
	var rows []struct {
		Timestamp int64 `json:"timestamp"`
		Value     any   `json:"value"`
	}
	if err := json.Unmarshal([]byte(result), &rows); err != nil || len(rows) < 2 {
		return nil
	}
	pts := make([]chartPoint, 0, len(rows))
	for _, row := range rows {
		if row.Timestamp <= 0 {
			continue
		}
		v, ok := toNumericValue(row.Value)
		if !ok {
			continue
		}
		pts = append(pts, chartPoint{ts: row.Timestamp, val: v})
	}
	if len(pts) < 2 {
		return nil
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].ts < pts[j].ts })
	minIdx, maxIdx := 0, 0
	for i := 1; i < len(pts); i++ {
		if pts[i].val < pts[minIdx].val {
			minIdx = i
		}
		if pts[i].val > pts[maxIdx].val {
			maxIdx = i
		}
	}
	sampled := downsampleChartPoints(pts, 80, minIdx, maxIdx)
	wire := make([][2]any, len(sampled))
	for i, p := range sampled {
		wire[i] = [2]any{p.ts, math.Round(p.val*1000) / 1000}
	}
	return map[string]any{
		"deviceId": in.DeviceID,
		"property": in.PropertyCode,
		"count":    len(pts),
		"min":      math.Round(pts[minIdx].val*1000) / 1000,
		"max":      math.Round(pts[maxIdx].val*1000) / 1000,
		"first":    math.Round(pts[0].val*1000) / 1000,
		"latest":   math.Round(pts[len(pts)-1].val*1000) / 1000,
		"points":   wire,
	}
}

func downsampleChartPoints(pts []chartPoint, maxPoints, minIdx, maxIdx int) []chartPoint {
	if len(pts) <= maxPoints {
		return pts
	}
	keep := map[int]bool{0: true, len(pts) - 1: true, minIdx: true, maxIdx: true}
	step := float64(len(pts)-1) / float64(maxPoints-1)
	for i := 1; i < maxPoints-1; i++ {
		idx := int(math.Round(float64(i) * step))
		if idx >= 0 && idx < len(pts) {
			keep[idx] = true
		}
	}
	indices := make([]int, 0, len(keep))
	for idx := range keep {
		indices = append(indices, idx)
	}
	sort.Ints(indices)
	out := make([]chartPoint, 0, len(indices))
	for _, idx := range indices {
		out = append(out, pts[idx])
	}
	return out
}

func toNumericValue(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, !math.IsNaN(n) && !math.IsInf(n, 0)
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}
