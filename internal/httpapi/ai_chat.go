package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iot-platform/internal/devicescope"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/aiworkflow"
	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/logctx"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// aiAnalysis 返回调用方角色可读的最新告警研判变体。
// 未获知识库权限的角色不可见基于知识库的研判结果。
func (s *Server) aiAnalysis(w http.ResponseWriter, r *http.Request) {
	var latest model.AIAnalysis
	found := false
	for _, scope := range alarmAnalysisViewScopes(r.Context()) {
		v, err := s.engine.Repo.GetAIAnalysis(r.Context(), claims(r).TenantID, r.PathValue("alarmId"), scope)
		if errors.Is(err, model.ErrNotFound) {
			continue
		}
		if err != nil {
			s.fail(w, r, err, "")
			return
		}
		if !devicescope.CanViewEvidence(r.Context(), v.DeviceAudience) {
			continue
		}
		if !found || v.CreatedAt > latest.CreatedAt {
			latest, found = v, true
		}
	}
	if !found {
		problem(w, 404, "analysis not found or still pending")
		return
	}
	write(w, 200, latest)
}

type aiChatRequest struct {
	Question       string `json:"question"`
	Workflow       string `json:"workflow,omitempty"`
	WorkflowID     string `json:"workflowId,omitempty"`
	ConversationID string `json:"conversationId,omitempty"`
	Model          string `json:"model,omitempty"`
	MaxTokens      int    `json:"maxTokens,omitempty"`
}

func (r aiChatRequest) workflowID() string {
	if r.WorkflowID != "" {
		return r.WorkflowID
	}
	return r.Workflow
}

func (s *Server) aiChat(w http.ResponseWriter, r *http.Request) {
	extendWriteDeadline(w, r, max(s.engine.ChatRunTimeout, 90*time.Second))
	var in aiChatRequest
	if decode(w, r, &in) != nil {
		return
	}
	if reason := s.modelUnavailableReason(); reason != "" {
		problemCode(w, http.StatusServiceUnavailable, "AI_UNAVAILABLE", reason)
		return
	}
	if s.engine.AIWorkflows != nil {
		result, err := s.runAIWorkflow(r.Context(), claims(r), in.Question, in.workflowID(), in.ConversationID, in.Model, in.MaxTokens, nil)
		if err != nil {
			s.aiProblem(w, r, err)
			return
		}
		write(w, 200, result)
		return
	}
	problem(w, http.StatusServiceUnavailable, aiworkflow.ErrAIWorkflowsUnavailable.Error())
}

func (s *Server) aiChatStream(w http.ResponseWriter, r *http.Request) {
	var in aiChatRequest
	if decode(w, r, &in) != nil {
		return
	}
	if reason := s.modelUnavailableReason(); reason != "" {
		problemCode(w, http.StatusServiceUnavailable, "AI_UNAVAILABLE", reason)
		return
	}
	if s.engine.AIWorkflows == nil {
		problem(w, http.StatusServiceUnavailable, aiworkflow.ErrAIWorkflowsUnavailable.Error())
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		s.fail(w, r, errors.New("response writer does not support streaming"), "streaming is not supported")
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	stream := newSSEWriter(w, flusher)
	defer stream.close()
	go stream.heartbeat(r.Context(), sseHeartbeatInterval)
	terminal := false
	var failed *ports.AIWorkflowEvent
	result, err := s.runAIWorkflow(r.Context(), claims(r), in.Question, in.workflowID(), in.ConversationID, in.Model, in.MaxTokens, func(event ports.AIWorkflowEvent) error {
		if event.Type == "run.failed" {
			// 保留用量统计，但按与非流式请求一致的方式归类错误；运行态消息可能含诊断细节。
			failed = &ports.AIWorkflowEvent{Type: event.Type, RunID: event.RunID, WorkflowID: event.WorkflowID, Model: event.Model, Usage: event.Usage, ToolCalls: event.ToolCalls}
			return nil
		}
		if event.Type == "run.completed" {
			terminal = true
		}
		event.Data = sanitizeWorkflowData(event.Data)
		if err := stream.event(event); err != nil {
			return err
		}
		return r.Context().Err()
	})
	if err == nil && failed != nil {
		err = errors.New("AI workflow returned a failure event")
	}
	if err != nil {
		if r.Context().Err() == nil && !terminal {
			failure := s.aiFailureOf(r, err)
			if failed == nil {
				failed = &ports.AIWorkflowEvent{Type: "run.failed", RunID: result.RunID}
			}
			failed.Code, failed.Message = failure.code, failure.message
			_ = stream.event(*failed)
		}
		return
	}
	if !terminal {
		_ = stream.event(ports.AIWorkflowEvent{Type: "run.completed", RunID: result.RunID, WorkflowID: result.WorkflowID, Model: result.Model, Answer: result.Answer})
	}
}

// sseHeartbeatInterval 在模型思考且尚未产出事件时发送心跳，防止代理断开 SSE 连接。
var sseHeartbeatInterval = 20 * time.Second

// sseWriter 在同一流上串行写入工作流事件与心跳注释。
// close 会等待心跳协程退出，避免处理函数返回后再写入响应。
type sseWriter struct {
	mu      sync.Mutex
	w       io.Writer
	flusher http.Flusher
	done    chan struct{}
	stopped chan struct{}
}

func newSSEWriter(w io.Writer, flusher http.Flusher) *sseWriter {
	return &sseWriter{w: w, flusher: flusher, done: make(chan struct{}), stopped: make(chan struct{})}
}

func (s *sseWriter) event(event ports.AIWorkflowEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := writeWorkflowSSE(s.w, event); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

func (s *sseWriter) heartbeat(ctx context.Context, every time.Duration) {
	defer close(s.stopped)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			return
		case <-ticker.C:
			s.mu.Lock()
			_, err := io.WriteString(s.w, ": keepalive\n\n")
			if err == nil {
				s.flusher.Flush()
			}
			s.mu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func (s *sseWriter) close() {
	close(s.done)
	<-s.stopped
}

// runAIWorkflow 以调用方身份执行一轮助手对话；编排逻辑位于 aiworkflow，保证对话与业务运行步骤一致。
func (s *Server) runAIWorkflow(ctx context.Context, c auth.Claims, question, workflowID, conversationID, modelName string, maxTokens int, emit func(ports.AIWorkflowEvent) error) (ports.AIWorkflowResult, error) {
	if s.aiProviderRuntime != nil {
		// 所有 AI 入口统一使用当前选定 Provider 的模型，避免前端表单传入过期的单工作流模型覆盖值。
		config := s.aiProviderRuntime.CurrentConfig()
		if configuredModel := strings.TrimSpace(config.Model); configuredModel != "" {
			modelName = configuredModel
		}
		// 已配置的输出上限为硬天花板，前端只能调低而不能突破。
		if limit := effectiveAIMaxTokens(config.MaxTokens); maxTokens <= 0 || maxTokens > limit {
			maxTokens = limit
		}
	}
	return s.ai.RunChat(aiRunContext(ctx, c), aiworkflow.ChatRequest{TenantID: c.TenantID, WorkflowID: workflowID, ConversationID: conversationID, Question: question, Model: modelName, MaxTokens: maxTokens}, emit)
}

func sanitizeWorkflowData(data map[string]any) map[string]any {
	if data == nil {
		return nil
	}
	out := make(map[string]any, len(data))
	for key, value := range data {
		canonicalKey := strings.NewReplacer("_", "", "-", "").Replace(strings.ToLower(key))
		if canonicalKey == "conversationid" || canonicalKey == "sessionid" || canonicalKey == "authorization" || canonicalKey == "apikey" ||
			strings.HasSuffix(canonicalKey, "token") || strings.Contains(canonicalKey, "secret") || strings.Contains(canonicalKey, "password") ||
			strings.Contains(canonicalKey, "credential") || strings.Contains(canonicalKey, "cookie") {
			continue
		}
		out[key] = sanitizeWorkflowValue(value)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sanitizeWorkflowValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return sanitizeWorkflowData(typed)
	case []any:
		items := make([]any, len(typed))
		for i, item := range typed {
			items[i] = sanitizeWorkflowValue(item)
		}
		return items
	default:
		return value
	}
}

func writeWorkflowSSE(w io.Writer, event ports.AIWorkflowEvent) error {
	if !allowedWorkflowEvent(event.Type) {
		return fmt.Errorf("unsupported workflow event type %q", event.Type)
	}
	b, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if len(b) > 64<<10 {
		return errors.New("workflow event exceeds 64 KiB")
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.Type, b)
	return err
}

func allowedWorkflowEvent(eventType string) bool {
	switch eventType {
	case "run.started", "text.delta", "tool.started", "tool.completed", "run.completed", "run.failed":
		return true
	default:
		return false
	}
}

func (s *Server) aiRuleDraft(w http.ResponseWriter, r *http.Request) {
	extendWriteDeadline(w, r, s.ai.BusinessRunBudget()+30*time.Second)
	var in struct {
		Text string `json:"text"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	text := strings.TrimSpace(in.Text)
	if n := len([]rune(text)); n < 6 {
		problem(w, 422, "请至少输入 6 个字的告警需求，需包含监测指标与触发条件（例如：烟感温度超过 80 度触发高危火警）")
		return
	} else if n > 500 {
		problem(w, 422, "规则描述不超过 500 字，请精简触发条件与告警等级")
		return
	}
	rule, err := s.ai.DraftRule(aiRunContext(r.Context(), claims(r)), claims(r).TenantID, text) /* 由 rule-drafter 工作流生成。 */
	if err != nil {
		if strings.Contains(err.Error(), "rule schema") || strings.Contains(err.Error(), "decode rule") || strings.Contains(err.Error(), "conditions") {
			problem(w, 422, "未能从当前描述中提取有效触发条件，请明确写出监测指标（如温度、烟雾、水压、剩余电流）、触发阈值和告警等级后重试")
			return
		}
		s.aiProblem(w, r, err)
		return
	}
	c := claims(r)
	rule.TenantID = c.TenantID
	rule.Enabled = false
	// AI 草稿始终从可执行的 JSON 条件表单起步，禁止模型响应私自夹带已生效的 Gengine 表达式进入编辑器；
	// 生成的替代表达式仅以注释占位形式展示。
	rule.Expression = ""
	if rule.ID == "" {
		rule.ID = "rule_draft_" + randomHex(8)
	}
	if rule.Match == "" {
		rule.Match = "all"
	}
	if rule.Version == 0 {
		rule.Version = 1
	}
	if rule.Level == "" {
		rule.Level = "MEDIUM"
	}
	warnings, conflicts, validationErr := s.engine.ValidateRuleDraft(r.Context(), rule)
	if validationErr != nil {
		_ = s.engine.Repo.SaveAIToolCall(r.Context(), model.AIToolCallLog{ID: "tool_" + randomHex(8), TenantID: c.TenantID, Actor: c.Username, Tool: "ai.rule_draft.validate", Input: map[string]any{"text": text}, Output: rule, Success: false, Error: validationErr.Error(), CreatedAt: time.Now().UnixMilli()})
		problem(w, 422, "未能生成符合规范的规则草稿，请补充明确的监测指标、阈值和告警等级后重试")
		return
	}
	presentation, presentationErr := core.PresentRule(rule)
	if presentationErr != nil {
		s.fail(w, r, presentationErr, "")
		return
	}
	s.engine.RecordAudit(r.Context(), model.AuditLog{TenantID: c.TenantID, Actor: c.Username, Action: "ai.rule_draft", TargetType: "rule", TargetID: rule.ID, Details: map[string]any{"success": true}, CreatedAt: time.Now().UnixMilli()})
	_ = s.engine.Repo.SaveAIToolCall(r.Context(), model.AIToolCallLog{ID: "tool_" + randomHex(8), TenantID: c.TenantID, Actor: c.Username, Tool: "ai.rule_draft", Input: map[string]any{"text": text}, Output: rule, Success: true, CreatedAt: time.Now().UnixMilli()})
	write(w, 200, map[string]any{"draft": rule, "presentation": presentation, "requiresHumanApproval": true, "schemaValid": true, "warnings": warnings, "conflicts": conflicts})
}

func (s *Server) aiReport(w http.ResponseWriter, r *http.Request) {
	extendWriteDeadline(w, r, s.ai.BusinessRunBudget()+30*time.Second)
	var in struct {
		Period string `json:"period"`
		Start  int64  `json:"start"`
		End    int64  `json:"end"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	if in.Period == "" {
		in.Period = "日报"
	}
	report, err := s.ai.GenerateReport(aiRunContext(r.Context(), claims(r)), claims(r).TenantID, in.Period, in.Start, in.End)
	if err != nil {
		s.aiProblem(w, r, err)
		return
	}
	write(w, 200, map[string]any{"period": in.Period, "start": in.Start, "end": in.End, "report": report})
}

type aiFailure struct {
	status    int
	code      string
	message   string
	retryable bool
}

// aiFailureOf 将 AI 运行错误映射为用户可见提示：用户可自行处理的原因保留原提示，
// 运行态繁忙提示重试，模型或网关故障则返回通用提示并记录日志追踪编号。
func (s *Server) aiFailureOf(r *http.Request, err error) aiFailure {
	var rejected *ports.AIRequestError
	switch {
	case errors.As(err, &rejected):
		return aiFailure{status: rejected.Status, code: "AI_REQUEST_REJECTED", message: rejected.Message}
	case errors.Is(err, ports.ErrAIWorkflowStopped):
		return aiFailure{status: http.StatusConflict, code: "RUN_STOPPED", message: ports.ErrAIWorkflowStopped.Error()}
	case errors.Is(err, aiworkflow.ErrAIWorkflowsUnavailable):
		return aiFailure{status: http.StatusServiceUnavailable, code: "AI_UNAVAILABLE", message: err.Error()}
	case errors.Is(err, core.ErrAIInputTooLarge):
		return aiFailure{status: http.StatusUnprocessableEntity, code: "AI_INPUT_TOO_LARGE", message: core.ErrAIInputTooLarge.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		return aiFailure{status: http.StatusGatewayTimeout, code: "AI_TIMEOUT", message: "AI 工作流处理超时，请稍后重试", retryable: true}
	}
	reference := logctx.RequestID(r.Context())
	if reference == "" {
		reference = randomHex(6)
	}
	if s.log != nil {
		s.log.ErrorContext(r.Context(), "AI workflow request failed", "reference", reference, "path", r.URL.Path, "error", err)
	}
	return aiFailure{status: http.StatusBadGateway, code: "AI_WORKFLOW_FAILED", message: "AI 工作流请求失败（编号 " + reference + "）", retryable: true}
}

func (s *Server) aiProblem(w http.ResponseWriter, r *http.Request, err error) {
	failure := s.aiFailureOf(r, err)
	if failure.status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "5")
	}
	write(w, failure.status, map[string]any{"type": "about:blank", "title": http.StatusText(failure.status), "status": failure.status, "code": failure.code, "detail": failure.message, "retryable": failure.retryable})
}

// 对话工作台仅暴露交互式助手；以下业务工作流由专用业务页面或服务调用，
// 不得作为用户可选聊天机器人或可配置对话智能体展示。
func isChatWorkflowID(id string) bool {
	return !slices.Contains(aiworkflow.BusinessWorkflowIDs(), strings.TrimSpace(id))
}

func chatWorkflowPlugins(items []ports.AIWorkflowPlugin) []ports.AIWorkflowPlugin {
	visible := make([]ports.AIWorkflowPlugin, 0, len(items))
	for _, item := range items {
		if isChatWorkflowID(item.ID) {
			visible = append(visible, item)
		}
	}
	return visible
}

func chatWorkflowManifests(items []ports.AIWorkflowManifest) []ports.AIWorkflowManifest {
	visible := make([]ports.AIWorkflowManifest, 0, len(items))
	for _, item := range items {
		if isChatWorkflowID(item.ID) {
			visible = append(visible, item)
		}
	}
	return visible
}
