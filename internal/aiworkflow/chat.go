package aiworkflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"iot-platform/internal/aiprompt"
	"iot-platform/internal/core"
	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// defaultChatRunTimeout 与运行时客户端默认的单轮对话超时一致。
const defaultChatRunTimeout = 90 * time.Second

// ChatRequest 表示一次智能助手对话轮次。ConversationID 由浏览器生成，
// RunChat 会在使用前将其与租户、用户和权限版本绑定隔离。
type ChatRequest struct {
	TenantID       string
	WorkflowID     string
	ConversationID string
	Question       string
	Model          string
	MaxTokens      int
}

// RunChat 以 ctx 中的身份执行一次助手对话。流程与业务运行保持一致
// （知识策略绑定、证据预检、二次权限复核、作用域 MCP 凭据与运行记录），
// 同时保留多轮会话上下文并通过 emit 上报知识预检事件。
func (e *Service) RunChat(ctx context.Context, req ChatRequest, emit func(ports.AIWorkflowEvent) error) (ports.AIWorkflowResult, error) {
	tenantID, workflowID := strings.TrimSpace(req.TenantID), strings.TrimSpace(req.WorkflowID)
	// 业务专用智能体绑定了平台特定业务权限与用途，普通对话不得借用其人设或知识库。
	if slices.Contains(BusinessWorkflowIDs(), workflowID) {
		return ports.AIWorkflowResult{}, ports.AIRejected(http.StatusUnprocessableEntity, "该智能体用于平台业务功能，不能用于对话")
	}
	if !e.AIWorkflowsReady() {
		return ports.AIWorkflowResult{}, ErrAIWorkflowsUnavailable
	}
	ctx, err := e.authorize(ctx, tenantID, "")
	if err != nil {
		return ports.AIWorkflowResult{}, err
	}
	identity, ok := ports.AIRunIdentityFrom(ctx)
	if !ok || identity.TenantID != "" && identity.TenantID != tenantID || identity.ManagedUser && identity.TenantID == "" {
		return ports.AIWorkflowResult{}, errors.New("AI 运行身份与当前租户不符，拒绝执行")
	}
	if err = e.admit(ctx, tenantID); err != nil {
		return ports.AIWorkflowResult{}, err
	}
	question := strings.TrimSpace(req.Question)
	if question == "" {
		return ports.AIWorkflowResult{}, ports.AIRejected(http.StatusUnprocessableEntity, "请输入问题")
	}
	if len(question) > 8000 {
		return ports.AIWorkflowResult{}, ports.AIRejected(http.StatusUnprocessableEntity, "问题超过 8000 字节，请缩短后重试")
	}
	runID := idgen.Prefixed("ai_run")
	conversationID := strings.TrimSpace(req.ConversationID)
	if conversationID == "" {
		conversationID = runID
	}
	if identity.ManagedUser {
		// 权限发生变更后开启新的运行时会话，防止早先更大权限轮次看到的数据泄漏到收窄后的会话。
		conversationID += "\x00" + identity.AccessVersion
	}
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 2048
	}
	maxTokens = min(maxTokens, 8192)
	failed := func(err error) (ports.AIWorkflowResult, error) {
		return ports.AIWorkflowResult{RunID: runID, WorkflowID: workflowID}, err
	}
	binding, err := e.engine.Repo.GetWorkflowKnowledgeBinding(ctx, tenantID, workflowID)
	if err != nil {
		return failed(fmt.Errorf("读取智能体知识策略失败：%w", err))
	}
	if binding.TenantID == "" && binding.WorkflowID == "" {
		binding = DefaultWorkflowKnowledgeBinding(tenantID, workflowID)
	}
	if binding.TenantID != tenantID || binding.WorkflowID != workflowID {
		return failed(ports.AIRejected(http.StatusForbidden, "知识策略与当前租户或智能体不符，拒绝执行"))
	}
	knowledgeScope := knowledgeToolScope
	scopes := append([]string(nil), identity.Scopes...)
	if !slices.Contains(scopes, knowledgeScope) {
		if binding.RetrievalMode != "disabled" && binding.NoMatchPolicy == "require-evidence" {
			return failed(ports.AIRejected(http.StatusForbidden, "当前用户无此智能体所需的知识库访问权限"))
		}
		binding.RetrievalMode = "disabled"
	}
	prompt := question
	var knowledge *ports.AIKnowledgeRunScope
	if binding.RetrievalMode == "disabled" {
		scopes = withoutScope(scopes, knowledgeScope)
		prompt += aiprompt.KnowledgeDisabled
	} else {
		knowledge = &ports.AIKnowledgeRunScope{WorkflowID: binding.WorkflowID, TopK: binding.TopK, MinScore: binding.MinScore}
		prompt += KnowledgeBindingInstruction(binding)
		if e.engine.KB == nil {
			if binding.NoMatchPolicy == "require-evidence" {
				return failed(ports.AIRejected(http.StatusServiceUnavailable, "此智能体要求知识证据，但知识库不可用"))
			}
			prompt += aiprompt.KnowledgeUnavailable
		} else if binding.RetrievalMode == "auto" && binding.NoMatchPolicy != "require-evidence" {
			// 按需检索：由助手在问题需要时主动调用知识库工具，而非每轮对话前强制检索。
			prompt += aiprompt.KnowledgeOnDemand
		} else if prompt, err = e.prefetchChatKnowledge(ctx, tenantID, runID, workflowID, question, prompt, binding, emit); err != nil {
			return failed(err)
		}
	}
	// 知识检索耗时期间权限可能已变更：在任何证据或设备数据发往模型前再次复核权限。
	if ctx, err = e.authorize(ctx, tenantID, ""); err != nil {
		return failed(err)
	}
	if identity, ok = ports.AIRunIdentityFrom(ctx); !ok {
		return failed(errors.New("缺少 AI 运行身份，拒绝执行"))
	}
	if err = core.ValidateAIInput(prompt, 30<<10); err != nil {
		return failed(err)
	}
	token, err := e.engine.MCPTokens.IssueChatRunToken(tenantID, identity, runID, scopes, knowledge, e.chatRunTimeout()+time.Minute)
	if err != nil {
		return failed(fmt.Errorf("签发 AI 运行凭据失败：%w", err))
	}
	started := time.Now()
	result, err := e.engine.AIWorkflows.StreamChat(ctx, ports.AIWorkflowRequest{
		TenantID: tenantID, Actor: identity.Username, RunID: runID, WorkflowID: workflowID,
		ConversationID:    ChatConversationID(tenantID, identity.Username, conversationID),
		CheckAccess:       e.accessCheck(tenantID, ""),
		RawConversationID: strings.TrimSpace(req.ConversationID),
		AccessVersion:     identity.AccessVersion,
		Question:          prompt, Model: strings.TrimSpace(req.Model), MaxTokens: maxTokens, MCPToken: token,
	}, emit)
	if result.RunID == "" {
		result.RunID = runID
	}
	e.RecordAIRun(AIRunMeta{TenantID: tenantID, Actor: identity.Username, WorkflowID: workflowID, PromptVersion: aiprompt.ChatVersion, Model: strings.TrimSpace(req.Model), InputBytes: len(prompt), StartedAt: started}, result, err)
	e.saveChatTurn(ctx, identity, req, question, started, result, err)
	return result, err
}

// saveChatTurn 将本轮提问与回复（含未完成的部分内容）写入用户对话记录；保存失败不影响已返回的对话。
func (e *Service) saveChatTurn(ctx context.Context, identity ports.AIRunIdentity, req ChatRequest, question string, started time.Time, result ports.AIWorkflowResult, runErr error) {
	conversationID := strings.TrimSpace(req.ConversationID)
	if e.engine.AIConversations == nil || !validConversationID(conversationID) {
		return
	}
	now := time.Now().UnixMilli()
	answer := result.Answer
	if runErr != nil && strings.TrimSpace(answer) == "" {
		answer = "运行未能完成。"
	}
	conversation := model.AIConversation{ID: conversationID, TenantID: strings.TrimSpace(req.TenantID), Actor: identity.Username, WorkflowID: strings.TrimSpace(req.WorkflowID),
		Title: model.TruncateRunes(question, 40), AccessVersion: identity.AccessVersion, UpdatedAt: now}
	messages := []model.AIConversationMessage{
		{Role: "user", Text: question, Status: model.AIRunSucceeded, CreatedAt: started.UnixMilli()},
		{Role: "assistant", Text: model.TruncateRunes(answer, 64<<10), RunID: result.RunID, Status: AIRunStatus(runErr), CreatedAt: now},
	}
	// 即便浏览器主动中断请求，仍应持久化本轮对话记录。
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := e.engine.AIConversations.AppendAIConversationTurn(saveCtx, conversation, messages); err != nil && e.engine.Log != nil {
		e.engine.Log.Warn("save assistant conversation", "conversation", conversationID, "error", err)
	}
}

// validConversationID 校验浏览器生成的会话 ID 格式。
func validConversationID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_.:", r)) {
			return false
		}
	}
	return true
}

// prefetchChatKnowledge 将 Agent 绑定的知识证据追加到 prompt，并通过 emit 向前端通告引用来源。
func (e *Service) prefetchChatKnowledge(ctx context.Context, tenantID, runID, workflowID, question, prompt string, binding model.WorkflowKnowledgeBinding, emit func(ports.AIWorkflowEvent) error) (string, error) {
	callID := idgen.Prefixed("knowledge_prefetch")
	if emit != nil {
		if err := emit(ports.AIWorkflowEvent{Type: "tool.started", RunID: runID, WorkflowID: workflowID, Tool: "query_knowledge_base", CallID: callID, Data: map[string]any{"inputSummary": "按智能体知识策略预检知识库"}}); err != nil {
			return "", err
		}
	}
	hits, err := SearchWorkflowKnowledge(ctx, e.engine.KB, tenantID, ports.BoundKnowledgeQuery(question), binding)
	success := err == nil
	if emit != nil {
		if err := emit(ports.AIWorkflowEvent{Type: "tool.completed", RunID: runID, WorkflowID: workflowID, Tool: "query_knowledge_base", CallID: callID, Success: &success, Data: map[string]any{"outputSummary": fmt.Sprintf("召回 %d 条绑定知识", len(hits)), "sources": KnowledgeSources(hits)}}); err != nil {
			return "", err
		}
	}
	if err != nil {
		return prompt, fmt.Errorf("检索智能体绑定知识失败：%w", err)
	}
	if len(hits) == 0 && binding.NoMatchPolicy == "require-evidence" {
		return prompt, ports.AIRejected(http.StatusUnprocessableEntity, "此智能体要求匹配知识证据，但未检索到匹配内容")
	}
	if KeywordOnlyHits(hits) {
		prompt += aiprompt.KnowledgeKeywordOnly
	}
	if len(hits) == 0 {
		return prompt + aiprompt.KnowledgeNoMatch, nil
	}
	prompt, err = core.AppendKnowledgeEvidence(prompt, hits, 30<<10)
	if err != nil {
		return prompt, fmt.Errorf("知识证据超过 AI 输入预算：%w", err)
	}
	return prompt, nil
}

func (e *Service) chatRunTimeout() time.Duration {
	if e.engine.ChatRunTimeout > 0 {
		return e.engine.ChatRunTimeout
	}
	return defaultChatRunTimeout
}

// ChatConversationID 基于租户、用户名与前端会话 ID 派生运行时会话标识，
// 确保不同租户或用户绝不会互相续接会话。
func ChatConversationID(tenantID, username, conversationID string) string {
	sum := sha256.Sum256([]byte(tenantID + "\x00" + username + "\x00" + conversationID))
	return "conv_" + hex.EncodeToString(sum[:])
}

// KnowledgeBindingInstruction 向模型声明本轮对话生效的 Agent 知识策略。
func KnowledgeBindingInstruction(binding model.WorkflowKnowledgeBinding) string {
	payload, _ := json.Marshal(map[string]any{"mode": binding.RetrievalMode, "workflowId": binding.WorkflowID, "topK": binding.TopK, "minScore": binding.MinScore, "noMatchPolicy": binding.NoMatchPolicy})
	return aiprompt.KnowledgeBinding(payload)
}

// KnowledgeSources 提取预检命中的来源元信息供前端展示引用，片段正文仅保留在模型上下文中。
func KnowledgeSources(hits []ports.KnowledgeHit) []any {
	sources := make([]any, 0, len(hits))
	for _, hit := range hits {
		sources = append(sources, map[string]any{"documentId": hit.DocumentID, "filename": hit.Filename, "chunkIndex": hit.ChunkIndex, "score": math.Round(hit.Score*100) / 100})
	}
	return sources
}

// knowledgeToolScope 表示授予知识库检索工具的运行作用域。
var knowledgeToolScope = ports.MCPToolScope("query_knowledge_base")

func withoutScope(scopes []string, scope string) []string {
	out := make([]string, 0, len(scopes))
	for _, value := range scopes {
		if value != scope {
			out = append(out, value)
		}
	}
	return out
}
