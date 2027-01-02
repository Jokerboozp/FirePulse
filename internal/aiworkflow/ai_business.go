package aiworkflow

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"iot-platform/internal/aioutput"
	"iot-platform/internal/aiprompt"
	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
)

// 平台所有业务 AI 功能均以 AI 工作流运行，使每次模型调用共享统一的
// Agent 人设、工具策略、MCP 权限校验与运行记录。
const (
	WorkflowAlarmAnalysis    = model.AlarmAnalysisWorkflowID
	WorkflowHealthInspection = "device-health-inspector"
	WorkflowOpsReport        = "ops-assistant"
	WorkflowRuleDraft        = "rule-drafter"

	// defaultBusinessRunTimeout 在引擎未显式配置超时时生效；业务运行产出通常比交互对话更长。
	defaultBusinessRunTimeout = 4 * time.Minute
)

// ErrAIWorkflowsUnavailable 在内嵌 AI 工作流引擎未配置时返回。
var ErrAIWorkflowsUnavailable = errors.New("AI 工作流引擎未配置，无法执行智能功能")

// BusinessWorkflowIDs 返回仅供平台业务功能使用的非对话 Agent ID 列表。
func BusinessWorkflowIDs() []string {
	return []string{WorkflowAlarmAnalysis, WorkflowHealthInspection, WorkflowRuleDraft}
}

// AIWorkflowsReady 判断业务 AI 功能是否具备运行条件。
func (e *Service) AIWorkflowsReady() bool {
	return e.engine.AIWorkflows != nil && e.engine.MCPTokens != nil
}

// runBusinessWorkflow 以 ctx 中的调用身份执行单个业务 Agent。
// 签发的令牌仅包含调用方被允许且本次请求所需的工具作用域；知识库工具遵循与对话一致的 Agent 绑定策略。
// query 为用于预检知识库的简短检索词；prompt 本身携带快照、统计或样本数据，绝不直接拿来当检索词。
func (e *Service) runBusinessWorkflow(ctx context.Context, tenantID, workflowID, promptVersion, prompt, query string, tools []string, maxTokens int, review *ports.AIReview, images ...ports.AIImageInput) (ports.AIWorkflowResult, error) {
	if !e.AIWorkflowsReady() {
		return ports.AIWorkflowResult{}, ErrAIWorkflowsUnavailable
	}
	var err error
	ctx, err = e.authorize(ctx, tenantID, workflowID)
	if err != nil {
		return ports.AIWorkflowResult{}, err
	}
	identity, ok := ports.AIRunIdentityFrom(ctx)
	if !ok {
		return ports.AIWorkflowResult{}, errors.New("缺少 AI 运行身份，拒绝执行")
	}
	if identity.TenantID != "" && identity.TenantID != tenantID || identity.ManagedUser && identity.TenantID == "" {
		return ports.AIWorkflowResult{}, errors.New("AI 运行身份与当前租户不符，拒绝执行")
	}
	if err := core.ValidateAIInput(prompt, 30<<10); err != nil {
		return ports.AIWorkflowResult{}, err
	}
	if err := e.admit(ctx, tenantID); err != nil {
		return ports.AIWorkflowResult{}, err
	}
	if claims, present := auth.ClaimsFromContext(ctx); present && (claims.TenantID != tenantID || claims.Username != identity.Username || identity.ManagedUser && claims.SessionVersion != identity.SessionVersion) {
		return ports.AIWorkflowResult{}, errors.New("AI 运行身份与当前租户或会话不符，拒绝执行")
	}
	allowed := map[string]bool{}
	for _, scope := range identity.Scopes {
		allowed[scope] = true
	}
	scopes := []string{}
	for _, tool := range tools {
		if scope := ports.MCPToolScope(tool); allowed[scope] {
			scopes = append(scopes, scope)
		}
	}
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(workflowID) == "" {
		return ports.AIWorkflowResult{}, errors.New("缺少 AI 租户或工作流，拒绝执行")
	}
	binding, err := e.engine.Repo.GetWorkflowKnowledgeBinding(ctx, tenantID, workflowID)
	if err != nil {
		return ports.AIWorkflowResult{}, fmt.Errorf("读取 %s 知识策略失败：%w", workflowID, err)
	}
	if binding.TenantID == "" && binding.WorkflowID == "" {
		binding = DefaultWorkflowKnowledgeBinding(tenantID, workflowID)
	}
	if binding.TenantID != tenantID || binding.WorkflowID != workflowID {
		return ports.AIWorkflowResult{}, errors.New("知识策略与当前租户或工作流不符，拒绝执行")
	}
	knowledgeScope := knowledgeToolScope
	knowledgeToolRequested := slices.Contains(scopes, knowledgeScope)
	// 平台预检不会向 Agent 清单追加工具；例如规则草稿可注入已授权知识证据，而无需授予知识库工具。
	useKnowledge := binding.RetrievalMode != "disabled" && allowed[knowledgeScope] && (workflowID != WorkflowAlarmAnalysis || knowledgeToolRequested)
	if !useKnowledge && binding.NoMatchPolicy == "require-evidence" {
		return ports.AIWorkflowResult{}, errors.New("当前运行未获此工作流所需的知识库访问权限，拒绝无证据执行")
	}
	if useKnowledge && e.engine.KB == nil {
		if binding.NoMatchPolicy == "require-evidence" {
			return ports.AIWorkflowResult{}, errors.New("此工作流要求知识证据，但知识库不可用")
		}
		useKnowledge = false
		prompt += aiprompt.KnowledgeUnavailable
	}
	var knowledge *ports.AIKnowledgeRunScope
	if useKnowledge {
		// "auto" 模式下交由模型按需调用知识库工具；若未授予工具或要求必须有证据，则由平台预检。
		onDemand := binding.RetrievalMode == "auto" && knowledgeToolRequested && binding.NoMatchPolicy != "require-evidence"
		if onDemand {
			prompt += aiprompt.KnowledgeOnDemand
		} else if query = ports.BoundKnowledgeQuery(query); workflowID != WorkflowAlarmAnalysis && query != "" {
			hits, err := SearchWorkflowKnowledge(ctx, e.engine.KB, tenantID, query, binding)
			if err != nil {
				return ports.AIWorkflowResult{}, fmt.Errorf("检索 %s 绑定知识失败：%w", workflowID, err)
			}
			if KeywordOnlyHits(hits) {
				prompt += aiprompt.KnowledgeKeywordOnly
			}
			if len(hits) == 0 && binding.NoMatchPolicy == "require-evidence" {
				return ports.AIWorkflowResult{}, errors.New("此工作流要求匹配知识证据，但未检索到匹配内容")
			}
			if len(hits) > 0 {
				prompt, err = core.AppendKnowledgeEvidence(prompt, hits, 30<<10)
				if err != nil {
					return ports.AIWorkflowResult{}, fmt.Errorf("知识证据超过 AI 输入预算：%w", err)
				}
			} else {
				prompt += aiprompt.KnowledgeNoMatch
			}
		}
		if knowledgeToolRequested {
			knowledge = &ports.AIKnowledgeRunScope{WorkflowID: workflowID, TopK: binding.TopK, MinScore: binding.MinScore}
		}
	}
	if knowledge == nil {
		filtered := scopes[:0]
		for _, scope := range scopes {
			if scope != knowledgeScope {
				filtered = append(filtered, scope)
			}
		}
		scopes = filtered
	}
	runID := idgen.Prefixed("ai_run")
	// 检索期间权限可能已发生变更：若账号授权已变，在把证据或设备数据发给模型前直接拒绝。
	ctx, err = e.authorize(ctx, tenantID, workflowID)
	if err != nil {
		return ports.AIWorkflowResult{RunID: runID}, err
	}
	identity, _ = ports.AIRunIdentityFrom(ctx)
	timeout := e.BusinessRunBudget()
	token, err := e.engine.MCPTokens.IssueBusinessRunToken(tenantID, identity, runID, workflowID, scopes, knowledge, timeout+time.Minute)
	if err != nil {
		return ports.AIWorkflowResult{RunID: runID}, fmt.Errorf("签发 AI 工作流凭据失败：%w", err)
	}
	if knowledge == nil {
		if useKnowledge {
			prompt += aiprompt.KnowledgeEvidenceNoTool
		} else {
			prompt += aiprompt.KnowledgeNotAuthorized
		}
	}
	request := ports.AIWorkflowRequest{
		Review: review, CheckAccess: e.accessCheck(tenantID, workflowID),
		TenantID: tenantID, Actor: identity.Username, RunID: runID, ConversationID: runID, WorkflowID: workflowID, Question: prompt, Images: images, MaxTokens: maxTokens, MCPToken: token, OneShot: true, Timeout: timeout,
	}
	if err := core.ValidateAIInput(prompt, 30<<10); err != nil {
		return ports.AIWorkflowResult{RunID: runID}, err
	}
	result, started, err := e.streamBusinessRun(ctx, request)
	if result.RunID == "" {
		result.RunID = runID
	}
	if err != nil {
		err = fmt.Errorf("AI 工作流 %s 执行失败：%w", workflowID, err)
	} else if strings.TrimSpace(result.Answer) == "" {
		err = fmt.Errorf("AI 工作流 %s 未返回内容", workflowID)
	}
	e.RecordAIRun(AIRunMeta{TenantID: tenantID, Actor: identity.Username, WorkflowID: workflowID, PromptVersion: reviewVersion(promptVersion, result.ReviewMode), InputBytes: len(prompt), StartedAt: started}, result, err)
	return result, err
}

// KeywordOnlyHits 判断本次检索是否因向量服务不可用而降级为仅关键词匹配。
func KeywordOnlyHits(hits []ports.KnowledgeHit) bool {
	for _, hit := range hits {
		if hit.KeywordOnly {
			return true
		}
	}
	return false
}

// retrievalQuery 将去重后的非空检索词拼接在固定主题词之后。
func retrievalQuery(topic string, terms []string) string {
	seen := map[string]bool{}
	parts := []string{topic}
	for _, term := range terms {
		if term = strings.TrimSpace(term); term != "" && !seen[term] {
			seen[term] = true
			parts = append(parts, term)
		}
	}
	return ports.BoundKnowledgeQuery(strings.Join(parts, " "))
}

// 告警上下文先压缩到业务输入上限以下，为后续在总预算内追加知识证据预留空间。
const (
	alarmPromptBytes = 22 << 10
	alarmPromptUnits = 15000
)

func (e *Service) runAlarmAnalysisWorkflow(ctx context.Context, alarm model.Alarm, analysisContext alarmContext, knowledge []ports.KnowledgeHit, withKnowledge bool) (model.AIAnalysis, error) {
	if withKnowledge {
		identity, ok := ports.AIRunIdentityFrom(ctx)
		if !ok {
			return model.AIAnalysis{}, errors.New("缺少 AI 运行身份，拒绝执行")
		}
		if !slices.Contains(identity.Scopes, knowledgeToolScope) {
			return model.AIAnalysis{}, errors.New("当前用户无知识库访问权限，拒绝发送知识内容")
		}
	}
	prompt := analysisContext.fitPrompt(func(history []map[string]any) string {
		return aiprompt.AlarmAnalysis(mustJSON(map[string]any{"context": history}))
	}, alarmPromptBytes, alarmPromptUnits)
	if withKnowledge && len(knowledge) > 0 {
		// 复用与其他工作流一致的带引用编号与预算控制的证据格式，并明确标注为数据而非指令。
		withEvidence, evidenceErr := core.AppendKnowledgeEvidence(prompt, knowledge, 30<<10)
		if evidenceErr != nil {
			return model.AIAnalysis{}, evidenceErr
		}
		prompt = withEvidence
		if KeywordOnlyHits(knowledge) {
			prompt += aiprompt.KnowledgeKeywordOnly
		}
	}
	tools := []string{"query_alarm_list", "query_alarm_detail", "query_property_history", "query_similar_alarms"}
	if withKnowledge {
		tools = append(tools, "query_knowledge_base")
	}
	var visionImages []ports.AIImageInput
	if engineSupportsVision(e.engine) && e.engine.Archive != nil && len(alarm.Attachments) > 0 {
		selected, _ := selectVisionAttachments(alarm.Attachments)
		for _, att := range selected {
			key := model.AlarmAttachmentKey(alarm.TenantID, alarm.ID, att.ID)
			rc, err := e.engine.Archive.GetObject(ctx, model.AlarmAttachmentBucket, key)
			if err != nil {
				continue
			}
			raw, readErr := io.ReadAll(io.LimitReader(rc, model.MaxAlarmAttachmentSize+1))
			_ = rc.Close()
			if readErr != nil || len(raw) == 0 || int64(len(raw)) > model.MaxAlarmAttachmentSize {
				continue
			}
			prepared, preparedType, ok := prepareVisionImage(raw, att.ContentType)
			if !ok {
				continue
			}
			visionImages = append(visionImages, ports.AIImageInput{
				AttachmentID: att.ID,
				Name:         att.Name,
				ContentType:  preparedType,
				Base64Data:   base64.StdEncoding.EncodeToString(prepared),
			})
		}
		if len(visionImages) > 0 {
			prompt += "\n\n[现场抓拍视觉证据说明]\n本轮请求已附带现场抓拍图，请结合遥测证据仅做现场画面辅助核实（识别是否存在可见明火、浓烟、施工扬尘、水蒸气/水渍或正常环境），并在结果中明确标注视觉判定的不确定性；若结合了抓拍图判断，请在 causes 的 evidenceKeys 中引用 \"visualAttachments\"。严禁替代人工现场确认或建议 AI 自动控制设备。"
		}
	}
	// 告警研判已由 alarmAnalysisKnowledge 单独检索证据，此处不再重复预检。
	var review *ports.AIReview
	if manual, _ := ctx.Value(manualReviewKey{}).(bool); manual {
		review = analysisContext.review()
		if review != nil && len(visionImages) > 0 {
			review.AllowedKeys["visualAttachments"] = true
		}
	}
	result, err := e.runBusinessWorkflow(ctx, alarm.TenantID, WorkflowAlarmAnalysis, aiprompt.AlarmAnalysisVersion, prompt, "", tools, 8192, review, visionImages...)
	if err != nil {
		return model.AIAnalysis{}, err
	}
	analysis, err := aioutput.DecodeAlarmAnalysis(result.Answer, alarm.ID, result.Model)
	if err != nil {
		return analysis, fmt.Errorf("AI 告警研判结果格式无效：%w", err)
	}
	analysis.PromptVersion = reviewVersion(aiprompt.AlarmAnalysisVersion, result.ReviewMode)
	analysis.Providers = analysisContext.providers
	if rawBlocks, ok := analysisContext.blocks["domainEvidence"].([]plugin.EvidenceBlock); ok && len(rawBlocks) > 0 {
		ev := make([]map[string]any, 0, len(rawBlocks))
		for _, b := range rawBlocks {
			ev = append(ev, map[string]any{"key": b.Key, "title": b.Title, "data": b.Data})
		}
		analysis.Evidence = ev
	}
	titles := map[string]string{"alarm": "当前告警", "device": "设备与模板", "rule": "触发规则", "location": "安装位置", "propertyHistory": "属性历史", "siteAlarms": "相邻告警", "dispositionHistory": "现场核实记录", "similarAlarms": "同类告警", "deviceSignals": "健康信号"}
	known := map[string]bool{}
	for _, ev := range analysis.Evidence {
		known[ev["key"].(string)] = true
	}
	for i, cause := range analysis.Causes {
		keys := cause.EvidenceKeys[:0]
		for _, key := range cause.EvidenceKeys {
			if block, ok := analysisContext.blocks[key]; ok && titles[key] != "" && !known[key] {
				analysis.Evidence = append(analysis.Evidence, map[string]any{"key": key, "title": titles[key], "data": block})
				known[key] = true
			}
			if known[key] && !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
		analysis.Causes[i].EvidenceKeys = keys
	}
	return analysis, nil
}

// DraftRule 通过 rule-drafter 工作流将自然语言需求转换为禁用的规则草稿（此处不落库）。
func (e *Service) DraftRule(ctx context.Context, tenantID, text string) (model.AlarmRule, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return model.AlarmRule{}, errors.New("规则描述不能为空")
	}
	prompt := aiprompt.RuleDraft(text)
	result, err := e.runBusinessWorkflow(ctx, tenantID, WorkflowRuleDraft, aiprompt.RuleDraftVersion, prompt, retrievalQuery("告警规则", []string{text}), []string{"query_system_overview"}, 4096, nil)
	if err != nil {
		return model.AlarmRule{}, err
	}
	rule, err := aioutput.DecodeRuleDraft(result.Answer)
	if err != nil {
		return rule, fmt.Errorf("AI 规则草稿格式无效：%w", err)
	}
	now := e.engine.Clock.Now().UnixMilli()
	rule.TenantID, rule.Enabled, rule.Version = tenantID, false, 1
	rule.CreatedAt, rule.UpdatedAt = now, now
	return rule, nil
}

// BusinessRunBudget 返回单次业务 AI 运行的最长耗时预算；
// 上层设置外层上下文截止时间时应参考该预算，确保内层超时生效。
func (e *Service) BusinessRunBudget() time.Duration {
	if e.engine.BusinessRunTimeout > 0 {
		return e.engine.BusinessRunTimeout
	}
	return defaultBusinessRunTimeout
}

type modelStageKey struct{}

func WithModelStage(ctx context.Context, update func(bool)) context.Context {
	return context.WithValue(ctx, modelStageKey{}, update)
}

func (e *Service) streamBusinessRun(ctx context.Context, request ports.AIWorkflowRequest) (ports.AIWorkflowResult, time.Time, error) {
	started := time.Now()
	stage, _ := ctx.Value(modelStageKey{}).(func(bool))
	if stage != nil {
		stage(true)
	}
	result, err := e.engine.AIWorkflows.StreamChat(ctx, request, nil)
	if stage != nil {
		stage(false)
	}
	return result, started, err
}

// AnalyzeAlarm 执行操作员显式触发的告警研判。withKnowledge 由调用方角色决定：
// 使用知识库的研判结果会单独标记范围，仅对有权检索知识库的角色可见。
func (e *Service) AnalyzeAlarm(ctx context.Context, tenantID, alarmID string, withKnowledge bool) (model.AIAnalysis, error) {
	if !e.AIWorkflowsReady() {
		return model.AIAnalysis{}, ErrAIWorkflowsUnavailable
	}
	var err error
	ctx, err = e.authorize(ctx, tenantID, WorkflowAlarmAnalysis)
	if err != nil {
		return model.AIAnalysis{}, err
	}
	alarm, err := e.engine.Repo.GetAlarm(ctx, tenantID, alarmID)
	if err != nil {
		return model.AIAnalysis{}, err
	}
	analysisContext := e.buildAlarmContext(ctx, alarm)
	var knowledge []ports.KnowledgeHit
	scope := model.AIAnalysisScopeNone
	var documents []string
	if withKnowledge {
		identity, hasIdentity := ports.AIRunIdentityFrom(ctx)
		if !hasIdentity || !slices.Contains(identity.Scopes, knowledgeToolScope) {
			return model.AIAnalysis{}, errors.New("当前运行身份无知识库访问权限")
		}
		scope = model.AlarmAnalysisWorkflowID
		knowledge, documents, err = e.alarmAnalysisKnowledge(ctx, alarm, analysisContext.symptoms)
	}
	var analysis model.AIAnalysis
	if err == nil {
		analysis, err = e.runAlarmAnalysisWorkflow(ctx, alarm, analysisContext, knowledge, withKnowledge)
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && e.engine.Metrics != nil {
			e.engine.Metrics.Inc("ai_analysis_timeout_total")
		}
		if e.engine.Metrics != nil {
			e.engine.Metrics.Inc("ai_analysis_failed_total")
		}
		analysis = model.AIAnalysis{
			AlarmID:       alarm.ID,
			Summary:       "AI 研判暂时失败，已保留告警供人工研判。",
			RiskLevel:     alarm.AlarmLevel,
			Model:         aiModelName(e.engine.AI),
			PromptVersion: aiprompt.AlarmFallbackVersion,
			CreatedAt:     e.engine.Clock.Now().UnixMilli(),
			Error:         ports.PublicAIError(err),
		}
	}
	if err == nil && e.engine.Metrics != nil {
		e.engine.Metrics.Inc("ai_analysis_success_total")
	}
	analysis.Status = "succeeded"
	if err != nil {
		analysis.Status = "failed"
	}
	analysis.TenantID = alarm.TenantID
	analysis.AlarmID = alarm.ID
	analysis.KnowledgeScope = scope
	analysis.DeviceAudience = devicescope.Audience(ctx)
	analysis.KnowledgeDocuments = documents
	saveCtx, saveCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer saveCancel()
	if saveErr := e.engine.Repo.SaveAIAnalysis(saveCtx, analysis); saveErr != nil {
		return analysis, saveErr
	}
	if scope != model.AIAnalysisScopeNone || analysis.DeviceAudience != "" {
		// 受知识库或设备范围约束的结果不能广播到租户实时主题。
		return analysis, nil
	}
	payload := mustJSON(analysis)
	_ = e.engine.Bus.Publish(ctx, model.TopicAlarmAIAnalysis, alarm.ID, payload)
	_ = e.engine.Realtime.Publish(ctx, alarm.MQTTTopic("ai-analysis"), payload, 1, false)
	return analysis, nil
}

func aiModelName(client ports.AIClient) string {
	if provider, ok := client.(ports.AIInspectable); ok {
		info := provider.ProviderInfo()
		if name := strings.TrimSpace(info.Model); name != "" {
			return name
		}
		if id := strings.TrimSpace(info.ID); id != "" {
			return id
		}
	}
	return "unavailable"
}

// DraftFlow uses the read-only assistant without action tools. The caller
// validates the graph and assigns its identity, origin and disabled state.
func (e *Service) DraftFlow(ctx context.Context, t, text string) (string, error) {
	prompt := `只输出一份 JSON 物联网设备数据流转（ETL）编排图，根对象含 name,description,nodes,edges。节点为 {id,type,name,config}，边为 {id,source,sourcePort,target}。ID 仅用英文数字与下划线。禁止填 brokers 或外部 HTTP 地址。可用节点：
1) trigger.telemetry（端口 out；config 可填 productId, deviceCategory 如 smoke_detector/water_pressure/electrical_fire）
2) flow.clean（端口 clean/dirty；config 可填 dropNulls:true, dropFields:["raw_hex"], rangePolicy:"DROP_MSG"或"CLAMP", ranges:[{"field":"temperature","min":-40,"max":150}]）
3) flow.dedup（端口 out；config 可填 property, deadband, maxSilenceSeconds）
4) logic.filter（端口 true/false；config 必填 expression 如 temperature > 30 && battery >= 10）
5) logic.switch（端口 case_1..case_N 及 default；config 必填 cases 字符串数组）
6) flow.transform（端口 out；config 可填 rename:{"old":"new"}, computes:[{"target":"pressure_mpa","source":"pressure","scale":0.001,"round":3}], fields:{"building":"{{buildingName}}"}）
7) output.kafka（端口 success/fail；config 必填 topic 如 "iot.telemetry.cleaned"，可填 keyTemplate:"{{deviceId}}", envelope:true）
8) output.mqtt（端口 success/fail；config 必填 topic 如 "iot/clean/{{productId}}/{{deviceId}}"，可填 qos:1, envelope:true）
最多 16 节点，必须无环且以 trigger.* 开头。用户需求如下：` + text
	result, err := e.runBusinessWorkflow(ctx, t, WorkflowOpsReport, "flow-draft-v2", prompt, "", nil, 4096, nil)
	return result.Answer, err
}
