package aiworkflow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// DefaultWorkflowKnowledgeBinding 返回管理员尚未为该 Agent 保存策略时的默认知识检索配置。
func DefaultWorkflowKnowledgeBinding(tenantID, workflowID string) model.WorkflowKnowledgeBinding {
	if workflowID == "system-observer" {
		return model.WorkflowKnowledgeBinding{TenantID: tenantID, WorkflowID: workflowID, RetrievalMode: "disabled", TopK: 5, MinScore: 0.25, NoMatchPolicy: "allow-model"}
	}
	return model.WorkflowKnowledgeBinding{TenantID: tenantID, WorkflowID: workflowID, RetrievalMode: "always", TopK: 5, MinScore: 0.25, NoMatchPolicy: "allow-model"}
}

// SearchWorkflowKnowledge 仅检索绑定到当前 Agent 的文档；
// 若所配索引不支持工作流级过滤则直接报错，绝不降级为全租户检索。
func SearchWorkflowKnowledge(ctx context.Context, kb ports.KnowledgeBase, tenantID, question string, binding model.WorkflowKnowledgeBinding) ([]ports.KnowledgeHit, error) {
	if filtered, ok := kb.(ports.FilteredKnowledgeBase); ok {
		return filtered.SearchKnowledge(ctx, ports.KnowledgeSearchRequest{TenantID: tenantID, WorkflowID: binding.WorkflowID, Question: question, Limit: binding.TopK, MinScore: binding.MinScore, ProductIDs: binding.ProductIDs, Categories: binding.Categories, Tags: binding.Tags})
	}
	return nil, errors.New("workflow-bound knowledge search is not supported by the configured index")
}

// alarmAnalysisKnowledge 按告警研判智能体（alarm-handler）的知识策略检索证据，
// 返回命中片段及去重后的来源文档 ID 列表。
func (e *Service) alarmAnalysisKnowledge(ctx context.Context, alarm model.Alarm, symptoms []string) ([]ports.KnowledgeHit, []string, error) {
	binding, err := e.engine.Repo.GetWorkflowKnowledgeBinding(ctx, alarm.TenantID, model.AlarmAnalysisWorkflowID)
	if err != nil {
		return nil, nil, fmt.Errorf("读取告警研判知识策略失败：%w", err)
	}
	if binding.WorkflowID == "" {
		binding = DefaultWorkflowKnowledgeBinding(alarm.TenantID, model.AlarmAnalysisWorkflowID)
	}
	if binding.RetrievalMode == "disabled" {
		return nil, nil, nil
	}
	if e.engine.KB == nil {
		return nil, nil, errors.New("知识库未配置，无法按告警研判智能体检索")
	}
	// 检索词包含实际观测现象（如“温度 85℃ 持续上升”），以便召回故障与阈值指引而不止通用流程。
	question := ports.BoundKnowledgeQuery(strings.Join(append([]string{alarm.AlarmType, alarm.DeviceType}, append(symptoms, "处置 SOP 维修")...), " "))
	hits, err := SearchWorkflowKnowledge(ctx, e.engine.KB, alarm.TenantID, question, binding)
	if err != nil {
		return nil, nil, fmt.Errorf("检索告警研判知识失败：%w", err)
	}
	if len(hits) == 0 && binding.NoMatchPolicy == "require-evidence" {
		return nil, nil, errors.New("告警研判智能体要求知识证据，但未检索到匹配内容")
	}
	documents := []string{}
	seen := map[string]bool{}
	for _, hit := range hits {
		if hit.DocumentID != "" && !seen[hit.DocumentID] {
			seen[hit.DocumentID] = true
			documents = append(documents, hit.DocumentID)
		}
	}
	return hits, documents, nil
}
