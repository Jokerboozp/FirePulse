package einoruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	einomodel "github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"

	"iot-platform/internal/aioutput"
	"iot-platform/internal/aitools"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
)

// isStructuredWorkflow 判断 workflowID 是否采用单轮 JSON 约束生成加一次校验反馈重试。
func isStructuredWorkflow(workflowID string) bool {
	return workflowID == "rule-drafter"
}

func structuredCorrectionTurn(valErr error) *schema.Message {
	return schema.UserMessage(fmt.Sprintf(
		"你刚才输出的 JSON 未通过平台业务校验，具体错误：%s。请严格修正后仅输出一个合法的 JSON 对象，不要附加额外说明。",
		valErr.Error(),
	))
}

func generateValidatedJSON(
	ctx context.Context,
	engine *core.Engine,
	tenantID, workflowID string,
	msgs []*schema.Message,
	maxRetries int,
	cm einomodel.ToolCallingChatModel,
	observer *runObserver,
) (string, error) {

	history := append([]*schema.Message(nil), msgs...)
	for attempt := 0; ; attempt++ {
		agent, err := newAgent(ctx, workflowID, "结构化生成", meteredModel{cm, observer, 0}, nil, 1)
		if err != nil {
			return "", err
		}
		answer, err := runAgent(ctx, agent, history, false, nil)
		if err != nil {
			return "", err
		}
		content := strings.TrimSpace(answer)
		valErr := validateStructuredOutput(ctx, engine, tenantID, workflowID, content)
		if valErr == nil {
			return content, nil
		}
		if attempt >= maxRetries {
			return "", valErr
		}
		history = append(history, schema.AssistantMessage(content, nil), structuredCorrectionTurn(valErr))
	}
}

func runStructuredWorkflow(
	ctx context.Context,
	engine *core.Engine,
	tenantID, workflowID, systemPrompt, userPrompt string,
	cm einomodel.ToolCallingChatModel,
	observer *runObserver,
) (string, error) {
	if workflowID == "rule-drafter" && engine != nil {
		if overview, err := aitools.QuerySystemOverview(ctx, engine, aitools.Options{StrictScope: true}, aitools.SystemOverviewInput{}); err == nil && len(overview) > 0 {
			if raw, mErr := json.Marshal(overview); mErr == nil {
				userPrompt += "\n\n[平台当前系统概览（只读参考，严禁编造不存在的产品或设备）]\n" + string(raw)
			}
		}
	}
	msgs := []*schema.Message{
		schema.SystemMessage(systemPrompt),
		schema.UserMessage(userPrompt),
	}
	return generateValidatedJSON(ctx, engine, tenantID, workflowID, msgs, 1, cm, observer)
}

// repairStructuredAnswer 在结构化工作流输出未通过平台校验时（如 ADK 运行后的 alarm-handler），
// 以 JSON 模式要求模型修正一次；若修正后仍不合规，则返回校验错误。
func repairStructuredAnswer(
	ctx context.Context,
	engine *core.Engine,
	tenantID, workflowID, systemPrompt, userPrompt, badAnswer string,
	valErr error,
	cm einomodel.ToolCallingChatModel,
	observer *runObserver,
) (string, error) {
	msgs := []*schema.Message{
		schema.SystemMessage(systemPrompt),
		schema.UserMessage(userPrompt),
		schema.AssistantMessage(badAnswer, nil),
		structuredCorrectionTurn(valErr),
	}
	return generateValidatedJSON(ctx, engine, tenantID, workflowID, msgs, 0, cm, observer)
}

func validateStructuredOutput(ctx context.Context, engine *core.Engine, tenantID, workflowID, content string) error {
	if strings.TrimSpace(content) == "" {
		return errors.New("输出内容为空")
	}
	switch workflowID {
	case "rule-drafter":
		rule, err := aioutput.DecodeRuleDraft(content)
		if err != nil {
			return err
		}
		if engine != nil && tenantID != "" {
			rule.TenantID = tenantID
			rule.Enabled = false
			rule.Expression = ""
			if rule.Match == "" {
				rule.Match = "all"
			}
			if _, _, err := engine.ValidateRuleDraft(ctx, rule); err != nil {
				return err
			}
		}
		return nil
	case model.AlarmAnalysisWorkflowID:
		_, err := aioutput.DecodeAlarmAnalysis(content, "validation", "validation")
		return err
	default:
		return nil
	}
}
