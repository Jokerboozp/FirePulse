package einoruntime

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/cloudwego/eino/adk"
	einomodel "github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/compose"
	"github.com/cloudwego/eino/schema"

	"iot-platform/internal/aitools"
	"iot-platform/internal/auth"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

var errEmptyModelOutput = errors.New("模型未返回有效内容")

// System messages are already assembled by the platform. Keep JSON examples
// literal even when AgentTool uses the parent session.
func newAgent(ctx context.Context, name, desc string, cm meteredModel, tools []tool.BaseTool, iterations int) (*adk.ChatModelAgent, error) {
	return adk.NewChatModelAgent(ctx, &adk.ChatModelAgentConfig{
		Name: name, Description: desc, Model: cm, MaxIterations: iterations,
		ToolsConfig: adk.ToolsConfig{ToolsNodeConfig: compose.ToolsNodeConfig{Tools: tools, ExecuteSequentially: true}},
	})
}

func runAgent(ctx context.Context, ag adk.Agent, messages []*schema.Message, stream bool, emit func(string)) (string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	runner := adk.NewRunner(ctx, adk.RunnerConfig{Agent: ag, EnableStreaming: stream})
	it := runner.Run(ctx, messages)
	var answer strings.Builder
	var firstErr error
	for {
		ev, ok := it.Next()
		if !ok {
			break
		}
		if ev.Err != nil && firstErr == nil {
			firstErr = ev.Err
			cancel()
		}
		if ev.Output == nil || ev.Output.MessageOutput == nil {
			continue
		}
		out := ev.Output.MessageOutput
		if firstErr != nil || out.Role == schema.Tool || ev.AgentName != ag.Name(ctx) {
			if out.MessageStream != nil {
				out.MessageStream.Close()
			}
			continue
		}
		if !out.IsStreaming {
			if out.Message != nil && out.Message.Role == schema.Assistant && out.Message.Content != "" {
				if emit == nil && len(out.Message.ToolCalls) == 0 {
					answer.Reset()
				} else if emit != nil && answer.Len() > 0 {
					answer.WriteString("\n\n")
					emit("\n\n")
				}
				answer.WriteString(out.Message.Content)
				if emit != nil {
					emit(out.Message.Content)
				}
			}
			continue
		}
		var turn strings.Builder
		hasToolCalls := false
		turnSeparated := false
		for {
			msg, err := out.MessageStream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				firstErr = err
				cancel()
				break
			}
			if msg == nil || msg.Role == schema.Tool {
				continue
			}
			if len(msg.ToolCalls) > 0 {
				hasToolCalls = true
			}
			if msg.Content == "" {
				continue
			}
			if emit != nil {
				if !turnSeparated && answer.Len() > 0 {
					answer.WriteString("\n\n")
					emit("\n\n")
				}
				turnSeparated = true
				answer.WriteString(msg.Content)
				emit(msg.Content)
			} else {
				turn.WriteString(msg.Content)
			}
			if ctx.Err() != nil {
				firstErr = context.Cause(ctx)
				break
			}
		}
		out.MessageStream.Close()
		if emit == nil && turn.Len() > 0 {
			if !hasToolCalls || answer.Len() == 0 {
				answer.Reset()
				answer.WriteString(turn.String())
			}
		}
	}
	if firstErr != nil {
		return answer.String(), firstErr
	}
	if ctx.Err() != nil {
		return answer.String(), context.Cause(ctx)
	}
	if strings.TrimSpace(answer.String()) == "" {
		return "", errEmptyModelOutput
	}
	return answer.String(), nil
}

func (r *Runtime) runChatAgent(ctx context.Context, req ports.AIWorkflowRequest, manifest ports.AIWorkflowManifest, cm einomodel.ToolCallingChatModel, o *runObserver, cfg ports.AIPluginConfig) (string, error) {
	var tools []tool.BaseTool
	if r.engine != nil && o.reviewMode == "" {
		raw, err := aitools.BuildEinoTools(r.engine, filterAllowedTools(ctx, manifest.AllowedTools))
		if err != nil {
			return "", err
		}
		for _, base := range raw {
			info, err := base.Info(ctx)
			if err != nil {
				return "", err
			}
			name := aitools.CanonicalName(info.Name)
			if name == aitools.ToolCreateRuleDraft && (req.OneShot || manifest.ID != "ops-assistant") {
				continue
			}
			inv, ok := base.(tool.InvokableTool)
			if !ok {
				return "", errors.New("不支持的智能体工具类型")
			}
			tools = append(tools, observedTool{InvokableTool: inv, name: name, o: o})
		}
	}
	if r.scenes["ops-chat"] && manifest.ID == "ops-assistant" && !req.OneShot && len(tools) > 0 {
		delegates, err := r.opsExperts(ctx, cfg, req.MaxTokens, o)
		if err != nil {
			return "", err
		}
		tools = append(tools, delegates...)
		if o.maxCalls < 8 {
			o.maxCalls = 8
		}
		manifest.Persona += "\n简单查询直接回答。需要调用 history_expert 或 trend_expert 复核时，必须先完成只读查询并获取返回的证据编号（如 call_1），再在下一轮仅将该编号作为 request 传入（切勿与只读查询同一轮并行调用，也禁止传入设备 ID、历史对话或自由文本）。不得将未经核实的重复告警称为误报。"
	}
	reserve := 0
	emit := o.sendTextDelta
	if manifest.ID == model.AlarmAnalysisWorkflowID {
		reserve = 1
		emit = nil
	}
	iters := o.maxCalls - reserve
	if len(tools) == 0 {
		iters = 1
	}
	ag, err := newAgent(ctx, manifest.ID, manifest.Name, meteredModel{cm, o, reserve}, tools, iters)
	if err != nil {
		return "", err
	}
	out, err := runAgent(ctx, ag, r.buildMessages(ctx, req, manifest, cfg.SupportsVision), true, emit)
	if errors.Is(err, errEmptyModelOutput) {
		o.mu.Lock()
		reasoning := o.usage.ReasoningTokens
		o.mu.Unlock()
		if reasoning > 0 {
			return "", &ports.AIRequestError{Message: "模型思考耗尽最大输出上限（maxTokens），未生成最终正文；请在模型管理中适当调大最大输出后重试"}
		}
	}
	return out, err
}

// filterAllowedTools hides manifest tools that are not granted by the current
// MCP run token so the model does not invoke unauthorized tools and abort the
// agent loop (for example during scoped health inspections).
func filterAllowedTools(ctx context.Context, allowed []string) []string {
	claims, ok := auth.ClaimsFromContext(ctx)
	if !ok || claims.TokenUse != auth.TokenWorkflowMCP {
		return allowed
	}
	out := make([]string, 0, len(allowed))
	for _, name := range allowed {
		toolName := strings.TrimPrefix(strings.TrimSpace(name), "mcp__iot__")
		scope := ports.MCPToolScope(toolName)
		if scope == "" || claims.HasScope(scope) {
			out = append(out, name)
		}
	}
	return out
}

// buildMessages assembles the system persona, optional sliding-window
// conversation history from AIConversationStore, and the current user turn.
func (r *Runtime) buildMessages(ctx context.Context, req ports.AIWorkflowRequest, manifest ports.AIWorkflowManifest, supportsVision bool) []*schema.Message {
	msgs := make([]*schema.Message, 0, conversationHistoryN+2)
	if strings.TrimSpace(manifest.Persona) != "" {
		msgs = append(msgs, schema.SystemMessage(manifest.Persona))
	}
	if !req.OneShot && r.conversations != nil && req.RawConversationID != "" && req.TenantID != "" && req.Actor != "" {
		_, history, err := r.conversations.GetAIConversation(ctx, req.TenantID, req.Actor, req.RawConversationID, req.AccessVersion, conversationHistoryN)
		if err == nil {
			for _, m := range history {
				text := strings.TrimSpace(m.Text)
				if text == "" {
					continue
				}
				switch m.Role {
				case "user":
					msgs = append(msgs, schema.UserMessage(text))
				case "assistant":
					msgs = append(msgs, schema.AssistantMessage(text, nil))
				}
			}
		}
	}
	if supportsVision && len(req.Images) > 0 {
		parts := make([]schema.MessageInputPart, 0, 1+len(req.Images))
		parts = append(parts, schema.MessageInputPart{
			Type: schema.ChatMessagePartTypeText,
			Text: req.Question,
		})
		added := 0
		for _, img := range req.Images {
			if added >= 2 {
				break
			}
			b64 := strings.TrimSpace(img.Base64Data)
			if b64 == "" {
				continue
			}
			mimeType := img.ContentType
			if mimeType == "" {
				mimeType = "image/jpeg"
			}
			parts = append(parts, schema.MessageInputPart{
				Type: schema.ChatMessagePartTypeImageURL,
				Image: &schema.MessageInputImage{
					MessagePartCommon: schema.MessagePartCommon{
						Base64Data: &b64,
						MIMEType:   mimeType,
					},
					Detail: schema.ImageURLDetailAuto,
				},
			})
			added++
		}
		if added > 0 {
			msgs = append(msgs, &schema.Message{
				Role:                  schema.User,
				UserInputMultiContent: parts,
			})
			return msgs
		}
	}
	msgs = append(msgs, schema.UserMessage(req.Question))
	return msgs
}
