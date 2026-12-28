package aiadapter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	einomodel "github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"

	"iot-platform/internal/adapters/ai/endpoint"
	"iot-platform/internal/ports"
)

const maxAIProviderResponseBytes = endpoint.MaxProviderResponseBytes

// OpenAICompatible wraps CloudWeGo Eino's OpenAI-compatible ChatModel
// component (supporting DeepSeek and generic OpenAI-compatible endpoints)
// behind the shared bounded netguard HTTP client for model management health
// checks and connection tests.
type OpenAICompatible struct {
	providerID, providerName, baseURL, model, apiKey string
	http                                             *http.Client
	chatModel                                        einomodel.ToolCallingChatModel
}

func NewOpenAICompatible(providerID, providerName, baseURL, modelName, apiKey string) (*OpenAICompatible, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	modelName = strings.TrimSpace(modelName)
	if modelName == "" {
		return nil, fmt.Errorf("AI provider model is required")
	}
	trimmedKey := strings.TrimSpace(apiKey)
	if strings.EqualFold(strings.TrimSpace(providerID), "deepseek") && trimmedKey == "" {
		return nil, fmt.Errorf("initialize %s client: apiKey is required", providerName)
	}
	cm, client, err := endpoint.NewOpenAIChatModel(context.Background(), endpoint.OpenAIChatOptions{
		BaseURL: baseURL,
		Model:   modelName,
		APIKey:  trimmedKey,
		Timeout: 2 * time.Minute,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize %s client: %w", providerName, err)
	}
	return &OpenAICompatible{
		providerID:   providerID,
		providerName: providerName,
		baseURL:      baseURL,
		model:        modelName,
		apiKey:       trimmedKey,
		http:         client,
		chatModel:    cm,
	}, nil
}

func (o *OpenAICompatible) call(ctx context.Context, system, user string) (string, error) {
	msg, err := o.chatModel.Generate(ctx, []*schema.Message{
		schema.SystemMessage(system),
		schema.UserMessage(user),
	})
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if errors.Is(err, endpoint.ErrResponseTooLarge) {
			return "", fmt.Errorf("%s response exceeded the size limit", o.providerName)
		}
		return "", fmt.Errorf("%s request failed", o.providerName)
	}
	if msg == nil || strings.TrimSpace(msg.Content) == "" {
		return "", fmt.Errorf("%s returned an empty response", o.providerName)
	}
	return msg.Content, nil
}

func (o *OpenAICompatible) Chat(ctx context.Context, tenant, question string) (string, error) {
	return o.call(ctx, "你是消防物联网运维助手。仅依据受控平台数据回答，缺少数据时明确说明，不能直接控制设备。租户："+tenant, question)
}

func (o *OpenAICompatible) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, o.baseURL+"/models", nil)
	if err != nil {
		return fmt.Errorf("%s health check could not be created", o.providerName)
	}
	if o.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+o.apiKey)
	}
	resp, err := o.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%s health check failed", o.providerName)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s", o.providerName, resp.Status)
	}
	return nil
}

func (o *OpenAICompatible) ProviderInfo() ports.AIPluginInfo {
	return ports.AIPluginInfo{ID: o.providerID, Name: o.providerName, Description: "OpenAI-compatible model provider plugin", DefaultBaseURL: o.baseURL, DefaultModel: o.model, Model: o.model, RequiresAPIKey: o.providerID == "deepseek", Enabled: true, Capabilities: []string{"chat", "alarm-analysis", "rule-draft", "json-output"}}
}

var _ ports.AIClient = (*OpenAICompatible)(nil)
var _ ports.AIInspectable = (*OpenAICompatible)(nil)
