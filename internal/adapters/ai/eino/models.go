package einoruntime

import (
	"context"
	"errors"
	"fmt"
	"iot-platform/internal/adapters/ai/endpoint"

	"strings"

	"time"

	"github.com/cloudwego/eino-ext/components/model/openai"
	einomodel "github.com/cloudwego/eino/components/model"

	"iot-platform/internal/ports"
)

// ModelFactory constructs an Eino ToolCallingChatModel for a single workflow
// run. Tests may override this to inject deterministic mock models.
type ModelFactory func(ctx context.Context, cfg ports.AIPluginConfig, maxTokens int, jsonObject bool) (einomodel.ToolCallingChatModel, error)

// ValidateProviderConfig checks that cfg names a supported provider and a
// safe HTTP(S) endpoint.
func ValidateProviderConfig(cfg ports.AIPluginConfig, localAIHosts string) (ports.AIPluginConfig, error) {
	provider := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if provider != "deepseek" && provider != "openai-compatible" {
		return cfg, errors.New("AI workflow provider must be deepseek or openai-compatible")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" && provider == "deepseek" {
		baseURL = "https://api.deepseek.com"
	}
	if _, err := endpoint.ProviderURL(baseURL, localAIHosts); err != nil {
		return cfg, err
	}
	modelName := strings.TrimSpace(cfg.Model)
	if modelName == "" {
		return cfg, errors.New("AI workflow model is required")
	}
	apiKey := strings.TrimSpace(cfg.APIKey)
	if provider == "deepseek" && apiKey == "" {
		return cfg, errors.New("AI workflow API key is required")
	}
	cfg.Provider = provider
	cfg.BaseURL = baseURL
	cfg.Model = modelName
	cfg.APIKey = apiKey
	return cfg, nil
}

// DefaultModelFactory builds an Eino ChatModel backed by eino-ext openai
// (which natively supports both DeepSeek and OpenAI-compatible endpoints),
// mounting the netguard HTTP client.
func DefaultModelFactory(ctx context.Context, cfg ports.AIPluginConfig, maxTokens int, jsonObject bool) (einomodel.ToolCallingChatModel, error) {
	provider := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if provider == "" {
		provider = "deepseek"
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" && provider == "deepseek" {
		baseURL = "https://api.deepseek.com"
	}
	u, err := endpoint.ProviderURL(baseURL, endpoint.LocalHosts())
	if err != nil {
		return nil, err
	}
	httpClient := endpoint.Client(u, 5*time.Minute)
	if maxTokens <= 0 {
		maxTokens = cfg.MaxTokens
	}
	if maxTokens <= 0 {
		maxTokens = 4096
	}
	switch provider {
	case "deepseek", "openai-compatible":
		apiKey := strings.TrimSpace(cfg.APIKey)
		if provider == "deepseek" && apiKey == "" {
			return nil, errors.New("DeepSeek API Key 尚未配置，请先在模型管理中设置")
		}
		if apiKey == "" {
			// Local OpenAI-compatible gateways (vLLM/Ollama) accept a placeholder key.
			apiKey = "not-required"
		}
		mt := maxTokens
		oaiCfg := &openai.ChatModelConfig{
			APIKey:     apiKey,
			BaseURL:    baseURL,
			Model:      strings.TrimSpace(cfg.Model),
			MaxTokens:  &mt,
			HTTPClient: httpClient,
		}
		if jsonObject {
			oaiCfg.ResponseFormat = &openai.ChatCompletionResponseFormat{
				Type: openai.ChatCompletionResponseFormatTypeJSONObject,
			}
		}
		return openai.NewChatModel(ctx, oaiCfg)
	default:
		return nil, fmt.Errorf("unsupported AI provider %q", provider)
	}
}
