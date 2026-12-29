package einoruntime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	einomodel "github.com/cloudwego/eino/components/model"

	"iot-platform/internal/adapters/ai/endpoint"
	"iot-platform/internal/ports"
)

// ModelFactory 为单次工作流运行构造 Eino ToolCallingChatModel。
// 测试中可覆盖该工厂以注入确定性桩模型。
type ModelFactory func(ctx context.Context, cfg ports.AIPluginConfig, maxTokens int, jsonObject bool) (einomodel.ToolCallingChatModel, error)

// ValidateProviderConfig 校验 cfg 指定了受支持的模型提供方及安全的 HTTP(S) 端点。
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

// DefaultModelFactory 基于 eino-ext openai 构造 Eino ChatModel
// （原生兼容 DeepSeek 与通用 OpenAI 兼容端点），并与模型管理共享受限 netguard HTTP 客户端。
func DefaultModelFactory(ctx context.Context, cfg ports.AIPluginConfig, maxTokens int, jsonObject bool) (einomodel.ToolCallingChatModel, error) {
	provider := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if provider == "" {
		provider = "deepseek"
	}
	if provider != "deepseek" && provider != "openai-compatible" {
		return nil, fmt.Errorf("unsupported AI provider %q", provider)
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" && provider == "deepseek" {
		baseURL = "https://api.deepseek.com"
	}
	apiKey := strings.TrimSpace(cfg.APIKey)
	if provider == "deepseek" && apiKey == "" {
		return nil, errors.New("DeepSeek API Key 尚未配置，请先在模型管理中设置")
	}
	if maxTokens <= 0 {
		maxTokens = cfg.MaxTokens
	}
	if maxTokens <= 0 {
		maxTokens = 4096
	}
	cm, _, err := endpoint.NewOpenAIChatModel(ctx, endpoint.OpenAIChatOptions{
		BaseURL:    baseURL,
		Model:      cfg.Model,
		APIKey:     apiKey,
		MaxTokens:  maxTokens,
		JSONObject: jsonObject,
		Timeout:    5 * time.Minute,
	})
	return cm, err
}
