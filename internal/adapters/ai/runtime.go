package aiadapter

import (
	"context"
	"strings"
	"sync"

	"iot-platform/internal/ports"
)

// RuntimeProvider 是具体模型提供方之上的轻量原子切换封装。
// 模型管理用它执行连通性测试与健康检查；业务工作流则通过 Eino 使用当前选定配置。
type RuntimeProvider struct {
	mu       sync.RWMutex
	registry *ProviderRegistry
	client   ports.AIClient
	config   ports.AIPluginConfig
}

func NewRuntimeProvider(registry *ProviderRegistry, config ports.AIPluginConfig) (*RuntimeProvider, error) {
	// 首次安装时须保持可用，以便管理员进入界面填写密钥。
	// Configure 与 registry.Create 在激活前仍要求有效密钥。
	if normalizeProvider(config.Provider) == "deepseek" && strings.TrimSpace(config.APIKey) == "" {
		return &RuntimeProvider{registry: registry, client: unconfiguredDeepSeek{}, config: normalizeConfig(config)}, nil
	}
	client, err := registry.Create(config)
	if err != nil {
		return nil, err
	}
	return &RuntimeProvider{registry: registry, client: client, config: normalizeConfig(config)}, nil
}

func normalizeConfig(config ports.AIPluginConfig) ports.AIPluginConfig {
	config.Provider = normalizeProvider(config.Provider)
	return config
}

func normalizeProvider(provider string) string {
	return strings.ToLower(strings.TrimSpace(provider))
}

func (r *RuntimeProvider) current() ports.AIClient {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.client
}

func (r *RuntimeProvider) CurrentConfig() ports.AIPluginConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.config
}

// Configure 校验并安装模型客户端，但不主动请求远端服务。
// 连通性测试和健康检查为显式操作，避免远端端点暂时不可达时阻塞配置保存。
func (r *RuntimeProvider) Configure(_ context.Context, config ports.AIPluginConfig) error {
	config = normalizeConfig(config)
	client, err := r.registry.Create(config)
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.client = client
	r.config = config
	r.mu.Unlock()
	return nil
}

func (r *RuntimeProvider) Chat(ctx context.Context, tenant, question string) (string, error) {
	return r.current().Chat(ctx, tenant, question)
}

func (r *RuntimeProvider) Health(ctx context.Context) error {
	return r.current().Health(ctx)
}

func (r *RuntimeProvider) ProviderInfo() ports.AIPluginInfo {
	if provider, ok := r.current().(ports.AIInspectable); ok {
		return provider.ProviderInfo()
	}
	return ports.AIPluginInfo{ID: r.CurrentConfig().Provider, Name: r.CurrentConfig().Provider, Enabled: true}
}

var _ ports.AIClient = (*RuntimeProvider)(nil)
var _ ports.AIInspectable = (*RuntimeProvider)(nil)
var _ ports.AIProviderRuntime = (*RuntimeProvider)(nil)
