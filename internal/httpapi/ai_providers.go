package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"iot-platform/internal/adapters/ai/endpoint"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func disabledModelMessage(info ports.AIPluginInfo) string {
	if info.Enabled {
		return ""
	}
	if info.ID == "deepseek" {
		return "请在模型管理中配置 DeepSeek API Key"
	}
	return "AI 模型尚未启用"
}

// 工作流引擎在无可用模型时仍可提供清单与知识库服务。
// 每次请求直接读取当前 Provider，使保存密钥后立即生效，无需在热路径探测远端端点。
func (s *Server) modelUnavailableReason() string {
	if provider, ok := s.engine.AI.(ports.AIInspectable); ok {
		return disabledModelMessage(provider.ProviderInfo())
	}
	return ""
}

func (s *Server) aiProviders(w http.ResponseWriter, r *http.Request) {
	pagination := parseListPagination(r)
	items := []ports.AIPluginInfo{}
	if s.AIPlugins != nil {
		items = s.AIPlugins.List()
	}
	for index := range items {
		if !s.canConfigureAI(r) {
			items[index].DefaultBaseURL = ""
		}
	}
	active := ports.AIPluginInfo{ID: "disabled", Name: "未启用", Enabled: false}
	if provider, ok := s.engine.AI.(ports.AIInspectable); ok {
		active = provider.ProviderInfo()
	}
	healthy := false
	healthMessage := disabledModelMessage(active)
	if active.Enabled && s.engine.AI != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := s.engine.AI.Health(ctx); err != nil {
			healthMessage = "连接异常"
			if s.log != nil {
				s.log.WarnContext(r.Context(), "AI provider health check failed", "provider", active.ID, "model", active.Model, "error", err)
			}
		} else {
			healthy = true
			healthMessage = "连接正常"
		}
	}
	active.DefaultBaseURL = ""
	items, total := pageItems(items, pagination)
	meta := map[string]any{"active": active, "healthy": healthy, "healthMessage": healthMessage, "mode": "eino"}
	if s.aiProviderRuntime != nil {
		meta["config"] = s.aiProviderConfigView(r, s.aiProviderRuntime.CurrentConfig(), active)
	}
	writeList(w, 200, items, total, pagination, meta)
}

func effectiveAIMaxTokens(value int) int {
	if value < 128 || value > 8192 {
		return 2048
	}
	return value
}

func (s *Server) aiProviderConfigView(r *http.Request, config ports.AIPluginConfig, info ports.AIPluginInfo) map[string]any {
	key := strings.TrimSpace(config.APIKey)
	view := map[string]any{
		"provider":         config.Provider,
		"providerName":     info.Name,
		"model":            config.Model,
		"maxTokens":        effectiveAIMaxTokens(config.MaxTokens),
		"supportsVision":   config.SupportsVision,
		"apiKeyConfigured": key != "",
		"active":           info.Enabled,
	}
	if s.canConfigureAI(r) {
		view["baseUrl"] = config.BaseURL
		if key != "" {
			view["apiKeyHint"] = key[:min(len(key), 4)] + "***"
		}
	}
	return view
}

func (s *Server) aiProviderConfig(w http.ResponseWriter, r *http.Request) {
	if s.aiProviderRuntime == nil {
		problem(w, http.StatusServiceUnavailable, "AI provider runtime is unavailable")
		return
	}
	info := s.aiProviderRuntime.ProviderInfo()
	write(w, http.StatusOK, s.aiProviderConfigView(r, s.aiProviderRuntime.CurrentConfig(), info))
}

func (s *Server) updateAIProviderConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requirePlatformAIConfig(w, r) {
		return
	}
	if s.aiProviderRuntime == nil {
		problem(w, http.StatusServiceUnavailable, "AI provider runtime is unavailable")
		return
	}
	s.aiProviderUpdateMu.Lock()
	defer s.aiProviderUpdateMu.Unlock()
	var in struct {
		Provider       string  `json:"provider"`
		BaseURL        string  `json:"baseUrl"`
		Model          string  `json:"model"`
		APIKey         *string `json:"apiKey"`
		MaxTokens      *int    `json:"maxTokens"`
		SupportsVision *bool   `json:"supportsVision"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	provider := strings.ToLower(strings.TrimSpace(in.Provider))
	if provider != "deepseek" && provider != "openai-compatible" {
		problem(w, http.StatusUnprocessableEntity, "模型来源必须是 deepseek 或 openai-compatible")
		return
	}
	current := s.aiProviderRuntime.CurrentConfig()
	if s.aiProviderStore != nil {
		// 自本进程上次同步以来其他副本可能已保存新配置；保留的 API Key 与回滚目标均以持久化配置为准。
		if saved, found, err := s.aiProviderStore.LoadAIProviderConfig(r.Context()); err != nil {
			problem(w, http.StatusServiceUnavailable, "读取已保存的模型配置失败，请稍后重试")
			return
		} else if found {
			current = saved
		}
	}
	baseURL := strings.TrimRight(strings.TrimSpace(in.BaseURL), "/")
	if baseURL == "" && provider == "deepseek" {
		baseURL = "https://api.deepseek.com"
	}
	if err := s.validateAIProviderURL(baseURL); err != nil {
		problem(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	if len([]rune(baseURL)) > 2048 {
		problem(w, http.StatusUnprocessableEntity, "baseUrl 不能超过 2048 个字符")
		return
	}
	modelName := strings.TrimSpace(in.Model)
	if modelName == "" {
		if provider == current.Provider {
			modelName = current.Model
		}
		if modelName == "" && s.AIPlugins != nil {
			for _, item := range s.AIPlugins.List() {
				if item.ID == provider {
					modelName = item.DefaultModel
					break
				}
			}
		}
	}
	if !validAIModelName(modelName) {
		problem(w, http.StatusUnprocessableEntity, "model 名称只能以字母或数字开头，并包含字母、数字、点、冒号、斜线、下划线或短横线")
		return
	}
	apiKey := ""
	if in.APIKey != nil {
		apiKey = strings.TrimSpace(*in.APIKey)
	} else if provider == current.Provider && sameProviderURL(baseURL, current.BaseURL) {
		// 已保存的密钥仅会发送到其原绑定地址。
		apiKey = current.APIKey
	}
	// 部分兼容 API 服务不要求提供 API Key。
	if provider == "deepseek" && apiKey == "" {
		problem(w, http.StatusUnprocessableEntity, "DeepSeek 必须填写 API Key")
		return
	}
	maxTokens := effectiveAIMaxTokens(current.MaxTokens)
	if in.MaxTokens != nil {
		if *in.MaxTokens < 128 || *in.MaxTokens > 8192 {
			problem(w, http.StatusUnprocessableEntity, "最大输出词元必须在 128 到 8192 之间")
			return
		}
		maxTokens = *in.MaxTokens
	}
	supportsVision := current.SupportsVision
	if in.SupportsVision != nil {
		supportsVision = *in.SupportsVision
	} else if provider != current.Provider && provider == "deepseek" {
		supportsVision = false
	}
	candidate := ports.AIPluginConfig{Provider: provider, BaseURL: baseURL, Model: modelName, APIKey: apiKey, MaxTokens: maxTokens, SupportsVision: supportsVision}
	configureCtx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	if err := s.aiProviderRuntime.Configure(configureCtx, candidate); err != nil {
		problem(w, http.StatusBadGateway, "模型服务配置无效，请检查地址、模型和接口密钥")
		return
	}
	if s.aiWorkflowProvider != nil {
		if err := s.aiWorkflowProvider.ConfigureProvider(configureCtx, candidate); err != nil {
			s.rollbackAIProvider(current)
			problem(w, http.StatusBadGateway, "AI 工作流引擎更新失败，Provider 未切换")
			return
		}
	}
	if s.aiProviderStore != nil {
		persistCtx, persistCancel := context.WithTimeout(r.Context(), 5*time.Second)
		err := s.aiProviderStore.SaveAIProviderConfig(persistCtx, candidate)
		persistCancel()
		if err != nil {
			if s.log != nil {
				s.log.ErrorContext(r.Context(), "persist AI provider config", "provider", provider, "model", modelName, "error", err)
			}
			// 后台对账会下发已持久化配置，未落库的切换几秒后就会被静默覆盖；
			// 因此立即回滚并向调用方反馈实际生效的配置。
			s.rollbackAIProvider(current)
			s.fail(w, r, err, "模型配置保存失败，原配置继续生效")
			return
		}
	}
	s.audit(r, "ai.provider.update", "ai-provider", provider, map[string]any{"model": modelName, "apiKeyConfigured": apiKey != ""})
	info := s.aiProviderRuntime.ProviderInfo()
	write(w, http.StatusOK, s.aiProviderConfigView(r, candidate, info))
}

// rollbackAIProvider 在直连运行时与所有工作流运行时实例上恢复原 Provider。
// 恢复失败时记录日志，后续由后台对账继续下发已存储的原配置。
func (s *Server) rollbackAIProvider(previous ports.AIPluginConfig) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.aiProviderRuntime.Configure(ctx, previous); err != nil && s.log != nil {
		s.log.Error("restore AI provider runtime", "provider", previous.Provider, "error", err)
	}
	if s.aiWorkflowProvider == nil {
		return
	}
	if err := s.aiWorkflowProvider.ConfigureProvider(ctx, previous); err != nil && s.log != nil {
		s.log.Warn("restore workflow provider; reconciliation will retry", "provider", previous.Provider, "error", err)
	}
}

func (s *Server) validateAIProviderURL(raw string) error {
	_, err := endpoint.ProviderURL(raw, s.cfg.LocalAIHosts)
	if errors.Is(err, endpoint.ErrHTTPSRequired) {
		return errors.New("公网模型接口须使用 HTTPS，明文 HTTP 只用于局域网内的模型服务")
	}
	if err != nil {
		return errors.New("baseUrl 必须是没有凭据、查询参数或片段的 HTTP(S) 地址")
	}
	return nil
}

func validAIModelName(value string) bool {
	value = strings.TrimSpace(value)
	if value == "" || len([]rune(value)) > 128 {
		return false
	}
	for index, char := range value {
		if index == 0 && !((char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9')) {
			return false
		}
		if !((char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9') || strings.ContainsRune("._:/-", char)) {
			return false
		}
	}
	return true
}

func (s *Server) testAIProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requirePlatformAIConfig(w, r) {
		return
	}
	var in struct {
		ports.AIPluginConfig
		Question string `json:"question"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	if s.AIPlugins == nil {
		problem(w, 503, "AI plugin registry is unavailable")
		return
	}
	provider := strings.ToLower(strings.TrimSpace(in.Provider))
	if provider != "deepseek" && provider != "openai-compatible" {
		problem(w, http.StatusUnprocessableEntity, "模型来源必须是 deepseek 或 openai-compatible")
		return
	}
	in.Provider = provider
	current := ports.AIPluginConfig{}
	if s.aiProviderRuntime != nil {
		current = s.aiProviderRuntime.CurrentConfig()
	}
	// GET 响应会刻意脱敏密钥；管理员测试当前已启用的 API Provider 且留空密钥时，
	// 复用服务端保存的密钥，避免要求重复输入。
	reuseStoredKey := strings.TrimSpace(in.APIKey) == "" && provider == strings.ToLower(strings.TrimSpace(current.Provider))
	if strings.TrimSpace(in.Question) == "" {
		in.Question = "请用一句话说明你已经连接到消防物联网 AI 测试台。"
	}
	if len([]rune(in.Question)) > 2000 {
		problem(w, 422, "question is too long")
		return
	}
	baseURL := strings.TrimSpace(in.BaseURL)
	if baseURL == "" {
		if provider == strings.ToLower(strings.TrimSpace(current.Provider)) {
			baseURL = strings.TrimSpace(current.BaseURL)
		}
		if baseURL == "" && provider == "deepseek" {
			baseURL = "https://api.deepseek.com"
		}
	}
	if err := s.validateAIProviderURL(baseURL); err != nil {
		problem(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	// 已保存的密钥仅会发送到其原绑定地址。
	if reuseStoredKey && sameProviderURL(baseURL, current.BaseURL) {
		in.APIKey = current.APIKey
	}
	in.BaseURL = baseURL
	client, err := s.AIPlugins.Create(in.AIPluginConfig)
	if err != nil {
		problem(w, 422, err.Error())
		return
	}
	info := ports.AIPluginInfo{ID: in.Provider, Model: in.Model}
	if provider, ok := client.(ports.AIInspectable); ok {
		info = provider.ProviderInfo()
	}
	if !info.Enabled {
		problem(w, 422, "请选择已启用的模型服务")
		return
	}
	traceID := "ai_trace_" + randomHex(10)
	started := time.Now()
	ctx, cancel := responseContext(w, r, 90*time.Second)
	defer cancel()
	answer, callErr := client.Chat(ctx, claims(r).TenantID, in.Question)
	latency := time.Since(started).Milliseconds()
	audit := model.AIToolCallLog{ID: traceID, TenantID: claims(r).TenantID, Actor: claims(r).Username, Tool: "ai.provider.test", Input: map[string]any{"provider": info.ID, "model": info.Model, "questionLength": len([]rune(in.Question))}, Success: callErr == nil, CreatedAt: time.Now().UnixMilli()}
	result := map[string]any{"traceId": traceID, "success": callErr == nil, "provider": info.ID, "providerName": info.Name, "model": info.Model, "latencyMs": latency}
	if callErr != nil {
		errorCode, publicError := safeProviderTestError(callErr)
		audit.Error = errorCode
		result["errorCode"] = errorCode
		result["error"] = publicError
	} else {
		audit.Output = map[string]any{"answerLength": len([]rune(answer)), "latencyMs": latency}
		result["answer"] = answer
	}
	auditCtx, auditCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
	defer auditCancel()
	if auditErr := s.engine.Repo.SaveAIToolCall(auditCtx, audit); auditErr != nil {
		if s.log != nil {
			s.log.ErrorContext(r.Context(), "persist AI provider test audit", "traceId", traceID, "error", auditErr)
		}
		s.fail(w, r, auditErr, "AI provider test completed but its audit trace could not be persisted")
		return
	}
	write(w, 200, result)
}

func safeProviderTestError(err error) (string, string) {
	if errors.Is(err, context.DeadlineExceeded) {
		return "AI_PROVIDER_TIMEOUT", "模型服务请求超时，请检查服务状态后重试"
	}
	if errors.Is(err, context.Canceled) {
		return "AI_PROVIDER_CANCELED", "模型服务请求已取消"
	}
	return "AI_PROVIDER_REQUEST_FAILED", "模型服务请求失败，请检查地址、接口密钥、模型和服务状态"
}

// sameProviderURL 忽略末尾斜杠比较两个模型服务地址是否相同。
func sameProviderURL(a, b string) bool {
	return strings.TrimRight(strings.TrimSpace(a), "/") == strings.TrimRight(strings.TrimSpace(b), "/")
}
