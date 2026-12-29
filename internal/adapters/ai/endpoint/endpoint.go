// Package endpoint 共享当前部署的本地模型主机白名单与模型提供方 HTTP 策略。
package endpoint

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/cloudwego/eino-ext/components/model/openai"
	einomodel "github.com/cloudwego/eino/components/model"

	"iot-platform/internal/netguard"
	"iot-platform/internal/ports"
)

const MaxProviderResponseBytes = 4 << 20

var (
	hostsMu             sync.RWMutex
	hosts               = ports.DefaultLocalAIHosts
	transport           = netguard.PrivateNetworks.Transport()
	ErrHTTPSRequired    = errors.New("AI provider base URL must use HTTPS unless it is on the local network")
	ErrResponseTooLarge = errors.New("response exceeded the size limit")
)

func SetLocalHosts(value string) {
	hostsMu.Lock()
	hosts = value
	hostsMu.Unlock()
}

func LocalHosts() string {
	hostsMu.RLock()
	defer hostsMu.RUnlock()
	return hosts
}

func ProviderURL(raw, localHosts string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(raw, "?#") || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("AI provider base URL must be an absolute HTTP(S) URL without credentials, query or fragment")
	}
	if u.Scheme != "https" && !netguard.LocalHost(u.Hostname()) && !ports.LocalAIEndpoint(raw, localHosts) {
		return nil, ErrHTTPSRequired
	}
	return u, nil
}

func Client(origin *url.URL, timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("too many AI provider redirects")
		}
		if !strings.EqualFold(req.URL.Scheme, origin.Scheme) || !strings.EqualFold(req.URL.Host, origin.Host) {
			return errors.New("cross-origin AI provider redirect rejected")
		}
		return nil
	}}
}

// BoundedClient 在 Client 基础上限制单次响应体积不超过 MaxProviderResponseBytes，
// 并在使用免密钥本地端点时剥离占位的 Authorization 请求头。
func BoundedClient(origin *url.URL, timeout time.Duration, stripAuth bool) *http.Client {
	c := Client(origin, timeout)
	c.Transport = boundedResponseTransport{base: c.Transport, stripAuth: stripAuth}
	return c
}

type boundedResponseTransport struct {
	base      http.RoundTripper
	stripAuth bool
}

func (t boundedResponseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.stripAuth && req.Header.Get("Authorization") != "" {
		req = req.Clone(req.Context())
		req.Header.Del("Authorization")
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.Body != nil {
		resp.Body = &sizeLimitedReadCloser{rc: resp.Body, remaining: MaxProviderResponseBytes}
	}
	return resp, nil
}

type sizeLimitedReadCloser struct {
	rc        io.ReadCloser
	remaining int64
}

func (r *sizeLimitedReadCloser) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		var probe [1]byte
		n, err := r.rc.Read(probe[:])
		if n > 0 {
			return 0, ErrResponseTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.rc.Read(p)
	r.remaining -= int64(n)
	return n, err
}

func (r *sizeLimitedReadCloser) Close() error { return r.rc.Close() }

// OpenAIChatOptions 配置 NewOpenAIChatModel，同时供连通性测试与 Eino ADK 工作流使用。
type OpenAIChatOptions struct {
	BaseURL    string
	Model      string
	APIKey     string
	MaxTokens  int
	JSONObject bool
	Timeout    time.Duration
}

// NewOpenAIChatModel 校验提供方 URL 并构造基于 BoundedClient 的 Eino OpenAI 兼容 ToolCallingChatModel。
func NewOpenAIChatModel(ctx context.Context, opts OpenAIChatOptions) (einomodel.ToolCallingChatModel, *http.Client, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	u, err := ProviderURL(baseURL, LocalHosts())
	if err != nil {
		return nil, nil, err
	}
	trimmedKey := strings.TrimSpace(opts.APIKey)
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	httpClient := BoundedClient(u, timeout, trimmedKey == "")
	keyForSDK := trimmedKey
	if keyForSDK == "" {
		// 本地 OpenAI 兼容网关（如 vLLM/Ollama）接受占位密钥；
		// BoundedClient 会在发请求前剥离对应的 Authorization 头。
		keyForSDK = "not-required"
	}
	oaiCfg := &openai.ChatModelConfig{
		APIKey:     keyForSDK,
		BaseURL:    baseURL,
		Model:      strings.TrimSpace(opts.Model),
		HTTPClient: httpClient,
	}
	if opts.MaxTokens > 0 {
		mt := opts.MaxTokens
		oaiCfg.MaxTokens = &mt
	}
	if opts.JSONObject {
		oaiCfg.ResponseFormat = &openai.ChatCompletionResponseFormat{
			Type: openai.ChatCompletionResponseFormatTypeJSONObject,
		}
	}
	cm, err := openai.NewChatModel(ctx, oaiCfg)
	if err != nil {
		return nil, nil, err
	}
	return cm, httpClient, nil
}
