package mqttadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iot-platform/internal/netguard"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Admin 使用专用的 EMQX API 凭据；错误信息不包含响应体或认证信息。
// 先封禁再踢下线，确保过期的 JWT 无法重新连接。
type Admin struct {
	URL, Key, Secret string
	Client           *http.Client
	// ToolUsername 是唯一允许与 JWT 主题消费者共存的密码库账号，
	// 其命名空间不得与这些消费者重叠。
	ToolUsername string
}

func (a *Admin) request(ctx context.Context, method, path string, body any, out any) (int, error) {
	base, e := url.Parse(a.URL)
	if e != nil || base.Host == "" || (base.Scheme != "http" && base.Scheme != "https") || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return 0, errors.New("invalid EMQX administration URL")
	}
	var reader io.Reader
	if body != nil {
		b, e := json.Marshal(body)
		if e != nil {
			return 0, e
		}
		reader = bytes.NewReader(b)
	}
	req, e := http.NewRequestWithContext(ctx, method, strings.TrimRight(a.URL, "/")+"/api/v5"+path, reader)
	if e != nil {
		return 0, e
	}
	req.SetBasicAuth(a.Key, a.Secret)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	c := http.Client{Timeout: 10 * time.Second, Transport: netguard.Direct()}
	if a.Client != nil {
		c = *a.Client
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, e := c.Do(req)
	if e != nil {
		return 0, errors.New("EMQX administration request failed")
	}
	defer res.Body.Close()
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		if out != nil {
			e = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(out)
		}
		return res.StatusCode, e
	}
	return res.StatusCode, fmt.Errorf("EMQX administration HTTP %d", res.StatusCode)
}
func (a *Admin) RevokeUsername(ctx context.Context, username string) error {
	if username == "" {
		return nil
	}
	if a.Key == "" || a.Secret == "" {
		return errors.New("EMQX API credentials unavailable")
	}
	code, e := a.request(ctx, "POST", "/banned", map[string]any{"as": "username", "who": username, "by": "iot-platform", "reason": "device credential revoked", "until": "infinity"}, nil)
	if e != nil {
		if code != 400 && code != 409 {
			return e
		}
		var existing struct {
			Data []struct {
				As    string `json:"as"`
				Who   string `json:"who"`
				Until string `json:"until"`
			} `json:"data"`
		}
		_, err := a.request(ctx, "GET", "/banned?username="+url.QueryEscape(username), nil, &existing)
		if err != nil {
			return err
		}
		found := false
		for _, v := range existing.Data {
			if v.As == "username" && v.Who == username && v.Until == "infinity" {
				found = true
			}
		}
		if !found {
			return e
		}
	}
	for page := 0; page < 100; page++ {
		var clients struct {
			Data []struct {
				ID       string `json:"clientid"`
				Username string `json:"username"`
			} `json:"data"`
		}
		_, e = a.request(ctx, "GET", "/clients?username="+url.QueryEscape(username)+"&page=1&limit=100", nil, &clients)
		if e != nil {
			return e
		}
		if len(clients.Data) == 0 {
			return nil
		}
		for _, c := range clients.Data {
			if c.Username != username || c.ID == "" {
				return errors.New("EMQX returned an unexpected client identity")
			}
			code, e = a.request(ctx, "DELETE", "/clients/"+url.PathEscape(c.ID), nil, nil)
			if e != nil && code != 404 {
				return e
			}
		}
	}
	return errors.New("EMQX client cleanup limit reached")
}

// SessionQueue 返回客户端会话在 Broker 侧的队列长度，以及因队列已满而丢弃的消息数。
// 对于平台自身的收件箱会话，丢弃数持续增长意味着设备收到了 PUBACK，但平台并未收到对应消息。
func (a *Admin) SessionQueue(ctx context.Context, clientID string) (queued, dropped int64, err error) {
	if a.Key == "" || a.Secret == "" {
		return 0, 0, errors.New("EMQX API credentials unavailable")
	}
	var info struct {
		MqueueLen     int64 `json:"mqueue_len"`
		MqueueDropped int64 `json:"mqueue_dropped"`
	}
	if _, err = a.request(ctx, "GET", "/clients/"+url.PathEscape(clientID), nil, &info); err != nil {
		return 0, 0, err
	}
	return info.MqueueLen, info.MqueueDropped, nil
}

// CheckTopicAuthorization 直接校验运行中的 Broker，而不根据环境变量推断授权状态，
// 且永不返回 Broker 密钥。消费者令牌还必须在精确白名单末尾附带显式拒绝规则。
func (a *Admin) CheckTopicAuthorization(ctx context.Context) error {
	if a.Key == "" || a.Secret == "" {
		return errors.New("EMQX API credentials unavailable")
	}
	var chain []topicJWTAuthenticator
	if _, err := a.request(ctx, "GET", "/authentication", nil, &chain); err != nil {
		return err
	}
	if err := a.checkTopicAuthentication(ctx, "/authentication", chain); err != nil {
		return err
	}
	var settings struct {
		NoMatch string `json:"no_match"`
	}
	if _, err := a.request(ctx, "GET", "/authorization/settings", nil, &settings); err != nil {
		return err
	}
	if settings.NoMatch != "deny" {
		return errors.New("MQTT topic authorization requires deny-by-default authorization")
	}
	var sources struct {
		Sources *[]struct {
			Type   string `json:"type"`
			Enable bool   `json:"enable"`
		} `json:"sources"`
	}
	if _, err := a.request(ctx, "GET", "/authorization/sources", nil, &sources); err != nil {
		return err
	}
	if sources.Sources == nil {
		return errors.New("EMQX returned an invalid authorization source configuration")
	}
	for _, source := range *sources.Sources {
		if !source.Enable {
			continue
		}
		// 文件规则可能保留了 Broker 自身的 Dashboard/回环放行项。
		// 平台签发的 JWT 末尾包含显式拒绝规则，不会穿透到文件规则。
		// 动态授权源具有额外的失败语义，因此不予校验。
		if source.Type != "file" {
			return errors.New("MQTT topic authorization cannot verify the configured fallback authorization source")
		}
	}
	var listeners []struct {
		ID     string `json:"id"`
		Enable bool   `json:"enable"`
	}
	if _, err := a.request(ctx, "GET", "/listeners", nil, &listeners); err != nil {
		return err
	}
	enabled := false
	for _, listener := range listeners {
		if !listener.Enable {
			continue
		}
		enabled = true
		if listener.ID == "" {
			return errors.New("EMQX returned an invalid listener")
		}
		var config struct {
			EnableAuthn    json.RawMessage         `json:"enable_authn"`
			Authentication []topicJWTAuthenticator `json:"authentication"`
		}
		if _, err := a.request(ctx, "GET", "/listeners/"+url.PathEscape(listener.ID), nil, &config); err != nil {
			return err
		}
		mode := strings.TrimSpace(string(config.EnableAuthn))
		if mode != "true" && mode != `"quick_deny_anonymous"` {
			return errors.New("MQTT topic authorization requires authentication on every enabled listener")
		}
		if len(config.Authentication) > 0 {
			if err := a.checkTopicAuthentication(ctx, "/listeners/"+url.PathEscape(listener.ID)+"/authentication", config.Authentication); err != nil {
				return err
			}
		}
	}
	if !enabled {
		return errors.New("MQTT topic authorization requires an enabled authenticated listener")
	}
	return nil
}

type topicJWTAuthenticator struct {
	Enable                bool   `json:"enable"`
	Mechanism             string `json:"mechanism"`
	Backend               string `json:"backend"`
	UserIDType            string `json:"user_id_type"`
	From                  string `json:"from"`
	Algorithm             string `json:"algorithm"`
	UseJWKS               bool   `json:"use_jwks"`
	ACLClaim              string `json:"acl_claim_name"`
	DisconnectAfterExpire bool   `json:"disconnect_after_expire"`
	Precondition          string `json:"precondition"`
	VerifyClaims          []struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	} `json:"verify_claims"`
}

// 在 JWT 之前配置用户名密码库仅用于放行单个运维工具账号，
// 未知用户名会继续进入 JWT 认证器。枚举该库中的用户可防止额外密码账号冒充受管消费者。
func (a *Admin) checkTopicAuthentication(ctx context.Context, path string, chain []topicJWTAuthenticator) error {
	jwtChain := make([]topicJWTAuthenticator, 0, 1)
	hasTools := false
	for _, authenticator := range chain {
		if !authenticator.Enable {
			continue
		}
		if authenticator.Mechanism == "password_based" && authenticator.Backend == "built_in_database" && authenticator.UserIDType == "username" && (authenticator.Precondition == "" || authenticator.Precondition == "true") && !hasTools && len(jwtChain) == 0 {
			hasTools = true
			continue
		}
		jwtChain = append(jwtChain, authenticator)
	}
	if !validTopicJWTChain(jwtChain) {
		return errors.New("MQTT topic authorization requires JWT password authentication, username verification, ACL claims and expiration disconnect")
	}
	if !hasTools {
		return nil
	}
	username := a.ToolUsername
	if username == "" {
		username = "admin"
	}
	if strings.HasPrefix(username, "iot-topic-") {
		return errors.New("MQTT tool username must not use the managed consumer namespace")
	}
	var users struct {
		Data []struct {
			UserID    string `json:"user_id"`
			Superuser bool   `json:"is_superuser"`
		} `json:"data"`
		Meta struct {
			Count *int `json:"count"`
		} `json:"meta"`
	}
	if _, err := a.request(ctx, "GET", path+"/password_based:built_in_database/users?page=1&limit=2", nil, &users); err != nil {
		return err
	}
	if users.Meta.Count == nil || *users.Meta.Count != 1 || len(users.Data) != 1 || users.Data[0].UserID != username || !users.Data[0].Superuser {
		return errors.New("MQTT password authentication must contain only the configured tool administrator")
	}
	return nil
}

func validTopicJWTChain(chain []topicJWTAuthenticator) bool {
	enabled := 0
	for _, authn := range chain {
		if !authn.Enable {
			continue
		}
		enabled++
		if authn.Mechanism != "jwt" || authn.From != "password" || authn.Algorithm != "hmac-based" || authn.UseJWKS || authn.ACLClaim != "acl" || !authn.DisconnectAfterExpire || (authn.Precondition != "" && authn.Precondition != "true") {
			return false
		}
		username := false
		for _, claim := range authn.VerifyClaims {
			if claim.Name == "username" && claim.Value == "${username}" {
				username = true
			}
		}
		if !username {
			return false
		}
	}
	return enabled == 1
}
