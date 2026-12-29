package auth

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"iot-platform/internal/ports"
)

type contextKey string

const claimsContextKey contextKey = "iot-auth-claims"

const (
	TokenWorkflowMCP          = "workflow-mcp"
	MCPAudience               = "iot-platform-mcp"
	ScopeQueryDeviceLatest    = "mcp:tool:query_device_latest"
	ScopeQuerySystemOverview  = "mcp:tool:query_system_overview"
	ScopeQueryAlarmList       = "mcp:tool:query_alarm_list"
	ScopeQueryAlarmDetail     = "mcp:tool:query_alarm_detail"
	ScopeQueryPropertyHistory = "mcp:tool:query_property_history"
	ScopeQuerySimilarAlarms   = "mcp:tool:query_similar_alarms"
	ScopeQueryKnowledgeBase   = "mcp:tool:query_knowledge_base"
	ScopeCreateRuleDraft      = "mcp:tool:create_rule_draft"
	ScopeQueryCameras         = "mcp:tool:query_cameras"
)

func MCPToolScopes() []string {
	return []string{ScopeQuerySystemOverview, ScopeQueryDeviceLatest, ScopeQueryAlarmList, ScopeQueryAlarmDetail, ScopeQueryPropertyHistory, ScopeQuerySimilarAlarms, ScopeQueryKnowledgeBase, ScopeCreateRuleDraft, ScopeQueryCameras}
}

func ContextWithClaims(ctx context.Context, claims Claims) context.Context {
	return context.WithValue(ctx, claimsContextKey, claims)
}

func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	claims, ok := ctx.Value(claimsContextKey).(Claims)
	return claims, ok
}

type Claims struct {
	ManagedUser    bool            `json:"managedUser,omitempty"`
	Permissions    []string        `json:"permissions,omitempty"`
	Username       string          `json:"username"`
	TenantID       string          `json:"tenantId"`
	Role           string          `json:"role"`
	Scopes         []string        `json:"scopes,omitempty"`
	ACL            []ACLRule       `json:"acl,omitempty"`
	TokenUse       string          `json:"tokenUse,omitempty"`
	SessionVersion int64           `json:"sessionVersion,omitempty"`
	RunID          string          `json:"runId,omitempty"`
	Knowledge      *KnowledgeScope `json:"knowledge,omitempty"`
	// Workflow 标识业务型 AI 运行（如告警分析、巡检等）；
	// MCP 端点据此校验对应业务功能权限，而非对话助手权限。
	Workflow string `json:"workflow,omitempty"`
	jwt.RegisteredClaims
}
type KnowledgeScope struct {
	WorkflowID string  `json:"workflowId,omitempty"`
	TopK       int     `json:"topK,omitempty"`
	MinScore   float64 `json:"minScore,omitempty"`
}
type ACLRule struct {
	Permission string `json:"permission"`
	Action     string `json:"action"`
	Topic      string `json:"topic"`
}
type Manager struct {
	secret []byte
	issuer string
}

func New(secret string) *Manager { return &Manager{[]byte(secret), "iot-platform"} }

// MCPSecret 是签发工作流 MCP 凭据所用的密钥。它与浏览器会话密钥隔离，
// 防止泄露的运行凭据被重放为用户会话（反之亦然）。
// 显式配置的密钥优先，否则通过 HKDF 从平台 JWT 密钥派生。
func MCPSecret(jwtSecret, explicit string) string {
	if explicit = strings.TrimSpace(explicit); explicit != "" {
		return explicit
	}
	// 保持派生标签在版本升级间稳定不变。
	key, err := hkdf.Key(sha256.New, []byte(jwtSecret), nil, "iot-platform harness mcp v1", 32)
	if err != nil {
		// HKDF 仅在请求密钥长度超限时失败，此处长度固定为 32 字节。
		panic(err)
	}
	return hex.EncodeToString(key)
}
func subscribeACL(scopes []string) []ACLRule {
	acl := make([]ACLRule, 0, len(scopes))
	for _, scope := range scopes {
		acl = append(acl, ACLRule{Permission: "allow", Action: "subscribe", Topic: scope})
	}
	return acl
}

func (m *Manager) sign(claims Claims, ttl time.Duration, withID bool) (string, error) {
	now := time.Now()
	claims.Issuer = m.issuer
	if claims.Subject == "" {
		claims.Subject = claims.Username
	}
	claims.IssuedAt = jwt.NewNumericDate(now)
	claims.ExpiresAt = jwt.NewNumericDate(now.Add(ttl))
	if withID {
		claims.ID = fmt.Sprintf("%d", now.UnixNano())
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(m.secret)
}

func (m *Manager) IssueWithACL(user, tenant, role string, scopes []string, acl []ACLRule, ttl time.Duration) (string, error) {
	return m.sign(Claims{Username: user, TenantID: tenant, Role: role, Scopes: scopes, ACL: acl}, ttl, true)
}

// IssueWithVersion 签发携带会话版本号的管理令牌。
// 内置管理员的版本号随其密码变化，修改密码后此前签发的令牌立即失效。
func (m *Manager) IssueWithVersion(user, tenant, role string, version int64, ttl time.Duration) (string, error) {
	return m.sign(Claims{Username: user, TenantID: tenant, Role: role, SessionVersion: version}, ttl, true)
}

// BrowserMQTTUsername 返回控制台订阅使用的 Broker 用户名。
// 前缀用于与 Broker 内置账号隔离（MQTT 工具账号默认为 admin）：
// EMQX 遇到内置账号密码不匹配时会直接拒绝，而不会尝试 JWT 认证器。
func BrowserMQTTUsername(user string) string { return "web:" + user }

// IssueBrowserMQTT 为控制台签发仅限订阅的 Broker 凭据，
// 其用户名声明为 BrowserMQTTUsername(user)。
func (m *Manager) IssueBrowserMQTT(user, tenant string, scopes []string, ttl time.Duration) (string, error) {
	user = BrowserMQTTUsername(user)
	return m.sign(Claims{Username: user, TenantID: tenant, Role: "viewer", TokenUse: "browser-mqtt", Scopes: scopes, ACL: subscribeACL(scopes)}, ttl, false)
}

func (m *Manager) IssueUser(user, tenant string, version int64, ttl time.Duration) (string, error) {
	return m.sign(Claims{Username: user, TenantID: tenant, Role: "operator", TokenUse: "user", SessionVersion: version}, ttl, false)
}

// IssuePasswordChange 签发仅能用于修改自身密码的短期令牌，管理接口会拒绝该 TokenUse。
func (m *Manager) IssuePasswordChange(user, tenant string, version int64, ttl time.Duration) (string, error) {
	return m.sign(Claims{Username: user, TenantID: tenant, Role: "viewer", TokenUse: TokenPasswordChange, SessionVersion: version}, ttl, false)
}

// TokenPasswordChange 标识仅允许修改自身密码的令牌用途。
const TokenPasswordChange = "password-change"

// IssueBusinessRunToken 签发绑定特定业务工作流的运行令牌。
func (m *Manager) IssueBusinessRunToken(tenantID string, identity ports.AIRunIdentity, runID, workflowID string, scopes []string, knowledge *ports.AIKnowledgeRunScope, ttl time.Duration) (string, error) {
	if strings.TrimSpace(workflowID) == "" {
		return "", errors.New("business workflow is required")
	}
	return m.issueRunToken(tenantID, identity, runID, workflowID, scopes, knowledge, ttl)
}

// IssueChatRunToken 签发用于助手对话的运行令牌，
// MCP 端点据此校验调用方的助手权限。
func (m *Manager) IssueChatRunToken(tenantID string, identity ports.AIRunIdentity, runID string, scopes []string, knowledge *ports.AIKnowledgeRunScope, ttl time.Duration) (string, error) {
	return m.issueRunToken(tenantID, identity, runID, "", scopes, knowledge, ttl)
}

func (m *Manager) issueRunToken(tenantID string, identity ports.AIRunIdentity, runID, workflowID string, scopes []string, knowledge *ports.AIKnowledgeRunScope, ttl time.Duration) (string, error) {
	var scope *KnowledgeScope
	if knowledge != nil {
		scope = &KnowledgeScope{WorkflowID: knowledge.WorkflowID, TopK: knowledge.TopK, MinScore: knowledge.MinScore}
	}
	user, tenant := identity.Username, tenantID
	if user == "" || tenant == "" || runID == "" || ttl <= 0 {
		return "", errors.New("user, tenant, runId and positive ttl are required")
	}
	return m.sign(Claims{
		Username:       user,
		TenantID:       tenant,
		Role:           "viewer",
		Scopes:         append([]string(nil), scopes...),
		Permissions:    append([]string(nil), identity.Permissions...),
		TokenUse:       TokenWorkflowMCP,
		RunID:          runID,
		Knowledge:      scope,
		Workflow:       workflowID,
		ManagedUser:    identity.ManagedUser,
		SessionVersion: identity.SessionVersion,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:  TokenWorkflowMCP + ":" + user,
			Audience: jwt.ClaimStrings{MCPAudience},
		},
	}, ttl, true)
}
func (m *Manager) Parse(token string) (Claims, error) {
	var claims Claims
	t, err := jwt.ParseWithClaims(token, &claims, func(t *jwt.Token) (any, error) {
		if t.Method.Alg() != jwt.SigningMethodHS256.Alg() {
			return nil, fmt.Errorf("unexpected signing method %s", t.Method.Alg())
		}
		return m.secret, nil
	}, jwt.WithIssuer(m.issuer), jwt.WithExpirationRequired())
	if err != nil || !t.Valid {
		return claims, errors.New("invalid or expired token")
	}
	return claims, nil
}
func Bearer(v string) string {
	parts := strings.SplitN(v, " ", 2)
	if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
		return parts[1]
	}
	return ""
}
func (c Claims) HasScope(scope string) bool {
	for _, candidate := range c.Scopes {
		if candidate == scope {
			return true
		}
	}
	return false
}

func (c Claims) HasAudience(audience string) bool {
	for _, candidate := range c.Audience {
		if candidate == audience {
			return true
		}
	}
	return false
}
