package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"iot-platform/internal/aiworkflow"
	"iot-platform/internal/devicescope"
	"net/http"

	"iot-platform/internal/auth"
	"iot-platform/internal/model"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
)

// 工具权限由与浏览器一致的路由权限推导得出。
func workflowScopes(ctx context.Context) []string {
	p, managed := ctx.Value(permissionsKey{}).(map[string]bool)
	reg, _ := ctx.Value(pluginContextKey{}).(*plugin.Registry)
	required := map[string]bool{
		auth.ScopeQuerySystemOverview:  p["menu:dashboard"],
		auth.ScopeQueryDeviceLatest:    p["menu:devices"],
		auth.ScopeQueryPropertyHistory: p["menu:devices"],
		auth.ScopeQueryAlarmList:       allowsRoute(p, "GET", "/api/v1/alarms"),
		auth.ScopeQueryAlarmDetail:     allowsRoute(p, "GET", "/api/v1/alarms"),
		auth.ScopeQuerySimilarAlarms:   allowsRoute(p, "GET", "/api/v1/alarms"),
		auth.ScopeQueryKnowledgeBase:   p["menu:knowledge"],
		auth.ScopeCreateRuleDraft:      allowsRoute(p, "POST", "/api/v1/ai/rule-draft"),
		auth.ScopeQueryCameras:         p["menu:cameras"] || p["menu:floorplan"] || p["menu:alarms"],
	}
	out := []string{}
	for _, scope := range auth.MCPToolScopes() {
		if scope == auth.ScopeQueryKnowledgeBase && !reg.Enabled("knowledge") ||
			scope == auth.ScopeCreateRuleDraft && !reg.Enabled("ai-diagnosis") ||
			scope == auth.ScopeQueryCameras && !reg.Enabled("cameras") {
			continue
		}
		if !managed || required[scope] {
			out = append(out, scope)
		}
	}
	return out
}

// aiRunContext 将当前调用方绑定为 AI 业务运行的身份。
// MCP 端点在每次工具调用时都会重新校验托管用户的权限与设备范围，确保运行过程不会越权读取数据。
func aiRunContext(ctx context.Context, c auth.Claims) context.Context {
	return ports.WithAIRunIdentity(ctx, aiRunIdentity(ctx, c))
}

func aiRunIdentity(ctx context.Context, c auth.Claims) ports.AIRunIdentity {
	perms := append([]string(nil), c.Permissions...)
	if p, ok := ctx.Value(permissionsKey{}).(map[string]bool); ok && len(p) > 0 {
		perms = permissionList(p)
	}
	return ports.AIRunIdentity{
		TenantID:       c.TenantID,
		Username:       c.Username,
		ManagedUser:    c.TokenUse == "user",
		SessionVersion: c.SessionVersion,
		AccessVersion:  requestAccessVersion(ctx, c),
		Scopes:         workflowScopes(ctx),
		Permissions:    perms,
	}
}

// AuthorizeRun 在业务工作流读写数据前刷新并校验调用方权限。
func (s *Server) AuthorizeRun(ctx context.Context, tenantID, workflowID string) (context.Context, error) {
	identity, ok := ports.AIRunIdentityFrom(ctx)
	if !ok || identity.TenantID != tenantID {
		return ctx, ports.AIRejected(http.StatusForbidden, "AI 运行身份与租户不符")
	}
	if !identity.ManagedUser {
		return ctx, nil
	}
	c := auth.Claims{TenantID: tenantID, Username: identity.Username, SessionVersion: identity.SessionVersion}
	user, permissions, access, err := s.managedIdentity(ctx, c)
	if err != nil {
		return ctx, ports.AIRejected(http.StatusUnauthorized, "账户已停用或会话已失效，请重新登录")
	}
	if workflowID != "" {
		if !businessWorkflowAllowed(permissions, workflowID) {
			return ctx, ports.AIRejected(http.StatusForbidden, "无此智能功能的访问权限")
		}
	} else if !chatAllowed(permissions) {
		return ctx, ports.AIRejected(http.StatusForbidden, "无智能助手访问权限")
	}
	scope := access.scopeFor(user, permissions, tenantID)
	if identity.AccessVersion == "" || identity.AccessVersion != scopeAccessVersion(scope, permissions, user.SessionVersion) {
		return ctx, ports.AIRejected(http.StatusConflict, "权限或设备范围已变化，请重新发起 AI 任务")
	}
	ctx = devicescope.With(ctx, scope)
	ctx = context.WithValue(ctx, permissionsKey{}, permissions)
	identity.Scopes = intersectScopes(identity.Scopes, workflowScopes(ctx))
	identity.Permissions = permissionList(permissions)
	return ports.WithAIRunIdentity(ctx, identity), nil
}

// businessWorkflowAllowed 校验业务运行令牌对应的功能权限；聊天令牌仍要求具备智能助手权限。
func businessWorkflowAllowed(p map[string]bool, workflow string) bool {
	switch workflow {
	case aiworkflow.WorkflowAlarmAnalysis:
		return allowsRoute(p, "POST", "/api/v1/ai/alarm-analysis/:alarmId/run")
	case aiworkflow.WorkflowHealthInspection:
		return allowsRoute(p, "POST", "/api/v1/ai/health-inspection/run") || allowsRoute(p, "POST", "/api/v1/ai/health-inspection") || allowsRoute(p, "POST", "/api/v1/ai/health-inspection/pdf")
	case aiworkflow.WorkflowOpsReport:
		return allowsRoute(p, "POST", "/api/v1/ai/reports")
	case aiworkflow.WorkflowRuleDraft:
		return allowsRoute(p, "POST", "/api/v1/ai/rule-draft")
	}
	return false
}

// chatAllowed 校验聊天运行令牌对应的智能助手权限。
func chatAllowed(p map[string]bool) bool {
	return p["menu:ai"] && (p["POST /api/v1/ai/chat"] || p["POST /api/v1/ai/chat/stream"])
}

// canQueryKnowledge 复用智能体对话的角色规则：仅允许调用知识库工具的角色才可获得基于知识库的回答。
func canQueryKnowledge(ctx context.Context) bool {
	return len(intersectScopes(workflowScopes(ctx), []string{auth.ScopeQueryKnowledgeBase})) > 0
}

// alarmAnalysisRunScope 返回调用方发起告警研判时产出的知识范围变体。
func alarmAnalysisRunScope(ctx context.Context) string {
	if canQueryKnowledge(ctx) {
		return model.AlarmAnalysisWorkflowID
	}
	return model.AIAnalysisScopeNone
}

// alarmAnalysisViewScopes 列出调用方角色可读的已存储研判结果变体。
func alarmAnalysisViewScopes(ctx context.Context) []string {
	if canQueryKnowledge(ctx) {
		return []string{model.AIAnalysisScopeNone, model.AlarmAnalysisWorkflowID, model.AIAnalysisScopeLegacyTenant}
	}
	return []string{model.AIAnalysisScopeNone}
}

func intersectScopes(issued, current []string) []string {
	out := []string{}
	for _, value := range issued {
		for _, allowed := range current {
			if value == allowed {
				out = append(out, value)
				break
			}
		}
	}
	return out
}

func requestAccessVersion(ctx context.Context, claims auth.Claims) string {
	if claims.TokenUse != "user" {
		return ""
	}
	scope, _ := devicescope.FromContext(ctx)
	permissions, _ := ctx.Value(permissionsKey{}).(map[string]bool)
	return scopeAccessVersion(scope, permissions, claims.SessionVersion)
}

func scopeAccessVersion(scope devicescope.Scope, permissions map[string]bool, version int64) string {
	// 基于展开后的设备列表计算版本，避免不影响可见设备集合的站点编辑导致版本变化。
	payload, _ := json.Marshal([]any{scope.Tenant, scope.All, scope.DeviceIDs(), permissionList(permissions), version})
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
