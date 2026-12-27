package auth

import (
	"strings"
	"testing"
	"time"

	"iot-platform/internal/ports"
)

func TestIssueChatRunTokenCreatesRestrictedShortLivedToken(t *testing.T) {
	manager := New("test-secret-at-least-32-characters")
	scopes := MCPToolScopes()
	token, err := manager.IssueChatRunToken("tenant-a", ports.AIRunIdentity{Username: "alice"}, "run-1", scopes, nil, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := manager.Parse(token)
	if err != nil {
		t.Fatal(err)
	}
	if claims.TokenUse != TokenWorkflowMCP || claims.RunID != "run-1" || claims.TenantID != "tenant-a" {
		t.Fatalf("unexpected runtime claims: %#v", claims)
	}
	if !claims.HasAudience(MCPAudience) || len(claims.ACL) != 0 {
		t.Fatalf("runtime audience/ACL is unsafe: %#v", claims)
	}
	for _, scope := range scopes {
		if !claims.HasScope(scope) {
			t.Fatalf("missing exact scope %q", scope)
		}
	}
	remaining := time.Until(claims.ExpiresAt.Time)
	if remaining <= time.Minute || remaining > 2*time.Minute+time.Second {
		t.Fatalf("unexpected runtime TTL: %s", remaining)
	}
}

// Business runs name tools through ports.MCPToolScope; it must produce the
// same scopes the MCP endpoint checks.
func TestPortsToolScopesMatchMCPScopes(t *testing.T) {
	for _, scope := range MCPToolScopes() {
		tool := strings.TrimPrefix(scope, "mcp:tool:")
		if ports.MCPToolScope(tool) != scope {
			t.Fatalf("ports.MCPToolScope(%q) = %q, want %q", tool, ports.MCPToolScope(tool), scope)
		}
	}
}

func TestTokenIssuersPreserveDistinctClaims(t *testing.T) {
	m := New("test-secret-at-least-32-characters")

	adminTok, err := m.IssueWithVersion("admin", "t1", "admin", 7, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	adminClaims, err := m.Parse(adminTok)
	if err != nil || adminClaims.Subject != "admin" || adminClaims.SessionVersion != 7 || adminClaims.ID == "" || adminClaims.TokenUse != "" {
		t.Fatalf("IssueWithVersion claims = %+v, err=%v", adminClaims, err)
	}

	mqttTok, err := m.IssueBrowserMQTT("alice", "t1", []string{"/iot/up/#"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	mqttClaims, err := m.Parse(mqttTok)
	if err != nil || mqttClaims.Username != "web:alice" || mqttClaims.Subject != "web:alice" || mqttClaims.TokenUse != "browser-mqtt" || mqttClaims.ID != "" || len(mqttClaims.ACL) != 1 {
		t.Fatalf("IssueBrowserMQTT claims = %+v, err=%v", mqttClaims, err)
	}

	userTok, err := m.IssueUser("bob", "t1", 3, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	userClaims, err := m.Parse(userTok)
	if err != nil || userClaims.Role != "operator" || userClaims.TokenUse != "user" || userClaims.SessionVersion != 3 || userClaims.ID != "" {
		t.Fatalf("IssueUser claims = %+v, err=%v", userClaims, err)
	}

	pwTok, err := m.IssuePasswordChange("bob", "t1", 3, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	pwClaims, err := m.Parse(pwTok)
	if err != nil || pwClaims.Role != "viewer" || pwClaims.TokenUse != TokenPasswordChange || pwClaims.ID != "" {
		t.Fatalf("IssuePasswordChange claims = %+v, err=%v", pwClaims, err)
	}
}
