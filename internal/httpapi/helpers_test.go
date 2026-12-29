package httpapi

import (
	"context"
	"fmt"
	"io"
	"iot-platform/internal/auth"
	"iot-platform/internal/devicescope"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"iot-platform/internal/adapters/memory"
	"iot-platform/internal/adapters/postgres"
	"iot-platform/internal/config"
	"iot-platform/internal/core"
	"iot-platform/internal/metrics"
	"iot-platform/internal/ports"
)

// testAPI 封装挂在 httptest 服务后面的 Server，随测试结束自动关闭。
type testAPI struct {
	*Server
	repo   ports.Repository
	server *httptest.Server
}

// newTestAPI 使用大多数测试共享的默认配置启动 repo 对应的服务：
// 为 tenant_a 配置内置管理员 root / root-password-test、固定签名密钥及开发模式；
// 可通过 configure 在构建服务前调整配置。
func newTestAPI(t *testing.T, repo ports.Repository, configure func(*config.Config)) *testAPI {
	t.Helper()
	cfg := config.Load()
	cfg.AdminUser, cfg.AdminPassword = "root", "root-password-test"
	cfg.AdminTenants = []string{"tenant_a"}
	cfg.JWTSecret = "test-only-signing-key-at-least-32-characters"
	cfg.DevMode = true
	if configure != nil {
		configure(&cfg)
	}
	api := New(cfg, &core.Engine{Repo: devicescope.Wrap(repo)}, metrics.New(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	server := httptest.NewServer(api.Handler())
	t.Cleanup(server.Close)
	return &testAPI{Server: api, repo: repo, server: server}
}

// request 发送 JSON 请求并断言响应状态码，详见 requestJSON。
func (a *testAPI) request(t *testing.T, method, path, token string, body any, status int) map[string]any {
	t.Helper()
	return requestJSON(t, a.server.Client(), method, a.server.URL+path, token, body, status)
}

// adminToken 返回指定租户内置管理员的会话令牌。
func (a *testAPI) adminToken(t *testing.T, tenant string) string {
	t.Helper()
	token, err := a.auth.IssueWithVersion(a.cfg.AdminUser, tenant, "admin", a.adminSessionVersion(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// login 通过登录 API 获取访问令牌。
func (a *testAPI) login(t *testing.T, username, password, tenant string) string {
	t.Helper()
	return a.request(t, "POST", "/api/v1/auth/login", "", map[string]any{"username": username, "password": password, "tenantId": tenant}, 200)["accessToken"].(string)
}

// postgresTestRepo 在独立 schema 中初始化已迁移的 PostgreSQL 仓储，随测试结束自动清理；
// 未设置 IOT_TEST_POSTGRES_DSN 时跳过测试。
func postgresTestRepo(t *testing.T) ports.Repository {
	t.Helper()
	dsn := os.Getenv("IOT_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("IOT_TEST_POSTGRES_DSN not configured")
	}
	ctx := context.Background()
	admin, err := gorm.Open(gormpostgres.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	adminSQL, err := admin.DB()
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("httpapi_test_%d", time.Now().UnixNano())
	ident := `"` + strings.ReplaceAll(schema, `"`, `""`) + `"`
	if err = admin.WithContext(ctx).Exec("CREATE SCHEMA " + ident).Error; err != nil {
		_ = adminSQL.Close()
		t.Fatal(err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	repo, err := postgres.NewWithOptions(ctx, u.String(), postgres.PoolOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		repo.Close()
		_ = admin.WithContext(context.Background()).Exec("DROP SCHEMA " + ident + " CASCADE").Error
		_ = adminSQL.Close()
	})
	return repo
}

// forEachStore 针对内存仓储执行 check，并在设置了 IOT_TEST_POSTGRES_DSN 时同时针对 PostgreSQL 执行。
func forEachStore(t *testing.T, check func(t *testing.T, repo ports.Repository)) {
	t.Run("memory", func(t *testing.T) { check(t, memory.NewRepository()) })
	t.Run("postgres", func(t *testing.T) { check(t, postgresTestRepo(t)) })
}

// mcpTokens 为进程注入引擎的工作流 MCP 凭据签发器；对话运行用其签发令牌，API 用同一密钥验签。
func mcpTokens(cfg config.Config) *auth.Manager {
	return auth.New(auth.MCPSecret(cfg.JWTSecret, cfg.MCPJWTSecret))
}
