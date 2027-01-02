package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	aiadapter "iot-platform/internal/adapters/ai"
	"iot-platform/internal/aiworkflow"
	"iot-platform/internal/auth"
	"iot-platform/internal/cameras"
	"iot-platform/internal/config"
	"iot-platform/internal/core"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/logctx"
	"iot-platform/internal/metrics"
	"iot-platform/internal/notify"
	"iot-platform/internal/onboarding"
	"iot-platform/internal/plugin"
	"iot-platform/internal/ports"
	"iot-platform/internal/ruleflow"
	"iot-platform/internal/sites"
	"iot-platform/internal/version"
)

type ctxKey string

const claimsKey ctxKey = "claims"

func init() {
	gin.SetMode(gin.ReleaseMode)
}

type Server struct {
	Flows     *ruleflow.Service
	AIPlugins *aiadapter.ProviderRegistry
	// ai 负责执行当前服务端请求触发的业务 AI 工作流。
	ai         *aiworkflow.Service
	dashboards dashboardCache
	cfg        config.Config
	engine     *core.Engine
	auth       *auth.Manager
	// mcpAuth 使用独立密钥签发并校验工作流 MCP 凭据。
	mcpAuth            *auth.Manager
	metrics            *metrics.Registry
	log                *slog.Logger
	router             *gin.Engine
	routeMeta          map[string]routeMetadata
	aiProviderRuntime  ports.AIProviderRuntime
	embeddingRuntime   ports.EmbeddingRuntime
	knowledgeJobs      ports.KnowledgeDocumentJobs
	aiProviderStore    ports.AIProviderConfigStore
	aiWorkflowProvider ports.AIWorkflowProviderRuntime
	aiProviderUpdateMu sync.Mutex
	inspectionRuns     *runEstimate
	logins             *loginLimiter
	inspection         inspectionReports
	analysisRuns       *runEstimate
	protocolListeners  protocolCommander
	onboarding         *onboarding.Service
	events             *eventSnapshots
	sites              *sites.Service
	notifications      *notify.Service
	cameras            *cameras.Service
	access             accessCache
	aiManifestStore    ports.AIWorkflowManifestStore
	plugins            *plugin.Registry
	DiagnosisCache     *redis.Client
	autoDiagMu         sync.Mutex
	autoDiagStorm      map[string]autoDiagnosis
	autoDiagArea       map[string][]int64
	autoDiagSem        chan struct{}
	nodeRED            *nodeREDCommsHub
}

func New(cfg config.Config, engine *core.Engine, m *metrics.Registry, log *slog.Logger) *Server {
	reg := plugin.NewRegistry(cfg.EnabledPlugins)
	aiworkflow.RegisterDefaultPlugins(reg, engine)
	return NewWithPlugins(cfg, engine, m, log, reg)
}

func NewWithPlugins(cfg config.Config, engine *core.Engine, m *metrics.Registry, log *slog.Logger, reg *plugin.Registry) *Server {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	} else if _, ok := log.Handler().(*logctx.Handler); !ok {
		log = slog.New(logctx.NewHandler(log.Handler()))
	}
	if _, ok := engine.Repo.(*devicescope.Repository); !ok && log != nil {
		log.Warn("engine repository is not device-scoped; requests are not limited to granted devices")
	}
	router := gin.New()
	router.HandleMethodNotAllowed = true
	router.RedirectTrailingSlash = false
	router.RedirectFixedPath = false
	_ = router.SetTrustedProxies(nil)
	s := &Server{
		cfg:            cfg,
		engine:         engine,
		sites:          siteService(engine),
		onboarding:     newOnboardingService(cfg, engine),
		auth:           auth.New(cfg.JWTSecret),
		mcpAuth:        mcpIssuer(cfg, engine),
		metrics:        m,
		log:            log,
		router:         router,
		inspectionRuns: newRunEstimate(healthInspectionEstimateDefault),
		logins:         newLoginLimiter(nil),
		inspection:     inspectionReports{pdfs: newInspectionPDFCache(), requests: make(chan struct{}, 8)},
		analysisRuns:   newRunEstimate(aiAnalysisEstimateDefault),
		events:         newEventSnapshots(),
		nodeRED:        newNodeREDCommsHub(),
	}
	s.ai = aiworkflow.New(engine, s.AuthorizeRun)
	s.plugins = reg
	if engine.Plugins == nil {
		engine.Plugins = reg
	}
	s.ai.Plugins = reg
	s.ai.Quota = (&aiQuota{server: s, now: time.Now}).AdmitAIRun
	if reg.Enabled("cameras") {
		if camSvc, err := cameras.NewService(cfg.Cameras, cfg.JWTSecret, cameras.NewMemoryStore(), log); err == nil {
			s.cameras = camSvc
		}
	}
	router.Use(requestID(), s.cors(), s.security(), s.accessLog(), s.recovery(), s.pluginGate())
	s.routes()
	return s
}

func newOnboardingService(cfg config.Config, engine *core.Engine) *onboarding.Service {
	svc := onboarding.New(engine.Repo, cfg.ModbusAllowedCIDRs)
	svc.LoadRaw = engine.GetRaw
	svc.PublicHTTP = publicEndpoint(cfg.DeviceHTTPPublicURL)
	svc.PublicMQTT = publicEndpoint(cfg.MQTTPublicURL)
	return svc
}

func (s *Server) Handler() http.Handler { return s.router }

// mcpIssuer 使用引擎签发工作流 MCP 凭据所用的签发器进行校验；
// 若引擎未配置，则使用相同密钥构造一个签发器。
func mcpIssuer(cfg config.Config, engine *core.Engine) *auth.Manager {
	if issuer := engine.MCPTokens; issuer != nil {
		return issuer
	}
	return auth.New(auth.MCPSecret(cfg.JWTSecret, cfg.MCPJWTSecret))
}

// Onboarding 返回设备注册与接入服务；进程同时用它校验标准 MQTT 上报，
// 从而共享同一套速率配额。
func (s *Server) Onboarding() *onboarding.Service { return s.onboarding }

func (s *Server) SetKnowledgeJobs(jobs ports.KnowledgeDocumentJobs) { s.knowledgeJobs = jobs }

func (s *Server) SetEmbeddingRuntime(runtime ports.EmbeddingRuntime) { s.embeddingRuntime = runtime }

func (s *Server) SetAIProviderRuntime(runtime ports.AIProviderRuntime) {
	s.aiProviderRuntime = runtime
}

func (s *Server) SetAIProviderStore(store ports.AIProviderConfigStore) {
	s.aiProviderStore = store
}

func (s *Server) SetAIWorkflowProvider(runtime ports.AIWorkflowProviderRuntime) {
	s.aiWorkflowProvider = runtime
}

// SetAIManifestStore 设置 AI 智能体清单存储。
func (s *Server) SetAIManifestStore(manifests ports.AIWorkflowManifestStore) {
	s.aiManifestStore = manifests
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Username string `json:"username"`
		Password string `json:"password"`
		TenantID string `json:"tenantId"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	in.TenantID = strings.TrimSpace(in.TenantID)
	if in.TenantID == "" {
		in.TenantID = defaultTenant(s.cfg.AdminTenants)
	}
	account := in.TenantID + "\x00" + in.Username
	if wait := s.logins.retryAfter(account); wait > 0 {
		lockedOut(w, wait)
		return
	}
	if in.Username != s.cfg.AdminUser {
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		s.loginManaged(recorder, r, in.Username, in.Password, in.TenantID)
		// 仅密码错误计入失败次数；用户存储不可用时不计入。
		if recorder.status == http.StatusOK || recorder.status == http.StatusUnauthorized {
			s.logins.record(account, recorder.status == http.StatusOK)
		}
		return
	}
	given, want := sha256.Sum256([]byte(in.Password)), sha256.Sum256([]byte(s.cfg.AdminPassword))
	if subtle.ConstantTimeCompare(given[:], want[:]) != 1 {
		s.logins.record(account, false)
		problem(w, 401, "invalid credentials")
		return
	}
	s.logins.record(account, true)
	if !adminTenantAllowed(s.cfg.AdminTenants, in.TenantID) {
		problem(w, http.StatusForbidden, "admin tenant is not allowed")
		return
	}
	token, err := s.auth.IssueWithVersion(in.Username, in.TenantID, "admin", s.adminSessionVersion(), 8*time.Hour)
	if err != nil {
		s.fail(w, r, err, "无法签发登录凭据")
		return
	}
	write(w, 200, map[string]any{"accessToken": token, "expiresIn": 28800, "tenantId": in.TenantID, "role": "admin", "permissions": []string{"*"}, "platformVersion": version.Version})
}

// adminSessionVersion 根据内置管理员密码派生会话版本：
// 修改 IOT_ADMIN_PASSWORD 后此前签发的令牌会自动失效。
func (s *Server) adminSessionVersion() int64 {
	sum := sha256.Sum256([]byte("admin-session:" + s.cfg.AdminPassword))
	return int64(binary.BigEndian.Uint64(sum[:8]) >> 1)
}

// readinessTimeout 限制每项依赖检查的超时时间；各项检查并发执行，
// 避免单个慢依赖拖累其他依赖被误判为不可用。
const readinessTimeout = 3 * time.Second

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	required := map[string]func(context.Context) error{"repository": s.engine.Repo.Health, "eventBus": s.engine.Bus.Health, "realtime": s.engine.Realtime.Health, "archive": s.engine.Archive.Health}
	if s.engine.KB != nil {
		required["knowledge"] = s.engine.KB.Health
	}
	type result struct {
		name string
		err  error
		took time.Duration
	}
	results := make(chan result, len(required))
	run := func(name string, check func(context.Context) error) {
		ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
		defer cancel()
		start := time.Now()
		err := check(ctx)
		results <- result{name: name, err: err, took: time.Since(start)}
	}
	for name, check := range required {
		go run(name, check)
	}
	checks := map[string]string{}
	durations := map[string]int64{}
	status, degraded := http.StatusOK, false
	for range len(required) {
		res := <-results
		durations[res.name] = res.took.Milliseconds()
		ok := 1.0
		if res.err == nil {
			checks[res.name] = "ok"
		} else {
			if s.log != nil {
				s.log.WarnContext(r.Context(), "readiness check failed", "dependency", res.name, "error", res.err)
			}
			checks[res.name] = "unavailable"
			status, degraded, ok = http.StatusServiceUnavailable, true, 0
		}
		if s.metrics != nil {
			s.metrics.Set(metrics.Series("readiness_ok", "dependency", res.name), ok)
		}
	}
	write(w, status, map[string]any{"status": map[bool]string{false: "ok", true: "degraded"}[degraded], "checks": checks, "durationsMs": durations, "role": firstNonBlank(s.cfg.ProcessRole, "combined"), "instance": s.cfg.InstanceID})
}
