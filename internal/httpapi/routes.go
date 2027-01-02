package httpapi

import (
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"iot-platform/internal/mcpserver"
	"iot-platform/internal/version"
)

// routeModule 负责注册某一业务域的 API 路由。
type routeModule func(*Server)

// routeModules 按此顺序注册；路径、角色与中间件由各模块自行定义。
var routeModules = []routeModule{
	(*Server).accessRoutes,
	(*Server).openAPIRoutes,
	(*Server).deletionRoutes,
	(*Server).connectorRoutes,
	(*Server).deviceOperationsRoutes,
	(*Server).deviceRegistryRoutes,
	(*Server).onboardingRoutes,
	(*Server).onboardingTaskRoutes,
	(*Server).deviceIngestRoutes,
	(*Server).platformRoutes,
	(*Server).productRoutes,
	(*Server).protocolRoutes,
	(*Server).dashboardRoutes,
	(*Server).ruleRoutes,
	(*Server).alarmDispositionRoutes,
	(*Server).alarmAttachmentRoutes,
	(*Server).alarmRoutes,
	(*Server).aiRoutes,
}

// routes 注册所有路由模块及兜底 handler。
func (s *Server) routes() {
	if !s.cfg.API() {
		s.probeRoutes()
		if s.cfg.Ingress() {
			s.deviceIngestRoutes()
		}
		s.buildRouteMeta()
		return
	}
	for _, register := range routeModules {
		register(s)
	}
	if s.plugins.Enabled("notifications") {
		s.notificationRoutes()
	}
	if s.plugins.Enabled("sites") {
		s.siteRoutes()
	}
	if s.plugins.Enabled("cameras") {
		s.cameraRoutes()
	}
	if s.plugins.Enabled("knowledge") {
		s.knowledgeRoutes()
	}
	if s.plugins.Enabled("raw-ingest") {
		s.rawMessageRoutes()
	}
	if s.plugins.Enabled("ai-diagnosis") {
		s.conversationRoutes()
	}
	if s.plugins.Enabled("ai-diagnosis") || s.plugins.Enabled("ai-inspection") {
		s.mcpRoutes()
	}
	s.buildRouteMeta()
	s.router.NoRoute(func(c *gin.Context) { ginProblem(c, http.StatusNotFound, "route not found") })
	s.router.NoMethod(func(c *gin.Context) { ginProblem(c, http.StatusMethodNotAllowed, "method not allowed") })
}

// connectorRoutes 注册连接器类型与状态路由。
func (s *Server) connectorRoutes() {
	s.router.GET("/api/v1/connectors/types", s.authorize("viewer"), s.endpoint(s.connectorTypes))
	s.router.GET("/api/v1/connectors", s.authorize("viewer"), s.endpoint(s.connectorStatus))
}

// deviceRegistryRoutes 注册已登记设备、子设备、凭据及测试设备路由。
func (s *Server) deviceRegistryRoutes() {
	s.router.GET("/api/v1/device-registry/:id/connection", s.authorize("viewer"), s.endpoint(s.deviceConnection, "id"))
	s.router.GET("/api/v1/device-registry/:id/verification", s.authorize("viewer"), s.endpoint(s.verifyRegisteredDevice, "id"))
	s.router.POST("/api/v1/device-registry/:id/verification", s.authorize("operator"), s.endpoint(s.verifyRegisteredDevice, "id"))
	s.router.DELETE("/api/v1/device-registry/:id/credentials", s.authorize("admin"), s.endpoint(s.disableDeviceCredential, "id"))
	s.router.GET("/api/v1/device-registry/:id/children", s.authorize("viewer"), s.endpoint(s.deviceChildren, "id"))
	s.router.GET("/api/v1/device-registry", s.authorize("viewer"), s.endpoint(s.deviceRegistry))
	s.router.POST("/api/v1/device-registry/batch", s.authorize("operator"), s.endpoint(s.batchDeviceOperations))
	s.router.POST("/api/v1/device-registry", s.authorize("operator"), s.endpoint(s.saveManagedDevice))
	s.router.POST("/api/v1/device-registry/:id/children", s.authorize("operator"), s.endpoint(s.registerConfiguredChild, "id"))
	s.router.PUT("/api/v1/device-registry/:id", s.authorize("operator"), s.endpoint(s.saveManagedDevice, "id"))
	if s.plugins.Enabled("raw-ingest") {
		s.router.POST("/api/v1/test-devices/provision", s.authorize("operator"), s.endpoint(s.provisionTestDevice))
	}
	s.router.POST("/api/v1/discovered-devices/:id/register", s.authorize("operator"), s.endpoint(s.registerDiscoveredDevice, "id"))
	s.router.POST("/api/v1/device-registry/:id/credentials", s.authorize("admin"), s.endpoint(s.rotateDeviceCredential, "id"))
	s.router.POST("/api/v1/device-registry/:id/debug", s.authorize("operator"), s.endpoint(s.debugDeviceIngest, "id"))
}

// onboardingRoutes 注册设备接入预检与登记路由。
func (s *Server) onboardingRoutes() {
	s.router.GET("/api/v1/onboarding/preflight", s.authorize("operator"), s.endpoint(s.onboardingPreflight))
	s.router.POST("/api/v1/onboarding", s.authorize("operator"), s.endpoint(s.onboardingEnroll))
}

// deviceIngestRoutes 注册通过 HTTP 接收设备上报数据的路由。
func (s *Server) deviceIngestRoutes() {
	if !s.cfg.Ingress() {
		return
	}
	s.router.POST("/api/v1/ingest/batch", s.endpoint(s.ingestBatch))
	s.router.POST("/api/v1/device-ingest/standard/:tenantId/:productId/:deviceId/:kind", s.endpoint(s.standardDeviceIngest, "tenantId", "productId", "deviceId", "kind"))
	s.router.POST("/api/v1/device-ingest/:deviceId", s.endpoint(s.deviceIngest, "deviceId"))
}

func (s *Server) probeRoutes() {
	s.router.GET("/health/live", s.endpoint(func(w http.ResponseWriter, r *http.Request) {
		write(w, 200, map[string]string{"status": "ok", "version": version.Version})
	}))
	s.router.GET("/health/ready", s.endpoint(s.ready))
	s.router.GET("/metrics", s.endpoint(func(w http.ResponseWriter, r *http.Request) {
		if !s.metricsAuthorized(r) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="metrics"`)
			problem(w, http.StatusUnauthorized, "metrics token required")
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, s.metrics.Prometheus())
	}))
}

// platformRoutes 注册登录、改密、健康检查、指标和 MQTT 凭据路由。
func (s *Server) platformRoutes() {
	s.router.POST("/api/v1/auth/login", s.endpoint(s.login))
	s.router.POST("/api/v1/auth/password", s.endpoint(s.changeOwnPassword))
	s.probeRoutes()
	s.router.POST("/api/v1/mqtt/token", s.authorize("viewer"), s.endpoint(s.mqttToken))
	s.router.POST("/api/v1/device-mqtt/token", s.endpoint(s.deviceMQTTToken))
	s.router.GET("/api/v1/capabilities", s.authorize("viewer"), s.endpoint(s.capabilities))
}

// productRoutes 注册设备模板路由。
func (s *Server) productRoutes() {
	s.router.GET("/api/v1/products", s.authorize("viewer"), s.endpoint(s.products))
	s.router.GET("/api/v1/products/protocol-binding-check", s.authorize("viewer"), s.endpoint(s.productBindingCheck))
	s.router.POST("/api/v1/products", s.authorize("operator"), s.endpoint(s.saveProduct))
	s.router.POST("/api/v1/products/batch", s.authorize("operator"), s.endpoint(s.batchProductOperations))
	s.router.PUT("/api/v1/products/:id", s.authorize("operator"), s.endpoint(s.saveProduct, "id"))
}

// protocolRoutes 注册预编译协议包、版本绑定与设备接入配置路由。
func (s *Server) protocolRoutes() {
	s.router.GET("/api/v2/protocols", s.authorize("viewer"), s.endpoint(s.protocolDefinitionsV2))
	s.router.POST("/api/v2/protocols/:id/releases/:version/preview", s.authorize("operator"), s.endpoint(s.previewGeneratedRelease, "id", "version"))
	s.router.POST("/api/v2/protocols/:id/releases/:version/regress", s.authorize("operator"), s.endpoint(s.regressProtocolReleaseV2, "id", "version"))
	s.router.GET("/api/v2/protocols/:id/releases", s.authorize("viewer"), s.endpoint(s.protocolReleasesV2, "id"))
	s.router.GET("/api/v2/protocols/:id/releases/:version/package", s.authorize("operator"), s.endpoint(s.downloadProtocolPackageV2, "id", "version"))
	s.router.POST("/api/v2/protocols/packages", s.authorize("operator"), s.endpoint(s.uploadProtocolPackageV2))
	s.router.POST("/api/v2/protocols/:id/package-releases", s.authorize("operator"), s.endpoint(s.uploadProtocolPackageV2, "id"))
	s.router.POST("/api/v2/protocols/:id/releases/:version/publish", s.authorize("operator"), s.endpoint(s.publishProtocolReleaseV2, "id", "version"))
	s.router.GET("/api/v2/products/:id/protocol-binding", s.authorize("viewer"), s.endpoint(s.getProductProtocolBinding, "id"))
	s.router.GET("/api/v2/products/:id/protocol-binding/impact", s.authorize("viewer"), s.endpoint(s.productProtocolBindingImpact, "id"))
	s.router.POST("/api/v2/products/:id/protocol-binding", s.authorize("operator"), s.endpoint(s.bindProductProtocolV2, "id"))
	s.router.POST("/api/v2/products/:id/protocol-binding/rollback", s.authorize("operator"), s.endpoint(s.rollbackProductProtocolV2, "id"))
	s.router.GET("/api/v2/device-access-profiles", s.authorize("viewer"), s.endpoint(s.deviceAccessProfilesV2))
	s.router.POST("/api/v2/device-access-profiles", s.authorize("operator"), s.endpoint(s.saveDeviceAccessProfileV2))
	s.router.PUT("/api/v2/device-access-profiles/:id", s.authorize("operator"), s.endpoint(s.saveDeviceAccessProfileV2, "id"))
	s.router.POST("/api/v2/device-access-profiles/:id/test", s.authorize("operator"), s.endpoint(s.testDeviceAccessProfileV2, "id"))
	s.router.POST("/api/v2/device-access-profiles/:id/devices/:deviceId/commands", s.authorize("operator"), s.endpoint(s.protocolDeviceCommand, "id", "deviceId"))
}

// rawMessageRoutes 注册原始报文归档、下载与回放路由。
func (s *Server) rawMessageRoutes() {
	s.router.POST("/api/v1/raw-messages", s.authorize("operator"), s.endpoint(s.ingestRaw))
	s.router.GET("/api/v1/raw-messages", s.authorize("viewer"), s.endpoint(s.listRaw))
	s.router.POST("/api/v1/raw-messages/download", s.authorize("viewer"), s.endpoint(s.downloadRawBatch))
	s.router.GET("/api/v1/raw-messages/:id", s.authorize("viewer"), s.endpoint(s.rawDetail, "id"))
	s.router.GET("/api/v1/raw-messages/:id/download", s.authorize("viewer"), s.endpoint(s.downloadRaw, "id"))
	s.router.POST("/api/v1/raw-messages/replay", s.authorize("admin"), s.endpoint(s.startReplay))
	s.router.GET("/api/v1/replays", s.authorize("viewer"), s.endpoint(s.listReplays))
	s.router.GET("/api/v1/replays/:id", s.authorize("viewer"), s.endpoint(s.getReplay, "id"))
	s.router.POST("/api/v1/replays/:id/cancel", s.authorize("operator"), s.endpoint(s.cancelReplay, "id"))
}

// dashboardRoutes 注册总览、设备列表、最新数据与历史数据路由。
func (s *Server) dashboardRoutes() {
	s.router.GET("/api/v1/dashboard", s.authorize("viewer"), s.endpoint(s.dashboard))
	s.router.GET("/api/v1/devices", s.authorize("viewer"), s.endpoint(s.devices))
	s.router.GET("/api/v1/devices/:deviceId/latest", s.authorize("viewer"), s.endpoint(s.deviceLatest, "deviceId"))
	s.router.GET("/api/v1/devices/:deviceId/properties/history", s.authorize("viewer"), s.endpoint(s.history, "deviceId"))
	s.router.POST("/api/v1/device-states", s.authorize("operator"), s.endpoint(s.stateEvent))
}

// ruleRoutes 注册告警规则路由。
func (s *Server) ruleRoutes() {
	if s.plugins.Enabled("rule-flow") {
		for _, path := range []string{"", "/traces"} {
			s.router.GET("/api/v1/rule-flows"+path, s.authorize("viewer"), s.endpoint(s.flowRequest))
		}
		for _, path := range []string{"", "/dry-run", "/status", "/ai-draft"} {
			if path == "/ai-draft" && !s.plugins.Enabled("ai-diagnosis") {
				continue
			}
			s.router.POST("/api/v1/rule-flows"+path, s.authorize("operator"), s.endpoint(s.flowRequest))
		}
		s.router.DELETE("/api/v1/rule-flows/:id", s.authorize("operator"), s.endpoint(s.flowRequest, "id"))

		// Node-RED 原生编辑器（@node-red/editor-client）v2 协议与实时调试通道。
		for _, pub := range []string{"/theme", "/locales/:ns", "/icons", "/icons/node-red/:icon", "/plugins", "/plugins/messages", "/nodes/messages", "/client-boot.js"} {
			s.router.GET("/api/v1/rule-flows/nodered"+pub, s.endpoint(s.nodeREDPublicMetadata))
		}
		s.router.GET("/api/v1/rule-flows/nodered/comms", s.endpoint(s.nodeREDCommsWS))
		s.router.GET("/api/v1/rule-flows/nodered/settings", s.authorize("viewer"), s.endpoint(s.nodeREDSettings))
		s.router.GET("/api/v1/rule-flows/nodered/settings/user", s.authorize("viewer"), s.endpoint(s.nodeREDUserSettings))
		s.router.POST("/api/v1/rule-flows/nodered/settings/user", s.authorize("viewer"), s.endpoint(s.nodeREDUserSettings))
		s.router.GET("/api/v1/rule-flows/nodered/nodes", s.authorize("viewer"), s.endpoint(s.nodeREDNodes))
		s.router.GET("/api/v1/rule-flows/nodered/flows", s.authorize("viewer"), s.endpoint(s.nodeREDFlows))
		s.router.POST("/api/v1/rule-flows/nodered/flows", s.authorize("operator"), s.endpoint(s.nodeREDFlows))
		s.router.GET("/api/v1/rule-flows/nodered/flows/state", s.authorize("viewer"), s.endpoint(s.nodeREDFlowsState))
		s.router.POST("/api/v1/rule-flows/nodered/flows/state", s.authorize("operator"), s.endpoint(s.nodeREDFlowsState))
		s.router.GET("/api/v1/rule-flows/nodered/templates", s.authorize("viewer"), s.endpoint(s.nodeREDTemplates))
		s.router.POST("/api/v1/rule-flows/nodered/inject/:id", s.authorize("operator"), s.endpoint(s.nodeREDInject, "id"))
	}
	s.router.GET("/api/v1/rules", s.authorize("viewer"), s.endpoint(s.rules))
	s.router.GET("/api/v1/rules/fields", s.authorize("viewer"), s.endpoint(s.ruleFields))
	s.router.POST("/api/v1/rules/preview", s.authorize("operator"), s.endpoint(s.previewRule))
	s.router.POST("/api/v1/rules", s.authorize("operator"), s.endpoint(s.saveRule))
	s.router.PUT("/api/v1/rules/:id", s.authorize("operator"), s.endpoint(s.saveRule, "id"))
	s.router.DELETE("/api/v1/rules/:id", s.authorize("operator"), s.endpoint(s.deleteRule, "id"))
}

// alarmRoutes 注册告警列表、详情与处置动作路由。
func (s *Server) alarmRoutes() {
	s.router.GET("/api/v1/alarms", s.authorize("viewer"), s.endpoint(s.alarms))
	s.router.POST("/api/v1/alarms/batch-actions", s.authorize("operator"), s.endpoint(s.batchAlarmActions))
	s.router.GET("/api/v1/alarms/:id", s.authorize("viewer"), s.endpoint(s.alarm, "id"))
	s.router.POST("/api/v1/alarms/:id/actions", s.authorize("operator"), s.endpoint(s.alarmAction, "id"))
}

// aiRoutes 注册 AI 告警研判、智能巡检、模型供应商、工作流与问答路由。
func (s *Server) aiRoutes() {
	diagnosis, inspection, knowledge := s.plugins.Enabled("ai-diagnosis"), s.plugins.Enabled("ai-inspection"), s.plugins.Enabled("knowledge")
	if diagnosis {
		s.router.GET("/api/v1/ai/alarm-analysis/:alarmId", s.authorize("viewer"), s.endpoint(s.aiAnalysis, "alarmId"))
		s.router.POST("/api/v1/ai/alarm-analysis/:alarmId/run", s.authorize("operator"), s.endpoint(s.runAIAlarmAnalysis, "alarmId"))
		s.router.GET("/api/v1/ai/alarm-analysis/:alarmId/progress", s.authorize("viewer"), s.endpoint(s.aiAlarmAnalysisProgress, "alarmId"))
		s.router.GET("/api/v1/ai/alarm-analysis/:alarmId/progress/:jobId", s.authorize("viewer"), s.endpoint(s.aiAlarmAnalysisProgress, "alarmId", "jobId"))
		s.router.GET("/api/v1/ai/workflows/admin", s.authorize("admin"), s.endpoint(s.aiWorkflowManifests))
		s.router.POST("/api/v1/ai/workflows", s.authorize("admin"), s.endpoint(s.saveAIWorkflow))
		s.router.PUT("/api/v1/ai/workflows/:id", s.authorize("admin"), s.endpoint(s.updateAIWorkflow, "id"))
		s.router.DELETE("/api/v1/ai/workflows/:id", s.authorize("admin"), s.endpoint(s.deleteAIWorkflow, "id"))
		s.router.POST("/api/v1/ai/chat", s.authorize("viewer"), s.endpoint(s.aiChat))
		s.router.POST("/api/v1/ai/chat/stream", s.authorize("viewer"), s.endpoint(s.aiChatStream))
		s.router.POST("/api/v1/ai/rule-draft", s.authorize("operator"), s.endpoint(s.aiRuleDraft))
		s.router.POST("/api/v1/ai/reports", s.authorize("viewer"), s.endpoint(s.aiReport))
	}
	if inspection {
		s.router.POST("/api/v1/ai/health-inspection", s.authorize("viewer"), s.endpoint(s.healthInspection))
		s.router.POST("/api/v1/ai/health-inspection/run", s.authorize("viewer"), s.endpoint(s.runHealthInspection))
		s.router.GET("/api/v1/ai/health-inspection/progress", s.authorize("viewer"), s.endpoint(s.healthInspectionProgress))
		s.router.GET("/api/v1/ai/health-inspection/reports", s.authorize("viewer"), s.endpoint(s.inspectionHistory))
		s.router.GET("/api/v1/ai/health-inspection/reports/:jobId", s.authorize("viewer"), s.endpoint(s.healthInspectionPage, "jobId"))
		s.router.DELETE("/api/v1/ai/health-inspection/reports/:jobId", s.authorize("operator"), s.endpoint(s.deleteInspectionReport, "jobId"))
		s.router.GET("/api/v1/ai/health-inspection/progress/:jobId", s.authorize("viewer"), s.endpoint(s.healthInspectionProgress, "jobId"))
		s.router.POST("/api/v1/ai/health-inspection/pdf", s.authorize("viewer"), s.endpoint(s.healthInspectionPDF))
	}
	if diagnosis || inspection {
		s.router.GET("/api/v1/ai/providers", s.authorize("viewer"), s.endpoint(s.aiProviders))
		s.router.GET("/api/v1/ai/providers/config", s.authorize("viewer"), s.endpoint(s.aiProviderConfig))
		s.router.PUT("/api/v1/ai/providers/config", s.authorize("admin"), s.endpoint(s.updateAIProviderConfig))
		s.router.POST("/api/v1/ai/providers/test", s.authorize("admin"), s.endpoint(s.testAIProvider))
		s.router.GET("/api/v1/ai/runs", s.authorize("admin"), s.endpoint(s.aiWorkflowRuns))
		s.router.GET("/api/v1/ai/runs/history", s.authorize("admin"), s.endpoint(s.aiRunHistory))
		s.router.GET("/api/v1/ai/runs/usage", s.authorize("admin"), s.endpoint(s.aiRunUsage))
		s.router.POST("/api/v1/ai/runs/:id/stop", s.authorize("admin"), s.endpoint(s.stopAIWorkflowRun, "id"))
	}
	if knowledge {
		s.router.GET("/api/v1/ai/embedding-config", s.authorize("admin"), s.endpoint(s.embeddingConfig))
		s.router.PUT("/api/v1/ai/embedding-config", s.authorize("admin"), s.endpoint(s.updateEmbeddingConfig))
		s.router.POST("/api/v1/ai/embedding-test", s.authorize("admin"), s.endpoint(s.testEmbeddingConfig))
		s.router.GET("/api/v1/ai/workflows/:id/knowledge-binding", s.authorize("viewer"), s.endpoint(s.workflowKnowledgeBinding, "id"))
		s.router.PUT("/api/v1/ai/workflows/:id/knowledge-binding", s.authorize("operator"), s.endpoint(s.workflowKnowledgeBinding, "id"))
		s.router.POST("/api/v1/ai/workflows/:id/knowledge-binding/test", s.authorize("viewer"), s.endpoint(s.testWorkflowKnowledge, "id"))
	}
	if diagnosis || knowledge {
		s.router.GET("/api/v1/ai/workflows", s.authorize("viewer"), s.endpoint(s.aiWorkflows))
	}

}

// knowledgeRoutes 注册知识库文档路由。
func (s *Server) knowledgeRoutes() {
	s.router.POST("/api/v1/knowledge/documents/:id/retry", s.authorize("operator"), s.endpoint(s.retryKnowledgeDocument, "id"))
	s.router.GET("/api/v1/knowledge/documents", s.authorize("viewer"), s.endpoint(s.knowledgeDocs))
	s.router.GET("/api/v1/knowledge/documents/:id", s.authorize("viewer"), s.endpoint(s.knowledgeDocumentDetail, "id"))
	s.router.POST("/api/v1/knowledge/documents", s.authorize("operator"), s.endpoint(s.knowledgeUpload))
	s.router.DELETE("/api/v1/knowledge/documents/:id", s.authorize("operator"), s.endpoint(s.deleteKnowledgeDocument, "id"))
	s.router.POST("/api/v1/knowledge/seeds/fire-safety", s.authorize("operator"), s.endpoint(s.seedFireSafetyKnowledge))
}

// mcpRoutes 注册供浏览器助手与运行时使用的 MCP 端点。
func (s *Server) mcpRoutes() {
	mcpHandler := gin.WrapH(mcpserver.New(s.engine))
	s.router.GET("/mcp", s.authorize("viewer"), mcpHandler)
	s.router.POST("/mcp", s.authorize("viewer"), mcpHandler)
	s.router.DELETE("/mcp", s.authorize("viewer"), mcpHandler)
	workflowMCPHandler := gin.WrapH(mcpserver.NewWorkflow(s.engine))
	s.router.POST("/mcp/workflow", s.authorizeWorkflowMCP(), workflowMCPHandler)
}

// capabilities 返回已启用的模块、菜单、告警归因插件与巡检插件，
// 供前端动态裁剪导航菜单。
func (s *Server) capabilities(w http.ResponseWriter, r *http.Request) {
	caps := s.plugins.Capabilities()
	scheduleInterval := ""
	if s.cfg.InspectionScheduleInterval > 0 {
		interval := s.cfg.InspectionScheduleInterval
		if interval < 5*time.Minute {
			interval = 5 * time.Minute
		}
		scheduleInterval = interval.String()
	}
	scheduleEnabled := s.plugins.Enabled("ai-inspection") && (s.cfg.InspectionScheduleAt != "" || s.cfg.InspectionScheduleInterval > 0)
	camerasConfigured := s.plugins.Enabled("cameras") && s.cameras != nil && s.cameras.MediaConfigured()
	gbEnabled := s.plugins.Enabled("cameras") && s.cameras != nil && s.cameras.GB28181Configured()
	write(w, http.StatusOK, map[string]any{
		"modules":            caps.Modules,
		"enabledMenus":       caps.EnabledMenus,
		"diagnosisProviders": caps.DiagnosisProviders,
		"inspectionCheckers": caps.InspectionCheckers,
		"protocolMode":       "go-sdk-v2",
		"aiConfigured":       s.ai != nil && s.engine.AIWorkflows != nil && s.modelUnavailableReason() == "",
		"camerasConfigured":  camerasConfigured,
		"gb28181": map[string]any{
			"enabled":   gbEnabled,
			"sipId":     s.cfg.Cameras.SIPID,
			"sipDomain": s.cfg.Cameras.SIPDomain,
			"sipHost":   s.cfg.Cameras.SIPHost,
			"sipPort":   s.cfg.Cameras.SIPPort,
		},
		"inspectionSchedule": map[string]any{
			"enabled":  scheduleEnabled,
			"dailyAt":  s.cfg.InspectionScheduleAt,
			"interval": scheduleInterval,
		},
	})
}
