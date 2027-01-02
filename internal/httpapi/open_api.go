package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"iot-platform/internal/devicescope"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"iot-platform/internal/auth"
	"iot-platform/internal/model"
	"iot-platform/internal/onboarding"
)

// 开放 API 允许外部系统读取告警与设备数据、上报设备消息和告警，以及调用智能助手。
// 每次调用均以 API 密钥绑定的平台用户身份执行，因此该用户的权限和设备范围与控制台
// 完全一致；密钥的能力集合只能在此基础上进一步收窄。

const (
	apiKeyScheme          = "tlk"
	maxAPIKeysPerTenant   = 100
	maxOpenBatchMessages  = 100
	openAPIBodyLimit      = 1 << 20
	openAPIMessageIDLimit = 128
	openAPIKeyRatePerSec  = 100
	// openAPITenantRatePerSec 为租户下所有密钥共享的总速率上限。
	openAPITenantRatePerSec = 1000
)

var apiCapabilityNames = map[string]string{
	model.APICapabilityAlarmsRead:     "查询告警",
	model.APICapabilityAlarmsHandle:   "处置告警",
	model.APICapabilityMessagesRead:   "查询设备与数据",
	model.APICapabilityMessagesReport: "上报设备消息",
	model.APICapabilityAIChat:         "智能问答",
}

// 外部系统允许上报的消息类型；命令回执只能由收到命令的设备自行上报。
var openMessageKinds = map[string]bool{"property": true, "event": true, "alarm": true, "state": true}

type apiKeyContextKey struct{}

func (s *Server) openAPIRoutes() {
	s.router.GET("/api/v1/access/api-keys", s.authorize("admin"), s.endpoint(s.listAPIKeys))
	s.router.POST("/api/v1/access/api-keys", s.authorize("admin"), s.endpoint(s.createAPIKey))
	s.router.PUT("/api/v1/access/api-keys/:id", s.authorize("admin"), s.endpoint(s.updateAPIKey, "id"))
	s.router.DELETE("/api/v1/access/api-keys/:id", s.authorize("admin"), s.endpoint(s.deleteAPIKey, "id"))
	s.router.POST("/api/v1/access/api-keys/:id/rotate", s.authorize("admin"), s.endpoint(s.rotateAPIKey, "id"))

	// 每条开放路由声明绑定用户必须持有的控制台路由权限；
	// 为空表示由 handler 自行校验设备访问权限。
	open := func(method, path, capability, consoleMethod, consolePath string, handler endpointHandler, params ...string) {
		s.router.Handle(method, "/api/open/v1"+path, s.authorizeAPIKey(capability, consoleMethod, consolePath), s.endpoint(handler, params...))
	}
	open("GET", "/me", "", "", "", s.openIdentity)
	open("GET", "/alarms", model.APICapabilityAlarmsRead, "GET", "/api/v1/alarms", s.alarms)
	open("GET", "/alarms/:id", model.APICapabilityAlarmsRead, "GET", "/api/v1/alarms/:id", s.alarm, "id")
	open("POST", "/alarms/:id/actions", model.APICapabilityAlarmsHandle, "POST", "/api/v1/alarms/:id/actions", s.openAlarmAction, "id")
	open("POST", "/alarms/:id/disposition", model.APICapabilityAlarmsHandle, "POST", "/api/v1/alarms/:id/disposition", s.openAlarmDisposition, "id")
	open("GET", "/devices", model.APICapabilityMessagesRead, "GET", "/api/v1/device-registry", s.deviceRegistry)
	open("GET", "/devices/:deviceId/latest", model.APICapabilityMessagesRead, "GET", "/api/v1/devices/:deviceId/latest", s.deviceLatest, "deviceId")
	open("GET", "/devices/:deviceId/properties/history", model.APICapabilityMessagesRead, "GET", "/api/v1/devices/:deviceId/properties/history", s.history, "deviceId")
	open("POST", "/device-messages", model.APICapabilityMessagesReport, "", "", s.openReportMessages)
	if s.plugins.Enabled("ai-diagnosis") {
		open("GET", "/ai/workflows", model.APICapabilityAIChat, "GET", "/api/v1/ai/workflows", s.aiWorkflows)
		open("POST", "/ai/chat", model.APICapabilityAIChat, "POST", "/api/v1/ai/chat", s.aiChat)
		open("POST", "/ai/chat/stream", model.APICapabilityAIChat, "POST", "/api/v1/ai/chat/stream", s.aiChatStream)
	}
}

// formatAPIKey 将租户信息嵌入密钥中，仅凭密钥即可定位存储位置。
func formatAPIKey(tenantID, keyID, secret string) string {
	return apiKeyScheme + "." + base64.RawURLEncoding.EncodeToString([]byte(tenantID)) + "." + keyID + "." + secret
}

// apiKeyID 匹配 createAPIKey 生成的标识符（"ak" + 16 位十六进制字符）。
var apiKeyID = regexp.MustCompile(`^ak[0-9a-f]{16}$`)

func parseAPIKey(value string) (tenantID, keyID, secret string, ok bool) {
	parts := strings.Split(strings.TrimSpace(value), ".")
	if len(parts) != 4 || parts[0] != apiKeyScheme || !apiKeyID.MatchString(parts[2]) || parts[3] == "" || len(value) > 512 {
		return "", "", "", false
	}
	tenant, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !validTenantID(string(tenant)) {
		return "", "", "", false
	}
	return string(tenant), parts[2], parts[3], true
}

// validTenantID 在进入限流键、存储查询或缓存前，拒绝非法的租户字符串。
func validTenantID(tenant string) bool {
	if tenant == "" || len(tenant) > 128 || !utf8.ValidString(tenant) {
		return false
	}
	for _, r := range tenant {
		if unicode.IsControl(r) || unicode.IsSpace(r) || r == '/' || r == '\\' {
			return false
		}
	}
	return true
}

func apiKeySecretHash(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func requestAPIKey(r *http.Request) string {
	if value := strings.TrimSpace(r.Header.Get("X-API-Key")); value != "" {
		return value
	}
	return auth.Bearer(r.Header.Get("Authorization"))
}

func requestAPIKeyRecord(ctx context.Context) (model.APIKey, bool) {
	key, ok := ctx.Value(apiKeyContextKey{}).(model.APIKey)
	return key, ok
}

func (s *Server) authorizeAPIKey(capability, consoleMethod, consolePath string) gin.HandlerFunc {
	return func(c *gin.Context) {
		fail := func(status int, detail string) {
			ginProblem(c, status, detail)
			c.Abort()
		}
		tenantID, keyID, secret, ok := parseAPIKey(requestAPIKey(c.Request))
		if !ok {
			fail(http.StatusUnauthorized, "missing or malformed API key")
			return
		}
		// 租户级速率配额用于限制调用方通过变换 key ID 发起探测，
		// 因为未知 ID 需在查询存储后才能被拒绝。
		if !s.onboarding.AllowRate("openapi-tenant\x00"+tenantID, openAPITenantRatePerSec) || !s.onboarding.AllowRate("openapi\x00"+tenantID+"\x00"+keyID, openAPIKeyRatePerSec) {
			c.Header("Retry-After", "1")
			fail(http.StatusTooManyRequests, "API key rate limit exceeded")
			return
		}
		access, err := s.authorizationAccess(c.Request.Context(), tenantID)
		state := access.state
		if err != nil {
			fail(http.StatusServiceUnavailable, "access storage unavailable")
			return
		}
		index := slices.IndexFunc(state.APIKeys, func(k model.APIKey) bool { return k.ID == keyID })
		if index < 0 || subtle.ConstantTimeCompare([]byte(state.APIKeys[index].SecretHash), []byte(apiKeySecretHash(secret))) != 1 {
			fail(http.StatusUnauthorized, "invalid API key")
			return
		}
		key := state.APIKeys[index]
		key.SecretHash = ""
		if !key.Enabled || key.ExpiresAt > 0 && time.Now().UnixMilli() >= key.ExpiresAt {
			fail(http.StatusUnauthorized, "API key is disabled or expired")
			return
		}
		if capability != "" && !slices.Contains(key.Capabilities, capability) {
			fail(http.StatusForbidden, "API key is not granted "+capability)
			return
		}
		userIndex := slices.IndexFunc(state.Users, func(u model.PlatformUser) bool { return u.Username == key.Username && u.Enabled })
		if userIndex < 0 {
			fail(http.StatusUnauthorized, "the API key's user is disabled or removed")
			return
		}
		user := state.Users[userIndex]
		permissions := effectivePermissions(state, user)
		user = resolveUserDeviceScope(state, user)
		scope := access.scopeFor(user, permissions, tenantID)
		ctx := devicescope.With(c.Request.Context(), scope)
		ctx = context.WithValue(ctx, permissionsKey{}, permissions)
		claimsValue := auth.Claims{Username: user.Username, TenantID: tenantID, Role: "operator", TokenUse: "user", SessionVersion: user.SessionVersion}
		ctx = auth.ContextWithClaims(context.WithValue(ctx, claimsKey, claimsValue), claimsValue)
		c.Request = c.Request.WithContext(context.WithValue(ctx, apiKeyContextKey{}, key))
		allowed := capability == "" || permissions["menu:devices"]
		if consolePath != "" {
			allowed = allowsRoute(permissions, consoleMethod, consolePath)
		}
		hidden := false
		if allowed {
			decision := s.scopeRequest(c, scope)
			allowed, hidden = decision == scopeAllowed, decision == scopeHidden
		}
		if allowed && strings.Contains(c.FullPath(), "/alarms/:id") {
			_, err = s.engine.Repo.GetAlarm(c.Request.Context(), tenantID, c.Param("id"))
			allowed, hidden = err == nil, err != nil
		}
		// 读取超出用户设备范围的设备或告警时，按资源不存在处理。
		if hidden && isRead(c.Request.Method) {
			fail(http.StatusNotFound, "资源不存在或无访问权限")
			return
		}
		if !allowed {
			fail(http.StatusForbidden, "the API key's user lacks this permission or device access")
			return
		}
		c.Next()
	}
}

func (s *Server) openIdentity(w http.ResponseWriter, r *http.Request) {
	key, _ := requestAPIKeyRecord(r.Context())
	scope, _ := devicescope.FromContext(r.Context())
	deviceScope := "none"
	if scope.All {
		deviceScope = "all"
	}
	devices := scope.DeviceIDs()
	if !scope.All && len(devices) > 0 {
		deviceScope = "selected"
	}
	write(w, 200, map[string]any{"tenantId": claims(r).TenantID, "keyId": key.ID, "name": key.Name, "username": key.Username, "capabilities": key.Capabilities, "deviceScope": deviceScope, "deviceCount": len(devices), "expiresAt": key.ExpiresAt})
}

type openDeviceMessage struct {
	DeviceID  string         `json:"deviceId"`
	Kind      string         `json:"kind"`
	ID        string         `json:"id"`
	Timestamp int64          `json:"timestamp"`
	Event     string         `json:"event,omitempty"`
	Online    *bool          `json:"online,omitempty"`
	Data      map[string]any `json:"data,omitempty"`
}

type openIngestResult struct {
	Index     int    `json:"index"`
	DeviceID  string `json:"deviceId"`
	MessageID string `json:"messageId,omitempty"`
	Created   bool   `json:"created,omitempty"`
	Status    string `json:"status"`
	ErrorCode string `json:"errorCode,omitempty"`
	Error     string `json:"error,omitempty"`
}

// ingestOpenMessage 将单条外部消息送入标准协议流水线，
// 与常规设备上报一样完成归档、解析和规则评估。
func (s *Server) ingestOpenMessage(r *http.Request, index int, in openDeviceMessage, devicesByID map[string]model.ManagedDevice, productsByID map[string]model.Product) openIngestResult {
	result := openIngestResult{Index: index, DeviceID: in.DeviceID, Status: "REJECTED"}
	reject := func(code, message string) openIngestResult {
		result.ErrorCode, result.Error = code, message
		return result
	}
	ctx, tenantID := r.Context(), claims(r).TenantID
	if !openMessageKinds[in.Kind] {
		return reject("INVALID_MESSAGE", "kind must be property, event, alarm or state")
	}
	if in.ID == "" || len(in.ID) > openAPIMessageIDLimit || in.Timestamp <= 0 {
		return reject("INVALID_MESSAGE", "id (at most 128 bytes) and positive millisecond timestamp are required")
	}
	deviceID := strings.TrimSpace(in.DeviceID)
	device, ok := devicesByID[deviceID]
	if !ok {
		return reject("DEVICE_NOT_FOUND", "设备不存在或无访问权限")
	}
	if device.Status != "ENABLED" {
		return reject("DEVICE_DISABLED", "设备已停用")
	}
	if product, ok := productsByID[device.ProductID]; !ok || product.Status != "ENABLED" {
		return reject("DEVICE_DISABLED", "设备模板未启用")
	}
	if !s.onboarding.Allow(tenantID + "\x00" + device.ID) {
		return reject("RATE_LIMITED", "device report rate limit exceeded")
	}
	payload, err := json.Marshal(struct {
		ID        string         `json:"id"`
		Timestamp int64          `json:"timestamp"`
		Event     string         `json:"event,omitempty"`
		Online    *bool          `json:"online,omitempty"`
		Data      map[string]any `json:"data,omitempty"`
	}{in.ID, in.Timestamp, in.Event, in.Online, in.Data})
	if err != nil {
		return reject("INVALID_MESSAGE", err.Error())
	}
	raw, err := onboarding.StandardRaw(tenantID, device.ProductID, device.ID, in.Kind, "HTTP", payload)
	if err != nil {
		return reject("INVALID_MESSAGE", err.Error())
	}
	raw.Source, raw.RemoteAddress = "open-api", r.RemoteAddr
	if key, ok := requestAPIKeyRecord(ctx); ok {
		raw.Metadata["apiKeyId"] = key.ID
	}
	idx, created, err := s.engine.IngestRaw(ctx, raw)
	if errors.Is(err, model.ErrRawConflict) {
		return reject("MESSAGE_CONFLICT", err.Error())
	}
	if errors.Is(err, model.ErrBackpressure) {
		return reject("BACKPRESSURE", err.Error())
	}
	if err != nil {
		return reject("INGEST_FAILED", err.Error())
	}
	result.MessageID, result.Created, result.Status = idx.MessageID, created, "ACCEPTED"
	return result
}

func (s *Server) openReportMessages(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, openAPIBodyLimit)
	var in struct {
		Messages []openDeviceMessage `json:"messages"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	if len(in.Messages) == 0 || len(in.Messages) > maxOpenBatchMessages {
		problem(w, 422, "messages must contain 1 to 100 items")
		return
	}
	ctx, tenantID := r.Context(), claims(r).TenantID
	if err := s.onboarding.EnsureStandardRelease(ctx, tenantID); err != nil {
		problem(w, 503, "standard protocol is unavailable")
		return
	}
	deviceIDs := make([]string, 0, len(in.Messages))
	seenDevices := make(map[string]struct{}, len(in.Messages))
	for _, msg := range in.Messages {
		if id := strings.TrimSpace(msg.DeviceID); id != "" {
			if _, dup := seenDevices[id]; !dup {
				seenDevices[id] = struct{}{}
				deviceIDs = append(deviceIDs, id)
			}
		}
	}
	// 受范围约束的仓储会自动隐藏超出绑定用户设备范围的设备。
	devicesByID, err := loadDevicesByIDs(ctx, s.engine.Repo, tenantID, deviceIDs)
	if err != nil {
		s.fail(w, r, err, "读取设备信息失败")
		return
	}
	productIDs := make([]string, 0, len(devicesByID))
	seenProducts := make(map[string]struct{}, len(devicesByID))
	for _, dev := range devicesByID {
		if dev.ProductID == "" {
			continue
		}
		if _, dup := seenProducts[dev.ProductID]; !dup {
			seenProducts[dev.ProductID] = struct{}{}
			productIDs = append(productIDs, dev.ProductID)
		}
	}
	productsByID := map[string]model.Product{}
	if len(productIDs) > 0 {
		loaded, prodErr := s.engine.Repo.GetProductsByIDs(ctx, tenantID, productIDs)
		if prodErr != nil {
			s.fail(w, r, prodErr, "读取产品信息失败")
			return
		}
		productsByID = loaded
	}
	results := make([]openIngestResult, 0, len(in.Messages))
	accepted, rateLimited := 0, 0
	for index, message := range in.Messages {
		result := s.ingestOpenMessage(r, index, message, devicesByID, productsByID)
		if result.Status == "ACCEPTED" {
			accepted++
		} else if result.ErrorCode == "RATE_LIMITED" || result.ErrorCode == "BACKPRESSURE" {
			rateLimited++
		}
		results = append(results, result)
	}
	status := http.StatusAccepted
	switch {
	case accepted == len(results):
	case accepted > 0:
		status = http.StatusMultiStatus
	case rateLimited == len(results):
		w.Header().Set("Retry-After", "1")
		status = http.StatusTooManyRequests
	default:
		status = http.StatusUnprocessableEntity
	}
	write(w, status, map[string]any{"accepted": accepted, "rejected": len(results) - accepted, "results": results})
}

func (s *Server) openAlarmAction(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Action string `json:"action"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	key, _ := requestAPIKeyRecord(r.Context())
	c := claims(r)
	// 外部系统可执行确认、恢复或关闭告警；抑制操作仅限控制台决策。
	action := strings.ToUpper(strings.TrimSpace(in.Action))
	if action != "ACKED" && action != "RECOVERED" && action != "CLOSED" {
		problem(w, 422, "action must be ACKED, RECOVERED or CLOSED")
		return
	}
	v, err := s.engine.SetAlarmStatus(r.Context(), c.TenantID, r.PathValue("id"), action, c.Username+" (API "+key.Name+")")
	if err != nil {
		s.fail(w, r, err, "处置告警失败")
		return
	}
	s.audit(r, "openapi.alarm.action", "alarm", v.ID, map[string]any{"action": v.Status, "apiKeyId": key.ID})
	write(w, 200, v)
}

func (s *Server) openAlarmDisposition(w http.ResponseWriter, r *http.Request) {
	var in struct {
		model.AlarmDisposition
		DispatchID *string `json:"dispatchId"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	disp, msg := normalizeAlarmDisposition(in.AlarmDisposition)
	if msg != "" {
		problem(w, 422, msg)
		return
	}
	key, _ := r.Context().Value(apiKeyContextKey{}).(model.APIKey)
	a, err := s.engine.VerifyAlarm(r.Context(), claims(r).TenantID, r.PathValue("id"), disp, in.DispatchID, claims(r).Username)
	switch {
	case errors.Is(err, devicescope.ErrDenied):
		scopeDenied(w, r, "无权处置该设备的告警")
	case errors.Is(err, model.ErrNotFound):
		problem(w, 404, "告警不存在")
	case err != nil:
		problem(w, 422, err.Error())
	default:
		s.audit(r, "openapi.alarm.disposition", "alarm", a.ID, map[string]any{"result": disp.Result, "apiKeyId": key.ID})
		write(w, 200, a)
	}
}

type apiKeyInput struct {
	Name         string   `json:"name"`
	Username     string   `json:"username"`
	Capabilities []string `json:"capabilities"`
	Enabled      *bool    `json:"enabled,omitempty"`
	ExpiresAt    int64    `json:"expiresAt,omitempty"`
}

func (in *apiKeyInput) validate() error {
	in.Name = strings.TrimSpace(in.Name)
	if in.Name == "" || utf8.RuneCountInString(in.Name) > 64 {
		return errors.New("名称须为 1 至 64 个字符")
	}
	if len(in.Capabilities) == 0 {
		return errors.New("至少选择一项开放能力")
	}
	for _, capability := range in.Capabilities {
		if !slices.Contains(model.APICapabilities, capability) {
			return errors.New("存在无效的开放能力")
		}
	}
	slices.Sort(in.Capabilities)
	in.Capabilities = slices.Compact(in.Capabilities)
	if in.ExpiresAt < 0 || in.ExpiresAt > 0 && in.ExpiresAt <= time.Now().UnixMilli() {
		return errors.New("过期时间须晚于当前时间")
	}
	return nil
}

func (s *Server) listAPIKeys(w http.ResponseWriter, r *http.Request) {
	state, ok := s.accessState(w, r)
	if !ok {
		return
	}
	capabilities := make([]map[string]string, 0, len(model.APICapabilities))
	for _, id := range model.APICapabilities {
		capabilities = append(capabilities, map[string]string{"id": id, "name": apiCapabilityNames[id]})
	}
	items := make([]map[string]any, 0, len(state.APIKeys))
	for _, key := range state.APIKeys {
		items = append(items, map[string]any{"id": key.ID, "name": key.Name, "username": key.Username, "capabilities": key.Capabilities, "enabled": key.Enabled, "createdBy": key.CreatedBy, "createdAt": key.CreatedAt, "expiresAt": key.ExpiresAt})
	}
	write(w, 200, map[string]any{"items": items, "capabilities": capabilities, "tenantId": claims(r).TenantID})
}

// saveAccessState 提交方式与 commitAccess 相同，但由调用方自行输出响应。
func (s *Server) saveAccessState(w http.ResponseWriter, r *http.Request, state model.AccessState) bool {
	store, err := s.accessStore()
	if err != nil {
		problem(w, http.StatusServiceUnavailable, "当前存储不支持权限管理")
		return false
	}
	saved, err := store.SaveAccessState(r.Context(), claims(r).TenantID, state)
	if err != nil {
		s.fail(w, r, err, "保存用户权限失败")
		return false
	}
	if !saved {
		problem(w, 409, "配置已被其他操作更新，请刷新重试")
		return false
	}
	return true
}

func (s *Server) createAPIKey(w http.ResponseWriter, r *http.Request) {
	var in apiKeyInput
	if decode(w, r, &in) != nil {
		return
	}
	if err := in.validate(); err != nil {
		problem(w, 422, err.Error())
		return
	}
	state, ok := s.accessState(w, r)
	if !ok {
		return
	}
	userIndex := slices.IndexFunc(state.Users, func(u model.PlatformUser) bool { return u.Username == in.Username })
	if userIndex < 0 {
		problem(w, 422, "绑定用户不存在")
		return
	}
	targetUser := state.Users[userIndex]
	if !grantsWithinCaller(r, state, targetUser.Permissions, targetUser.RoleIDs) {
		problem(w, 403, "不能为高于自身权限的账户创建开放接口密钥")
		return
	}
	if len(state.APIKeys) >= maxAPIKeysPerTenant {
		problem(w, 422, "开放接口密钥数量已达上限")
		return
	}
	c := claims(r)
	secret := randomHex(24)
	key := model.APIKey{ID: "ak" + randomHex(8), Name: in.Name, Username: in.Username, Capabilities: in.Capabilities, SecretHash: apiKeySecretHash(secret), Enabled: in.Enabled == nil || *in.Enabled, CreatedBy: c.Username, CreatedAt: time.Now().UnixMilli(), ExpiresAt: in.ExpiresAt}
	state.APIKeys = append(state.APIKeys, key)
	if !s.saveAccessState(w, r, state) {
		return
	}
	s.audit(r, "openapi.key.create", "api-key", key.ID, map[string]any{"username": key.Username, "capabilities": key.Capabilities})
	key.SecretHash = ""
	// 明文密钥仅在此时返回一次，绝不落库保存。
	write(w, 201, map[string]any{"item": key, "apiKey": formatAPIKey(c.TenantID, key.ID, secret)})
}

func apiKeyTargetWithinCaller(r *http.Request, state model.AccessState, username string) bool {
	userIndex := slices.IndexFunc(state.Users, func(u model.PlatformUser) bool { return u.Username == username })
	if userIndex < 0 {
		// 仅内置管理员可清理已无绑定用户的孤立密钥。
		return !claims(r).ManagedUser
	}
	targetUser := state.Users[userIndex]
	return grantsWithinCaller(r, state, targetUser.Permissions, targetUser.RoleIDs)
}

func (s *Server) updateAPIKey(w http.ResponseWriter, r *http.Request) {
	var in apiKeyInput
	if decode(w, r, &in) != nil {
		return
	}
	if err := in.validate(); err != nil {
		problem(w, 422, err.Error())
		return
	}
	state, ok := s.accessState(w, r)
	if !ok {
		return
	}
	index := slices.IndexFunc(state.APIKeys, func(k model.APIKey) bool { return k.ID == r.PathValue("id") })
	if index < 0 {
		problem(w, 404, "开放接口密钥不存在")
		return
	}
	key := &state.APIKeys[index]
	if !apiKeyTargetWithinCaller(r, state, key.Username) {
		problem(w, 403, "不能修改高于自身权限账户的开放接口密钥")
		return
	}
	if in.Username != "" && in.Username != key.Username {
		problem(w, 422, "绑定用户创建后不能修改，请新建密钥")
		return
	}
	key.Name, key.Capabilities, key.ExpiresAt = in.Name, in.Capabilities, in.ExpiresAt
	if in.Enabled != nil {
		key.Enabled = *in.Enabled
	}
	updated := *key
	if !s.saveAccessState(w, r, state) {
		return
	}
	s.audit(r, "openapi.key.update", "api-key", updated.ID, map[string]any{"enabled": updated.Enabled, "capabilities": updated.Capabilities})
	updated.SecretHash = ""
	write(w, 200, map[string]any{"item": updated})
}

func (s *Server) deleteAPIKey(w http.ResponseWriter, r *http.Request) {
	state, ok := s.accessState(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	index := slices.IndexFunc(state.APIKeys, func(k model.APIKey) bool { return k.ID == id })
	if index < 0 {
		problem(w, 404, "开放接口密钥不存在")
		return
	}
	if !apiKeyTargetWithinCaller(r, state, state.APIKeys[index].Username) {
		problem(w, 403, "不能删除高于自身权限账户的开放接口密钥")
		return
	}
	state.APIKeys = slices.Delete(state.APIKeys, index, index+1)
	if !s.saveAccessState(w, r, state) {
		return
	}
	s.audit(r, "openapi.key.delete", "api-key", id, nil)
	write(w, 200, map[string]bool{"success": true})
}

func (s *Server) rotateAPIKey(w http.ResponseWriter, r *http.Request) {
	state, ok := s.accessState(w, r)
	if !ok {
		return
	}
	index := slices.IndexFunc(state.APIKeys, func(k model.APIKey) bool { return k.ID == r.PathValue("id") })
	if index < 0 {
		problem(w, 404, "开放接口密钥不存在")
		return
	}
	if !apiKeyTargetWithinCaller(r, state, state.APIKeys[index].Username) {
		problem(w, 403, "不能轮换高于自身权限账户的开放接口密钥")
		return
	}
	secret := randomHex(24)
	state.APIKeys[index].SecretHash = apiKeySecretHash(secret)
	key := state.APIKeys[index]
	if !s.saveAccessState(w, r, state) {
		return
	}
	s.audit(r, "openapi.key.rotate", "api-key", key.ID, nil)
	key.SecretHash = ""
	write(w, 200, map[string]any{"item": key, "apiKey": formatAPIKey(claims(r).TenantID, key.ID, secret)})
}
