package httpapi

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"iot-platform/internal/auth"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/model"
	"iot-platform/internal/ruleflow"
)

//go:embed nodered_locales/*/*.json
var nodeREDLocalesFS embed.FS

type nodeREDCommsHub struct {
	mu      sync.RWMutex
	clients map[string]map[*nodeREDClient]struct{}
	prefs   map[string]map[string]any
}

type nodeREDClient struct {
	tenant string
	conn   *websocket.Conn
	send   chan []byte
}

func newNodeREDCommsHub() *nodeREDCommsHub {
	return &nodeREDCommsHub{
		clients: map[string]map[*nodeREDClient]struct{}{},
		prefs:   map[string]map[string]any{},
	}
}

func (h *nodeREDCommsHub) add(c *nodeREDClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.clients[c.tenant] == nil {
		h.clients[c.tenant] = map[*nodeREDClient]struct{}{}
	}
	h.clients[c.tenant][c] = struct{}{}
}

func (h *nodeREDCommsHub) remove(c *nodeREDClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if set := h.clients[c.tenant]; set != nil {
		delete(set, c)
		if len(set) == 0 {
			delete(h.clients, c.tenant)
		}
	}
}

func (h *nodeREDCommsHub) broadcast(tenant string, packets []map[string]any) {
	if h == nil || tenant == "" || len(packets) == 0 {
		return
	}
	raw, err := json.Marshal(packets)
	if err != nil {
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for client := range h.clients[tenant] {
		select {
		case client.send <- raw:
		default:
		}
	}
}

// PublishNodeREDTrace 将流编排单步执行或试运行轨迹实时推送给当前租户打开的 Node-RED 编辑器（节点角标与调试侧边栏）。
func (s *Server) PublishNodeREDTrace(tenant string, tr ruleflow.Trace) {
	if s.nodeRED == nil || tenant == "" || tr.Node == "" {
		return
	}
	fill := "green"
	shape := "dot"
	text := fmt.Sprintf("→ %s · %dμs", firstNonBlank(tr.Port, "未命中"), tr.Micros)
	if tr.Error != "" {
		fill = "red"
		shape = "ring"
		text = tr.Error
	} else if tr.Port == "" || tr.Port == "false" || tr.Port == "unmatched" {
		fill = "grey"
		shape = "ring"
	} else if tr.Port == "LOOP_ABORTED" {
		fill = "yellow"
		shape = "ring"
		text = "循环熔断"
	}
	if len([]rune(text)) > 36 {
		runes := []rune(text)
		text = string(runes[:36]) + "…"
	}
	debugPayload := map[string]any{
		"id":       tr.Node,
		"z":        tr.Flow,
		"name":     tr.Node,
		"topic":    firstNonBlank(tr.Device, "dry-run"),
		"property": "output",
		"format":   "Object",
		"msg":      mustJSONString(map[string]any{"flowId": tr.Flow, "nodeId": tr.Node, "deviceId": tr.Device, "port": tr.Port, "micros": tr.Micros, "error": tr.Error, "input": tr.Input, "output": tr.Output, "at": tr.At}),
	}
	packets := []map[string]any{
		{
			"topic": "status/" + tr.Node,
			"data": map[string]any{
				"text":  text,
				"fill":  fill,
				"shape": shape,
			},
		},
		{
			"topic": "debug",
			"data":  debugPayload,
		},
	}
	s.nodeRED.broadcast(tenant, packets)
}

func mustJSONString(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return string(b)
}

var nodeREDIcons = []string{
	"alert.svg", "arrow-in.svg", "bridge.svg", "bridge-dash.svg", "db.svg",
	"debug.svg", "envelope.svg", "feed.svg", "file.svg", "file-in.svg",
	"file-out.svg", "function.svg", "hash.svg", "inject.svg", "join.svg",
	"leveldb.svg", "light.svg", "link-out.svg", "mouse.svg", "parser-csv.svg",
	"parser-html.svg", "parser-json.svg", "parser-xml.svg", "parser-yaml.svg",
	"range.svg", "rbe.svg", "serial.svg", "sort.svg", "split.svg", "status.svg",
	"subflow.svg", "swap.svg", "switch.svg", "template.svg", "timer.svg",
	"trigger.svg", "watch.svg", "white-globe.svg",
}

func (s *Server) nodeREDPublicMetadata(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/rule-flows/nodered")
	switch {
	case path == "/theme":
		write(w, http.StatusOK, map[string]any{
			"header": map[string]any{"title": "FirePulse 数据流编排 · ETL 与北向转发"},
		})
	case strings.HasPrefix(path, "/locales/"):
		ns := strings.Trim(strings.TrimPrefix(path, "/locales/"), "/")
		if ns == "" || strings.ContainsAny(ns, "/\\.") {
			write(w, http.StatusOK, map[string]any{})
			return
		}
		lng := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("lng")))
		langDir := "zh-CN"
		if strings.HasPrefix(lng, "en") {
			langDir = "en-US"
		}
		data, err := nodeREDLocalesFS.ReadFile("nodered_locales/" + langDir + "/" + ns + ".json")
		if err != nil {
			write(w, http.StatusOK, map[string]any{})
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	case path == "/icons":
		write(w, http.StatusOK, map[string]any{"node-red": nodeREDIcons})
	case strings.HasPrefix(path, "/icons/node-red/"):
		w.Header().Set("Content-Type", "image/svg+xml")
		w.Header().Set("Cache-Control", "public, max-age=86400")
		_, _ = w.Write([]byte(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 40 60" width="40" height="60"><path fill="#fff" d="M20 14l12 16-12 16-12-16z"/></svg>`))
	case path == "/plugins":
		if strings.Contains(r.Header.Get("Accept"), "text/html") {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			return
		}
		write(w, http.StatusOK, []any{})
	case path == "/plugins/messages" || path == "/nodes/messages":
		write(w, http.StatusOK, map[string]any{})
	case path == "/client-boot.js":
		w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte("if (typeof window !== 'undefined' && typeof window.registerFirePulseNodes === 'function') { window.registerFirePulseNodes(RED); }\n"))
	default:
		problem(w, http.StatusNotFound, "not found")
	}
}

func (s *Server) nodeREDSettings(w http.ResponseWriter, r *http.Request) {
	c := claims(r)
	if c.TenantID == "" || devicescope.Limited(r.Context()) {
		problem(w, http.StatusForbidden, "流编排需要完整租户设备范围")
		return
	}
	perms := "*"
	if c.ManagedUser && c.Role != "admin" {
		if granted, ok := r.Context().Value(permissionsKey{}).(map[string]bool); ok && !granted["POST /api/v1/rule-flows"] {
			perms = "read"
		}
	}
	write(w, http.StatusOK, map[string]any{
		"httpNodeRoot":   "/",
		"version":        "4.0.9",
		"context":        map[string]any{"default": "memory", "stores": []string{"memory"}},
		"codeEditor":     map[string]any{"lib": "ace", "options": map[string]any{}},
		"flowFilePretty": true,
		"diagnostics":    map[string]any{"enabled": false, "ui": false},
		"runtimeState":   map[string]any{"enabled": true, "ui": false},
		"user": map[string]any{
			"username":    c.Username,
			"permissions": perms,
			"anonymous":   false,
		},
		"editorTheme": map[string]any{
			"languages": []string{"zh-CN", "en-US"},
			"page": map[string]any{
				"title": "FirePulse 数据流编排 · Node-RED",
			},
			"header": map[string]any{
				"title": "FirePulse 设备数据清洗、转换与流转编排",
			},
			"deployButton": map[string]any{
				"type":  "simple",
				"label": "部署生效",
			},
			"palette": map[string]any{
				"editable": false,
			},
			"projects": map[string]any{
				"enabled": false,
			},
			"tours":    false,
			"userMenu": false,
		},
	})
}

func (s *Server) nodeREDUserSettings(w http.ResponseWriter, r *http.Request) {
	c := claims(r)
	key := c.TenantID + ":" + c.Username
	if r.Method == http.MethodPost {
		var body map[string]any
		if decode(w, r, &body) != nil {
			return
		}
		if s.nodeRED != nil {
			s.nodeRED.mu.Lock()
			s.nodeRED.prefs[key] = body
			s.nodeRED.mu.Unlock()
		}
		write(w, http.StatusOK, map[string]any{})
		return
	}
	defaults := map[string]any{
		"editor-language":  "zh-CN",
		"view-show-grid":   true,
		"view-snap-grid":   true,
		"view-grid-size":   "20",
		"view-node-status": true,
		"view-show-tips":   false,
	}
	if s.nodeRED != nil {
		s.nodeRED.mu.RLock()
		if saved, ok := s.nodeRED.prefs[key]; ok && len(saved) > 0 {
			defaults = saved
		}
		s.nodeRED.mu.RUnlock()
	}
	write(w, http.StatusOK, defaults)
}

func (s *Server) nodeREDNodes(w http.ResponseWriter, r *http.Request) {
	c := claims(r)
	if c.TenantID == "" || devicescope.Limited(r.Context()) {
		problem(w, http.StatusForbidden, "流编排需要完整租户设备范围")
		return
	}
	types := []string{
		"trigger.telemetry",
		"trigger.device_state",
		"trigger.cron",
		"flow.clean",
		"flow.dedup",
		"flow.transform",
		"logic.filter",
		"logic.switch",
		"logic.window",
		"output.kafka",
		"output.mqtt",
		"output.http",
	}
	if strings.Contains(r.Header.Get("Accept"), "text/html") {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte("<!-- --- [red-module:firepulse/iot] --- -->\n<script src=\"client-boot.js\"></script>\n"))
		return
	}
	write(w, http.StatusOK, []map[string]any{
		{
			"id":      "firepulse/iot",
			"name":    "iot",
			"types":   types,
			"enabled": true,
			"local":   false,
			"module":  "firepulse",
			"version": "1.0.0",
		},
	})
}

func (s *Server) nodeREDFlows(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	c := claims(r)
	t := c.TenantID
	if t == "" || devicescope.Limited(ctx) {
		problem(w, http.StatusForbidden, "流编排需要完整租户设备范围")
		return
	}
	svc := s.Flows
	if svc == nil || svc.DB == nil {
		problem(w, http.StatusServiceUnavailable, "流编排存储未就绪")
		return
	}
	if r.Method == http.MethodGet {
		flows, err := svc.List(ctx, t)
		if err != nil {
			s.fail(w, r, err, "")
			return
		}
		rev, items := ruleflow.ToNodeRED(flows)
		write(w, http.StatusOK, map[string]any{"rev": rev, "flows": items})
		return
	}

	// POST /api/v1/rule-flows/nodered/flows (Node-RED 部署保存)
	if strings.EqualFold(r.Header.Get("Node-RED-Deployment-Type"), "reload") {
		if err := svc.Reload(ctx); err != nil {
			s.fail(w, r, err, "")
			return
		}
		flows, err := svc.List(ctx, t)
		if err != nil {
			s.fail(w, r, err, "")
			return
		}
		rev, _ := ruleflow.ToNodeRED(flows)
		write(w, http.StatusOK, map[string]any{"rev": rev})
		return
	}

	var in struct {
		Rev   string           `json:"rev"`
		Flows []map[string]any `json:"flows"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	existing, err := svc.List(ctx, t)
	if err != nil {
		s.fail(w, r, err, "")
		return
	}
	currentRev := ruleflow.NodeREDRevision(existing)
	if in.Rev != "" && in.Rev != currentRev {
		write(w, http.StatusConflict, map[string]any{"code": "version_mismatch", "message": "流程已被其他会话更新，请合并或刷新后重新部署"})
		return
	}

	toSave, toDelete, err := ruleflow.FromNodeRED(t, in.Flows, existing)
	if err != nil {
		write(w, http.StatusBadRequest, map[string]any{"code": "invalid_flow", "message": err.Error()})
		return
	}

	// 先对所有工作区做完整编译与权限预检，避免部分成功。
	for _, f := range toSave {
		if err := s.validateFlowNodes(ctx, c, t, f, false); err != nil {
			write(w, http.StatusBadRequest, map[string]any{"code": "invalid_flow", "message": fmt.Sprintf("流「%s」校验未通过：%s", f.Name, err.Error())})
			return
		}
		if _, err := svc.Compile(f); err != nil {
			write(w, http.StatusBadRequest, map[string]any{"code": "invalid_flow", "message": fmt.Sprintf("流「%s」编译未通过：%s", f.Name, err.Error())})
			return
		}
	}

	for _, del := range toDelete {
		if err := svc.Delete(ctx, t, del.ID, del.Revision); err != nil {
			s.fail(w, r, err, "")
			return
		}
		s.audit(r, "flow.delete", "rule_flow", del.ID, map[string]any{"via": "nodered"})
	}
	for _, f := range toSave {
		saved, err := svc.Save(ctx, f)
		if err != nil {
			s.fail(w, r, err, "")
			return
		}
		s.audit(r, "flow.save", "rule_flow", saved.ID, map[string]any{"revision": saved.Revision, "status": saved.Status, "via": "nodered"})
	}

	updated, err := svc.List(ctx, t)
	if err != nil {
		s.fail(w, r, err, "")
		return
	}
	newRev := ruleflow.NodeREDRevision(updated)
	if s.nodeRED != nil {
		s.nodeRED.broadcast(t, []map[string]any{
			{"topic": "notification/runtime-deploy", "data": map[string]any{"revision": newRev}},
		})
	}
	write(w, http.StatusOK, map[string]any{"rev": newRev})
}

func (s *Server) nodeREDFlowsState(w http.ResponseWriter, r *http.Request) {
	write(w, http.StatusOK, map[string]any{"state": "start"})
}

func (s *Server) nodeREDTemplates(w http.ResponseWriter, r *http.Request) {
	c := claims(r)
	if c.TenantID == "" || devicescope.Limited(r.Context()) {
		problem(w, http.StatusForbidden, "流编排需要完整租户设备范围")
		return
	}
	templates := ruleflow.BuiltinSceneTemplates()
	out := make([]map[string]any, 0, len(templates))
	for _, tpl := range templates {
		f := tpl.Flow
		f.ID = "tpl_" + tpl.ID
		_, nodes := ruleflow.ToNodeRED([]ruleflow.Flow{f})
		out = append(out, map[string]any{
			"id":          tpl.ID,
			"title":       tpl.Title,
			"category":    tpl.Category,
			"description": tpl.Description,
			"flow":        tpl.Flow,
			"nodes":       nodes,
		})
	}
	write(w, http.StatusOK, map[string]any{"items": out})
}

func (s *Server) nodeREDInject(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	c := claims(r)
	t := c.TenantID
	if t == "" || devicescope.Limited(ctx) {
		problem(w, http.StatusForbidden, "流编排需要完整租户设备范围")
		return
	}
	svc := s.Flows
	if svc == nil || svc.DB == nil {
		problem(w, http.StatusServiceUnavailable, "流编排存储未就绪")
		return
	}
	nodeID := ruleflow.SanitizeNodeREDID(r.PathValue("id"))
	var in struct {
		Flows    []map[string]any      `json:"flows"`
		FlowID   string                `json:"flowId"`
		DeviceID string                `json:"deviceId"`
		Event    string                `json:"event"`
		Message  model.StandardMessage `json:"message"`
	}
	if r.ContentLength > 0 {
		if decode(w, r, &in) != nil {
			return
		}
	}

	var candidateFlows []ruleflow.Flow
	if len(in.Flows) > 0 {
		existing, _ := svc.List(ctx, t)
		parsed, _, err := ruleflow.FromNodeRED(t, in.Flows, existing)
		if err != nil {
			problem(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		candidateFlows = parsed
	} else {
		existing, err := svc.List(ctx, t)
		if err != nil {
			s.fail(w, r, err, "")
			return
		}
		candidateFlows = existing
	}

	var targetFlow *ruleflow.Flow
	var triggerNode *ruleflow.Node
	wantFlowID := ruleflow.SanitizeNodeREDID(in.FlowID)
	for i := range candidateFlows {
		f := &candidateFlows[i]
		if wantFlowID != "" && f.ID != wantFlowID {
			continue
		}
		for j := range f.Nodes {
			if f.Nodes[j].ID == nodeID {
				targetFlow = f
				triggerNode = &f.Nodes[j]
				break
			}
		}
		if targetFlow != nil {
			break
		}
	}
	if targetFlow == nil || triggerNode == nil {
		problem(w, http.StatusNotFound, "未找到触发节点，请先在画布中配置有效流程")
		return
	}

	plan, err := svc.Compile(*targetFlow)
	if err != nil {
		problem(w, http.StatusUnprocessableEntity, err.Error())
		return
	}

	msg := in.Message
	msg.TenantID = t
	if in.DeviceID != "" {
		msg.DeviceID = in.DeviceID
	}
	if msg.DeviceID == "" && len(triggerNode.Config.Devices) > 0 {
		msg.DeviceID = triggerNode.Config.Devices[0]
	}
	if msg.DeviceID != "" && s.engine != nil && s.engine.Repo != nil {
		if d, err := s.engine.Repo.GetManagedDevice(ctx, t, msg.DeviceID); err == nil {
			msg.ProductID = d.ProductID
			if len(msg.Properties) == 0 {
				if latest, err := s.engine.Repo.GetLatestMessage(ctx, t, d.ID); err == nil && len(latest.Properties) > 0 {
					msg.Properties = latest.Properties
				}
			}
		}
	}
	if msg.ProductID == "" {
		msg.ProductID = triggerNode.Config.Product
	}
	if msg.Timestamp == 0 {
		msg.Timestamp = time.Now().UnixMilli()
	}
	if msg.MessageType == "" {
		msg.MessageType = model.PropertyReport
	}
	if len(msg.Properties) == 0 {
		msg.Properties = defaultDryRunProperties(*triggerNode)
	}

	event := in.Event
	if event == "" {
		event = triggerNode.Config.Event
		if event == "UNACKED_TIMEOUT" {
			event = "ACTIVE"
		}
	}
	frame := svc.Frame(ctx, msg, triggerNode.Type, event)
	if frame.Category == "" && triggerNode.Config.Category != "" {
		frame.Category = triggerNode.Config.Category
		frame.Message.Properties["deviceCategory"] = frame.Category
	}
	if frame.Name == "" {
		frame.Name = firstNonBlank(msg.DeviceID, "模拟测试设备")
	}

	traces, err := svc.DryRun(ctx, plan, frame)
	if err != nil {
		s.fail(w, r, err, "")
		return
	}
	for _, tr := range traces {
		s.PublishNodeREDTrace(t, tr)
	}
	write(w, http.StatusOK, map[string]any{"traces": traces, "flowId": targetFlow.ID})
}

func defaultDryRunProperties(trigger ruleflow.Node) map[string]any {
	switch trigger.Type {
	case "trigger.device_state":
		ev := firstNonBlank(trigger.Config.Event, "OFFLINE")
		return map[string]any{"businessStatus": ev, "connectionStatus": ev}
	case "trigger.alarm_event":
		ev := firstNonBlank(trigger.Config.Event, "ACTIVE")
		if ev == "UNACKED_TIMEOUT" {
			ev = "ACTIVE"
		}
		return map[string]any{"alarmStatus": ev, "alarmType": "FIRE", "alarmLevel": "CRITICAL"}
	default:
		return map[string]any{
			"temperature":      28.6,
			"smoke_density":    0.12,
			"pressure":         420.0,
			"battery":          92.0,
			"residual_current": 125.0,
			"raw_hex":          "AA550102",
		}
	}
}

func (s *Server) validateFlowNodes(ctx context.Context, c auth.Claims, tenant string, f ruleflow.Flow, isAIDraft bool) error {
	canCmd := !c.ManagedUser || slices.Contains(c.Permissions, "POST /api/v2/device-access-profiles/:id/devices/:deviceId/commands")
	if c.ManagedUser {
		if granted, ok := ctx.Value(permissionsKey{}).(map[string]bool); ok {
			canCmd = granted["POST /api/v2/device-access-profiles/:id/devices/:deviceId/commands"]
		}
	}
	for _, n := range f.Nodes {
		if n.Type == "action.device_cmd" {
			if isAIDraft || !canCmd {
				return fmt.Errorf("缺少设备控制授权")
			}
			if n.Config.Device != "@trigger" {
				if _, err := s.engine.Repo.GetManagedDevice(ctx, tenant, n.Config.Device); err != nil {
					return fmt.Errorf("目标设备 %q 不存在或无权限访问", n.Config.Device)
				}
			}
		}
		if (n.Type == "action.northbound" || n.Type == "output.http") && isAIDraft {
			return fmt.Errorf("AI 草稿禁止自动配置外部 HTTP 请求")
		}
		if (n.Type == "output.kafka" || n.Type == "output.mqtt") && isAIDraft && strings.TrimSpace(n.Config.Brokers) != "" {
			return fmt.Errorf("AI 草稿禁止自动填写外部自定义 Broker 地址")
		}
		if n.Type == "action.camera" && !s.plugins.Enabled("cameras") {
			return fmt.Errorf("视频模块未启用")
		}
	}
	return nil
}

func (s *Server) verifyNodeREDToken(ctx context.Context, rawToken string) (auth.Claims, bool) {
	claimsValue, err := s.auth.Parse(strings.TrimSpace(rawToken))
	if err != nil || claimsValue.TenantID == "" {
		return auth.Claims{}, false
	}
	if claimsValue.TokenUse != "" && claimsValue.TokenUse != "user" {
		return auth.Claims{}, false
	}
	if claimsValue.TokenUse == "" && s.cfg.AdminUser != "" && claimsValue.Username == s.cfg.AdminUser && claimsValue.SessionVersion != s.adminSessionVersion() {
		return auth.Claims{}, false
	}
	if claimsValue.TokenUse == "user" {
		user, permissions, access, err := s.managedIdentity(ctx, claimsValue)
		if err != nil || !permissions["menu:dataFlows"] {
			return auth.Claims{}, false
		}
		scope := access.scopeFor(user, permissions, claimsValue.TenantID)
		if !scope.All {
			return auth.Claims{}, false
		}
		return claimsValue, true
	}
	if claimsValue.Role != "admin" && claimsValue.Role != "operator" && claimsValue.Role != "viewer" {
		return auth.Claims{}, false
	}
	return claimsValue, true
}

func (s *Server) nodeREDCommsWS(w http.ResponseWriter, r *http.Request) {
	if !websocket.IsWebSocketUpgrade(r) {
		write(w, http.StatusOK, map[string]any{"status": "ws_required"})
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	upgrader := websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 16384,
		CheckOrigin:     s.wsOriginAllowed,
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(16384)

	// 若 URL 查询串未带 token，则按 Node-RED RED.comms 规范读取首帧 {"auth":"<jwt>"} 完成认证。
	var verified auth.Claims
	var ok bool
	if qToken := r.URL.Query().Get("access_token"); qToken != "" {
		verified, ok = s.verifyNodeREDToken(r.Context(), qToken)
	}
	if !ok {
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var authFrame struct {
			Auth string `json:"auth"`
		}
		if json.Unmarshal(data, &authFrame) != nil || authFrame.Auth == "" {
			_ = conn.WriteJSON(map[string]string{"auth": "fail"})
			return
		}
		verified, ok = s.verifyNodeREDToken(r.Context(), authFrame.Auth)
		if !ok {
			_ = conn.WriteJSON(map[string]string{"auth": "fail"})
			return
		}
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := conn.WriteJSON(map[string]string{"auth": "ok"}); err != nil {
			return
		}
	}
	_ = conn.SetReadDeadline(time.Time{})

	client := &nodeREDClient{
		tenant: verified.TenantID,
		conn:   conn,
		send:   make(chan []byte, 64),
	}
	if s.nodeRED != nil {
		s.nodeRED.add(client)
		defer s.nodeRED.remove(client)
	}

	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-r.Context().Done():
				return
			case msg := <-client.send:
				_ = conn.SetWriteDeadline(time.Now().Add(8 * time.Second))
				if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
					_ = conn.Close()
					return
				}
			case now := <-ticker.C:
				hb, _ := json.Marshal([]map[string]any{{"topic": "hb", "data": now.UnixMilli()}})
				_ = conn.SetWriteDeadline(time.Now().Add(8 * time.Second))
				if err := conn.WriteMessage(websocket.TextMessage, hb); err != nil {
					_ = conn.Close()
					return
				}
			}
		}
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			close(done)
			return
		}
		var frame struct {
			Auth string `json:"auth"`
		}
		if json.Unmarshal(data, &frame) == nil && frame.Auth != "" {
			if _, reauthOK := s.verifyNodeREDToken(r.Context(), frame.Auth); reauthOK {
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_ = conn.WriteJSON(map[string]string{"auth": "ok"})
			} else {
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_ = conn.WriteJSON(map[string]string{"auth": "fail"})
				close(done)
				return
			}
		}
	}
}
