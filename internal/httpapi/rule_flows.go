package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"iot-platform/internal/auth"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/model"
	"iot-platform/internal/ruleflow"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	flowEditPermission    = "POST /api/v1/rule-flows"
	flowCommandPermission = "POST /api/v2/device-access-profiles/:id/devices/:deviceId/commands"
)

// 托管账户的有效权限由中间件按本次请求计算。
func flowWriteAllowed(ctx context.Context, c auth.Claims, permission string) bool {
	if granted, ok := ctx.Value(permissionsKey{}).(map[string]bool); ok {
		return granted[permission]
	}
	return c.TokenUse == "" && !c.ManagedUser && (c.Role == "admin" || c.Role == "operator")
}

// 只读用户可以查看拓扑，但不能读取转发凭据和可能带有令牌的请求地址。
func visibleFlows(ctx context.Context, svc *ruleflow.Service, c auth.Claims) ([]ruleflow.Flow, error) {
	flows, err := svc.List(ctx, c.TenantID)
	if err != nil || flowWriteAllowed(ctx, c, flowEditPermission) {
		return flows, err
	}
	for _, f := range flows {
		for i := range f.Nodes {
			cfg := &f.Nodes[i].Config
			cfg.Password, cfg.Username, cfg.URL, cfg.Brokers = "", "", "", ""
			cfg.Headers = nil
		}
	}
	return flows, nil
}

func requireFlowScope(w http.ResponseWriter, r *http.Request) bool {
	if claims(r).TenantID == "" || devicescope.Limited(r.Context()) {
		problem(w, http.StatusForbidden, "流编排需要完整租户设备范围")
		return false
	}
	return true
}

func (s *Server) flowService(w http.ResponseWriter, r *http.Request) *ruleflow.Service {
	if !requireFlowScope(w, r) {
		return nil
	}
	if s.Flows == nil || s.Flows.DB == nil {
		problem(w, http.StatusServiceUnavailable, "流编排存储未就绪")
		return nil
	}
	return s.Flows
}

func (s *Server) flowRequest(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	c := claims(r)
	t := c.TenantID
	svc := s.flowService(w, r)
	if svc == nil {
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/rule-flows")
	if r.Method == "GET" {
		if path == "/traces" {
			rows, e := svc.Traces(ctx, t, r.URL.Query().Get("id"))
			if e != nil {
				s.fail(w, r, e, "")
				return
			}
			write(w, 200, rows)
			return
		}
		flows, e := visibleFlows(ctx, svc, c)
		if e != nil {
			s.fail(w, r, e, "")
			return
		}
		write(w, 200, flows)
		return
	}
	if r.Method == "DELETE" {
		id := r.PathValue("id")
		rev, _ := strconv.Atoi(r.URL.Query().Get("revision"))
		if e := svc.Delete(ctx, t, id, rev); e != nil {
			s.fail(w, r, e, "")
			return
		}
		s.audit(r, "flow.delete", "rule_flow", id, nil)
		write(w, 200, map[string]bool{"deleted": true})
		return
	}
	var f ruleflow.Flow
	switch path {
	case "/dry-run":
		var in struct {
			Flow    ruleflow.Flow         `json:"flow"`
			Message model.StandardMessage `json:"message"`
			Source  string                `json:"source"`
			Event   string                `json:"event"`
		}
		if decode(w, r, &in) != nil {
			return
		}
		in.Flow.Tenant = t
		in.Message.TenantID = t
		if in.Message.DeviceID != "" {
			d, e := s.engine.Repo.GetManagedDevice(ctx, t, in.Message.DeviceID)
			if e != nil {
				s.fail(w, r, e, "")
				return
			}
			in.Message.ProductID = d.ProductID
		}
		p, e := svc.Compile(in.Flow)
		if e != nil {
			problem(w, 422, e.Error())
			return
		}
		if in.Source == "" {
			in.Source = "trigger.telemetry"
		}
		traces, e := svc.DryRun(ctx, p, svc.Frame(ctx, in.Message, in.Source, in.Event))
		if e != nil {
			s.fail(w, r, e, "")
			return
		}
		write(w, 200, traces)
		return
	case "/ai-draft":
		var in struct {
			Text string `json:"text"`
		}
		if decode(w, r, &in) != nil {
			return
		}
		if len([]rune(in.Text)) < 6 || len([]rune(in.Text)) > 500 {
			problem(w, 422, "请输入 6–500 字需求")
			return
		}
		extendWriteDeadline(w, r, s.ai.BusinessRunBudget()+30*time.Second)
		raw, e := s.ai.DraftFlow(aiRunContext(ctx, c), t, in.Text)
		if e != nil {
			s.fail(w, r, e, "")
			return
		}
		a, b := strings.Index(raw, "{"), strings.LastIndex(raw, "}")
		if a < 0 || b <= a || json.Unmarshal([]byte(raw[a:b+1]), &f) != nil {
			problem(w, 422, "模型未生成有效流")
			return
		}
		f.ID = ""
		f.Origin = "AI_DRAFT"
		f.Status = "DISABLED"
		p, e := svc.Compile(f)
		if e != nil {
			problem(w, 422, e.Error())
			return
		}
		layers := map[string]int{}
		counts := map[int]int{}
		for _, id := range p.Order {
			for _, edge := range p.Next[id] {
				layers[edge.Target] = max(layers[edge.Target], layers[id]+1)
			}
		}
		for i, n := range f.Nodes {
			l := layers[n.ID]
			// Node-RED 以 (x, y) 作为节点中心点坐标；首列预留 200px 避免长中文标题与左侧试运行方钮超出画布左边界。
			f.Nodes[i].Position = map[string]float64{"x": float64(200 + l*270), "y": float64(150 + counts[l]*110)}
			counts[l]++
		}
	case "/status":
		var in struct {
			ID       string `json:"id"`
			Revision int    `json:"revision"`
			Enabled  bool   `json:"enabled"`
		}
		if decode(w, r, &in) != nil {
			return
		}
		flows, e := svc.List(ctx, t)
		if e != nil {
			s.fail(w, r, e, "")
			return
		}
		for _, v := range flows {
			if v.ID == in.ID && v.Revision == in.Revision {
				f = v
				break
			}
		}
		if f.ID == "" {
			problem(w, 409, "版本已更新，请刷新")
			return
		}
		f.Status = "DISABLED"
		if in.Enabled {
			f.Status = "ENABLED"
		}
	default:
		if decode(w, r, &f) != nil {
			return
		}
		if r.URL.Query().Get("keepStatus") != "true" || f.Status != "ENABLED" {
			f.Status = "DISABLED"
		}
		f.Origin = "MANUAL"
	}
	f.Tenant = t
	// 停用仅更新已保存的版本，即使关联设备已移除或视频插件已关闭也必须允许停止。
	disabling := path == "/status" && f.Status == "DISABLED"
	for _, n := range f.Nodes {
		if disabling {
			break
		}
		if n.Type == "action.device_cmd" {
			if path == "/ai-draft" || !flowWriteAllowed(ctx, c, flowCommandPermission) {
				problem(w, 403, "缺少设备控制授权")
				return
			}
			if n.Config.Device != "@trigger" {
				if _, e := s.engine.Repo.GetManagedDevice(ctx, t, n.Config.Device); e != nil {
					s.fail(w, r, e, "")
					return
				}
			}
		}
		if (n.Type == "action.northbound" || n.Type == "output.http") && path == "/ai-draft" {
			problem(w, 403, "AI 草稿禁止自动配置外部 HTTP 请求")
			return
		}
		if (n.Type == "output.kafka" || n.Type == "output.mqtt") && path == "/ai-draft" && strings.TrimSpace(n.Config.Brokers) != "" {
			problem(w, 403, "AI 草稿禁止自动填写外部自定义 Broker 地址")
			return
		}
		if n.Type == "action.camera" && !s.plugins.Enabled("cameras") {
			problem(w, 422, "视频模块未启用")
			return
		}
	}
	if path != "/ai-draft" {
		if _, e := svc.Compile(f); e != nil {
			problem(w, 422, e.Error())
			return
		}
	}
	saved, e := svc.Save(ctx, f)
	if e != nil {
		s.fail(w, r, e, "")
		return
	}
	s.audit(r, "flow.save", "rule_flow", saved.ID, map[string]any{"revision": saved.Revision, "status": saved.Status})
	write(w, 200, saved)
}

func (s *Server) SendFlowOutput(ctx context.Context, c ruleflow.Config, f ruleflow.Frame) error {
	if f.AlarmID == "" {
		return errors.New("北向联动缺少告警")
	}
	a, e := s.engine.Repo.GetAlarm(ctx, f.Message.TenantID, f.AlarmID)
	if e != nil {
		return e
	}
	switch c.Mode {
	case "AI_DIAGNOSIS":
		if s.ai != nil && s.plugins.Enabled("ai-diagnosis") {
			return s.runGuardedAutoDiagnosis(ctx, a)
		}
	case "NOTIFY":
		if s.notifications != nil {
			payload, err := json.Marshal(a)
			if err != nil {
				return err
			}
			if a.Status == "RECOVERED" {
				return s.notifications.HandleRecovered(ctx, payload)
			}
			return s.notifications.HandleReported(ctx, payload)
		}
	}
	return errors.New("联动通道未启用")
}
