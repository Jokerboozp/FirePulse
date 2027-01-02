package ruleflow

import (
	"fmt"
	"github.com/robfig/cron/v3"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"iot-platform/internal/netguard"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
)

type Flow struct {
	ID          string           `json:"id"`
	Tenant      string           `json:"tenantId"`
	Name        string           `json:"name"`
	Description string           `json:"description,omitempty"`
	Status      string           `json:"status"`
	Origin      string           `json:"origin"`
	Revision    int              `json:"revision"`
	Nodes       []Node           `json:"nodes"`
	Edges       []Edge           `json:"edges"`
	Extras      []map[string]any `json:"extras,omitempty"`
}
type Node struct {
	ID       string             `json:"id"`
	Type     string             `json:"type"`
	Name     string             `json:"name,omitempty"`
	Info     string             `json:"info,omitempty"`
	Group    string             `json:"group,omitempty"`
	Disabled bool               `json:"disabled,omitempty"`
	Position map[string]float64 `json:"position"`
	Config   Config             `json:"config"`
}
type FieldRange struct {
	Field string   `json:"field"`
	Min   *float64 `json:"min,omitempty"`
	Max   *float64 `json:"max,omitempty"`
}

type FieldCompute struct {
	Target string  `json:"target"`
	Source string  `json:"source"`
	Scale  float64 `json:"scale"`
	Offset float64 `json:"offset,omitempty"`
	Round  *int    `json:"round,omitempty"`
}

type Config struct {
	AlarmNode   string            `json:"alarmNodeId,omitempty"`
	ActiveStart string            `json:"activeStart,omitempty"`
	ActiveEnd   string            `json:"activeEnd,omitempty"`
	Property    string            `json:"property,omitempty"`
	Delta       float64           `json:"delta,omitempty"`
	Deadband    float64           `json:"deadband,omitempty"`
	MaxSilence  int64             `json:"maxSilenceSeconds,omitempty"`
	Timeout     int64             `json:"timeoutMinutes,omitempty"`
	Product     string            `json:"productId,omitempty"`
	Category    string            `json:"deviceCategory,omitempty"`
	Devices     []string          `json:"deviceIds,omitempty"`
	Unit        string            `json:"unitId,omitempty"`
	Building    string            `json:"buildingId,omitempty"`
	Floor       string            `json:"floorId,omitempty"`
	Event       string            `json:"event,omitempty"`
	Cron        string            `json:"cron,omitempty"`
	Expression  string            `json:"expression,omitempty"`
	Cases       []string          `json:"cases,omitempty"`
	Condition   string            `json:"condition,omitempty"`
	Scope       string            `json:"scope,omitempty"`
	Within      int64             `json:"withinSeconds,omitempty"`
	Minimum     int               `json:"minMatchedDevices,omitempty"`
	Exclude     bool              `json:"excludeTriggerDevice,omitempty"`
	Duration    int64             `json:"durationSeconds,omitempty"`
	Cooldown    int64             `json:"cooldownSeconds,omitempty"`
	Count       int               `json:"count,omitempty"`
	Recheck     bool              `json:"recheck,omitempty"`
	KeepFields  []string          `json:"keepFields,omitempty"`
	DropFields  []string          `json:"dropFields,omitempty"`
	DropNulls   bool              `json:"dropNulls,omitempty"`
	Defaults    map[string]any    `json:"defaults,omitempty"`
	Ranges      []FieldRange      `json:"ranges,omitempty"`
	RangePolicy string            `json:"rangePolicy,omitempty"`
	Rename      map[string]string `json:"rename,omitempty"`
	Computes    []FieldCompute    `json:"computes,omitempty"`
	Fields      map[string]string `json:"fields,omitempty"`
	Replace     bool              `json:"replace,omitempty"`
	Level       string            `json:"level,omitempty"`
	AlarmType   string            `json:"alarmType,omitempty"`
	Title       string            `json:"titleTemplate,omitempty"`
	Mode        string            `json:"mode,omitempty"`
	Device      string            `json:"deviceId,omitempty"`
	Command     string            `json:"command,omitempty"`
	Data        map[string]any    `json:"data,omitempty"`
	Topic       string            `json:"topic,omitempty"`
	KeyTemplate string            `json:"keyTemplate,omitempty"`
	Brokers     string            `json:"brokers,omitempty"`
	QoS         int               `json:"qos,omitempty"`
	Retained    bool              `json:"retained,omitempty"`
	Username    string            `json:"username,omitempty"`
	Password    string            `json:"password,omitempty"`
	Method      string            `json:"method,omitempty"`
	URL         string            `json:"url,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
	Envelope    bool              `json:"envelope,omitempty"`
}
type Edge struct {
	ID     string `json:"id"`
	Source string `json:"source"`
	Port   string `json:"sourcePort"`
	Target string `json:"target"`
}
type Plan struct {
	Spatial bool
	Flow
	Order    []string
	ByID     map[string]Node
	Next     map[string][]Edge
	Async    map[string]bool
	Triggers map[string][]string
}

var ident = regexp.MustCompile("^[a-zA-Z0-9_-]{1,80}$")
var tokens = regexp.MustCompile(`"([^"\\]|\\.)*"|'([^'\\]|\\.)*'|[a-zA-Z_][a-zA-Z0-9_]*`)

func expression(s string) string {
	if strings.Contains(s, "Properties[") {
		return s
	}
	return tokens.ReplaceAllStringFunc(s, func(t string) string {
		switch t {
		case "Properties", "Tags", "Event", "true", "false", "Contains", "Exists":
			return t
		}
		if t[0] == '"' || t[0] == 39 {
			return t
		}
		return "Properties[\"" + t + "\"]"
	})
}

// OutputPorts 返回指定节点类型与配置下的有序输出端口列表（与 Node-RED wires 索引一一对应）。
func OutputPorts(nodeType string, c Config) []string {
	switch nodeType {
	case "flow.clean":
		return []string{"clean", "dirty"}
	case "logic.filter":
		return []string{"true", "false"}
	case "logic.switch":
		ports := make([]string, 0, len(c.Cases)+1)
		for i := range c.Cases {
			ports = append(ports, fmt.Sprintf("case_%d", i+1))
		}
		return append(ports, "default")
	case "logic.window":
		return []string{"pass"}
	case "logic.spatial_check":
		return []string{"matched", "unmatched"}
	case "output.kafka", "output.mqtt", "output.http", "action.device_cmd", "action.northbound":
		return []string{"success", "fail"}
	default:
		return []string{"out"}
	}
}
func (s *Service) Compile(f Flow) (*Plan, error) {
	if s.MaxNodes > 0 && len(f.Nodes) > s.MaxNodes {
		return nil, fmt.Errorf("节点数不能超过 %d", s.MaxNodes)
	}
	return compileWithOptions(f, s.DevMode)
}
func Compile(f Flow) (*Plan, error) {
	return compileWithOptions(f, false)
}
func compileWithOptions(f Flow, devMode bool) (*Plan, error) {
	if strings.TrimSpace(f.Name) == "" || len(f.Name) > 256 || len(f.Nodes) == 0 || len(f.Nodes) > 32 || len(f.Edges) > 64 {
		return nil, fmt.Errorf("请填写名称，节点数应在 1–32 之间，连线不超过 64 条")
	}
	p := &Plan{Flow: f, ByID: map[string]Node{}, Next: map[string][]Edge{}, Async: map[string]bool{}, Triggers: map[string][]string{}}
	ports := map[string]map[string]bool{}
	degree := map[string]int{}
	depth := map[string]int{}
	for _, n := range f.Nodes {
		if !ident.MatchString(n.ID) || ports[n.ID] != nil {
			return nil, fmt.Errorf("节点编号无效或重复")
		}
		c := n.Config
		out := map[string]bool{"out": true}
		var exprs []string
		switch n.Type {
		case "trigger.telemetry", "trigger.device_state", "flow.transform", "action.alarm":
		case "flow.clean":
			out = map[string]bool{"clean": true, "dirty": true}
			if c.RangePolicy != "" && c.RangePolicy != "DROP_MSG" && c.RangePolicy != "DROP_FIELD" && c.RangePolicy != "CLAMP" {
				return nil, fmt.Errorf("无效的越界清洗策略 %q", c.RangePolicy)
			}
			for _, rg := range c.Ranges {
				if strings.TrimSpace(rg.Field) == "" || rg.Min != nil && rg.Max != nil && *rg.Min > *rg.Max {
					return nil, fmt.Errorf("量程规则字段为空或最小值大于最大值")
				}
			}
		case "flow.dedup":
			if c.Deadband < 0 || c.MaxSilence < 0 || c.MaxSilence > 7*86400 {
				return nil, fmt.Errorf("去重死区或最大静默间隔配置超限")
			}
		case "output.kafka":
			p.Async[n.ID] = true
			out = map[string]bool{"success": true, "fail": true}
			sampleTopic := strings.NewReplacer("{{tenantId}}", "t", "{{productId}}", "p", "{{deviceId}}", "d", "{{deviceCategory}}", "c").Replace(c.Topic)
			if err := ValidateKafkaTopic(sampleTopic); err != nil {
				return nil, err
			}
			if strings.TrimSpace(c.Brokers) != "" {
				if _, err := parseKafkaBrokers(c.Brokers, devMode); err != nil {
					return nil, err
				}
			}
		case "output.mqtt":
			p.Async[n.ID] = true
			out = map[string]bool{"success": true, "fail": true}
			sampleTopic := strings.NewReplacer("{{tenantId}}", "t", "{{productId}}", "p", "{{deviceId}}", "d", "{{deviceCategory}}", "c").Replace(c.Topic)
			if err := ValidateMQTTTopic(sampleTopic); err != nil {
				return nil, err
			}
			if c.QoS < 0 || c.QoS > 1 {
				return nil, fmt.Errorf("MQTT QoS 仅支持 0 或 1")
			}
			if strings.TrimSpace(c.Brokers) != "" {
				if _, err := validateMQTTBrokerURL(c.Brokers, devMode); err != nil {
					return nil, err
				}
			}
		case "output.http":
			p.Async[n.ID] = true
			out = map[string]bool{"success": true, "fail": true}
			if err := validateOutboundHTTPURL(c.URL, devMode); err != nil {
				return nil, err
			}
			if m := strings.ToUpper(strings.TrimSpace(c.Method)); m != "" && m != "POST" && m != "PUT" {
				return nil, fmt.Errorf("HTTP 转发方法仅支持 POST 或 PUT")
			}
		case "trigger.alarm_event":
			p.Async[n.ID] = true
		case "trigger.cron":
			hasTarget := len(c.Devices) > 0 || c.Product != "" || c.Category != "" || c.Unit != "" || c.Building != "" || c.Floor != ""
			if _, err := cron.ParseStandard(c.Cron); err != nil || !hasTarget {
				return nil, fmt.Errorf("定时触发需要有效 Cron 以及目标范围（指定设备、产品、品类或建筑楼层）")
			}
			p.Async[n.ID] = true
		case "logic.filter":
			if c.ActiveStart != "" || c.ActiveEnd != "" {
				_, start := model.ParseHHMM(c.ActiveStart)
				_, end := model.ParseHHMM(c.ActiveEnd)
				if !start || !end {
					return nil, fmt.Errorf("时段需填写起止时间 HH:mm")
				}
			}
			out = map[string]bool{"true": true, "false": true}
			exprs = []string{c.Expression}
		case "logic.switch":
			if len(c.Cases) < 1 || len(c.Cases) > 16 {
				return nil, fmt.Errorf("分支数须为 1–16")
			}
			out = map[string]bool{"default": true}
			for i := range c.Cases {
				out[fmt.Sprintf("case_%d", i+1)] = true
			}
			exprs = c.Cases
		case "logic.spatial_check":
			p.Spatial = true
			out = map[string]bool{"matched": true, "unmatched": true}
			exprs = []string{c.Condition}
			if c.Scope != "" && c.Scope != "SAME_FLOOR" && c.Scope != "SAME_BUILDING" {
				return nil, fmt.Errorf("空间范围无效")
			}
		case "logic.window":
			if (c.Count > 0 || c.Delta > 0) && c.Within < 1 || c.Delta < 0 || c.Delta > 0 && c.Property == "" {
				return nil, fmt.Errorf("累计次数或跳变需指定时间窗口，跳变需指定测点")
			}
			out = map[string]bool{"pass": true}
			if c.Expression != "" {
				exprs = []string{c.Expression}
			}
		case "flow.delay":
			if c.Duration < 1 || c.Duration > 86400 {
				return nil, fmt.Errorf("延时范围为 1–86400 秒")
			}
			p.Async[n.ID] = true
		case "action.camera":
			p.Async[n.ID] = true
			if c.Mode != "SNAPSHOT" && c.Mode != "CLIP" && c.Mode != "RECORD_CLIP" {
				return nil, fmt.Errorf("无效的摄像头动作")
			}
		case "action.device_cmd", "action.northbound":
			p.Async[n.ID] = true
			out = map[string]bool{"success": true, "fail": true}
			if n.Type == "action.device_cmd" {
				if c.Device == "" || c.Command == "" {
					return nil, fmt.Errorf("需要目标设备及指令")
				}
				if n.Config.Data == nil {
					n.Config.Data = map[string]any{}
				}
			}
			if n.Type == "action.northbound" {
				switch c.Mode {
				case "AI_DIAGNOSIS", "NOTIFY":
					break
				case "MQTT", "KAFKA":
					if !ident.MatchString(c.URL) {
						return nil, fmt.Errorf("需要有效的桥接目标名")
					}
				case "", "WEBHOOK":
					u, err := url.Parse(c.URL)
					if err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" || netguard.LocalHost(u.Hostname()) {
						return nil, fmt.Errorf("需要允许的 HTTPS 地址")
					}
					if ip, err := netip.ParseAddr(u.Hostname()); err == nil && !(netguard.Policy{}).AllowedAddr(ip) {
						return nil, fmt.Errorf("目标地址不允许")
					}
				default:
					return nil, fmt.Errorf("无效北向通道")
				}
			}
		default:
			return nil, fmt.Errorf("未知节点 %q", n.Type)
		}
		if c.Timeout < 0 || c.Timeout > 1440 || c.Event == "UNACKED_TIMEOUT" && c.Timeout == 0 {
			return nil, fmt.Errorf("超时检查须在 1–1440 分钟内")
		}
		if c.Within < 0 || c.Within > 86400 || c.Duration < 0 || c.Duration > 86400 || c.Cooldown < 0 || c.Cooldown > 86400 || c.Count < 0 || c.Count > 10000 {
			return nil, fmt.Errorf("窗口配置超限")
		}
		for _, s := range exprs {
			if s == "" || len(s) > 1024 {
				return nil, fmt.Errorf("表达式为空或过长")
			}
			if err := core.ValidateGengineExpression(expression(s)); err != nil {
				return nil, fmt.Errorf("%s: %w", n.ID, err)
			}
		}
		n.Config.Expression = expression(c.Expression)
		n.Config.Condition = expression(c.Condition)
		n.Config.Cases = nil
		for _, s := range c.Cases {
			n.Config.Cases = append(n.Config.Cases, expression(s))
		}
		p.ByID[n.ID] = n
		ports[n.ID] = out
		if strings.HasPrefix(n.Type, "trigger.") {
			p.Triggers[n.Type] = append(p.Triggers[n.Type], n.ID)
		}
	}
	ids := map[string]bool{}
	for _, e := range f.Edges {
		target, ok := p.ByID[e.Target]
		if !ok || !ports[e.Source][e.Port] || strings.HasPrefix(target.Type, "trigger.") || !ident.MatchString(e.ID) || ids[e.ID] {
			return nil, fmt.Errorf("连线 %s 的节点、端口或编号无效", e.ID)
		}
		ids[e.ID] = true
		degree[e.Target]++
		p.Next[e.Source] = append(p.Next[e.Source], e)
	}
	for _, n := range f.Nodes {
		if n.Type == "action.alarm" && n.Config.Mode == "RECOVER" {
			target := p.ByID[n.Config.AlarmNode]
			if target.Type != "action.alarm" || target.Config.Mode == "RECOVER" {
				return nil, fmt.Errorf("恢复动作须引用同一流的告警节点")
			}
		}
		if degree[n.ID] == 0 {
			if !strings.HasPrefix(n.Type, "trigger.") {
				return nil, fmt.Errorf("节点 %s 缺少触发源", n.ID)
			}
			p.Order = append(p.Order, n.ID)
			depth[n.ID] = 1
		}
	}
	for i := 0; i < len(p.Order); i++ {
		id := p.Order[i]
		for _, e := range p.Next[id] {
			depth[e.Target] = max(depth[e.Target], depth[id]+1)
			if depth[e.Target] > 16 {
				return nil, fmt.Errorf("路径深度超过 16")
			}
			if p.Async[id] || p.ByID[id].Type == "action.alarm" {
				p.Async[e.Target] = true
			}
			degree[e.Target]--
			if degree[e.Target] == 0 {
				p.Order = append(p.Order, e.Target)
			}
		}
	}
	if len(p.Order) != len(f.Nodes) {
		return nil, fmt.Errorf("连线形成循环")
	}
	return p, nil
}

func validateOutboundHTTPURL(raw string, devMode bool) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.User != nil || u.Hostname() == "" {
		return fmt.Errorf("需要有效的 HTTP/HTTPS 目标地址")
	}
	if devMode {
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("需要有效的 HTTP 或 HTTPS 地址")
		}
		return nil
	}
	if u.Scheme != "https" || netguard.LocalHost(u.Hostname()) {
		return fmt.Errorf("生产环境需要允许的非本地 HTTPS 地址")
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil && !(netguard.Policy{}).AllowedAddr(ip) {
		return fmt.Errorf("目标地址不在安全允许范围内")
	}
	return nil
}
