package ruleflow

import (
	"context"
	"fmt"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Frame struct {
	taskID                                 string
	attempt                                int
	Message                                model.StandardMessage
	Location                               model.AlarmLocation
	Category, Name, Source, Event, AlarmID string
	Hops                                   int
	At                                     int64
}
type window struct {
	Since, Sent int64
	Times       []int64
	Previous    float64
	PreviousAt  int64
}

type metadata struct {
	ProductID      string
	Location       model.AlarmLocation
	Category, Name string
	Expiry         time.Time
}

func (s *Service) Frame(ctx context.Context, m model.StandardMessage, source, event string) Frame {
	f := Frame{Message: m, Source: source, Event: event, At: time.Now().UnixMilli()}
	key := model.DeviceKey(m.TenantID, m.DeviceID)
	s.metaMu.RLock()
	meta := s.meta[key]
	s.metaMu.RUnlock()
	if time.Now().Before(meta.Expiry) && meta.ProductID != "" && (m.ProductID == "" || meta.ProductID == m.ProductID) {
		m.ProductID = meta.ProductID
		f.Location = meta.Location
		f.Category = meta.Category
		f.Name = meta.Name
	} else if s.Engine != nil {
		if loc := s.Engine.Locator; loc != nil {
			if l := loc.AlarmLocation(ctx, m.TenantID, m.DeviceID, ""); l != nil {
				f.Location = *l
			}
		}
		if d, err := s.Engine.Repo.GetManagedDevice(ctx, m.TenantID, m.DeviceID); err == nil {
			f.Name = d.Name
			if m.ProductID == "" {
				m.ProductID = d.ProductID
			}
		}
		if p, err := s.Engine.Repo.GetProduct(ctx, m.TenantID, m.ProductID); err == nil {
			f.Category = p.Category
		}
		s.metaMu.Lock()
		if s.meta == nil || len(s.meta) > 100000 {
			s.meta = map[string]metadata{}
		}
		s.meta[key] = metadata{m.ProductID, f.Location, f.Category, f.Name, time.Now().Add(15 * time.Second)}
		s.metaMu.Unlock()
	}
	f.Message.ProductID = m.ProductID
	f.Message.Properties = maps.Clone(m.Properties)
	if f.Message.Properties == nil {
		f.Message.Properties = map[string]any{}
	}
	f.Message.Properties["messageType"] = string(m.MessageType)
	f.Message.Properties["deviceCategory"] = f.Category
	return f
}
func (s *Service) Dispatch(ctx context.Context, m model.StandardMessage, source, event, alarm string, hops int) error {
	all := s.plans.Load()
	if all == nil {
		return nil
	}
	plans := (*all)[m.TenantID]
	if len(plans) == 0 {
		return nil
	}
	hasMatch := false
	hasSpatial := false
	for _, p := range plans {
		if len(p.Triggers[source]) > 0 {
			hasMatch = true
		}
		if p.Spatial {
			hasSpatial = true
		}
	}
	if !hasMatch && !(source == "trigger.telemetry" && hasSpatial) {
		return nil
	}
	f := s.Frame(ctx, m, source, event)
	f.AlarmID = alarm
	f.Hops = hops
	if source == "trigger.telemetry" && hasSpatial {
		s.remember(f)
	}
	if !hasMatch {
		return nil
	}
	for _, p := range plans {
		if len(p.Triggers[source]) == 0 {
			continue
		}
		if _, e := s.walk(ctx, p, f, "", false); e != nil {
			return e
		}
	}
	return nil
}
func (s *Service) remember(f Frame) {
	if f.Location.BuildingID == "" {
		return
	}
	s.state.Lock()
	defer s.state.Unlock()
	if s.shadows == nil {
		s.shadows = map[string]map[string]Frame{}
	}
	key := model.DeviceKey(f.Message.TenantID, f.Location.BuildingID)
	if s.shadows[key] == nil {
		s.shadows[key] = map[string]Frame{}
	}
	f.Message.Raw = nil
	f.Message.Event = nil
	f.Message.Tags = nil
	s.shadows[key][f.Message.DeviceID] = f
	if s.Cache != nil {
		if s.dirty == nil {
			s.dirty = map[string]Frame{}
		}
		s.dirty[model.DeviceKey(f.Message.TenantID, f.Message.DeviceID)] = f
	}
}
func (s *Service) spatial(f Frame, c Config) (bool, error) {
	if f.Location.BuildingID == "" || c.Scope != "SAME_BUILDING" && f.Location.FloorID == "" {
		return false, nil
	}
	s.state.Lock()
	defer s.state.Unlock()
	count := 0
	within := c.Within
	if within == 0 {
		within = 60
	}
	for id, x := range s.shadows[model.DeviceKey(f.Message.TenantID, f.Location.BuildingID)] {
		if c.Exclude && id == f.Message.DeviceID || c.Scope != "SAME_BUILDING" && x.Location.FloorID != f.Location.FloorID || x.At < f.At-within*1000 || x.At > f.At {
			continue
		}
		ok, err := core.EvaluateGengineExpression(c.Condition, x.Message)
		if err != nil {
			return false, err
		}
		if ok {
			count++
			if count >= max(1, c.Minimum) {
				return true, nil
			}
		}
	}
	return false, nil
}
func (s *Service) window(p *Plan, n Node, f Frame, dry bool) (bool, error) {
	c := n.Config
	match := true
	var e error
	if c.Expression != "" {
		match, e = core.EvaluateGengineExpression(c.Expression, f.Message)
		if e != nil {
			return false, e
		}
	}
	key := fmt.Sprintf("%s/%d/%s/%s", p.ID, p.Revision, n.ID, model.DeviceKey(p.Tenant, f.Message.DeviceID))
	s.state.Lock()
	defer s.state.Unlock()
	if s.windows == nil {
		s.windows = map[string]window{}
	}
	w := window{}
	if !dry {
		w = s.windows[key]
		defer func() { s.windows[key] = w }()
	}
	now := f.At
	if c.Delta > 0 {
		value, ok := f.Message.Properties[c.Property].(float64)
		if !ok {
			return false, nil
		}
		diff := value - w.Previous
		match = match && w.PreviousAt != 0 && now-w.PreviousAt <= c.Within*1000 && (diff >= c.Delta || diff <= -c.Delta)
		w.Previous, w.PreviousAt = value, now
		if !match {
			return false, nil
		}
	}
	if !match {
		w.Since = 0
		w.Times = nil
		return false, nil
	}
	if w.Since == 0 {
		w.Since = now
	}
	if c.Count > 0 {
		for len(w.Times) > 0 && w.Times[0] < now-c.Within*1000 {
			w.Times = w.Times[1:]
		}
		w.Times = append(w.Times, now)
		if len(w.Times) > c.Count {
			w.Times = w.Times[1:]
		}
	}
	if len(w.Times) < c.Count || now-w.Since < c.Duration*1000 || now-w.Sent < c.Cooldown*1000 {
		return false, nil
	}
	w.Sent = now
	return true, nil
}
func (f Frame) render(t string) string {
	if !strings.Contains(t, "{{") {
		return t
	}
	pairs := make([]string, 0, 8+len(f.Message.Properties)*2)
	pairs = append(pairs,
		"{{deviceName}}", f.Name,
		"{{deviceId}}", f.Message.DeviceID,
		"{{floorPath}}", f.Location.BuildingName+f.Location.FloorName,
		"{{timestamp}}", fmt.Sprint(f.Message.Timestamp),
	)
	for k, v := range f.Message.Properties {
		pairs = append(pairs, "{{"+k+"}}", fmt.Sprint(v))
	}
	out := strings.NewReplacer(pairs...).Replace(t)
	if len(out) > 65536 {
		return ""
	}
	return out
}

var singlePlaceholder = strings.NewReplacer("{{", "", "}}", "")

func (f Frame) renderValue(t string) any {
	trimmed := strings.TrimSpace(t)
	if after, ok := strings.CutPrefix(trimmed, "num:"); ok {
		if n, err := strconv.ParseFloat(strings.TrimSpace(f.render(after)), 64); err == nil {
			return n
		}
	}
	if after, ok := strings.CutPrefix(trimmed, "bool:"); ok {
		if b, err := strconv.ParseBool(strings.TrimSpace(f.render(after))); err == nil {
			return b
		}
	}
	if strings.HasPrefix(trimmed, "{{") && strings.HasSuffix(trimmed, "}}") && strings.Count(trimmed, "{{") == 1 {
		key := strings.TrimSpace(singlePlaceholder.Replace(trimmed))
		if v, exists := f.Message.Properties[key]; exists {
			return v
		}
	}
	return f.render(t)
}

func (f Frame) renderMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch typed := v.(type) {
		case string:
			out[k] = f.renderValue(typed)
		case map[string]any:
			out[k] = f.renderMap(typed)
		default:
			out[k] = v
		}
	}
	return out
}

// OutboundPayload 生成北向推送载荷：默认兼容直接推送属性表，开启 envelope 时附带完整设备与空间上下文。
func (f Frame) OutboundPayload(envelope bool) any {
	if !envelope {
		return f.Message.Properties
	}
	return map[string]any{
		"tenantId":       f.Message.TenantID,
		"deviceId":       f.Message.DeviceID,
		"deviceName":     f.Name,
		"productId":      f.Message.ProductID,
		"deviceCategory": f.Category,
		"messageId":      f.Message.MessageID,
		"timestamp":      f.Message.Timestamp,
		"source":         f.Source,
		"event":          f.Event,
		"alarmId":        f.AlarmID,
		"location":       f.Location,
		"properties":     f.Message.Properties,
	}
}
func (s *Service) DryRun(ctx context.Context, p *Plan, f Frame) ([]Trace, error) {
	return s.walk(ctx, p, f, "", true)
}
func (s *Service) walk(ctx context.Context, p *Plan, initial Frame, resume string, dry bool) ([]Trace, error) {
	var active map[string]Frame
	traces := []Trace{}
	if resume != "" {
		active = map[string]Frame{resume: initial}
	} else {
		starts := p.Triggers[initial.Source]
		if len(starts) == 0 {
			return traces, nil
		}
		active = make(map[string]Frame, len(starts)+2)
		for _, id := range starts {
			active[id] = initial
		}
	}
	for _, id := range p.Order {
		f, hit := active[id]
		if !hit {
			continue
		}
		n := p.ByID[id]
		if n.Disabled {
			continue
		}
		c := n.Config
		m := f.Message
		if n.Type == "trigger.alarm_event" && c.Event == "UNACKED_TIMEOUT" {
			if f.Event != "ACTIVE" {
				continue
			}
			if !dry && resume == id {
				a, e := s.Engine.Repo.GetAlarm(ctx, p.Tenant, f.AlarmID)
				if e != nil {
					return traces, e
				}
				if a.Status != "ACTIVE" {
					continue
				}
			}
			c.Event = "ACTIVE"
		}
		if !dry && (resume == "" && p.Async[id] || id != resume && n.Type == "flow.delay") {
			if err := s.enqueue(ctx, p, n, f); err != nil {
				return traces, err
			}
			continue
		}
		start := time.Now()
		port := "out"
		var err error
		var ok bool
		tr := Trace{SourceAt: m.Timestamp, Flow: p.ID, Node: id, Device: m.DeviceID, At: start.UnixMilli()}
		if dry {
			tr.Input = m.Properties
		}
		switch n.Type {
		case "trigger.telemetry", "trigger.device_state", "trigger.alarm_event", "trigger.cron":
			if c.Product != "" && c.Product != m.ProductID || c.Category != "" && c.Category != f.Category || len(c.Devices) > 0 && !slices.Contains(c.Devices, m.DeviceID) || c.Unit != "" && c.Unit != f.Location.UnitID || c.Building != "" && c.Building != f.Location.BuildingID || c.Floor != "" && c.Floor != f.Location.FloorID || c.Event != "" && c.Event != f.Event {
				port = ""
			}
		case "logic.filter":
			ok, err = core.EvaluateGengineExpression(c.Expression, m)
			port = fmt.Sprint(ok && core.InActiveWindow(time.UnixMilli(f.At).In(model.ReportZone), c.ActiveStart, c.ActiveEnd))
		case "logic.switch":
			port = "default"
			for i, x := range c.Cases {
				ok, err = core.EvaluateGengineExpression(x, m)
				if err != nil {
					break
				}
				if ok {
					port = fmt.Sprintf("case_%d", i+1)
					break
				}
			}
		case "logic.window":
			ok, err = s.window(p, n, f, dry)
			if ok {
				port = "pass"
			} else {
				port = ""
			}
		case "logic.spatial_check":
			ok, err = s.spatial(f, c)
			port = "unmatched"
			if ok {
				port = "matched"
			}
		case "flow.transform":
			input := f
			if c.Replace || f.Message.Properties == nil {
				f.Message.Properties = map[string]any{}
			} else {
				f.Message.Properties = maps.Clone(f.Message.Properties)
			}
			for k, v := range c.Fields {
				f.Message.Properties[k] = input.renderValue(v)
			}
		case "flow.delay":
			if !dry && c.Recheck {
				if f.AlarmID != "" {
					var a model.Alarm
					a, err = s.Engine.Repo.GetAlarm(ctx, p.Tenant, f.AlarmID)
					ok = a.Status == "ACTIVE" || a.Status == "ACKED"
				} else {
					ok, err = s.Engine.Repo.HasOpenAlarm(ctx, p.Tenant, m.DeviceID)
				}
				if !ok {
					port = ""
				}
			}
		default:
			if f.Hops >= 3 || s.MaxHops > 0 && f.Hops >= s.MaxHops {
				port = "LOOP_ABORTED"
			} else if !dry {
				port, err = s.executeAction(ctx, p, n, &f)
			} else if n.Type == "action.northbound" || n.Type == "action.device_cmd" {
				port = "success"
			}
		}
		tr.Port = port
		tr.Micros = time.Since(start).Microseconds()
		if err != nil {
			tr.Error = err.Error()
		}
		if dry {
			tr.Output = f.Message.Properties
			traces = append(traces, tr)
		} else {
			if s.OnTrace != nil && p.Tenant != "" {
				liveTrace := tr
				liveTrace.Output = maps.Clone(f.Message.Properties)
				s.OnTrace(p.Tenant, liveTrace)
			}
			if strings.HasPrefix(n.Type, "action.") || err != nil {
				if e := s.record(ctx, p.Tenant, tr); e != nil {
					return traces, e
				}
			}
		}
		if err != nil && port != "fail" {
			if dry {
				continue
			}
			return traces, err
		}
		for _, edge := range p.Next[id] {
			if edge.Port == port {
				active[edge.Target] = f
			}
		}
	}
	return traces, nil
}
