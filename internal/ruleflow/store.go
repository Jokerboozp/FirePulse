package ruleflow

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"iot-platform/internal/auth"
	"iot-platform/internal/core"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/plugin"
	"sync"
	"sync/atomic"
)

type Service struct {
	Send              func(context.Context, Config, Frame) error
	OnTrace           func(string, Trace)
	MaxNodes, MaxHops int
	DevMode           bool
	dirty             map[string]Frame
	WriteTrace        func(context.Context, string, Trace) error
	ReadTraces        func(context.Context, string, string) ([]Trace, error)

	metaMu     sync.RWMutex
	meta       map[string]metadata
	Engine     *core.Engine
	DB         *gorm.DB
	Cache      *redis.Client
	Command    func(context.Context, string, string, model.DeviceCommand) (model.DeviceCommand, error)
	plans      atomic.Pointer[map[string][]*Plan]
	refresh    sync.Mutex
	state      sync.Mutex
	windows    map[string]window
	dedups     map[string]dedupState
	shadows    map[string]map[string]Frame
	forwarders forwarderPool
}

func (s *Service) ID() string        { return "rule-flow" }
func (s *Service) Name() string      { return "数据流编排" }
func (s *Service) MenuIDs() []string { return []string{"dataFlows"} }
func (s *Service) ReadOnlyTools() []plugin.ReadOnlyToolSpec {
	access := func(ctx context.Context) (string, error) {
		c, ok := auth.ClaimsFromContext(ctx)
		if !ok || c.TenantID == "" || devicescope.Limited(ctx) || c.Role != "admin" {
			return "", errors.New("需要租户管理员权限")
		}
		return c.TenantID, nil
	}
	return []plugin.ReadOnlyToolSpec{
		{Name: "query_rule_flows", Description: "查询本租户联动流名称、版本及启用状态", Invoke: func(ctx context.Context, _ map[string]any) (any, error) {
			t, e := access(ctx)
			if e != nil {
				return nil, e
			}
			flows, e := s.List(ctx, t)
			for i := range flows {
				flows[i].Nodes = nil
				flows[i].Edges = nil
			}
			return flows, e
		}},
		{Name: "get_flow_execution_trace", Description: "查询本租户最近的联动执行轨迹", Invoke: func(ctx context.Context, _ map[string]any) (any, error) {
			t, e := access(ctx)
			if e != nil {
				return nil, e
			}
			return s.Traces(ctx, t, "")
		}},
	}
}
func (s *Service) List(ctx context.Context, t string) ([]Flow, error) {
	if s.DB == nil {
		return nil, errors.New("流编排需要 PostgreSQL")
	}
	q := s.DB.WithContext(ctx).Table("rule_flow").Select("body").Order("id")
	if t != "" {
		q = q.Where("tenant_id=?", t)
	}
	rows, err := q.Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Flow{}
	for rows.Next() {
		var b []byte
		var f Flow
		if err = rows.Scan(&b); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(b, &f); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}
func (s *Service) Reload(ctx context.Context) error {
	s.refresh.Lock()
	defer s.refresh.Unlock()
	fs, e := s.List(ctx, "")
	if e != nil {
		return e
	}
	plans := map[string][]*Plan{}
	for _, f := range fs {
		if f.Status != "ENABLED" {
			continue
		}
		p, e := s.Compile(f)
		if e != nil {
			return e
		}
		plans[f.Tenant] = append(plans[f.Tenant], p)
	}
	s.plans.Store(&plans)
	return nil
}
func (s *Service) Save(ctx context.Context, f Flow) (Flow, error) {
	if f.Tenant == "" {
		return f, errors.New("缺少租户")
	}
	if _, err := s.Compile(f); err != nil {
		return f, err
	}
	create := f.ID == "" || f.Revision == 0
	if f.ID == "" {
		f.ID = idgen.Prefixed("flow")
	} else if !ident.MatchString(f.ID) {
		return f, errors.New("流程编号格式无效")
	}
	var previous *Flow
	if !create {
		if f.Revision < 1 {
			return f, errors.New("缺少原版本")
		}
		if prev, err := s.get(ctx, f.Tenant, f.ID); err == nil {
			previous = &prev
		}
	} else {
		f.Revision = 0
		if f.Status != "ENABLED" {
			f.Status = "DISABLED"
		}
		if f.Origin == "" {
			f.Origin = "MANUAL"
		}
	}
	if f.Status != "ENABLED" {
		f.Status = "DISABLED"
	}
	f.Revision++
	b, err := json.Marshal(f)
	if err != nil {
		return f, err
	}
	db := s.DB.WithContext(ctx)
	var res *gorm.DB
	if create {
		res = db.Exec("INSERT INTO rule_flow(tenant_id,id,revision,body) VALUES(?,?,?,?)", f.Tenant, f.ID, f.Revision, b)
	} else {
		res = db.Exec("UPDATE rule_flow SET body=jsonb_set(?::jsonb,'{origin}',COALESCE(body->'origin','\"MANUAL\"'::jsonb)),revision=? WHERE tenant_id=? AND id=? AND revision=?", string(b), f.Revision, f.Tenant, f.ID, f.Revision-1)
	}
	if res.Error != nil {
		return f, res.Error
	}
	if res.RowsAffected != 1 {
		return f, model.ErrConcurrentUpdate
	}
	if err := s.Reload(ctx); err != nil {
		return f, err
	}
	if s.Engine != nil {
		if f.Status != "ENABLED" {
			_ = s.Engine.CloseFlowAlarms(ctx, f.Tenant, f.ID)
		} else if previous != nil {
			if removed := removedAlarmNodes(*previous, f); len(removed) > 0 {
				_ = s.Engine.CloseFlowAlarms(ctx, f.Tenant, f.ID, removed...)
			}
		}
	}
	return f, nil
}
func (s *Service) Delete(ctx context.Context, t, id string, rev int) error {
	res := s.DB.WithContext(ctx).Exec("DELETE FROM rule_flow WHERE tenant_id=? AND id=? AND revision=?", t, id, rev)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return model.ErrConcurrentUpdate
	}
	if err := s.Reload(ctx); err != nil {
		return err
	}
	if s.Engine != nil {
		_ = s.Engine.CloseFlowAlarms(ctx, t, id)
	}
	return nil
}

func (s *Service) get(ctx context.Context, tenant, id string) (Flow, error) {
	var b []byte
	var f Flow
	row := s.DB.WithContext(ctx).Raw("SELECT body FROM rule_flow WHERE tenant_id=? AND id=?", tenant, id).Row()
	if err := row.Scan(&b); err != nil {
		return f, err
	}
	return f, json.Unmarshal(b, &f)
}

func removedAlarmNodes(prev, next Flow) []string {
	active := map[string]bool{}
	for _, n := range next.Nodes {
		if !n.Disabled && n.Type == "action.alarm" && n.Config.Mode != "RECOVER" {
			active[n.ID] = true
		}
	}
	var removed []string
	for _, n := range prev.Nodes {
		if n.Type == "action.alarm" && n.Config.Mode != "RECOVER" && !active[n.ID] {
			removed = append(removed, n.ID)
		}
	}
	return removed
}

type Trace struct {
	SourceAt int64          `json:"sourceAt,omitempty"`
	Flow     string         `json:"flowId"`
	Node     string         `json:"nodeId"`
	Device   string         `json:"deviceId"`
	At       int64          `json:"at"`
	Port     string         `json:"port"`
	Micros   int64          `json:"micros"`
	Error    string         `json:"error,omitempty"`
	Input    map[string]any `json:"input,omitempty"`
	Output   map[string]any `json:"output,omitempty"`
}

func (s *Service) Traces(ctx context.Context, t, id string) ([]Trace, error) {
	if s.ReadTraces != nil {
		return s.ReadTraces(ctx, t, id)
	}
	rows, e := s.DB.WithContext(ctx).Raw("SELECT body FROM rule_flow_trace WHERE tenant_id=? AND (?='' OR flow_id=?) ORDER BY ts DESC,id DESC LIMIT 100", t, id, id).Rows()
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Trace{}
	for rows.Next() {
		var b []byte
		var v Trace
		if e = rows.Scan(&b); e != nil {
			return nil, e
		}
		if e = json.Unmarshal(b, &v); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (s *Service) record(ctx context.Context, t string, v Trace) error {
	if s.WriteTrace != nil {
		return s.WriteTrace(ctx, t, v)
	}
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	return s.DB.WithContext(ctx).Exec("INSERT INTO rule_flow_trace(tenant_id,flow_id,device_id,ts,body) VALUES(?,?,?,?,?)", t, v.Flow, v.Device, v.At, b).Error
}
func (s *Service) plan(t, id string, revision int) *Plan {
	if all := s.plans.Load(); all != nil {
		for _, p := range (*all)[t] {
			if p.ID == id && p.Revision == revision {
				return p
			}
		}
	}
	return nil
}
