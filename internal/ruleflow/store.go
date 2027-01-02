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
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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
	return listFlows(s.DB.WithContext(ctx), t)
}

func listFlows(db *gorm.DB, t string) ([]Flow, error) {
	q := db.Table("rule_flow").Select("body").Order("id")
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
	if f.ID == "" {
		f.ID = idgen.Prefixed("flow")
		f.Revision = 0
	}
	saved, _, err := s.applyChanges(ctx, f.Tenant, "", []Flow{f}, nil)
	if err != nil {
		return f, err
	}
	return saved[0], nil
}

func (s *Service) Delete(ctx context.Context, tenant, id string, revision int) error {
	_, _, err := s.applyChanges(ctx, tenant, "", nil, []Flow{{Tenant: tenant, ID: id, Revision: revision}})
	return err
}

// Deploy 提交整张画布。baseRev 是解析画布所用的服务端快照版本，包括编辑器确认覆盖时的快照。
func (s *Service) Deploy(ctx context.Context, tenant, baseRev string, saves, deletes []Flow) ([]Flow, string, error) {
	if baseRev == "" {
		return nil, "", model.ErrConcurrentUpdate
	}
	return s.applyChanges(ctx, tenant, baseRev, saves, deletes)
}

// 新部署不得将多个测点写入同一个目标。已部署的旧流程仍可加载和停用。
func validateRenameTargets(f Flow) error {
	for _, n := range f.Nodes {
		if n.Type != "flow.transform" || len(n.Config.Rename) < 2 {
			continue
		}
		targets := map[string]bool{}
		for from, to := range n.Config.Rename {
			from, to = strings.TrimSpace(from), strings.TrimSpace(to)
			if from == "" || to == "" || from == to {
				continue
			}
			if targets[to] {
				return model.Invalid("数据流「" + f.Name + "」重命名目标字段重复：" + to)
			}
			targets[to] = true
		}
	}
	return nil
}

func (s *Service) applyChanges(ctx context.Context, tenant, baseRev string, saves, deletes []Flow) ([]Flow, string, error) {
	if tenant == "" {
		return nil, "", errors.New("缺少租户")
	}
	for _, f := range saves {
		if f.Tenant != tenant || !ident.MatchString(f.ID) {
			return nil, "", errors.New("流程编号或租户无效")
		}
		if _, err := s.Compile(f); err != nil {
			return nil, "", err
		}
	}
	var saved []Flow
	var revision string
	removed := make(map[string][]string)
	err := s.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 同租户的单流写入、AI 新建和画布部署共用事务锁，空工作区也能防止并发插入。
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtext('firepulse.rule_flow'), hashtext(?))", tenant).Error; err != nil {
			return err
		}
		query := tx
		// 单流 API 只读取将被修改的记录。
		if baseRev == "" && len(saves) == 1 {
			query = tx.Where("id = ?", saves[0].ID)
		} else if baseRev == "" && len(deletes) == 1 {
			query = tx.Where("id = ?", deletes[0].ID)
		}
		current, err := listFlows(query, tenant)
		if err != nil {
			return err
		}
		if baseRev != "" && NodeREDRevision(current) != baseRev {
			return model.ErrConcurrentUpdate
		}
		byID := make(map[string]Flow, len(current))
		for _, f := range current {
			byID[f.ID] = f
		}
		for _, f := range deletes {
			prev, ok := byID[f.ID]
			if f.Tenant != tenant || !ok || prev.Revision != f.Revision {
				return model.ErrConcurrentUpdate
			}
			res := tx.Exec("DELETE FROM rule_flow WHERE tenant_id=? AND id=? AND revision=?", tenant, f.ID, f.Revision)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return model.ErrConcurrentUpdate
			}
			removed[f.ID] = removedAlarmNodes(prev, Flow{})
			delete(byID, f.ID)
		}
		for _, f := range saves {
			prev, exists := byID[f.ID]
			if prev.Revision != f.Revision {
				return model.ErrConcurrentUpdate
			}
			if exists {
				f.Origin = prev.Origin
				// 未修改的工作区保留版本，否则已排队的异步任务会被视为过期。
				if baseRev != "" && sameWorkspace(prev, f) {
					continue
				}
			}
			if f.Origin == "" {
				f.Origin = "MANUAL"
			}
			if f.Status != "ENABLED" {
				f.Status = "DISABLED"
			}
			if f.Status == "ENABLED" || !exists {
				if err := validateRenameTargets(f); err != nil {
					return err
				}
			}
			f.Revision++
			body, err := json.Marshal(f)
			if err != nil {
				return err
			}
			var res *gorm.DB
			if !exists {
				res = tx.Exec("INSERT INTO rule_flow(tenant_id,id,revision,body) VALUES(?,?,?,?) ON CONFLICT DO NOTHING", tenant, f.ID, f.Revision, body)
			} else {
				res = tx.Exec("UPDATE rule_flow SET body=?,revision=? WHERE tenant_id=? AND id=? AND revision=?", body, f.Revision, tenant, f.ID, prev.Revision)
			}
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return model.ErrConcurrentUpdate
			}
			if f.Status == "ENABLED" {
				removed[f.ID] = removedAlarmNodes(prev, f)
			} else {
				removed[f.ID] = removedAlarmNodes(prev, Flow{})
			}
			byID[f.ID] = f
			saved = append(saved, f)
		}
		if baseRev != "" {
			revision = NodeREDRevision(slices.Collect(maps.Values(byID)))
		}
		return nil
	})
	if err != nil {
		return nil, "", err
	}
	if len(saved)+len(deletes) == 0 {
		return nil, revision, nil
	}
	// 事务成功后才刷新运行计划、恢复被移除节点的告警。不能用流 ID 前缀匹配其他工作区。
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	refreshErr := s.Reload(refreshCtx)
	if s.Engine != nil {
		for id, nodes := range removed {
			if len(nodes) > 0 {
				refreshErr = errors.Join(refreshErr, s.Engine.CloseFlowAlarms(refreshCtx, tenant, id, nodes...))
			}
		}
	}
	if refreshErr != nil {
		slog.ErrorContext(refreshCtx, "refresh committed rule flows", "tenant", tenant, "error", refreshErr)
		return saved, revision, model.Unavailable("数据流已保存，但刷新运行计划或恢复告警失败，请刷新页面并检查运行状态")
	}
	return saved, revision, nil
}

// 对比编辑器可见内容，忽略往返转换时重新生成的连线编号和默认配置。
func sameWorkspace(a, b Flow) bool {
	_, left := ToNodeRED([]Flow{a})
	_, right := ToNodeRED([]Flow{b})
	return reflect.DeepEqual(left, right)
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
