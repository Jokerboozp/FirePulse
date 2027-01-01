package ruleflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/robfig/cron/v3"
	"io"
	"iot-platform/internal/model"
	"iot-platform/internal/netguard"
	"net/http"
	"strings"
	"time"
)

type task struct {
	Flow, Node string
	Revision   int
	Frame      Frame
}

func (s *Service) enqueue(ctx context.Context, p *Plan, n Node, f Frame) error {
	delay := int64(0)
	if n.Type == "trigger.alarm_event" && n.Config.Event == "UNACKED_TIMEOUT" {
		delay = n.Config.Timeout * 60
	}
	if n.Type == "flow.delay" {
		delay = n.Config.Duration
	}
	b, err := json.Marshal(task{p.ID, n.ID, p.Revision, f})
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%d:%s:%s:%s:%s", p.Tenant, p.ID, p.Revision, n.ID, f.Message.DeviceID, f.Message.MessageID, f.Source))))
	payload, err := json.Marshal(queuedTask{key, p.Tenant, p.ID, time.Now().UnixMilli() + delay*1000, b})
	if err != nil {
		return err
	}
	return s.Engine.Bus.Publish(ctx, "fp.flow.jobs", p.Tenant+":"+p.ID+":"+f.Message.DeviceID, payload)
}
func (s *Service) Run(ctx context.Context) {
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			for i := 0; i < 32; i++ {
				ok, err := s.runOne(ctx)
				if err != nil {
					s.Engine.Log.Error("flow job", "error", err)
					break
				}
				if !ok {
					break
				}
			}
		}
	}
}

var errUncertainAction = errors.New("上次联动结果未知，已阻止重发，请核对设备或外部系统")

func (s *Service) runOne(ctx context.Context) (bool, error) {
	now := time.Now().UnixMilli()
	var row struct {
		ID       string
		Body     []byte
		Attempts int
	}
	res := s.DB.WithContext(ctx).Raw(`UPDATE rule_flow_timer SET due_at=?::bigint+60000,attempts=attempts+1 WHERE id=(SELECT id FROM rule_flow_timer WHERE completed_at=0 AND due_at<=? ORDER BY due_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id,body,attempts`, now, now).Scan(&row)
	if res.Error != nil || row.ID == "" {
		return false, res.Error
	}
	var j task
	err := json.Unmarshal(row.Body, &j)
	t := j.Frame.Message.TenantID
	if err == nil {
		var current bool
		if err = s.DB.WithContext(ctx).Raw("SELECT EXISTS(SELECT 1 FROM rule_flow WHERE tenant_id=? AND id=? AND revision=? AND body->>'status'='ENABLED')", t, j.Flow, j.Revision).Scan(&current).Error; err != nil {
			return false, err
		}
		if current {
			p := s.plan(t, j.Flow, j.Revision)
			if p == nil {
				if err = s.Reload(ctx); err != nil {
					return false, err
				}
				p = s.plan(t, j.Flow, j.Revision)
			}
			if p != nil {
				job, cancel := context.WithTimeout(ctx, 45*time.Second)
				defer cancel()
				j.Frame.taskID = row.ID
				j.Frame.attempt = row.Attempts
				_, err = s.walk(job, p, j.Frame, j.Node, false)
			}
		}
	}
	if err != nil && row.Attempts < 4 && !errors.Is(err, errUncertainAction) {
		return false, err
	}
	if err != nil {
		if e := s.record(ctx, t, Trace{Flow: j.Flow, Node: j.Node, Device: j.Frame.Message.DeviceID, At: now, Port: "FAILED", Error: err.Error()}); e != nil {
			return false, e
		}
	}
	return true, s.DB.WithContext(ctx).Exec("UPDATE rule_flow_timer SET completed_at=?,body='{}',effects='{}',due_at=9223372036854775807 WHERE id=? AND attempts=?", time.Now().UnixMilli(), row.ID, row.Attempts).Error
}
func (s *Service) Schedule(ctx context.Context) error {
	// 完成记录覆盖默认 48 小时的 Kafka 重投窗口，只保留任务标识。
	if err := s.DB.WithContext(ctx).Exec("DELETE FROM rule_flow_timer WHERE completed_at>0 AND completed_at<?", time.Now().Add(-72*time.Hour).UnixMilli()).Error; err != nil {
		return err
	}
	all := s.plans.Load()
	if all == nil {
		return nil
	}
	now := time.Now().In(model.ReportZone).Truncate(time.Minute)
	for t, plans := range *all {
		for _, p := range plans {
			for _, n := range p.Nodes {
				if n.Type != "trigger.cron" {
					continue
				}
				spec, err := cron.ParseStandard(n.Config.Cron)
				if err != nil {
					return err
				}
				if !spec.Next(now.Add(-time.Minute)).Equal(now) {
					continue
				}
				for _, id := range n.Config.Devices {
					d, e := s.Engine.Repo.GetManagedDevice(ctx, t, id)
					if e != nil || d.Status != "ENABLED" {
						continue
					}
					m := model.StandardMessage{TenantID: t, DeviceID: id, ProductID: d.ProductID, MessageID: fmt.Sprint("cron_", now.Unix()), Timestamp: now.UnixMilli()}
					if e = s.enqueue(ctx, p, n, s.Frame(ctx, m, n.Type, "")); e != nil {
						return e
					}
				}
			}
		}
	}
	return nil
}

var outbound = &http.Client{
	Timeout:       8 * time.Second,
	Transport:     (netguard.Policy{}).Transport(),
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (s *Service) act(ctx context.Context, p *Plan, n Node, f *Frame) (string, error) {
	c, m := n.Config, f.Message
	switch n.Type {
	case "action.alarm":
		r := model.AlarmRule{TenantID: p.Tenant, ID: "flow_" + p.ID + "_" + n.ID, Level: c.Level, AlarmType: c.AlarmType, Name: p.Name, Description: f.render(c.Title)}
		if c.Mode == "RECOVER" {
			r.ID = "flow_" + p.ID + "_" + c.AlarmNode
		}
		if r.Level == "" {
			r.Level = "HIGH"
		}
		if r.AlarmType == "" {
			r.AlarmType = "FIRE"
		}
		a, e := s.Engine.ApplyFlowAlarm(ctx, f.Hops, r, m, c.Mode == "RECOVER")
		if e == nil && c.Mode == "RECOVER" {
			return "out", nil
		}
		if e != nil || a.ID == "" {
			return "", e
		}
		f.AlarmID = a.ID
	case "action.camera":
		if f.AlarmID == "" {
			return "", errors.New("录证缺少告警")
		}
		a, e := s.Engine.Repo.GetAlarm(ctx, p.Tenant, f.AlarmID)
		if e != nil {
			return "", e
		}
		if c.Mode == "SNAPSHOT" && s.Engine.CaptureAlarmSnapshot != nil {
			return "out", s.Engine.CaptureAlarmSnapshot(ctx, a)
		}
		if c.Mode != "SNAPSHOT" && s.Engine.RecordAlarmClip != nil {
			dur := int(c.Duration)
			if dur <= 0 {
				dur = 30
			}
			return "out", s.Engine.RecordAlarmClip(ctx, a, min(max(dur, 5), 120))
		}
		return "", errors.New("视频服务未就绪")
	case "action.device_cmd":
		if s.Command == nil {
			return "fail", errors.New("下行服务不可用")
		}
		id := fmt.Sprintf("flow_%x", sha256.Sum256([]byte(p.ID+":"+n.ID+":"+m.MessageID)))
		data := c.Data
		if data == nil {
			data = map[string]any{}
		}
		cmd, e := s.Command(ctx, p.Tenant, c.Device, model.DeviceCommand{ID: id, Confirmed: true, Type: c.Command, Data: data})
		if e != nil {
			return "fail", e
		}
		switch strings.ToUpper(strings.TrimSpace(cmd.Status)) {
		case "", "SENT", "SUCCEEDED", "ACKED", "COMPLETED":
			return "success", nil
		default:
			reason := strings.TrimSpace(cmd.LastError)
			if reason == "" {
				reason = fmt.Sprintf("指令下发状态异常（%s）", cmd.Status)
			}
			return "fail", errors.New(reason)
		}
	case "action.northbound":
		if c.Mode != "" && c.Mode != "WEBHOOK" {
			if s.Send == nil {
				return "fail", errors.New("北向通道未启用")
			}
			if e := s.Send(ctx, c, *f); e != nil {
				return "fail", e
			}
			return "success", nil
		}
		b, e := json.Marshal(m.Properties)
		if e != nil {
			return "fail", e
		}
		req, e := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(b))
		if e != nil {
			return "fail", e
		}
		req.Header.Set("Content-Type", "application/json")
		if f.taskID != "" {
			req.Header.Set("Idempotency-Key", f.taskID+"-"+n.ID)
		}
		resp, e := outbound.Do(req)
		if e != nil {
			return "fail", errors.New("Webhook 连接失败")
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return "fail", fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		return "success", nil
	}
	return "out", nil
}

type queuedTask struct {
	ID, Tenant, Flow string
	Due              int64
	Body             json.RawMessage
}

func (s *Service) Accept(ctx context.Context, b []byte) error {
	var q queuedTask
	var j task
	if json.Unmarshal(b, &q) != nil || q.ID == "" || q.Tenant == "" || q.Flow == "" || json.Unmarshal(q.Body, &j) != nil || j.Flow != q.Flow || j.Frame.Message.TenantID != q.Tenant {
		return model.Permanent(errors.New("invalid flow task"))
	}
	return s.DB.WithContext(ctx).Exec("INSERT INTO rule_flow_timer(id,tenant_id,flow_id,due_at,body) VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING", q.ID, q.Tenant, q.Flow, q.Due, []byte(q.Body)).Error
}

// 外部动作先占位再发送。进程在发送后、记录结果前退出时无法判断对端是否执行，
// 保留异常轨迹供人工核对，避免再次控制现场设备。已记录结果的节点沿原分支继续。
func (s *Service) executeAction(ctx context.Context, p *Plan, n Node, f *Frame) (string, error) {
	if f.taskID == "" || n.Type == "action.alarm" {
		return s.act(ctx, p, n, f)
	}
	db := s.DB.WithContext(ctx)
	res := db.Exec(`UPDATE rule_flow_timer SET effects=effects||jsonb_build_object(?::text,'{}'::jsonb)
 WHERE id=? AND attempts=? AND completed_at=0 AND NOT jsonb_exists(effects,?)`, n.ID, f.taskID, f.attempt, n.ID)
	if res.Error != nil {
		return "", res.Error
	}
	if res.RowsAffected == 0 {
		var port, failure string
		if err := db.Raw(`SELECT COALESCE(effect->>'port',''),COALESCE(effect->>'error','')
 FROM (SELECT effects->?::text AS effect FROM rule_flow_timer WHERE id=? AND attempts=? AND completed_at=0) AS receipt`, n.ID, f.taskID, f.attempt).Row().Scan(&port, &failure); err != nil {
			return "", err
		}
		if port == "" {
			return "", errUncertainAction
		}
		if failure != "" {
			return port, errors.New(failure)
		}
		return port, nil
	}
	port, err := s.act(ctx, p, n, f)
	if port == "" {
		// 录证前置检查失败，尚未调用外部服务，允许下次重试。
		if e := db.Exec("UPDATE rule_flow_timer SET effects=effects-?::text WHERE id=? AND attempts=? AND completed_at=0", n.ID, f.taskID, f.attempt).Error; e != nil {
			return "", e
		}
		return "", err
	}
	var failure string
	if err != nil {
		failure = err.Error()
	}
	res = db.Exec(`UPDATE rule_flow_timer SET effects=effects||jsonb_build_object(?::text,jsonb_build_object('port',?::text,'error',?::text))
 WHERE id=? AND attempts=? AND completed_at=0`, n.ID, port, failure, f.taskID, f.attempt)
	if res.Error != nil {
		return "", res.Error
	}
	if res.RowsAffected == 0 {
		return "", errors.New("联动执行租约已过期")
	}
	return port, err
}
