package platformapp

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5"
	"iot-platform/internal/model"
	"iot-platform/internal/ruleflow"
	"strconv"
	"time"
)

func (a *app) startFlows() {
	if a.postgresRepo == nil {
		return
	}
	if !a.plugins.Enabled("rule-flow") || !a.cfg.API() && !a.cfg.Process() {
		if a.plane != nil {
			a.runBg(func() { a.listenConfig(nil) })
		}
		return
	}
	s := &ruleflow.Service{MaxNodes: a.cfg.MaxNodes, MaxHops: a.cfg.MaxHops, DevMode: a.cfg.DevMode, Engine: a.engine, DB: a.postgresRepo.DB(), Command: a.flowCommand}
	a.closers = append(a.closers, s.Close)
	if a.plane != nil {
		s.Cache = a.plane.cache
		s.WriteTrace = a.plane.history.WriteTrace
		s.ReadTraces = a.plane.history.Traces
	}
	a.every(500*time.Millisecond, func() {
		if e := s.SyncShadows(a.ctx); e != nil {
			a.log.Warn("sync spatial state", "error", e)
		}
	})
	s.Send = func(ctx context.Context, c ruleflow.Config, f ruleflow.Frame) error {
		if c.Mode != "MQTT" && c.Mode != "KAFKA" {
			return a.api.SendFlowOutput(ctx, c, f)
		}
		b, e := json.Marshal(f.OutboundPayload(c.Envelope))
		if e != nil {
			return e
		}
		tenant := f.Message.TenantID
		if c.Mode == "MQTT" {
			if a.mqttClient == nil {
				return errors.New("平台默认 MQTT 服务未启用，请在节点中填写外部 MQTT Broker 地址")
			}
			topic := c.Topic
			if topic == "" {
				topic = "fp/northbound/" + tenant + "/" + c.URL
			}
			qos := byte(0)
			if c.QoS == 1 {
				qos = 1
			}
			return a.mqttClient.Publish(ctx, topic, b, qos, c.Retained)
		}
		if c.Mode == "KAFKA" {
			if a.plane == nil {
				return errors.New("单机模式未启用内置 Kafka，请在节点中填写外部 Kafka Brokers 地址")
			}
			topic := c.Topic
			if topic == "" {
				topic = "fp.northbound." + tenant + "." + c.URL
			}
			key := c.KeyTemplate
			if key == "" {
				key = model.DeviceKey(tenant, f.Message.DeviceID)
			}
			return a.plane.stream.Send(ctx, topic, key, b)
		}
		return errors.New("桥接服务未启用")
	}
	s.OnTrace = func(tenant string, tr ruleflow.Trace) {
		if a.api != nil {
			a.api.PublishNodeREDTrace(tenant, tr)
		}
	}
	a.api.Flows = s
	a.plugins.RegisterModule(s)
	fatal(a.log, "load rule flows", s.Reload(a.ctx))
	a.every(15*time.Second, func() {
		if err := s.Reload(a.ctx); err != nil {
			a.log.Warn("refresh flows", "error", err)
		}
	})
	a.runBg(func() { a.listenConfig(s) })
	a.engine.OnTelemetry = func(ctx context.Context, m model.StandardMessage) error {
		return s.Dispatch(ctx, m, "trigger.telemetry", "", "", 0)
	}
	a.engine.OnState = func(ctx context.Context, v model.DeviceState) error {
		return s.Dispatch(ctx, model.StandardMessage{TenantID: v.TenantID, ProductID: v.ProductID, DeviceID: v.DeviceID, MessageID: v.LastMessageID + "_" + v.BusinessStatus + "_" + strconv.FormatInt(v.Version, 10), Timestamp: v.LastSeenAt, Properties: map[string]any{"businessStatus": v.BusinessStatus, "connectionStatus": v.ConnectionStatus}}, "trigger.device_state", v.BusinessStatus, "", 0)
	}
	if a.cfg.Process() {
		for _, topic := range []string{model.TopicAlarmRaised, model.TopicAlarmConfirmed, model.TopicAlarmVerified, model.TopicAlarmRecovered} {
			fatal(a.log, "subscribe flow events", a.bus.Subscribe(a.ctx, topic, "flow-"+topic, func(ctx context.Context, b []byte) error {
				var alarm model.Alarm
				if err := json.Unmarshal(b, &alarm); err != nil {
					return model.Permanent(err)
				}
				event := alarm.Status
				if topic == model.TopicAlarmVerified {
					event = "VERIFIED"
				}
				hops, _ := alarm.Details["flowHopCount"].(float64)
				props := map[string]any{
					"alarmStatus":  alarm.Status,
					"alarmType":    alarm.AlarmType,
					"alarmLevel":   alarm.AlarmLevel,
					"alarmContent": alarm.Content,
					"triggerCount": float64(alarm.TriggerCount),
					"ruleId":       alarm.RuleID,
				}
				return s.Dispatch(ctx, model.StandardMessage{TenantID: alarm.TenantID, DeviceID: alarm.DeviceID, MessageID: alarm.ID + "_" + event, Timestamp: alarm.LastTriggeredAt, Properties: props}, "trigger.alarm_event", event, alarm.ID, int(hops))
			}))
		}
	}
	if a.cfg.API() {
		fatal(a.log, "subscribe flow jobs", a.bus.Subscribe(a.ctx, "fp.flow.jobs", "flow-jobs", s.Accept))
	}
}
func (a *app) startFlowWorkers() {
	s := a.api.Flows
	if s == nil {
		return
	}
	if a.cfg.API() {
		for range max(1, a.cfg.FlowWorkers) {
			a.runBg(func() { s.Run(a.ctx) })
		}
	}
	if a.cfg.Process() {
		a.engine.RunSingleton(a.ctx, "flow-cron", time.Minute, s.Schedule)
	}
}
func (a *app) listenConfig(s *ruleflow.Service) {
	for a.ctx.Err() == nil {
		conn, err := pgx.Connect(a.ctx, a.cfg.PostgresDSN)
		if err == nil {
			_, err = conn.Exec(a.ctx, "LISTEN fp_config")
			for err == nil {
				n, e := conn.WaitForNotification(a.ctx)
				if e != nil {
					break
				}
				a.engine.RulesChanged(n.Payload)
				a.engine.ProtocolsChanged(n.Payload)
				if s == nil {
					continue
				}
				if e = s.Reload(a.ctx); e != nil {
					a.log.Warn("reload flows", "error", e)
				}
			}
			conn.Close(context.Background())
		}
		select {
		case <-a.ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}
