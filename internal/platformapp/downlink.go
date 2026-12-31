package platformapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/protocolruntime"
	"time"
)

type downlink struct{ app *app }
type command struct {
	Tenant, Device, Profile, Owner string
	Until                          int64
	Data                           map[string]any
}
type receipt struct {
	Value map[string]any
	Error string
}

func (d downlink) Command(ctx context.Context, t, profile, id string, data map[string]any) (map[string]any, error) {
	a := d.app
	dev, e := a.engine.Repo.GetManagedDevice(ctx, t, id)
	if e != nil {
		return nil, e
	}
	if dev.Status != "ENABLED" {
		return nil, errors.New("设备已停用")
	}
	target := id
	if dev.GatewayID != "" {
		target = dev.GatewayID
	}
	cache := a.plane.cache
	owner, e := cache.Get(ctx, "fp:conn:"+model.DeviceKey(t, target)).Result()
	if e != nil || owner == "" {
		return nil, protocolruntime.ErrListenerNotLocal
	}
	key := idgen.Prefixed("cmd")
	b, e := json.Marshal(command{t, id, profile, owner, time.Now().Add(25 * time.Second).UnixMilli(), data})
	if e != nil {
		return nil, e
	}
	// Only an opaque one-use request ID is transported. The target must own
	// the live connection and atomically claim the expiring command.
	if e = cache.Set(ctx, "fp:request:"+key, b, 25*time.Second).Err(); e != nil {
		return nil, e
	}
	if e = a.plane.stream.Send(ctx, "fp.cmd.downlink", owner, []byte(key)); e != nil {
		return nil, e
	}
	reply, e := cache.BLPop(ctx, 28*time.Second, "fp:reply:"+key).Result()
	if e != nil {
		return nil, fmt.Errorf("未收到设备回执: %w", e)
	}
	var res receipt
	if e = json.Unmarshal([]byte(reply[1]), &res); e != nil {
		return nil, e
	}
	if res.Error != "" {
		return nil, errors.New(res.Error)
	}
	return res.Value, nil
}
func (a *app) listenDownlink() {
	c, e := kgo.NewClient(kgo.SeedBrokers(a.cfg.Brokers...), kgo.ConsumeTopics("fp.cmd.downlink"), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	if e != nil {
		a.log.Error("command consumer", "error", e)
		a.cancel()
		return
	}
	defer c.Close()
	sem := make(chan struct{}, 32)
	for a.ctx.Err() == nil {
		f := c.PollFetches(a.ctx)
		f.EachRecord(func(r *kgo.Record) {
			if string(r.Key) != a.cfg.InstanceID || len(r.Value) > 96 {
				return
			}
			key := string(r.Value)
			cache := a.plane.cache
			b, e := cache.GetDel(a.ctx, "fp:request:"+key).Bytes()
			if e != nil {
				return
			}
			var q command
			if json.Unmarshal(b, &q) != nil || q.Owner != a.cfg.InstanceID || q.Until <= time.Now().UnixMilli() {
				return
			}
			select {
			case sem <- struct{}{}:
			case <-a.ctx.Done():
				return
			}
			a.runBg(func() {
				defer func() { <-sem }()
				ctx, cancel := context.WithDeadline(a.ctx, time.UnixMilli(q.Until))
				defer cancel()
				v, e := a.protocolListeners.Command(ctx, q.Tenant, q.Profile, q.Device, q.Data)
				res := receipt{Value: v}
				if e != nil {
					res.Error = e.Error()
				}
				payload, _ := json.Marshal(res)
				pipe := cache.TxPipeline()
				pipe.RPush(a.ctx, "fp:reply:"+key, payload)
				pipe.Expire(a.ctx, "fp:reply:"+key, time.Minute)
				if _, e = pipe.Exec(a.ctx); e != nil {
					a.log.Warn("command reply", "error", e)
				}
			})
		})
	}
}
func (a *app) flowCommand(ctx context.Context, t, id string, q model.DeviceCommand) (model.DeviceCommand, error) {
	d, err := a.engine.Repo.GetManagedDevice(ctx, t, id)
	if err != nil {
		return q, err
	}
	if d.Status != "ENABLED" || d.MaintenanceUntil > time.Now().UnixMilli() {
		return q, errors.New("目标设备已停用或处于检修期")
	}
	if d.Connector == "MQTT" {
		return a.api.Onboarding().SendCommand(ctx, t, id, q)
	}
	profile := d.ConnectorProfileID
	if profile == "" {
		p, e := a.engine.Repo.GetProduct(ctx, t, d.ProductID)
		if e != nil {
			return q, e
		}
		if listener, ok := p.ListenerProfile(); ok {
			profile = listener.ID
		}
	}
	if profile == "" {
		return q, errors.New("目标设备未绑定监听器")
	}
	data := map[string]any{"type": q.Type, "data": q.Data, "requestId": q.ID}
	if a.plane != nil {
		q.Reply, err = (downlink{a}).Command(ctx, t, profile, id, data)
	} else if a.protocolListeners != nil {
		q.Reply, err = a.protocolListeners.Command(ctx, t, profile, id, data)
	} else {
		err = protocolruntime.ErrListenerNotLocal
	}
	return q, err
}
