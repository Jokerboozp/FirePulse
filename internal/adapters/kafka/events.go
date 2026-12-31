package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
	"log/slog"
	"time"
)

const FlowJobs = "fp.flow.jobs"
const alarms = "fp.alarm.events"

// Events leaves control-plane jobs on PG Bus. Each alarm subscriber has an
// independent offset, even when several event kinds share one physical topic.
type Events struct {
	ports.EventBus
	Stream  *Stream
	Brokers []string
	Start   func(func())
	Log     *slog.Logger
}

func topicFor(topic string) string {
	switch topic {
	case model.TopicAlarmReported, model.TopicAlarmRaised, model.TopicAlarmRecovered, model.TopicAlarmConfirmed, model.TopicAlarmVerified:
		return alarms
	case FlowJobs:
		return FlowJobs
	}
	return ""
}
func (e *Events) Publish(ctx context.Context, topic, key string, b []byte) error {
	physical := topicFor(topic)
	if physical == "" {
		return e.EventBus.Publish(ctx, topic, key, b)
	}
	if physical == alarms {
		var a struct {
			Tenant string `json:"tenantId"`
			Device string `json:"deviceId"`
		}
		if err := json.Unmarshal(b, &a); err != nil {
			return err
		}
		key = a.Tenant + ":" + a.Device
	}
	return e.Stream.client.ProduceSync(ctx, &kgo.Record{Topic: physical, Key: []byte(key), Value: b, Headers: []kgo.RecordHeader{{Key: "event", Value: []byte(topic)}}}).FirstErr()
}
func (e *Events) Subscribe(ctx context.Context, topic, group string, h ports.Handler) error {
	physical := topicFor(topic)
	if physical == "" {
		return e.EventBus.Subscribe(ctx, topic, group, h)
	}
	c, err := kgo.NewClient(kgo.SeedBrokers(e.Brokers...), kgo.ConsumeTopics(physical), kgo.ConsumerGroup("fp-"+group), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	if err != nil {
		return err
	}
	e.Start(func() {
		defer c.CloseAllowingRebalance()
		for ctx.Err() == nil {
			records := c.PollRecords(ctx, 32).Records()
			for _, r := range records {
				if len(r.Headers) == 0 || string(r.Headers[0].Value) != topic {
					continue
				}
				for attempt := 0; ctx.Err() == nil; attempt++ {
					err := h(ctx, r.Value)
					if err == nil {
						break
					}
					if errors.Is(err, model.ErrPermanent) || attempt >= 5 {
						if err = e.Stream.Send(ctx, "fp.dlq", string(r.Key), r.Value); err == nil {
							break
						}
					}
					e.Log.Warn("retry event", "topic", topic, "error", err)
					select {
					case <-ctx.Done():
						return
					case <-time.After(time.Second):
					}
				}
			}
			if len(records) > 0 {
				commitCtx, commitCancel := context.WithTimeout(ctx, 5*time.Second)
				err := c.CommitRecords(commitCtx, records...)
				commitCancel()
				if err != nil {
					e.Log.Warn("event offset", "topic", topic, "error", err)
				}
			}
			c.AllowRebalance()
		}
	})
	return nil
}
func (e *Events) Health(ctx context.Context) error {
	if err := e.Stream.client.Ping(ctx); err != nil {
		return fmt.Errorf("Kafka: %w", err)
	}
	return e.EventBus.Health(ctx)
}
