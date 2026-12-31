package mqttadapter

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"iot-platform/internal/durablequeue"
	"iot-platform/internal/model"
	"strings"
	"time"
)

type ingressHandler func(context.Context, string, []byte) error
type rejected struct{ error }

// Reject 显式标记永久性校验或鉴权失败。
// 未知错误（包括存储或网络故障）默认仍视为可重试。
func Reject(err error) error {
	if err == nil {
		return nil
	}
	return rejected{err}
}
func permanent(err error) bool {
	var r rejected
	return errors.As(err, &r) || errors.Is(err, model.ErrRawConflict) || errors.Is(err, model.ErrPermanent)
}
func ingressID(topic string, payload []byte) string {
	return fmt.Sprintf("mqtt_%x", sha256.Sum256(append([]byte(topic+"\x00"), payload...)))
}
func route(topic string) string {
	switch {
	case strings.HasPrefix(topic, "/iot/up/"):
		return "standard"
	case strings.HasPrefix(topic, "/external/raw/"), strings.HasPrefix(topic, "/iot/raw/"), strings.HasPrefix(topic, "/jetlinks/raw/"):
		return "raw"
	case strings.HasPrefix(topic, "/iot/device/state/"):
		return "state"
	default:
		return ""
	}
}
func (c *Client) register(kind string, topics []string, handler ingressHandler) error {
	c.routeMu.Lock()
	c.routes[kind] = handler
	filters := map[string]byte{}
	for _, topic := range topics {
		if c.shared {
			topic = "$share/firepulse/" + topic
		}
		c.filters[topic] = 1
		filters[topic] = 1
	}
	c.routeMu.Unlock()
	token := c.client.SubscribeMultiple(filters, func(_ mqtt.Client, m mqtt.Message) { c.receive(m) })
	if !token.WaitTimeout(10 * time.Second) {
		return errors.New("MQTT subscription timeout")
	}
	if err := token.Error(); err != nil {
		return err
	}
	c.routeMu.RLock()
	c.subscribed.Store(int64(len(c.filters)))
	c.routeMu.RUnlock()
	return nil
}
func (c *Client) resubscribe(client mqtt.Client) {
	c.routeMu.RLock()
	filters := map[string]byte{}
	for k, v := range c.filters {
		filters[k] = v
	}
	c.routeMu.RUnlock()
	if len(filters) == 0 {
		return
	}
	token := client.SubscribeMultiple(filters, func(_ mqtt.Client, m mqtt.Message) { c.receive(m) })
	if !token.WaitTimeout(10*time.Second) || token.Error() != nil {
		c.logger().Error("MQTT resubscription failed")
		c.subscribed.Store(0)
		c.retryConnection()
		return
	}
	c.subscribed.Store(int64(len(filters)))
}
func (c *Client) receive(m mqtt.Message) {
	if c.ctx.Err() != nil {
		return
	}
	reason := ""
	switch {
	case route(m.Topic()) == "":
		reason = "unknown_topic"
	case len(m.Payload()) > 128<<10:
		reason = "payload_too_large"
	case len(m.Payload()) == 0 && applyStateTopicIdentity(m.Topic(), &model.DeviceState{}) == nil:
		// 空的 retained 发布（容量清理）用于清除状态快照，在线订阅者同样会收到。
		// 它不携带有效状态，因此既不摄入也不隔离，避免后续重复消息导致持续失败和就绪异常。
		c.logger().Debug("MQTT device state clear ignored", "topic", m.Topic())
		m.Ack()
		return
	case m.Retained():
		if applyStateTopicIdentity(m.Topic(), &model.DeviceState{}) == nil {
			// 平台会为实时订阅者发布 retained 状态；重订阅时会重放这些快照，
			// 不得将其当作新的设备上报摄入，也不应在启动时为每台历史设备打印告警日志。
			c.logger().Debug("MQTT retained device state snapshot ignored", "topic", m.Topic())
			m.Ack()
			return
		}
		reason = "retained"
	}
	if reason != "" {
		c.logger().Warn("MQTT ingress rejected", "topic", m.Topic(), "reason", reason)
		m.Ack()
		return
	}
	if c.shared {
		err := c.handle(m.Topic(), m.Payload(), time.Now().UnixMilli())
		if err == nil || permanent(err) {
			m.Ack()
		} else {
			c.logger().Warn("MQTT submission failed", "error", err)
			c.retryConnection()
		}
		return
	}
	if c.inbox != nil {
		// Paho v1 的 ACK 闭包绑定于本次投递回调所属连接。
		// 保持回调存活直至完成 fsync + ACK：回调返回后，路由层可能在断连/重连时关闭其 ACK 通道。
		// 实际业务处理仍在持久化队列的并行分片上异步执行。
		c.persist(m)
		return
	}
	// 保留旧版内嵌/测试构造函数的语义。生产环境使用上方的持久化路径，
	// 这些后台 Worker 不会向已关闭的 Paho 会话发送异步 ACK。
	topic, payload, at := m.Topic(), append([]byte(nil), m.Payload()...), time.Now().UnixMilli()
	c.enqueue(topic, func() {
		if err := c.handle(topic, payload, at); err != nil {
			c.logger().Warn("non-durable MQTT handler failed", "topic", topic, "error", err)
		}
	})
}

// persist 仅在消息持久化写入收件箱后才进行确认。
func (c *Client) persist(m mqtt.Message) {
	if err := c.inbox.put(m.Topic(), m.Payload()); err != nil {
		if errors.Is(err, durablequeue.ErrQuarantined) {
			c.logger().Warn("MQTT message is quarantined; acknowledging to avoid reconnect loop", "topic", m.Topic(), "error", err)
			m.Ack()
			return
		}
		c.logger().Error("MQTT durable receive failed; no acknowledgement", "topic", m.Topic(), "error", err)
		c.retryConnection()
		return
	}
	m.Ack()
}

type receptionKey struct{}

// ReceivedAt 返回首次持久化传输接收时间，与后续重试的处理时间无关，仅由 MQTT 适配器写入。
func ReceivedAt(ctx context.Context) int64 { v, _ := ctx.Value(receptionKey{}).(int64); return v }
func (c *Client) handle(topic string, payload []byte, receivedAt int64) error {
	c.routeMu.RLock()
	handler := c.routes[route(topic)]
	c.routeMu.RUnlock()
	if handler == nil {
		return errors.New("MQTT ingress handler not registered yet")
	}
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	return handler(context.WithValue(ctx, receptionKey{}, receivedAt), topic, payload)
}
func (c *Client) pause(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-c.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func (c *Client) retryConnection() {
	if !c.reconnecting.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer c.reconnecting.Store(false)
		if !c.pause(time.Second) {
			return
		}
		// 主动令读操作超时，以进入 Paho 的常规断连处理路径。
		// Paho 会吞掉本地 Close 错误，而 Disconnect()+Connect() 可能与清理过程重叠；
		// 读超时能够稳定触发其重连状态机。
		c.connMu.Lock()
		if c.conn != nil {
			_ = c.conn.SetReadDeadline(time.Now())
		}
		c.connMu.Unlock()
	}()
}
