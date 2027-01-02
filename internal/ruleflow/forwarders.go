package ruleflow

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/twmb/franz-go/pkg/kgo"

	"iot-platform/internal/netguard"
)

var reservedInternalKafkaTopics = map[string]bool{
	"fp.raw.ingest":   true,
	"fp.flow.jobs":    true,
	"fp.cmd.downlink": true,
	"fp.alarm.events": true,
	"fp.dlq":          true,
}

// ValidateKafkaTopic 校验目标 Kafka Topic 合法且不会写回平台内部控制/接入队列。
func ValidateKafkaTopic(topic string) error {
	t := strings.TrimSpace(topic)
	if t == "" || len(t) > 128 {
		return errors.New("Kafka Topic 长度须在 1–128 字符之间")
	}
	if reservedInternalKafkaTopics[t] || (strings.HasPrefix(t, "fp.") && !strings.HasPrefix(t, "fp.northbound.")) {
		return fmt.Errorf("禁止向平台内部保留 Kafka 主题 %q 投递数据", t)
	}
	for _, r := range t {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-') {
			return fmt.Errorf("Kafka Topic %q 仅允许字母、数字、点、下划线与连字符", t)
		}
	}
	return nil
}

// ValidateMQTTTopic 校验目标 MQTT Topic 合法且不会触发平台自身设备上行回环。
func ValidateMQTTTopic(topic string) error {
	t := strings.TrimSpace(topic)
	if t == "" || len(t) > 256 {
		return errors.New("MQTT Topic 长度须在 1–256 字符之间")
	}
	if strings.ContainsAny(t, "+#\x00\r\n") {
		return errors.New("MQTT 发布主题不能包含通配符 (+/#) 或控制字符")
	}
	norm := "/" + strings.TrimLeft(t, "/")
	for _, forbidden := range []string{
		"/iot/up/", "/iot/down/", "/iot/raw/", "/external/raw/", "/jetlinks/raw/",
		"/iot/device/", "/iot/alarm/",
	} {
		if strings.HasPrefix(norm, forbidden) || norm == strings.TrimSuffix(forbidden, "/") {
			return fmt.Errorf("禁止向平台内部设备通道 %q 发布数据，避免消息死循环", t)
		}
	}
	return nil
}

func validateBrokerEndpoint(hostPort string, devMode bool) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(hostPort))
	if err != nil || host == "" || port == "" {
		return fmt.Errorf("无效的 Broker 地址 %q（格式应为 host:port）", hostPort)
	}
	if devMode {
		return nil
	}
	if netguard.LocalHost(host) {
		return fmt.Errorf("生产模式下不允许连接本地回环地址 %q", host)
	}
	if ip, err := netip.ParseAddr(host); err == nil && !(netguard.Policy{}).AllowedAddr(ip) {
		return fmt.Errorf("目标 Broker 地址 %q 不在安全允许范围内", host)
	}
	return nil
}

func parseKafkaBrokers(raw string, devMode bool) ([]string, error) {
	parts := strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ';' || r == ' ' })
	if len(parts) == 0 {
		return nil, errors.New("未填写 Kafka Broker 地址")
	}
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		addr := strings.TrimSpace(p)
		if addr == "" {
			continue
		}
		if err := validateBrokerEndpoint(addr, devMode); err != nil {
			return nil, err
		}
		out = append(out, addr)
	}
	if len(out) == 0 {
		return nil, errors.New("未填写有效的 Kafka Broker 地址")
	}
	return out, nil
}

func validateMQTTBrokerURL(raw string, devMode bool) (string, error) {
	s := strings.TrimSpace(raw)
	if !strings.Contains(s, "://") {
		s = "tcp://" + s
	}
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "tcp" && u.Scheme != "ssl" && u.Scheme != "tls" && u.Scheme != "mqtt" && u.Scheme != "mqtts") {
		return "", errors.New("MQTT Broker 地址须使用 tcp:// 或 ssl:// 协议")
	}
	hostPort := u.Host
	if !strings.Contains(hostPort, ":") {
		if u.Scheme == "ssl" || u.Scheme == "tls" || u.Scheme == "mqtts" {
			hostPort += ":8883"
		} else {
			hostPort += ":1883"
		}
	}
	if err := validateBrokerEndpoint(hostPort, devMode); err != nil {
		return "", err
	}
	scheme := "tcp"
	if u.Scheme == "ssl" || u.Scheme == "tls" || u.Scheme == "mqtts" {
		scheme = "ssl"
	}
	return scheme + "://" + hostPort, nil
}

type forwarderPool struct {
	mu     sync.Mutex
	closed bool
	kafka  map[string]*kgo.Client
	mqtt   map[string]mqtt.Client
}

func (s *Service) publishExternalKafka(ctx context.Context, brokersRaw, topic, key string, payload []byte) error {
	brokers, err := parseKafkaBrokers(brokersRaw, s.DevMode)
	if err != nil {
		return err
	}
	poolKey := strings.Join(brokers, ",")
	s.forwarders.mu.Lock()
	if s.forwarders.closed {
		s.forwarders.mu.Unlock()
		return net.ErrClosed
	}
	if s.forwarders.kafka == nil {
		s.forwarders.kafka = map[string]*kgo.Client{}
	}
	client := s.forwarders.kafka[poolKey]
	if client == nil {
		if len(s.forwarders.kafka) >= 16 {
			for k, old := range s.forwarders.kafka {
				old.Close()
				delete(s.forwarders.kafka, k)
				break
			}
		}
		c, createErr := kgo.NewClient(
			kgo.SeedBrokers(brokers...),
			kgo.AllowAutoTopicCreation(),
			kgo.ProduceRequestTimeout(8*time.Second),
		)
		if createErr != nil {
			s.forwarders.mu.Unlock()
			return fmt.Errorf("创建 Kafka 客户端失败: %w", createErr)
		}
		client = c
		s.forwarders.kafka[poolKey] = client
	}
	s.forwarders.mu.Unlock()

	pubCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	res := client.ProduceSync(pubCtx, &kgo.Record{
		Topic: topic,
		Key:   []byte(key),
		Value: payload,
	})
	return res.FirstErr()
}

func (s *Service) publishExternalMQTT(ctx context.Context, brokerRaw, username, password, topic string, qos byte, retained bool, payload []byte) error {
	brokerURL, err := validateMQTTBrokerURL(brokerRaw, s.DevMode)
	if err != nil {
		return err
	}
	poolKey := brokerURL + "\x00" + username + "\x00" + password
	s.forwarders.mu.Lock()
	if s.forwarders.closed {
		s.forwarders.mu.Unlock()
		return net.ErrClosed
	}
	if s.forwarders.mqtt == nil {
		s.forwarders.mqtt = map[string]mqtt.Client{}
	}
	client := s.forwarders.mqtt[poolKey]
	if client == nil || !client.IsConnectionOpen() {
		s.forwarders.mu.Unlock()
		var nonce [6]byte
		_, _ = rand.Read(nonce[:])
		opts := mqtt.NewClientOptions().
			AddBroker(brokerURL).
			SetClientID("fp-flow-" + hex.EncodeToString(nonce[:])).
			SetCleanSession(true).
			SetAutoReconnect(true).
			SetConnectTimeout(5 * time.Second).
			SetWriteTimeout(5 * time.Second)
		if username != "" {
			opts.SetUsername(username)
			opts.SetPassword(password)
		}
		c := mqtt.NewClient(opts)

		tok := c.Connect()
		select {
		case <-ctx.Done():
			c.Disconnect(0)
			return ctx.Err()
		case <-tok.Done():
		}
		if tok.Error() != nil {
			c.Disconnect(0)
			return fmt.Errorf("连接外部 MQTT Broker 失败: %w", tok.Error())
		}

		// 连接建立期间其他请求也可能已入池，必须在同一把锁下重新检查连接和容量。
		s.forwarders.mu.Lock()
		if s.forwarders.closed {
			s.forwarders.mu.Unlock()
			c.Disconnect(0)
			return net.ErrClosed
		}
		old := s.forwarders.mqtt[poolKey]
		if old != nil && old.IsConnectionOpen() {
			client, old = old, c
		} else {
			if old == nil && len(s.forwarders.mqtt) >= 16 {
				for k, evicted := range s.forwarders.mqtt {
					old = evicted
					delete(s.forwarders.mqtt, k)
					break
				}
			}
			s.forwarders.mqtt[poolKey] = c
			client = c
		}
		s.forwarders.mu.Unlock()
		if old != nil {
			old.Disconnect(50)
		}
	} else {
		s.forwarders.mu.Unlock()
	}

	pubTok := client.Publish(topic, qos, retained, payload)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-pubTok.Done():
		return pubTok.Error()
	}
}

// Close 释放所有外部 Kafka / MQTT 转发连接池。
func (s *Service) Close() {
	s.forwarders.mu.Lock()
	defer s.forwarders.mu.Unlock()
	s.forwarders.closed = true
	for k, c := range s.forwarders.kafka {
		c.Close()
		delete(s.forwarders.kafka, k)
	}
	for k, c := range s.forwarders.mqtt {
		c.Disconnect(100)
		delete(s.forwarders.mqtt, k)
	}
}
