package mqttadapter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// ErrAuthentication 表示 MQTT Broker 拒绝了当前凭据。
var ErrAuthentication = errors.New("MQTT broker rejected credentials")

// Probe 使用独立的 Clean Session 校验当前平台凭据，
// 既不会替换正在运行的订阅客户端，也不会发布设备数据。
func (c *Client) Probe(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.broker == "" || c.credentials == nil {
		return errors.New("MQTT probe configuration unavailable")
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	probe := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(c.broker).SetProtocolVersion(4).SetClientID("iot-probe-" + hex.EncodeToString(nonce[:])).SetCredentialsProvider(c.credentials).SetCleanSession(true).SetConnectRetry(false).SetAutoReconnect(false).SetConnectTimeout(5 * time.Second))
	defer probe.Disconnect(0)
	token := probe.Connect()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
	}
	if token.Error() != nil {
		if ack, ok := token.(*mqtt.ConnectToken); ok && (ack.ReturnCode() == 4 || ack.ReturnCode() == 5) {
			return ErrAuthentication
		}
		return token.Error()
	}
	return nil
}
