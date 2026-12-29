// Package protocolsdk 提供极简、零依赖的 Go SDK，用于为物联网消防平台编写
// 类 JetLinks 风格的设备协议包。
//
// 协议包需实现 Protocol 接口（以及可选的 IngressHandler、CommandEncoder、
// OperationSampler 接口），并在 main 中调用 protocolsdk.Serve(proto)。
package protocolsdk

import "encoding/json"

// PropertyDef 描述产品物模型中的单个遥测属性。
type PropertyDef struct {
	Code        string   `json:"code"`
	Name        string   `json:"name"`
	Type        string   `json:"type"` // number | boolean | string | integer
	Unit        string   `json:"unit,omitempty"`
	Min         *float64 `json:"min,omitempty"`
	Max         *float64 `json:"max,omitempty"`
	Description string   `json:"description,omitempty"`
}

// EventDef 描述使用本协议的设备上报的事件。
type EventDef struct {
	Code        string        `json:"code"`
	Name        string        `json:"name"`
	Description string        `json:"description,omitempty"`
	Fields      []PropertyDef `json:"fields,omitempty"`
}

// CommandDef 描述本协议支持的下行指令。
type CommandDef struct {
	Code        string        `json:"code"`
	Name        string        `json:"name"`
	Description string        `json:"description,omitempty"`
	Params      []PropertyDef `json:"params,omitempty"`
}

// ListenerDefaults 为绑定该协议包的产品提供默认 TCP/UDP 监听参数建议。
type ListenerDefaults struct {
	Network        string `json:"network,omitempty"` // tcp | udp
	DefaultPort    int    `json:"defaultPort,omitempty"`
	IdleTimeoutSec int    `json:"idleTimeoutSec,omitempty"`
	FrameMaxBytes  int    `json:"frameMaxBytes,omitempty"`
}

// Metadata 由协议包自声明，并由绑定该协议包的产品自动继承。
type Metadata struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	Version         string            `json:"version"`
	Description     string            `json:"description,omitempty"`
	Transport       string            `json:"transport"`                // MQTT | HTTP | TCP | UDP
	PayloadFormat   string            `json:"payloadFormat"`            // json | hex | text
	DeviceCategory  string            `json:"deviceCategory,omitempty"` // 例如 smoke_detector、water_pressure、electrical_fire
	Properties      []PropertyDef     `json:"properties,omitempty"`
	Events          []EventDef        `json:"events,omitempty"`
	Commands        []CommandDef      `json:"commands,omitempty"`
	DefaultListener *ListenerDefaults `json:"defaultListener,omitempty"`
	FaultCodes      map[string]string `json:"faultCodes,omitempty"`
}

// Context 向 Decode/Ingress/Encode 传递原始报文与会话元数据。
type Context struct {
	TenantID   string            `json:"tenantId,omitempty"`
	ProductID  string            `json:"productId,omitempty"`
	DeviceID   string            `json:"deviceId,omitempty"`
	MessageID  string            `json:"messageId,omitempty"`
	Topic      string            `json:"topic,omitempty"`
	ReceivedAt int64             `json:"receivedAt,omitempty"`
	Now        int64             `json:"now,omitempty"`
	State      json.RawMessage   `json:"state,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
}

// Message 是 Decode 输出的标准归一化消息。
type Message struct {
	MessageType string         `json:"messageType,omitempty"` // PROPERTY_REPORT | ALARM_REPORT | EVENT_REPORT | STATE_CHANGE | COMMAND_REPLY | HEARTBEAT
	DeviceID    string         `json:"deviceId,omitempty"`
	Timestamp   int64          `json:"timestamp,omitempty"`
	Properties  map[string]any `json:"properties,omitempty"`
	Event       map[string]any `json:"event,omitempty"`
	Alarm       map[string]any `json:"alarm,omitempty"`
	Tags        map[string]any `json:"tags,omitempty"`
}

// Child 表示从网关接入帧中拆分出的子设备帧。
type Child struct {
	Address string `json:"address"`
	Type    string `json:"type,omitempty"`
	Name    string `json:"name,omitempty"`
	Payload []byte `json:"-"`
}

// Frame 表示 TCP/UDP 流分帧（Ingress）或下行指令编码（Encode）的结果。
type Frame struct {
	Consumed      int             `json:"consumed,omitempty"`
	NeedMore      bool            `json:"needMore,omitempty"`
	Skip          bool            `json:"skip,omitempty"`
	DeviceID      string          `json:"deviceId,omitempty"`
	DeviceName    string          `json:"deviceName,omitempty"`
	Reply         []byte          `json:"-"`
	State         json.RawMessage `json:"state,omitempty"`
	CorrelationID string          `json:"correlationId,omitempty"`
	Children      []Child         `json:"-"`
}

// Command 表示传递给 CommandEncoder.Encode 的下行控制指令。
type Command struct {
	DeviceID string         `json:"deviceId,omitempty"`
	Name     string         `json:"name,omitempty"`
	Params   map[string]any `json:"params,omitempty"`
}

// Sample 是协议包上传时执行的内置解码校验样例。
type Sample struct {
	Name               string         `json:"name"`
	Payload            any            `json:"payload"` // JSON 对象/字符串，或二进制载荷对应的十六进制字符串
	PayloadFormat      string         `json:"payloadFormat,omitempty"`
	DeviceID           string         `json:"deviceId,omitempty"`
	ExpectedType       string         `json:"expectedType,omitempty"`
	ExpectedProperties map[string]any `json:"expectedProperties,omitempty"`
}

// OperationSample 是协议包上传时执行的内置 ingress/encode 校验样例。
type OperationSample struct {
	Name            string         `json:"name"`
	Operation       string         `json:"operation"` // ingress | encode
	Data            string         `json:"data,omitempty"`
	Command         map[string]any `json:"command,omitempty"`
	ExpectedDevice  string         `json:"expectedDeviceId,omitempty"`
	ExpectedConsume int            `json:"expectedConsumed,omitempty"`
	ExpectedReply   string         `json:"expectedReply,omitempty"`
}

// Protocol 是所有 Go 协议包必须实现的核心接口。
type Protocol interface {
	Meta() Metadata
	Decode(raw []byte, ctx Context) (Message, error)
	Samples() []Sample
}

// IngressHandler 是可选接口，用于 TCP/UDP 流分帧与设备身份识别。
type IngressHandler interface {
	Ingress(buf []byte, ctx Context) (Frame, error)
}

// CommandEncoder 是可选接口，用于将下行设备指令编码为报文帧。
type CommandEncoder interface {
	Encode(cmd Command, ctx Context) (Frame, error)
}

// OperationSampler 是可选接口，用于提供 ingress/encode 校验样例。
type OperationSampler interface {
	OperationSamples() []OperationSample
}
