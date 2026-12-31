package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	TopicRaw             = "iot.raw.message"
	TopicParseFailed     = "iot.parse.failed"
	TopicPropertyReport  = "iot.property.report"
	TopicDeviceState     = "iot.device.state"
	TopicAlarmReported   = "iot.alarm.reported" // 每条已受理的告警上报（包含重复触发的活动告警）。
	TopicAlarmRaised     = "iot.alarm.raised"
	TopicAlarmRecovered  = "iot.alarm.recovered"
	TopicAlarmVerified   = "iot.alarm.verified"
	TopicAlarmConfirmed  = "iot.alarm.confirmed"
	TopicAlarmAIAnalysis = "iot.alarm.ai-analysis"
	TopicUIAction        = "iot.ui-action"
	// TopicDeviceBusiness 是按设备分区的内部标准消息流，同一设备的消息由单个处理器按流序消费。
	TopicDeviceBusiness = "iot.device.business"
)

// DeviceKey 生成按设备保序主题的分区键，租户长度前缀避免 ("a","bc") 与 ("ab","c") 碰撞。
func DeviceKey(tenant, device string) string {
	return strconv.Itoa(len(tenant)) + ":" + tenant + device
}

// DLQTopic 返回指定消费者组的死信主题名称。
func DLQTopic(group string) string { return "iot.dlq." + group }

// 平台消费者组名称（事件总线组名带 "iot-platform-" 前缀）。
const (
	GroupParser                     = "parser"
	GroupProcessor                  = "processor"
	GroupState                      = "state"
	GroupAlarmNotifications         = "alarm-notifications"
	GroupAlarmRecoveryNotifications = "alarm-recovery-notifications"
)

// ConsumerGroupSpec 定义单个平台事件总线消费者组、源主题及其对应死信主题。
// DeadLetterGroups 由 ConsumerGroupSpecs 派生，避免配置漂移。
type ConsumerGroupSpec struct {
	Group       string
	SourceTopic string
}

// ConsumerGroupSpecs 是平台所有消费者组的唯一权威清单。
var ConsumerGroupSpecs = []ConsumerGroupSpec{
	{Group: GroupParser, SourceTopic: TopicRaw},
	{Group: GroupProcessor, SourceTopic: TopicDeviceBusiness},
	{Group: GroupState, SourceTopic: TopicDeviceState},
	{Group: GroupAlarmNotifications, SourceTopic: TopicAlarmReported},
	{Group: GroupAlarmRecoveryNotifications, SourceTopic: TopicAlarmRecovered},
}

// DeadLetterGroups 映射允许查看与重放死信的消费者组及其唯一允许重放的目标主题。
var DeadLetterGroups = func() map[string]string {
	groups := make(map[string]string, len(ConsumerGroupSpecs))
	for _, spec := range ConsumerGroupSpecs {
		groups[spec.Group] = spec.SourceTopic
	}
	return groups
}()

// ErrRawConflict 表示同一消息 ID 被复用于不同内容的原始报文。
var ErrRawConflict error = Conflict("message id already exists with different content")

type RawMessage struct {
	MessageID         string            `json:"messageId"`
	Source            string            `json:"source"`
	TenantID          string            `json:"tenantId"`
	ProductID         string            `json:"productId"`
	DeviceID          string            `json:"deviceId"`
	DeviceName        string            `json:"deviceName,omitempty"`
	GatewayID         string            `json:"gatewayId,omitempty"`
	Protocol          string            `json:"protocol"`
	Transport         string            `json:"transport"`
	ReceivedAt        int64             `json:"receivedAt"`
	PayloadFormat     string            `json:"payloadFormat"`
	Payload           json.RawMessage   `json:"payload"`
	ClientID          string            `json:"clientId,omitempty"`
	RemoteAddress     string            `json:"remoteAddress,omitempty"`
	Headers           map[string]string `json:"headers,omitempty"`
	ParserVersion     string            `json:"parserVersion,omitempty"`
	ProtocolID        string            `json:"protocolId,omitempty"`
	ProtocolVersion   string            `json:"protocolVersion,omitempty"`
	PointTableVersion string            `json:"pointTableVersion,omitempty"`
	CollectorID       string            `json:"collectorId,omitempty"`
	Metadata          map[string]any    `json:"metadata,omitempty"`
}

func (m *RawMessage) Normalize(now time.Time) {
	if m.MessageID == "" {
		h := sha256.Sum256(fmt.Appendf(nil, "%s:%s:%d:%s", m.TenantID, m.DeviceID, now.UnixNano(), m.Payload))
		m.MessageID = "raw_" + hex.EncodeToString(h[:12])
	}
	if m.Source == "" {
		m.Source = "external-ingest"
	}
	if m.ReceivedAt == 0 {
		m.ReceivedAt = now.UnixMilli()
	}
	if m.PayloadFormat == "" {
		m.PayloadFormat = "json"
	}
}

func (m RawMessage) Validate() error {
	var missing []string
	if strings.TrimSpace(m.MessageID) == "" {
		missing = append(missing, "messageId")
	}
	if strings.TrimSpace(m.TenantID) == "" {
		missing = append(missing, "tenantId")
	}
	if strings.TrimSpace(m.ProductID) == "" {
		missing = append(missing, "productId")
	}
	if strings.TrimSpace(m.DeviceID) == "" {
		missing = append(missing, "deviceId")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required fields: %s", strings.Join(missing, ", "))
	}
	if len(m.Payload) == 0 {
		return errors.New("payload is required")
	}
	return nil
}

func (m RawMessage) PayloadHash() string {
	h := sha256.Sum256(m.Payload)
	return hex.EncodeToString(h[:])
}

// MaxRawPublishAttempts 限制单条已归档原始报文的自动入队重试上限。
// 重试从 30 秒起按指数退避，末次重试约在归档一天后；超限后保持归档并计为停滞（raw_publish_stalled），等待人工回放。
const MaxRawPublishAttempts = 12

type RawArchiveIndex struct {
	MessageID        string `json:"messageId"`
	TenantID         string `json:"tenantId"`
	ProductID        string `json:"productId"`
	DeviceID         string `json:"deviceId"`
	Protocol         string `json:"protocol"`
	PayloadFormat    string `json:"payloadFormat"`
	ObjectBucket     string `json:"objectBucket"`
	ObjectKey        string `json:"objectKey"`
	ObjectOffset     int64  `json:"objectOffset"`
	PayloadHash      string `json:"payloadHash"`
	PayloadSize      int    `json:"payloadSize"`
	ReceivedAt       int64  `json:"receivedAt"`
	ArchivedAt       int64  `json:"archivedAt"`
	PublishedAt      int64  `json:"publishedAt,omitempty"`
	PublishAttempts  int    `json:"publishAttempts,omitempty"`
	LastPublishError string `json:"lastPublishError,omitempty"`
	ParseAttemptedAt int64  `json:"parseAttemptedAt,omitempty"`
	ParseError       string `json:"parseError,omitempty"`
	// Parsed 和 ParsedMessageType 为 API 层补充的响应元数据，不持久化在归档索引表中。
	Parsed            bool   `json:"parsed,omitempty"`
	ParsedMessageType string `json:"parsedMessageType,omitempty"`
	Parser            string `json:"parser,omitempty"`
}

type MessageType string

const (
	PropertyReport MessageType = "PROPERTY_REPORT"
	EventReport    MessageType = "EVENT_REPORT"
	StateChange    MessageType = "STATE_CHANGE"
	AlarmReport    MessageType = "ALARM_REPORT"
	CommandReply   MessageType = "COMMAND_REPLY"
	LogReport      MessageType = "LOG_REPORT"
)

type StandardMessage struct {
	MessageID     string            `json:"messageId"`
	RawMessageID  string            `json:"rawMessageId"`
	TenantID      string            `json:"tenantId"`
	ProductID     string            `json:"productId"`
	DeviceID      string            `json:"deviceId"`
	MessageType   MessageType       `json:"messageType"`
	Timestamp     int64             `json:"timestamp"`
	Properties    map[string]any    `json:"properties,omitempty"`
	Event         map[string]any    `json:"event,omitempty"`
	Tags          map[string]string `json:"tags,omitempty"`
	Raw           map[string]any    `json:"raw,omitempty"`
	Parser        string            `json:"parser"`
	ParserVersion string            `json:"parserVersion"`
}

type DeviceState struct {
	// Version 为持久化记录的乐观并发版本号，不出现在 API 或缓存 JSON 中（由仓储直接从存储读取）。
	Version             int64  `json:"-"`
	TenantID            string `json:"tenantId"`
	ProductID           string `json:"productId"`
	DeviceID            string `json:"deviceId"`
	ConnectionStatus    string `json:"connectionStatus"`
	DataStatus          string `json:"dataStatus"`
	BusinessStatus      string `json:"businessStatus"`
	LastConnectAt       int64  `json:"lastConnectAt,omitempty"`
	LastDisconnectAt    int64  `json:"lastDisconnectAt,omitempty"`
	LastSeenAt          int64  `json:"lastSeenAt,omitempty"`
	LastMessageID       string `json:"lastMessageId,omitempty"`
	ReportIntervalSec   int64  `json:"reportIntervalSec"`
	OfflineToleranceSec int64  `json:"offlineToleranceSec"`
	OfflineAt           int64  `json:"offlineAt,omitempty"`
	OfflineRetryAt      int64  `json:"offlineRetryAt,omitempty"`
	OfflineDetectedAt   int64  `json:"offlineDetectedAt,omitempty"`
	StatusSource        string `json:"statusSource"`
	Reason              string `json:"reason,omitempty"`
}

// OfflineDeadline 返回设备持续静默后判定为离线的截止时间戳。
func (s DeviceState) OfflineDeadline() int64 {
	return s.LastSeenAt + (s.ReportIntervalSec+s.OfflineToleranceSec)*1000
}

// OfflineStatus 返回静默设备的业务状态：若底层连接仍保持打开，则仅标为疑似离线。
func (s DeviceState) OfflineStatus() string {
	if s.ConnectionStatus == "CONNECTED" {
		return "SUSPECTED_OFFLINE"
	}
	return "OFFLINE"
}

// OfflineCheckAt 返回离线扫描任务下次需检查该状态的时间戳；返回 0 表示无需变更（从未上报，或已按当前截止时间与连接状态标记为离线）。
// 存储层对其建索引，使离线扫描仅读取到期设备。
func (s DeviceState) OfflineCheckAt() int64 {
	if s.LastSeenAt == 0 {
		return 0
	}
	if s.StatusSource == "DEVICE_DISABLED" && s.BusinessStatus == "OFFLINE" {
		return 0
	}
	deadline := s.OfflineDeadline()
	if s.DataStatus == "SILENT" && (s.BusinessStatus == "ALARM" || s.BusinessStatus == s.OfflineStatus()) && s.OfflineAt == deadline {
		return s.OfflineRetryAt
	}
	return deadline
}
