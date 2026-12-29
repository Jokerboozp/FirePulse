// Package notify 通过租户配置的通知渠道（SMTP、企业微信、钉钉、飞书机器人、
// 签名 Webhook 及短信/语音网关）向人员发送消防告警通知，支持分级升级并在告警处理后停止升级。
// 该包独立于运维监控体系。
package notify

import (
	"context"
	"errors"
)

const (
	ChannelSMTP     = "smtp"
	ChannelWeCom    = "wecom"
	ChannelDingTalk = "dingtalk"
	ChannelFeishu   = "feishu"
	ChannelWebhook  = "webhook"
	ChannelSMS      = "sms"
	ChannelVoice    = "voice"

	KindTrigger  = "trigger"
	KindRecovery = "recovery"

	StatusPending   = "PENDING"
	StatusSending   = "SENDING"
	StatusSent      = "SENT"
	StatusFailed    = "FAILED"
	StatusCancelled = "CANCELLED"
)

var (
	ErrNotFound = errors.New("notification resource not found")
	ErrConflict = errors.New("notification resource changed or is still referenced")
)

// Channel 表示通知发送渠道。敏感凭据（机器人或 Webhook 地址、签名密钥、SMTP 密码）加密存储且永不回传。
type Channel struct {
	ID        string        `json:"id"`
	TenantID  string        `json:"tenantId"`
	Name      string        `json:"name"`
	Type      string        `json:"type"`
	Enabled   bool          `json:"enabled"`
	Config    ChannelConfig `json:"config"`
	SecretSet bool          `json:"secretSet"`
	Version   int64         `json:"version"`
	UpdatedAt int64         `json:"updatedAt"`
}

// ChannelConfig 保存面向管理员展示的非敏感渠道配置。
type ChannelConfig struct {
	// URLHint 为机器人或 Webhook 地址的协议与主机提示。
	URLHint string `json:"urlHint,omitempty"`
	// SMTP 配置项。
	Host     string `json:"host,omitempty"`
	Port     int    `json:"port,omitempty"`
	Security string `json:"security,omitempty"` // 加密方式：starttls、tls 或 none
	Username string `json:"username,omitempty"`
	From     string `json:"from,omitempty"`
	// 短信/语音网关的 HTTP 模板配置。
	Method       string `json:"method,omitempty"`
	ContentType  string `json:"contentType,omitempty"`
	BodyTemplate string `json:"bodyTemplate,omitempty"`
	AuthHeader   string `json:"authHeader,omitempty"`
}

// ChannelSecret 作为整体加密存储的渠道凭据。
type ChannelSecret struct {
	URL        string `json:"url,omitempty"`
	SignSecret string `json:"signSecret,omitempty"`
	Password   string `json:"password,omitempty"`
	AuthToken  string `json:"authToken,omitempty"`
}

// Policy 定义告警筛选条件及其分级通知策略。
type Policy struct {
	ID             string   `json:"id"`
	TenantID       string   `json:"tenantId"`
	Name           string   `json:"name"`
	Enabled        bool     `json:"enabled"`
	Levels         []string `json:"levels"`
	AlarmTypes     []string `json:"alarmTypes"`
	ProductIDs     []string `json:"productIds"`
	NotifyRecovery bool     `json:"notifyRecovery"`
	QuietStart     string   `json:"quietStart,omitempty"`
	QuietEnd       string   `json:"quietEnd,omitempty"`
	Stages         []Stage  `json:"stages"`
	Version        int64    `json:"version"`
	UpdatedAt      int64    `json:"updatedAt"`
}

// Stage 表示单级升级通知。第 0 级立即发送；后续级别仅在告警仍未确认时于 DelaySeconds 后发送。
type Stage struct {
	DelaySeconds int      `json:"delaySeconds"`
	ChannelIDs   []string `json:"channelIds"`
	Users        []string `json:"users"`
	Roles        []string `json:"roles"`
	Emails       []string `json:"emails"`
	Mobiles      []string `json:"mobiles"`
}

// Task 表示某条告警在某个分级通过单个渠道的一次投递任务。
type Task struct {
	RetryCount int      `json:"retryCount"`
	RetriedBy  string   `json:"retriedBy,omitempty"`
	RetriedAt  int64    `json:"retriedAt,omitempty"`
	LeaseUntil int64    `json:"-"`
	ID         int64    `json:"id"`
	TenantID   string   `json:"tenantId"`
	AlarmID    string   `json:"alarmId"`
	PolicyID   string   `json:"policyId"`
	PolicyName string   `json:"policyName,omitempty"`
	Stage      int      `json:"stage"`
	Kind       string   `json:"kind"`
	ChannelID  string   `json:"channelId"`
	Status     string   `json:"status"`
	Attempts   int      `json:"attempts"`
	NextAt     int64    `json:"nextAt"`
	LastError  string   `json:"lastError,omitempty"`
	Recipients []string `json:"recipients,omitempty"`
	CreatedAt  int64    `json:"createdAt"`
	SentAt     int64    `json:"sentAt,omitempty"`
}

// Store 持久化通知渠道、通知策略与投递队列。
type Store interface {
	ListChannels(ctx context.Context, tenant string) ([]Channel, error)
	GetChannel(ctx context.Context, tenant, id string) (Channel, string, error)
	// SaveChannel 按版本号创建（Version 为 0）或更新渠道。
	// sealed 为 nil 时保留已有加密凭据。
	SaveChannel(ctx context.Context, c Channel, sealed *string) (Channel, error)
	DeleteChannel(ctx context.Context, tenant, id string) error
	ListPolicies(ctx context.Context, tenant string) ([]Policy, error)
	GetPolicy(ctx context.Context, tenant, id string) (Policy, error)
	SavePolicy(ctx context.Context, p Policy) (Policy, error)
	DeletePolicy(ctx context.Context, tenant, id string) error
	// EnqueueTasks 写入投递任务；同一告警、策略、级别、类型与渠道已存在时自动跳过，
	// 避免重复事件导致重复通知。
	EnqueueTasks(ctx context.Context, tasks []Task) (int, error)
	// ClaimDueTasks 认领到期未发任务（及先前租约已过期的任务），租约时长为 leaseMillis。
	ClaimDueTasks(ctx context.Context, now, leaseMillis int64, limit int) ([]Task, error)
	FinishTask(ctx context.Context, t Task) error
	ListFailedTasks(ctx context.Context, tenant string, before int64, limit int) ([]Task, error)
	RequeueFailedTask(ctx context.Context, tenant, alarm string, id int64, expectedCount int, actor string, now int64) error
	ListAlarmTasks(ctx context.Context, tenant, alarmID string) ([]Task, error)
}
