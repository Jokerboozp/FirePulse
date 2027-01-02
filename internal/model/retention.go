package model

import "time"

// 保留期清理任务涉及的 PostgreSQL 数据表名常量。
const (
	RetentionStandardMessages = "standard_message"
	RetentionRawIndex         = "raw_archive_index"
	RetentionRawLog           = "raw_message_log"
	RetentionReservations     = "raw_ingest_reservation"
	RetentionStateEvents      = "device_state_event"
	RetentionAlarms           = "alarm_record"
	RetentionAudit            = "audit_log"
	RetentionAIToolCalls      = "ai_tool_call_log"
	RetentionAIRuns           = "ai_workflow_run"
	// RetentionAIConversations 按最近活跃时间整段清理会话，其下消息一并级联删除。
	RetentionAIConversations = "ai_conversation"
	RetentionNotifications   = "notification_task"
	// RetentionStandardKeys 保存近期标准消息 ID，用于分区表 standard_message 并发写入去重。
	RetentionStandardKeys = "standard_message_key"
	// 已结束的控制面任务表：设备命令、接入批次、回放任务与健康巡检任务。
	RetentionDeviceCommands    = "device_command"
	RetentionOnboarding        = "onboarding_record"
	RetentionReplays           = "replay_task"
	RetentionHealthInspections = "health_inspection_job"
	RetentionRuleFlowTraces    = "rule_flow_trace"
)

// TablePartition 表示覆盖 [From, To) 时间范围的单个月度分区。
type TablePartition struct {
	Name string
	From time.Time
	To   time.Time
}

// DeadLetter 表示被移入死信主题 iot.dlq.<group> 的单条消息。
type DeadLetter struct {
	Group           string    `json:"group"`
	Partition       int       `json:"partition"`
	Offset          int64     `json:"offset"`
	Time            time.Time `json:"time"`
	Key             string    `json:"key"`
	SourceTopic     string    `json:"sourceTopic"`
	Error           string    `json:"error"`
	RetryCount      int       `json:"retryCount"`
	Payload         string    `json:"payload"`
	PayloadEncoding string    `json:"payloadEncoding,omitempty"`
	Truncated       bool      `json:"truncated,omitempty"`
}
