package postgres

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// pgTextArray 适配 []string 与 PostgreSQL text[] 参数及 database/sql 扫描。
// nil 切片编码为 SQL NULL（保留如 `$3::text[] IS NULL` 的可选筛选语义）；
// 非 nil 空切片编码为 `{}`。
type pgTextArray []string

// TextArray 向同级 PostgreSQL 适配器（如 knowledge）导出 pgTextArray，
// 保持 text[] 编解码只有单一实现。
type TextArray = pgTextArray

func (a pgTextArray) Value() (driver.Value, error) {
	if a == nil {
		return nil, nil
	}
	if len(a) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, s := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		for j := 0; j < len(s); j++ {
			if s[j] == '\\' || s[j] == '"' {
				b.WriteByte('\\')
			}
			b.WriteByte(s[j])
		}
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String(), nil
}

func (a *pgTextArray) Scan(src any) error {
	if src == nil {
		*a = nil
		return nil
	}
	var raw string
	switch v := src.(type) {
	case string:
		raw = v
	case []byte:
		raw = string(v)
	default:
		return fmt.Errorf("pgTextArray: unsupported source %T", src)
	}
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "{}" {
		*a = []string{}
		return nil
	}
	if len(raw) < 2 || raw[0] != '{' || raw[len(raw)-1] != '}' {
		return fmt.Errorf("pgTextArray: invalid array literal %q", raw)
	}
	body := raw[1 : len(raw)-1]
	out := make([]string, 0, strings.Count(body, ",")+1)
	for i := 0; i < len(body); {
		if body[i] == '"' {
			i++
			var elem strings.Builder
			for i < len(body) {
				if body[i] == '\\' && i+1 < len(body) {
					elem.WriteByte(body[i+1])
					i += 2
					continue
				}
				if body[i] == '"' {
					i++
					break
				}
				elem.WriteByte(body[i])
				i++
			}
			out = append(out, elem.String())
			if i < len(body) && body[i] == ',' {
				i++
			}
			continue
		}
		start := i
		for i < len(body) && body[i] != ',' {
			i++
		}
		token := body[start:i]
		if token != "NULL" {
			out = append(out, token)
		}
		if i < len(body) && body[i] == ',' {
			i++
		}
	}
	*a = out
	return nil
}

// pgInt64Array 通过 database/sql 将 []int64 适配为 PostgreSQL bigint[] 参数。
type pgInt64Array []int64

func (a pgInt64Array) Value() (driver.Value, error) {
	if a == nil {
		return nil, nil
	}
	if len(a) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, v := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(v, 10))
	}
	b.WriteByte('}')
	return b.String(), nil
}

// pgFloat64PtrArray 将 []*float64（支持 SQL NULL）适配为 PostgreSQL float8[] 参数。
type pgFloat64PtrArray []*float64

func (a pgFloat64PtrArray) Value() (driver.Value, error) {
	if a == nil {
		return nil, nil
	}
	if len(a) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, v := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		if v == nil {
			b.WriteString("NULL")
		} else {
			b.WriteString(strconv.FormatFloat(*v, 'g', -1, 64))
		}
	}
	b.WriteByte('}')
	return b.String(), nil
}

// --- 核心与控制面 GORM 模型 ---

type iotProductRow struct {
	TenantID          string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID                string          `gorm:"column:id;type:text;primaryKey;not null"`
	Status            string          `gorm:"column:status;type:text;not null"`
	ProtocolPackageID string          `gorm:"column:protocol_package_id;type:text"`
	Body              json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt         time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (iotProductRow) TableName() string { return "iot_product" }

type protocolPackageRow struct {
	TenantID   string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID         string          `gorm:"column:id;type:text;primaryKey;not null"`
	Status     string          `gorm:"column:status;type:text;not null"`
	ParserType string          `gorm:"column:parser_type;type:text;not null"`
	Body       json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt  time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (protocolPackageRow) TableName() string { return "protocol_package" }

type deviceRegistryRow struct {
	TenantID   string          `gorm:"column:tenant_id;type:text;primaryKey;not null;index:device_registry_product_idx,priority:1"`
	ID         string          `gorm:"column:id;type:text;primaryKey;not null"`
	ProductID  string          `gorm:"column:product_id;type:text;not null;index:device_registry_product_idx,priority:2"`
	Status     string          `gorm:"column:status;type:text;not null"`
	AccessKey  string          `gorm:"column:access_key;type:text;not null;unique"`
	SecretHash string          `gorm:"column:secret_hash;type:text;not null"`
	Body       json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt  time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (deviceRegistryRow) TableName() string { return "device_registry" }

type deviceCredentialRevocationRow struct {
	TenantID string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID       string          `gorm:"column:id;type:text;primaryKey;not null"`
	DeviceID string          `gorm:"column:device_id;type:text;not null"`
	Status   string          `gorm:"column:status;type:text;not null;index:device_credential_revocation_pending_idx"`
	Body     json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (deviceCredentialRevocationRow) TableName() string { return "device_credential_revocation" }

type deviceCommandRow struct {
	TenantID  string          `gorm:"column:tenant_id;type:text;primaryKey;not null;index:device_command_device_idx,priority:1"`
	ID        string          `gorm:"column:id;type:text;primaryKey;not null"`
	DeviceID  string          `gorm:"column:device_id;type:text;not null;index:device_command_device_idx,priority:2"`
	Status    string          `gorm:"column:status;type:text;not null"`
	CreatedAt int64           `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;index:device_command_device_idx,priority:3,sort:desc;index:device_command_created_idx"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (deviceCommandRow) TableName() string { return "device_command" }

type onboardingRecordRow struct {
	TenantID  string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID        string          `gorm:"column:id;type:text;primaryKey;not null"`
	OwnerID   string          `gorm:"column:owner_id;type:text;not null"`
	Kind      string          `gorm:"column:kind;type:text;not null"`
	Status    string          `gorm:"column:status;type:text;not null"`
	Revision  int64           `gorm:"column:revision;type:bigint;not null;check:revision > 0"`
	CreatedAt int64           `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
	UpdatedAt int64           `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (onboardingRecordRow) TableName() string { return "onboarding_record" }

type protocolDefinitionRow struct {
	TenantID  string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID        string          `gorm:"column:id;type:text;primaryKey;not null"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (protocolDefinitionRow) TableName() string { return "protocol_definition" }

type protocolReleaseRow struct {
	TenantID   string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ProtocolID string          `gorm:"column:protocol_id;type:text;primaryKey;not null"`
	Version    string          `gorm:"column:version;type:text;primaryKey;not null"`
	Status     string          `gorm:"column:status;type:text;not null"`
	ParserType string          `gorm:"column:parser_type;type:text;not null"`
	Body       json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	CreatedAt  time.Time       `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (protocolReleaseRow) TableName() string { return "protocol_release" }

type pointTableReleaseRow struct {
	TenantID     string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ProtocolID   string          `gorm:"column:protocol_id;type:text;primaryKey;not null"`
	Version      string          `gorm:"column:version;type:text;primaryKey;not null"`
	SourceSHA256 string          `gorm:"column:source_sha256;type:text;not null;default:''"`
	Body         json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	CreatedAt    time.Time       `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (pointTableReleaseRow) TableName() string { return "point_table_release" }

type productProtocolBindingRow struct {
	TenantID   string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ProductID  string          `gorm:"column:product_id;type:text;primaryKey;not null"`
	ProtocolID string          `gorm:"column:protocol_id;type:text;not null"`
	Version    string          `gorm:"column:version;type:text;not null"`
	Body       json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt  time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (productProtocolBindingRow) TableName() string { return "product_protocol_binding" }

type deviceAccessProfileRow struct {
	TenantID  string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID        string          `gorm:"column:id;type:text;primaryKey;not null"`
	DeviceID  string          `gorm:"column:device_id;type:text;not null"`
	ProductID string          `gorm:"column:product_id;type:text;not null"`
	Enabled   bool            `gorm:"column:enabled;type:boolean;not null"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (deviceAccessProfileRow) TableName() string { return "device_access_profile" }

type deviceStateRow struct {
	TenantID       string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	DeviceID       string          `gorm:"column:device_id;type:text;primaryKey;not null"`
	ProductID      string          `gorm:"column:product_id;type:text;not null"`
	BusinessStatus string          `gorm:"column:business_status;type:text;not null"`
	LastSeenAt     int64           `gorm:"column:last_seen_at;type:bigint;not null;default:0"`
	OfflineCheckAt int64           `gorm:"column:offline_check_at;type:bigint;not null;default:0"`
	Version        int64           `gorm:"column:version;type:bigint;not null;default:0"`
	Body           json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt      time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (deviceStateRow) TableName() string { return "device_state" }

type alarmRuleRow struct {
	TenantID  string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID        string          `gorm:"column:id;type:text;primaryKey;not null"`
	ProductID string          `gorm:"column:product_id;type:text"`
	Enabled   bool            `gorm:"column:enabled;type:boolean;not null"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (alarmRuleRow) TableName() string { return "alarm_rule" }

type alarmRulePendingRow struct {
	TenantID  string    `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	RuleID    string    `gorm:"column:rule_id;type:text;primaryKey;not null"`
	DeviceID  string    `gorm:"column:device_id;type:text;primaryKey;not null"`
	SinceAt   int64     `gorm:"column:since_at;type:bigint;not null"`
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (alarmRulePendingRow) TableName() string { return "alarm_rule_pending" }

type alarmRecordRow struct {
	TenantID        string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID              string          `gorm:"column:id;type:text;primaryKey;not null"`
	RuleID          string          `gorm:"column:rule_id;type:text;not null"`
	DeviceID        string          `gorm:"column:device_id;type:text;not null"`
	Status          string          `gorm:"column:status;type:text;not null"`
	Level           string          `gorm:"column:level;type:text;not null"`
	Source          string          `gorm:"column:source;type:text;not null"`
	LastTriggeredAt int64           `gorm:"column:last_triggered_at;type:bigint;not null"`
	Version         int64           `gorm:"column:version;type:bigint;not null;default:0"`
	Body            json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (alarmRecordRow) TableName() string { return "alarm_record" }

type eventOutboxRow struct {
	Seq      int64  `gorm:"column:seq;type:bigserial;primaryKey"`
	Topic    string `gorm:"column:topic;type:text;not null"`
	EventKey string `gorm:"column:event_key;type:text;not null"`
	Payload  []byte `gorm:"column:payload;type:bytea;not null"`
}

func (eventOutboxRow) TableName() string { return "event_outbox" }

type aiModelConfigRow struct {
	ID        string          `gorm:"column:id;type:text;primaryKey"`
	TenantID  string          `gorm:"column:tenant_id;type:text;not null"`
	Provider  string          `gorm:"column:provider;type:text;not null"`
	Model     string          `gorm:"column:model;type:text;not null"`
	Config    json.RawMessage `gorm:"column:config;type:jsonb;not null;default:'{}'"`
	Enabled   bool            `gorm:"column:enabled;type:boolean;not null;default:true"`
	UpdatedAt time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (aiModelConfigRow) TableName() string { return "ai_model_config" }

type alarmAIAnalysisRow struct {
	TenantID       string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	AlarmID        string          `gorm:"column:alarm_id;type:text;primaryKey;not null"`
	KnowledgeScope string          `gorm:"column:knowledge_scope;type:text;primaryKey;not null;default:''"`
	Body           json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	CreatedAt      time.Time       `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (alarmAIAnalysisRow) TableName() string { return "alarm_ai_analysis" }

type healthInspectionJobRow struct {
	TenantID   string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID         string          `gorm:"column:id;type:text;primaryKey;not null"`
	Status     string          `gorm:"column:status;type:text;not null"`
	StartedAt  int64           `gorm:"column:started_at;type:bigint;not null"`
	UpdatedAt  int64           `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
	Body       json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	Checkpoint json.RawMessage `gorm:"column:checkpoint;type:jsonb"`
}

func (healthInspectionJobRow) TableName() string { return "health_inspection_job" }

type healthInspectionItemRow struct {
	TenantID string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	JobID    string          `gorm:"column:job_id;type:text;primaryKey;not null"`
	Position int             `gorm:"column:position;type:integer;primaryKey;not null"`
	Body     json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (healthInspectionItemRow) TableName() string { return "health_inspection_item" }

type alarmAnalysisJobRow struct {
	TenantID       string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID             string          `gorm:"column:id;type:text;primaryKey;not null"`
	AlarmID        string          `gorm:"column:alarm_id;type:text;not null"`
	KnowledgeScope string          `gorm:"column:knowledge_scope;type:text;not null;default:''"`
	Status         string          `gorm:"column:status;type:text;not null"`
	StartedAt      int64           `gorm:"column:started_at;type:bigint;not null"`
	UpdatedAt      int64           `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
	Body           json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (alarmAnalysisJobRow) TableName() string { return "alarm_analysis_job" }

type aiKnowledgeDocRow struct {
	ID           string          `gorm:"column:id;type:text;primaryKey"`
	TenantID     string          `gorm:"column:tenant_id;type:text;not null"`
	WorkflowID   string          `gorm:"column:workflow_id;type:text;not null;default:''"`
	ProductID    string          `gorm:"column:product_id;type:text"`
	Category     string          `gorm:"column:category;type:text"`
	Tags         pgTextArray     `gorm:"column:tags;type:text[];not null;default:'{}'"`
	ObjectBucket string          `gorm:"column:object_bucket;type:text;not null"`
	ObjectKey    string          `gorm:"column:object_key;type:text;not null"`
	Filename     string          `gorm:"column:filename;type:text;not null"`
	Status       string          `gorm:"column:status;type:text;not null"`
	Metadata     json.RawMessage `gorm:"column:metadata;type:jsonb;not null;default:'{}'"`
	CreatedAt    time.Time       `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (aiKnowledgeDocRow) TableName() string { return "ai_knowledge_doc" }

type aiKnowledgeIndexVersionRow struct {
	ID            string     `gorm:"column:id;type:text;primaryKey"`
	Signature     string     `gorm:"column:signature;type:text;not null"`
	Provider      string     `gorm:"column:provider;type:text;not null"`
	Model         string     `gorm:"column:model;type:text;not null"`
	Dimensions    int        `gorm:"column:dimensions;type:integer;not null"`
	Preprocessing string     `gorm:"column:preprocessing;type:text;not null"`
	Status        string     `gorm:"column:status;type:text;not null"`
	CreatedAt     time.Time  `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	ActivatedAt   *time.Time `gorm:"column:activated_at;type:timestamptz"`
}

func (aiKnowledgeIndexVersionRow) TableName() string { return "ai_knowledge_index_version" }

type aiKnowledgeChunkRow struct {
	VersionID      string      `gorm:"column:version_id;type:text;primaryKey;not null"`
	TenantID       string      `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	WorkflowID     string      `gorm:"column:workflow_id;type:text;primaryKey;not null;default:''"`
	DocumentID     string      `gorm:"column:document_id;type:text;primaryKey;not null"`
	ChunkID        string      `gorm:"column:chunk_id;type:text;primaryKey;not null"`
	ProductID      string      `gorm:"column:product_id;type:text;not null;default:''"`
	Category       string      `gorm:"column:category;type:text;not null;default:''"`
	Tags           pgTextArray `gorm:"column:tags;type:text[];not null;default:'{}'"`
	ChunkIndex     int         `gorm:"column:chunk_index;type:integer;not null"`
	StartChar      int         `gorm:"column:start_char;type:integer;not null"`
	EndChar        int         `gorm:"column:end_char;type:integer;not null"`
	CharacterCount int         `gorm:"column:character_count;type:integer;not null"`
	OverlapChars   int         `gorm:"column:overlap_chars;type:integer;not null;default:0"`
	Content        string      `gorm:"column:content;type:text;not null"`
	Dimensions     int         `gorm:"column:dimensions;type:integer;not null"`
	Embedding      *string     `gorm:"column:embedding;type:public.vector"`
}

func (aiKnowledgeChunkRow) TableName() string { return "ai_knowledge_chunk" }

type aiWorkflowKnowledgeBindingRow struct {
	TenantID   string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	WorkflowID string          `gorm:"column:workflow_id;type:text;primaryKey;not null"`
	Body       json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	UpdatedAt  time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (aiWorkflowKnowledgeBindingRow) TableName() string { return "ai_workflow_knowledge_binding" }

type aiToolCallLogRow struct {
	ID        int64           `gorm:"column:id;type:bigserial;primaryKey"`
	TenantID  string          `gorm:"column:tenant_id;type:text;not null"`
	Actor     string          `gorm:"column:actor;type:text"`
	Tool      string          `gorm:"column:tool;type:text;not null"`
	TraceID   *string         `gorm:"column:trace_id;type:text"`
	Input     json.RawMessage `gorm:"column:input;type:jsonb"`
	Output    json.RawMessage `gorm:"column:output;type:jsonb"`
	Success   bool            `gorm:"column:success;type:boolean;not null"`
	CreatedAt time.Time       `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (aiToolCallLogRow) TableName() string { return "ai_tool_call_log" }

type replayTaskRow struct {
	ID        string          `gorm:"column:id;type:text;primaryKey"`
	TenantID  string          `gorm:"column:tenant_id;type:text;not null"`
	Status    string          `gorm:"column:status;type:text;not null"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	CreatedAt time.Time       `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	UpdatedAt time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (replayTaskRow) TableName() string { return "replay_task" }

type executionLeaseRow struct {
	TenantID  string    `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	Resource  string    `gorm:"column:resource;type:text;primaryKey;not null"`
	Owner     string    `gorm:"column:owner;type:text;not null"`
	Endpoint  string    `gorm:"column:endpoint;type:text;not null;default:''"`
	Token     int64     `gorm:"column:token;type:bigint;not null;default:1"`
	ExpiresAt time.Time `gorm:"column:expires_at;type:timestamptz;not null"`
}

func (executionLeaseRow) TableName() string { return "execution_lease" }

type rawIngestReservationRow struct {
	TenantID    string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	MessageID   string          `gorm:"column:message_id;type:text;primaryKey;not null"`
	PayloadHash string          `gorm:"column:payload_hash;type:text;not null"`
	Metadata    json.RawMessage `gorm:"column:metadata;type:jsonb;not null"`
	CreatedAt   time.Time       `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (rawIngestReservationRow) TableName() string { return "raw_ingest_reservation" }

type componentAlarmStateRow struct {
	TenantID string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	DeviceID string          `gorm:"column:device_id;type:text;primaryKey;not null"`
	RuleID   string          `gorm:"column:rule_id;type:text;primaryKey;not null"`
	Body     json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (componentAlarmStateRow) TableName() string { return "component_alarm_state" }

type objectCleanupRow struct {
	Bucket    string    `gorm:"column:bucket;type:text;primaryKey;not null"`
	ObjectKey string    `gorm:"column:object_key;type:text;primaryKey;not null"`
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (objectCleanupRow) TableName() string { return "object_cleanup" }

type eventBusMessageRow struct {
	ID         int64     `gorm:"column:id;type:bigserial;primaryKey"`
	Topic      string    `gorm:"column:topic;type:text;not null"`
	MessageKey string    `gorm:"column:message_key;type:text;not null;default:''"`
	Payload    []byte    `gorm:"column:payload;type:bytea;not null"`
	CreatedAt  time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
}

func (eventBusMessageRow) TableName() string { return "event_bus_message" }

type eventBusOffsetRow struct {
	ConsumerGroup string    `gorm:"column:consumer_group;type:text;primaryKey;not null"`
	Topic         string    `gorm:"column:topic;type:text;primaryKey;not null"`
	CommittedID   int64     `gorm:"column:committed_id;type:bigint;not null;default:0"`
	UpdatedAt     time.Time `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (eventBusOffsetRow) TableName() string { return "event_bus_offset" }

// --- 通知、访问控制、站点、AI 运行态与视频监控模型 ---

type notificationChannelRow struct {
	TenantID  string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID        string          `gorm:"column:id;type:text;primaryKey;not null"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	Secret    string          `gorm:"column:secret;type:text;not null;default:''"`
	Version   int64           `gorm:"column:version;type:bigint;not null;default:1"`
	UpdatedAt int64           `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
}

func (notificationChannelRow) TableName() string { return "notification_channel" }

type notificationPolicyRow struct {
	TenantID  string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID        string          `gorm:"column:id;type:text;primaryKey;not null"`
	Body      json.RawMessage `gorm:"column:body;type:jsonb;not null"`
	Version   int64           `gorm:"column:version;type:bigint;not null;default:1"`
	UpdatedAt int64           `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
}

func (notificationPolicyRow) TableName() string { return "notification_policy" }

type notificationTaskRow struct {
	ID         int64           `gorm:"column:id;type:bigserial;primaryKey"`
	TenantID   string          `gorm:"column:tenant_id;type:text;not null"`
	AlarmID    string          `gorm:"column:alarm_id;type:text;not null"`
	PolicyID   string          `gorm:"column:policy_id;type:text;not null"`
	PolicyName string          `gorm:"column:policy_name;type:text;not null;default:''"`
	Stage      int             `gorm:"column:stage;type:integer;not null"`
	Kind       string          `gorm:"column:kind;type:text;not null"`
	ChannelID  string          `gorm:"column:channel_id;type:text;not null"`
	Status     string          `gorm:"column:status;type:text;not null"`
	Attempts   int             `gorm:"column:attempts;type:integer;not null;default:0"`
	NextAt     int64           `gorm:"column:next_at;type:bigint;not null"`
	LeaseUntil int64           `gorm:"column:lease_until;type:bigint;not null;default:0"`
	LastError  string          `gorm:"column:last_error;type:text;not null;default:''"`
	Recipients json.RawMessage `gorm:"column:recipients;type:jsonb;not null;default:'[]'"`
	CreatedAt  int64           `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
	SentAt     int64           `gorm:"column:sent_at;type:bigint;not null;default:0"`
	RetryCount int             `gorm:"column:retry_count;type:integer;not null;default:0"`
	RetriedBy  string          `gorm:"column:retried_by;type:text;not null;default:''"`
	RetriedAt  int64           `gorm:"column:retried_at;type:bigint;not null;default:0"`
}

func (notificationTaskRow) TableName() string { return "notification_task" }

type platformAccessRevisionRow struct {
	TenantID string `gorm:"column:tenant_id;type:text;primaryKey"`
	Revision int64  `gorm:"column:revision;type:bigint;not null"`
}

func (platformAccessRevisionRow) TableName() string { return "platform_access_revision" }

type platformUserRow struct {
	TenantID string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	Username string          `gorm:"column:username;type:text;primaryKey;not null"`
	Position int             `gorm:"column:position;type:integer;not null;default:0"`
	Body     json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (platformUserRow) TableName() string { return "platform_user" }

type platformRoleRow struct {
	TenantID string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID       string          `gorm:"column:id;type:text;primaryKey;not null"`
	Position int             `gorm:"column:position;type:integer;not null;default:0"`
	Body     json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (platformRoleRow) TableName() string { return "platform_role" }

type platformAPIKeyRow struct {
	TenantID string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	ID       string          `gorm:"column:id;type:text;primaryKey;not null"`
	Position int             `gorm:"column:position;type:integer;not null;default:0"`
	Body     json.RawMessage `gorm:"column:body;type:jsonb;not null"`
}

func (platformAPIKeyRow) TableName() string { return "platform_api_key" }

type accessDeviceGrantRow struct {
	TenantID    string `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	SubjectKind string `gorm:"column:subject_kind;type:text;primaryKey;not null"`
	SubjectID   string `gorm:"column:subject_id;type:text;primaryKey;not null"`
	DeviceID    string `gorm:"column:device_id;type:text;primaryKey;not null"`
	Position    int    `gorm:"column:position;type:integer;not null;default:0"`
}

func (accessDeviceGrantRow) TableName() string { return "access_device_grant" }

type siteRevisionRow struct {
	TenantID string `gorm:"column:tenant_id;type:text;primaryKey"`
	Revision int64  `gorm:"column:revision;type:bigint;not null"`
}

func (siteRevisionRow) TableName() string { return "site_revision" }

type aiWorkflowManifestRow struct {
	ID        string          `gorm:"column:id;type:text;primaryKey"`
	Manifest  json.RawMessage `gorm:"column:manifest;type:jsonb;not null"`
	Deleted   bool            `gorm:"column:deleted;type:boolean;not null;default:false"`
	UpdatedAt time.Time       `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (aiWorkflowManifestRow) TableName() string { return "ai_workflow_manifest" }

type aiWorkflowRunRow struct {
	RunID           string `gorm:"column:run_id;type:text;primaryKey"`
	TenantID        string `gorm:"column:tenant_id;type:text;not null"`
	Actor           string `gorm:"column:actor;type:text;not null;default:''"`
	WorkflowID      string `gorm:"column:workflow_id;type:text;not null"`
	PromptVersion   string `gorm:"column:prompt_version;type:text;not null;default:''"`
	Model           string `gorm:"column:model;type:text;not null;default:''"`
	InputBytes      int    `gorm:"column:input_bytes;type:integer;not null;default:0"`
	OutputBytes     int    `gorm:"column:output_bytes;type:integer;not null;default:0"`
	InputTokens     int64  `gorm:"column:input_tokens;type:bigint;not null;default:0"`
	OutputTokens    int64  `gorm:"column:output_tokens;type:bigint;not null;default:0"`
	CacheReadTokens int64  `gorm:"column:cache_read_tokens;type:bigint;not null;default:0"`
	ReasoningTokens int64  `gorm:"column:reasoning_tokens;type:bigint;not null;default:0"`
	UsageReported   bool   `gorm:"column:usage_reported;type:boolean;not null;default:false"`
	ToolCalls       int    `gorm:"column:tool_calls;type:integer;not null;default:0"`
	DurationMS      int64  `gorm:"column:duration_ms;type:bigint;not null;default:0"`
	Status          string `gorm:"column:status;type:text;not null"`
	Error           string `gorm:"column:error;type:text;not null;default:''"`
	StartedAt       int64  `gorm:"column:started_at;type:bigint;not null"`
	FinishedAt      int64  `gorm:"column:finished_at;type:bigint;not null"`
}

func (aiWorkflowRunRow) TableName() string { return "ai_workflow_run" }

type aiWorkflowActiveRunRow struct {
	RunID        string    `gorm:"column:run_id;type:text;primaryKey"`
	TenantID     string    `gorm:"column:tenant_id;type:text;not null"`
	Actor        string    `gorm:"column:actor;type:text;not null;default:''"`
	WorkflowID   string    `gorm:"column:workflow_id;type:text;not null"`
	WorkflowName string    `gorm:"column:workflow_name;type:text;not null;default:''"`
	Model        string    `gorm:"column:model;type:text;not null;default:''"`
	InstanceID   string    `gorm:"column:instance_id;type:text;not null;default:''"`
	Status       string    `gorm:"column:status;type:text;not null;default:'running'"`
	StartedAt    int64     `gorm:"column:started_at;type:bigint;not null"`
	UpdatedAt    time.Time `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

func (aiWorkflowActiveRunRow) TableName() string { return "ai_workflow_active_run" }

type deviceSignalRow struct {
	TenantID    string          `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	DeviceID    string          `gorm:"column:device_id;type:text;primaryKey;not null"`
	SignalType  string          `gorm:"column:signal_type;type:text;primaryKey;not null"`
	Property    string          `gorm:"column:property;type:text;primaryKey;not null;default:''"`
	ProductID   string          `gorm:"column:product_id;type:text;not null;default:''"`
	Strength    float64         `gorm:"column:strength;type:double precision;not null"`
	WindowStart int64           `gorm:"column:window_start;type:bigint;not null"`
	WindowEnd   int64           `gorm:"column:window_end;type:bigint;not null"`
	Evidence    json.RawMessage `gorm:"column:evidence;type:jsonb;not null;default:'{}'"`
	UpdatedAt   int64           `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
}

func (deviceSignalRow) TableName() string { return "device_signal" }

type aiConversationRow struct {
	TenantID      string `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	Actor         string `gorm:"column:actor;type:text;primaryKey;not null"`
	ID            string `gorm:"column:id;type:text;primaryKey;not null"`
	WorkflowID    string `gorm:"column:workflow_id;type:text;not null"`
	Title         string `gorm:"column:title;type:text;not null;default:''"`
	AccessVersion string `gorm:"column:access_version;type:text;not null;default:''"`
	MessageCount  int    `gorm:"column:message_count;type:integer;not null;default:0"`
	CreatedAt     int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
	UpdatedAt     int64  `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
}

func (aiConversationRow) TableName() string { return "ai_conversation" }

type aiConversationMessageRow struct {
	TenantID       string `gorm:"column:tenant_id;type:text;primaryKey;not null"`
	Actor          string `gorm:"column:actor;type:text;primaryKey;not null"`
	ConversationID string `gorm:"column:conversation_id;type:text;primaryKey;not null"`
	Seq            int    `gorm:"column:seq;type:integer;primaryKey;not null"`
	Role           string `gorm:"column:role;type:text;not null"`
	Text           string `gorm:"column:text;type:text;not null"`
	RunID          string `gorm:"column:run_id;type:text;not null;default:''"`
	Status         string `gorm:"column:status;type:text;not null;default:''"`
	CreatedAt      int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
}

func (aiConversationMessageRow) TableName() string { return "ai_conversation_message" }

type gbDeviceRow struct {
	ID              string `gorm:"column:id;type:text;primaryKey"`
	TenantID        string `gorm:"column:tenant_id;type:text;not null;index:gb_device_tenant_idx,priority:1"`
	GBDeviceID      string `gorm:"column:gb_device_id;type:text;not null;unique"`
	Name            string `gorm:"column:name;type:text;not null"`
	Vendor          string `gorm:"column:vendor;type:text;not null;default:''"`
	Transport       string `gorm:"column:transport;type:text;not null;default:'tcp_passive'"`
	PasswordEnc     string `gorm:"column:password_enc;type:text;not null;default:''"`
	RemoteIP        string `gorm:"column:remote_ip;type:text;not null;default:''"`
	RemotePort      int    `gorm:"column:remote_port;type:integer;not null;default:0"`
	Status          string `gorm:"column:status;type:text;not null;default:'offline'"`
	LastHeartbeatAt int64  `gorm:"column:last_heartbeat_at;type:bigint;not null;default:0"`
	SiteID          string `gorm:"column:site_id;type:text;not null;default:''"`
	BuildingID      string `gorm:"column:building_id;type:text;not null;default:''"`
	Enabled         bool   `gorm:"column:enabled;type:boolean;not null;default:true"`
	CreatedAt       int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
	UpdatedAt       int64  `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false;index:gb_device_tenant_idx,priority:2,sort:desc"`
}

func (gbDeviceRow) TableName() string { return "gb_device" }

type cameraRow struct {
	ID              string   `gorm:"column:id;type:text;primaryKey"`
	TenantID        string   `gorm:"column:tenant_id;type:text;not null;index:camera_tenant_idx,priority:1;index:camera_tenant_location_idx,priority:1"`
	Name            string   `gorm:"column:name;type:text;not null"`
	Code            string   `gorm:"column:code;type:text;not null;default:''"`
	AccessType      string   `gorm:"column:access_type;type:text;not null;default:'rtsp'"`
	GBDeviceID      string   `gorm:"column:gb_device_id;type:text;not null;default:''"`
	GBChannelID     string   `gorm:"column:gb_channel_id;type:text;not null;default:''"`
	StreamURLEnc    string   `gorm:"column:stream_url_enc;type:text;not null;default:''"`
	SubStreamURLEnc string   `gorm:"column:sub_stream_url_enc;type:text;not null;default:''"`
	Vendor          string   `gorm:"column:vendor;type:text;not null;default:''"`
	SiteID          string   `gorm:"column:site_id;type:text;not null;default:'';index:camera_tenant_location_idx,priority:2"`
	BuildingID      string   `gorm:"column:building_id;type:text;not null;default:'';index:camera_tenant_location_idx,priority:3"`
	FloorID         string   `gorm:"column:floor_id;type:text;not null;default:'';index:camera_tenant_location_idx,priority:4"`
	X               *float64 `gorm:"column:x;type:double precision"`
	Y               *float64 `gorm:"column:y;type:double precision"`
	Status          string   `gorm:"column:status;type:text;not null;default:'unknown'"`
	LastCheckedAt   int64    `gorm:"column:last_checked_at;type:bigint;not null;default:0"`
	LastError       string   `gorm:"column:last_error;type:text;not null;default:''"`
	Enabled         bool     `gorm:"column:enabled;type:boolean;not null;default:true"`
	CreatedAt       int64    `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
	UpdatedAt       int64    `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false;index:camera_tenant_idx,priority:2,sort:desc"`
}

func (cameraRow) TableName() string { return "camera" }

type cameraBindingRow struct {
	ID         string `gorm:"column:id;type:text;primaryKey"`
	TenantID   string `gorm:"column:tenant_id;type:text;not null;index:camera_binding_target_idx,priority:1;index:camera_binding_camera_idx,priority:1"`
	CameraID   string `gorm:"column:camera_id;type:text;not null;index:camera_binding_camera_idx,priority:2"`
	TargetType string `gorm:"column:target_type;type:text;not null;index:camera_binding_target_idx,priority:2"`
	TargetID   string `gorm:"column:target_id;type:text;not null;index:camera_binding_target_idx,priority:3"`
	Priority   int    `gorm:"column:priority;type:integer;not null;default:100;index:camera_binding_target_idx,priority:4;index:camera_binding_camera_idx,priority:3"`
	AutoPopup  bool   `gorm:"column:auto_popup;type:boolean;not null;default:true"`
	CreatedAt  int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
}

func (cameraBindingRow) TableName() string { return "camera_binding" }

type schemaMigrationRow struct {
	Version   int       `gorm:"column:version;type:integer;primaryKey"`
	Name      string    `gorm:"column:name;type:text;not null"`
	Checksum  string    `gorm:"column:checksum;type:text;not null"`
	AppliedAt time.Time `gorm:"column:applied_at;type:timestamptz;not null;default:now()"`
}

func (schemaMigrationRow) TableName() string { return "schema_migration" }

// autoMigrateModels 列出启动时通过 GORM AutoMigrate 收敛的全部非分区 GORM 托管表。
// 追加型分区表（raw_archive_index、raw_message_log、standard_message、device_state_event、audit_log）
// 以及含生成列的表（site_record）继续由 PostgreSQL 原生 DDL 管理，以确保既有按月分区与持久化生成列不被破坏。
func autoMigrateModels() []any {
	return []any{
		&ruleFlowRow{}, &ruleFlowTimerRow{}, &ruleFlowTraceRow{}, &iotProductRow{},
		&protocolPackageRow{},
		&deviceRegistryRow{},
		&deviceCredentialRevocationRow{},
		&deviceCommandRow{},
		&onboardingRecordRow{},
		&protocolDefinitionRow{},
		&protocolReleaseRow{},
		&pointTableReleaseRow{},
		&productProtocolBindingRow{},
		&deviceAccessProfileRow{},
		&deviceStateRow{},
		&alarmRuleRow{},
		&alarmRulePendingRow{},
		&alarmRecordRow{},
		&eventOutboxRow{},
		&aiModelConfigRow{},
		&alarmAIAnalysisRow{},
		&healthInspectionJobRow{},
		&healthInspectionItemRow{},
		&alarmAnalysisJobRow{},
		&aiKnowledgeDocRow{},
		&aiKnowledgeIndexVersionRow{},
		&aiKnowledgeChunkRow{},
		&aiWorkflowKnowledgeBindingRow{},
		&aiToolCallLogRow{},
		&replayTaskRow{},
		&executionLeaseRow{},
		&rawIngestReservationRow{},
		&componentAlarmStateRow{},
		&objectCleanupRow{},
		&eventBusMessageRow{},
		&eventBusOffsetRow{},
		&notificationChannelRow{},
		&notificationPolicyRow{},
		&notificationTaskRow{},
		&platformAccessRevisionRow{},
		&platformUserRow{},
		&platformRoleRow{},
		&platformAPIKeyRow{},
		&accessDeviceGrantRow{},
		&siteRevisionRow{},
		&aiWorkflowManifestRow{},
		&aiWorkflowRunRow{},
		&aiWorkflowActiveRunRow{},
		&deviceSignalRow{},
		&aiConversationRow{},
		&aiConversationMessageRow{},
		&gbDeviceRow{},
		&cameraRow{},
		&cameraBindingRow{},
		&schemaMigrationRow{},
	}
}

type ruleFlowRow struct {
	TenantID string `gorm:"primaryKey"`
	ID       string `gorm:"primaryKey"`
	Revision int    `gorm:"not null"`
	Body     []byte `gorm:"type:jsonb;not null"`
}

func (ruleFlowRow) TableName() string { return "rule_flow" }

type ruleFlowTimerRow struct {
	CompletedAt int64  `gorm:"not null;default:0;autoCreateTime:false;autoUpdateTime:false"`
	Effects     []byte `gorm:"type:jsonb;not null;default:'{}'"`
	ID          string `gorm:"primaryKey"`
	TenantID    string `gorm:"not null"`
	FlowID      string `gorm:"not null"`
	DueAt       int64  `gorm:"not null"`
	Attempts    int    `gorm:"not null;default:0"`
	Body        []byte `gorm:"type:jsonb;not null"`
}

func (ruleFlowTimerRow) TableName() string { return "rule_flow_timer" }

type ruleFlowTraceRow struct {
	ID       int64  `gorm:"primaryKey;autoIncrement"`
	TenantID string `gorm:"not null"`
	FlowID   string `gorm:"not null"`
	DeviceID string `gorm:"not null"`
	Ts       int64  `gorm:"not null"`
	Body     []byte `gorm:"type:jsonb;not null"`
}

func (ruleFlowTraceRow) TableName() string { return "rule_flow_trace" }
