package ports

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"

	"iot-platform/internal/model"
)

type RawFilter struct {
	TenantID, ProductID, DeviceID                                        string
	MessageID, Protocol, PayloadFormat, ParseStatus, MessageType, Parser string
	Start, End                                                           int64
	Limit, Offset                                                        int
	// DeviceIDs 非 nil 时将结果限定在这些设备内。
	DeviceIDs []string
	// MessageIDs 非 nil 时将结果限定在这些原始报文内。
	MessageIDs []string
	// CountLimit 为正数时，CountRawIndexes 至多统计到该行数即停止。
	CountLimit int
	// After 非空时，ListRawIndexes 按列表排序（最新在前）返回其后的行并忽略 Offset，
	// 使向后翻页无需重复扫描已跳过的行；该游标不影响总数统计。
	After *RawCursor
}

// RawCursor 通过排序键定位原始报文列表中的某一行。
type RawCursor struct {
	ReceivedAt int64
	MessageID  string
}

type AlarmFilter struct {
	OpenOnly                                  bool // 仅未解除的 ACTIVE 和 ACKED 告警
	Summary                                   bool // 省略遥测明细，用于通知与 AI 摘要
	TenantID, DeviceID, Status, Level, Source string
	RootCauseCategory                         string
	// RuleID 非空时仅匹配该精确规则 ID。
	RuleID string
	// RuleIDPrefix 非空时仅匹配以该前缀开头的规则 ID。
	RuleIDPrefix string
	// ExcludeComponent 为 true 时仅匹配不含部件 ID 的告警。
	ExcludeComponent bool
	Start, End       int64
	Limit, Offset    int
	// DeviceIDs 非 nil 时将结果限定在这些设备内。
	DeviceIDs []string
	// AlarmType 非空时仅匹配单一告警类型。
	AlarmType string
	// AlarmTypes 非空时仅匹配这些告警类型。
	AlarmTypes []string
}

// Repository 为平台统一仓储接口，聚合各领域存储以及资源删除、总览/报表查询、对象清理与生命周期管理。
type Repository interface {
	DeleteResource(context.Context, string, string, string) error
	// DeleteDedicatedProfile 删除已停用的专用轮询/主动拨号接入配置，并在同一事务中清除目标设备上的对应引用。
	DeleteDedicatedProfile(ctx context.Context, tenant, profileID, deviceID string) error
	DeleteProtocolRelease(context.Context, string, string, string) error
	EnqueueObjectCleanup(ctx context.Context, bucket, key string) error
	PendingObjectCleanups(ctx context.Context, limit int) ([]model.ObjectRef, error)
	FinishObjectCleanup(ctx context.Context, bucket, key string) error
	AlarmDispositionStats(context.Context, AlarmFilter) (model.AlarmDispositionStats, error)
	AlarmBreakdown(context.Context, AlarmFilter) (model.AlarmBreakdown, error)
	EachAlarm(context.Context, AlarmFilter, func(model.Alarm) error) error
	AlarmOverviewCounts(ctx context.Context, f AlarmFilter, since int64) (model.AlarmOverview, error)
	AIAnalysisOutcomes(ctx context.Context, f AlarmFilter, promptVersion string) ([]model.AIAnalysisOutcome, error)
	DeviceOverviewCounts(ctx context.Context, tenant string, restrict bool, deviceIDs []string) (model.DeviceOverview, error)
	AccessStore
	SiteStore
	OnboardingStore
	DeviceStore
	ProductStore
	ProtocolStore
	RawIndexStore
	StandardMessageStore
	DeviceStateStore
	RuleStore
	AlarmStore
	AIStore
	KnowledgeStore
	OperationsStore
	Health(context.Context) error
	Close() error
}

type Archive interface {
	PutObject(context.Context, string, string, io.Reader, int64, string) (string, error)
	GetObject(context.Context, string, string) (io.ReadCloser, error)
	Health(context.Context) error
}

type ObjectDeleter interface {
	DeleteObject(context.Context, string, string) error
}

// RawMessageStore 保存设备原始报文载荷，供解析与回放读取。
// 它与 Archive 分离：Archive 负责在本地文件卷保存上传文件（平面图、告警附件、知识文档等）。
type RawMessageStore interface {
	PutRaw(context.Context, model.RawMessage) (model.RawArchiveIndex, error)
	GetRaw(context.Context, model.RawArchiveIndex) (model.RawMessage, error)
}

// RawMessageDatabase 由 PostgreSQL 与内存仓储适配器实现，由当前活动仓储直接提供原始报文存取能力。
type RawMessageDatabase interface {
	SaveRawMessage(context.Context, model.RawMessage) error
	GetRawMessage(context.Context, string, string) (model.RawMessage, error)
}

type Handler func(context.Context, []byte) error

type EventBus interface {
	Publish(context.Context, string, string, []byte) error
	Subscribe(context.Context, string, string, Handler) error
	Health(context.Context) error
	Close() error
}

type RealtimePublisher interface {
	Publish(context.Context, string, []byte, byte, bool) error
	Health(context.Context) error
	Close() error
}

type AIClient interface {
	Chat(context.Context, string, string) (string, error)
	Health(context.Context) error
}

type AIPluginConfig struct {
	Provider       string `json:"provider"`
	BaseURL        string `json:"baseUrl,omitempty"`
	Model          string `json:"model,omitempty"`
	APIKey         string `json:"apiKey,omitempty"`
	MaxTokens      int    `json:"maxTokens,omitempty"`
	SupportsVision bool   `json:"supportsVision,omitempty"`
}

type AIPluginInfo struct {
	ID             string   `json:"id"`
	Name           string   `json:"name"`
	Description    string   `json:"description"`
	DefaultBaseURL string   `json:"defaultBaseUrl,omitempty"`
	DefaultModel   string   `json:"defaultModel,omitempty"`
	Model          string   `json:"model,omitempty"`
	RequiresAPIKey bool     `json:"requiresApiKey"`
	Enabled        bool     `json:"enabled"`
	Capabilities   []string `json:"capabilities"`
}

type AIInspectable interface {
	ProviderInfo() AIPluginInfo
}

// AIProviderRuntime 提供模型连通性测试与健康检查；业务模型调用通过 Eino 使用此处同步后的配置执行。
type AIProviderRuntime interface {
	AIClient
	AIInspectable
	CurrentConfig() AIPluginConfig
	Configure(context.Context, AIPluginConfig) error
}

// AIWorkflowProviderRuntime 使内嵌运行时的模型服务商配置与平台配置保持同步；若仍有活动工作流在使用运行时，实现可拒绝变更。
type AIWorkflowProviderRuntime interface {
	ConfigureProvider(context.Context, AIPluginConfig) error
}

// AIProviderConfigStore 独立于进程环境变量持久化所选模型服务商配置。
// 因活动模型配置为全局单一设置，接口保持精简；API 响应须脱敏 API 密钥。
type AIProviderConfigStore interface {
	LoadAIProviderConfig(context.Context) (AIPluginConfig, bool, error)
	SaveAIProviderConfig(context.Context, AIPluginConfig) error
}

// EmbeddingConfig 独立于对话模型配置。API 响应须脱敏 APIKey；切换向量空间后须重建知识库索引。
type EmbeddingConfig struct {
	BaseURL          string `json:"baseUrl"`
	Model            string `json:"model"`
	APIKey           string `json:"apiKey,omitempty"`
	Dimensions       int    `json:"dimensions"`
	BatchSize        int    `json:"batchSize"`
	QueryInstruction string `json:"queryInstruction"`
	TimeoutSeconds   int    `json:"timeoutSeconds"`
}

type EmbeddingConfigStore interface {
	LoadEmbeddingConfig(context.Context, bool) (EmbeddingConfig, bool, error)
	// LoadEmbeddingConfigs 在单次往返中同时读取已保存配置与当前生效配置。
	LoadEmbeddingConfigs(context.Context) (EmbeddingConfigs, error)
	SaveEmbeddingConfig(context.Context, EmbeddingConfig, bool) error
}

// EmbeddingConfigs 包含运维人员保存的向量配置以及当前持久化索引构建所用的配置；Has* 为 false 表示记录不存在。
type EmbeddingConfigs struct {
	Saved, Active       EmbeddingConfig
	HasSaved, HasActive bool
}

type EmbeddingRuntime interface {
	CurrentConfig() EmbeddingConfig
	Configure(context.Context, EmbeddingConfig) error
}

// AIWorkflowPlugin 描述 AI 运行时暴露的单个业务工作流。
// 模型服务商插件与工作流插件采用分离契约：前者仅生成文本，后者可编排只读 MCP 工具并流式输出进度事件。
type AIWorkflowPlugin struct {
	SchemaVersion    int      `json:"schemaVersion,omitempty"`
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	Description      string   `json:"description,omitempty"`
	Version          string   `json:"version,omitempty"`
	DefaultModel     string   `json:"defaultModel,omitempty"`
	MaxTokens        int      `json:"maxTokens,omitempty"`
	Enabled          bool     `json:"enabled"`
	Capabilities     []string `json:"capabilities,omitempty"`
	KnowledgeEnabled bool     `json:"knowledgeEnabled"`
}

type AIWorkflowManifest struct {
	SchemaVersion int      `json:"schemaVersion"`
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	Description   string   `json:"description"`
	Version       string   `json:"version"`
	Enabled       bool     `json:"enabled"`
	Persona       string   `json:"persona"`
	DefaultModel  string   `json:"defaultModel"`
	MaxTokens     int      `json:"maxTokens"`
	Capabilities  []string `json:"capabilities"`
	AllowedTools  []string `json:"allowedTools"`
}

// AIImageInput 携带单张受大小限制的 base64 图片，用于云端多模态复核。
type AIImageInput struct {
	AttachmentID string `json:"attachmentId,omitempty"`
	Name         string `json:"name,omitempty"`
	ContentType  string `json:"contentType"`
	Base64Data   string `json:"-"`
}

// AIReview 仅包含保留在根提示词中的核实证据；两个分区均由业务服务构造，绝不由 API 调用方传入。
type AIReview struct {
	Evidence    [2]map[string]any
	AllowedKeys map[string]bool
}

type AIWorkflowRequest struct {
	Review      *AIReview                   `json:"-"`
	CheckAccess func(context.Context) error `json:"-"`

	TenantID       string         `json:"tenantId,omitempty"`
	Actor          string         `json:"actor,omitempty"`
	RunID          string         `json:"runId"`
	ConversationID string         `json:"conversationId"`
	WorkflowID     string         `json:"workflowId"`
	Question       string         `json:"question"`
	Images         []AIImageInput `json:"-"`
	MCPURL         string         `json:"mcpUrl"`
	Model          string         `json:"model,omitempty"`
	MaxTokens      int            `json:"maxTokens"`
	MCPToken       string         `json:"-"`
	// OneShot 标记不携带对话历史的单次运行（如后台业务研判）。
	OneShot bool `json:"-"`
	// RawConversationID 与 AccessVersion 使进程内运行时可从 AIConversationStore 重载滑动窗口历史，无需在内存中保留会话状态。
	RawConversationID string `json:"-"`
	AccessVersion     string `json:"-"`
	// Timeout 限定整次运行的超时时间；为 0 时使用客户端默认值。
	Timeout time.Duration `json:"-"`
}

type AIWorkflowEvent struct {
	Type       string         `json:"type"`
	RunID      string         `json:"runId,omitempty"`
	WorkflowID string         `json:"workflowId,omitempty"`
	Model      string         `json:"model,omitempty"`
	Text       string         `json:"text,omitempty"`
	Delta      string         `json:"delta,omitempty"`
	Answer     string         `json:"answer,omitempty"`
	Message    string         `json:"message,omitempty"`
	Tool       string         `json:"tool,omitempty"`
	CallID     string         `json:"callId,omitempty"`
	Status     string         `json:"status,omitempty"`
	Success    *bool          `json:"success,omitempty"`
	Code       string         `json:"code,omitempty"`
	Data       map[string]any `json:"data,omitempty"`
	// Usage 与 ToolCalls 在 run.completed 和 run.failed 事件中上报。
	Usage     *model.AIUsage `json:"usage,omitempty"`
	ToolCalls int            `json:"toolCalls,omitempty"`
	// WorkflowVersion 为 Agent 清单版本号，在 run.started 事件中发送。
	WorkflowVersion string `json:"workflowVersion,omitempty"`
}

type AIWorkflowResult struct {
	ReviewMode string `json:"-"`
	RunID      string `json:"runId"`
	WorkflowID string `json:"workflowId,omitempty"`
	Model      string `json:"model,omitempty"`
	Answer     string `json:"answer"`
	// UsageReported 为 false 表示模型服务商未返回 token 用量。
	Usage         model.AIUsage `json:"usage"`
	UsageReported bool          `json:"usageReported,omitempty"`
	ToolCalls     int           `json:"toolCalls,omitempty"`
	// WorkflowVersion 为处理本次运行的 Agent 清单版本号。
	WorkflowVersion string `json:"workflowVersion,omitempty"`
}

type AIWorkflowRuntime interface {
	ListWorkflows(context.Context) ([]AIWorkflowPlugin, error)
	StreamChat(context.Context, AIWorkflowRequest, func(AIWorkflowEvent) error) (AIWorkflowResult, error)
	Health(context.Context) error
}

// AIWorkflowManager 向平台管理 API 暴露动态 Agent 清单管理能力；
// 公共运行时契约（AIWorkflowRuntime）保持只读，且仅返回已启用插件的元数据。
type AIWorkflowManager interface {
	SaveWorkflow(context.Context, AIWorkflowManifest) (AIWorkflowPlugin, error)
	ListWorkflowManifests(context.Context) ([]AIWorkflowManifest, error)
	DeleteWorkflow(context.Context, string) error
}

// BuiltinAIWorkflowIDs 为随运行时内置发布的只读 Agent 标识列表。
var BuiltinAIWorkflowIDs = []string{"alarm-handler", "ops-assistant", "system-observer", "device-health-inspector", "rule-drafter"}

// IsBuiltinAIWorkflow 判断 id 是否为内置只读 Agent。
func IsBuiltinAIWorkflow(id string) bool {
	for _, builtin := range BuiltinAIWorkflowIDs {
		if id == builtin {
			return true
		}
	}
	return false
}

// StoredAIWorkflowManifest 表示单个动态 Agent 的期望状态。
// 删除后的条目仍保留删除标记，以便漏过删除事件的副本能清理本地副本，避免重新扩散该 Agent。
type StoredAIWorkflowManifest struct {
	ID       string
	Manifest AIWorkflowManifest
	Deleted  bool
}

// AIWorkflowManifestStore 持久化供所有运行时副本同步对齐的动态 Agent 清单；各实例本地插件目录仅为副本。
type AIWorkflowManifestStore interface {
	ListAIWorkflowManifests(context.Context) ([]StoredAIWorkflowManifest, error)
	SaveAIWorkflowManifest(context.Context, StoredAIWorkflowManifest) error
}

type KnowledgeBase interface {
	Index(context.Context, string, string, string, []byte) error
	Search(context.Context, string, string, int) ([]string, error)
	Health(context.Context) error
}

type KnowledgeIndexInput struct {
	TenantID       string
	WorkflowID     string
	ProductID      string
	Category       string
	Tags           []string
	DocumentID     string
	ChunkID        string
	ChunkIndex     int
	StartChar      int
	EndChar        int
	CharacterCount int
	OverlapChars   int
	Content        []byte
}

type KnowledgeSearchRequest struct {
	TenantID   string
	WorkflowID string
	Question   string
	ProductIDs []string
	Categories []string
	Tags       []string
	Limit      int
	MinScore   float64
}

type KnowledgeHit struct {
	Filename       string   `json:"filename,omitempty"`
	DocumentID     string   `json:"documentId,omitempty"`
	ChunkID        string   `json:"chunkId,omitempty"`
	WorkflowID     string   `json:"workflowId,omitempty"`
	ProductID      string   `json:"productId,omitempty"`
	Category       string   `json:"category,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	Content        string   `json:"content"`
	Score          float64  `json:"score"`
	ChunkIndex     int      `json:"chunkIndex"`
	StartChar      int      `json:"startChar"`
	EndChar        int      `json:"endChar"`
	CharacterCount int      `json:"characterCount"`
	OverlapChars   int      `json:"overlapChars"`
	// KeywordOnly 标记因向量服务不可用而仅靠关键词匹配命中的结果，此时 Score 为关键词命中占比。
	KeywordOnly bool `json:"keywordOnly,omitempty"`
}

// IsTransient 判断错误是否声明自身可稍后重试（例如外部服务不可达或被限流）。
func IsTransient(err error) bool {
	var t interface{ Transient() bool }
	return errors.As(err, &t) && t.Transient()
}

// MaxKnowledgeQueryRunes 限制知识检索问题的最大字符数：问题会作为单条输入向量化，过长反而会稀释匹配度。
const MaxKnowledgeQueryRunes = 512

// BoundKnowledgeQuery 将检索问题截断到 MaxKnowledgeQueryRunes 个字符以内。
func BoundKnowledgeQuery(q string) string {
	q = strings.TrimSpace(q)
	if r := []rune(q); len(r) > MaxKnowledgeQueryRunes {
		q = strings.TrimSpace(string(r[:MaxKnowledgeQueryRunes]))
	}
	return q
}

// KnowledgeDocumentJobs 供受信任的后台索引器使用；认领与更新均为持久化条件操作，确保已删除文档不会复现。
type KnowledgeDocumentJobs interface {
	ClaimKnowledgeDocument(context.Context) (model.KnowledgeDoc, bool, error)
	UpdateKnowledgeDocument(context.Context, model.KnowledgeDoc) (bool, error)
}

type KnowledgeIndexProgress func(done, total int)

func WithKnowledgeIndexProgress(ctx context.Context, progress KnowledgeIndexProgress) context.Context {
	return context.WithValue(ctx, knowledgeIndexProgressKey{}, progress)
}

type knowledgeIndexProgressKey struct{}

func ReportKnowledgeIndexProgress(ctx context.Context, done, total int) {
	if progress, ok := ctx.Value(knowledgeIndexProgressKey{}).(KnowledgeIndexProgress); ok {
		progress(done, total)
	}
}

// FilteredKnowledgeBase 由支持按工作流元数据过滤的索引实现，与 KnowledgeBase 分离以保持对自定义适配器的兼容。
type FilteredKnowledgeBase interface {
	IndexKnowledge(context.Context, KnowledgeIndexInput) error
	SearchKnowledge(context.Context, KnowledgeSearchRequest) ([]KnowledgeHit, error)
}

// KnowledgeDocumentManager 提供文档级切片查看与删除能力，且不暴露已存储的向量值。
type KnowledgeDocumentManager interface {
	ListKnowledgeChunks(context.Context, string, string) ([]model.KnowledgeChunk, error)
	DeleteKnowledgeDocument(context.Context, string, string, string) error
}

// BatchKnowledgeBase 支持单次调用索引整份文档的所有切片，以便向量服务批量处理请求。
type BatchKnowledgeBase interface {
	IndexKnowledgeBatch(context.Context, []KnowledgeIndexInput) error
}

// RebuildableKnowledgeBase 由向量依赖于当前 Embedding 模型的持久化索引实现。
type RebuildableKnowledgeBase interface {
	NeedsRebuild(context.Context) (bool, error)
	ResetIndex(context.Context) error
	ActivateIndex(context.Context) error
	EmbeddingModel() string
}

// KnowledgeReindexStore 跨租户列出用于重建索引的文档，并在多个 API 副本间串行化重建操作。
// 文档索引任务共享一把仅被索引重建互斥的锁，从而允许副本并发索引文档，同时防止重建在任务运行期间切换索引。
type KnowledgeReindexStore interface {
	ListAllKnowledgeDocs(context.Context) ([]model.KnowledgeDoc, error)
	TryKnowledgeReindexLock(context.Context) (release func(), locked bool, err error)
	TryKnowledgeDocumentLock(context.Context) (release func(), locked bool, err error)
}

// EmbedPurpose 区分检索查询与入库文档；部分 Embedding 模型仅对查询文本要求指令前缀。
type EmbedPurpose string

const (
	EmbedQuery    EmbedPurpose = "query"
	EmbedDocument EmbedPurpose = "document"
)

// Embedder 通过外部 Embedding 服务将文本转为向量；Model 标识向量空间，便于持久化索引检测模型变更。
type Embedder interface {
	Embed(context.Context, []string, EmbedPurpose) ([][]float32, error)
	Model() string
	Health(context.Context) error
}

type Clock interface{ Now() time.Time }
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }
