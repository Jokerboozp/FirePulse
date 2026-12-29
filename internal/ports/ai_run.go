package ports

import (
	"context"
	"errors"

	"iot-platform/internal/model"
)

// AIRequestError 表示因用户可处理的业务原因（权限不足、问题无效、缺少知识库授权等）而拒绝 AI 请求。
// Status 为返回的 HTTP 状态码，Message 原样展示给用户。
type AIRequestError struct {
	Status  int
	Message string
}

func (e *AIRequestError) Error() string { return e.Message }

// AIRejected 构造一个 AIRequestError。
func AIRejected(status int, message string) error {
	return &AIRequestError{Status: status, Message: message}
}

var ErrAIWorkflowRunNotFound = errors.New("AI 工作流已结束或不存在")
var ErrAIWorkflowManagementUnavailable = errors.New("当前 AI 工作流引擎不支持运行管理")
var ErrAIWorkflowStopped = errors.New("AI 工作流已被管理员强制停止")

// PublicAIError 返回可安全用于日志记录和用户提示的错误信息，避免暴露上游模型响应体或内部服务细节。
func PublicAIError(err error) string {
	var rejected *AIRequestError
	switch {
	case err == nil:
		return ""
	case errors.As(err, &rejected):
		return rejected.Message
	case errors.Is(err, ErrAIWorkflowStopped):
		return ErrAIWorkflowStopped.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return "AI 工作流处理超时，请稍后重试"
	case errors.Is(err, context.Canceled):
		return "AI 工作流已取消"
	default:
		return "AI 工作流请求失败，请检查模型配置或稍后重试"
	}
}

// AIWorkflowRun 仅包含运行元数据，绝不包含提示词或凭据。
type AIWorkflowRun struct {
	RunID        string `json:"runId"`
	TenantID     string `json:"tenantId"`
	Actor        string `json:"actor"`
	WorkflowID   string `json:"workflowId"`
	WorkflowName string `json:"workflowName"`
	Model        string `json:"model"`
	Status       string `json:"status"`
	StartedAt    int64  `json:"startedAt"`
}

type AIWorkflowRunManager interface {
	ListWorkflowRuns(context.Context, string) ([]AIWorkflowRun, error)
	StopWorkflowRun(context.Context, string, string) error
}

// AIRunIdentity 表示业务 AI 运行所代表的调用账号。
// 浏览器用户标记 ManagedUser=true，以便 MCP 端点在每次工具调用时实时重检权限与设备范围；
// 其他账号（如内置配置管理员）仅拥有此处列出的工具作用域。
type AIRunIdentity struct {
	TenantID       string
	Username       string
	ManagedUser    bool
	SessionVersion int64
	// AccessVersion 将预加载证据绑定到请求时的权限与设备范围；授权变化后整条待处理提示词将失效。
	AccessVersion string
	// Scopes 为调用方允许使用的 MCP 工具作用域列表。
	Scopes []string
	// Permissions 保留调用方的菜单/API 权限，用于进程内工具鉴权。
	Permissions []string
}

type aiRunIdentityKey struct{}

// WithAIRunIdentity 将调用方身份附加到业务 AI 运行的上下文中。
func WithAIRunIdentity(ctx context.Context, identity AIRunIdentity) context.Context {
	return context.WithValue(ctx, aiRunIdentityKey{}, identity)
}

// AIRunIdentityFrom 从上下文中提取调用方身份；缺少身份时业务运行应失败，严禁静默以系统身份执行。
func AIRunIdentityFrom(ctx context.Context) (AIRunIdentity, bool) {
	identity, ok := ctx.Value(aiRunIdentityKey{}).(AIRunIdentity)
	return identity, ok && identity.Username != ""
}

// MCPToolScope 返回授权调用单个平台 MCP 工具的令牌作用域。
func MCPToolScope(tool string) string { return "mcp:tool:" + tool }

// AIKnowledgeRunScope 将知识库检索工具限定在单个 Agent 关联的文档范围内。
type AIKnowledgeRunScope struct {
	WorkflowID string
	TopK       int
	MinScore   float64
}

// AIRunFilter 筛选已结束的 AI 运行记录；Start 与 End 以毫秒限定 StartedAt，为 0 时忽略。
type AIRunFilter struct {
	TenantID, Actor, WorkflowID, Status string
	RunIDs                              []string
	Start, End                          int64
	Limit, Offset                       int
}

// AIRunStore 持久化每次 AI 运行的结束记录，用于成本与质量复盘。
// 该接口独立于 Repository，从解包后的底层存储获取。
type AIRunStore interface {
	SaveAIRun(context.Context, model.AIRunRecord) error
	// ListAIRuns 按最新在前返回运行记录及筛选后的总数。
	ListAIRuns(context.Context, AIRunFilter) ([]model.AIRunRecord, int, error)
	// AIRunUsage 按报表日与工作流汇总运行数据，按日期从早到晚排序。
	AIRunUsage(context.Context, AIRunFilter) ([]model.AIRunUsage, error)
}

// ErrAIConversationAccessChanged 表示本次轮次目标会话在另一访问权限版本下创建，拒绝追加写入。
var ErrAIConversationAccessChanged = errors.New("权限或设备范围已变化，请新建对话")

// AIConversationStore 按租户与用户保存助手会话。
// 所有方法均按租户、操作人及访问权限版本隔离；他人的会话或过期权限版本的会话均按 model.ErrNotFound 处理。
type AIConversationStore interface {
	// AppendAIConversationTurn 按需创建会话，并在末尾追加本轮消息。
	AppendAIConversationTurn(ctx context.Context, conversation model.AIConversation, messages []model.AIConversationMessage) error
	// ListAIConversations 按最新在前返回会话列表。
	ListAIConversations(ctx context.Context, tenantID, actor, workflowID, accessVersion string, limit int) ([]model.AIConversation, error)
	// GetAIConversation 返回会话及按顺序排列的最近 limit 条消息。
	GetAIConversation(ctx context.Context, tenantID, actor, id, accessVersion string, limit int) (model.AIConversation, []model.AIConversationMessage, error)
	DeleteAIConversation(ctx context.Context, tenantID, actor, id string) error
}
