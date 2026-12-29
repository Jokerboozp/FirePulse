package model

// AIUsage 表示模型服务商上报的单次运行 token 用量。
type AIUsage struct {
	InputTokens     int64 `json:"inputTokens"`
	OutputTokens    int64 `json:"outputTokens"`
	CacheReadTokens int64 `json:"cacheReadTokens"`
	ReasoningTokens int64 `json:"reasoningTokens"`
}

// Add 累加另一份用量记录。
func (u *AIUsage) Add(other AIUsage) {
	u.InputTokens += other.InputTokens
	u.OutputTokens += other.OutputTokens
	u.CacheReadTokens += other.CacheReadTokens
	u.ReasoningTokens += other.ReasoningTokens
}

// 记录在 AIRunRecord.Status 中的 AI 运行状态常量。
const (
	AIRunSucceeded = "SUCCEEDED"
	AIRunFailed    = "FAILED"
	AIRunStopped   = "STOPPED"
	AIRunTimeout   = "TIMEOUT"
)

// AIRunRecord 是单次工作流运行的结束记录。仅保存元数据与字节大小，绝不存储提示词、回答内容或凭据。
type AIRunRecord struct {
	RunID         string  `json:"runId"`
	TenantID      string  `json:"tenantId"`
	Actor         string  `json:"actor"`
	WorkflowID    string  `json:"workflowId"`
	PromptVersion string  `json:"promptVersion,omitempty"`
	Model         string  `json:"model,omitempty"`
	InputBytes    int     `json:"inputBytes"`
	OutputBytes   int     `json:"outputBytes"`
	Usage         AIUsage `json:"usage"`
	// UsageReported 为 false 表示运行时未返回 token 用量。
	UsageReported bool   `json:"usageReported"`
	ToolCalls     int    `json:"toolCalls"`
	DurationMs    int64  `json:"durationMs"`
	Status        string `json:"status"`
	Error         string `json:"error,omitempty"`
	StartedAt     int64  `json:"startedAt"`
	FinishedAt    int64  `json:"finishedAt"`
}

// AIRunUsage 汇总单个工作流在某一报表日的运行情况。
type AIRunUsage struct {
	Day        string  `json:"day"`
	WorkflowID string  `json:"workflowId"`
	Runs       int     `json:"runs"`
	Failed     int     `json:"failed"`
	Usage      AIUsage `json:"usage"`
	ToolCalls  int     `json:"toolCalls"`
	DurationMs int64   `json:"durationMs"`
}
