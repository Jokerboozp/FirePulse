package model

// AIConversation 表示单个用户与单个 Agent 的一次助手会话。
// 仅在其所属租户、用户及启动时的访问权限版本下可见；权限变更后与浏览器缓存一致，将开启新会话，确保旧回答不会在权限收窄后继续暴露。
type AIConversation struct {
	ID            string `json:"id"`
	TenantID      string `json:"tenantId"`
	Actor         string `json:"-"`
	WorkflowID    string `json:"workflowId"`
	Title         string `json:"title"`
	AccessVersion string `json:"-"`
	MessageCount  int    `json:"messageCount"`
	CreatedAt     int64  `json:"createdAt"`
	UpdatedAt     int64  `json:"updatedAt"`
}

// AIConversationMessage 表示持久化的一条单边对话消息（提问或回答）。
type AIConversationMessage struct {
	Seq       int    `json:"seq"`
	Role      string `json:"role"`
	Text      string `json:"text"`
	RunID     string `json:"runId,omitempty"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"createdAt"`
}
