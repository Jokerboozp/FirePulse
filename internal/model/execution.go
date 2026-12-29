package model

// ExecutionLease 在所有权切换时使用单调递增的栅栏令牌（fencing token）。
type ExecutionLease struct {
	TenantID  string `json:"tenantId"`
	Resource  string `json:"resource"`
	Owner     string `json:"owner"`
	Endpoint  string `json:"endpoint"`
	Token     int64  `json:"token"`
	ExpiresAt int64  `json:"expiresAt"`
}
