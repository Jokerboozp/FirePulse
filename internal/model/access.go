package model

// AccessState 为租户级访问控制状态，采用乐观并发控制持久化。
type AccessState struct {
	Revision int64          `json:"revision"`
	Users    []PlatformUser `json:"users"`
	Roles    []PlatformRole `json:"roles"`
	APIKeys  []APIKey       `json:"apiKeys,omitempty"`
}
type PlatformUser struct {
	Username    string `json:"username"`
	DisplayName string `json:"displayName"`
	// Email 和 Phone 用于接收消防告警通知（SMTP、IM 提及等）。
	Email        string   `json:"email,omitempty"`
	Phone        string   `json:"phone,omitempty"`
	PasswordHash string   `json:"passwordHash,omitempty"`
	Enabled      bool     `json:"enabled"`
	RoleIDs      []string `json:"roleIds"`
	Permissions  []string `json:"permissions"`
	DeviceScope  string   `json:"deviceScope"`
	DeviceIDs    []string `json:"deviceIds"`
	// UnitIDs 配合所选设备范围，在请求时除 DeviceIDs 外额外授予这些单位下的全部设备权限。
	UnitIDs        []string `json:"unitIds,omitempty"`
	SessionVersion int64    `json:"sessionVersion"`
	// MustChangePassword 表示管理员设置或重置密码后，下次登录须先修改密码才能进行其他访问。
	MustChangePassword bool `json:"mustChangePassword,omitempty"`
}
type PlatformRole struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Permissions []string `json:"permissions"`
	DeviceScope string   `json:"deviceScope"`
	DeviceIDs   []string `json:"deviceIds"`
	UnitIDs     []string `json:"unitIds,omitempty"`
}

// APIKey 允许外部系统以所绑定平台用户的身份调用开放 API：
// 该用户的角色、权限和设备范围依然生效，Capabilities 用于进一步收窄密钥可调用的开放接口。仅存储密钥哈希。
type APIKey struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Username     string   `json:"username"`
	Capabilities []string `json:"capabilities"`
	SecretHash   string   `json:"secretHash,omitempty"`
	Enabled      bool     `json:"enabled"`
	CreatedBy    string   `json:"createdBy,omitempty"`
	CreatedAt    int64    `json:"createdAt"`
	ExpiresAt    int64    `json:"expiresAt,omitempty"`
}

const (
	APICapabilityAlarmsRead     = "alarms:read"
	APICapabilityAlarmsHandle   = "alarms:handle"
	APICapabilityMessagesRead   = "messages:read"
	APICapabilityMessagesReport = "messages:report"
	APICapabilityAIChat         = "ai:chat"
)

// APICapabilities 列出可授予 API 密钥的全部能力项。
var APICapabilities = []string{APICapabilityAlarmsRead, APICapabilityAlarmsHandle, APICapabilityMessagesRead, APICapabilityMessagesReport, APICapabilityAIChat}
