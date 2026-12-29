package model

import (
	"encoding/json"
)

var ErrOnboardingChanged error = Conflict("接入记录已发生变化，请刷新后重试")

// OnboardingRecord 是带版本号的租户级控制面接入记录。Body 严禁包含明文设备凭据，Kind 和 OwnerID 创建后不可变。
type OnboardingRecord struct {
	TenantID  string          `json:"tenantId"`
	ID        string          `json:"id"`
	OwnerID   string          `json:"ownerId"`
	Kind      string          `json:"kind"`
	Status    string          `json:"status"`
	Revision  int64           `json:"revision"`
	CreatedAt int64           `json:"createdAt"`
	UpdatedAt int64           `json:"updatedAt"`
	Body      json.RawMessage `json:"body"`
}
