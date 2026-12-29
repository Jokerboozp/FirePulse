package model

type ThingField struct {
	Writable    bool   `json:"writable,omitempty"`
	Identifier  string `json:"identifier"`
	Name        string `json:"name"`
	DataType    string `json:"dataType"`
	Unit        string `json:"unit,omitempty"`
	Description string `json:"description,omitempty"`
	Required    bool   `json:"required,omitempty"`
	// Min 和 Max 限定数值字段的有效范围；超出范围的值会标记为数据质量异常，而非直接拒收。
	Min *float64 `json:"min,omitempty"`
	Max *float64 `json:"max,omitempty"`
	// AlarmLow 和 AlarmHigh 为字段的告警参考阈值，供规则编写与 AI 研判参考；实际告警仍由规则判定。
	AlarmLow  *float64 `json:"alarmLow,omitempty"`
	AlarmHigh *float64 `json:"alarmHigh,omitempty"`
}

// Numeric 判断该字段是否为数值类型。
func (f ThingField) Numeric() bool { return f.DataType == "number" || f.DataType == "integer" }

type ThingOperation struct {
	Identifier string       `json:"identifier"`
	Name       string       `json:"name"`
	Fields     []ThingField `json:"fields,omitempty"`
}
type ThingModel struct {
	Properties []ThingField     `json:"properties"`
	Events     []ThingOperation `json:"events"`
	Commands   []ThingOperation `json:"commands"`
}

type DeviceStateEvent struct {
	State      DeviceState `json:"state"`
	RecordedAt int64       `json:"recordedAt"`
}
type CredentialRevocation struct {
	ID        string `json:"id"`
	TenantID  string `json:"tenantId"`
	DeviceID  string `json:"deviceId"`
	Username  string `json:"username"`
	Status    string `json:"status"`
	LastError string `json:"lastError,omitempty"`
	CreatedAt int64  `json:"createdAt"`
	UpdatedAt int64  `json:"updatedAt"`
}
type DeviceCommand struct {
	Confirmed bool           `json:"confirmed,omitempty"`
	ID        string         `json:"id"`
	TenantID  string         `json:"tenantId"`
	ProductID string         `json:"productId"`
	DeviceID  string         `json:"deviceId"`
	Type      string         `json:"type"`
	Data      map[string]any `json:"data"`
	Status    string         `json:"status"`
	LastError string         `json:"lastError,omitempty"`
	Reply     map[string]any `json:"reply,omitempty"`
	CreatedAt int64          `json:"createdAt"`
	UpdatedAt int64          `json:"updatedAt"`
}

// ObservedOutcome 在不伪造执行结果的前提下投射有界等待状态；后续到达的已鉴权设备回复仍可补充最终结果。
func (c DeviceCommand) ObservedOutcome(now int64) DeviceCommand {
	if c.Status == "QUEUED" {
		c.Status, c.LastError = "UNKNOWN", "现场命令执行器已移除，历史命令不会自动重发；请核实设备状态"
		return c
	}
	if (c.Status == "SENT" || c.Status == "DISPATCHING") && c.CreatedAt > 0 && now-c.CreatedAt >= 30000 {
		c.Status = "UNKNOWN"
		c.LastError = "30 秒内未收到设备执行结果；请核实设备，不自动重试"
	}
	return c
}
