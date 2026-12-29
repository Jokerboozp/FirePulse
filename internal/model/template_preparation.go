package model

// VerificationRules 描述设备模板所要求的现场接入验收条件，独立于业务告警状态与设备启用标志。
type VerificationRules struct {
	Mode                 string   `json:"mode"`
	MinMessages          int      `json:"minMessages"`
	WindowSeconds        int      `json:"windowSeconds"`
	MaxGapSeconds        int      `json:"maxGapSeconds"`
	RequiredMessageTypes []string `json:"requiredMessageTypes,omitempty"`
	RequiredProperties   []string `json:"requiredProperties,omitempty"`
	RequiredEvents       []string `json:"requiredEvents,omitempty"`
}

type VerificationCheck struct {
	Key    string `json:"key"`
	Label  string `json:"label"`
	State  string `json:"state"`
	Detail string `json:"detail"`
}

type DeviceVerification struct {
	Status             string              `json:"status"`
	DeviceID           string              `json:"deviceId"`
	ProductID          string              `json:"productId"`
	Fingerprint        string              `json:"fingerprint"`
	ProtocolID         string              `json:"protocolId"`
	Version            string              `json:"version"`
	ProfileID          string              `json:"profileId,omitempty"`
	ProfileFingerprint string              `json:"profileFingerprint,omitempty"`
	Checks             []VerificationCheck `json:"checks"`
	RawMessageIDs      []string            `json:"rawMessageIds"`
	MessageCount       int                 `json:"messageCount"`
	VerifiedAt         int64               `json:"verifiedAt,omitempty"`
	CheckedAt          int64               `json:"checkedAt"`
	Since              int64               `json:"since"`
}
