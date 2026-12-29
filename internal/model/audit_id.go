package model

import (
	"crypto/rand"
	"encoding/hex"
)

// NewAuditID 生成新的审计记录 ID（"audit_" 加 20 位随机十六进制字符）。
// Engine.RecordAudit 会为未携带 ID 的记录自动分配。
func NewAuditID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return "audit_" + hex.EncodeToString(b)
}
