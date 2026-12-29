// Package logkey 定义全平台共享的结构化日志属性名，
// 便于在日志中心通过统一字段名检索同一租户或设备的日志记录。
package logkey

const (
	// RequestID 是 HTTP 请求 ID（同时通过响应头 X-Request-ID 返回）。
	RequestID = "requestId"
	// Tenant 是租户 ID。
	Tenant = "tenantId"
	// User 是已认证的用户名。
	User = "user"
	// Device 是设备 ID。
	Device = "deviceId"
)
