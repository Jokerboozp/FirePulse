// Package logctx 将请求身份信息注入日志记录：所有携带请求上下文的日志都会附加请求 ID，
// 并在认证通过后附加租户与用户，便于关联查询同一次请求的完整日志。
package logctx

import (
	"context"
	"iot-platform/internal/logkey"
	"log/slog"

	"iot-platform/internal/auth"
)

type requestIDKey struct{}

// WithRequestID 返回携带请求 ID 的上下文。
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestID 返回 ctx 中携带的请求 ID（若存在）。
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// Handler 从日志记录的上下文中提取并附加 requestId、tenantId 和 user 属性。
// 未携带上下文的日志（如 slog.Info 而非 InfoContext）原样透传。
type Handler struct{ slog.Handler }

// NewHandler 包装底层 slog.Handler。
func NewHandler(next slog.Handler) *Handler { return &Handler{Handler: next} }

func (h *Handler) Handle(ctx context.Context, r slog.Record) error {
	if ctx != nil {
		if id := RequestID(ctx); id != "" {
			r.AddAttrs(slog.String(logkey.RequestID, id))
		}
		if claims, ok := auth.ClaimsFromContext(ctx); ok {
			if claims.TenantID != "" {
				r.AddAttrs(slog.String(logkey.Tenant, claims.TenantID))
			}
			if claims.Username != "" {
				r.AddAttrs(slog.String(logkey.User, claims.Username))
			}
		}
	}
	return h.Handler.Handle(ctx, r)
}

func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &Handler{Handler: h.Handler.WithAttrs(attrs)}
}

func (h *Handler) WithGroup(name string) slog.Handler {
	return &Handler{Handler: h.Handler.WithGroup(name)}
}
