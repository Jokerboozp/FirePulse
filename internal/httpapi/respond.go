package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iot-platform/internal/devicescope"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"iot-platform/internal/auth"
	"iot-platform/internal/logctx"
	"iot-platform/internal/model"
)

func randomHex(size int) string {
	b := make([]byte, size)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func (s *Server) audit(r *http.Request, action, targetType, targetID string, details map[string]any) {
	c := claims(r)
	// 代理可能在收到下载最后一个字节后立即关闭请求；
	// 保留请求上下文范围，但独立完成审计记录写入。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
	defer cancel()
	s.engine.RecordAudit(ctx, model.AuditLog{TenantID: c.TenantID, Actor: c.Username, Action: action, TargetType: targetType, TargetID: targetID, Details: details, CreatedAt: time.Now().UnixMilli()})
}

// 错误响应中的机器可读错误码；调用方应按 code 判断，而非依赖可能变动的中文 detail 文案。
const (
	codeRoleDenied        = "ROLE_DENIED"
	codeDeviceScopeDenied = "DEVICE_SCOPE_DENIED"
)

func ginProblemCode(c *gin.Context, status int, code, detail string) {
	c.Header("Cache-Control", "no-store")
	c.JSON(status, gin.H{"type": "about:blank", "title": http.StatusText(status), "status": status, "code": code, "detail": detail})
}

func problemCode(w http.ResponseWriter, status int, code, detail string) {
	write(w, status, map[string]any{"type": "about:blank", "title": http.StatusText(status), "status": status, "code": code, "detail": detail})
}

func ginProblem(c *gin.Context, status int, detail string) {
	c.Header("Cache-Control", "no-store")
	c.JSON(status, gin.H{"type": "about:blank", "title": http.StatusText(status), "status": status, "detail": detail})
}

func claims(r *http.Request) auth.Claims {
	v, _ := r.Context().Value(claimsKey).(auth.Claims)
	return v
}

// defaultTenant 为未传 tenantId 登录时的默认租户：取 IOT_ADMIN_TENANTS 中配置的首个租户，
// 若未配置则回退为 tenant_001。
func defaultTenant(configured []string) string {
	for _, tenantID := range configured {
		if tenantID = strings.TrimSpace(tenantID); tenantID != "" {
			return tenantID
		}
	}
	return "tenant_001"
}

func adminTenantAllowed(configured []string, requested string) bool {
	if len(configured) == 0 {
		configured = []string{defaultTenant(nil)}
	}
	requested = strings.TrimSpace(requested)
	for _, tenantID := range configured {
		if strings.TrimSpace(tenantID) == requested {
			return true
		}
	}
	return false
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 10<<20)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			problem(w, http.StatusRequestEntityTooLarge, "request body is too large")
			return err
		}
		problem(w, 400, "invalid request: "+err.Error())
		return err
	}
	return nil
}

func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	// API 响应包含租户级可变状态，禁止浏览器和反向代理缓存，避免变更后返回过期工作流目录。
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// internalError 处理未预期的失败且不向外部暴露原始错误文本：
// 存储和依赖报错可能包含主机地址、SQL 或凭据。响应中的编号与日志记录一一对应。
func (s *Server) internalError(w http.ResponseWriter, r *http.Request, err error) {
	reference := logctx.RequestID(r.Context())
	if reference == "" {
		reference = randomHex(6)
	}
	if s.log != nil {
		s.log.ErrorContext(r.Context(), "request failed", "reference", reference, "method", r.Method, "path", r.URL.Path, "error", err)
	}
	write(w, http.StatusInternalServerError, map[string]any{"type": "about:blank", "title": http.StatusText(http.StatusInternalServerError), "status": http.StatusInternalServerError, "detail": "服务内部错误，请稍后重试；如持续出现请提供编号 " + reference + " 联系管理员", "traceId": reference})
}

// scopeDenied 处理超出调用方设备范围的请求：
// 读取操作返回 404 以避免暴露设备存在性，修改操作返回 403 与 DEVICE_SCOPE_DENIED。
func scopeDenied(w http.ResponseWriter, r *http.Request, detail string) {
	if isRead(r.Method) {
		problem(w, http.StatusNotFound, "资源不存在或无访问权限")
		return
	}
	problemCode(w, http.StatusForbidden, codeDeviceScopeDenied, detail)
}

func isRead(method string) bool { return method == http.MethodGet || method == http.MethodHead }

// statusError 表示自带 HTTP 状态码的领域错误（如 onboarding.EnrollError）。
type statusError interface {
	error
	StatusCode() int
}

// fail 按错误类别返回响应：超出请求设备范围（读返回 404，写返回 403）、自带状态码的错误，
// 其次依次处理 model.ErrNotFound（404）、model.ErrInvalid（422）、model.ErrConflict（409）、
// model.ErrForbidden（403）和 model.ErrUnavailable（503）。其余视为未预期错误：记录日志并
// 返回带 detail 与追踪编号的 500（见 failure），当 detail 为空时返回通用提示（见 internalError）。
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error, detail string) {
	var own statusError
	var domain *model.Error
	switch {
	case errors.Is(err, devicescope.ErrDenied):
		scopeDenied(w, r, devicescope.ErrDenied.Error())
	case errors.As(err, &own):
		problem(w, own.StatusCode(), own.Error())
	case errors.As(err, &domain):
		problem(w, categoryStatus(domain.Category), domain.Message)
	case errors.Is(err, model.ErrNotFound):
		problem(w, http.StatusNotFound, "资源不存在或无访问权限")
	case errors.Is(err, model.ErrInvalid), errors.Is(err, model.ErrConflict), errors.Is(err, model.ErrForbidden), errors.Is(err, model.ErrUnavailable):
		problem(w, categoryStatus(err), err.Error())
	case detail == "":
		s.internalError(w, r, err)
	default:
		s.failure(w, r, err, detail)
	}
}

// categoryStatus 返回 model 错误类别对应的 HTTP 状态码。
func categoryStatus(err error) int {
	switch {
	case errors.Is(err, model.ErrInvalid):
		return http.StatusUnprocessableEntity
	case errors.Is(err, model.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, model.ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, model.ErrUnavailable):
		return http.StatusServiceUnavailable
	case errors.Is(err, model.ErrNotFound):
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}

// failure 返回带中文提示与追踪编号的 500 响应，并在同一编号下记录 err 便于运维排查（"request failed"）。
// handler 应使用此方法替代会丢失错误信息的 problem(w, 500, …)。
func (s *Server) failure(w http.ResponseWriter, r *http.Request, err error, detail string) {
	if err == nil {
		err = errors.New(detail)
	}
	reference := logctx.RequestID(r.Context())
	if reference == "" {
		reference = randomHex(6)
	}
	if s.log != nil {
		s.log.ErrorContext(r.Context(), "request failed", "reference", reference, "method", r.Method, "path", r.URL.Path, "detail", detail, "error", err)
	}
	write(w, http.StatusInternalServerError, map[string]any{"type": "about:blank", "title": http.StatusText(http.StatusInternalServerError), "status": http.StatusInternalServerError, "detail": detail + "（编号 " + reference + "）", "traceId": reference})
}

func problem(w http.ResponseWriter, status int, detail string) {
	write(w, status, map[string]any{"type": "about:blank", "title": http.StatusText(status), "status": status, "detail": detail})
}

func i64(v string) int64 { n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64); return n }

func intval(v string, d int) int {
	n, e := strconv.Atoi(v)
	if e != nil {
		return d
	}
	return n
}

func cleanStringList(values []string, maximum, maxLength int) []string {
	out := make([]string, 0, min(len(values), maximum))
	seen := map[string]struct{}{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || len([]rune(value)) > maxLength {
			continue
		}
		key := strings.ToLower(value)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, value)
		if len(out) >= maximum {
			break
		}
	}
	return out
}

func dedupTrimmedIDs(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, raw := range values {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// 长耗时操作保留自身执行时限，并额外预留一小段窗口用于返回结果或超时错误。
// 普通路由沿用服务端 60 秒写超时；流式 handler 自行管理超时。
func extendReadDeadline(w http.ResponseWriter, budget time.Duration) {
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(budget))
}

func extendWriteDeadline(w http.ResponseWriter, r *http.Request, budget time.Duration) {
	deadline := time.Now().Add(budget)
	if parent, ok := r.Context().Deadline(); ok && parent.Before(deadline) {
		deadline = parent
	}
	_ = http.NewResponseController(w).SetWriteDeadline(deadline.Add(30 * time.Second))
}

func responseContext(w http.ResponseWriter, r *http.Request, budget time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(r.Context(), budget)
	extendWriteDeadline(w, r.WithContext(ctx), budget)
	return ctx, cancel
}
