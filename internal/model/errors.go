package model

import "errors"

// 错误分类决定领域错误的 HTTP 响应映射。领域错误归属某一分类（通过 Invalid、Conflict、Forbidden 或
// Unavailable 构造，或用 %w 包装分类错误），HTTP 层只需按分类映射而无需感知各领域的具体错误。ErrNotFound 为未找到分类。
var (
	// ErrInvalid 标记请求内容违反业务规则（422）。
	ErrInvalid = errors.New("invalid request")
	// ErrConflict 标记变更与当前状态冲突，例如版本过期或重复（409）。
	ErrConflict = errors.New("conflict with the current state")
	// ErrForbidden 标记调用方无权执行的操作（403）。
	ErrForbidden = errors.New("operation not allowed")
	// ErrUnavailable 标记依赖项暂时不可用（503）。
	ErrUnavailable = errors.New("temporarily unavailable")
	// ErrReplayBusy 在租户或平台活动回放数已达上限时拒绝新的回放请求。
	ErrReplayBusy = Conflict("已有回放任务在运行，请等待其完成或先取消")
	// ErrReplayNotRunning 拒绝取消未在运行的回放任务。
	ErrReplayNotRunning = Conflict("回放任务未在运行或已结束")
)

// Error 表示携带面向调用方提示消息与错误分类的领域错误。
type Error struct {
	Category error
	Message  string
}

func (e *Error) Error() string { return e.Message }

func (e *Error) Unwrap() error { return e.Category }

// Invalid 构造携带指定消息的 ErrInvalid 错误。
func Invalid(message string) *Error { return &Error{Category: ErrInvalid, Message: message} }

// Conflict 构造携带指定消息的 ErrConflict 错误。
func Conflict(message string) *Error { return &Error{Category: ErrConflict, Message: message} }

// Unavailable 构造携带指定消息的 ErrUnavailable 错误。
func Unavailable(message string) *Error { return &Error{Category: ErrUnavailable, Message: message} }
