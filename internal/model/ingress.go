package model

import (
	"errors"
	"time"
)

var ErrNotFound = errors.New("not found")
var ErrResourceInUse error = Conflict("resource is referenced")
var ErrInvalidIngress error = Invalid("invalid ingress message")

// ErrBackpressure 在解析与存储积压超过阈值时拒绝新的原始报文；发送方稍后重试，待积压消化后恢复。
var ErrBackpressure error = Unavailable("ingest paused: processing backlog above limit, retry later")

// ErrStaleClaim 表示处理认领在租约过期后已被其他 Worker 接管，原持有者不得再记录完成状态。
var ErrStaleClaim = errors.New("processing claim was taken over by another worker")

// ErrPermanent 标记无法通过重试恢复的消费错误（如格式错误或非法内容）。
// 消费者会将此类消息立即转入死信主题；其余错误均视为可重试的瞬时错误。
var ErrPermanent = errors.New("permanent message error")

// Permanent 包装 err，使 errors.Is(err, ErrPermanent) 成立。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

type permanentError struct{ error }

func (e permanentError) Unwrap() []error { return []error{e.error, ErrPermanent} }

// ErrConcurrentUpdate 表示乐观并发重试次数已耗尽。
var ErrConcurrentUpdate error = Conflict("concurrent update; retry")

// StandardClaim 表示跨 Worker 认领标准消息进行业务处理的结果。
type StandardClaim struct {
	// ShouldProcess 为 true 表示当前 Worker 持有该处理认领。
	ShouldProcess bool
	// Created 为 true 表示消息记录由本次调用首次写入。
	Created bool
	// Token 用作完成态栅栏：仅最新一次认领可将消息标记为已处理。
	Token int64
	// Busy 为 true 表示其他活跃 Worker 正持有该认领，应在 RetryAfter 后重试。
	Busy       bool
	HeldBy     string
	RetryAfter time.Duration
}
