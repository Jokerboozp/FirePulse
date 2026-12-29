package httpapi

import (
	"math"
	"net/http"
	"strconv"
	"time"

	"iot-platform/internal/ratelimit"
)

// 按账户（租户与用户名）统计 loginFailureWindow 内的登录失败次数；
// 达到 loginMaxFailures 后锁定账户 loginLockout 时长。按账户而非客户端
// 地址计数，是因为浏览器通常通过同一个反向代理地址访问 API。
const (
	loginMaxFailures   = 10
	loginFailureWindow = 15 * time.Minute
	loginLockout       = 15 * time.Minute
)

// loginLimiter 按 loginFailureWindow 固定窗口统计每个账户的登录失败次数；
// 达到 loginMaxFailures 后锁定账户直至窗口结束（最长 loginLockout）。
type loginLimiter struct {
	limiter *ratelimit.Local
	now     func() time.Time
}

func newLoginLimiter(shared *ratelimit.Local) *loginLimiter {
	l := &loginLimiter{limiter: shared, now: time.Now}
	if l.limiter == nil {
		local := ratelimit.NewLocal()
		local.Now = func() time.Time { return l.now() }
		l.limiter = local
	}
	return l
}

func loginKey(account string) string { return "login\x00" + account }

// retryAfter 返回账户剩余锁定时长；为 0 表示允许登录。
func (l *loginLimiter) retryAfter(account string) time.Duration {
	if l == nil {
		return 0
	}

	n, reset := l.limiter.Hits(loginKey(account), loginFailureWindow)
	if n < loginMaxFailures {
		return 0
	}
	return min(reset, loginLockout)
}

func (l *loginLimiter) record(account string, success bool) {
	if l == nil {
		return
	}

	if success {
		l.limiter.Reset(loginKey(account))
		return
	}
	l.limiter.Allow(loginKey(account), math.MaxInt32, loginFailureWindow)
}

// statusRecorder 记录 handler 写入的 HTTP 状态码。
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func lockedOut(w http.ResponseWriter, wait time.Duration) {
	w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
	problem(w, http.StatusTooManyRequests, "登录失败次数过多，请稍后再试")
}
