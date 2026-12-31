// Package ratelimit 提供进程内固定时间窗口限流能力。
package ratelimit

import (
	"sync"
	"time"
)

// tableLimit 限制同时追踪的键数量上限，超限时先清理已过期窗口。
const tableLimit = 100000

type window struct {
	start, end time.Time
	count      int
}

// Local 是进程内固定时间窗口限流器。
type Local struct {
	shared    *sharedWindow
	mu        sync.Mutex
	keys      map[string]window
	lastSweep time.Time
	Now       func() time.Time
}

func NewLocal() *Local { return &Local{keys: map[string]window{}, Now: time.Now} }

func (l *Local) current(key string, d time.Duration, now time.Time) window {
	w := l.keys[key]
	start := now.Truncate(d)
	if !w.start.Equal(start) {
		w = window{start: start, end: start.Add(d)}
	}
	return w
}

func (l *Local) Allow(key string, limit int, d time.Duration) bool {
	if l.shared != nil {
		return l.shared.allow(key, limit, d)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.Now()
	w := l.current(key, d, now)
	if w.count >= limit {
		return false
	}
	if _, tracked := l.keys[key]; !tracked && len(l.keys) >= tableLimit {
		if now.Sub(l.lastSweep) >= time.Second {
			// 窗口已过期的键等价于不存在的键。
			for k, v := range l.keys {
				if !now.Before(v.end) {
					delete(l.keys, k)
				}
			}
			l.lastSweep = now
		}
		if len(l.keys) >= tableLimit {
			return false
		}
	}
	w.count++
	l.keys[key] = w
	return true
}

func (l *Local) Hits(key string, d time.Duration) (int, time.Duration) {
	if l.shared != nil {
		return l.shared.hits(key, d)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.Now()
	w := l.current(key, d, now)
	return w.count, w.start.Add(d).Sub(now)
}

func (l *Local) Reset(key string) {
	if l.shared != nil {
		l.shared.reset(key)
		return
	}
	l.mu.Lock()
	delete(l.keys, key)
	l.mu.Unlock()

}
