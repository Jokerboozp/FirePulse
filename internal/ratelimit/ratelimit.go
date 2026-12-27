// Package ratelimit provides fixed-window budgets per process.
package ratelimit

import (
	"sync"
	"time"
)

// tableLimit bounds tracked keys; expired windows are swept first.
const tableLimit = 100000

type window struct {
	start, end time.Time
	count      int
}

// Local is an in-process fixed-window limiter.
type Local struct {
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
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.Now()
	w := l.current(key, d, now)
	if w.count >= limit {
		return false
	}
	if _, tracked := l.keys[key]; !tracked && len(l.keys) >= tableLimit {
		if now.Sub(l.lastSweep) >= time.Second {
			// A key whose window has ended equals an absent key.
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
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.Now()
	w := l.current(key, d, now)
	return w.count, w.start.Add(d).Sub(now)
}

func (l *Local) Reset(key string) {
	l.mu.Lock()
	delete(l.keys, key)
	l.mu.Unlock()

}
