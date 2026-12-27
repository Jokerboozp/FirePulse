package ratelimit

import (
	"testing"
	"time"
)

func TestLocalFixedWindow(t *testing.T) {
	now := time.Unix(1000, 0)
	l := NewLocal()
	l.Now = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		if ok := l.Allow("k", 3, time.Second); !ok {
			t.Fatal("rejected within budget")
		}
	}
	if ok := l.Allow("k", 3, time.Second); ok {
		t.Fatal("budget exceeded")
	}
	if n, reset := l.Hits("k", time.Second); n != 3 || reset != time.Second {
		t.Fatal(n, reset)
	}
	now = now.Add(time.Second)
	if ok := l.Allow("k", 3, time.Second); !ok {
		t.Fatal("next window rejected")
	}
	l.Reset("k")
	if n, _ := l.Hits("k", time.Second); n != 0 {
		t.Fatal("reset kept count")
	}
}
