package ratelimit

import (
	"context"
	"github.com/redis/go-redis/v9"
	"math"
	"time"
)

type sharedWindow struct{ client *redis.Client }

func NewShared(c *redis.Client) *Local { return &Local{shared: &sharedWindow{c}, Now: time.Now} }

var increment = redis.NewScript(`local n=redis.call('INCR',KEYS[1])
if n==1 then redis.call('PEXPIRE',KEYS[1],ARGV[1]) end
return n`)

func (w sharedWindow) allow(key string, limit int, d time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	now := time.Now()
	ttl := now.Truncate(d).Add(d).Sub(now)
	n, err := increment.Run(ctx, w.client, []string{"fp:rate:" + key}, max(1, ttl.Milliseconds())).Int()
	return err == nil && n <= limit
}
func (w sharedWindow) hits(key string, d time.Duration) (int, time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	n, err := w.client.Get(ctx, "fp:rate:"+key).Int()
	if err != nil && err != redis.Nil {
		return math.MaxInt, d
	}
	now := time.Now()
	return n, now.Truncate(d).Add(d).Sub(now)
}
func (w sharedWindow) reset(key string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	w.client.Del(ctx, "fp:rate:"+key)
}
