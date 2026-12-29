package core

import (
	"context"
	"errors"
	"sync"
	"time"

	"iot-platform/internal/model"
)

const maxLookupCacheEntries = 4096

type lookupKey struct{ tenant, id string }
type lookupEntry[T any] struct {
	done    chan struct{}
	value   T
	err     error
	expires time.Time
}

// lookupCache 负责合并并发加载、限制缓存条目上限，并在使用时清理过期值。
// 删除条目时会同时将其进行中的加载请求解绑，确保加载完成后不会重新写入
// 已失效的租户数据或覆盖更新的结果。缓存值为共享数据，调用方必须只读访问。
type lookupCache[T any] struct {
	mu      sync.RWMutex
	entries map[lookupKey]*lookupEntry[T]
	sweepAt time.Time
}

func (c *lookupCache[T]) get(ctx context.Context, tenant, id string, ttl time.Duration, cacheMissing bool, load func(context.Context) (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	key, now := lookupKey{tenant, id}, time.Now()
	c.mu.RLock()
	cached := c.entries[key]
	fresh := cached != nil && (cached.expires.IsZero() || now.Before(cached.expires)) && now.Before(c.sweepAt)
	c.mu.RUnlock()
	if fresh {
		return waitLookup(ctx, cached)
	}
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[lookupKey]*lookupEntry[T])
	}
	if !now.Before(c.sweepAt) {
		for key, entry := range c.entries {
			if !entry.expires.IsZero() && !now.Before(entry.expires) {
				delete(c.entries, key)
			}
		}
		c.sweepAt = now.Add(ttl)
	}
	if entry := c.entries[key]; entry != nil && (entry.expires.IsZero() || now.Before(entry.expires)) {
		c.mu.Unlock()
		return waitLookup(ctx, entry)
	}
	// 达到容量上限时淘汰一个已完成加载的条目；若所有槽位均在加载中，
	// 则直接执行不缓存的加载，避免 map 无限增长或阻塞其他无关 key。
	if len(c.entries) >= maxLookupCacheEntries {
		for key, entry := range c.entries {
			if !entry.expires.IsZero() {
				delete(c.entries, key)
				break
			}
		}
	}
	entry := &lookupEntry[T]{done: make(chan struct{})}
	if len(c.entries) < maxLookupCacheEntries {
		c.entries[key] = entry
	}
	c.mu.Unlock()
	value, err := load(ctx)
	c.mu.Lock()
	entry.value, entry.err = value, err
	entry.expires = time.Now().Add(ttl)
	if c.entries[key] == entry && err != nil && !(cacheMissing && errors.Is(err, model.ErrNotFound)) {
		delete(c.entries, key)
	}
	close(entry.done)
	c.mu.Unlock()
	return value, err
}

func (c *lookupCache[T]) invalidate(tenant string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.entries {
		if key.tenant == tenant {
			delete(c.entries, key)
		}
	}
}

func waitLookup[T any](ctx context.Context, entry *lookupEntry[T]) (T, error) {
	select {
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	case <-entry.done:
		return entry.value, entry.err
	}
}
