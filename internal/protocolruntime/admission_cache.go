package protocolruntime

import (
	"strings"
	"sync"
	"time"

	"iot-platform/internal/model"
)

// admissionTTL 限制已禁用或已变更的接入配置、产品、绑定、协议版本或设备在热路径上的最长缓存时间；
// 本地变更可通过 ProtocolsChanged 立即失效缓存。
const admissionTTL = 2 * time.Second

type ttlEntry[T any] struct {
	value T
	at    time.Time
}

type ttlMap[T any] struct {
	items map[string]ttlEntry[T]
}

func (m *ttlMap[T]) get(key string) (T, bool) {
	v, found := m.items[key]
	return v.value, found && time.Since(v.at) < admissionTTL
}

func (m *ttlMap[T]) put(key string, value T) {
	if m.items == nil || len(m.items) > 4096 {
		m.items = map[string]ttlEntry[T]{}
	}
	m.items[key] = ttlEntry[T]{value: value, at: time.Now()}
}

func (m *ttlMap[T]) invalidate(prefix string) {
	if prefix == "" {
		m.items = nil
		return
	}
	for k := range m.items {
		if strings.HasPrefix(k, prefix) {
			delete(m.items, k)
		}
	}
}

type cachedAdmission struct {
	ok     bool
	config string
}

type admissionCache struct {
	mu       sync.RWMutex
	profiles ttlMap[cachedAdmission]
	products ttlMap[cachedAdmission]
	bindings ttlMap[model.ProductProtocolBinding]
	releases ttlMap[model.ProtocolRelease]
	devices  ttlMap[model.ManagedDevice]
}

func cacheGet[T any](mu *sync.RWMutex, m *ttlMap[T], key string) (T, bool) {
	mu.RLock()
	defer mu.RUnlock()
	return m.get(key)
}

func cachePut[T any](mu *sync.RWMutex, m *ttlMap[T], key string, value T) {
	mu.Lock()
	defer mu.Unlock()
	m.put(key, value)
}

func (c *admissionCache) invalidate(tenantID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	prefix := ""
	if tenantID != "" {
		prefix = tenantID + "\x00"
	}
	c.profiles.invalidate(prefix)
	c.products.invalidate(prefix)
	c.bindings.invalidate(prefix)
	c.releases.invalidate(prefix)
	c.devices.invalidate(prefix)
}

// ProtocolsChanged 使指定 tenantID（为空时表示全部租户）的协议绑定、版本、接入配置、产品与设备缓存立即失效。
func (r *Listeners) ProtocolsChanged(tenantID string) {
	r.checks.invalidate(tenantID)
}
