package httpapi

import (
	"context"
	"iot-platform/internal/devicescope"
	"sync"

	"iot-platform/internal/model"
)

// accessCache 缓存各租户用于请求鉴权的访问控制状态。
// 每次查询先读取租户的权限与站点版本号（两次主键查询），仅在两者均未变化时复用缓存，
// 确保用户、角色、密钥或设备点位变更在紧接着的下一次请求立即生效。
type accessCache struct {
	mu      sync.Mutex
	entries map[string]cachedAccess
}

// maxCachedAccess 限制缓存条目上限：租户标识可能来自未认证的 API Key，
// 防止进程内存被无限制撑大。
const maxCachedAccess = 4096

type cachedAccess struct {
	state        model.AccessState
	hasUnits     bool
	siteRevision int64
	sites        *devicescope.UnitIndex
}

func hasUnitGrants(state model.AccessState) bool {
	for _, u := range state.Users {
		if len(u.UnitIDs) > 0 {
			return true
		}
	}
	for _, r := range state.Roles {
		if len(r.UnitIDs) > 0 {
			return true
		}
	}
	return false
}

// authorizationAccess 返回租户当前的只读访问控制状态；调用方不得修改。
// 单位授权保留为单位 ID，由 scopeFor 结合随状态缓存的站点索引展开。
// 修改权限的处理函数须通过 LoadAccessState 加载独立副本。
func (s *Server) authorizationAccess(ctx context.Context, tenant string) (cachedAccess, error) {
	store, err := s.accessStore()
	if err != nil {
		return cachedAccess{}, err
	}
	revision, err := store.AccessRevision(ctx, tenant)
	if err != nil {
		return cachedAccess{}, err
	}
	s.access.mu.Lock()
	cached, ok := s.access.entries[tenant]
	s.access.mu.Unlock()
	if ok && revision != 0 && cached.state.Revision == revision {
		if !cached.hasUnits {
			return cached, nil
		}
		siteRevision, err := s.sites.Revision(ctx, tenant)
		if err != nil {
			return cachedAccess{}, err
		}
		if cached.siteRevision == siteRevision {
			return cached, nil
		}
	}
	state, err := store.LoadAccessState(ctx, tenant)
	if err != nil {
		return cachedAccess{}, err
	}
	entry, err := s.accessSnapshot(ctx, tenant, state)
	if err != nil {
		return cachedAccess{}, err
	}
	if revision == 0 && len(state.Users) == 0 && len(state.Roles) == 0 && len(state.APIKeys) == 0 {
		// 没有存储权限记录的租户不向任何人授予权限；缓存它只会让伪造的租户名占满缓存。
		return entry, nil
	}
	s.access.mu.Lock()
	if s.access.entries == nil {
		s.access.entries = map[string]cachedAccess{}
	}
	if _, exists := s.access.entries[tenant]; !exists && len(s.access.entries) >= maxCachedAccess {
		for evict := range s.access.entries {
			delete(s.access.entries, evict)
			break
		}
	}
	if previous, exists := s.access.entries[tenant]; !exists || previous.state.Revision < state.Revision || (previous.state.Revision == state.Revision && previous.siteRevision <= entry.siteRevision) {
		s.access.entries[tenant] = entry
	}
	s.access.mu.Unlock()
	return entry, nil
}

// 将单位索引与鉴权快照一并保留，即使缓存淘汰后仍保持一致。
func (s *Server) accessSnapshot(ctx context.Context, tenant string, state model.AccessState) (cachedAccess, error) {
	hasUnits := hasUnitGrants(state)
	entry := cachedAccess{state: state, hasUnits: hasUnits}
	if hasUnits {
		siteState, err := s.sites.Snapshot(ctx, tenant)
		if err != nil {
			return cachedAccess{}, err
		}
		entry.siteRevision = siteState.Revision
		entry.sites = devicescope.NewUnitIndex(siteState)
	}
	return entry, nil
}
