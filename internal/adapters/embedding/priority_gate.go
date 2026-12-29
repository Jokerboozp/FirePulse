package embedding

import (
	"context"
	"sync"
)

// priorityGate 在 CPU 受限的本地 Embedding 服务上隔离在线检索查询（EmbedQuery）
// 与后台文档入库批次（EmbedDocument）。在线查询优先获取槽位；后台入库在有查询等待时
// 主动让行，且并发批次上限为 1。
type priorityGate struct {
	mu             sync.Mutex
	cond           *sync.Cond
	maxTotal       int
	activeQueries  int
	activeDocs     int
	waitingQueries int
}

func newPriorityGate(maxTotal int) *priorityGate {
	if maxTotal < 2 {
		maxTotal = 2
	}
	g := &priorityGate{maxTotal: maxTotal}
	g.cond = sync.NewCond(&g.mu)
	return g
}

func (g *priorityGate) acquire(ctx context.Context, isQuery bool) (func(), error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	g.mu.Lock()
	if isQuery {
		g.waitingQueries++
	}
	stopWatch := context.AfterFunc(ctx, func() {
		g.mu.Lock()
		g.cond.Broadcast()
		g.mu.Unlock()
	})
	defer stopWatch()

	for {
		if ctx.Err() != nil {
			if isQuery {
				g.waitingQueries--
			}
			g.cond.Broadcast()
			g.mu.Unlock()
			return nil, ctx.Err()
		}
		if isQuery {
			if g.activeQueries+g.activeDocs < g.maxTotal {
				g.waitingQueries--
				g.activeQueries++
				g.mu.Unlock()
				return func() {
					g.mu.Lock()
					g.activeQueries--
					g.cond.Broadcast()
					g.mu.Unlock()
				}, nil
			}
		} else {
			// 后台入库在有在线查询等待时让行，且最多仅允许 1 个文档批次在途，
			// 确保至少预留 1 个并发槽位供在线查询立即使用。
			if g.waitingQueries == 0 && g.activeDocs < 1 && g.activeQueries+g.activeDocs < g.maxTotal {
				g.activeDocs++
				g.mu.Unlock()
				return func() {
					g.mu.Lock()
					g.activeDocs--
					g.cond.Broadcast()
					g.mu.Unlock()
				}, nil
			}
		}
		g.cond.Wait()
	}
}
