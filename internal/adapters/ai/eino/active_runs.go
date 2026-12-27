package einoruntime

import (
	"context"
	"sort"
	"sync"

	"iot-platform/internal/ports"
)

// localRunRegistry tracks cancel functions of runs executing inside this API
// process so StopWorkflowRun or a PG NOTIFY cancels the exact run immediately.
type localRunRegistry struct {
	mu   sync.RWMutex
	runs map[string]localRunEntry
}

type localRunEntry struct {
	meta   ports.AIWorkflowRun
	cancel context.CancelCauseFunc
}

func newLocalRunRegistry() *localRunRegistry {
	return &localRunRegistry{runs: map[string]localRunEntry{}}
}

func (l *localRunRegistry) add(meta ports.AIWorkflowRun, cancel context.CancelCauseFunc) {
	l.mu.Lock()
	l.runs[meta.RunID] = localRunEntry{meta: meta, cancel: cancel}
	l.mu.Unlock()
}

func (l *localRunRegistry) remove(runID string) {
	l.mu.Lock()
	delete(l.runs, runID)
	l.mu.Unlock()
}

func (l *localRunRegistry) cancelRun(tenantID, runID string) bool {
	l.mu.RLock()
	entry, ok := l.runs[runID]
	l.mu.RUnlock()
	if !ok {
		return false
	}
	if tenantID != "" && entry.meta.TenantID != tenantID {
		return false
	}
	entry.cancel(ports.ErrAIWorkflowStopped)
	return true
}

func (l *localRunRegistry) list(tenantID string) []ports.AIWorkflowRun {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]ports.AIWorkflowRun, 0, len(l.runs))
	for _, entry := range l.runs {
		if entry.meta.TenantID == tenantID {
			out = append(out, entry.meta)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt < out[j].StartedAt })
	return out
}
