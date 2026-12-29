package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"iot-platform/internal/ports"
)

// aiQuota 按租户每分钟运行次数配额与每日词元配额（IOT_AI_RUNS_PER_MINUTE、IOT_AI_DAILY_TOKEN_BUDGET）准入 AI 任务；
// 任一配置为 0 时关闭对应限额。次数配额通过集群限流器跨副本共享；
// 词元总量从 AI 运行记录汇总并短时缓存，因此窗口内已启动的任务可能轻微超出配额。
type aiQuota struct {
	server *Server
	mu     sync.Mutex
	usage  map[string]cachedAIUsage
	now    func() time.Time
}

type cachedAIUsage struct {
	day    string
	tokens int64
	at     time.Time
}

const aiUsageCacheTTL = 30 * time.Second

func (q *aiQuota) AdmitAIRun(ctx context.Context, tenantID string) error {
	cfg := q.server.cfg
	if cfg.AIRunsPerMinute > 0 && q.server.onboarding != nil {
		allowed := q.server.onboarding.Limiter.Allow("ai-runs\x00"+tenantID, int(cfg.AIRunsPerMinute), time.Minute)
		if !allowed {
			return ports.AIRejected(http.StatusTooManyRequests, fmt.Sprintf("本租户每分钟最多发起 %d 次 AI 任务，请稍后重试", cfg.AIRunsPerMinute))
		}
	}
	if cfg.AIDailyTokenBudget <= 0 || q.server.engine.AIRuns == nil {
		return nil
	}
	used, err := q.tokensToday(ctx, tenantID)
	if err != nil {
		// 无法获取用量记录时不做配额判定，避免因统计查询故障阻断功能。
		return nil
	}
	if used >= cfg.AIDailyTokenBudget {
		return ports.AIRejected(http.StatusTooManyRequests, fmt.Sprintf("本租户今日 AI 用量已达上限（%d 词元），明日自动恢复", cfg.AIDailyTokenBudget))
	}
	return nil
}

func (q *aiQuota) tokensToday(ctx context.Context, tenantID string) (int64, error) {
	now := q.now()
	start := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	day := start.Format(time.DateOnly)
	q.mu.Lock()
	cached, ok := q.usage[tenantID]
	q.mu.Unlock()
	if ok && cached.day == day && now.Sub(cached.at) < aiUsageCacheTTL {
		return cached.tokens, nil
	}
	rows, err := q.server.engine.AIRuns.AIRunUsage(ctx, ports.AIRunFilter{TenantID: tenantID, Start: start.UnixMilli(), End: now.UnixMilli()})
	if err != nil {
		return 0, err
	}
	var total int64
	for _, row := range rows {
		total += row.Usage.InputTokens + row.Usage.OutputTokens
	}
	q.mu.Lock()
	if q.usage == nil || len(q.usage) > 4096 {
		q.usage = map[string]cachedAIUsage{}
	}
	q.usage[tenantID] = cachedAIUsage{day: day, tokens: total, at: now}
	q.mu.Unlock()
	return total, nil
}
