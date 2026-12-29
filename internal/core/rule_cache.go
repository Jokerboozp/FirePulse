package core

import (
	"context"
	"iot-platform/internal/model"
	"time"
)

// 其他副本在 TTL 内刷新；本地写入立即失效缓存。
const ruleCacheTTL = 2 * time.Second

type ruleCache = lookupCache[[]model.AlarmRule]

// 返回的切片为共享缓存，调用方必须只读访问。
func (e *Engine) tenantRules(ctx context.Context, tenantID string) ([]model.AlarmRule, error) {
	return e.rules.get(ctx, tenantID, "", ruleCacheTTL, false, func(ctx context.Context) ([]model.AlarmRule, error) {
		return e.Repo.ListRules(ctx, tenantID)
	})
}

func (e *Engine) RulesChanged(tenantID string) { e.rules.invalidate(tenantID) }

// RuleByID 通过规则缓存查找租户下的指定规则。
func (e *Engine) RuleByID(ctx context.Context, tenantID, ruleID string) (model.AlarmRule, bool) {
	rules, err := e.tenantRules(ctx, tenantID)
	if err != nil {
		return model.AlarmRule{}, false
	}
	for _, rule := range rules {
		if rule.ID == ruleID {
			return rule, true
		}
	}
	return model.AlarmRule{}, false
}
