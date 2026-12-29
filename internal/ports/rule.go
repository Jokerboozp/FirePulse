package ports

import (
	"context"

	"iot-platform/internal/model"
)

// RuleStore 管理告警规则及规则持续时长条件的待触发计时记录。
type RuleStore interface {
	CreateRule(context.Context, model.AlarmRule) error
	SaveRule(context.Context, model.AlarmRule) error
	ListRules(context.Context, string) ([]model.AlarmRule, error)
	ListRulesPage(context.Context, string, RuleFilter, int, int) ([]model.AlarmRule, int, error)
	DeleteRule(context.Context, string, string) error
	SaveRulePending(context.Context, string, string, string, int64) error
	GetRulePending(context.Context, string, string, string) (int64, bool, error)
	DeleteRulePending(context.Context, string, string, string) error
	DeleteRulePendings(context.Context, string, string) error
}

type RuleFilter struct {
	Keyword string
	Enabled *bool
}
