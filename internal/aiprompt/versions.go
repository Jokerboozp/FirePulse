// Package aiprompt 维护平台业务 AI 工作流的提示词及其版本号。
// 每当提示词或其随附上下文发生变化时应更新版本号，便于运行记录与分析统计进行版本对比。
package aiprompt

const (
	AlarmAnalysisVersion    = "alarm-analysis-v4"
	AlarmFallbackVersion    = "fallback-v2"
	ChatVersion             = "chat-v1"
	HealthInspectionVersion = "health-inspection-v2"
	OpsReportVersion        = "ops-report-v1"
	RuleDraftVersion        = "rule-draft-v1"
)
