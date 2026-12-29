package ports

import (
	"context"

	"iot-platform/internal/model"
)

// AIStore 保存 AI 研判结果、巡检与研判任务以及工具调用日志。
type AIStore interface {
	SaveAIAnalysis(context.Context, model.AIAnalysis) error
	GetAIAnalysis(ctx context.Context, tenantID, alarmID, knowledgeScope string) (model.AIAnalysis, error)
	// CreateHealthInspectionJob 在租户已有运行中的巡检任务时返回 false；同一租户在所有副本中至多运行一个巡检任务。
	CreateHealthInspectionJob(context.Context, model.HealthInspectionJob) (bool, error)
	// UpdateRunningHealthInspectionJob 仅在持久化记录仍处于运行中时更新任务，防止已标记中断的任务被重新激活。
	UpdateRunningHealthInspectionJob(context.Context, model.HealthInspectionJob) (bool, error)
	// TransitionHealthInspectionJob 认领或中断指定版本的任务；认领成功时返回其已保存的设备快照。
	TransitionHealthInspectionJob(context.Context, model.HealthInspectionJob, string, int64) (*model.DeviceHealthReport, bool, error)
	SaveInspectionCheckpoint(context.Context, string, string, int, model.DeviceHealthReport) (bool, error)
	// 摘要接口不加载设备明细行；分页读取基于不可变的报告 ID。
	LatestHealthInspectionSummary(context.Context, string, string) (model.HealthInspectionJob, error)
	InspectionHistory(ctx context.Context, tenant string, limit, offset int) ([]model.DeviceHealthReport, error)
	// limit 为 0 时仅读取任务元数据（含报告摘要）。
	HealthInspectionPage(ctx context.Context, tenant, id string, limit, offset int) (model.HealthInspectionJob, error)
	DeleteHealthInspectionReport(ctx context.Context, tenant, jobID string) error
	// CreateAlarmAnalysisJob 在同一告警及同一知识库作用域已有运行中任务时返回 false；
	// 已结束的同作用域任务会被替换，仅保留最新结果。
	CreateAlarmAnalysisJob(context.Context, model.AlarmAnalysisJob) (bool, error)
	// UpdateRunningAlarmAnalysisJob 仅在任务仍处于运行中时更新。
	UpdateRunningAlarmAnalysisJob(context.Context, model.AlarmAnalysisJob) (bool, error)
	LatestAlarmAnalysisJob(ctx context.Context, tenantID, alarmID, knowledgeScope string) (model.AlarmAnalysisJob, error)
	SaveAIToolCall(context.Context, model.AIToolCallLog) error
}
