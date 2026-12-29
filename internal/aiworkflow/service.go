// Package aiworkflow 通过 Eino 运行平台的业务 AI 工作流（告警研判、设备智能巡检、
// 运维报告、协议助手与规则草稿）。本包经由核心引擎读取平台数据，但不进入主消息处理流水线，
// 消息流水线也不反向依赖本包。
package aiworkflow

import (
	"context"

	"iot-platform/internal/core"
	"iot-platform/internal/plugin"
)

// Authorizer 校验 ctx 中的调用身份是否仍允许启动工作流，并返回本次运行所使用的
// 上下文（含当前最新权限与设备范围）。
type Authorizer func(ctx context.Context, tenantID, workflowID string) (context.Context, error)

// Service 基于核心引擎的存储与运行时配置执行业务 AI 工作流。
type Service struct {
	engine *core.Engine
	// Authorizer 非空时，在读取数据前及发送给模型前分别复核调用方权限。
	Authorizer Authorizer
	// Quota 非空时，按租户 AI 配额准入每次运行。
	Quota func(context.Context, string) error
	// Plugins 提供当前启用的 DiagnosisProvider 与 InspectionChecker 插件。
	Plugins *plugin.Registry
}

func (e *Service) admit(ctx context.Context, tenantID string) error {
	if e.Quota == nil {
		return nil
	}
	return e.Quota(ctx, tenantID)
}

// New 基于 engine 创建业务工作流服务。
func New(engine *core.Engine, authorizer Authorizer) *Service {
	return &Service{engine: engine, Authorizer: authorizer}
}

// authorize 在配置了 Authorizer 时执行权限校验。
func (e *Service) authorize(ctx context.Context, tenantID, workflowID string) (context.Context, error) {
	if e.Authorizer == nil {
		return ctx, nil
	}
	return e.Authorizer(ctx, tenantID, workflowID)
}
