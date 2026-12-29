package ports

import (
	"context"
	"iot-platform/internal/model"
)

type OnboardingStore interface {
	GetOnboardingRecord(context.Context, string, string) (model.OnboardingRecord, error)
	// expectedRevision 为 0 时创建记录；正数时按 CAS（比较并交换）语义更新。
	SaveOnboardingRecord(context.Context, model.OnboardingRecord, int64) (model.OnboardingRecord, error)
	// 空 owner/kind 筛选仅面向受信任的内部调用方；Tenant 为必填。
	ListOnboardingRecords(context.Context, string, string, string, int, int) ([]model.OnboardingRecord, int, error)
	// ListPendingOnboardingRecords 为跨租户内部 Worker 队列；调用方执行前须重新校验每条记录持久化的 owner 权限。
	ListPendingOnboardingRecords(context.Context, string, int) ([]model.OnboardingRecord, error)
}
