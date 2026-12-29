package ports

import (
	"context"

	"iot-platform/internal/model"
)

// RawIndexStore 管理已归档原始报文的索引与去重预留记录；原始载荷存于 RawMessageStore。
type RawIndexStore interface {
	// ReserveRawMessage 返回规范化的预留消息，以及本次调用是否新建了该预留。
	ReserveRawMessage(context.Context, model.RawMessage) (model.RawMessage, bool, error)
	SaveRawIndex(context.Context, model.RawArchiveIndex) (bool, error)
	// MarkRawParseResult(ctx, tenant, messageID, receivedAt, attemptedAt, error) 与
	// MarkRawPublished(ctx, tenant, messageID, receivedAt, publishedAt, error)
	// 接收消息的 receivedAt 以精准定位其所属月度分区；传 0 表示未知。
	MarkRawParseResult(context.Context, string, string, int64, int64, string) error
	MarkRawPublished(context.Context, string, string, int64, int64, string) error
	// ListPendingRawIndexes 返回仍在等待入队的已归档报文，按失败次数指数退避、最近失败优先；
	// 已达 model.MaxRawPublishAttempts 次的报文将被排除。
	ListPendingRawIndexes(context.Context, int) ([]model.RawArchiveIndex, error)
	// CountStalledRawIndexes 统计已达到 model.MaxRawPublishAttempts 且需人工介入的停滞报文数。
	CountStalledRawIndexes(context.Context) (int, error)
	GetRawIndex(context.Context, string, string) (model.RawArchiveIndex, error)
	// GetRawIndexAt 为已知 receivedAt（Unix 毫秒）时的 GetRawIndex 优化版本，仅读取单个月度分区；
	// 即使 receivedAt 有误或为 0 仍可兜底查找到消息。
	GetRawIndexAt(ctx context.Context, tenant, messageID string, receivedAt int64) (model.RawArchiveIndex, error)
	ListRawIndexes(context.Context, RawFilter) ([]model.RawArchiveIndex, error)
	CountRawIndexes(context.Context, RawFilter) (int, error)
}
