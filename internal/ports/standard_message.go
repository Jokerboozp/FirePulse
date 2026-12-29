package ports

import (
	"context"
	"time"

	"iot-platform/internal/model"
)

// StandardMessageStore 管理解析后的标准消息、处理认领记录及属性历史数据。
type StandardMessageStore interface {
	InspectionSamples(ctx context.Context, tenant string, ids []string, now int64, telemetry, communication bool) (map[string]model.InspectionSamples, error)
	ListDeviceMessages(context.Context, string, string, model.MessageType, int, int) ([]model.StandardMessage, int, error)
	ListRecentDeviceMessages(context.Context, string, []string, int) (map[string][]model.StandardMessage, error)
	SaveStandardMessage(context.Context, model.StandardMessage) error
	SaveStandardMessageIfAbsent(context.Context, model.StandardMessage) (bool, error)
	// ClaimStandardMessage 在消息不存在时先落库，并以 lease 租期将其认领给 owner。
	// 若已有其他活跃持有者则返回 Busy；若消息已处理则返回 ShouldProcess=false。
	ClaimStandardMessage(ctx context.Context, msg model.StandardMessage, owner string, lease time.Duration) (model.StandardClaim, error)
	// MarkStandardMessageProcessed 仅允许最新认领令牌标记处理完成；已被接管的认领返回 model.ErrStaleClaim。
	MarkStandardMessageProcessed(ctx context.Context, tenant, messageID string, token int64) error
	GetStandardMessageByRaw(context.Context, string, string) (model.StandardMessage, error)
	GetStandardMessagesByRawIDs(context.Context, string, []string) (map[string]model.StandardMessage, error)
	GetLatestMessage(context.Context, string, string) (model.StandardMessage, error)
	PropertyHistory(context.Context, string, string, string, int64, int64, int) ([]map[string]any, error)
	PropertyHistoryPage(context.Context, string, string, string, int64, int64, int, int) ([]map[string]any, int, error)
	// CompleteStandardMessage 在 state 非 nil 时按与 UpsertDeviceStateIf 一致的版本校验写入状态，
	// 并在同一语句中凭认领令牌将消息标记为已处理；仅当状态写入成功时才会标记完成。
	// 返回 false 表示状态版本已变更且未做任何写入；状态写入后若认领过期或丢失则返回 model.ErrStaleClaim 或 model.ErrNotFound。
	CompleteStandardMessage(ctx context.Context, state *model.DeviceState, tenant, messageID string, token int64) (bool, error)
}
