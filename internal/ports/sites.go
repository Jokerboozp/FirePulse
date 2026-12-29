package ports

import (
	"context"

	"iot-platform/internal/model"
)

// SiteStore 采用乐观并发控制持久化租户下的单位、建筑、楼层与点位数据。
type SiteStore interface {
	LoadSiteState(context.Context, string) (model.SiteState, error)
	// SaveSiteState 在租户当前仍处于 base.Revision 时保存 next，仅写入相对 base 发生变化的记录；
	// base 必须为该版本对应的已存储状态。
	SaveSiteState(ctx context.Context, tenant string, base, next model.SiteState) (bool, error)
	SiteRevision(context.Context, string) (int64, error)
}
