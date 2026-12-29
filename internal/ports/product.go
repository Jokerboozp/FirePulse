package ports

import (
	"context"

	"iot-platform/internal/model"
)

// ProductStore 管理设备模板（产品）及其原子接入包。
type ProductStore interface {
	// 将原子接入能力保留在仓储契约中，确保遥测/缓存装饰器将其透传至持久化存储而非屏蔽该能力。
	SaveOnboarding(context.Context, model.OnboardingBundle) error
	SaveProduct(context.Context, model.Product) error
	GetProduct(context.Context, string, string) (model.Product, error)
	GetProductsByIDs(context.Context, string, []string) (map[string]model.Product, error)
	// DirectProductReleases 排除拥有独立预准备记录的产品模板。
	DirectProductReleases(context.Context, string, []string) (map[string]model.ProtocolRelease, error)
	// ListListenerProducts 仅供后台 Socket 监听器协调器调用。
	ListListenerProducts(context.Context) ([]model.Product, error)
	ListProducts(context.Context, string) ([]model.Product, error)
	// ListProductsPage(ctx, tenant, query, limit, offset)：query 按 ID 或名称做大小写不敏感匹配。
	ListProductsPage(context.Context, string, string, int, int) ([]model.Product, int, error)
}
