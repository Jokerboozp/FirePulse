package core

import (
	"context"
	"time"

	"iot-platform/internal/model"
)

// protocolCacheTTL 限制其他副本继续使用产品旧协议绑定或旧版本状态的时长；
// 本进程内的变更会通过 ProtocolsChanged 立即生效。
const protocolCacheTTL = 2 * time.Second

type protocolCache struct {
	bindings lookupCache[model.ProductProtocolBinding]
	releases lookupCache[model.ProtocolRelease]
	products lookupCache[model.Product]
	packages lookupCache[model.ProtocolPackage]
}

// 缺失的绑定、产品与协议包会短暂缓存，其他仓储错误则重试；协议版本仅缓存查询成功的结果。
func (e *Engine) productBinding(ctx context.Context, tenantID, productID string) (model.ProductProtocolBinding, error) {
	return e.protocols.bindings.get(ctx, tenantID, productID, protocolCacheTTL, true, func(ctx context.Context) (model.ProductProtocolBinding, error) {
		return e.Repo.GetProductProtocolBinding(ctx, tenantID, productID)
	})
}

func (e *Engine) protocolRelease(ctx context.Context, tenantID, protocolID, version string) (model.ProtocolRelease, error) {
	return e.protocols.releases.get(ctx, tenantID, protocolID+"@"+version, protocolCacheTTL, false, func(ctx context.Context) (model.ProtocolRelease, error) {
		return e.Repo.GetProtocolRelease(ctx, tenantID, protocolID, version)
	})
}

func (e *Engine) cachedProduct(ctx context.Context, tenantID, productID string) (model.Product, error) {
	return e.protocols.products.get(ctx, tenantID, productID, protocolCacheTTL, true, func(ctx context.Context) (model.Product, error) {
		return e.Repo.GetProduct(ctx, tenantID, productID)
	})
}

func (e *Engine) cachedProtocolPackage(ctx context.Context, tenantID, packageID string) (model.ProtocolPackage, error) {
	return e.protocols.packages.get(ctx, tenantID, packageID, protocolCacheTTL, true, func(ctx context.Context) (model.ProtocolPackage, error) {
		return e.Repo.GetProtocolPackage(ctx, tenantID, packageID)
	})
}

// ProtocolsChanged 必须在租户的产品协议绑定或协议版本发生切换、发布、吊销或删除后调用。
func (e *Engine) ProtocolsChanged(tenantID string) {
	e.managed.invalidate(tenantID)
	e.protocols.bindings.invalidate(tenantID)
	e.protocols.releases.invalidate(tenantID)
	e.protocols.products.invalidate(tenantID)
	e.protocols.packages.invalidate(tenantID)
}
