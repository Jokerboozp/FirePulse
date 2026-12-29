package core

import (
	"context"
	"strings"

	"iot-platform/internal/model"
	"iot-platform/internal/parser"
)

// UnboundProduct 表示未绑定可用解析协议的产品模板；除平台标准格式外，其原始报文无法被解析。
type UnboundProduct struct {
	ID                string `json:"id"`
	Name              string `json:"name"`
	ProtocolPackageID string `json:"protocolPackageId,omitempty"`
	Reason            string `json:"reason"`
}

// UnboundProducts 列出租户下按解析阶段规则无法解析出协议的产品模板：
// 既没有可用的协议版本绑定，也没有已发布的协议包。使用标准协议的产品模板默认视为已绑定。
func (e *Engine) UnboundProducts(ctx context.Context, tenant string) ([]UnboundProduct, error) {
	products, err := e.Repo.ListProducts(ctx, tenant)
	if err != nil {
		return nil, err
	}
	out := []UnboundProduct{}
	productIDs := make([]string, 0, len(products))
	for _, p := range products {
		if !strings.HasPrefix(p.ProtocolPackageID, parser.StandardProtocolID+"@") {
			productIDs = append(productIDs, p.ID)
		}
	}
	if len(productIDs) == 0 {
		return out, nil
	}
	bindings, err := e.Repo.GetProductProtocolBindingsByIDs(ctx, tenant, productIDs)
	if err != nil {
		return nil, err
	}
	releasesByKey := map[string]model.ProtocolRelease{}
	if len(bindings) > 0 {
		releases, releaseErr := e.Repo.ListProtocolReleases(ctx, tenant, "")
		if releaseErr != nil {
			return nil, releaseErr
		}
		for _, r := range releases {
			releasesByKey[r.ProtocolID+"\x00"+r.Version] = r
		}
	}
	var packagesByID map[string]model.ProtocolPackage
	for _, p := range products {
		if strings.HasPrefix(p.ProtocolPackageID, parser.StandardProtocolID+"@") {
			continue
		}
		if binding, ok := bindings[p.ID]; ok {
			if release, found := releasesByKey[binding.ProtocolID+"\x00"+binding.Version]; found && release.Status != "REVOKED" {
				continue
			}
		}
		reason := "未绑定协议版本"
		if p.ProtocolPackageID != "" {
			if packagesByID == nil {
				packages, pkgErr := e.Repo.ListProtocolPackages(ctx, tenant)
				if pkgErr != nil {
					return nil, pkgErr
				}
				packagesByID = make(map[string]model.ProtocolPackage, len(packages))
				for _, pkg := range packages {
					packagesByID[pkg.ID] = pkg
				}
			}
			if pkg, ok := packagesByID[p.ProtocolPackageID]; ok && pkg.Status == "PUBLISHED" {
				continue
			}
			reason = "协议包不存在或未发布"
		}
		out = append(out, UnboundProduct{ID: p.ID, Name: p.Name, ProtocolPackageID: p.ProtocolPackageID, Reason: reason})
	}
	return out, nil
}
