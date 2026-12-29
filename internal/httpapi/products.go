package httpapi

import (
	"context"
	"iot-platform/internal/devicescope"
	"iot-platform/internal/logkey"
	"net/http"
	"strings"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"iot-platform/internal/ports"
)

func (s *Server) products(w http.ResponseWriter, r *http.Request) {
	pagination := parseListPagination(r)
	items, total, err := s.engine.Repo.ListProductsPage(r.Context(), claims(r).TenantID, r.URL.Query().Get("q"), pagination.PageSize, pagination.Offset)
	if err != nil {
		s.fail(w, r, err, "")
		return
	}
	if err = s.onboarding.PopulateReadiness(r.Context(), claims(r).TenantID, items); err != nil {
		s.fail(w, r, err, "读取模板准备状态失败")
		return
	}
	writeList(w, 200, items, total, pagination, nil)
}

// productBindingCheck 列出未绑定可用协议的设备模板；除非使用平台标准格式，
// 否则其原始报文将无法解析。
func (s *Server) productBindingCheck(w http.ResponseWriter, r *http.Request) {
	items, err := s.engine.UnboundProducts(r.Context(), claims(r).TenantID)
	if err != nil {
		s.fail(w, r, err, "检查设备模板协议绑定失败")
		return
	}
	write(w, 200, map[string]any{"items": items})
}

func (s *Server) saveProduct(w http.ResponseWriter, r *http.Request) {
	var v model.Product
	if decode(w, r, &v) != nil {
		return
	}
	c := claims(r)
	v.TenantID = c.TenantID
	if id := r.PathValue("id"); id != "" {
		v.ID = id
	}
	saved, err := s.onboarding.PrepareProduct(r.Context(), v, s.productProtocol)
	if err != nil {
		s.fail(w, r, err, "保存设备模板失败")
		return
	}
	if r.Method == "POST" && !saved.Created || r.Method == "PUT" && saved.Created {
		problem(w, 409, "产品已存在或已被删除，请刷新后重试")
		return
	}
	if strings.EqualFold(saved.Product.Status, "DISABLED") && devicescope.Limited(r.Context()) {
		scopeDenied(w, r, "停用设备模板需要全部设备范围")
		return
	}
	if saved.Previous != nil && saved.Previous.ProtocolPackageID != v.ProtocolPackageID && !requestAllows(r, "POST", "/api/v2/products/:id/protocol-binding") {
		problem(w, 403, "没有切换协议的权限")
		return
	}
	if saved.Protocol.Protocol != "" {
		if _, err = s.switchProduct(r, saved.Protocol.Protocol, saved.Protocol.Version, saved.Product.ID, &saved, nil); err != nil {
			s.fail(w, r, err, "保存产品及协议失败")
			return
		}
	} else if err = s.engine.Repo.SaveProduct(r.Context(), saved.Product); err != nil {
		s.fail(w, r, err, "保存产品失败")
		return
	}
	v = saved.Product
	if strings.EqualFold(v.Status, "DISABLED") {
		if _, disErr := s.disableProductDevices(r.Context(), c.TenantID, v.ID, time.Now().UnixMilli()); disErr != nil {
			s.fail(w, r, disErr, "模板已停用，关联设备未全部停用，请重试")
			return
		}
	}
	if saved.TimingChanged {
		s.applyTemplateTiming(c.TenantID, v.ID)
	}
	s.audit(r, "product.save", "product", v.ID, map[string]any{"status": v.Status, "reportIntervalSec": v.ReportIntervalSec, "offlineToleranceSec": v.OfflineToleranceSec})
	write(w, 201, v)
}

// disableProductDevices 停用已停用模板下的全部设备，
// 并立即将其（若是网关则连同子设备）标记为离线。
func (s *Server) disableProductDevices(ctx context.Context, tenantID, productID string, now int64) (int, error) {
	if s.engine == nil || s.engine.Repo == nil || tenantID == "" || productID == "" {
		return 0, nil
	}
	filter := ports.DeviceFilter{
		TenantID:         tenantID,
		RestrictProducts: true,
		ProductIDs:       []string{productID},
	}
	// 在修改 updated_at 前先收集全部设备，避免按 ORDER BY updated_at DESC
	// 分页时出现漏行或重复行。
	var all []model.ManagedDevice
	for offset := 0; ; {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		devices, total, err := s.engine.Repo.ListManagedDevicesFiltered(ctx, filter, 100, offset)
		if err != nil {
			return 0, err
		}
		all = append(all, devices...)
		offset += len(devices)
		if len(devices) == 0 || offset >= total {
			break
		}
	}
	disabled := 0
	for _, dev := range all {
		if err := ctx.Err(); err != nil {
			return disabled, err
		}
		if !strings.EqualFold(dev.Status, "DISABLED") {
			dev.Status = "DISABLED"
			dev.UpdatedAt = now
			if err := s.engine.Repo.SaveManagedDevice(ctx, dev); err != nil {
				return disabled, err
			}
			disabled++
		}
		if stateErr := s.engine.MarkGatewayAndChildrenDisabled(ctx, dev); stateErr != nil {
			return disabled, stateErr
		}
	}
	return disabled, nil
}

// applyTemplateTiming 在后台将该模板下已有设备状态切换到新的上报周期配置；
// 规模较大的模板不得阻塞当前请求。
func (s *Server) applyTemplateTiming(tenant, productID string) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		if changed, err := s.engine.ApplyDeviceTiming(ctx, tenant, productID, ""); err != nil && s.log != nil {
			s.log.Error("apply template reporting timing failed", logkey.Tenant, tenant, "product", productID, "updated", changed, "error", err)
		}
	}()
}

const maxBatchProductOps = 100

// batchProductOperations 在调用方租户内批量执行设备模板的启用/停用/删除，
// 并按操作类型分别校验权限。
func (s *Server) batchProductOperations(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Action     string   `json:"action"`
		ProductIDs []string `json:"productIds"`
	}
	if decode(w, r, &in) != nil {
		return
	}
	action := strings.ToLower(strings.TrimSpace(in.Action))
	switch action {
	case "enable", "disable", "delete":
	default:
		problem(w, http.StatusUnprocessableEntity, "批量操作仅支持 enable、disable 或 delete")
		return
	}
	if action == "delete" {
		if !requestAllows(r, "DELETE", "/api/v1/products/:id") {
			problem(w, http.StatusForbidden, "无权批量删除设备模板")
			return
		}
	} else if !requestAllows(r, "PUT", "/api/v1/products/:id") {
		problem(w, http.StatusForbidden, "无权批量编辑设备模板")
		return
	}
	if action == "disable" && devicescope.Limited(r.Context()) {
		scopeDenied(w, r, "停用设备模板需要全部设备范围")
		return
	}
	ids := dedupTrimmedIDs(in.ProductIDs)
	if len(ids) == 0 {
		problem(w, http.StatusUnprocessableEntity, "请至少选择一个设备模板")
		return
	}
	if len(ids) > maxBatchProductOps {
		problem(w, http.StatusUnprocessableEntity, "单次批量操作最多支持 100 个设备模板")
		return
	}
	type batchProductError struct {
		ProductID string `json:"productId"`
		Error     string `json:"error"`
	}
	tenantID := claims(r).TenantID
	now := time.Now().UnixMilli()
	var preloaded map[string]model.Product
	if action != "delete" {
		loaded, err := s.engine.Repo.GetProductsByIDs(r.Context(), tenantID, ids)
		if err != nil {
			s.fail(w, r, err, "读取设备模板失败")
			return
		}
		preloaded = loaded
	}
	succeeded := 0
	disabledDevices := 0
	errs := make([]batchProductError, 0)
	for _, prodID := range ids {
		var opErr error
		switch action {
		case "enable", "disable":
			prod, ok := preloaded[prodID]
			if !ok {
				opErr = model.ErrNotFound
				break
			}
			if action == "enable" {
				prod.Status = "ENABLED"
			} else {
				prod.Status = "DISABLED"
			}
			prod.UpdatedAt = now
			opErr = s.engine.Repo.SaveProduct(r.Context(), prod)
			if opErr == nil && action == "disable" {
				if cnt, disErr := s.disableProductDevices(r.Context(), tenantID, prodID, now); disErr != nil {
					opErr = disErr
				} else {
					disabledDevices += cnt
				}
			}
		case "delete":
			opErr = s.engine.Repo.DeleteResource(r.Context(), tenantID, "product", prodID)
		}
		if opErr != nil {
			errs = append(errs, batchProductError{ProductID: prodID, Error: opErr.Error()})
			continue
		}
		succeeded++
	}
	s.audit(r, "product.batch."+action, "product", "batch", map[string]any{
		"action":          action,
		"total":           len(ids),
		"succeeded":       succeeded,
		"failed":          len(errs),
		"disabledDevices": disabledDevices,
	})
	write(w, http.StatusOK, map[string]any{
		"succeeded":       succeeded,
		"failed":          len(errs),
		"disabledDevices": disabledDevices,
		"errors":          errs,
	})
}

// 产品可在创建任何设备或接入实例之前先行建立。
// 仅解析不可变的已发布版本，已上传的草稿不可用于绑定。
func (s *Server) productProtocol(ctx context.Context, tenant, id string) (model.ProtocolPackage, error) {
	if id == parser.StandardProtocolID+"@1.0.0" {
		if err := s.onboarding.EnsureStandardRelease(ctx, tenant); err != nil {
			return model.ProtocolPackage{}, err
		}
	}
	key, version, ok := strings.Cut(id, "@")
	if !ok {
		return model.ProtocolPackage{}, model.ErrNotFound
	}
	release, err := s.engine.Repo.GetProtocolRelease(ctx, tenant, key, version)
	if err != nil {
		return model.ProtocolPackage{}, err
	}
	if release.Status != "PUBLISHED" || !(release.ParserType == parser.GoProtocolParserName || release.ParserType == parser.StandardParserName && id == parser.StandardProtocolID+"@1.0.0") {
		return model.ProtocolPackage{}, model.ErrNotFound
	}
	return legacyProtocolShim(release), nil
}
