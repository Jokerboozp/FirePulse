package memory

import (
	"context"
	"iot-platform/internal/model"
	"sort"
	"time"
)

func (r *Repository) ListManagedDeviceChildren(ctx context.Context, tenant, parent string, limit, offset int) ([]model.ManagedDevice, int, error) {
	return r.listChildren(ctx, tenant, parent, nil, limit, offset)
}

func (r *Repository) ListManagedDeviceChildrenForDevices(ctx context.Context, tenant, parent string, ids []string, limit, offset int) ([]model.ManagedDevice, int, error) {
	allowed := make(map[string]bool, len(ids))
	for _, id := range ids {
		allowed[id] = true
	}
	return r.listChildren(ctx, tenant, parent, allowed, limit, offset)
}

// listChildren 分页返回父设备的子设备；allowed 非空时按集合范围过滤。
func (r *Repository) listChildren(ctx context.Context, tenant, parent string, allowed map[string]bool, limit, offset int) ([]model.ManagedDevice, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	items := []model.ManagedDevice{}
	for _, d := range r.devices {
		if d.TenantID == tenant && d.GatewayID == parent && (allowed == nil || allowed[d.ID]) {
			items = append(items, cloneManaged(d))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return page(items, offset, max(1, min(limit, 100))), len(items), nil
}

func (r *Repository) RegisterProtocolChild(ctx context.Context, expected model.DeviceAccessProfile, parentID string, identity model.ChildIdentity) (model.ManagedDevice, bool, error) {
	if err := ctx.Err(); err != nil {
		return model.ManagedDevice{}, false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	current := r.accessProfiles[key(expected.TenantID, expected.ID)]
	parent := r.devices[key(expected.TenantID, parentID)]
	if r.products[key(expected.TenantID, parent.ProductID)].Status != "ENABLED" {
		return model.ManagedDevice{}, false, model.ErrProtocolRegistration
	}
	var productID string
	for _, v := range current.ChildProducts {
		if v.Type == identity.Type {
			productID = v.ProductID
		}
	}
	d, err := model.ProtocolChildDevice(expected, current, parent, r.products[key(expected.TenantID, productID)], identity, time.Now().UnixMilli())
	if err != nil {
		return d, false, err
	}
	binding, ok := r.protocolBindings[key(d.TenantID, d.ProductID)]
	release := r.protocolReleases[key(d.TenantID, binding.ProtocolID, binding.Version)]
	if !ok || release.Status != "PUBLISHED" {
		return d, false, model.ErrProtocolRegistration
	}
	for _, old := range r.devices {
		if old.AccessKey == d.AccessKey && (old.TenantID != d.TenantID || old.ID != d.ID) {
			return d, false, model.ErrProtocolRegistration
		}
	}
	created := true
	if old, ok := r.devices[key(d.TenantID, d.ID)]; ok {
		if err = model.ExistingProtocolChild(old, d); err != nil {
			return d, false, err
		}
		if identity.Name != "" && old.Name != identity.Name {
			old.Name = identity.Name
			old.UpdatedAt = d.UpdatedAt
			r.devices[key(old.TenantID, old.ID)] = cloneManaged(old)
		}
		d = old
		created = false
	} else {
		r.devices[key(d.TenantID, d.ID)] = cloneManaged(d)
	}
	if parent.DeviceRole != "GATEWAY" {
		parent.DeviceRole = "GATEWAY"
		r.devices[key(parent.TenantID, parent.ID)] = cloneManaged(parent)
	}
	return cloneManaged(d), created, nil
}
