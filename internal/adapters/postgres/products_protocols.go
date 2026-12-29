package postgres

import (
	"context"
	"encoding/json"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) SaveProduct(ctx context.Context, v model.Product) error {
	b, _ := json.Marshal(v)
	return r.db.WithContext(ctx).Exec(saveProductSQL, v.TenantID, v.ID, v.Status, v.ProtocolPackageID, b).Error
}

func (r *Repository) GetProduct(ctx context.Context, tenant, id string) (model.Product, error) {
	return queryJSONOne[model.Product](ctx, r.db, `SELECT body FROM iot_product WHERE tenant_id=$1 AND id=$2`, tenant, id)
}

func (r *Repository) ListProducts(ctx context.Context, tenant string) ([]model.Product, error) {
	return queryJSON[model.Product](ctx, r.db, 0, `SELECT body FROM iot_product WHERE tenant_id=$1 ORDER BY updated_at DESC,id`, tenant)
}

func (r *Repository) ListProductsPage(ctx context.Context, tenant, query string, limit, offset int) ([]model.Product, int, error) {
	limit, offset = normalizePage(limit, offset)
	pattern := ""
	if q := strings.TrimSpace(query); q != "" {
		pattern = "%" + strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(q) + "%"
	}
	const match = `tenant_id=$1 AND ($2='' OR id ILIKE $2 ESCAPE '\' OR COALESCE(body->>'name','') ILIKE $2 ESCAPE '\')`
	var total int
	if err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM iot_product WHERE `+match, tenant, pattern).Row().Scan(&total); err != nil {
		return nil, 0, err
	}
	items, err := queryJSON[model.Product](ctx, r.db, limit, `SELECT body FROM iot_product WHERE `+match+` ORDER BY updated_at DESC,id DESC LIMIT $3 OFFSET $4`, tenant, pattern, limit, offset)
	return items, total, err
}

func (r *Repository) SaveProtocolPackage(ctx context.Context, v model.ProtocolPackage) error {
	b, _ := json.Marshal(v)
	return r.db.WithContext(ctx).Exec(saveProtocolPackageSQL, v.TenantID, v.ID, v.Status, v.ParserType, b).Error
}

func (r *Repository) GetProtocolPackage(ctx context.Context, tenant, id string) (model.ProtocolPackage, error) {
	return queryJSONOne[model.ProtocolPackage](ctx, r.db, `SELECT body FROM protocol_package WHERE tenant_id=$1 AND id=$2`, tenant, id)
}

func (r *Repository) ListProtocolPackages(ctx context.Context, tenant string) ([]model.ProtocolPackage, error) {
	return queryJSON[model.ProtocolPackage](ctx, r.db, 0, `SELECT body FROM protocol_package WHERE tenant_id=$1 ORDER BY updated_at DESC,id`, tenant)
}

func (r *Repository) SaveProtocolDefinition(ctx context.Context, v model.ProtocolDefinition) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO protocol_definition(tenant_id,id,body) VALUES($1,$2,$3) ON CONFLICT(tenant_id,id) DO UPDATE SET body=excluded.body,updated_at=now()`, v.TenantID, v.ID, b).Error
}

func (r *Repository) GetProtocolDefinition(ctx context.Context, tenant, id string) (model.ProtocolDefinition, error) {
	return queryJSONOne[model.ProtocolDefinition](ctx, r.db, `SELECT body FROM protocol_definition WHERE tenant_id=$1 AND id=$2`, tenant, id)
}

func (r *Repository) ListProtocolDefinitions(ctx context.Context, tenant string) ([]model.ProtocolDefinition, error) {
	return queryJSON[model.ProtocolDefinition](ctx, r.db, 0, `SELECT body FROM protocol_definition WHERE ($1='' OR tenant_id=$1) ORDER BY updated_at DESC,id`, tenant)
}

func (r *Repository) CreateProtocolRelease(ctx context.Context, v model.ProtocolRelease) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Create(&protocolReleaseRow{
		TenantID: v.TenantID, ProtocolID: v.ProtocolID, Version: v.Version,
		Status: v.Status, ParserType: v.ParserType, Body: b,
	}).Error
}

func (r *Repository) GetProtocolRelease(ctx context.Context, tenant, protocolID, version string) (model.ProtocolRelease, error) {
	return queryJSONOne[model.ProtocolRelease](ctx, r.db, `SELECT body FROM protocol_release WHERE tenant_id=$1 AND protocol_id=$2 AND version=$3`, tenant, protocolID, version)
}

func (r *Repository) ListProtocolReleases(ctx context.Context, tenant, protocolID string) ([]model.ProtocolRelease, error) {
	return queryJSON[model.ProtocolRelease](ctx, r.db, 0, `SELECT body FROM protocol_release WHERE ($1='' OR tenant_id=$1) AND ($2='' OR protocol_id=$2) ORDER BY created_at DESC,protocol_id,version`, tenant, protocolID)
}

func (r *Repository) UpdateProtocolReleaseStatus(ctx context.Context, tenant, protocolID, version, status string, publishedAt int64) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row protocolReleaseRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("body").
			Where("tenant_id = ? AND protocol_id = ? AND version = ?", tenant, protocolID, version).
			First(&row).Error
		if isNoRows(err) {
			return model.ErrNotFound
		}
		if err != nil {
			return err
		}
		var v model.ProtocolRelease
		if err := json.Unmarshal(row.Body, &v); err != nil {
			return err
		}
		v.Status = status
		v.PublishedAt = publishedAt
		b, _ := json.Marshal(v)
		return tx.Model(&protocolReleaseRow{}).
			Where("tenant_id = ? AND protocol_id = ? AND version = ?", tenant, protocolID, version).
			Updates(map[string]any{"status": status, "body": json.RawMessage(b)}).Error
	})
}

func (r *Repository) SaveProductProtocolBinding(ctx context.Context, v model.ProductProtocolBinding) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Exec(saveBindingSQL, v.TenantID, v.ProductID, v.ProtocolID, v.Version, b).Error
}

func (r *Repository) GetProductProtocolBinding(ctx context.Context, tenant, productID string) (model.ProductProtocolBinding, error) {
	return queryJSONOne[model.ProductProtocolBinding](ctx, r.db, `SELECT body FROM product_protocol_binding WHERE tenant_id=$1 AND product_id=$2`, tenant, productID)
}

func (r *Repository) SaveDeviceAccessProfile(ctx context.Context, v model.DeviceAccessProfile, options ...model.AccessProfileSaveOptions) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(options) > 0 && options[0].GuardTemplate {
		return r.saveGuardedAccessProfile(ctx, v, b)
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO device_access_profile(tenant_id,id,device_id,product_id,enabled,body) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(tenant_id,id) DO UPDATE SET device_id=excluded.device_id,product_id=excluded.product_id,enabled=excluded.enabled,body=excluded.body,updated_at=now()`, v.TenantID, v.ID, v.DeviceID, v.ProductID, v.Enabled, b).Error
}

func (r *Repository) GetDeviceAccessProfile(ctx context.Context, tenant, id string) (model.DeviceAccessProfile, error) {
	return queryJSONOne[model.DeviceAccessProfile](ctx, r.db, `SELECT body FROM device_access_profile WHERE tenant_id=$1 AND id=$2`, tenant, id)
}

func (r *Repository) ListDeviceAccessProfiles(ctx context.Context, tenant string) ([]model.DeviceAccessProfile, error) {
	return queryJSON[model.DeviceAccessProfile](ctx, r.db, 0, `SELECT body FROM device_access_profile WHERE ($1='' OR tenant_id=$1) ORDER BY updated_at DESC,id`, tenant)
}

func (r *Repository) ListListenerProducts(ctx context.Context) ([]model.Product, error) {
	return queryJSON[model.Product](ctx, r.db, 0, `SELECT body FROM iot_product WHERE status='ENABLED' AND body->'listener'->>'enabled'='true' ORDER BY tenant_id,id`)
}

func (r *Repository) DirectProductReleases(ctx context.Context, tenant string, ids []string) (map[string]model.ProtocolRelease, error) {
	if len(ids) == 0 {
		return map[string]model.ProtocolRelease{}, nil
	}
	return queryJSONMap[model.ProtocolRelease](ctx, r.db, len(ids), `SELECT b.product_id, r.body-'config'-'samples'
 FROM product_protocol_binding b JOIN protocol_release r USING(tenant_id,protocol_id,version)
 WHERE b.tenant_id=$1 AND b.product_id=ANY($2::text[])
 AND NOT EXISTS (SELECT 1 FROM onboarding_record o WHERE o.tenant_id=b.tenant_id AND o.id='template:'||b.product_id)`, tenant, pgTextArray(ids))
}
