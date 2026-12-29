package postgres

import (
	"context"
	"strings"

	"gorm.io/gorm"

	"iot-platform/internal/cameras"
)

// CameraStore 基于 PostgreSQL 与 GORM 模型实现 cameras.Store。
func (r *Repository) CameraStore() cameras.Store { return cameraStore{r} }

type cameraStore struct{ r *Repository }

const (
	gbDeviceColumns = `id, tenant_id, gb_device_id, name, vendor, transport, password_enc,
		remote_ip, remote_port, status, last_heartbeat_at, site_id, building_id,
		enabled, created_at, updated_at`
	cameraColumns = `id, tenant_id, name, code, access_type, gb_device_id, gb_channel_id,
		stream_url_enc, sub_stream_url_enc, vendor, site_id, building_id, floor_id,
		x, y, status, last_checked_at, last_error, enabled, created_at, updated_at`
)

func isPGUniqueViolation(err error) bool {
	return pgErrorCode(err) == "23505"
}

func rowToGBDevice(r gbDeviceRow) cameras.GBDevice {
	return cameras.GBDevice{
		ID: r.ID, TenantID: r.TenantID, GBDeviceID: r.GBDeviceID, Name: r.Name,
		Vendor: r.Vendor, Transport: r.Transport, PasswordEnc: r.PasswordEnc,
		RemoteIP: r.RemoteIP, RemotePort: r.RemotePort, Status: r.Status,
		LastHeartbeatAt: r.LastHeartbeatAt, SiteID: r.SiteID, BuildingID: r.BuildingID,
		Enabled: r.Enabled, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
}

func rowToCamera(r cameraRow) cameras.Camera {
	return cameras.Camera{
		ID: r.ID, TenantID: r.TenantID, Name: r.Name, Code: r.Code, AccessType: r.AccessType,
		GBDeviceID: r.GBDeviceID, GBChannelID: r.GBChannelID,
		StreamURLEnc: r.StreamURLEnc, SubStreamURLEnc: r.SubStreamURLEnc, Vendor: r.Vendor,
		SiteID: r.SiteID, BuildingID: r.BuildingID, FloorID: r.FloorID, X: r.X, Y: r.Y,
		Status: r.Status, LastCheckedAt: r.LastCheckedAt, LastError: r.LastError,
		Enabled: r.Enabled, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
}

func rowToCameraBinding(r cameraBindingRow) cameras.CameraBinding {
	return cameras.CameraBinding{
		ID: r.ID, TenantID: r.TenantID, CameraID: r.CameraID,
		TargetType: r.TargetType, TargetID: r.TargetID,
		Priority: r.Priority, AutoPopup: r.AutoPopup, CreatedAt: r.CreatedAt,
	}
}

func (s cameraStore) ListGBDevices(ctx context.Context, tenantID string) ([]cameras.GBDevice, error) {
	var rows []gbDeviceRow
	if err := s.r.db.WithContext(ctx).
		Where("tenant_id = ?", tenantID).
		Order("updated_at DESC, id ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]cameras.GBDevice, len(rows))
	for i, r := range rows {
		out[i] = rowToGBDevice(r)
	}
	return out, nil
}

func (s cameraStore) GetGBDevice(ctx context.Context, tenantID, id string) (cameras.GBDevice, error) {
	var row gbDeviceRow
	err := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenantID, id).First(&row).Error
	if isNoRows(err) {
		return cameras.GBDevice{}, cameras.ErrNotFound
	}
	return rowToGBDevice(row), err
}

func (s cameraStore) FindGBDeviceByCode(ctx context.Context, gbDeviceID string) (cameras.GBDevice, error) {
	var row gbDeviceRow
	err := s.r.db.WithContext(ctx).Where("gb_device_id = ?", gbDeviceID).First(&row).Error
	if isNoRows(err) {
		return cameras.GBDevice{}, cameras.ErrNotFound
	}
	return rowToGBDevice(row), err
}

func (s cameraStore) SaveGBDevice(ctx context.Context, dev cameras.GBDevice) (cameras.GBDevice, error) {
	var row gbDeviceRow
	err := s.r.db.WithContext(ctx).Raw(`
		INSERT INTO gb_device (`+gbDeviceColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
		ON CONFLICT (id) DO UPDATE SET
			gb_device_id = EXCLUDED.gb_device_id,
			name = EXCLUDED.name,
			vendor = EXCLUDED.vendor,
			transport = EXCLUDED.transport,
			password_enc = EXCLUDED.password_enc,
			site_id = EXCLUDED.site_id,
			building_id = EXCLUDED.building_id,
			enabled = EXCLUDED.enabled,
			updated_at = EXCLUDED.updated_at
		WHERE gb_device.tenant_id = EXCLUDED.tenant_id
		RETURNING `+gbDeviceColumns,
		dev.ID, dev.TenantID, dev.GBDeviceID, dev.Name, dev.Vendor, dev.Transport, dev.PasswordEnc,
		dev.RemoteIP, dev.RemotePort, dev.Status, dev.LastHeartbeatAt, dev.SiteID, dev.BuildingID,
		dev.Enabled, dev.CreatedAt, dev.UpdatedAt,
	).Row().Scan(
		&row.ID, &row.TenantID, &row.GBDeviceID, &row.Name, &row.Vendor, &row.Transport, &row.PasswordEnc,
		&row.RemoteIP, &row.RemotePort, &row.Status, &row.LastHeartbeatAt, &row.SiteID, &row.BuildingID,
		&row.Enabled, &row.CreatedAt, &row.UpdatedAt,
	)
	if isNoRows(err) {
		return cameras.GBDevice{}, cameras.ErrNotFound
	}
	if isPGUniqueViolation(err) {
		return cameras.GBDevice{}, cameras.ErrConflict
	}
	return rowToGBDevice(row), err
}

func (s cameraStore) UpdateGBDeviceRuntime(ctx context.Context, id, remoteIP string, remotePort int, status string, heartbeatAt int64) error {
	return s.r.db.WithContext(ctx).Exec(`
		UPDATE gb_device
		SET remote_ip = CASE WHEN $2::text <> '' THEN $2::text ELSE remote_ip END,
		    remote_port = CASE WHEN $3::int > 0 THEN $3::int ELSE remote_port END,
		    status = $4,
		    last_heartbeat_at = CASE WHEN $5::bigint > 0 THEN $5::bigint ELSE last_heartbeat_at END
		WHERE id = $1`, id, remoteIP, remotePort, status, heartbeatAt).Error
}

func (s cameraStore) MarkExpiredGBDevicesOffline(ctx context.Context, cutoff int64) ([]string, error) {
	var codes []string
	err := s.r.db.WithContext(ctx).Raw(`
		UPDATE gb_device
		SET status = $1
		WHERE status = $2 AND last_heartbeat_at > 0 AND last_heartbeat_at < $3
		RETURNING gb_device_id`, cameras.StatusOffline, cameras.StatusOnline, cutoff).Scan(&codes).Error
	return codes, err
}

func (s cameraStore) DeleteGBDevice(ctx context.Context, tenantID, id string) error {
	res := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenantID, id).Delete(&gbDeviceRow{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return cameras.ErrNotFound
	}
	return nil
}

func (s cameraStore) ListCameras(ctx context.Context, filter cameras.CameraFilter) ([]cameras.Camera, error) {
	q := s.r.db.WithContext(ctx).Model(&cameraRow{}).Where("tenant_id = ?", filter.TenantID)
	if filter.SiteID != "" {
		q = q.Where("site_id = ?", filter.SiteID)
	}
	if filter.BuildingID != "" {
		q = q.Where("building_id = ?", filter.BuildingID)
	}
	if filter.FloorID != "" {
		q = q.Where("floor_id = ?", filter.FloorID)
	}
	if filter.AccessType != "" {
		q = q.Where("access_type = ?", filter.AccessType)
	}
	if filter.GBDeviceID != "" {
		q = q.Where("gb_device_id = ?", filter.GBDeviceID)
	}
	if kw := strings.TrimSpace(filter.Keyword); kw != "" {
		pat := "%" + strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(kw) + "%"
		q = q.Where(`(name ILIKE ? ESCAPE '\' OR code ILIKE ? ESCAPE '\' OR gb_device_id ILIKE ? ESCAPE '\' OR gb_channel_id ILIKE ? ESCAPE '\' OR vendor ILIKE ? ESCAPE '\')`, pat, pat, pat, pat, pat)
	}
	var rows []cameraRow
	if err := q.Order("updated_at DESC, id ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]cameras.Camera, len(rows))
	for i, r := range rows {
		out[i] = rowToCamera(r)
	}
	return out, nil
}

func (s cameraStore) GetCamera(ctx context.Context, tenantID, id string) (cameras.Camera, error) {
	var row cameraRow
	err := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenantID, id).First(&row).Error
	if isNoRows(err) {
		return cameras.Camera{}, cameras.ErrNotFound
	}
	return rowToCamera(row), err
}

func (s cameraStore) SaveCamera(ctx context.Context, cam cameras.Camera) (cameras.Camera, error) {
	var row cameraRow
	err := s.r.db.WithContext(ctx).Raw(`
		INSERT INTO camera (`+cameraColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			code = EXCLUDED.code,
			access_type = EXCLUDED.access_type,
			gb_device_id = EXCLUDED.gb_device_id,
			gb_channel_id = EXCLUDED.gb_channel_id,
			stream_url_enc = EXCLUDED.stream_url_enc,
			sub_stream_url_enc = EXCLUDED.sub_stream_url_enc,
			vendor = EXCLUDED.vendor,
			site_id = EXCLUDED.site_id,
			building_id = EXCLUDED.building_id,
			floor_id = EXCLUDED.floor_id,
			x = EXCLUDED.x,
			y = EXCLUDED.y,
			enabled = EXCLUDED.enabled,
			updated_at = EXCLUDED.updated_at
		WHERE camera.tenant_id = EXCLUDED.tenant_id
		RETURNING `+cameraColumns,
		cam.ID, cam.TenantID, cam.Name, cam.Code, cam.AccessType, cam.GBDeviceID, cam.GBChannelID,
		cam.StreamURLEnc, cam.SubStreamURLEnc, cam.Vendor, cam.SiteID, cam.BuildingID, cam.FloorID,
		cam.X, cam.Y, cam.Status, cam.LastCheckedAt, cam.LastError, cam.Enabled, cam.CreatedAt, cam.UpdatedAt,
	).Row().Scan(
		&row.ID, &row.TenantID, &row.Name, &row.Code, &row.AccessType, &row.GBDeviceID, &row.GBChannelID,
		&row.StreamURLEnc, &row.SubStreamURLEnc, &row.Vendor, &row.SiteID, &row.BuildingID, &row.FloorID,
		&row.X, &row.Y, &row.Status, &row.LastCheckedAt, &row.LastError, &row.Enabled, &row.CreatedAt, &row.UpdatedAt,
	)
	if isNoRows(err) {
		return cameras.Camera{}, cameras.ErrNotFound
	}
	if isPGUniqueViolation(err) {
		return cameras.Camera{}, cameras.ErrConflict
	}
	return rowToCamera(row), err
}

func (s cameraStore) UpsertGBChannel(ctx context.Context, cam cameras.Camera) (cameras.Camera, error) {
	var row cameraRow
	err := s.r.db.WithContext(ctx).Raw(`
		INSERT INTO camera (
			id, tenant_id, name, code, access_type, gb_device_id, gb_channel_id,
			vendor, site_id, building_id, status, last_checked_at, enabled, created_at, updated_at
		) VALUES ($1,$2,$3,$4,'gb28181',$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		ON CONFLICT (tenant_id, gb_device_id, gb_channel_id)
		WHERE access_type = 'gb28181' AND gb_device_id <> '' AND gb_channel_id <> ''
		DO UPDATE SET
			name = EXCLUDED.name,
			vendor = CASE WHEN camera.vendor = '' THEN EXCLUDED.vendor ELSE camera.vendor END,
			site_id = CASE WHEN camera.site_id = '' THEN EXCLUDED.site_id ELSE camera.site_id END,
			building_id = CASE WHEN camera.building_id = '' THEN EXCLUDED.building_id ELSE camera.building_id END,
			status = EXCLUDED.status,
			last_checked_at = EXCLUDED.last_checked_at,
			updated_at = EXCLUDED.updated_at
		RETURNING `+cameraColumns,
		cam.ID, cam.TenantID, cam.Name, cam.Code, cam.GBDeviceID, cam.GBChannelID,
		cam.Vendor, cam.SiteID, cam.BuildingID, cam.Status, cam.LastCheckedAt, cam.Enabled, cam.CreatedAt, cam.UpdatedAt,
	).Row().Scan(
		&row.ID, &row.TenantID, &row.Name, &row.Code, &row.AccessType, &row.GBDeviceID, &row.GBChannelID,
		&row.StreamURLEnc, &row.SubStreamURLEnc, &row.Vendor, &row.SiteID, &row.BuildingID, &row.FloorID,
		&row.X, &row.Y, &row.Status, &row.LastCheckedAt, &row.LastError, &row.Enabled, &row.CreatedAt, &row.UpdatedAt,
	)
	if isNoRows(err) {
		return cameras.Camera{}, cameras.ErrNotFound
	}
	return rowToCamera(row), err
}

func (s cameraStore) UpdateCameraStatus(ctx context.Context, tenantID, id, status string, checkedAt int64, lastErr string) error {
	return s.r.db.WithContext(ctx).Model(&cameraRow{}).
		Where("tenant_id = ? AND id = ?", tenantID, id).
		Updates(map[string]any{"status": status, "last_checked_at": checkedAt, "last_error": lastErr}).Error
}

func (s cameraStore) UpdateGBDeviceCamerasStatus(ctx context.Context, gbDeviceID, status string, checkedAt int64) error {
	return s.r.db.WithContext(ctx).Model(&cameraRow{}).
		Where("access_type = ? AND gb_device_id = ?", "gb28181", gbDeviceID).
		Updates(map[string]any{"status": status, "last_checked_at": checkedAt}).Error
}

func (s cameraStore) DeleteCamera(ctx context.Context, tenantID, id string) error {
	res := s.r.db.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenantID, id).Delete(&cameraRow{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return cameras.ErrNotFound
	}
	return nil
}

func (s cameraStore) ListCameraBindings(ctx context.Context, tenantID, cameraID string) ([]cameras.CameraBinding, error) {
	var rows []cameraBindingRow
	if err := s.r.db.WithContext(ctx).
		Where("tenant_id = ? AND camera_id = ?", tenantID, cameraID).
		Order("priority ASC, id ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]cameras.CameraBinding, len(rows))
	for i, r := range rows {
		out[i] = rowToCameraBinding(r)
	}
	return out, nil
}

func (s cameraStore) ListTenantBindings(ctx context.Context, tenantID string) ([]cameras.CameraBinding, error) {
	var rows []cameraBindingRow
	if err := s.r.db.WithContext(ctx).
		Where("tenant_id = ?", tenantID).
		Order("priority ASC, id ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]cameras.CameraBinding, len(rows))
	for i, r := range rows {
		out[i] = rowToCameraBinding(r)
	}
	return out, nil
}

func (s cameraStore) ReplaceCameraBindings(ctx context.Context, tenantID, cameraID string, bindings []cameras.CameraBinding) ([]cameras.CameraBinding, error) {
	err := s.r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("tenant_id = ? AND camera_id = ?", tenantID, cameraID).Delete(&cameraBindingRow{}).Error; err != nil {
			return err
		}
		if len(bindings) > 0 {
			rows := make([]cameraBindingRow, len(bindings))
			for i, b := range bindings {
				rows[i] = cameraBindingRow{
					ID: b.ID, TenantID: tenantID, CameraID: cameraID,
					TargetType: b.TargetType, TargetID: b.TargetID,
					Priority: b.Priority, AutoPopup: b.AutoPopup, CreatedAt: b.CreatedAt,
				}
			}
			if err := tx.Create(&rows).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s.ListCameraBindings(ctx, tenantID, cameraID)
}

func (s cameraStore) MatchAlarmCandidates(ctx context.Context, tenantID, deviceID, floorID, buildingID, unitID string) ([]cameras.Camera, []cameras.CameraBinding, error) {
	var bRows []cameraBindingRow
	if err := s.r.db.WithContext(ctx).Where(`tenant_id = ? AND (
		(? <> '' AND target_type = 'device' AND target_id = ?) OR
		(? <> '' AND target_type = 'floor' AND target_id = ?) OR
		(? <> '' AND target_type = 'building' AND target_id = ?) OR
		(? <> '' AND target_type = 'unit' AND target_id = ?)
	)`, tenantID, deviceID, deviceID, floorID, floorID, buildingID, buildingID, unitID, unitID).
		Order("priority ASC, id ASC").
		Find(&bRows).Error; err != nil {
		return nil, nil, err
	}
	bindings := make([]cameras.CameraBinding, len(bRows))
	seenID := make(map[string]struct{}, len(bRows))
	camIDs := make([]string, 0, len(bRows))
	for i, b := range bRows {
		bindings[i] = rowToCameraBinding(b)
		if _, ok := seenID[b.CameraID]; !ok {
			seenID[b.CameraID] = struct{}{}
			camIDs = append(camIDs, b.CameraID)
		}
	}
	if len(camIDs) == 0 && floorID == "" && buildingID == "" {
		return []cameras.Camera{}, bindings, nil
	}
	var cRows []cameraRow
	if err := s.r.db.WithContext(ctx).
		Where("tenant_id = ? AND enabled = ? AND (id = ANY(?::text[]) OR (? <> '' AND floor_id = ?) OR (? <> '' AND building_id = ?))",
			tenantID, true, pgTextArray(camIDs), floorID, floorID, buildingID, buildingID).
		Order("updated_at DESC, id ASC").
		Find(&cRows).Error; err != nil {
		return nil, nil, err
	}
	cams := make([]cameras.Camera, len(cRows))
	for i, r := range cRows {
		cams[i] = rowToCamera(r)
	}
	return cams, bindings, nil
}
