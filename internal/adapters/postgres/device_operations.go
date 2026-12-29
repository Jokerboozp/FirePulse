package postgres

import (
	"context"
	"encoding/json"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

func (r *Repository) ListDeviceStateEvents(ctx context.Context, t, d string, limit, offset int) ([]model.DeviceStateEvent, int, error) {
	var total int
	if e := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM device_state_event WHERE tenant_id=$1 AND device_id=$2`, t, d).Row().Scan(&total); e != nil {
		return nil, 0, e
	}
	rows, e := r.db.WithContext(ctx).Raw(`SELECT body,(extract(epoch from created_at)*1000)::bigint FROM device_state_event WHERE tenant_id=$1 AND device_id=$2 ORDER BY id DESC LIMIT $3 OFFSET $4`, t, d, limit, offset).Rows()
	if e != nil {
		return nil, 0, e
	}
	defer rows.Close()
	out := []model.DeviceStateEvent{}
	for rows.Next() {
		var v model.DeviceStateEvent
		var b []byte
		if e = rows.Scan(&b, &v.RecordedAt); e != nil {
			return nil, 0, e
		}
		if e = json.Unmarshal(b, &v.State); e != nil {
			return nil, 0, e
		}
		out = append(out, v)
	}
	return out, total, rows.Err()
}

func (r *Repository) ListDeviceMessages(ctx context.Context, t, d string, kind model.MessageType, limit, offset int) ([]model.StandardMessage, int, error) {
	var total int
	if e := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM standard_message WHERE tenant_id=$1 AND device_id=$2 AND ($3='' OR message_type=$3)`, t, d, string(kind)).Row().Scan(&total); e != nil {
		return nil, 0, e
	}
	out, e := queryJSON[model.StandardMessage](ctx, r.db, limit, `SELECT body FROM standard_message WHERE tenant_id=$1 AND device_id=$2 AND ($3='' OR message_type=$3) ORDER BY ts DESC,message_id DESC LIMIT $4 OFFSET $5`, t, d, string(kind), limit, offset)
	return out, total, e
}

func (r *Repository) ChangeDeviceCredential(ctx context.Context, t, id, access, hash string, now int64) (d model.ManagedDevice, v model.CredentialRevocation, e error) {
	e = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var regRow deviceRegistryRow
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("body").
			Where("tenant_id = ? AND id = ?", t, id).
			First(&regRow).Error
		if isNoRows(err) {
			return model.ErrNotFound
		}
		if err != nil {
			return err
		}
		if err = json.Unmarshal(regRow.Body, &d); err != nil {
			return err
		}
		v = model.CredentialRevocation{ID: "revoke_" + d.ID + "_" + d.AccessKey, TenantID: t, DeviceID: id, Username: d.AccessKey, Status: "PENDING", CreatedAt: now, UpdatedAt: now}
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		if err = tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&deviceCredentialRevocationRow{
			TenantID: t, ID: v.ID, DeviceID: id, Status: v.Status, Body: b,
		}).Error; err != nil {
			return err
		}
		if access != "" {
			d.AccessKey = access
		}
		d.SecretHash = hash
		d.SecretHint = ""
		d.UpdatedAt = now
		b, err = json.Marshal(d)
		if err != nil {
			return err
		}
		if err = tx.Model(&deviceRegistryRow{}).
			Where("tenant_id = ? AND id = ?", t, id).
			Updates(map[string]any{"access_key": d.AccessKey, "secret_hash": hash, "body": json.RawMessage(b)}).Error; err != nil {
			return err
		}
		var revRow deviceCredentialRevocationRow
		if err = tx.Select("body").Where("tenant_id = ? AND id = ?", t, v.ID).First(&revRow).Error; err != nil {
			return err
		}
		return json.Unmarshal(revRow.Body, &v)
	})
	return
}

func (r *Repository) ListCredentialRevocations(ctx context.Context, t, d string, pending bool) ([]model.CredentialRevocation, error) {
	return queryJSON[model.CredentialRevocation](ctx, r.db, 0, `SELECT body FROM device_credential_revocation WHERE ($1='' OR tenant_id=$1) AND ($2='' OR device_id=$2) AND (NOT $3 OR status!='REVOKED') ORDER BY tenant_id,id`, t, d, pending)
}

func (r *Repository) UpdateCredentialRevocation(ctx context.Context, v model.CredentialRevocation) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	return r.db.WithContext(ctx).Model(&deviceCredentialRevocationRow{}).
		Where("tenant_id = ? AND id = ? AND status <> ?", v.TenantID, v.ID, "REVOKED").
		Updates(map[string]any{"status": v.Status, "body": json.RawMessage(b)}).Error
}

func (r *Repository) CreateDeviceCommand(ctx context.Context, v model.DeviceCommand) (model.DeviceCommand, bool, error) {
	b, e := json.Marshal(v)
	if e != nil {
		return v, false, e
	}
	res := r.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&deviceCommandRow{
		TenantID: v.TenantID, ID: v.ID, DeviceID: v.DeviceID, Status: v.Status, CreatedAt: v.CreatedAt, Body: b,
	})
	if res.Error != nil {
		return v, false, res.Error
	}
	created := res.RowsAffected == 1
	if !created {
		var row deviceCommandRow
		if e = r.db.WithContext(ctx).Select("body").Where("tenant_id = ? AND id = ?", v.TenantID, v.ID).First(&row).Error; e == nil {
			e = json.Unmarshal(row.Body, &v)
		}
	}
	return v, created, e
}

func (r *Repository) UpdateDeviceCommandDispatch(ctx context.Context, t, id, status, message string, now int64) error {
	b, e := json.Marshal(map[string]any{"status": status, "lastError": message, "updatedAt": now})
	if e != nil {
		return e
	}
	return r.db.WithContext(ctx).Exec(`UPDATE device_command SET status=$3,body=body || $4::jsonb WHERE tenant_id=$1 AND id=$2 AND status='DISPATCHING'`, t, id, status, b).Error
}

func (r *Repository) CompleteDeviceCommand(ctx context.Context, t, d, id string, reply map[string]any, now int64) error {
	status := "FAILED"
	if reply["success"] == true {
		status = "SUCCEEDED"
	}
	b, e := json.Marshal(map[string]any{"status": status, "reply": reply, "updatedAt": now})
	if e != nil {
		return e
	}
	return r.db.WithContext(ctx).Exec(`UPDATE device_command SET status=$4,body=body || $5::jsonb WHERE tenant_id=$1 AND id=$2 AND device_id=$3 AND status NOT IN ('SUCCEEDED','FAILED')`, t, id, d, status, b).Error
}

func (r *Repository) ListDeviceCommands(ctx context.Context, t, d string, limit, offset int) ([]model.DeviceCommand, int, error) {
	var total int64
	if e := r.db.WithContext(ctx).Model(&deviceCommandRow{}).Where("tenant_id = ? AND device_id = ?", t, d).Count(&total).Error; e != nil {
		return nil, 0, e
	}
	out, e := queryJSON[model.DeviceCommand](ctx, r.db, limit, `SELECT body FROM device_command WHERE tenant_id=$1 AND device_id=$2 ORDER BY created_at DESC,id DESC LIMIT $3 OFFSET $4`, t, d, limit, offset)
	return out, int(total), e
}

func (r *Repository) GetDeviceCommand(ctx context.Context, tenant, id string) (model.DeviceCommand, error) {
	return queryJSONOne[model.DeviceCommand](ctx, r.db, `SELECT body FROM device_command WHERE tenant_id=$1 AND id=$2`, tenant, id)
}
