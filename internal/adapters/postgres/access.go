package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"sort"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
)

// 权限访问控制以关系表方式存储（migration 0005）：每个用户、角色和 API 密钥各占一行，
// 设备授权存放在 access_device_grant，租户版本号存放在 platform_access_revision。
// 所有变更均通过 SaveAccessState 在单个事务内校验并递增版本号，使调用方沿用乐观整态契约，
// 同时读路径只需检查版本号即可复用缓存状态。

// AccessRevision 返回指定租户的权限状态版本号（从未保存过时返回 0）。
func (r *Repository) AccessRevision(ctx context.Context, tenant string) (int64, error) {
	var row platformAccessRevisionRow
	err := r.db.WithContext(ctx).Select("revision").Where("tenant_id = ?", tenant).First(&row).Error
	if isNoRows(err) {
		return 0, nil
	}
	return row.Revision, err
}

func (r *Repository) LoadAccessState(ctx context.Context, tenant string) (model.AccessState, error) {
	var state model.AccessState
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		state, err = loadAccess(ctx, tx, tenant, false)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return state, err
}

func loadAccess(ctx context.Context, db *gorm.DB, tenant string, forUpdate bool) (model.AccessState, error) {
	var state model.AccessState
	revQuery := db.WithContext(ctx).Select("revision").Where("tenant_id = ?", tenant)
	if forUpdate {
		revQuery = revQuery.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	var rev platformAccessRevisionRow
	err := revQuery.First(&rev).Error
	if err != nil && !isNoRows(err) {
		return state, err
	}
	state.Revision = rev.Revision

	var grantRows []accessDeviceGrantRow
	if err = db.WithContext(ctx).
		Select("subject_kind", "subject_id", "device_id").
		Where("tenant_id = ?", tenant).
		Order("subject_kind, subject_id, position").
		Find(&grantRows).Error; err != nil {
		return state, err
	}
	grants := make(map[string][]string, len(grantRows))
	for _, g := range grantRows {
		k := g.SubjectKind + "\x00" + g.SubjectID
		grants[k] = append(grants[k], g.DeviceID)
	}

	var userRows []platformUserRow
	if err = db.WithContext(ctx).Select("body").Where("tenant_id = ?", tenant).Order("position").Find(&userRows).Error; err != nil {
		return state, err
	}
	for _, row := range userRows {
		var u model.PlatformUser
		if err = json.Unmarshal(row.Body, &u); err != nil {
			return state, err
		}
		u.DeviceIDs = nonNil(grants["user\x00"+u.Username])
		state.Users = append(state.Users, u)
	}

	var roleRows []platformRoleRow
	if err = db.WithContext(ctx).Select("body").Where("tenant_id = ?", tenant).Order("position").Find(&roleRows).Error; err != nil {
		return state, err
	}
	for _, row := range roleRows {
		var role model.PlatformRole
		if err = json.Unmarshal(row.Body, &role); err != nil {
			return state, err
		}
		role.DeviceIDs = nonNil(grants["role\x00"+role.ID])
		state.Roles = append(state.Roles, role)
	}

	var keyRows []platformAPIKeyRow
	if err = db.WithContext(ctx).Select("body").Where("tenant_id = ?", tenant).Order("position").Find(&keyRows).Error; err != nil {
		return state, err
	}
	for _, row := range keyRows {
		var key model.APIKey
		if err = json.Unmarshal(row.Body, &key); err != nil {
			return state, err
		}
		state.APIKeys = append(state.APIKeys, key)
	}
	return state, nil
}

func nonNil(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

func (r *Repository) SaveAccessState(ctx context.Context, tenant string, state model.AccessState) (bool, error) {
	saved := false
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		current, err := loadAccess(ctx, tx, tenant, true)
		if err != nil {
			return err
		}
		if current.Revision != state.Revision {
			return nil
		}
		if err = saveAccess(ctx, tx, tenant, current, state); err != nil {
			return err
		}
		saved = true
		return nil
	})
	if errors.Is(err, errAccessChanged) {
		return false, nil
	}
	return saved, err
}

// saveAccess 将 current 与 next 的差异写入数据库并递增版本号。
// 调用方须持有版本号行锁（通过带 forUpdate 的 loadAccess），或插入首个版本号记录。
func saveAccess(ctx context.Context, tx *gorm.DB, tenant string, current, next model.AccessState) error {
	res := tx.WithContext(ctx).Exec(`INSERT INTO platform_access_revision(tenant_id,revision) VALUES($1,1) ON CONFLICT(tenant_id) DO UPDATE SET revision=platform_access_revision.revision+1 WHERE platform_access_revision.revision=$2`, tenant, current.Revision)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return errAccessChanged
	}
	type row struct {
		id      string
		body    []byte
		devices []string
	}
	syncTable := func(table, kind, idColumn string, old, desired []row) error {
		oldBodies := make(map[string][]byte, len(old))
		oldDevices := make(map[string][]string, len(old))
		oldPos := make(map[string]int, len(old))
		for pos, r := range old {
			oldBodies[r.id], oldDevices[r.id], oldPos[r.id] = r.body, r.devices, pos
		}
		keep := make(map[string]bool, len(desired))
		for position, r := range desired {
			keep[r.id] = true
			if previous, ok := oldBodies[r.id]; !ok || string(previous) != string(r.body) {
				if err := tx.WithContext(ctx).Exec(`INSERT INTO `+table+`(tenant_id,`+idColumn+`,position,body) VALUES($1,$2,$3,$4) ON CONFLICT(tenant_id,`+idColumn+`) DO UPDATE SET position=excluded.position,body=excluded.body`, tenant, r.id, position, r.body).Error; err != nil {
					return err
				}
			} else if oldPos[r.id] != position {
				if err := tx.WithContext(ctx).Exec(`UPDATE `+table+` SET position=$3 WHERE tenant_id=$1 AND `+idColumn+`=$2 AND position<>$3`, tenant, r.id, position).Error; err != nil {
					return err
				}
			}
			if kind != "" && !slices.Equal(oldDevices[r.id], r.devices) {
				if err := tx.WithContext(ctx).Where("tenant_id = ? AND subject_kind = ? AND subject_id = ?", tenant, kind, r.id).Delete(&accessDeviceGrantRow{}).Error; err != nil {
					return err
				}
				if len(r.devices) > 0 {
					grantRows := make([]accessDeviceGrantRow, len(r.devices))
					for i, devID := range r.devices {
						grantRows[i] = accessDeviceGrantRow{
							TenantID:    tenant,
							SubjectKind: kind,
							SubjectID:   r.id,
							DeviceID:    devID,
							Position:    i,
						}
					}
					if err := tx.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(grantRows, 500).Error; err != nil {
						return err
					}
				}
			}
		}
		for id := range oldBodies {
			if keep[id] {
				continue
			}
			if err := tx.WithContext(ctx).Exec(`DELETE FROM `+table+` WHERE tenant_id=$1 AND `+idColumn+`=$2`, tenant, id).Error; err != nil {
				return err
			}
			if kind != "" {
				if err := tx.WithContext(ctx).Where("tenant_id = ? AND subject_kind = ? AND subject_id = ?", tenant, kind, id).Delete(&accessDeviceGrantRow{}).Error; err != nil {
					return err
				}
			}
		}
		return nil
	}
	users := func(list []model.PlatformUser) []row {
		out := make([]row, 0, len(list))
		for _, u := range list {
			devices := u.DeviceIDs
			u.DeviceIDs = nil
			body, _ := json.Marshal(u)
			out = append(out, row{u.Username, body, nonNil(devices)})
		}
		return out
	}
	roles := func(list []model.PlatformRole) []row {
		out := make([]row, 0, len(list))
		for _, role := range list {
			devices := role.DeviceIDs
			role.DeviceIDs = nil
			body, _ := json.Marshal(role)
			out = append(out, row{role.ID, body, nonNil(devices)})
		}
		return out
	}
	keys := func(list []model.APIKey) []row {
		out := make([]row, 0, len(list))
		for _, key := range list {
			body, _ := json.Marshal(key)
			out = append(out, row{key.ID, body, nil})
		}
		return out
	}
	if err := syncTable("platform_user", "user", "username", users(current.Users), users(next.Users)); err != nil {
		return err
	}
	if err := syncTable("platform_role", "role", "id", roles(current.Roles), roles(next.Roles)); err != nil {
		return err
	}
	return syncTable("platform_api_key", "", "id", keys(current.APIKeys), keys(next.APIKeys))
}

var errAccessChanged = errors.New("access state changed concurrently")

// migrateAccessDocuments 将各租户的旧版 JSON 权限文档迁移至关系表，
// 并将原文档保留为 platform_access_legacy 一整个版本以便回滚。
func migrateAccessDocuments(ctx context.Context, tx *gorm.DB) error {
	var exists bool
	if err := tx.WithContext(ctx).Raw(`SELECT to_regclass('platform_access') IS NOT NULL`).Row().Scan(&exists); err != nil || !exists {
		return err
	}
	rows, err := tx.WithContext(ctx).Raw(`SELECT tenant_id,revision,body FROM platform_access`).Rows()
	if err != nil {
		return err
	}
	type doc struct {
		tenant   string
		revision int64
		body     []byte
	}
	docs := []doc{}
	for rows.Next() {
		var d doc
		if err = rows.Scan(&d.tenant, &d.revision, &d.body); err != nil {
			rows.Close()
			return err
		}
		docs = append(docs, d)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	sort.Slice(docs, func(i, j int) bool { return docs[i].tenant < docs[j].tenant })
	for _, d := range docs {
		var state model.AccessState
		if err = json.Unmarshal(d.body, &state); err != nil {
			return err
		}
		if err = saveAccess(ctx, tx, d.tenant, model.AccessState{}, state); err != nil {
			return err
		}
		// 保留租户原有版本号，确保在途的 AI 权限版本与乐观锁编辑仍可比较。
		if err = tx.WithContext(ctx).Exec(`UPDATE platform_access_revision SET revision=GREATEST($2,1) WHERE tenant_id=$1`, d.tenant, d.revision).Error; err != nil {
			return err
		}
	}
	return tx.WithContext(ctx).Exec(`ALTER TABLE platform_access RENAME TO platform_access_legacy`).Error
}

func init() { registerMigration(6, "access_documents_to_tables", migrateAccessDocuments) }
