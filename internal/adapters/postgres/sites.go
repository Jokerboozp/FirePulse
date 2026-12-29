package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"gorm.io/gorm"

	"iot-platform/internal/model"
)

// 站点数据在 site_record 中按记录逐行存储（migration 0009），
// 租户版本号存放在 site_revision；保存时仅写入变更行。

const (
	siteUnit     = "unit"
	siteBuilding = "building"
	siteFloor    = "floor"
	sitePoint    = "point"
)

func appendSiteRow(s *model.SiteState, kind string, body []byte) error {
	var err error
	switch kind {
	case siteUnit:
		var v model.SiteUnit
		if err = json.Unmarshal(body, &v); err == nil {
			s.Units = append(s.Units, v)
		}
	case siteBuilding:
		var v model.SiteBuilding
		if err = json.Unmarshal(body, &v); err == nil {
			s.Buildings = append(s.Buildings, v)
		}
	case siteFloor:
		var v model.SiteFloor
		if err = json.Unmarshal(body, &v); err == nil {
			s.Floors = append(s.Floors, v)
		}
	case sitePoint:
		var v model.SitePoint
		if err = json.Unmarshal(body, &v); err == nil {
			s.Points = append(s.Points, v)
		}
	default:
		err = fmt.Errorf("unknown site record kind %q", kind)
	}
	return err
}

func (r *Repository) SiteRevision(ctx context.Context, tenant string) (int64, error) {
	var row siteRevisionRow
	err := r.db.WithContext(ctx).Select("revision").Where("tenant_id = ?", tenant).First(&row).Error
	if isNoRows(err) {
		return 0, nil
	}
	return row.Revision, err
}

func (r *Repository) LoadSiteState(ctx context.Context, tenant string) (model.SiteState, error) {
	var state model.SiteState
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		state, err = loadSites(ctx, tx, tenant)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return state, err
}

func loadSites(ctx context.Context, tx *gorm.DB, tenant string) (model.SiteState, error) {
	var state model.SiteState
	var rev siteRevisionRow
	err := tx.WithContext(ctx).Select("revision").Where("tenant_id = ?", tenant).First(&rev).Error
	if err != nil && !isNoRows(err) {
		return state, err
	}
	state.Revision = rev.Revision
	rows, err := tx.WithContext(ctx).Raw(`SELECT kind,body FROM site_record WHERE tenant_id=$1 ORDER BY seq`, tenant).Rows()
	if err != nil {
		return state, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var body []byte
		if err = rows.Scan(&kind, &body); err != nil {
			return state, err
		}
		if err = appendSiteRow(&state, kind, body); err != nil {
			return state, err
		}
	}
	return state, rows.Err()
}

// SaveSiteState 仅将相对 base 发生变化的记录写入数据库；
// 带条件的版本号更新会锁定该租户站点并拒绝过期的 base，因此无需重新加载 base。
func (r *Repository) SaveSiteState(ctx context.Context, tenant string, base, next model.SiteState) (bool, error) {
	saved := false
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Exec(`INSERT INTO site_revision(tenant_id,revision) VALUES($1,1) ON CONFLICT(tenant_id) DO UPDATE SET revision=site_revision.revision+1 WHERE site_revision.revision=$2`, tenant, base.Revision)
		if res.Error != nil || res.RowsAffected != 1 {
			return res.Error
		}
		for _, change := range model.SiteChanges(base, next) {
			if change.Value == nil {
				if err := tx.Exec(`DELETE FROM site_record WHERE tenant_id=$1 AND kind=$2 AND id=$3`, tenant, change.Kind, change.ID).Error; err != nil {
					return err
				}
				continue
			}
			body, err := json.Marshal(change.Value)
			if err != nil {
				return err
			}
			if err := tx.Exec(`INSERT INTO site_record(tenant_id,kind,id,body) VALUES($1,$2,$3,$4) ON CONFLICT(tenant_id,kind,id) DO UPDATE SET body=excluded.body`, tenant, change.Kind, change.ID, body).Error; err != nil {
				return err
			}
		}
		saved = true
		return nil
	})
	return saved, err
}
