package postgres

import (
	"context"
	"encoding/json"

	"gorm.io/gorm"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func (r *Repository) LoadEmbeddingConfig(ctx context.Context, active bool) (ports.EmbeddingConfig, bool, error) {
	id := "__embedding__"
	if active {
		id = "__embedding_active__"
	}
	var row aiModelConfigRow
	err := r.db.WithContext(ctx).Select("config").Where("id = ? AND enabled = ?", id, true).First(&row).Error
	if isNoRows(err) {
		return ports.EmbeddingConfig{}, false, nil
	}
	if err != nil {
		return ports.EmbeddingConfig{}, false, err
	}
	var cfg ports.EmbeddingConfig
	if err = json.Unmarshal(row.Config, &cfg); err != nil {
		return ports.EmbeddingConfig{}, false, err
	}
	cfg.APIKey, err = r.DecryptAISecret(cfg.APIKey)
	if err != nil {
		return ports.EmbeddingConfig{}, false, err
	}
	return cfg, true, nil
}

func (r *Repository) LoadEmbeddingConfigs(ctx context.Context) (ports.EmbeddingConfigs, error) {
	var out ports.EmbeddingConfigs
	var rows []aiModelConfigRow
	if err := r.db.WithContext(ctx).
		Select("id", "config").
		Where("id IN ? AND enabled = ?", []string{"__embedding__", "__embedding_active__"}, true).
		Find(&rows).Error; err != nil {
		return out, err
	}
	for _, row := range rows {
		target, found := &out.Saved, &out.HasSaved
		if row.ID == "__embedding_active__" {
			target, found = &out.Active, &out.HasActive
		}
		if err := json.Unmarshal(row.Config, target); err != nil {
			return out, err
		}
		var err error
		target.APIKey, err = r.DecryptAISecret(target.APIKey)
		if err != nil {
			return out, err
		}
		*found = true
	}
	return out, nil
}

func (r *Repository) SaveEmbeddingConfig(ctx context.Context, cfg ports.EmbeddingConfig, active bool) error {
	id := "__embedding__"
	if active {
		id = "__embedding_active__"
	}
	stored := cfg
	var err error
	stored.APIKey, err = r.EncryptAISecret(cfg.APIKey)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`SELECT pg_advisory_xact_lock($1)`, int64(728194604)).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO ai_model_config(id,tenant_id,provider,model,config,enabled,updated_at)
 VALUES($1,'__global__','embedding-api',$2,$3,true,now())
 ON CONFLICT(id) DO UPDATE SET model=excluded.model,config=excluded.config,enabled=true,updated_at=now()`, id, cfg.Model, raw).Error
	})
}

// 认领租约设有上限，进程崩溃后遗留的任务可被其他节点重新接管。
func (r *Repository) ClaimKnowledgeDocument(ctx context.Context) (model.KnowledgeDoc, bool, error) {
	var id, tenant string
	var claimed bool
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		err := tx.Raw(`SELECT id,tenant_id FROM ai_knowledge_doc
 WHERE status='DELETING' OR (status='UPLOADED' AND COALESCE((metadata->>'indexRetryAt')::bigint,0)<=(extract(epoch from now())*1000)::bigint) OR (status='INDEXING' AND COALESCE((metadata->>'indexLeaseUntil')::bigint,0)<(extract(epoch from now())*1000)::bigint)
 ORDER BY created_at,id FOR UPDATE SKIP LOCKED LIMIT 1`).Row().Scan(&id, &tenant)
		if isNoRows(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := tx.Exec(`UPDATE ai_knowledge_doc SET status=CASE WHEN status='DELETING' THEN 'DELETING' ELSE 'INDEXING' END,metadata=metadata || jsonb_build_object('indexLeaseUntil',(extract(epoch from now()+interval '5 minutes')*1000)::bigint,'indexStage','embedding') WHERE id=$1 AND tenant_id=$2`, id, tenant).Error; err != nil {
			return err
		}
		claimed = true
		return nil
	})
	if err != nil || !claimed {
		return model.KnowledgeDoc{}, false, err
	}
	docs, err := r.queryKnowledgeDocs(ctx, `SELECT id,tenant_id,coalesce(workflow_id,''),coalesce(product_id,''),coalesce(category,''),coalesce(tags,'{}'),object_bucket,object_key,filename,status,metadata,(extract(epoch from created_at)*1000)::bigint FROM ai_knowledge_doc WHERE id=$1 AND tenant_id=$2`, id, tenant)
	if err != nil || len(docs) == 0 {
		return model.KnowledgeDoc{}, false, err
	}
	return docs[0], true, nil
}

func (r *Repository) UpdateKnowledgeDocument(ctx context.Context, doc model.KnowledgeDoc) (bool, error) {
	raw, err := json.Marshal(doc.Metadata)
	if err != nil {
		return false, err
	}
	res := r.db.WithContext(ctx).Model(&aiKnowledgeDocRow{}).
		Where("id = ? AND tenant_id = ? AND status <> ?", doc.ID, doc.TenantID, "DELETING").
		Updates(map[string]any{"status": doc.Status, "metadata": json.RawMessage(raw)})
	return res.RowsAffected > 0, res.Error
}
