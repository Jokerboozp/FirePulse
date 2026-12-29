package postgres

import (
	"context"

	"gorm.io/gorm"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

func (r *Repository) AppendAIConversationTurn(ctx context.Context, c model.AIConversation, messages []model.AIConversationMessage) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var accessVersion string
		var next int
		// 行锁用于串行化同一会话的并发对话轮次。
		if err := tx.Raw(`INSERT INTO ai_conversation(tenant_id,actor,id,workflow_id,title,access_version,message_count,created_at,updated_at)
 VALUES($1,$2,$3,$4,$5,$6,0,$7,$7)
 ON CONFLICT(tenant_id,actor,id) DO UPDATE SET updated_at=ai_conversation.updated_at
 RETURNING access_version, message_count`, c.TenantID, c.Actor, c.ID, c.WorkflowID, c.Title, c.AccessVersion, c.UpdatedAt).Row().Scan(&accessVersion, &next); err != nil {
			return err
		}
		if accessVersion != c.AccessVersion {
			return ports.ErrAIConversationAccessChanged
		}
		if len(messages) > 0 {
			rows := make([]aiConversationMessageRow, len(messages))
			for i, m := range messages {
				next++
				rows[i] = aiConversationMessageRow{
					TenantID:       c.TenantID,
					Actor:          c.Actor,
					ConversationID: c.ID,
					Seq:            next,
					Role:           m.Role,
					Text:           m.Text,
					RunID:          m.RunID,
					Status:         m.Status,
					CreatedAt:      m.CreatedAt,
				}
			}
			if err := tx.CreateInBatches(rows, 500).Error; err != nil {
				return err
			}
		}
		return tx.Model(&aiConversationRow{}).
			Where("tenant_id = ? AND actor = ? AND id = ?", c.TenantID, c.Actor, c.ID).
			Updates(map[string]any{"message_count": next, "updated_at": c.UpdatedAt}).Error
	})
}

func rowToAIConversation(row aiConversationRow) model.AIConversation {
	return model.AIConversation{
		ID:            row.ID,
		TenantID:      row.TenantID,
		Actor:         row.Actor,
		WorkflowID:    row.WorkflowID,
		Title:         row.Title,
		AccessVersion: row.AccessVersion,
		MessageCount:  row.MessageCount,
		CreatedAt:     row.CreatedAt,
		UpdatedAt:     row.UpdatedAt,
	}
}

func (r *Repository) ListAIConversations(ctx context.Context, tenantID, actor, workflowID, accessVersion string, limit int) ([]model.AIConversation, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	var rows []aiConversationRow
	if err := r.db.WithContext(ctx).
		Where("tenant_id = ? AND actor = ? AND workflow_id = ? AND access_version = ?", tenantID, actor, workflowID, accessVersion).
		Order("updated_at DESC, id DESC").
		Limit(limit).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]model.AIConversation, len(rows))
	for i, row := range rows {
		out[i] = rowToAIConversation(row)
	}
	return out, nil
}

func (r *Repository) GetAIConversation(ctx context.Context, tenantID, actor, id, accessVersion string, limit int) (model.AIConversation, []model.AIConversationMessage, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	var row aiConversationRow
	err := r.db.WithContext(ctx).
		Where("tenant_id = ? AND actor = ? AND id = ? AND access_version = ?", tenantID, actor, id, accessVersion).
		First(&row).Error
	if isNoRows(err) {
		return model.AIConversation{}, nil, model.ErrNotFound
	}
	if err != nil {
		return model.AIConversation{}, nil, err
	}
	rows, err := r.db.WithContext(ctx).Raw(`SELECT seq,role,text,run_id,status,created_at FROM (
 SELECT seq,role,text,run_id,status,created_at FROM ai_conversation_message WHERE tenant_id=$1 AND actor=$2 AND conversation_id=$3 ORDER BY seq DESC LIMIT $4
) recent ORDER BY seq`, tenantID, actor, id, limit).Rows()
	if err != nil {
		return rowToAIConversation(row), nil, err
	}
	defer rows.Close()
	messages := []model.AIConversationMessage{}
	for rows.Next() {
		var m model.AIConversationMessage
		if err = rows.Scan(&m.Seq, &m.Role, &m.Text, &m.RunID, &m.Status, &m.CreatedAt); err != nil {
			return rowToAIConversation(row), nil, err
		}
		messages = append(messages, m)
	}
	return rowToAIConversation(row), messages, rows.Err()
}

func (r *Repository) DeleteAIConversation(ctx context.Context, tenantID, actor, id string) error {
	res := r.db.WithContext(ctx).
		Where("tenant_id = ? AND actor = ? AND id = ?", tenantID, actor, id).
		Delete(&aiConversationRow{})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return model.ErrNotFound
	}
	return nil
}

var _ ports.AIConversationStore = (*Repository)(nil)
