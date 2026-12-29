package ports

import (
	"context"

	"iot-platform/internal/model"
)

// KnowledgeStore 管理知识库文档与工作流知识库绑定配置。
type KnowledgeStore interface {
	SaveKnowledgeDoc(context.Context, model.KnowledgeDoc) error
	ListKnowledgeDocs(context.Context, string) ([]model.KnowledgeDoc, error)
	// GetKnowledgeDoc 返回租户下的单个知识文档，不存在时返回 model.ErrNotFound。
	GetKnowledgeDoc(context.Context, string, string) (model.KnowledgeDoc, error)
	ListKnowledgeDocsPage(context.Context, string, int, int) ([]model.KnowledgeDoc, int, error)
	KnowledgeDocSummary(context.Context, string) (model.KnowledgeSummary, error)
	SaveWorkflowKnowledgeBinding(context.Context, model.WorkflowKnowledgeBinding) error
	GetWorkflowKnowledgeBinding(context.Context, string, string) (model.WorkflowKnowledgeBinding, error)
}
