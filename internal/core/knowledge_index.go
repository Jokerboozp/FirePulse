package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iot-platform/internal/logkey"
	"sync"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

const (
	KnowledgeChunkSize     = 500
	KnowledgeChunkOverlap  = 80
	KnowledgeChunkStrategy = "semantic-with-window-fallback"
	maxKnowledgeDocBytes   = 32 << 20
)

// KnowledgeChunkingMetadata 记录生成索引时采用的分块与偏移对齐策略。
func KnowledgeChunkingMetadata() map[string]any {
	return map[string]any{
		"strategy": KnowledgeChunkStrategy, "size": KnowledgeChunkSize, "overlap": KnowledgeChunkOverlap,
		"unit": "unicode-code-points", "offsetConvention": "start-inclusive,end-exclusive",
	}
}

// KnowledgeContentError 标记因文档自身内容问题（不支持的格式、无有效文本）而无法索引的错误，
// 以区别于索引服务或存储故障。
type KnowledgeContentError struct{ Err error }

func (e KnowledgeContentError) Error() string { return e.Err.Error() }
func (e KnowledgeContentError) Unwrap() error { return e.Err }

// KnowledgeIndexResult 描述单个文档入库后的索引结果。
type KnowledgeIndexResult struct {
	Characters int
	Chunks     int
}

// IndexKnowledgeDocument 提取文档文本、按平台分块策略切分并写入工作流绑定的知识索引。
// 上传入库与全量索引重建共用此函数，保证两者产出的分块完全一致。
func IndexKnowledgeDocument(ctx context.Context, kb ports.KnowledgeBase, doc model.KnowledgeDoc, data []byte) (KnowledgeIndexResult, error) {
	text, err := ExtractKnowledgeText(doc.Filename, data)
	if err != nil {
		return KnowledgeIndexResult{}, KnowledgeContentError{err}
	}
	chunks := ChunkKnowledgeTextDetailed(text, KnowledgeChunkSize, KnowledgeChunkOverlap)
	if len(chunks) == 0 {
		return KnowledgeIndexResult{}, KnowledgeContentError{errors.New("document contains no indexable text")}
	}
	inputs := make([]ports.KnowledgeIndexInput, len(chunks))
	for i, chunk := range chunks {
		inputs[i] = ports.KnowledgeIndexInput{TenantID: doc.TenantID, WorkflowID: doc.WorkflowID, ProductID: doc.ProductID, Category: doc.Category, Tags: doc.Tags, DocumentID: doc.ID, ChunkID: fmt.Sprintf("%s-chunk-%04d", doc.ID, i+1), ChunkIndex: chunk.Index, StartChar: chunk.StartChar, EndChar: chunk.EndChar, CharacterCount: chunk.CharacterCount, OverlapChars: chunk.OverlapChars, Content: []byte(chunk.Text)}
	}
	switch index := kb.(type) {
	case ports.BatchKnowledgeBase:
		err = index.IndexKnowledgeBatch(ctx, inputs)
	case ports.FilteredKnowledgeBase:
		for _, input := range inputs {
			if err = index.IndexKnowledge(ctx, input); err != nil {
				break
			}
		}
	default:
		err = errors.New("workflow-bound knowledge indexing is not supported by the configured index")
	}
	if err != nil {
		return KnowledgeIndexResult{}, err
	}
	return KnowledgeIndexResult{Characters: len([]rune(text)), Chunks: len(chunks)}, nil
}

// errRebuildElsewhere 表示另一 API 副本正持有知识库重建锁。
var errRebuildElsewhere = errors.New("knowledge index rebuild is running on another replica")

// KnowledgeIndexStatus 在切换 Embedding 模型重建索引期间，向知识库页面回报重建进度。
type KnowledgeIndexStatus struct {
	State  string `json:"state"` // ready（就绪）、rebuilding（重建中）、failed（失败）
	Done   int    `json:"done"`
	Failed int    `json:"failed"`
	Total  int    `json:"total"`
	Error  string `json:"error,omitempty"`
}

// KnowledgeDocuments 是知识库索引流程所需的仓储子接口，用于保存文档索引状态及删除文档资源。
type KnowledgeDocuments interface {
	SaveKnowledgeDoc(context.Context, model.KnowledgeDoc) error
	DeleteResource(ctx context.Context, tenant, kind, id string) error
}

// KnowledgeReindexer 在持久化索引由旧 Embedding 模型构建时，从归档原件重新向量化全部已存文档。
type KnowledgeReindexer struct {
	KB      ports.KnowledgeBase
	Store   ports.KnowledgeReindexStore
	Repo    KnowledgeDocuments
	Archive ports.Archive
	Log     interface {
		Info(string, ...any)
		Warn(string, ...any)
		Error(string, ...any)
	}

	mu         sync.RWMutex
	status     KnowledgeIndexStatus
	StatusSink func(KnowledgeIndexStatus)
}

func (k *KnowledgeReindexer) Status() KnowledgeIndexStatus {
	if k == nil {
		return KnowledgeIndexStatus{State: "ready"}
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	if k.status.State == "" {
		return KnowledgeIndexStatus{State: "ready"}
	}
	return k.status
}

func (k *KnowledgeReindexer) setStatus(update func(*KnowledgeIndexStatus)) {
	k.mu.Lock()
	update(&k.status)
	status := k.status
	k.mu.Unlock()
	if k.StatusSink != nil {
		k.StatusSink(status)
	}
}

func (k *KnowledgeReindexer) runOnce(ctx context.Context, index ports.RebuildableKnowledgeBase) error {
	needed, err := index.NeedsRebuild(ctx)
	if err != nil || !needed {
		if err == nil {
			k.setStatus(func(s *KnowledgeIndexStatus) { *s = KnowledgeIndexStatus{State: "ready"} })
		}
		return err
	}
	release, locked, err := k.Store.TryKnowledgeReindexLock(ctx)
	if err != nil {
		return err
	}
	if !locked {
		// 另一副本正在执行重建，稍后再检查。
		return errRebuildElsewhere
	}
	defer release()
	// 持锁后再次检查：可能刚由另一副本完成重建。
	if needed, err = index.NeedsRebuild(ctx); err != nil || !needed {
		if err == nil {
			k.setStatus(func(s *KnowledgeIndexStatus) { *s = KnowledgeIndexStatus{State: "ready"} })
		}
		return err
	}
	docs, err := k.Store.ListAllKnowledgeDocs(ctx)
	if err != nil {
		return err
	}
	var eligible map[string]bool
	if scoped, ok := index.(interface {
		RebuildDocumentIDs(context.Context) (map[string]bool, error)
	}); ok {
		eligible, err = scoped.RebuildDocumentIDs(ctx)
		if err != nil {
			return err
		}
	}
	filtered := docs[:0]
	for _, doc := range docs {
		if doc.Status != "DELETING" && (eligible == nil || eligible[doc.ID]) {
			filtered = append(filtered, doc)
		}
	}
	docs = filtered
	k.Log.Info("rebuilding knowledge index", "embeddingModel", index.EmbeddingModel(), "documents", len(docs))
	k.setStatus(func(s *KnowledgeIndexStatus) { *s = KnowledgeIndexStatus{State: "rebuilding", Total: len(docs)} })
	if err = index.ResetIndex(ctx); err != nil {
		return err
	}
	failed := 0
	for _, doc := range docs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		result, indexErr := k.reindexDocument(ctx, doc)
		if doc.Metadata == nil {
			doc.Metadata = map[string]any{}
		}
		doc.Metadata["embeddingModel"] = index.EmbeddingModel()
		if indexErr != nil {
			failed++
			// 旧版 INDEXED 文档可能尚未写入 PostgreSQL 分块；重建失败后保留必选标记，
			// 防止后续重试静默激活一份遗漏原有知识的新索引。
			doc.Metadata["rebuildRequired"] = true
			doc.Status = "INDEX_FAILED"
			doc.Metadata["indexError"] = indexErr.Error()
			k.Log.Error("knowledge document rebuild failed", logkey.Tenant, doc.TenantID, "documentId", doc.ID, "error", indexErr)
		} else {
			doc.Status = "INDEXED"
			doc.Metadata["chunks"] = result.Chunks
			doc.Metadata["characters"] = result.Characters
			doc.Metadata["chunking"] = KnowledgeChunkingMetadata()
			delete(doc.Metadata, "indexError")
			delete(doc.Metadata, "rebuildRequired")
		}
		if jobs, ok := k.Repo.(ports.KnowledgeDocumentJobs); ok {
			if _, err = jobs.UpdateKnowledgeDocument(ctx, doc); err != nil {
				return err
			}
		} else if err = k.Repo.SaveKnowledgeDoc(ctx, doc); err != nil {
			return err
		}
		k.setStatus(func(s *KnowledgeIndexStatus) {
			s.Done++
			s.Failed = failed
		})
	}
	if failed > 0 {
		k.setStatus(func(s *KnowledgeIndexStatus) {
			s.State = "failed"
			s.Error = fmt.Sprintf("%d documents failed", failed)
		})
		return fmt.Errorf("knowledge index rebuild failed for %d documents; the active index was preserved", failed)
	}
	if err = index.ActivateIndex(ctx); err != nil {
		return fmt.Errorf("activate knowledge index: %w", err)
	}
	k.setStatus(func(s *KnowledgeIndexStatus) { s.State = "ready" })
	k.Log.Info("knowledge index rebuilt", "documents", len(docs), "failed", failed)
	return nil
}

func (k *KnowledgeReindexer) reindexDocument(ctx context.Context, doc model.KnowledgeDoc) (KnowledgeIndexResult, error) {
	reader, err := k.Archive.GetObject(ctx, doc.ObjectBucket, doc.ObjectKey)
	if err != nil {
		return KnowledgeIndexResult{}, fmt.Errorf("read archived document: %w", err)
	}
	defer reader.Close()
	data, err := io.ReadAll(io.LimitReader(reader, maxKnowledgeDocBytes+1))
	if err != nil {
		return KnowledgeIndexResult{}, fmt.Errorf("read archived document: %w", err)
	}
	if len(data) > maxKnowledgeDocBytes {
		return KnowledgeIndexResult{}, errors.New("archived document exceeds 32 MiB")
	}
	return IndexKnowledgeDocument(ctx, k.KB, doc, data)
}
