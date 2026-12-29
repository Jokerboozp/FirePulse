package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iot-platform/internal/aiprompt"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

type KnowledgeFactory func(ports.EmbeddingConfig) (ports.KnowledgeBase, error)

// KnowledgeRuntime 在候选索引重建期间保持查询指向最近一次已完成的向量空间，
// 同时将文档记录表本身作为持久化索引队列使用。
type KnowledgeRuntime struct {
	mu           sync.RWMutex
	config       ports.EmbeddingConfig
	activeConfig ports.EmbeddingConfig
	active       ports.KnowledgeBase
	factory      KnowledgeFactory
	store        ports.EmbeddingConfigStore
	repo         KnowledgeDocuments
	locks        ports.KnowledgeReindexStore
	jobs         ports.KnowledgeDocumentJobs
	archive      ports.Archive
	StatusView   *KnowledgeReindexer
	// wake 用于在上传或配置变更后立即打断空闲退避。
	wake chan struct{}
	log  interface {
		Info(string, ...any)
		Warn(string, ...any)
		Error(string, ...any)
	}
}

func NewKnowledgeRuntime(cfg, activeCfg ports.EmbeddingConfig, factory KnowledgeFactory, store ports.EmbeddingConfigStore, repo KnowledgeDocuments, locks ports.KnowledgeReindexStore, jobs ports.KnowledgeDocumentJobs, archive ports.Archive, log interface {
	Info(string, ...any)
	Warn(string, ...any)
	Error(string, ...any)
}) (*KnowledgeRuntime, error) {
	active, err := factory(activeCfg)
	if err != nil {
		return nil, err
	}
	return &KnowledgeRuntime{config: cfg, activeConfig: activeCfg, active: active, factory: factory, store: store, repo: repo, locks: locks, jobs: jobs, archive: archive, log: log, StatusView: &KnowledgeReindexer{}, wake: make(chan struct{}, 1)}, nil
}

func (k *KnowledgeRuntime) CurrentConfig() ports.EmbeddingConfig {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.config
}
func (k *KnowledgeRuntime) current() ports.KnowledgeBase {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.active
}
func (k *KnowledgeRuntime) Configure(ctx context.Context, cfg ports.EmbeddingConfig) error {
	if _, err := k.factory(cfg); err != nil {
		return err
	}
	if k.store != nil {
		if err := k.store.SaveEmbeddingConfig(ctx, cfg, false); err != nil {
			return err
		}
	}
	k.mu.Lock()
	k.config = cfg
	k.mu.Unlock()
	k.Wake()
	return nil
}

// Wake 触发运行时立即检查任务队列，无需等待空闲退避；上传、重试与删除接口会调用它。
func (k *KnowledgeRuntime) Wake() {
	if k.wake == nil {
		return
	}
	select {
	case k.wake <- struct{}{}:
	default:
	}
}

// 有任务时每 2 秒轮询一次，空闲时退避至 30 秒，
// 避免平台空闲期间每个副本频繁查询数据库。
const (
	knowledgeTickBusy = 2 * time.Second
	knowledgeTickIdle = 30 * time.Second
)

func (k *KnowledgeRuntime) Run(ctx context.Context) {
	var nextBuild time.Time
	idle := 0
	rebuildElsewhere := false
	for {
		// 每个周期仅需一次读取即可同时获取已保存配置与当前生效配置。
		if k.store != nil {
			configs, err := k.store.LoadEmbeddingConfigs(ctx)
			if err == nil && configs.HasSaved {
				k.mu.Lock()
				k.config = configs.Saved
				k.mu.Unlock()
			}
			if err == nil && configs.HasActive {
				err = k.applyActiveConfig(ctx, configs.Active)
			}
			if err != nil && ctx.Err() == nil {
				k.log.Warn("refresh active knowledge configuration", "error", err)
			}
		}
		if time.Now().After(nextBuild) {
			err := k.rebuild(ctx)
			switch {
			case errors.Is(err, errRebuildElsewhere):
				// 另一副本正在重建索引；仅首次打印日志，避免每次重试刷屏。
				if !rebuildElsewhere {
					k.log.Info("knowledge index rebuild is running on another replica")
				}
				rebuildElsewhere = true
				nextBuild = time.Now().Add(15 * time.Second)
			case err != nil:
				rebuildElsewhere = false
				k.log.Warn("knowledge index rebuild deferred", "error", err)
				nextBuild = time.Now().Add(15 * time.Second)
			default:
				rebuildElsewhere = false
			}
		}
		// 每个周期连续消费一批队列任务，而不是每轮只处理一份文档。
		worked := false
		for i := range knowledgeDocumentsPerTick {
			// 第一份文档直接复用本周期刚读取的配置。
			processed, err := k.processNextDocument(ctx, i > 0)
			if err != nil && ctx.Err() == nil {
				k.log.Warn("knowledge document job failed", "error", err)
			}
			worked = worked || processed
			if !processed || err != nil {
				break
			}
		}
		if worked || rebuildElsewhere {
			idle = 0
		} else {
			idle++
		}
		delay := min(knowledgeTickBusy<<min(idle, 4), knowledgeTickIdle)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-k.wake: // 若未通过 NewKnowledgeRuntime 构造则为 nil（永不就绪）
			timer.Stop()
			idle = 0
		case <-timer.C:
		}
	}
}

func (k *KnowledgeRuntime) rebuild(ctx context.Context) error {
	cfg := k.CurrentConfig()
	k.mu.RLock()
	same := cfg == k.activeConfig
	current := k.active
	k.mu.RUnlock()
	if same {
		if index, ok := current.(ports.RebuildableKnowledgeBase); ok {
			needed, err := index.NeedsRebuild(ctx)
			if err != nil {
				return err
			}
			if !needed {
				// 即使索引为空也持久化初始环境配置，便于后续切换失败时恢复到最近可用向量空间。
				if atomic, ok := current.(interface {
					ActiveEmbeddingConfigPersisted() bool
					PersistActiveEmbeddingConfig(context.Context) error
				}); ok && !atomic.ActiveEmbeddingConfigPersisted() {
					if err := atomic.PersistActiveEmbeddingConfig(ctx); err != nil {
						return err
					}
				}
				k.StatusView.setStatus(func(s *KnowledgeIndexStatus) { *s = KnowledgeIndexStatus{State: "ready"} })
				return nil
			}
		}
	}
	candidate, err := k.factory(cfg)
	if err != nil {
		return err
	}
	index, ok := candidate.(ports.RebuildableKnowledgeBase)
	if !ok {
		return errors.New("knowledge index does not support versioned rebuild")
	}
	reindex := &KnowledgeReindexer{KB: candidate, Repo: k.repo, Store: k.locks, Archive: k.archive, Log: k.log, StatusSink: func(status KnowledgeIndexStatus) {
		k.StatusView.setStatus(func(s *KnowledgeIndexStatus) { *s = status })
	}}
	err = reindex.runOnce(ctx, index)
	if err != nil {
		k.StatusView.setStatus(func(s *KnowledgeIndexStatus) { s.State = "failed"; s.Error = err.Error() })
		return err
	}
	if atomic, ok := candidate.(interface {
		ActiveEmbeddingConfigPersisted() bool
		PersistActiveEmbeddingConfig(context.Context) error
	}); ok {
		if !atomic.ActiveEmbeddingConfigPersisted() {
			if err = atomic.PersistActiveEmbeddingConfig(ctx); err != nil {
				return err
			}
		}
	} else if k.store != nil {
		if err = k.store.SaveEmbeddingConfig(ctx, cfg, true); err != nil {
			return err
		}
	}
	// 此处仅切换已完成的生效索引，较新的期望配置保留给下一轮重建；PostgreSQL 已原子提交索引与配置。
	k.mu.Lock()
	k.active = candidate
	k.activeConfig = cfg
	k.mu.Unlock()
	return nil
}

func (k *KnowledgeRuntime) syncActiveConfig(ctx context.Context) error {
	if k.store == nil {
		return nil
	}
	cfg, found, err := k.store.LoadEmbeddingConfig(ctx, true)
	if err != nil || !found {
		return err
	}
	return k.applyActiveConfig(ctx, cfg)
}

// applyActiveConfig 在目标索引已构建完成时，切换到另一副本记录的生效配置 cfg。
func (k *KnowledgeRuntime) applyActiveConfig(ctx context.Context, cfg ports.EmbeddingConfig) error {
	k.mu.RLock()
	same := cfg == k.activeConfig
	k.mu.RUnlock()
	if same {
		return nil
	}
	candidate, err := k.factory(cfg)
	if err != nil {
		return err
	}
	index, ok := candidate.(ports.RebuildableKnowledgeBase)
	if !ok {
		return errors.New("knowledge index does not support configuration refresh")
	}
	needed, err := index.NeedsRebuild(ctx)
	if err != nil {
		return err
	}
	if needed {
		return errors.New("active knowledge configuration changed; waiting for its completed index")
	}
	k.mu.Lock()
	k.active, k.activeConfig = candidate, cfg
	k.mu.Unlock()
	return nil
}

// knowledgeDocumentsPerTick 限制单轮消费的文档上限，确保排空长队列时仍能及时感知配置变更与重建。
const knowledgeDocumentsPerTick = 20

// processNextDocument 认领并处理一份队列中的文档任务，返回是否成功认领。
// 不同副本上的文档任务可并发运行，共享锁仅用于与全量索引重建互斥。
func (k *KnowledgeRuntime) processNextDocument(ctx context.Context, sync bool) (bool, error) {
	if k.jobs == nil || k.locks == nil {
		return false, nil
	}
	release, locked, err := k.locks.TryKnowledgeDocumentLock(ctx)
	if err != nil || !locked {
		return false, err
	}
	defer release()
	// 等待锁期间可能已有其他副本激活了新模型。
	if sync {
		if err := k.syncActiveConfig(ctx); err != nil {
			return false, err
		}
	}
	doc, found, err := k.jobs.ClaimKnowledgeDocument(ctx)
	if err != nil || !found {
		return false, err
	}
	return true, k.indexClaimedDocument(ctx, doc)
}

func (k *KnowledgeRuntime) indexClaimedDocument(ctx context.Context, doc model.KnowledgeDoc) error {
	if doc.Status == "DELETING" {
		objects, ok := k.archive.(ports.ObjectDeleter)
		if !ok {
			return errors.New("knowledge archive does not support deletion")
		}
		if err := objects.DeleteObject(ctx, doc.ObjectBucket, doc.ObjectKey); err != nil {
			return errors.New("knowledge original cleanup will retry")
		}
		return k.repo.DeleteResource(ctx, doc.TenantID, "knowledge", doc.ID)
	}
	// 在内置 CPU 服务上为大文档生成向量耗时远高于云端 API；
	// 每完成一个批次都会续期租约，因此超时仅会终止真正停滞不前的任务。
	jobCtx, cancel := context.WithTimeout(ctx, knowledgeJobTimeout)
	defer cancel()
	if doc.Metadata == nil {
		doc.Metadata = map[string]any{}
	}
	doc.Metadata["indexStage"] = "embedding"
	progressCtx := ports.WithKnowledgeIndexProgress(jobCtx, func(done, total int) {
		doc.Metadata["indexProgress"] = map[string]int{"done": done, "total": total}
		doc.Metadata["indexLeaseUntil"] = time.Now().Add(5 * time.Minute).UnixMilli()
		if updated, err := k.jobs.UpdateKnowledgeDocument(jobCtx, doc); err != nil || !updated {
			cancel()
		}
	})
	reader, indexErr := k.archive.GetObject(jobCtx, doc.ObjectBucket, doc.ObjectKey)
	var result KnowledgeIndexResult
	if indexErr == nil {
		var data []byte
		data, indexErr = io.ReadAll(io.LimitReader(reader, maxKnowledgeDocBytes+1))
		reader.Close()
		if indexErr == nil && len(data) > maxKnowledgeDocBytes {
			indexErr = errors.New("document exceeds 32 MiB")
		}
		if indexErr == nil {
			result, indexErr = IndexKnowledgeDocument(progressCtx, k.current(), doc, data)
		}
	}
	delete(doc.Metadata, "indexLeaseUntil")
	attempts := metadataInt(doc.Metadata["indexAttempts"])
	switch {
	case indexErr != nil && transientIndexError(indexErr) && attempts < len(knowledgeRetryDelays):
		// 向量服务暂不可达或触发限流：重新入队稍后重试，而非因短暂故障直接判死。
		doc.Status = "UPLOADED"
		doc.Metadata["indexStage"] = "retry_wait"
		doc.Metadata["indexError"] = indexErr.Error()
		doc.Metadata["indexAttempts"] = attempts + 1
		doc.Metadata["indexRetryAt"] = time.Now().Add(knowledgeRetryDelays[attempts]).UnixMilli()
	case indexErr != nil:
		doc.Status = "INDEX_FAILED"
		doc.Metadata["indexStage"] = "failed"
		doc.Metadata["indexError"] = indexErr.Error()
		delete(doc.Metadata, "indexRetryAt")
	default:
		delete(doc.Metadata, "indexAttempts")
		delete(doc.Metadata, "indexRetryAt")
		doc.Status = "INDEXED"
		doc.Metadata["indexStage"] = "ready"
		delete(doc.Metadata, "indexError")
		doc.Metadata["chunks"] = result.Chunks
		doc.Metadata["characters"] = result.Characters
		doc.Metadata["chunking"] = KnowledgeChunkingMetadata()
		doc.Metadata["embeddingModel"] = k.EmbeddingModel()
		doc.Metadata["indexProgress"] = map[string]int{"done": result.Chunks, "total": result.Chunks}
	}
	_, err := k.jobs.UpdateKnowledgeDocument(ctx, doc)
	return err
}

// knowledgeJobTimeout 限制单个文档索引任务的最长执行时间。
const knowledgeJobTimeout = 2 * time.Hour

// knowledgeRetryDelays 控制瞬态故障后的自动重试间隔；重试耗尽后文档标记为永久失败。
var knowledgeRetryDelays = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour}

// transientIndexError 判断是否为向量服务不可达、被限流，或服务过慢导致的超时等瞬态错误。
func transientIndexError(err error) bool {
	var content KnowledgeContentError
	if errors.As(err, &content) {
		return false
	}
	return ports.IsTransient(err) || errors.Is(err, context.DeadlineExceeded)
}

func metadataInt(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	}
	return 0
}

func (k *KnowledgeRuntime) Index(ctx context.Context, t, p, id string, b []byte) error {
	return k.current().Index(ctx, t, p, id, b)
}
func (k *KnowledgeRuntime) Search(ctx context.Context, t, q string, n int) ([]string, error) {
	return k.current().Search(ctx, t, q, n)
}
func (k *KnowledgeRuntime) Health(ctx context.Context) error { return k.current().Health(ctx) }
func (k *KnowledgeRuntime) IndexKnowledge(ctx context.Context, in ports.KnowledgeIndexInput) error {
	kb, ok := k.current().(ports.FilteredKnowledgeBase)
	if !ok {
		return errors.New("knowledge base does not support filtered indexing")
	}
	return kb.IndexKnowledge(ctx, in)
}
func (k *KnowledgeRuntime) IndexKnowledgeBatch(ctx context.Context, in []ports.KnowledgeIndexInput) error {
	kb, ok := k.current().(ports.BatchKnowledgeBase)
	if !ok {
		return errors.New("knowledge base does not support batch indexing")
	}
	return kb.IndexKnowledgeBatch(ctx, in)
}
func (k *KnowledgeRuntime) SearchKnowledge(ctx context.Context, in ports.KnowledgeSearchRequest) ([]ports.KnowledgeHit, error) {
	if strings.TrimSpace(in.WorkflowID) == "" {
		return nil, errors.New("knowledge search requires the workflow the documents are bound to")
	}
	kb, ok := k.current().(ports.FilteredKnowledgeBase)
	if !ok {
		return nil, errors.New("knowledge base does not support filtered search")
	}
	return kb.SearchKnowledge(ctx, in)
}
func (k *KnowledgeRuntime) ListKnowledgeChunks(ctx context.Context, t, id string) ([]model.KnowledgeChunk, error) {
	kb, ok := k.current().(ports.KnowledgeDocumentManager)
	if !ok {
		return nil, errors.New("knowledge base does not support chunk inspection")
	}
	return kb.ListKnowledgeChunks(ctx, t, id)
}
func (k *KnowledgeRuntime) DeleteKnowledgeDocument(ctx context.Context, t, id, w string) error {
	kb, ok := k.current().(ports.KnowledgeDocumentManager)
	if !ok {
		return errors.New("knowledge base does not support document deletion")
	}
	return kb.DeleteKnowledgeDocument(ctx, t, id, w)
}
func (k *KnowledgeRuntime) EmbeddingModel() string {
	if index, ok := k.current().(interface{ EmbeddingModel() string }); ok {
		return index.EmbeddingModel()
	}
	return ""
}

// KnowledgeEvidence 将可溯源的知识摘录格式化为不受信任的输入数据块。
func KnowledgeEvidence(hits []ports.KnowledgeHit, limit int) string {
	out := aiprompt.KnowledgeEvidenceHeader
	used := 0
	for i, h := range hits {
		text := []rune(h.Content)
		if used >= limit {
			break
		}
		if len(text) > limit-used {
			text = text[:limit-used]
		}
		out += fmt.Sprintf("[%d] documentId=%s chunkId=%s filename=%s position=%d:%d score=%.3f\n%s\n", i+1, h.DocumentID, h.ChunkID, h.Filename, h.StartChar, h.EndChar, h.Score, string(text))
		used += len(text)
	}
	return out + aiprompt.KnowledgeEvidenceFooter
}

// AppendKnowledgeEvidence 对完整运行时输入整体做预算控制，而非单独截断各段；
// 保留完整摘录以确保引用标记与 UTF-8 文本有效。
func AppendKnowledgeEvidence(prompt string, hits []ports.KnowledgeHit, maxBytes int) (string, error) {
	encoded, _ := json.Marshal(prompt)
	available := maxBytes - len(encoded) - 2048
	if available < 256 {
		return "", errors.New("AI 输入过长，无法在上下文预算内附带知识证据")
	}
	low, high := 0, min(8000, available/4)
	for low < high {
		middle := (low + high + 1) / 2
		if validateAIInput(prompt+KnowledgeEvidence(hits, middle), maxBytes-1024, 19500) == nil {
			low = middle
		} else {
			high = middle - 1
		}
	}
	if low == 0 {
		return "", errors.New("AI 输入过长，无法在上下文预算内附带知识证据")
	}
	return prompt + KnowledgeEvidence(hits, low), nil
}

// ErrAIInputTooLarge 表示 AI 输入超出字符数或 JSON 体积预算，调用方应缩小输入而非盲目重试。
var ErrAIInputTooLarge = errors.New("AI 输入超过字符或 JSON 请求预算，请缩小范围后重试")

// ValidateAIInput 复用网关的 UTF-16 字符数上限，并为 JSON 请求元数据预留传输空间（转义控制字符计入字节数）。
func ValidateAIInput(prompt string, maxBytes int) error {
	return validateAIInput(prompt, maxBytes, 20000)
}

// WithinAIInputBudget 判断 prompt 是否同时满足 JSON 字节数上限 maxBytes 与 UTF-16 字符数上限 maxUnits，
// 供调用方自行裁剪上下文材料时使用。
func WithinAIInputBudget(prompt string, maxBytes, maxUnits int) bool {
	return validateAIInput(prompt, maxBytes, maxUnits) == nil
}

func validateAIInput(prompt string, maxBytes, maxUnits int) error {
	if !utf8.ValidString(prompt) {
		return errors.New("AI 输入必须为有效 UTF-8")
	}
	units := 0
	for _, r := range prompt {
		units++
		if utf16.IsSurrogate(r) || r > 0xffff {
			units++
		}
	}
	encoded, err := json.Marshal(prompt)
	if err != nil || units > maxUnits || len(encoded) > maxBytes {
		return ErrAIInputTooLarge
	}
	return nil
}
