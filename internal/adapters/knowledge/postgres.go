package knowledge

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"

	"gorm.io/gorm"

	"iot-platform/internal/adapters/embedding"
	"iot-platform/internal/adapters/postgres"
	"iot-platform/internal/idgen"
	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

var ErrKnowledgeIndexStale = errors.New("嵌入模型已变更，需要重建知识库索引")

const knowledgeVersionLock int64 = 728194604

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func isNoRows(err error) bool {
	return errors.Is(err, sql.ErrNoRows) || errors.Is(err, gorm.ErrRecordNotFound)
}

// PostgresOptions 描述向量空间参数及预处理方式。刻意不包含 API 密钥，
// 避免轮换凭据导致已有向量失效。
type PostgresOptions struct {
	Provider       string
	Dimensions     int
	Preprocessing  string
	ExpectedConfig *ports.EmbeddingConfig
	// 可选的密钥加解密回调，确保即使在纯环境变量首次部署时，
	// __embedding_active__ 中的 API Key 也能保持加密存储。
	EncryptSecret func(string) (string, error)
	DecryptSecret func(string) (string, error)
	// Reranker 非空时用于对最优候选重排；失败或超时则保留混合检索原序。
	Reranker *embedding.Reranker
}

// Postgres 复用平台仓储的 GORM 连接，本身不持有数据库生命周期或文档原文。
// 重建索引会写入独立版本，待全部文档写入成功后才原子切换激活。
type Postgres struct {
	db                    *gorm.DB
	embedder              ports.Embedder
	options               PostgresOptions
	signature             string
	mu                    sync.Mutex
	pending               string
	readID                string
	activeConfigPersisted bool
	extMu                 sync.Mutex
	bigmChecked           bool
	hasBigm               bool
}

var (
	_ ports.KnowledgeBase            = (*Postgres)(nil)
	_ ports.FilteredKnowledgeBase    = (*Postgres)(nil)
	_ ports.BatchKnowledgeBase       = (*Postgres)(nil)
	_ ports.KnowledgeDocumentManager = (*Postgres)(nil)
	_ ports.RebuildableKnowledgeBase = (*Postgres)(nil)
)

func NewPostgres(db *gorm.DB, embedder ports.Embedder, options PostgresOptions) *Postgres {
	if options.ExpectedConfig != nil {
		cfg := *options.ExpectedConfig
		options.ExpectedConfig = &cfg
	}
	if options.Dimensions <= 0 {
		options.Dimensions = 1024
	}
	if options.Preprocessing == "" {
		options.Preprocessing = "eino-semantic/chunk500-overlap80/v2"
	}
	modelName := ""
	if embedder != nil {
		modelName = embedder.Model()
		if identified, ok := embedder.(interface{ Signature() string }); ok {
			options.Preprocessing += "\nembedding-signature=" + identified.Signature()
		}
	}
	descriptor := strings.Join([]string{options.Provider, modelName, strconv.Itoa(options.Dimensions), options.Preprocessing}, "\x00")
	sum := sha256.Sum256([]byte(descriptor))
	return &Postgres{db: db, embedder: embedder, options: options, signature: hex.EncodeToString(sum[:])}
}

func (p *Postgres) EmbeddingModel() string {
	if p.embedder == nil {
		return ""
	}
	return p.embedder.Model()
}

func (p *Postgres) configured() error {
	if p.db == nil {
		return errors.New("knowledge PostgreSQL db is not configured")
	}
	// pgvector HNSW 对单精度向量最高支持 2000 维。
	if p.options.Dimensions < 1 || p.options.Dimensions > 2000 {
		return errors.New("knowledge embedding dimensions must be between 1 and 2000")
	}
	return nil
}

func (p *Postgres) Index(ctx context.Context, tenant, product, id string, data []byte) error {
	return p.IndexKnowledge(ctx, ports.KnowledgeIndexInput{TenantID: tenant, ProductID: product, DocumentID: id, ChunkID: id, Content: data})
}

func (p *Postgres) IndexKnowledge(ctx context.Context, input ports.KnowledgeIndexInput) error {
	return p.indexBatch(ctx, []ports.KnowledgeIndexInput{input}, false)
}

func (p *Postgres) IndexKnowledgeBatch(ctx context.Context, inputs []ports.KnowledgeIndexInput) error {
	return p.indexBatch(ctx, inputs, true)
}

func (p *Postgres) withVersionTx(ctx context.Context, fn func(tx *gorm.DB) error) error {
	return p.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`SELECT pg_advisory_xact_lock($1)`, knowledgeVersionLock).Error; err != nil {
			return err
		}
		return fn(tx)
	})
}

func (p *Postgres) indexBatch(ctx context.Context, inputs []ports.KnowledgeIndexInput, replace bool) error {
	if len(inputs) == 0 {
		return nil
	}
	if err := p.configured(); err != nil {
		return err
	}
	first := inputs[0]
	texts := make([]string, len(inputs))
	seen := make(map[string]bool, len(inputs))
	for i, input := range inputs {
		if strings.TrimSpace(input.TenantID) == "" || strings.TrimSpace(input.DocumentID) == "" || strings.TrimSpace(input.ChunkID) == "" || strings.TrimSpace(string(input.Content)) == "" {
			return errors.New("knowledge tenant, document, chunk and content are required")
		}
		if input.TenantID != first.TenantID || input.WorkflowID != first.WorkflowID || input.DocumentID != first.DocumentID {
			return errors.New("knowledge batch must contain exactly one scoped document")
		}
		if seen[input.ChunkID] {
			return errors.New("knowledge batch contains duplicate chunk IDs")
		}
		seen[input.ChunkID] = true
		texts[i] = string(input.Content)
	}
	var vectors [][]float32
	if p.embedder != nil {
		var embedErr error
		vectors, embedErr = p.embedder.Embed(ctx, texts, ports.EmbedDocument)
		if embedErr == nil {
			embedErr = validateVectors(vectors, len(inputs), p.options.Dimensions)
		}
		if embedErr != nil {
			p.mu.Lock()
			rebuilding := p.pending != ""
			p.mu.Unlock()
			// 显式向量索引重建必须直接报错；常规文档上传在未部署可选 Embedding 服务时
			// 降级为纯文本入库（embedding 为 NULL），保证 pg_bigm 关键词检索仍可用。
			if rebuilding || ctx.Err() != nil {
				return fmt.Errorf("knowledge embedding: %w", embedErr)
			}
			vectors = nil
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var versionID string
	err := p.withVersionTx(ctx, func(tx *gorm.DB) error {
		// 同时锁定文档元数据行与索引版本。删除文档会级联清理各版本分片，
		// 避免滞后完成的后台 Embedding 请求让已删除文档重新出现。
		var documentPresent bool
		err := tx.Raw(`SELECT true FROM ai_knowledge_doc WHERE tenant_id=$1 AND workflow_id=$2 AND id=$3 AND status<>'DELETING' FOR KEY SHARE`, first.TenantID, first.WorkflowID, first.DocumentID).Row().Scan(&documentPresent)
		if isNoRows(err) {
			return model.ErrNotFound
		}
		if err != nil {
			return err
		}
		versionID, err = p.writeVersion(ctx, tx)
		if err != nil {
			return err
		}
		if replace {
			if err = tx.Exec(`DELETE FROM ai_knowledge_chunk WHERE version_id=$1 AND tenant_id=$2 AND workflow_id=$3 AND document_id=$4`, versionID, first.TenantID, first.WorkflowID, first.DocumentID).Error; err != nil {
				return err
			}
		}
		const upsertChunkSQL = `INSERT INTO ai_knowledge_chunk(version_id,tenant_id,workflow_id,document_id,chunk_id,product_id,category,tags,chunk_index,start_char,end_char,character_count,overlap_chars,content,dimensions,embedding)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::public.vector)
			ON CONFLICT(version_id,tenant_id,workflow_id,document_id,chunk_id) DO UPDATE SET product_id=excluded.product_id,category=excluded.category,tags=excluded.tags,chunk_index=excluded.chunk_index,start_char=excluded.start_char,end_char=excluded.end_char,character_count=excluded.character_count,overlap_chars=excluded.overlap_chars,content=excluded.content,dimensions=excluded.dimensions,embedding=excluded.embedding`
		for i, input := range inputs {
			count := len([]rune(texts[i]))
			if input.CharacterCount > 0 && input.CharacterCount != count {
				return errors.New("knowledge chunk character count does not match its content")
			}
			start, end := input.StartChar, input.EndChar
			if end == 0 && start == 0 {
				end = count
			}
			if start < 0 || end-start != count || input.OverlapChars < 0 || input.OverlapChars > count {
				return errors.New("knowledge chunk has invalid character positions")
			}
			var vec any
			if len(vectors) > i {
				vec = vectorLiteral(vectors[i])
			}
			if err = tx.Exec(upsertChunkSQL,
				versionID, input.TenantID, input.WorkflowID, input.DocumentID, input.ChunkID, strings.TrimSpace(input.ProductID), strings.TrimSpace(input.Category), postgres.TextArray(normalizedValues(input.Tags)), max(input.ChunkIndex, 1), start, end, count, input.OverlapChars, texts[i], p.options.Dimensions, vec,
			).Error; err != nil {
				return fmt.Errorf("write knowledge chunk: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if p.pending == "" {
		p.readID = versionID
	}
	ports.ReportKnowledgeIndexProgress(ctx, len(inputs), len(inputs))
	return nil
}

func (p *Postgres) writeVersion(ctx context.Context, tx *gorm.DB) (string, error) {
	if p.pending != "" {
		var signature, status string
		err := tx.WithContext(ctx).Raw(`SELECT signature,status FROM ai_knowledge_index_version WHERE id=$1 FOR UPDATE`, p.pending).Row().Scan(&signature, &status)
		if err != nil {
			return "", err
		}
		if signature != p.signature || status != "building" {
			return "", ErrKnowledgeIndexStale
		}
		return p.pending, nil
	}
	var id, signature string
	err := tx.WithContext(ctx).Raw(`SELECT id,signature FROM ai_knowledge_index_version WHERE status='active' FOR UPDATE`).Row().Scan(&id, &signature)
	if isNoRows(err) {
		return p.createVersion(ctx, tx, "active")
	}
	if err != nil {
		return "", err
	}
	if signature != p.signature {
		return "", ErrKnowledgeIndexStale
	}
	return id, nil
}

func (p *Postgres) createVersion(ctx context.Context, tx *gorm.DB, status string) (string, error) {
	id := idgen.NewString()
	if err := tx.WithContext(ctx).Exec(`INSERT INTO ai_knowledge_index_version(id,signature,provider,model,dimensions,preprocessing,status,activated_at) VALUES($1,$2,$3,$4,$5,$6,$7,CASE WHEN $7='active' THEN now() END)`,
		id, p.signature, p.options.Provider, p.EmbeddingModel(), p.options.Dimensions, p.options.Preprocessing, status).Error; err != nil {
		return "", err
	}
	// 按版本创建部分表达式索引，使不同模型与维度的向量索引彼此隔离。
	name := quoteIdent("ai_knowledge_hnsw_" + strings.ReplaceAll(id, "-", ""))
	query := fmt.Sprintf(`CREATE INDEX %s ON ai_knowledge_chunk USING hnsw ((embedding::public.vector(%d)) public.vector_cosine_ops) WHERE version_id='%s' AND embedding IS NOT NULL`, name, p.options.Dimensions, id)
	if err := tx.WithContext(ctx).Exec(query).Error; err != nil {
		return "", fmt.Errorf("create knowledge cosine index: %w", err)
	}
	return id, nil
}

const initialRebuildCheckSQL = `SELECT EXISTS(SELECT 1 FROM ai_knowledge_doc WHERE status<>'DELETING' AND (status='INDEXED' OR metadata @> '{"rebuildRequired":true}'::jsonb))`

func (p *Postgres) NeedsRebuild(ctx context.Context) (bool, error) {
	if err := p.configured(); err != nil {
		return false, err
	}
	var id, signature string
	err := p.db.WithContext(ctx).Raw(`SELECT id,signature FROM ai_knowledge_index_version WHERE status='active'`).Row().Scan(&id, &signature)
	if isNoRows(err) {
		var present bool
		// 待处理/失败的上传任务由持久化文档 Worker 负责；仅历史已索引文档需要触发首次全量重建。
		err = p.db.WithContext(ctx).Raw(initialRebuildCheckSQL).Row().Scan(&present)
		return present, err
	}
	if err != nil {
		return false, err
	}
	if signature != p.signature {
		return true, nil
	}
	var missing bool
	err = p.db.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM ai_knowledge_doc d WHERE d.status<>'DELETING' AND (d.status='INDEXED' OR d.metadata @> '{"rebuildRequired":true}'::jsonb) AND NOT EXISTS(SELECT 1 FROM ai_knowledge_chunk c WHERE c.version_id=$1 AND c.tenant_id=d.tenant_id AND c.workflow_id=d.workflow_id AND c.document_id=d.id))`, id).Row().Scan(&missing)
	return missing, err
}

// RebuildDocumentIDs 排除从未对外提供检索的待处理或失败上传文档；
// 已有已索引文档及上次重建失败的文档（含旧版索引迁移文档）均保留在重建集合内。
func (p *Postgres) RebuildDocumentIDs(ctx context.Context) (map[string]bool, error) {
	rows, err := p.db.WithContext(ctx).Raw(`SELECT d.id FROM ai_knowledge_doc d WHERE d.status<>'DELETING' AND (` + rebuildDocumentCondition + `)`).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := map[string]bool{}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		ids[id] = true
	}
	return ids, rows.Err()
}

const rebuildDocumentCondition = `d.status='INDEXED' OR d.metadata @> '{"rebuildRequired":true}'::jsonb OR EXISTS(SELECT 1 FROM ai_knowledge_chunk old_chunk JOIN ai_knowledge_index_version old_version ON old_version.id=old_chunk.version_id AND old_version.status='active' WHERE old_chunk.document_id=d.id AND old_chunk.tenant_id=d.tenant_id AND old_chunk.workflow_id=d.workflow_id)`

// ResetIndex 开启一个新的替换版本，期间线上活跃版本保持不受影响。
// 调用方须通过 KnowledgeReindexStore 的锁串行化整个重建流程。
func (p *Postgres) ResetIndex(ctx context.Context) error {
	if err := p.configured(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var id string
	err := p.withVersionTx(ctx, func(tx *gorm.DB) error {
		// 重启或重试的重建任务会覆盖未完成的旧尝试：保留模型描述记录供审计，
		// 但其从未对外服务的部分分片与索引无需在每次重试后持续堆积。
		if err := tx.Exec(`UPDATE ai_knowledge_index_version SET status='failed' WHERE status='building'`).Error; err != nil {
			return err
		}
		if err := tx.Exec(`DELETE FROM ai_knowledge_chunk c USING ai_knowledge_index_version v WHERE c.version_id=v.id AND v.status='failed'`).Error; err != nil {
			return err
		}
		failedIDs, err := listIndexVersionIDs(ctx, tx, "failed")
		if err != nil {
			return err
		}
		if err = dropIndexVersions(ctx, tx, failedIDs); err != nil {
			return err
		}
		if err = p.cleanupRetiredVersions(ctx, tx); err != nil {
			return err
		}
		id, err = p.createVersion(ctx, tx, "building")
		return err
	})
	if err != nil {
		return err
	}
	p.pending = id
	return nil
}

func listIndexVersionIDs(ctx context.Context, tx *gorm.DB, status string) ([]string, error) {
	rows, err := tx.WithContext(ctx).Raw(`SELECT id FROM ai_knowledge_index_version WHERE status=$1`, status).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		if parseErr := idgen.Parse(id); parseErr != nil {
			return nil, errors.New("knowledge index version has an invalid identifier")
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func dropIndexVersions(ctx context.Context, tx *gorm.DB, ids []string) error {
	for _, id := range ids {
		indexName := quoteIdent("ai_knowledge_hnsw_" + strings.ReplaceAll(id, "-", ""))
		if err := tx.WithContext(ctx).Exec(`DROP INDEX IF EXISTS ` + indexName).Error; err != nil {
			return err
		}
	}
	return nil
}

// cleanupRetiredVersions 清理已退役索引版本的分片、部分 HNSW 索引与版本记录，
// 防止切换 Embedding 模型后长期残留冗余索引与向量。
func (p *Postgres) cleanupRetiredVersions(ctx context.Context, tx *gorm.DB) error {
	retiredIDs, err := listIndexVersionIDs(ctx, tx, "retired")
	if err != nil || len(retiredIDs) == 0 {
		return err
	}
	if err = tx.WithContext(ctx).Exec(`DELETE FROM ai_knowledge_chunk WHERE version_id = ANY($1::text[])`, postgres.TextArray(retiredIDs)).Error; err != nil {
		return err
	}
	if err = dropIndexVersions(ctx, tx, retiredIDs); err != nil {
		return err
	}
	return tx.WithContext(ctx).Exec(`DELETE FROM ai_knowledge_index_version WHERE id = ANY($1::text[])`, postgres.TextArray(retiredIDs)).Error
}

// ActivateIndex 原子激活已构建完成的索引版本，并清理退役版本及其分片和部分 HNSW 索引。
func (p *Postgres) ActivateIndex(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending == "" {
		return nil
	}
	err := p.withVersionTx(ctx, func(tx *gorm.DB) error {
		if err := p.checkExpectedConfig(ctx, tx); err != nil {
			return err
		}
		var missing int
		if err := tx.Raw(`SELECT count(*) FROM ai_knowledge_doc d WHERE d.status<>'DELETING' AND (`+rebuildDocumentCondition+`) AND NOT EXISTS(SELECT 1 FROM ai_knowledge_chunk c WHERE c.version_id=$1 AND c.tenant_id=d.tenant_id AND c.workflow_id=d.workflow_id AND c.document_id=d.id)`, p.pending).Row().Scan(&missing); err != nil {
			return err
		}
		if missing > 0 {
			return fmt.Errorf("knowledge replacement is incomplete: %d documents missing", missing)
		}
		if err := tx.Exec(`UPDATE ai_knowledge_index_version SET status='retired' WHERE status='active'`).Error; err != nil {
			return err
		}
		res := tx.Exec(`UPDATE ai_knowledge_index_version SET status='active',activated_at=now() WHERE id=$1 AND signature=$2 AND status='building'`, p.pending, p.signature)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return ErrKnowledgeIndexStale
		}
		if err := p.persistActiveConfig(ctx, tx); err != nil {
			return err
		}
		return p.cleanupRetiredVersions(ctx, tx)
	})
	if err != nil {
		return err
	}
	p.readID, p.pending = p.pending, ""
	p.activeConfigPersisted = p.options.ExpectedConfig != nil
	return nil
}

func (p *Postgres) checkExpectedConfig(ctx context.Context, tx *gorm.DB) error {
	if p.options.ExpectedConfig == nil {
		return nil
	}
	var raw []byte
	err := tx.WithContext(ctx).Raw(`SELECT config FROM ai_model_config WHERE id='__embedding__' AND enabled=true`).Row().Scan(&raw)
	if isNoRows(err) {
		// 纯环境变量首次部署时尚未落库目标配置，直接放行。
		return nil
	}
	if err != nil {
		return err
	}
	var cfg ports.EmbeddingConfig
	if err = json.Unmarshal(raw, &cfg); err != nil {
		return errors.New("stored embedding configuration is invalid")
	}
	expected := *p.options.ExpectedConfig
	if strings.HasPrefix(cfg.APIKey, "enc:v1:") {
		if p.options.DecryptSecret != nil {
			plain, decErr := p.options.DecryptSecret(cfg.APIKey)
			if decErr != nil {
				return errors.New("stored embedding configuration is invalid")
			}
			cfg.APIKey = plain
		} else {
			if (cfg.APIKey != "") != (expected.APIKey != "") {
				return errors.New("embedding configuration changed during rebuild")
			}
			cfg.APIKey = ""
			expected.APIKey = ""
		}
	}
	if cfg != expected {
		return errors.New("embedding configuration changed during rebuild")
	}
	return nil
}

func (p *Postgres) persistActiveConfig(ctx context.Context, tx *gorm.DB) error {
	if p.options.ExpectedConfig == nil {
		return nil
	}
	cfg := *p.options.ExpectedConfig
	if cfg.APIKey != "" && !strings.HasPrefix(cfg.APIKey, "enc:v1:") {
		if p.options.EncryptSecret != nil {
			enc, err := p.options.EncryptSecret(cfg.APIKey)
			if err != nil {
				return err
			}
			cfg.APIKey = enc
		} else {
			// 复用目标配置 __embedding__ 中已加密的 API Key（若存在），
			// 确保 __embedding_active__ 永不存储明文密钥。
			var rawDesired []byte
			if err := tx.WithContext(ctx).Raw(`SELECT config FROM ai_model_config WHERE id='__embedding__' AND enabled=true`).Row().Scan(&rawDesired); err == nil {
				var desired ports.EmbeddingConfig
				if json.Unmarshal(rawDesired, &desired) == nil && strings.HasPrefix(desired.APIKey, "enc:v1:") {
					cfg.APIKey = desired.APIKey
				}
			}
		}
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	return tx.WithContext(ctx).Exec(`INSERT INTO ai_model_config(id,tenant_id,provider,model,config,enabled,updated_at) VALUES('__embedding_active__','__global__','embedding-api',$1,$2,true,now()) ON CONFLICT(id) DO UPDATE SET model=excluded.model,config=excluded.config,enabled=true,updated_at=now()`, cfg.Model, raw).Error
}

// ActiveEmbeddingConfigPersisted 返回是否已完成原子激活落库（而不仅表示支持该能力）：
// 仅变更凭据时同样需要 CAS 校验。
func (p *Postgres) ActiveEmbeddingConfigPersisted() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.activeConfigPersisted
}

// PersistActiveEmbeddingConfig 处理其他副本已激活同空间索引，或同向量空间下仅修改凭据与请求参数的场景。
func (p *Postgres) PersistActiveEmbeddingConfig(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.options.ExpectedConfig == nil {
		return nil
	}
	err := p.withVersionTx(ctx, func(tx *gorm.DB) error {
		if err := p.checkExpectedConfig(ctx, tx); err != nil {
			return err
		}
		var signature string
		err := tx.Raw(`SELECT signature FROM ai_knowledge_index_version WHERE status='active'`).Row().Scan(&signature)
		if err != nil && !isNoRows(err) {
			return err
		}
		// 首个文档入库前尚无活跃向量空间，不存在空间不匹配问题。
		if err == nil && signature != p.signature {
			return ErrKnowledgeIndexStale
		}
		return p.persistActiveConfig(ctx, tx)
	})
	if err != nil {
		return err
	}
	p.activeConfigPersisted = true
	return nil
}

func (p *Postgres) readVersion(ctx context.Context) (string, error) {
	p.mu.Lock()
	cachedID := p.readID
	p.mu.Unlock()

	var id, signature string
	err := p.db.WithContext(ctx).Raw(`SELECT id,signature FROM ai_knowledge_index_version WHERE status='active'`).Row().Scan(&id, &signature)
	if isNoRows(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if signature == p.signature {
		p.mu.Lock()
		p.readID = id
		p.mu.Unlock()
		return id, nil
	}
	if cachedID != "" {
		var present bool
		err = p.db.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM ai_knowledge_index_version WHERE id=$1 AND signature=$2 AND status IN ('active','retired'))`, cachedID, p.signature).Row().Scan(&present)
		if err != nil {
			return "", err
		}
		if present {
			return cachedID, nil
		}
	}
	// 当新配置的替换版本仍在重建或激活配置落库期间，服务可能发生重启。
	// 此时回退到与当前向量空间完全匹配的最近一次已激活快照，绝不读取未完成构建的版本；
	// NeedsRebuild 仍会准确上报当前版本不匹配状态。
	err = p.db.WithContext(ctx).Raw(`SELECT id FROM ai_knowledge_index_version WHERE signature=$1 AND status='retired' ORDER BY activated_at DESC NULLS LAST,created_at DESC LIMIT 1`, p.signature).Row().Scan(&id)
	if err == nil {
		p.mu.Lock()
		p.readID = id
		p.mu.Unlock()
		return id, nil
	}
	if !isNoRows(err) {
		return "", err
	}
	return "", ErrKnowledgeIndexStale
}

func (p *Postgres) ListKnowledgeChunks(ctx context.Context, tenant, documentID string) ([]model.KnowledgeChunk, error) {
	if p.db == nil || strings.TrimSpace(tenant) == "" {
		return nil, errors.New("knowledge PostgreSQL and tenant scope are required")
	}
	version, err := p.readVersion(ctx)
	if err != nil {
		return nil, err
	}
	if version == "" {
		return []model.KnowledgeChunk{}, nil
	}
	rows, err := p.db.WithContext(ctx).Raw(`SELECT document_id,chunk_id,chunk_index,start_char,end_char,character_count,overlap_chars,content,(embedding IS NOT NULL) FROM ai_knowledge_chunk WHERE version_id=$1 AND tenant_id=$2 AND ($3='' OR document_id=$3) AND EXISTS(SELECT 1 FROM ai_knowledge_doc d WHERE d.id=ai_knowledge_chunk.document_id AND d.tenant_id=ai_knowledge_chunk.tenant_id AND d.workflow_id=ai_knowledge_chunk.workflow_id AND d.status<>'DELETING') ORDER BY document_id,chunk_index,chunk_id`, version, tenant, documentID).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.KnowledgeChunk{}
	for rows.Next() {
		var chunk model.KnowledgeChunk
		if err = rows.Scan(&chunk.DocumentID, &chunk.ChunkID, &chunk.Index, &chunk.StartChar, &chunk.EndChar, &chunk.CharacterCount, &chunk.OverlapChars, &chunk.Content, &chunk.Vectorized); err != nil {
			return nil, err
		}
		out = append(out, chunk)
	}
	return out, rows.Err()
}

func (p *Postgres) DeleteKnowledgeDocument(ctx context.Context, tenant, documentID, workflowID string) error {
	if p.db == nil || strings.TrimSpace(tenant) == "" || strings.TrimSpace(documentID) == "" {
		return errors.New("knowledge PostgreSQL, tenant and document are required")
	}
	return p.db.WithContext(ctx).Exec(`DELETE FROM ai_knowledge_chunk WHERE tenant_id=$1 AND document_id=$2 AND ($3='' OR workflow_id=$3)`, tenant, documentID, workflowID).Error
}

func (p *Postgres) Health(ctx context.Context) error {
	if p.db == nil {
		return errors.New("knowledge PostgreSQL db is not configured")
	}
	var ready bool
	err := p.db.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='vector') AND to_regclass('ai_knowledge_chunk') IS NOT NULL`).Row().Scan(&ready)
	if err != nil {
		return err
	}
	if !ready {
		return errors.New("knowledge pgvector schema is not initialized")
	}
	return nil
}

func validateVectors(vectors [][]float32, count, dimensions int) error {
	if len(vectors) != count {
		return fmt.Errorf("embedding API returned %d vectors for %d inputs", len(vectors), count)
	}
	for _, vector := range vectors {
		if len(vector) != dimensions {
			return fmt.Errorf("embedding vector dimension is %d, expected %d", len(vector), dimensions)
		}
		norm := float64(0)
		for _, value := range vector {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return errors.New("embedding API returned a non-finite vector")
			}
			norm += float64(value) * float64(value)
		}
		if norm == 0 {
			return errors.New("embedding API returned a zero vector")
		}
	}
	return nil
}

func vectorLiteral(vector []float32) string {
	var b strings.Builder
	b.Grow(len(vector)*10 + 2)
	b.WriteByte('[')
	var buf [32]byte
	for i, value := range vector {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(strconv.AppendFloat(buf[:0], float64(value), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}

func normalizedValues(values []string) []string {
	set := make(map[string]bool, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		if value != "" {
			set[value] = true
		}
	}
	out := make([]string, 0, len(set))
	for value := range set {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
