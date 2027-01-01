package knowledge

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"

	"gorm.io/gorm"

	"iot-platform/internal/adapters/postgres"
	"iot-platform/internal/ports"
)

func (p *Postgres) Search(ctx context.Context, tenant, question string, limit int) ([]string, error) {
	hits, err := p.SearchKnowledge(ctx, ports.KnowledgeSearchRequest{TenantID: tenant, Question: question, Limit: limit})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(hits))
	for _, hit := range hits {
		out = append(out, hit.Content)
	}
	return out, nil
}

func (p *Postgres) SearchKnowledge(ctx context.Context, input ports.KnowledgeSearchRequest) ([]ports.KnowledgeHit, error) {
	if err := p.configured(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(input.TenantID) == "" {
		return nil, errors.New("knowledge tenant scope is required")
	}
	input.Question = ports.BoundKnowledgeQuery(input.Question)
	if input.Question == "" {
		return []ports.KnowledgeHit{}, nil
	}
	version, err := p.readVersion(ctx)
	if err != nil {
		return nil, err
	}
	if version == "" {
		return []ports.KnowledgeHit{}, nil
	}
	// 空集预检、语义检索与词法检索共用完全一致的范围过滤条件；
	// 若授权范围内无分片则直接返回，无需调用 Embedding API。
	versionLiteral := "'" + strings.ReplaceAll(version, "'", "''") + "'"
	where := fmt.Sprintf(`version_id=%s AND tenant_id=$1 AND ($2='' OR workflow_id=$2) AND (cardinality($3::text[])=0 OR lower(product_id)=ANY($3::text[])) AND (cardinality($4::text[])=0 OR lower(category)=ANY($4::text[])) AND (cardinality($5::text[])=0 OR NOT EXISTS(SELECT 1 FROM unnest($5::text[]) AS req_tag WHERE NOT (req_tag = ANY(tags)))) AND EXISTS(SELECT 1 FROM ai_knowledge_doc d WHERE d.id=ai_knowledge_chunk.document_id AND d.tenant_id=ai_knowledge_chunk.tenant_id AND d.workflow_id=ai_knowledge_chunk.workflow_id AND d.status<>'DELETING')`, versionLiteral)
	args := []any{input.TenantID, input.WorkflowID, postgres.TextArray(normalizedValues(input.ProductIDs)), postgres.TextArray(normalizedValues(input.Categories)), postgres.TextArray(normalizedValues(input.Tags))}
	var searchable bool
	if err = p.db.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM ai_knowledge_chunk WHERE `+where+`)`, args...).Row().Scan(&searchable); err != nil {
		return nil, err
	}
	if !searchable {
		return []ports.KnowledgeHit{}, nil
	}
	limit := min(input.Limit, 100)
	if limit <= 0 {
		limit = 5
	}
	poolLimit := rerankPool(limit)
	useBigm := p.hasPGExtension(ctx, "pg_bigm")

	// 向量服务慢或不可用时不得阻塞或导致整次 AI 运行失败，
	// 此时自动降级为仅使用 pg_bigm 全文关键词检索。
	if p.embedder == nil {
		return p.keywordSearch(ctx, input.Question, where, args, poolLimit, limit, input.MinScore, useBigm)
	}
	embedCtx, cancel := context.WithTimeout(ctx, queryEmbeddingTimeout)
	vectors, err := p.embedder.Embed(embedCtx, []string{input.Question}, ports.EmbedQuery)
	cancel()
	if err == nil {
		err = validateVectors(vectors, 1, p.options.Dimensions)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("knowledge query embedding: %w", err)
		}
		return p.keywordSearch(ctx, input.Question, where, args, poolLimit, limit, input.MinScore, useBigm)
	}

	candidateLimit := min(max(limit*5, 30), 500)
	terms := extractSearchTerms(input.Question, maxLexicalSearchTerms)
	query := buildHybridRRFQuery(where, p.options.Dimensions, useBigm, len(terms))
	args = append(args, vectorLiteral(vectors[0]), candidateLimit, input.Question, input.MinScore, poolLimit)
	for _, term := range terms {
		args = append(args, term)
	}
	var hits []ports.KnowledgeHit
	err = p.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`SET LOCAL hnsw.iterative_scan='strict_order'`).Error; err != nil {
			return err
		}
		var qErr error
		hits, qErr = queryKnowledgeHits(ctx, tx, query, args...)
		return qErr
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return p.rerank(ctx, input.Question, hits, limit), nil
}

func (p *Postgres) hasPGExtension(ctx context.Context, name string) bool {
	if p.db == nil {
		return false
	}
	if name == "pg_bigm" {
		p.extMu.Lock()
		checked, installed := p.bigmChecked, p.hasBigm
		p.extMu.Unlock()
		if checked {
			return installed
		}
	}
	var installed bool
	if err := p.db.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname=$1)`, name).Row().Scan(&installed); err != nil {
		return false
	}
	if name == "pg_bigm" {
		p.extMu.Lock()
		p.bigmChecked = true
		p.hasBigm = installed
		p.extMu.Unlock()
	}
	return installed
}

const maxLexicalSearchTerms = 12

// extractSearchTerms 将自然语言问题拆分为最多 maxTerms 个去重词法检索词。
// 对长度不少于 4 个字的连续中文串，额外生成重叠的 2 字与 3 字 n-gram，
// 以提升无空格中文查询在 pg_bigm 下的词法召回率。
func extractSearchTerms(question string, maxTerms int) []string {
	if maxTerms <= 0 {
		maxTerms = maxLexicalSearchTerms
	}
	rawTokens := strings.FieldsFunc(strings.TrimSpace(question), func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsPunct(r) || unicode.IsSymbol(r)
	})
	seen := map[string]struct{}{}
	var terms, shortTerms []string
	var cjkRuns [][]rune
	addTerm := func(tok string) {
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return
		}
		key := strings.ToLower(tok)
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		terms = append(terms, tok)
	}
	for _, tok := range rawTokens {
		tok = strings.TrimSpace(tok)
		if tok == "" {
			continue
		}
		runes := []rune(tok)
		if len(runes) >= 2 {
			addTerm(tok)
		} else {
			key := strings.ToLower(tok)
			if _, dup := seen[key]; !dup {
				seen[key] = struct{}{}
				shortTerms = append(shortTerms, tok)
			}
		}
		// 提取连续汉字片段（以及混合词如“E01消防水泵压力异常”中独立的非汉字片段）。
		for i := 0; i < len(runes); {
			isHan := unicode.Is(unicode.Han, runes[i])
			j := i + 1
			for j < len(runes) && unicode.Is(unicode.Han, runes[j]) == isHan {
				j++
			}
			seg := runes[i:j]
			if i > 0 || j < len(runes) {
				if len(seg) >= 2 {
					addTerm(string(seg))
				}
			}
			if isHan && len(seg) >= 4 {
				cjkRuns = append(cjkRuns, seg)
			}
			i = j
		}
	}
	// 在所有长汉字片段间均衡生成 n-gram：
	// 1) 步长为 2 的二元组（覆盖整句）；
	// 2) 奇数偏移的重叠二元组（捕捉偏移词边界）；
	// 3) 重叠三元组。
	for _, run := range cjkRuns {
		for i := 0; i+2 <= len(run) && len(terms) < maxTerms; i += 2 {
			addTerm(string(run[i : i+2]))
		}
		if len(run)%2 == 1 && len(terms) < maxTerms {
			addTerm(string(run[len(run)-2:]))
		}
	}
	for _, run := range cjkRuns {
		for i := 1; i+2 <= len(run) && len(terms) < maxTerms; i += 2 {
			addTerm(string(run[i : i+2]))
		}
	}
	for _, run := range cjkRuns {
		for i := 0; i+3 <= len(run) && len(terms) < maxTerms; i++ {
			addTerm(string(run[i : i+3]))
		}
	}
	if len(terms) == 0 {
		terms = shortTerms
	}
	if len(terms) == 0 {
		if q := strings.TrimSpace(question); q != "" {
			terms = []string{q}
		}
	}
	if len(terms) > maxTerms {
		terms = terms[:maxTerms]
	}
	return terms
}

// buildLexicalMatchSQL 生成从 firstParamIdx 起共 termCount 个词法参数的 WHERE 谓词、得分表达式与排序表达式。
func buildLexicalMatchSQL(useBigm bool, fullQuestionParamIdx, firstParamIdx, termCount int) (pred, score, order string) {
	if termCount <= 0 {
		if useBigm {
			p := fmt.Sprintf(`content LIKE '%%' || public.likequery($%d) || '%%'`, fullQuestionParamIdx)
			s := fmt.Sprintf(`public.bigm_similarity(content, $%d)::float8`, fullQuestionParamIdx)
			return p, s, s + ` DESC, chunk_index ASC`
		}
		p := fmt.Sprintf(`strpos(lower(content), lower($%d)) > 0`, fullQuestionParamIdx)
		return p, `0.5::float8`, `chunk_index ASC`
	}
	preds := make([]string, 0, termCount)
	cases := make([]string, 0, termCount)
	for i := 0; i < termCount; i++ {
		idx := firstParamIdx + i
		var cond string
		if useBigm {
			cond = fmt.Sprintf(`content LIKE '%%' || public.likequery($%d) || '%%'`, idx)
		} else {
			cond = fmt.Sprintf(`strpos(lower(content), lower($%d)) > 0`, idx)
		}
		preds = append(preds, cond)
		cases = append(cases, fmt.Sprintf(`CASE WHEN %s THEN 1.0 ELSE 0.0 END`, cond))
	}
	pred = "(" + strings.Join(preds, " OR ") + ")"
	matchRatio := fmt.Sprintf(`((%s) / %d.0)`, strings.Join(cases, " + "), termCount)
	if useBigm {
		sim := fmt.Sprintf(`public.bigm_similarity(content, $%d)::float8`, fullQuestionParamIdx)
		score = fmt.Sprintf(`least(1.0, greatest(%s, %s * 0.75))::float8`, sim, matchRatio)
		order = fmt.Sprintf(`%s DESC, %s DESC, chunk_index ASC`, score, sim)
		return pred, score, order
	}
	score = fmt.Sprintf(`%s::float8`, matchRatio)
	order = fmt.Sprintf(`%s DESC, chunk_index ASC`, score)
	return pred, score, order
}

// buildHybridRRFQuery 构造单条只读 CTE SQL，在 PostgreSQL 内直接通过 RRF
// （1/(60+r_sem) + 1/(60+r_lex)）融合 pgvector HNSW 语义召回与 pg_bigm 全文召回。
func buildHybridRRFQuery(where string, dimensions int, useBigm bool, termCount int) string {
	vectorExpr := fmt.Sprintf(`embedding::public.vector(%d) OPERATOR(public.<=>) $6::public.vector(%d)`, dimensions, dimensions)
	lexicalPred, lexicalScore, lexicalOrder := buildLexicalMatchSQL(useBigm, 8, 11, termCount)
	return fmt.Sprintf(`
WITH semantic_hits AS (
	SELECT document_id, chunk_id, workflow_id, product_id, category, tags, content,
	       chunk_index, start_char, end_char, character_count, overlap_chars,
	       greatest(0, least(1, 1 - (%s)))::float8 AS sem_score,
	       row_number() OVER (ORDER BY %s) AS rn
	FROM ai_knowledge_chunk
	WHERE %s AND embedding IS NOT NULL
	ORDER BY %s
	LIMIT $7
),
lexical_hits AS (
	SELECT document_id, chunk_id, workflow_id, product_id, category, tags, content,
	       chunk_index, start_char, end_char, character_count, overlap_chars,
	       %s AS lex_score,
	       row_number() OVER (ORDER BY %s) AS rn
	FROM ai_knowledge_chunk
	WHERE %s AND %s
	ORDER BY %s
	LIMIT $7
)
SELECT
	COALESCE(s.document_id, l.document_id),
	COALESCE(s.chunk_id, l.chunk_id),
	COALESCE(s.workflow_id, l.workflow_id),
	COALESCE(s.product_id, l.product_id),
	COALESCE(s.category, l.category),
	COALESCE(s.tags, l.tags),
	COALESCE(s.content, l.content),
	COALESCE(s.chunk_index, l.chunk_index),
	COALESCE(s.start_char, l.start_char),
	COALESCE(s.end_char, l.end_char),
	COALESCE(s.character_count, l.character_count),
	COALESCE(s.overlap_chars, l.overlap_chars),
	(SELECT d.filename FROM ai_knowledge_doc d WHERE d.id=COALESCE(s.document_id, l.document_id) AND d.tenant_id=$1),
	greatest(COALESCE(s.sem_score, 0), COALESCE(l.lex_score, 0)) AS score
FROM semantic_hits s
FULL OUTER JOIN lexical_hits l
	ON s.workflow_id = l.workflow_id AND s.document_id = l.document_id AND s.chunk_id = l.chunk_id
WHERE greatest(COALESCE(s.sem_score, 0), COALESCE(l.lex_score, 0)) >= $9
ORDER BY (COALESCE(1.0 / (60.0 + s.rn), 0.0) + COALESCE(1.0 / (60.0 + l.rn), 0.0)) DESC, score DESC
LIMIT $10`,
		vectorExpr, vectorExpr, where, vectorExpr,
		lexicalScore, lexicalOrder, where, lexicalPred, lexicalOrder,
	)
}

// Reranker 在 CPU 上运行交叉编码器；600 字符上限可完整覆盖 500 字符语义分片且不截断尾部。
const (
	rerankCandidates    = 10
	rerankMaxCandidates = 20
	rerankPassageRunes  = 600
)

func rerankPool(limit int) int { return min(max(limit, rerankCandidates), rerankMaxCandidates) }

// rerank 使用交叉编码器按相关性重排命中结果并返回前 limit 条；
// 未配置 Reranker 或调用失败时保持原有排序。
func (p *Postgres) rerank(ctx context.Context, question string, hits []ports.KnowledgeHit, limit int) []ports.KnowledgeHit {
	if p.options.Reranker == nil || len(hits) < 2 {
		return hits[:min(limit, len(hits))]
	}
	passages := make([]string, len(hits))
	for i, hit := range hits {
		passages[i] = hit.Content
		if r := []rune(hit.Content); len(r) > rerankPassageRunes {
			passages[i] = string(r[:rerankPassageRunes])
		}
	}
	scores, err := p.options.Reranker.Rerank(ctx, question, passages)
	if err != nil || len(scores) != len(hits) {
		return hits[:min(limit, len(hits))]
	}
	ranked := append([]ports.KnowledgeHit(nil), hits...)
	for i := range ranked {
		ranked[i].Score = scores[i]
	}
	sort.SliceStable(ranked, func(i, j int) bool { return ranked[i].Score > ranked[j].Score })
	return ranked[:min(limit, len(ranked))]
}

// queryEmbeddingTimeout 限制单次检索中向量服务的调用超时。
const queryEmbeddingTimeout = 10 * time.Second

// keywordSearch 在 Embedding 服务不可用时降级为 pg_bigm 全文检索（无 pg_bigm 时使用子串匹配）。
func (p *Postgres) keywordSearch(ctx context.Context, question, where string, args []any, poolLimit, limit int, minScore float64, useBigm bool) ([]ports.KnowledgeHit, error) {
	fields := `document_id,chunk_id,workflow_id,product_id,category,tags,content,chunk_index,start_char,end_char,character_count,overlap_chars,(SELECT d.filename FROM ai_knowledge_doc d WHERE d.id=ai_knowledge_chunk.document_id AND d.tenant_id=ai_knowledge_chunk.tenant_id)`
	terms := extractSearchTerms(question, maxLexicalSearchTerms)
	lexicalPred, lexicalScore, lexicalOrder := buildLexicalMatchSQL(useBigm, 6, 9, len(terms))
	query := `SELECT ` + fields + `,` + lexicalScore + ` AS score FROM ai_knowledge_chunk WHERE ` + where + ` AND ` + lexicalPred + ` AND (` + lexicalScore + `) >= $7 ORDER BY ` + lexicalOrder + ` LIMIT $8`
	args = append(args, question, minScore, poolLimit)
	for _, term := range terms {
		args = append(args, term)
	}
	hits, err := queryKnowledgeHits(ctx, p.db, query, args...)
	if err != nil {
		return nil, err
	}
	for i := range hits {
		hits[i].KeywordOnly = true
	}
	return p.rerank(ctx, question, hits, limit), nil
}

func queryKnowledgeHits(ctx context.Context, db *gorm.DB, query string, args ...any) ([]ports.KnowledgeHit, error) {
	rows, err := db.WithContext(ctx).Raw(query, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ports.KnowledgeHit{}
	for rows.Next() {
		var hit ports.KnowledgeHit
		var tags postgres.TextArray
		var filename sql.NullString
		if err = rows.Scan(&hit.DocumentID, &hit.ChunkID, &hit.WorkflowID, &hit.ProductID, &hit.Category, &tags, &hit.Content, &hit.ChunkIndex, &hit.StartChar, &hit.EndChar, &hit.CharacterCount, &hit.OverlapChars, &filename, &hit.Score); err != nil {
			return nil, err
		}
		hit.Tags = []string(tags)
		hit.Filename = filename.String
		out = append(out, hit)
	}
	return out, rows.Err()
}
