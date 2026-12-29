package knowledge

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"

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
	// Scope conditions are identical for the empty check, semantic and lexical
	// retrieval. An empty authorized index does not need an embedding API call.
	versionLiteral := "'" + strings.ReplaceAll(version, "'", "''") + "'"
	where := fmt.Sprintf(`version_id=%s AND tenant_id=$1 AND ($2='' OR workflow_id=$2) AND (cardinality($3::text[])=0 OR lower(product_id)=ANY($3::text[])) AND (cardinality($4::text[])=0 OR lower(category)=ANY($4::text[])) AND tags @> $5::text[] AND EXISTS(SELECT 1 FROM ai_knowledge_doc d WHERE d.id=ai_knowledge_chunk.document_id AND d.tenant_id=ai_knowledge_chunk.tenant_id AND d.workflow_id=ai_knowledge_chunk.workflow_id AND d.status<>'DELETING')`, versionLiteral)
	args := []any{input.TenantID, input.WorkflowID, normalizedValues(input.ProductIDs), normalizedValues(input.Categories), normalizedValues(input.Tags)}
	var searchable bool
	if err = p.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM ai_knowledge_chunk WHERE `+where+`)`, args...).Scan(&searchable); err != nil {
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

	// A slow or failing vector service must not stall or fail every AI run;
	// retrieval then continues on pg_bigm full-text search alone.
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
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SET LOCAL hnsw.iterative_scan='strict_order'`); err != nil {
		return nil, err
	}
	hits, err := queryKnowledgeHits(ctx, tx, query, args...)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return p.rerank(ctx, input.Question, hits, limit), nil
}

func (p *Postgres) hasPGExtension(ctx context.Context, name string) bool {
	if p.pool == nil {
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
	if err := p.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname=$1)`, name).Scan(&installed); err != nil {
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

// extractSearchTerms splits a natural-language query into up to maxTerms
// deduplicated lexical tokens. For contiguous CJK runs of >= 4 runes without
// spaces, overlapping 2-rune and 3-rune n-grams are also emitted so Chinese
// queries achieve strong pg_bigm lexical recall.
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
		// Extract contiguous CJK runs (and any separate non-CJK segments in
		// mixed tokens such as "E01消防水泵压力异常").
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
	// Emit CJK n-grams in balanced passes across all long CJK runs:
	// 1) stride-2 bigrams (full-query coverage),
	// 2) odd-offset overlapping bigrams (catches shifted word boundaries),
	// 3) overlapping 3-rune n-grams.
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

// buildLexicalMatchSQL returns the WHERE predicate, score expression, and ORDER BY
// expression for matching any of termCount parameters starting at firstParamIdx.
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

// buildHybridRRFQuery constructs a single read-only CTE SQL query that fuses
// pgvector HNSW semantic recall and pg_bigm full-text recall via Reciprocal
// Rank Fusion (1/(60+r_sem) + 1/(60+r_lex)) directly inside PostgreSQL.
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

// Reranking runs a cross-encoder on CPU; 600 runes covers a full 500-rune
// semantic chunk without truncating the tail of the passage.
const (
	rerankCandidates    = 10
	rerankMaxCandidates = 20
	rerankPassageRunes  = 600
)

func rerankPool(limit int) int { return min(max(limit, rerankCandidates), rerankMaxCandidates) }

// rerank orders hits by the cross-encoder's relevance and returns the best
// limit; without a reranker, or when it fails, the incoming order is kept.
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

// queryEmbeddingTimeout bounds the vector service call of one search.
const queryEmbeddingTimeout = 10 * time.Second

// keywordSearch falls back to pg_bigm full-text search (or ILIKE when pg_bigm
// is unavailable) when the embedding service is down.
func (p *Postgres) keywordSearch(ctx context.Context, question, where string, args []any, poolLimit, limit int, minScore float64, useBigm bool) ([]ports.KnowledgeHit, error) {
	fields := `document_id,chunk_id,workflow_id,product_id,category,tags,content,chunk_index,start_char,end_char,character_count,overlap_chars,(SELECT d.filename FROM ai_knowledge_doc d WHERE d.id=ai_knowledge_chunk.document_id AND d.tenant_id=ai_knowledge_chunk.tenant_id)`
	terms := extractSearchTerms(question, maxLexicalSearchTerms)
	lexicalPred, lexicalScore, lexicalOrder := buildLexicalMatchSQL(useBigm, 6, 9, len(terms))
	query := `SELECT ` + fields + `,` + lexicalScore + ` AS score FROM ai_knowledge_chunk WHERE ` + where + ` AND ` + lexicalPred + ` AND (` + lexicalScore + `) >= $7 ORDER BY ` + lexicalOrder + ` LIMIT $8`
	args = append(args, question, minScore, poolLimit)
	for _, term := range terms {
		args = append(args, term)
	}
	hits, err := queryKnowledgeHits(ctx, p.pool, query, args...)
	if err != nil {
		return nil, err
	}
	for i := range hits {
		hits[i].KeywordOnly = true
	}
	return p.rerank(ctx, question, hits, limit), nil
}

type knowledgeQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func queryKnowledgeHits(ctx context.Context, q knowledgeQuerier, query string, args ...any) ([]ports.KnowledgeHit, error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ports.KnowledgeHit{}
	for rows.Next() {
		var hit ports.KnowledgeHit
		if err = rows.Scan(&hit.DocumentID, &hit.ChunkID, &hit.WorkflowID, &hit.ProductID, &hit.Category, &hit.Tags, &hit.Content, &hit.ChunkIndex, &hit.StartChar, &hit.EndChar, &hit.CharacterCount, &hit.OverlapChars, &hit.Filename, &hit.Score); err != nil {
			return nil, err
		}
		out = append(out, hit)
	}
	return out, rows.Err()
}
