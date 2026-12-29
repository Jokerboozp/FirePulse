package embedding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"
)

// Reranker 通过 /v1/rerank 接口（随装 llama.cpp Reranker 或 Jina/Cohere 兼容 API）
// 调用交叉编码器对候选片段按问题相关性打分。
type Reranker struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

// NewReranker 仅接受随装服务（IOT_LOCAL_AI_HOSTS）或外部 HTTPS API。
func NewReranker(baseURL string, timeout time.Duration) (*Reranker, error) {
	baseURL, _, transport, ok := resolveServiceEndpoint(baseURL)
	if !ok {
		return nil, errors.New("rerank URL must be the bundled rerank service or an HTTPS API")
	}
	if timeout <= 0 {
		timeout = 8 * time.Second
	}
	return &Reranker{baseURL: baseURL, http: &http.Client{Timeout: timeout, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return errors.New("rerank service redirects are not followed")
	}}}, nil
}

// SetAPIKey 为外部重排 API 配置可选 Bearer 令牌。
func (r *Reranker) SetAPIKey(apiKey string) {
	r.apiKey = strings.TrimSpace(apiKey)
}

// Rerank 按输入文档顺序返回每篇文档在 [0, 1] 区间内的相关性得分。
func (r *Reranker) Rerank(ctx context.Context, query string, documents []string) ([]float64, error) {
	body, err := json.Marshal(map[string]any{"model": "reranker", "query": query, "documents": documents})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.baseURL+"/v1/rerank", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}
	resp, err := r.http.Do(req)
	if err != nil {
		return nil, errors.New("rerank service unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("rerank service returned HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		Results []struct {
			Index int     `json:"index"`
			Score float64 `json:"relevance_score"`
		} `json:"results"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&parsed); err != nil {
		return nil, errors.New("rerank service returned invalid JSON")
	}
	scores := make([]float64, len(documents))
	seen := make([]bool, len(documents))
	needsSigmoid := false
	for _, item := range parsed.Results {
		if item.Index < 0 || item.Index >= len(documents) || seen[item.Index] || math.IsNaN(item.Score) || math.IsInf(item.Score, 0) {
			return nil, errors.New("rerank service returned invalid results")
		}
		if item.Score < 0 || item.Score > 1 {
			needsSigmoid = true
		}
		scores[item.Index], seen[item.Index] = item.Score, true
	}
	for _, ok := range seen {
		if !ok {
			return nil, errors.New("rerank service did not score every document")
		}
	}
	if needsSigmoid {
		// 对返回原始 logits 的交叉编码器整批做 Sigmoid 归一化，既保留相对顺序，
		// 又不扭曲 Jina/Cohere/SiliconFlow/BGE 等 API 已归一化到 [0, 1] 的概率值。
		for i, score := range scores {
			scores[i] = 1 / (1 + math.Exp(-score))
		}
	}
	return scores, nil
}
