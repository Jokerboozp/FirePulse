package httpapi

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"iot-platform/internal/model"
	"iot-platform/internal/onboarding"
	"net/http"
	"strings"
)

func (s *Server) ingestBatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	d, err := s.onboarding.AuthenticateForIngest(ctx, r.Header.Get("X-Device-Key"), r.Header.Get("X-Device-Secret"))
	if errors.Is(err, onboarding.ErrUnavailable) {
		problem(w, 503, "设备鉴权暂不可用")
		return
	}
	if err != nil {
		problem(w, 401, "设备凭据无效")
		return
	}
	if !s.onboarding.Allow(d.TenantID + "\x00" + d.ID) {
		problem(w, 429, "批次过于频繁")
		return
	}
	const size = 16 << 20
	var reader io.Reader = http.MaxBytesReader(w, r.Body, size)
	switch strings.ToLower(r.Header.Get("Content-Encoding")) {
	case "gzip":
		z, e := gzip.NewReader(reader)
		if e != nil {
			problem(w, 400, "无效 gzip")
			return
		}
		defer z.Close()
		reader = z
	case "", "identity":
	default:
		problem(w, 415, "仅支持 gzip")
		return
	}
	b, err := io.ReadAll(io.LimitReader(reader, size+1))
	if err != nil || len(b) > size {
		problem(w, 413, "批次过大或损坏")
		return
	}
	var items []struct {
		Kind    string          `json:"kind"`
		Payload json.RawMessage `json:"payload"`
	}
	if json.Unmarshal(b, &items) != nil || len(items) < 1 || len(items) > 1000 {
		problem(w, 400, "每批需要 1 至 1000 条报文")
		return
	}
	raws := make([]model.RawMessage, len(items))
	for i, item := range items {
		raws[i], err = onboarding.StandardRaw(d.TenantID, d.ProductID, d.ID, item.Kind, "HTTP", item.Payload)
		if err != nil {
			problem(w, 422, "设备或报文校验失败")
			return
		}
		raws[i].RemoteAddress = r.RemoteAddr
	}
	if err = s.engine.IngestBatch(ctx, raws); err != nil {
		problem(w, 503, "提交未完全确认，请保留原消息 ID 重试")
		return
	}
	write(w, 202, map[string]int{"accepted": len(raws)})
}
