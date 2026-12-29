// Package protocolrunner 在独立进程中执行预编译 Go 协议包——部署时通常运行在无网络、
// 无密钥、无平台数据的独立容器中——并通过 Unix Socket 向平台提供调用服务。
// Worker 按内容哈希缓存，因此运行器无需挂载平台数据目录：当运行器未命中某哈希时，
// 平台再首次上传对应二进制文件。
package protocolrunner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/parser"
)

const (
	maxWorker = 64 << 20

	maxInvokeInput = 4 << 20

	defaultMaxCachedWorkers = 32
	defaultMaxCacheBytes    = 256 << 20
)

var hashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// InvokeRequest 表示对已缓存 Worker 发起的一次协议操作请求。
type InvokeRequest struct {
	SHA256     string          `json:"sha256"`
	WorkerMode string          `json:"workerMode,omitempty"`
	TimeoutMs  int64           `json:"timeoutMs"`
	Input      json.RawMessage `json:"input"`
}

type errorResponse struct {
	Error   string `json:"error"`
	Unknown bool   `json:"unknownArtifact,omitempty"`
}

// Server 表示运行器服务端。
type Server struct {
	// Dir 存放 Worker 缓存目录。
	Dir string
	Log *slog.Logger
	// MaxCachedWorkers 和 MaxCacheBytes 限制磁盘上的 Worker 缓存上限；
	// 为 0 时使用 defaultMaxCachedWorkers / defaultMaxCacheBytes。
	MaxCachedWorkers int
	MaxCacheBytes    int64

	cacheMu sync.Mutex
	used    map[string]time.Time
}

func workerFilename(sha string) string {
	if runtime.GOOS == "windows" {
		return sha + ".exe"
	}
	return sha
}

func (s *Server) workerPath(sha string) string {
	return filepath.Join(s.Dir, "workers", workerFilename(sha))
}

func (s *Server) touch(sha string) {
	s.cacheMu.Lock()
	if s.used == nil {
		s.used = map[string]time.Time{}
	}
	s.used[sha] = time.Now()
	s.cacheMu.Unlock()
}

func (s *Server) evict(keepSHA string) {
	maxWorkers := s.MaxCachedWorkers
	if maxWorkers <= 0 {
		maxWorkers = defaultMaxCachedWorkers
	}
	maxBytes := s.MaxCacheBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxCacheBytes
	}
	dir := filepath.Join(s.Dir, "workers")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	type cachedWorker struct {
		sha      string
		path     string
		size     int64
		lastUsed time.Time
	}
	s.cacheMu.Lock()
	var workers []cachedWorker
	var totalBytes int64
	for _, entry := range entries {
		sha := strings.TrimSuffix(entry.Name(), ".exe")
		if entry.IsDir() || !hashPattern.MatchString(sha) {
			continue
		}
		info, statErr := entry.Info()
		if statErr != nil {
			continue
		}
		lastUsed := info.ModTime()
		if ts, ok := s.used[sha]; ok {
			lastUsed = ts
		}
		workers = append(workers, cachedWorker{
			sha:      sha,
			path:     filepath.Join(dir, entry.Name()),
			size:     info.Size(),
			lastUsed: lastUsed,
		})
		totalBytes += info.Size()
	}
	s.cacheMu.Unlock()

	if len(workers) <= maxWorkers && totalBytes <= maxBytes {
		return
	}
	sort.Slice(workers, func(i, j int) bool {
		return workers[i].lastUsed.Before(workers[j].lastUsed)
	})
	remaining := len(workers)
	for _, w := range workers {
		if remaining <= maxWorkers && totalBytes <= maxBytes {
			break
		}
		if w.sha == keepSHA {
			continue
		}
		parser.StopResidentWorkers(w.path)
		if rmErr := os.Remove(w.path); rmErr == nil || os.IsNotExist(rmErr) {
			remaining--
			totalBytes -= w.size
			s.cacheMu.Lock()
			delete(s.used, w.sha)
			s.cacheMu.Unlock()
		}
	}
}

// Handler 提供 /health、/artifacts/{sha256} 和 /invoke 路由。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("PUT /artifacts/{sha}", s.putArtifact)
	mux.HandleFunc("POST /invoke", s.invoke)

	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) putArtifact(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("sha")
	if !hashPattern.MatchString(sha) {
		writeJSON(w, 400, errorResponse{Error: "invalid sha256"})
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxWorker+1))
	if err != nil || len(data) == 0 || len(data) > maxWorker {
		writeJSON(w, 400, errorResponse{Error: "worker must be 1 byte to 64 MiB"})
		return
	}
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != sha {
		writeJSON(w, 400, errorResponse{Error: "worker hash mismatch"})
		return
	}
	dir := filepath.Join(s.Dir, "workers")
	if err = os.MkdirAll(dir, 0o700); err != nil {
		writeJSON(w, 500, errorResponse{Error: err.Error()})
		return
	}
	tmp, err := os.CreateTemp(dir, ".upload-")
	if err == nil {
		_, err = tmp.Write(data)
		err = errors.Join(err, tmp.Chmod(0o700), tmp.Close())
		if err == nil {
			err = os.Rename(tmp.Name(), s.workerPath(sha))
		}
		if err != nil {
			_ = os.Remove(tmp.Name())
		}
	}
	if err != nil {
		writeJSON(w, 500, errorResponse{Error: err.Error()})
		return
	}
	s.touch(sha)
	s.evict(sha)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) invoke(w http.ResponseWriter, r *http.Request) {
	var in InvokeRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, maxInvokeInput)).Decode(&in); err != nil || !hashPattern.MatchString(in.SHA256) {
		writeJSON(w, 400, errorResponse{Error: "invalid invoke request"})
		return
	}
	if _, err := os.Stat(s.workerPath(in.SHA256)); err != nil {
		writeJSON(w, 404, errorResponse{Error: "unknown artifact", Unknown: true})
		return
	}
	s.touch(in.SHA256)
	artifact := map[string]any{"path": filepath.Join("workers", workerFilename(in.SHA256)), "sha256": in.SHA256, "runtime": "go-protocol-v2"}
	if in.WorkerMode != "" {
		artifact["workerMode"] = in.WorkerMode
	}
	config := map[string]any{"artifact": artifact, "timeoutMs": in.TimeoutMs}
	var request any = in.Input
	output, err := parser.ExternalParser{Root: s.Dir, Local: true}.Invoke(r.Context(), config, request)
	if err != nil {
		writeJSON(w, 422, errorResponse{Error: err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(output)
}

func (s *Server) Serve(ctx context.Context, socket string) error {
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return err
	}
	_ = os.Remove(socket)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	// 仅允许与平台进程同属同一 UID 的调用方连接。
	if err = os.Chmod(socket, 0o600); err != nil {
		listener.Close()
		return err
	}
	server := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	if s.Log != nil {
		s.Log.Info("protocol runner listening", "socket", socket)
	}
	err = server.Serve(listener)
	parser.StopResidentWorkers(s.Dir)
	_ = os.Remove(socket)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type Client struct {
	http *http.Client
}

func NewClient(socket string) *Client {
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}, MaxIdleConns: 128, MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second}
	return &Client{http: &http.Client{Transport: transport, Timeout: 5 * time.Minute}}
}

func (c *Client) post(ctx context.Context, path, contentType string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://runner"+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("protocol runner unavailable: %w", err)
	}
	return resp, nil
}

// Invoke 实现 parser.Executor；仅在运行器尚未缓存该哈希时才上传 Worker 二进制。
func (c *Client) Invoke(ctx context.Context, worker func() ([]byte, error), sha, workerMode string, timeout time.Duration, input []byte) ([]byte, error) {
	body, err := json.Marshal(InvokeRequest{SHA256: sha, WorkerMode: workerMode, TimeoutMs: timeout.Milliseconds(), Input: input})
	if err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		resp, err := c.post(ctx, "/invoke", "application/json", body)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode == http.StatusOK {
			return data, nil
		}
		var failure errorResponse
		_ = json.Unmarshal(data, &failure)
		if resp.StatusCode == http.StatusNotFound && failure.Unknown && attempt == 0 {
			binary, err := worker()
			if err != nil {
				return nil, err
			}
			if err = c.upload(ctx, sha, binary); err != nil {
				return nil, err
			}
			continue
		}
		if failure.Error == "" {
			failure.Error = resp.Status
		}
		return nil, errors.New(failure.Error)
	}
	return nil, errors.New("protocol runner did not accept the worker")
}

func (c *Client) upload(ctx context.Context, sha string, binary []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://runner/artifacts/"+sha, bytes.NewReader(binary))
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("protocol runner unavailable: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		var failure errorResponse
		_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&failure)
		return fmt.Errorf("upload worker to protocol runner: %s", failure.Error)
	}
	return nil
}

func (c *Client) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://runner/health", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("protocol runner health: %s", resp.Status)
	}
	return nil
}
