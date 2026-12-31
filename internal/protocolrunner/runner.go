// Package protocolrunner 在独立进程中执行预编译 Go 协议包——部署时通常运行在无网络、
// 无密钥、无平台数据的独立容器中——并通过 Unix Socket 上的 gRPC + Protobuf 向平台提供调用服务。
// Worker 按内容哈希缓存，因此运行器无需挂载平台数据目录：当运行器未命中某哈希时，
// 平台再首次通过客户端流上传对应二进制文件。
package protocolrunner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"iot-platform/internal/parser"
	"iot-platform/internal/protocolrunner/pb"
)

const (
	maxWorker = 64 << 20

	maxInvokeInput  = 4 << 20
	maxInvokeOutput = 2 << 20

	uploadChunkSize      = 256 << 10
	grpcEnvelopeOverhead = 64 << 10
	defaultRPCTimeout    = 5 * time.Minute

	defaultMaxCachedWorkers = 32
	defaultMaxCacheBytes    = 256 << 20
)

var hashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Server 表示运行器 gRPC 服务端。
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

type grpcService struct {
	pb.UnimplementedProtocolRunnerServer
	s *Server
}

// GRPCServer 构造已注册 ProtocolRunner 服务的 gRPC 服务端实例。
func (s *Server) GRPCServer() *grpc.Server {
	srv := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxInvokeInput+grpcEnvelopeOverhead),
		grpc.MaxSendMsgSize(maxInvokeOutput+grpcEnvelopeOverhead),
	)
	pb.RegisterProtocolRunnerServer(srv, &grpcService{s: s})
	return srv
}

func (g *grpcService) Health(context.Context, *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: "ok"}, nil
}

func (g *grpcService) PutArtifact(stream grpc.ClientStreamingServer[pb.PutArtifactChunk, pb.PutArtifactResponse]) error {
	var (
		sha        string
		tmp        *os.File
		tmpPath    string
		totalBytes int64
	)
	hasher := sha256.New()
	cleanupTmp := func() {
		if tmp != nil {
			_ = tmp.Close()
			tmp = nil
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
			tmpPath = ""
		}
	}
	defer cleanupTmp()

	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if sha == "" {
			sha = chunk.GetSha256()
			if !hashPattern.MatchString(sha) {
				return status.Error(codes.InvalidArgument, "invalid sha256")
			}
			dir := filepath.Join(g.s.Dir, "workers")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return status.Error(codes.Internal, err.Error())
			}
			tmp, err = os.CreateTemp(dir, ".upload-")
			if err != nil {
				return status.Error(codes.Internal, err.Error())
			}
			tmpPath = tmp.Name()
		} else if chunk.GetSha256() != "" && chunk.GetSha256() != sha {
			return status.Error(codes.InvalidArgument, "inconsistent sha256 across chunks")
		}
		data := chunk.GetData()
		if len(data) == 0 {
			continue
		}
		totalBytes += int64(len(data))
		if totalBytes > maxWorker {
			return status.Error(codes.InvalidArgument, "worker must be 1 byte to 64 MiB")
		}
		if _, err := tmp.Write(data); err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		_, _ = hasher.Write(data)
	}
	if sha == "" || totalBytes == 0 {
		return status.Error(codes.InvalidArgument, "worker must be 1 byte to 64 MiB")
	}
	if hex.EncodeToString(hasher.Sum(nil)) != sha {
		return status.Error(codes.InvalidArgument, "worker hash mismatch")
	}
	err := errors.Join(tmp.Chmod(0o700), tmp.Close())
	tmp = nil
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	if err := os.Rename(tmpPath, g.s.workerPath(sha)); err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	tmpPath = ""
	g.s.touch(sha)
	g.s.evict(sha)
	return stream.SendAndClose(&pb.PutArtifactResponse{})
}

func (g *grpcService) Invoke(ctx context.Context, req *pb.InvokeRequest) (*pb.InvokeResponse, error) {
	if req == nil || !hashPattern.MatchString(req.GetSha256()) || len(req.GetInput()) == 0 || len(req.GetInput()) > maxInvokeInput || !json.Valid(req.GetInput()) {
		return nil, status.Error(codes.InvalidArgument, "invalid invoke request")
	}
	sha := req.GetSha256()
	if _, err := os.Stat(g.s.workerPath(sha)); err != nil {
		if os.IsNotExist(err) {
			return nil, status.Error(codes.NotFound, "unknown artifact")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	g.s.touch(sha)
	artifact := map[string]any{
		"path":    filepath.Join("workers", workerFilename(sha)),
		"sha256":  sha,
		"runtime": "go-protocol-v2",
	}
	if req.GetWorkerMode() != "" {
		artifact["workerMode"] = req.GetWorkerMode()
	}
	config := map[string]any{"artifact": artifact, "timeoutMs": req.GetTimeoutMs()}
	output, err := parser.ExternalParser{Root: g.s.Dir, Local: true}.Invoke(ctx, config, json.RawMessage(req.GetInput()))
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &pb.InvokeResponse{Output: output}, nil
}

// Serve 在指定 Unix Socket 路径上启动 gRPC 运行器服务，并在 ctx 取消时优雅停机与清理 Socket 文件。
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
		_ = listener.Close()
		return err
	}
	server := s.GRPCServer()
	stopped := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			done := make(chan struct{})
			go func() {
				server.GracefulStop()
				close(done)
			}()
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-done:
			case <-timer.C:
				server.Stop()
			}
		case <-stopped:
		}
	}()
	if s.Log != nil {
		s.Log.Info("protocol runner listening", "socket", socket, "transport", "grpc")
	}
	err = server.Serve(listener)
	close(stopped)
	parser.StopResidentWorkers(s.Dir)
	_ = os.Remove(socket)
	if ctx.Err() != nil && (err == nil || errors.Is(err, grpc.ErrServerStopped)) {
		return nil
	}
	return err
}

// Client 通过 Unix Socket 上的 gRPC 连接调用 protocol-runner。
type Client struct {
	conn    *grpc.ClientConn
	rpc     pb.ProtocolRunnerClient
	initErr error
}

// NewClient 创建指向指定 Unix Socket 的 protocol-runner gRPC 客户端。
// 使用 passthrough 目标搭配自定义 Unix Dialer，以兼容 Linux 路径与 Windows 盘符路径。
func NewClient(socket string) *Client {
	conn, err := grpc.NewClient(
		"passthrough:///runner",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		}),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxInvokeOutput+grpcEnvelopeOverhead),
			grpc.MaxCallSendMsgSize(maxInvokeInput+grpcEnvelopeOverhead),
		),
	)
	if err != nil {
		return &Client{initErr: err}
	}
	return &Client{
		conn: conn,
		rpc:  pb.NewProtocolRunnerClient(conn),
	}
}

// Close 关闭底层 gRPC 连接并释放相关后台协程；可安全重复调用。
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func withDefaultTimeout(ctx context.Context, fallback time.Duration) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, fallback)
}

func unwrapRPCError(err error) error {
	st, ok := status.FromError(err)
	if !ok || st.Code() == codes.Unavailable {
		return fmt.Errorf("protocol runner unavailable: %w", err)
	}
	if st.Message() != "" {
		return errors.New(st.Message())
	}
	return err
}

func wrapRPCError(prefix string, err error) error {
	st, ok := status.FromError(err)
	if !ok || st.Code() == codes.Unavailable {
		return fmt.Errorf("protocol runner unavailable: %w", err)
	}
	return fmt.Errorf("%s: %s", prefix, st.Message())
}

// Invoke 实现 parser.Executor；仅在运行器尚未缓存该哈希时才流式上传 Worker 二进制。
func (c *Client) Invoke(ctx context.Context, worker func() ([]byte, error), sha, workerMode string, timeout time.Duration, input []byte) ([]byte, error) {
	if c.initErr != nil {
		return nil, fmt.Errorf("protocol runner unavailable: %w", c.initErr)
	}
	rpcCtx, cancel := withDefaultTimeout(ctx, defaultRPCTimeout)
	defer cancel()

	req := &pb.InvokeRequest{
		Sha256:     sha,
		WorkerMode: workerMode,
		TimeoutMs:  timeout.Milliseconds(),
		Input:      input,
	}
	for attempt := 0; attempt < 2; attempt++ {
		resp, err := c.rpc.Invoke(rpcCtx, req)
		if err == nil {
			return resp.GetOutput(), nil
		}
		st, ok := status.FromError(err)
		if ok && st.Code() == codes.NotFound && attempt == 0 {
			binary, loadErr := worker()
			if loadErr != nil {
				return nil, loadErr
			}
			if uploadErr := c.upload(rpcCtx, sha, binary); uploadErr != nil {
				return nil, uploadErr
			}
			continue
		}
		return nil, unwrapRPCError(err)
	}
	return nil, errors.New("protocol runner did not accept the worker")
}

func (c *Client) upload(ctx context.Context, sha string, binary []byte) error {
	stream, err := c.rpc.PutArtifact(ctx)
	if err != nil {
		return wrapRPCError("upload worker to protocol runner", err)
	}
	for offset := 0; offset < len(binary) || offset == 0; {
		end := offset + uploadChunkSize
		if end > len(binary) {
			end = len(binary)
		}
		chunk := &pb.PutArtifactChunk{Data: binary[offset:end]}
		if offset == 0 {
			chunk.Sha256 = sha
		}
		if err := stream.Send(chunk); err != nil {
			if errors.Is(err, io.EOF) {
				// 服务端提前中止流时，需通过 CloseAndRecv 读取真实 gRPC 状态错误。
				break
			}
			return wrapRPCError("upload worker to protocol runner", err)
		}
		if end == len(binary) {
			break
		}
		offset = end
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		return wrapRPCError("upload worker to protocol runner", err)
	}
	return nil
}

// Health 调用运行器 gRPC Health 接口检查存活状态。
func (c *Client) Health(ctx context.Context) error {
	if c.initErr != nil {
		return c.initErr
	}
	resp, err := c.rpc.Health(ctx, &pb.HealthRequest{})
	if err != nil {
		return err
	}
	if resp.GetStatus() != "ok" {
		return fmt.Errorf("protocol runner health: unexpected status %q", resp.GetStatus())
	}
	return nil
}

func (g *grpcService) InvokeBatch(ctx context.Context, req *pb.InvokeBatchRequest) (*pb.InvokeBatchResponse, error) {
	if req == nil || len(req.Payload) == 0 || len(req.Payload) > 500 || req.WorkerMode != parser.WorkerModeServe {
		return nil, status.Error(codes.InvalidArgument, "invalid batch")
	}
	items := make([]json.RawMessage, len(req.Payload))
	for i, b := range req.Payload {
		if !json.Valid(b) {
			return nil, status.Error(codes.InvalidArgument, "invalid batch item")
		}
		items[i] = b
	}
	input, err := json.Marshal(map[string]any{"operation": "decodeBatch", "batch": items})
	if err != nil {
		return nil, err
	}
	res, err := g.Invoke(ctx, &pb.InvokeRequest{Sha256: req.Sha256, TimeoutMs: req.TimeoutMs, WorkerMode: req.WorkerMode, Input: input})
	if err != nil {
		return nil, err
	}
	var out struct {
		Batch []json.RawMessage `json:"batch"`
	}
	if json.Unmarshal(res.Output, &out) != nil || len(out.Batch) != len(items) {
		return nil, status.Error(codes.FailedPrecondition, "invalid batch output")
	}
	resp := &pb.InvokeBatchResponse{}
	for _, b := range out.Batch {
		resp.Output = append(resp.Output, b)
	}
	return resp, nil
}
func (c *Client) InvokeBatch(ctx context.Context, worker func() ([]byte, error), sha, mode string, timeout time.Duration, inputs [][]byte) ([][]byte, error) {
	ctx, cancel := withDefaultTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	req := &pb.InvokeBatchRequest{Sha256: sha, WorkerMode: mode, TimeoutMs: timeout.Milliseconds(), Payload: inputs}
	resp, err := c.rpc.InvokeBatch(ctx, req)
	if status.Code(err) == codes.NotFound {
		b, e := worker()
		if e != nil {
			return nil, e
		}
		if e = c.upload(ctx, sha, b); e != nil {
			return nil, e
		}
		resp, err = c.rpc.InvokeBatch(ctx, req)
	}
	if err != nil {
		return nil, unwrapRPCError(err)
	}
	return resp.Output, nil
}
