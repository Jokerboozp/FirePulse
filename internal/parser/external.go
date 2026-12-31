package parser

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

// 协议包在独立 Worker 进程中运行，通过逐行 JSON 收发消息。
const GoProtocolParserName = "go_protocol_parser"

const GoProtocolParserVersion = "1.0.0"

const (
	defaultExternalTimeout = 5 * time.Second
	maxExternalTimeout     = 10 * time.Second
	maxExternalArtifact    = 64 << 20
	maxExternalOutput      = 1 << 20
)

// ExternalParser 执行租户提供的已编译协议 Worker。Root 为平台数据目录，
// 产物路径始终相对于该目录解析。
type ExternalParser struct {
	Archive ports.Archive
	Root    string
	// Local 强制在当前进程内执行（即便已安装 Executor），供 protocol-runner 自身使用。
	Local bool
}

// Executor 在另一进程（protocol-runner）中运行 Worker。
// 当运行器尚未缓存对应哈希时，通过 worker 回调获取二进制内容。
type Executor interface {
	Invoke(ctx context.Context, worker func() ([]byte, error), sha256, workerMode string, timeout time.Duration, input []byte) ([]byte, error)
}

var executor struct {
	sync.RWMutex
	current Executor
}

// SetExecutor 将当前进程中所有协议 Worker 的执行路由到 e；传入 nil 则恢复本地执行。
func SetExecutor(e Executor) {
	executor.Lock()
	executor.current = e
	executor.Unlock()
}

func currentExecutor() Executor {
	executor.RLock()
	defer executor.RUnlock()
	return executor.current
}

func (ExternalParser) Name() string    { return GoProtocolParserName }
func (ExternalParser) Version() string { return GoProtocolParserVersion }
func (ExternalParser) Match(Meta) bool { return false }

func (p ExternalParser) Parse(raw model.RawMessage) (*model.StandardMessage, error) {
	return nil, errors.New("go protocol parser requires an uploaded artifact")
}

// ParseWithContext 允许发布校验流程在单次请求或整体校验超时时取消样例 Worker。
func (p ExternalParser) ParseWithContext(parent context.Context, raw model.RawMessage, config map[string]any) (*model.StandardMessage, error) {
	artifact, err := externalArtifact(config)
	if err != nil {
		return nil, err
	}
	if artifact["runtime"] != "go-protocol-v2" {
		return nil, errors.New("protocol runtime must be go-protocol-v2")
	}
	output, err := p.Invoke(parent, config, DecodeRequest(raw))
	if err != nil {
		return nil, err
	}
	return normalizeDecoded(raw, output)
}
func normalizeDecoded(raw model.RawMessage, output []byte) (*model.StandardMessage, error) {
	message, err := decodeExternalMessage(output)
	if err != nil {
		return nil, err
	}
	if message.MessageType == "HEARTBEAT" {
		message.MessageType = model.StateChange
	}
	switch message.MessageType {
	case model.PropertyReport, model.EventReport, model.StateChange, model.AlarmReport, model.CommandReply, model.LogReport:
	default:
		return nil, fmt.Errorf("unsupported external parser messageType %q", message.MessageType)
	}
	// 标准消息 ID 是业务处理的去重键，因此始终基于原始报文 ID 派生。
	// 若直接采信 Worker 返回的常量或设备序号，会导致后续所有消息都被误判为已处理；
	// Worker 提供的 ID 仅作为标签保留。
	expectedID := "msg_" + strings.TrimPrefix(raw.MessageID, "raw_")
	if workerID := strings.TrimSpace(message.MessageID); workerID != "" && workerID != expectedID && workerID != "std_"+raw.MessageID {
		if message.Tags == nil {
			message.Tags = map[string]string{}
		}
		message.Tags["workerMessageId"] = workerID
	}
	message.MessageID = expectedID
	message.RawMessageID = raw.MessageID
	message.TenantID, message.ProductID, message.DeviceID = raw.TenantID, raw.ProductID, raw.DeviceID
	if message.Timestamp == 0 {
		message.Timestamp = raw.ReceivedAt
	}
	if message.Properties == nil {
		message.Properties = map[string]any{}
	}
	if message.Event == nil {
		message.Event = map[string]any{}
	}
	if message.Tags == nil {
		message.Tags = map[string]string{}
	}
	if _, err := model.MessageComponents(message); err != nil {
		return nil, err
	}
	return &message, nil
}

// DecodeRequest 构造单条原始报文的 go-protocol-v2 解码请求。
func DecodeRequest(raw model.RawMessage) map[string]any {
	return map[string]any{"version": 2, "operation": "decode", "raw": raw, "state": raw.Metadata["protocolState"], "now": raw.ReceivedAt}
}

// Invoke 使用协议版本已校验的产物执行一次协议操作；
// 所有操作共享统一的进程、超时、环境变量与输出上限约束。
func (p ExternalParser) Invoke(parent context.Context, config map[string]any, request any) ([]byte, error) {
	artifact, err := externalArtifact(config)
	if err != nil {
		return nil, err
	}
	path, err := p.artifactPath(artifact)
	if err != nil {
		return nil, err
	}
	if _, statErr := os.Stat(path); os.IsNotExist(statErr) && p.Archive != nil {
		if err := p.fetch(parent, path, artifact); err != nil {
			return nil, err
		}
	}
	if err := verifyExternalArtifact(path, artifact); err != nil {
		return nil, err
	}

	timeout := externalTimeout(config)
	if remote := currentExecutor(); remote != nil && !p.Local {
		input, err := json.Marshal(request)
		if err != nil {
			return nil, fmt.Errorf("marshal external parser input: %w", err)
		}
		mode, _ := artifact["workerMode"].(string)
		sha, _ := artifact["sha256"].(string)
		if req, ok := request.(batchRequest); ok {
			if batch, ok := remote.(interface {
				InvokeBatch(context.Context, func() ([]byte, error), string, string, time.Duration, [][]byte) ([][]byte, error)
			}); ok {
				items := make([][]byte, len(req.Batch))
				for i, b := range req.Batch {
					items[i] = b
				}
				outputs, e := batch.InvokeBatch(parent, func() ([]byte, error) { return os.ReadFile(path) }, strings.ToLower(sha), mode, timeout, items)
				if e != nil {
					return nil, e
				}
				result := batchRequest{}
				for _, o := range outputs {
					result.Batch = append(result.Batch, o)
				}
				return json.Marshal(result)
			}
		}
		return remote.Invoke(parent, func() ([]byte, error) { return os.ReadFile(path) }, strings.ToLower(sha), mode, timeout, input)
	}
	if artifact["workerMode"] == WorkerModeServe {
		input, err := json.Marshal(request)
		if err != nil {
			return nil, fmt.Errorf("marshal external parser input: %w", err)
		}
		return residentWorkers.invoke(parent, path+"@"+fmt.Sprint(artifact["sha256"]), path, timeout, input)
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, path)
	cmd.WaitDelay = time.Second
	cmd.Dir = filepath.Dir(path)
	cmd.Env = externalEnvironment()

	input, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("marshal external parser input: %w", err)
	}
	input = append(input, '\n')
	cmd.Stdin = bytes.NewReader(input)
	stdout := &boundedBuffer{limit: maxExternalOutput}
	stderr := &boundedBuffer{limit: 64 << 10, discardOverflow: true}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err = cmd.Run()
	if ctx.Err() == context.DeadlineExceeded {
		return nil, fmt.Errorf("external parser timed out after %s", timeout)
	}
	if stdout.truncated {
		return nil, fmt.Errorf("external parser output exceeds %d bytes", maxExternalOutput)
	}
	if err != nil {
		message := strings.TrimSpace(stderr.String())
		if message == "" {
			message = err.Error()
		}
		return nil, fmt.Errorf("external parser failed: %s", message)
	}
	return stdout.Bytes(), nil
}

func externalArtifact(config map[string]any) (map[string]any, error) {
	if config == nil {
		return nil, errors.New("go protocol parser artifact configuration is missing")
	}
	artifact, ok := config["artifact"].(map[string]any)
	if !ok || strings.TrimSpace(fmt.Sprint(artifact["path"])) == "" {
		return nil, errors.New("go protocol parser artifact.path is required")
	}
	return artifact, nil
}

func (p ExternalParser) artifactPath(artifact map[string]any) (string, error) {
	rel, ok := artifact["path"].(string)
	if !ok || strings.TrimSpace(rel) == "" {
		return "", errors.New("go protocol parser artifact.path is required")
	}
	rel = filepath.Clean(rel)
	if filepath.IsAbs(rel) || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("go protocol parser artifact.path must stay under the data directory")
	}
	root := p.Root
	if strings.TrimSpace(root) == "" {
		return "", errors.New("go protocol parser data directory is not configured")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("resolve protocol artifact root: %w", err)
	}
	path, err := filepath.Abs(filepath.Join(root, rel))
	if err != nil {
		return "", fmt.Errorf("resolve protocol artifact: %w", err)
	}
	inside, err := filepath.Rel(root, path)
	if err != nil || inside == ".." || strings.HasPrefix(inside, ".."+string(filepath.Separator)) {
		return "", errors.New("go protocol parser artifact.path must stay under the data directory")
	}
	return path, nil
}

func verifyExternalArtifact(path string, artifact map[string]any) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat protocol artifact: %w", err)
	}
	if info.IsDir() {
		return errors.New("protocol artifact must be an executable file")
	}
	if info.Size() <= 0 || info.Size() > maxExternalArtifact {
		return fmt.Errorf("protocol artifact size must be between 1 and %d bytes", maxExternalArtifact)
	}
	if expected, ok := artifact["sha256"].(string); ok && strings.TrimSpace(expected) != "" {
		if verifiedArtifacts.fresh(path, expected, info) {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("open protocol artifact: %w", err)
		}
		hash := sha256.New()
		_, copyErr := io.CopyN(hash, file, maxExternalArtifact+1)
		closeErr := file.Close()
		if copyErr != nil && !errors.Is(copyErr, io.EOF) {
			return fmt.Errorf("hash protocol artifact: %w", copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close protocol artifact: %w", closeErr)
		}
		actual := hex.EncodeToString(hash.Sum(nil))
		if !strings.EqualFold(actual, strings.TrimSpace(expected)) {
			return fmt.Errorf("protocol artifact checksum mismatch: got %s, want %s", actual, expected)
		}
		verifiedArtifacts.remember(path, expected, info)
	}
	return nil
}

// artifactVerificationTTL 限制已校验哈希在不重读文件情况下的最长信任时长，
// 即便文件大小和修改时间未发生变化也是如此。
const artifactVerificationTTL = 5 * time.Minute

// artifactVerifications 缓存 SHA-256 已通过校验的二进制文件，避免每次协议调用都重读并计算
// 数 MB 大小 Worker 的哈希。预期哈希、文件大小或修改时间任一变化都会触发完整复核。
type artifactVerifications struct {
	mu      sync.Mutex
	entries map[string]artifactVerification
}

type artifactVerification struct {
	sha256     string
	size       int64
	modTime    time.Time
	verifiedAt time.Time
}

var verifiedArtifacts = &artifactVerifications{entries: map[string]artifactVerification{}}

func (v *artifactVerifications) fresh(path, expected string, info os.FileInfo) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	entry, ok := v.entries[path]
	return ok && strings.EqualFold(entry.sha256, strings.TrimSpace(expected)) && entry.size == info.Size() && entry.modTime.Equal(info.ModTime()) && time.Since(entry.verifiedAt) < artifactVerificationTTL
}

func (v *artifactVerifications) remember(path, expected string, info os.FileInfo) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.entries) >= 1024 {
		v.entries = map[string]artifactVerification{}
	}
	v.entries[path] = artifactVerification{sha256: strings.TrimSpace(expected), size: info.Size(), modTime: info.ModTime(), verifiedAt: time.Now()}
}

func externalTimeout(config map[string]any) time.Duration {
	if config == nil {
		return defaultExternalTimeout
	}
	value := config["timeoutMs"]
	var milliseconds int64
	switch v := value.(type) {
	case float64:
		milliseconds = int64(v)
	case int:
		milliseconds = int64(v)
	case int64:
		milliseconds = v
	case json.Number:
		milliseconds, _ = strconv.ParseInt(string(v), 10, 64)
	case string:
		milliseconds, _ = strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	}
	if milliseconds <= 0 {
		return defaultExternalTimeout
	}
	if milliseconds > maxExternalTimeout.Milliseconds() {
		milliseconds = maxExternalTimeout.Milliseconds()
	}
	return time.Duration(milliseconds) * time.Millisecond
}

func decodeExternalMessage(output []byte) (model.StandardMessage, error) {
	var envelope struct {
		StandardMessage *model.StandardMessage `json:"standardMessage"`
		Error           string                 `json:"error"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(output), &envelope); err != nil {
		return model.StandardMessage{}, fmt.Errorf("decode external parser output: %w", err)
	}
	if envelope.Error != "" {
		return model.StandardMessage{}, fmt.Errorf("external parser returned error: %s", envelope.Error)
	}
	if envelope.StandardMessage != nil {
		if envelope.StandardMessage.MessageType == "" {
			return model.StandardMessage{}, errors.New("external parser output messageType is required")
		}
		return *envelope.StandardMessage, nil
	}
	return model.StandardMessage{}, errors.New("external parser output standardMessage is required")
}

func externalEnvironment() []string {
	// 严禁将应用密钥或数据库凭据传递给租户代码。
	values := []string{"LANG=C"}
	for _, name := range []string{"PATH", "SystemRoot", "WINDIR", "TEMP", "TMP"} {
		if value := os.Getenv(name); value != "" {
			values = append(values, name+"="+value)
		}
	}
	return values
}

type boundedBuffer struct {
	buf             bytes.Buffer
	limit           int
	truncated       bool
	discardOverflow bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	remaining := b.limit - b.buf.Len()
	if remaining <= 0 {
		b.truncated = true
		if b.discardOverflow {
			return len(p), nil
		}
		return 0, errors.New("output limit exceeded")
	}
	if len(p) > remaining {
		_, _ = b.buf.Write(p[:remaining])
		b.truncated = true
		if b.discardOverflow {
			return len(p), nil
		}
		return remaining, errors.New("output limit exceeded")
	}
	return b.buf.Write(p)
}

func (b *boundedBuffer) Bytes() []byte  { return b.buf.Bytes() }
func (b *boundedBuffer) String() string { return b.buf.String() }

func (p ExternalParser) fetch(ctx context.Context, path string, a map[string]any) error {
	hash, _ := a["sha256"].(string)
	if b, err := hex.DecodeString(hash); err != nil || len(b) != sha256.Size {
		return errors.New("invalid protocol digest")
	}
	src, err := p.Archive.GetObject(ctx, "protocol", hash)
	if err != nil {
		return err
	}
	defer src.Close()
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".worker-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	n, err := io.Copy(f, io.LimitReader(src, maxExternalArtifact+1))
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if n > maxExternalArtifact {
		return errors.New("worker too large")
	}
	if err = os.Chmod(f.Name(), 0700); err != nil {
		return err
	}
	if err = verifyExternalArtifact(f.Name(), a); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

type batchRequest struct {
	Operation string            `json:"operation"`
	Batch     []json.RawMessage `json:"batch"`
}
type BatchResult struct {
	Message *model.StandardMessage
	Err     error
}

func (r *Registry) ParseBatch(ctx context.Context, cfg map[string]any, raws []model.RawMessage) ([]BatchResult, error) {
	var p ExternalParser
	found := false
	for _, v := range r.parsers {
		if x, ok := v.(ExternalParser); ok {
			p = x
			found = true
			break
		}
	}
	if !found {
		return nil, errors.New("external parser not registered")
	}
	req := batchRequest{Operation: "decodeBatch"}
	for _, m := range raws {
		b, e := json.Marshal(DecodeRequest(m))
		if e != nil {
			return nil, e
		}
		req.Batch = append(req.Batch, b)
	}
	data, err := p.Invoke(ctx, cfg, req)
	if err != nil {
		return nil, err
	}
	var reply batchRequest
	if json.Unmarshal(data, &reply) != nil || len(reply.Batch) != len(raws) {
		return nil, errors.New("batch output mismatch")
	}
	out := make([]BatchResult, len(raws))
	for i, b := range reply.Batch {
		m, e := normalizeDecoded(raws[i], b)
		if m != nil {
			m.Parser = p.Name()
			m.ParserVersion = p.Version()
		}
		out[i] = BatchResult{m, e}
	}
	return out, nil
}
