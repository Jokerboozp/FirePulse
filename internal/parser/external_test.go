package parser

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"iot-platform/internal/model"
)

func TestExternalGoProtocolParserRunsWorkerAndEnforcesEnvelopeIdentity(t *testing.T) {
	root := t.TempDir()
	worker := buildExternalTestWorker(t, root, `package main
import("encoding/json";"os")
func main(){var request struct{Version int; Operation string; Raw struct{Payload json.RawMessage `+"`json:\"payload\"`"+`}};if json.NewDecoder(os.Stdin).Decode(&request)!=nil || request.Version!=2 || request.Operation!="decode"{os.Exit(2)};var body map[string]any;_ = json.Unmarshal(request.Raw.Payload,&body);_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"standardMessage":map[string]any{"messageType":"PROPERTY_REPORT","messageId":"constant-id","tenantId":"evil","deviceId":"evil","properties":map[string]any{"temperature":body["temperature"]}}})}`)
	digest := fileDigest(t, worker)
	r := NewRegistry(ExternalParser{Root: root})
	m, err := r.ParseVersionWithConfigContext(context.Background(), GoProtocolParserName, "", map[string]any{"artifact": map[string]any{"path": filepath.Base(worker), "sha256": digest, "runtime": "go-protocol-v2"}, "timeoutMs": 10000}, model.RawMessage{
		MessageID: "raw_external", TenantID: "tenant_001", ProductID: "product_1", DeviceID: "device_1", PayloadFormat: "json", ReceivedAt: 1234,
		Payload: json.RawMessage(`{"temperature":42}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if m.MessageType != model.PropertyReport || m.Properties["temperature"] != float64(42) {
		t.Fatalf("unexpected external result: %#v", m)
	}
	if m.TenantID != "tenant_001" || m.DeviceID != "device_1" || m.Parser != GoProtocolParserName {
		t.Fatalf("worker changed protected identity or parser metadata: %#v", m)
	}
	// 若采信 Worker 返回的常量消息 ID，后续每条消息都会被误判为重复。
	if m.MessageID != "msg_external" || m.Tags["workerMessageId"] != "constant-id" {
		t.Fatalf("message ID must follow the raw message, worker ID kept as a tag: %q %v", m.MessageID, m.Tags)
	}
}

func TestExternalGoProtocolParserRejectsChecksumMismatch(t *testing.T) {
	root := t.TempDir()
	worker := buildExternalTestWorker(t, root, `package main
import("encoding/json";"os")
func main(){_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"messageType":"PROPERTY_REPORT"})}`)
	_, err := (ExternalParser{Root: root}).ParseWithContext(context.Background(), model.RawMessage{}, map[string]any{"artifact": map[string]any{"path": filepath.Base(worker), "sha256": "00", "runtime": "go-protocol-v2"}})
	if err == nil || !containsAny(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch, got %v", err)
	}
}

func TestExternalV2DecodeUsesArchivedSessionState(t *testing.T) {
	root := t.TempDir()
	worker := buildExternalTestWorker(t, root, `package main
import("encoding/json";"os")
func main(){var in map[string]any;if json.NewDecoder(os.Stdin).Decode(&in)!=nil{os.Exit(2)};if in["operation"]!="decode" || in["version"]!=float64(2){os.Exit(3)};_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"standardMessage":map[string]any{"messageType":"PROPERTY_REPORT","properties":in["state"]}})}`)
	config := map[string]any{"artifact": map[string]any{"path": filepath.Base(worker), "sha256": fileDigest(t, worker), "runtime": "go-protocol-v2"}}
	raw := model.RawMessage{MessageID: "raw_state", Metadata: map[string]any{"protocolState": map[string]any{"sequence": float64(17)}}}
	// 持久化后的 JSON 序列化形式必须能够还原出相同的解析上下文。
	archived, _ := json.Marshal(raw)
	var replay model.RawMessage
	_ = json.Unmarshal(archived, &replay)
	for _, input := range []model.RawMessage{raw, replay} {
		message, err := (ExternalParser{Root: root}).ParseWithContext(context.Background(), input, config)
		if err != nil || message.Properties["sequence"] != float64(17) {
			t.Fatalf("state decode %+v %v", message, err)
		}
	}
}

func buildExternalTestWorker(t *testing.T, root, source string) string {
	t.Helper()
	sourcePath := filepath.Join(root, "worker.go")
	if err := os.WriteFile(sourcePath, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	name := "worker"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	path := filepath.Join(root, name)
	cmd := exec.Command("go", "build", "-trimpath", "-o", path, sourcePath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build external test worker: %v\n%s", err, output)
	}
	return path
}

func fileDigest(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func containsAny(value string, expected ...string) bool {
	for _, item := range expected {
		if strings.Contains(value, item) {
			return true
		}
	}
	return false
}

func TestExternalRejectsLegacyContract(t *testing.T) {
	for _, runtime := range []string{"", "go-json-lines-v1"} {
		_, err := (ExternalParser{}).ParseWithContext(context.Background(), model.RawMessage{}, map[string]any{"artifact": map[string]any{"path": "worker", "runtime": runtime}})
		if err == nil || !strings.Contains(err.Error(), "runtime must be go-protocol-v2") {
			t.Fatalf("legacy runtime %q: %v", runtime, err)
		}
	}
	if _, err := decodeExternalMessage([]byte(`{"messageType":"PROPERTY_REPORT"}`)); err == nil {
		t.Fatal("unwrapped legacy response accepted")
	}
}

func TestArtifactVerificationCacheDetectsReplacedBinary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "worker")
	original := []byte("worker-binary-v1")
	if err := os.WriteFile(path, original, 0o755); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(original)
	artifact := map[string]any{"sha256": hex.EncodeToString(sum[:])}
	for i := 0; i < 2; i++ {
		if err := verifyExternalArtifact(path, artifact); err != nil {
			t.Fatalf("verification %d: %v", i, err)
		}
	}
	// 文件大小相同但内容与修改时间已变：不得信任缓存的校验结果。
	if err := os.WriteFile(path, []byte("worker-binary-v2"), 0o755); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
	if err := verifyExternalArtifact(path, artifact); err == nil {
		t.Fatal("replaced artifact passed checksum verification")
	}
	// 同一路径对应的预期哈希变化时必须重新校验。
	if err := verifyExternalArtifact(path, map[string]any{"sha256": "00"}); err == nil {
		t.Fatal("mismatching expected hash was accepted")
	}
}

// residentTestWorker 同时支持两种运行模式。载荷中的 "cmd" 字段可触发崩溃、挂起或打印多余行，
// 响应中携带当前进程 ID。
const residentTestWorker = `package main
import("bufio";"encoding/json";"os";"time")
func answer(line []byte) map[string]any {
	var in struct{RequestID string ` + "`json:\"requestId\"`" + `; Raw struct{Payload struct{Cmd string ` + "`json:\"cmd\"`" + `} ` + "`json:\"payload\"`" + `} ` + "`json:\"raw\"`" + `}
	_ = json.Unmarshal(line, &in)
	switch in.Raw.Payload.Cmd {
	case "crash": os.Exit(3)
	case "hang": time.Sleep(time.Hour)
	case "stray": os.Stdout.WriteString("{\"requestId\":\"stray\"}\n")
	}
	out := map[string]any{"standardMessage": map[string]any{"messageType": "PROPERTY_REPORT", "properties": map[string]any{"pid": os.Getpid()}}}
	if in.RequestID != "" { out["requestId"] = in.RequestID }
	return out
}
func main() {
	enc := json.NewEncoder(os.Stdout)
	if os.Getenv("IOT_PROTOCOL_WORKER_MODE") != "serve" {
		var line json.RawMessage
		_ = json.NewDecoder(os.Stdin).Decode(&line)
		_ = enc.Encode(answer(line))
		return
	}
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() { _ = enc.Encode(answer(scanner.Bytes())) }
}`

// singleShotWorker 处理完一次请求即退出，用于模拟不支持 serve 模式的 Worker。
const singleShotWorker = `package main
import("encoding/json";"os")
func main(){var in map[string]any;_ = json.NewDecoder(os.Stdin).Decode(&in);_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"requestId":in["requestId"],"standardMessage":map[string]any{"messageType":"PROPERTY_REPORT"}})}`

func residentConfig(t *testing.T, source string, serve bool) (ExternalParser, map[string]any) {
	t.Helper()
	root := t.TempDir()
	// 在 TempDir 之后注册清理，确保先停止常驻 Worker 再删除临时目录。
	t.Cleanup(func() { StopResidentWorkers(root) })
	worker := buildExternalTestWorker(t, root, source)
	artifact := map[string]any{"path": filepath.Base(worker), "sha256": fileDigest(t, worker), "runtime": "go-protocol-v2"}
	if serve {
		artifact["workerMode"] = WorkerModeServe
	}
	return ExternalParser{Root: root}, map[string]any{"artifact": artifact, "timeoutMs": 2000}
}

func residentRaw(cmd string) model.RawMessage {
	return model.RawMessage{MessageID: "raw_1", TenantID: "t1", ProductID: "p1", DeviceID: "d1", PayloadFormat: "json", Payload: json.RawMessage(fmt.Sprintf(`{"cmd":%q}`, cmd))}
}

func residentPID(t *testing.T, p ExternalParser, config map[string]any, cmd string) (string, error) {
	t.Helper()
	message, err := p.ParseWithContext(context.Background(), residentRaw(cmd), config)
	if err != nil {
		return "", err
	}
	return fmt.Sprint(message.Properties["pid"]), nil
}

// serve 模式 Worker 在多次调用间复用，并在崩溃、超时或返回与请求不匹配的响应后自动替换。
func TestResidentWorkerIsReusedAndReplacedAfterFailures(t *testing.T) {
	p, config := residentConfig(t, residentTestWorker, true)
	first, err := residentPID(t, p, config, "")
	if err != nil {
		t.Fatal(err)
	}
	if again, err := residentPID(t, p, config, ""); err != nil || again != first {
		t.Fatalf("resident worker was not reused: %s then %s err=%v", first, again, err)
	}
	for _, cmd := range []string{"crash", "hang", "stray"} {
		if _, err := residentPID(t, p, config, cmd); err == nil {
			t.Fatalf("%s must fail the call", cmd)
		}
		next, err := residentPID(t, p, config, "")
		if err != nil {
			t.Fatalf("worker was not restarted after %s: %v", cmd, err)
		}
		if next == first {
			t.Fatalf("failed process was reused after %s", cmd)
		}
		first = next
	}
}

func TestResidentWorkersAreBoundedPerArtifact(t *testing.T) {
	p, config := residentConfig(t, residentTestWorker, true)
	var mu sync.Mutex
	pids := map[string]bool{}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pid, err := residentPID(t, p, config, "")
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			pids[pid] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(pids) == 0 || len(pids) > residentPerArtifact {
		t.Fatalf("%d processes served one artifact, limit %d", len(pids), residentPerArtifact)
	}
}

// 发布流程仅在 Worker 通过探测时才将其标记为常驻模式。
func TestProbeServeAcceptsOnlyServingWorkers(t *testing.T) {
	p, config := residentConfig(t, residentTestWorker, false)
	request := DecodeRequest(residentRaw(""))
	if err := p.ProbeServe(context.Background(), config, request); err == nil {
		t.Fatal("the probe must compare the pid-bearing answers and reject them")
	}
	stable := strings.Replace(residentTestWorker, `"pid": os.Getpid()`, `"pid": 1`, 1)
	p, config = residentConfig(t, stable, false)
	if err := p.ProbeServe(context.Background(), config, request); err != nil {
		t.Fatalf("serving worker rejected: %v", err)
	}
	p, config = residentConfig(t, singleShotWorker, false)
	if err := p.ProbeServe(context.Background(), config, request); err == nil {
		t.Fatal("a single-shot worker must not be marked resident")
	}

	// 经由进程外 Executor（protocol-runner）路由时 ProbeServe 也应成功，
	// 依次发送一次 workerMode="" 和两次 WorkerModeServe。
	p, config = residentConfig(t, stable, false)
	var modes []string
	SetExecutor(stubExecutorFunc(func(_ context.Context, _ func() ([]byte, error), _, mode string, _ time.Duration, _ []byte) ([]byte, error) {
		modes = append(modes, mode)
		return []byte(`{"requestId":"1","standardMessage":{"messageType":"PROPERTY_REPORT","properties":{"pid":1}}}`), nil
	}))
	defer SetExecutor(nil)
	if err := p.ProbeServe(context.Background(), config, request); err != nil {
		t.Fatalf("remote ProbeServe failed: %v", err)
	}
	if len(modes) != 3 || modes[0] != "" || modes[1] != WorkerModeServe || modes[2] != WorkerModeServe {
		t.Fatalf("unexpected remote ProbeServe modes: %v", modes)
	}
}

type stubExecutorFunc func(context.Context, func() ([]byte, error), string, string, time.Duration, []byte) ([]byte, error)

func (f stubExecutorFunc) Invoke(ctx context.Context, w func() ([]byte, error), sha, mode string, to time.Duration, in []byte) ([]byte, error) {
	return f(ctx, w, sha, mode, to, in)
}

func TestStopResidentWorkersRemovesGroupEntries(t *testing.T) {
	p, config := residentConfig(t, residentTestWorker, true)
	if _, err := residentPID(t, p, config, ""); err != nil {
		t.Fatal(err)
	}
	StopResidentWorkers(p.Root)
	residentWorkers.mu.Lock()
	for k, g := range residentWorkers.groups {
		if strings.HasPrefix(k, p.Root) || g.path == "" {
			residentWorkers.mu.Unlock()
			t.Fatalf("resident group %q was not removed by StopResidentWorkers", k)
		}
	}
	residentWorkers.mu.Unlock()
}

func TestResidentBudgetEvictsIdleArtifact(t *testing.T) {
	p, cfg := residentConfig(t, residentTestWorker, true)
	path := filepath.Join(p.Root, cfg["artifact"].(map[string]any)["path"].(string))
	pool := &residentPool{groups: map[string]*residentGroup{}, limit: 1, changed: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := pool.group("a", path)
	proc, err := pool.acquire(ctx, "a", first)
	if err != nil {
		t.Fatal(err)
	}
	defer proc.kill()
	second := pool.group("b", path)
	blocked, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if _, err = pool.acquire(blocked, "b", second); err != context.DeadlineExceeded {
		t.Fatalf("active process should retain its slot: %v", err)
	}
	first.put(proc)
	next, err := pool.acquire(ctx, "b", second)
	if err != nil {
		t.Fatal(err)
	}
	next.kill()
	<-next.exited
	select {
	case <-proc.exited:
	default:
		t.Fatal("worker replaced before process exit")
	}
	pool.mu.Lock()
	delete(pool.groups, "a")
	delete(pool.groups, "b")
	pool.mu.Unlock()
}

func TestBoundedBufferEnforcesLimitUnderIOCopy(t *testing.T) {
	dst := &boundedBuffer{limit: 16}
	if _, ok := any(dst).(io.ReaderFrom); ok {
		t.Fatal("boundedBuffer must not implement io.ReaderFrom")
	}
	_, err := io.Copy(dst, bytes.NewReader(bytes.Repeat([]byte("a"), 64)))
	if err == nil || !dst.truncated || len(dst.Bytes()) != 16 {
		t.Fatalf("expected truncation at 16 bytes, got len=%d truncated=%v err=%v", len(dst.Bytes()), dst.truncated, err)
	}
}

func TestExternalInvokeReportsOutputLimitEvenWithStderr(t *testing.T) {
	root := t.TempDir()
	worker := buildExternalTestWorker(t, root, `package main
import("bytes";"os")
func main(){
	_, _ = os.Stderr.WriteString("worker warning before flood\n")
	_, _ = os.Stdout.Write(bytes.Repeat([]byte("x"), 2<<20))
}`)
	config := map[string]any{
		"artifact":  map[string]any{"path": filepath.Base(worker), "sha256": fileDigest(t, worker), "runtime": "go-protocol-v2"},
		"timeoutMs": 10000,
	}
	_, err := (ExternalParser{Root: root, Local: true}).Invoke(context.Background(), config, map[string]any{"version": 2, "operation": "decode"})
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("output exceeds %d bytes", maxExternalOutput)) {
		t.Fatalf("expected output limit error not masked by stderr, got %v", err)
	}
}
