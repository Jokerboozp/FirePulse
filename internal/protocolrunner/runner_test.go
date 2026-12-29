package protocolrunner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func startRunner(t *testing.T) *Client {
	t.Helper()
	// Unix Socket 路径长度上限约为 100 字节。
	dir, err := os.MkdirTemp("/tmp", "runner-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "runner.sock")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	server := &Server{Dir: filepath.Join(dir, "work")}
	go func() { _ = server.Serve(ctx, socket) }()
	client := NewClient(socket)
	t.Cleanup(func() { _ = client.Close() })
	for i := 0; i < 50; i++ {
		if client.Health(ctx) == nil {
			return client
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("runner did not start")
	return nil
}

func TestRunnerExecutesPrecompiledWorker(t *testing.T) {
	client := startRunner(t)
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "worker")
	build := exec.Command("go", "build", "-o", path, "../../examples/protocols/smoke-mqtt")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build fixture %v %s", err, out)
	}
	worker, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(worker) <= uploadChunkSize {
		t.Fatalf("expected fixture binary > %d bytes to exercise multi-chunk streaming, got %d", uploadChunkSize, len(worker))
	}
	digest := sha256.Sum256(worker)
	sha := hex.EncodeToString(digest[:])
	payload := []byte(`{"operation":"decode","raw":{"deviceId":"d","payloadFormat":"json","payload":{"smoke_ppm":12}}}`)

	// 首次调用未命中缓存，应自动触发分片流式上传并成功执行。
	out, err := client.Invoke(ctx, func() ([]byte, error) { return worker, nil }, sha, "", 5*time.Second, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"smoke_ppm"`) {
		t.Fatalf("unexpected worker output: %s", string(out))
	}

	// 已缓存的哈希再次调用时不得重新上传，即便 worker 回调返回被截断字节也不影响执行。
	if _, err = client.Invoke(ctx, func() ([]byte, error) { return worker[:10], nil }, sha, "", 5*time.Second, payload); err != nil {
		t.Fatalf("cached worker must be reused without a new upload: %v", err)
	}

	// 篡改二进制后哈希不匹配必须拒绝落盘。
	if _, err = client.Invoke(ctx, func() ([]byte, error) { return []byte("tampered"), nil }, strings.Repeat("0", 64), "", time.Second, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("a binary not matching its hash must be refused: %v", err)
	}

	// 空二进制、非法 SHA-256 与非法 JSON 输入均应在协议边界被拒绝。
	if _, err = client.Invoke(ctx, func() ([]byte, error) { return nil, nil }, strings.Repeat("1", 64), "", time.Second, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "1 byte to 64 MiB") {
		t.Fatalf("empty binary must be refused: %v", err)
	}
	if _, err = client.Invoke(ctx, func() ([]byte, error) { return worker, nil }, "not-a-sha256", "", time.Second, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "invalid invoke request") {
		t.Fatalf("invalid sha256 must be refused: %v", err)
	}
	if _, err = client.Invoke(ctx, func() ([]byte, error) { return worker, nil }, sha, "", time.Second, []byte(`{invalid`)); err == nil || !strings.Contains(err.Error(), "invalid invoke request") {
		t.Fatalf("invalid json input must be refused: %v", err)
	}
}

func TestRunnerServeRemovesSocketOnShutdown(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "runner-stop-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "runner.sock")
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- (&Server{Dir: filepath.Join(dir, "work")}).Serve(ctx, socket) }()
	client := NewClient(socket)
	t.Cleanup(func() { _ = client.Close() })
	for i := 0; i < 50; i++ {
		if client.Health(ctx) == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-serveErr; err != nil {
		t.Fatalf("Serve returned error on shutdown: %v", err)
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Fatalf("runner socket was not removed on shutdown: %v", err)
	}
}
