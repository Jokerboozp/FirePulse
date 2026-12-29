package parser

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// WorkerModeServe 标记该产物的 Worker 已在发布期验证可在单进程内连续处理多条请求。
// 此类 Worker 会常驻复用；其他产物仍按单次调用拉起独立进程。
const WorkerModeServe = "serve"

// WorkerModeEnv 指示 Worker 持续读取按行分隔的请求直至 stdin 关闭，
// 并在单行 JSON 响应中原样回显每条请求的 requestId。
const WorkerModeEnv = "IOT_PROTOCOL_WORKER_MODE"

var (
	residentPerArtifact = 4
	residentIdleTimeout = 2 * time.Minute
	residentReapEvery   = 30 * time.Second
)

// 常驻进程配额在所有租户与产物版本间共享。
var residentWorkers = &residentPool{groups: map[string]*residentGroup{}, limit: 32, changed: make(chan struct{})}

type residentPool struct {
	mu          sync.Mutex
	groups      map[string]*residentGroup
	reaping     bool
	limit, live int
	changed     chan struct{}
}

// residentGroup 管理单个产物对应的常驻进程。
// 不同产物间绝不共享进程，确保租户与发布版本相互隔离。
type residentGroup struct {
	refs  int // 包含等待单产物槽位的调用方数量，由 pool.mu 保护
	path  string
	slots chan struct{}
	mu    sync.Mutex
	idle  []*residentProcess
}

type residentProcess struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	responses chan residentLine
	stderr    *stderrTail
	exited    chan struct{}
	closing   chan struct{}
	closeOnce sync.Once
	lastUsed  time.Time
	nextID    atomic.Uint64
}

type residentLine struct {
	data []byte
	err  error
}

func (p *residentPool) group(key, path string) *residentGroup {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.groups[key]
	if g == nil {
		g = &residentGroup{path: path, slots: make(chan struct{}, residentPerArtifact)}
		p.groups[key] = g
	}
	g.refs++
	if !p.reaping {
		p.reaping = true
		go p.reap()
	}
	return g
}

// invoke 在该产物的空闲常驻进程上执行一次请求，若无空闲进程则启动新进程。
// 发生失败、超时或违背契约应答的进程会被终止，并在后续调用时重建。
func (p *residentPool) invoke(ctx context.Context, key, path string, timeout time.Duration, input []byte) ([]byte, error) {
	g := p.group(key, path)
	defer func() { p.mu.Lock(); g.refs--; p.mu.Unlock() }()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case g.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("external parser timed out after %s waiting for a worker", timeout)
	}
	defer func() { <-g.slots }()

	proc, err := p.acquire(ctx, key, g)
	if err != nil {
		return nil, err
	}
	output, err := proc.call(ctx, input)
	if err != nil {
		proc.kill()
		if ctx.Err() == context.DeadlineExceeded {
			return nil, fmt.Errorf("external parser timed out after %s", timeout)
		}
		return nil, err
	}
	p.mu.Lock()
	g.put(proc)
	p.signal()
	p.mu.Unlock()
	return output, nil
}

// signal 唤醒正在等待复用或淘汰空闲 Worker 的调用方。
func (p *residentPool) signal()  { close(p.changed); p.changed = make(chan struct{}) }
func (p *residentPool) release() { p.mu.Lock(); p.live--; p.signal(); p.mu.Unlock() }

func (p *residentPool) acquire(ctx context.Context, key string, g *residentGroup) (*residentProcess, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		if p.groups[key] != g {
			p.mu.Unlock()
			return nil, errors.New("worker group stopped")
		}
		if proc := g.take(); proc != nil {
			p.mu.Unlock()
			return proc, nil
		}
		if p.live < p.limit {
			p.live++
			p.mu.Unlock()
			proc, err := startResident(g.path)
			if err != nil {
				p.release()
				return nil, err
			}
			go func() { <-proc.exited; p.release() }()
			return proc, nil
		}
		// 淘汰最久未使用的空闲进程，在其 Wait 完成前仍保留进程配额计数。
		var oldest *residentGroup
		var last time.Time
		for _, other := range p.groups {
			other.mu.Lock()
			if len(other.idle) > 0 && (oldest == nil || other.idle[0].lastUsed.Before(last)) {
				oldest = other
				last = other.idle[0].lastUsed
			}
			other.mu.Unlock()
		}
		if oldest != nil {
			oldest.mu.Lock()
			if len(oldest.idle) > 0 {
				victim := oldest.idle[0]
				oldest.idle = oldest.idle[1:]
				victim.kill()
			}
			oldest.mu.Unlock()
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (g *residentGroup) take() *residentProcess {
	g.mu.Lock()
	defer g.mu.Unlock()
	for len(g.idle) > 0 {
		proc := g.idle[len(g.idle)-1]
		g.idle = g.idle[:len(g.idle)-1]
		select {
		case <-proc.exited:
			continue
		default:
			return proc
		}
	}
	return nil
}

func (g *residentGroup) put(proc *residentProcess) {
	proc.lastUsed = time.Now()
	g.mu.Lock()
	g.idle = append(g.idle, proc)
	g.mu.Unlock()
}

func (p *residentPool) reap() {
	ticker := time.NewTicker(residentReapEvery)
	defer ticker.Stop()
	for range ticker.C {
		type entry struct {
			key string
			g   *residentGroup
		}
		p.mu.Lock()
		entries := make([]entry, 0, len(p.groups))
		for k, g := range p.groups {
			entries = append(entries, entry{k, g})
		}
		p.mu.Unlock()
		for _, item := range entries {
			g := item.g
			g.mu.Lock()
			kept := g.idle[:0]
			for _, proc := range g.idle {
				if time.Since(proc.lastUsed) >= residentIdleTimeout {
					proc.stop()
				} else {
					kept = append(kept, proc)
				}
			}
			g.idle = kept
			emptyIdle := len(g.idle) == 0
			g.mu.Unlock()
			if emptyIdle {
				p.mu.Lock()
				g.mu.Lock()
				if p.groups[item.key] == g && len(g.idle) == 0 && g.refs == 0 {
					delete(p.groups, item.key)
				}
				g.mu.Unlock()
				p.mu.Unlock()
			}
		}
	}
}

// StopResidentWorkers 停止 root 目录下的产物常驻 Worker（root 为空时停止全部），
// 并等待其完全退出以便清理目录（Windows 下无法删除正在运行的可执行文件）。
// 进行中的调用会先完成，后续新调用会按常启动新 Worker。
func StopResidentWorkers(root string) {
	var absRoot string
	if root != "" {
		var err error
		absRoot, err = filepath.Abs(root)
		if err != nil {
			return
		}
	}
	residentWorkers.mu.Lock()
	var groups []*residentGroup
	for key, g := range residentWorkers.groups {
		if absRoot == "" {
			groups = append(groups, g)
			delete(residentWorkers.groups, key)
			continue
		}
		if inside, err := filepath.Rel(absRoot, g.path); err == nil && inside != ".." && !strings.HasPrefix(inside, ".."+string(filepath.Separator)) {
			groups = append(groups, g)
			delete(residentWorkers.groups, key)
		}
	}
	residentWorkers.signal()
	residentWorkers.mu.Unlock()
	for _, g := range groups {
		g.stopIdle()
	}
}

// stopIdle 先占满所有并发槽位以确保无进行中的调用，再停止全部空闲进程并等待退出。
func (g *residentGroup) stopIdle() {
	for range cap(g.slots) {
		g.slots <- struct{}{}
	}
	defer func() {
		for range cap(g.slots) {
			<-g.slots
		}
	}()
	g.mu.Lock()
	idle := g.idle
	g.idle = nil
	g.mu.Unlock()
	for _, proc := range idle {
		proc.stop()
	}
	for _, proc := range idle {
		<-proc.exited
	}
}

func startResident(path string) (*residentProcess, error) {
	cmd := exec.Command(path)
	cmd.Dir = filepath.Dir(path)
	cmd.Env = append(externalEnvironment(), WorkerModeEnv+"="+WorkerModeServe)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	proc := &residentProcess{cmd: cmd, stdin: stdin, responses: make(chan residentLine, 1), stderr: &stderrTail{}, exited: make(chan struct{}), closing: make(chan struct{})}
	cmd.Stderr = proc.stderr
	if err = cmd.Start(); err != nil {
		return nil, fmt.Errorf("start external parser: %w", err)
	}
	go proc.readResponses(stdout)
	return proc, nil
}

// readResponses 负责进程生命周期：逐行读取每次请求的响应，并在 stdout 关闭后等待进程退出。
func (p *residentProcess) readResponses(stdout io.Reader) {
	defer close(p.exited)
	reader := bufio.NewReaderSize(stdout, 64<<10)
	for {
		line, err := readBoundedLine(reader, maxExternalOutput)
		select {
		case p.responses <- residentLine{data: line, err: err}:
		case <-p.closing:
			err = errors.New("worker closed")
		}
		if err != nil {
			_ = p.cmd.Process.Kill()
			_ = p.cmd.Wait()
			return
		}
	}
}

func readBoundedLine(reader *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		if len(line)+len(chunk) > limit+1 {
			return nil, fmt.Errorf("external parser output exceeds %d bytes", limit)
		}
		line = append(line, chunk...)
		if err == nil {
			return bytes.TrimRight(line, "\r\n"), nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return nil, err
		}
	}
}

func (p *residentProcess) call(ctx context.Context, input []byte) ([]byte, error) {
	id := strconv.FormatUint(p.nextID.Add(1), 10)
	p.stderr.Reset()
	if _, err := p.stdin.Write(withRequestID(input, id)); err != nil {
		return nil, p.failure(fmt.Errorf("write external parser request: %w", err))
	}
	select {
	case line := <-p.responses:
		if line.err != nil {
			return nil, p.failure(line.err)
		}
		var envelope struct {
			RequestID string `json:"requestId"`
		}
		if err := json.Unmarshal(line.data, &envelope); err != nil || envelope.RequestID != id {
			// 若放行多余或迟到的输出行，将会错配为下一次请求的响应。
			return nil, errors.New("external parser response does not match the request")
		}
		return line.data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *residentProcess) failure(err error) error {
	if message := strings.TrimSpace(p.stderr.String()); message != "" {
		return fmt.Errorf("external parser failed: %s", message)
	}
	if errors.Is(err, io.EOF) {
		return errors.New("external parser exited without a response")
	}
	return fmt.Errorf("external parser failed: %w", err)
}

func (p *residentProcess) kill() {
	p.closeOnce.Do(func() { close(p.closing) })
	_ = p.cmd.Process.Kill()
}

// stop 关闭 stdin 让 Worker 自行退出，若超时未退则强制终止。
func (p *residentProcess) stop() {
	_ = p.stdin.Close()
	go func() {
		select {
		case <-p.exited:
		case <-time.After(2 * time.Second):
			p.kill()
		}
	}()
}

// withRequestID 向单行 JSON 对象请求中注入 requestId 字段。
func withRequestID(input []byte, id string) []byte {
	input = bytes.TrimRight(input, "\r\n")
	field := `"requestId":"` + id + `"`
	out := make([]byte, 0, len(input)+len(field)+3)
	out = append(out, '{')
	out = append(out, field...)
	if body := bytes.TrimSpace(input[1:]); len(body) > 0 && body[0] != '}' {
		out = append(out, ',')
	}
	out = append(out, input[1:]...)
	return append(out, '\n')
}

// stderrTail 保留当前请求期间 Worker stderr 的开头部分，写满后继续排空管道，
// 防止 Worker 因日志输出阻塞。
type stderrTail struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *stderrTail) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if room := 16<<10 - s.buf.Len(); room > 0 {
		s.buf.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

func (s *stderrTail) Reset() {
	s.mu.Lock()
	s.buf.Reset()
	s.mu.Unlock()
}

func (s *stderrTail) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

// ProbeServe 检查产物的 Worker 在单进程连续处理请求时，响应是否与全新进程完全一致。
// 发布流程会将结果固化为产物的 workerMode，运行期从不猜测。
func (p ExternalParser) ProbeServe(ctx context.Context, config map[string]any, request any) error {
	artifact, err := externalArtifact(config)
	if err != nil {
		return err
	}
	single := map[string]any{}
	for key, value := range config {
		single[key] = value
	}
	plain := map[string]any{}
	for key, value := range artifact {
		plain[key] = value
	}
	delete(plain, "workerMode")
	single["artifact"] = plain
	want, err := p.Invoke(ctx, single, request)
	if err != nil {
		return err
	}
	if currentExecutor() != nil && !p.Local {
		serveCfg := map[string]any{}
		for key, value := range config {
			serveCfg[key] = value
		}
		serveArt := map[string]any{}
		for key, value := range plain {
			serveArt[key] = value
		}
		serveArt["workerMode"] = WorkerModeServe
		serveCfg["artifact"] = serveArt
		for attempt := 0; attempt < 2; attempt++ {
			got, callErr := p.Invoke(ctx, serveCfg, request)
			if callErr != nil {
				return callErr
			}
			if !sameResponse(want, got) {
				return errors.New("resident response differs from a fresh worker")
			}
		}
		return nil
	}
	path, err := p.artifactPath(artifact)
	if err != nil {
		return err
	}
	input, err := json.Marshal(request)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, externalTimeout(config))
	defer cancel()
	proc, err := startResident(path)
	if err != nil {
		return err
	}
	defer proc.kill()
	for attempt := 0; attempt < 2; attempt++ {
		got, callErr := proc.call(ctx, input)
		if callErr != nil {
			return callErr
		}
		if !sameResponse(want, got) {
			return errors.New("resident response differs from a fresh worker")
		}
	}
	return nil
}

func sameResponse(want, got []byte) bool {
	var a, b map[string]any
	if json.Unmarshal(want, &a) != nil || json.Unmarshal(got, &b) != nil {
		return false
	}
	delete(a, "requestId")
	delete(b, "requestId")
	return reflect.DeepEqual(a, b)
}
