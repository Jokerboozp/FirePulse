package durablequeue

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iot-platform/internal/model"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

var ErrQuarantined = errors.New("raw is quarantined; operator review is required")

var ErrQueueFull = errors.New("durable queue is full; data was not acknowledged")

type Queue struct {
	mu             sync.Mutex
	root           string
	maxBytes, used int64
	// items 统计活跃、已拒绝与已损坏的全部条目，这些条目均计入容量上限。
	maxItems, items int
	lock            *os.File
	closed          bool
	// order 记录活跃条目的首次接收顺序，Next 按队头出队以保证积压消息先进先出。
	// 条目在确认、拒绝、隔离或丢弃后移出 active，并在出队时惰性跳过；目录锁保证当前进程是唯一写入者。
	order             []string
	active            map[string]bool
	rejected, corrupt int
}

func OpenQueue(root string, maxBytes int64, maxItems int) (*Queue, error) {
	if maxBytes < 1 || maxItems < 1 {
		return nil, errors.New("invalid queue limits")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock, err := lockQueue(filepath.Join(root, ".lock"))
	if err != nil {
		return nil, err
	}
	q := &Queue{root: root, maxBytes: maxBytes, maxItems: maxItems, lock: lock, active: map[string]bool{}}
	entries, err := os.ReadDir(root)
	if err != nil {
		q.Close()
		return nil, err
	}
	// 每条记录只写入一次（相同内容的重传直接复用原文件），因此文件修改时间即首次接收时间。
	written := map[string]time.Time{}
	for _, entry := range entries {
		if !queueEntry(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			q.Close()
			return nil, errors.New("invalid queue entry")
		}
		q.used += info.Size()
		q.items++
		switch {
		case strings.HasSuffix(entry.Name(), ".json"):
			q.order = append(q.order, entry.Name())
			q.active[entry.Name()] = true
			written[entry.Name()] = info.ModTime()
		case strings.HasSuffix(entry.Name(), ".rejected"):
			q.rejected++
		case strings.HasSuffix(entry.Name(), ".corrupt"):
			q.corrupt++
		}
	}
	sort.SliceStable(q.order, func(i, j int) bool {
		a, b := written[q.order[i]], written[q.order[j]]
		if !a.Equal(b) {
			return a.Before(b)
		}
		return q.order[i] < q.order[j]
	})
	return q, nil
}

func (q *Queue) enqueue(name string) {
	if !q.active[name] {
		q.active[name] = true
		q.order = append(q.order, name)
	}
}

// head 返回最早的活跃条目，并顺带清理已结算的文件名。
func (q *Queue) head() (string, bool) {
	for len(q.order) > 0 {
		if name := q.order[0]; q.active[name] {
			return name, true
		}
		q.order[0] = ""
		q.order = q.order[1:]
	}
	q.order = nil
	return "", false
}
func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	return q.lock.Close()
}
func queueName(raw model.RawMessage) string {
	h := sha256.Sum256([]byte(raw.TenantID + "\x00" + raw.MessageID))
	return hex.EncodeToString(h[:]) + ".json"
}

// PutReceived 记录首次传输接收时间，并在内容完全一致的重传时保持不变；
// 其他字段仍必须逐字节匹配。
func (q *Queue) PutReceived(raw model.RawMessage) error {
	if raw.TenantID == "" || raw.MessageID == "" {
		return errors.New("raw identity is required")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	target := filepath.Join(q.root, queueName(raw))
	if q.closed {
		return os.ErrClosed
	}
	for _, suffix := range []string{".rejected", ".corrupt"} {
		if _, err := os.Lstat(target + suffix); err == nil {
			return ErrQuarantined
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	old, readErr := os.ReadFile(target)
	switch {
	case readErr == nil:
		var saved model.RawMessage
		if json.Unmarshal(old, &saved) != nil {
			return ErrQuarantined
		}
		raw.ReceivedAt = saved.ReceivedAt
	case os.IsNotExist(readErr):
		raw.ReceivedAt = time.Now().UnixMilli()
	default:
		return readErr
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	if len(b) > 1<<20 {
		return errors.New("raw exceeds 1 MiB")
	}
	if readErr == nil {
		if !bytes.Equal(old, b) {
			return model.ErrRawConflict
		}
		// 先前的写入可能已完成重命名但在目录刷盘时失败；重试接收前必须先补完目录刷盘。
		return syncDirectory(q.root)
	}
	if q.items >= q.maxItems || q.used+int64(len(b)) > q.maxBytes {
		return ErrQueueFull
	}
	if err := atomicFile(target, b); err != nil {
		// 避免重命名后刷盘失败导致容量计数失准。
		if info, statErr := os.Stat(target); statErr == nil {
			q.used += info.Size()
			q.items++
			q.enqueue(filepath.Base(target))
		}
		return err
	}
	q.used += int64(len(b))
	q.items++
	q.enqueue(filepath.Base(target))
	return nil
}

// Next 按首次接收顺序返回最早的未结算条目。
func (q *Queue) Next() (model.RawMessage, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var raw model.RawMessage
	if q.closed {
		return raw, false, os.ErrClosed
	}
	var name, path string
	var info os.FileInfo
	for {
		var found bool
		if name, found = q.head(); !found {
			return raw, false, nil
		}
		path = filepath.Join(q.root, name)
		var err error
		if info, err = os.Lstat(path); err == nil {
			break
		} else if !os.IsNotExist(err) {
			return raw, false, err
		}
		// 文件已在队列外部被移除，无需再投递。
		delete(q.active, name)
	}
	if !info.Mode().IsRegular() {
		return raw, false, errors.New("queue entry is not a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return raw, false, err
	}
	b, readErr := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	closeErr := f.Close()
	if readErr != nil {
		return raw, false, readErr
	}
	if closeErr != nil {
		return raw, false, closeErr
	}
	reason := ""
	if len(b) > 1<<20 {
		reason = "entry exceeds 1 MiB"
	} else if json.Unmarshal(b, &raw) != nil {
		reason = "invalid JSON"
	} else if raw.TenantID == "" || raw.MessageID == "" || queueName(raw) != name {
		reason = "identity checksum mismatch"
	}
	if reason != "" {
		// 将原始字节完整保留在独立损坏隔离区；运维重放服务端拒绝项时绝不得把损坏或不匹配数据重新入队。
		if _, err := os.Lstat(path + ".corrupt"); err == nil {
			return raw, false, errors.New("corrupt quarantine already exists")
		} else if !os.IsNotExist(err) {
			return raw, false, err
		}
		if err := os.Rename(path, path+".corrupt"); err != nil {
			return raw, false, err
		}
		delete(q.active, name)
		q.corrupt++
		if err := syncDirectory(q.root); err != nil {
			return raw, false, err
		}
		return model.RawMessage{}, false, fmt.Errorf("queue entry %s quarantined: %s", name, reason)
	}
	return raw, true, nil
}
func (q *Queue) Ack(raw model.RawMessage) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return os.ErrClosed
	}
	path := filepath.Join(q.root, queueName(raw))
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err = os.Remove(path); err != nil {
		return err
	}
	delete(q.active, filepath.Base(path))
	q.used -= info.Size()
	q.items--
	return syncDirectory(q.root)
}

func (q *Queue) Depth() int { q.mu.Lock(); defer q.mu.Unlock(); return len(q.active) }
func atomicFile(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

// Reject 将永久失败的消息保留在磁盘隔离区，同时放行后续消息继续处理。
func (q *Queue) Reject(raw model.RawMessage) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return os.ErrClosed
	}
	path := filepath.Join(q.root, queueName(raw))
	if err := os.Rename(path, path+".rejected"); err != nil {
		return err
	}
	delete(q.active, filepath.Base(path))
	q.rejected++
	return syncDirectory(q.root)
}
func (q *Queue) Rejected() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.rejected
}

// RetryRejected 供运维人员在修正配置或数据后显式重放已拒绝条目。
func (q *Queue) RetryRejected() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return os.ErrClosed
	}
	entries, err := os.ReadDir(q.root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".json.rejected") {
			source := filepath.Join(q.root, entry.Name())
			target := strings.TrimSuffix(source, ".rejected")
			if _, err := os.Stat(target); err == nil {
				return errors.New("active queue already contains rejected id")
			}
			if err := os.Rename(source, target); err != nil {
				return err
			}
			q.rejected--
			q.enqueue(filepath.Base(target))
		}
	}
	return syncDirectory(q.root)
}

func queueEntry(name string) bool {
	return strings.HasSuffix(name, ".json") || strings.HasSuffix(name, ".rejected") || strings.HasSuffix(name, ".corrupt")
}
func (q *Queue) Corrupt() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.corrupt
}
