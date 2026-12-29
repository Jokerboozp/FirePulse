package mqttadapter

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"iot-platform/internal/durablequeue"
	"iot-platform/internal/model"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// 复用持久化接收端共享的 fsync 队列、目录锁与隔离实现。
// 这里的 RawMessage 仅为内部传输信封，不会直接解析或写入业务存储。
type durableInbox struct {
	lock   *os.File
	queues []*durablequeue.Queue
	// drainMu 保护 Next -> 业务处理器 -> Ack/Reject 以及运行期丢弃流程。
	drainMu   [inboxShards]sync.Mutex
	wg        sync.WaitGroup
	mu        sync.Mutex
	lastError error
	pending   map[int]error
	// maxPendingAge 限制单条记录在分片队头持续失败的最长时间。
	// 超时后该记录会被隔离（可通过 RetryRejected 重放），以免阻塞同分片后续消息（含火警）。
	// 背压属于预期状态，不会触发隔离。
	maxPendingAge time.Duration
	headFailures  map[int]headFailure
}

type headFailure struct {
	messageID string
	since     time.Time
}

const defaultInboxMaxPendingAge = 10 * time.Minute

// 收件箱容量参数：各分片并行消费，因此分片数决定了并发摄入的 MQTT 消息上限，总量在分片间均分。
const (
	inboxShards   = 32
	inboxMaxItems = 50000
	inboxMaxBytes = 1 << 30
)

func NewDurableWithCredentials(broker, root string, credentials mqtt.CredentialsProvider) (*Client, error) {
	inbox, err := openInbox(root, inboxMaxBytes, inboxMaxItems)
	if err != nil {
		return nil, err
	}
	clientID, err := inboxIdentity(root)
	if err != nil {
		inbox.close()
		return nil, err
	}
	c, err := newClient(broker, clientID, credentials, inbox)
	if err != nil {
		inbox.close()
	}
	return c, err
}

// ErrInboxInUse 表示该收件箱目录已被其他进程占用；
// 若两个进程共享同一收件箱，也会共享同一个 MQTT 客户端标识。
var ErrInboxInUse = errors.New("MQTT inbox directory is used by another process; give each instance its own IOT_INSTANCE_ID or data directory")

func openInbox(root string, maxBytes int64, maxItems int) (*durableInbox, error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	lock, err := lockDirectory(filepath.Join(root, "inbox.lock"))
	if err != nil {
		return nil, err
	}
	d := &durableInbox{pending: map[int]error{}, lock: lock, maxPendingAge: defaultInboxMaxPendingAge, headFailures: map[int]headFailure{}}
	for i := 0; i < inboxShards; i++ {
		q, err := durablequeue.OpenQueue(filepath.Join(root, fmt.Sprint(i)), max(1, maxBytes/inboxShards), max(1, maxItems/inboxShards))
		if err != nil {
			d.close()
			return nil, err
		}
		d.queues = append(d.queues, q)
	}
	return d, nil
}
func inboxIdentity(root string) (string, error) {
	path := filepath.Join(root, "client-id")
	if b, err := os.ReadFile(path); err == nil {
		id := strings.TrimSpace(string(b))
		if len(id) != 42 || !strings.HasPrefix(id, "iot-inbox-") {
			return "", errors.New("invalid MQTT inbox client identity")
		}
		return id, flushInboxIdentity(root)
	} else if !os.IsNotExist(err) {
		return "", err
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	id := "iot-inbox-" + hex.EncodeToString(random[:])
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	_, err = f.WriteString(id)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return "", err
	}
	if closeErr != nil {
		return "", closeErr
	}
	return id, flushInboxIdentity(root)
}
func flushInboxIdentity(root string) error {
	// 与队列按平台区分的目录刷盘策略保持一致。
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := os.Open(root)
	if err != nil {
		return err
	}
	flushErr := dir.Sync()
	closeErr := dir.Close()
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}
func (d *durableInbox) shard(topic string) int {
	h := sha256.Sum256([]byte(topic))
	return int(h[0]) % len(d.queues)
}
func (d *durableInbox) put(topic string, payload []byte) error {
	b, _ := json.Marshal(payload)
	envelope := model.RawMessage{TenantID: "mqtt-inbox", MessageID: ingressID(topic, payload), Source: "mqtt-receive-inbox", Headers: map[string]string{"topic": topic}, Payload: b}
	err := d.queues[d.shard(topic)].PutReceived(envelope)
	d.mu.Lock()
	d.lastError = err
	d.mu.Unlock()
	return err
}
func (d *durableInbox) health() error {
	d.mu.Lock()
	err := d.lastError
	if err == nil {
		for _, pending := range d.pending {
			if pending != nil {
				err = pending
				break
			}
		}
	}
	d.mu.Unlock()
	if err != nil {
		return fmt.Errorf("MQTT receive inbox: %w", err)
	}
	return nil
}

func (d *durableInbox) start(c *Client) {
	for index, queue := range d.queues {
		d.wg.Add(1)
		go func(index int, q *durablequeue.Queue) {
			defer d.wg.Done()
			for c.ctx.Err() == nil {
				d.drainMu[index].Lock()
				raw, found, err := q.Next()
				if err != nil {
					c.logger().Error("MQTT receive inbox read failed", "error", err)
				}
				if err != nil || !found {
					d.drainMu[index].Unlock()
					d.mu.Lock()
					d.pending[index] = err
					d.mu.Unlock()
					if !c.pause(100 * time.Millisecond) {
						return
					}
					continue
				}
				var payload []byte
				if err = json.Unmarshal(raw.Payload, &payload); err == nil {
					if raw.MessageID != ingressID(raw.Headers["topic"], payload) || route(raw.Headers["topic"]) == "" {
						err = Reject(errors.New("MQTT inbox envelope integrity mismatch"))
					} else {
						err = c.handle(raw.Headers["topic"], payload, raw.ReceivedAt)
					}
				} else {
					err = Reject(err)
				}
				if err == nil {
					err = q.Ack(raw)
				} else if permanent(err) {
					c.logger().Warn("MQTT receive quarantined after rejection", "messageId", raw.MessageID, "error", err)
					err = q.Reject(raw)
				} else if d.stuck(index, raw.MessageID, err) {
					c.logger().Error("MQTT receive quarantined after retrying too long", "messageId", raw.MessageID, "maxPendingAge", d.maxPendingAge.String(), "error", err)
					err = q.Reject(raw)
				}
				if err == nil {
					d.mu.Lock()
					delete(d.headFailures, index)
					d.mu.Unlock()
				}
				d.mu.Lock()
				d.pending[index] = err
				d.mu.Unlock()
				d.drainMu[index].Unlock()
				if err != nil {
					// 背压通常是短暂且可预期的，保留记录且避免为每个分片的每次重试都刷日志。
					if !errors.Is(err, model.ErrBackpressure) {
						c.logger().Warn("MQTT receive remains pending", "messageId", raw.MessageID, "error", err)
					}
					if !c.pause(time.Second) {
						return
					}
				}
			}
		}(index, queue)
	}
}

// stuck 记录分片队头的可重试失败，并判断其持续失败时长是否已超过 maxPendingAge。
func (d *durableInbox) stuck(index int, messageID string, err error) bool {
	if errors.Is(err, model.ErrBackpressure) || d.maxPendingAge <= 0 {
		return false
	}
	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	head, ok := d.headFailures[index]
	if !ok || head.messageID != messageID {
		d.headFailures[index] = headFailure{messageID: messageID, since: now}
		return false
	}
	return now.Sub(head.since) >= d.maxPendingAge
}

func (d *durableInbox) close() {
	d.wg.Wait()
	for _, q := range d.queues {
		_ = q.Close()
	}
	if d.lock != nil {
		unlockDirectory(d.lock)
		d.lock = nil
	}
}

// InboxCounts 向现有指标暴露持久化积压量及已隔离的失败数量。
func (c *Client) InboxCounts() (pending, rejected, corrupt int) {
	if c.inbox == nil {
		return
	}
	for _, q := range c.inbox.queues {
		pending += q.Depth()
		rejected += q.Rejected()
		corrupt += q.Corrupt()
	}
	return
}
