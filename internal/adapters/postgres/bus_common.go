package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"
	"sync"
	"time"

	"iot-platform/internal/model"
)

const (
	// busInitialAttempts 为判定失败属于单条消息异常还是下游依赖故障前的初始重试次数。
	busInitialAttempts = 3
	// busDefaultMaxBlock 限制下游依赖故障最多可阻塞消息的时长，超时后转入死信主题。
	busDefaultMaxBlock = 30 * time.Minute
	// busConsumerStallAfter 指定在途消息持续无进展超过该时长时，将消费者判定为不健康。
	busConsumerStallAfter = 2 * time.Minute
	// busMaxDeadLetterPreview 限制 DeadLetters 返回的载荷预览文本最大长度。
	busMaxDeadLetterPreview = 4096
)

// BusMetrics 接收消费者计数器与仪表指标，由 *metrics.Registry 实现。
type BusMetrics interface {
	Inc(string)
	Set(string, float64)
}

// busTracker 记录各消费组的处理成功时间、故障阻塞状态与运行指标。
type busTracker struct {
	mu          sync.Mutex
	metrics     BusMetrics
	maxBlock    time.Duration
	lastSuccess map[string]time.Time
	blocked     map[string]map[uint64]time.Time
	blockSeq    uint64
}

func newBusTracker() *busTracker {
	return &busTracker{
		lastSuccess: map[string]time.Time{},
		blocked:     map[string]map[uint64]time.Time{},
	}
}

func (t *busTracker) SetMetrics(m BusMetrics) {
	t.mu.Lock()
	t.metrics = m
	t.mu.Unlock()
}

func (t *busTracker) SetMaxBlock(d time.Duration) {
	t.mu.Lock()
	t.maxBlock = d
	t.mu.Unlock()
}

func (t *busTracker) MaxBlockDuration() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.maxBlock <= 0 {
		return busDefaultMaxBlock
	}
	return t.maxBlock
}

func (t *busTracker) Succeeded(group string, now time.Time) {
	t.mu.Lock()
	t.lastSuccess[group] = now
	t.mu.Unlock()
}

func (t *busTracker) SucceededSince(group string, since time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lastSuccess[group].After(since)
}

// Block 记录因瞬时故障被阻塞的消息；仪表指标 consumer_blocked_seconds_<group> 反映当前最长阻塞时长。
func (t *busTracker) Block(group string, since, now time.Time) uint64 {
	t.mu.Lock()
	t.blockSeq++
	id := t.blockSeq
	if t.blocked[group] == nil {
		t.blocked[group] = map[uint64]time.Time{}
	}
	t.blocked[group][id] = since
	t.mu.Unlock()
	t.UpdateBlockedGauge(group, now)
	return id
}

func (t *busTracker) Unblock(group string, id uint64, now time.Time) {
	t.mu.Lock()
	delete(t.blocked[group], id)
	t.mu.Unlock()
	t.UpdateBlockedGauge(group, now)
}

func (t *busTracker) UpdateBlockedGauge(group string, now time.Time) {
	t.mu.Lock()
	m := t.metrics
	oldest := time.Time{}
	for _, since := range t.blocked[group] {
		if oldest.IsZero() || since.Before(oldest) {
			oldest = since
		}
	}
	t.mu.Unlock()
	if m == nil {
		return
	}
	seconds := 0.0
	if !oldest.IsZero() {
		seconds = now.Sub(oldest).Seconds()
	}
	m.Set("consumer_blocked_seconds_"+MetricGroup(group), seconds)
}

func (t *busTracker) Count(names ...string) {
	t.mu.Lock()
	m := t.metrics
	t.mu.Unlock()
	if m != nil {
		for _, name := range names {
			m.Inc(name)
		}
	}
}

// MetricGroup 将消费组名称转换为指标名称片段。
func MetricGroup(group string) string {
	return strings.NewReplacer("iot-platform-", "", "-", "_", ".", "_").Replace(group)
}

// busBackoff 从 250ms 起按平方递增退避时长，上限 30s。
func busBackoff(attempt int) time.Duration {
	return min(time.Duration(attempt*attempt)*250*time.Millisecond, 30*time.Second)
}

// busRetryUntilSuccess 按固定间隔 delay 重试 op，直至成功或 ctx 结束。
func busRetryUntilSuccess(ctx context.Context, delay time.Duration, op func() error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := op(); err == nil {
			return nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// encodeDeadLetter 将失败消息载荷及错误元数据封装为 JSON。
func encodeDeadLetter(topic, group string, cause error, payload []byte) []byte {
	message := struct {
		SourceTopic     string          `json:"sourceTopic"`
		ConsumerGroup   string          `json:"consumerGroup"`
		RetryCount      int             `json:"retryCount"`
		Error           string          `json:"error"`
		Payload         json.RawMessage `json:"payload"`
		PayloadEncoding string          `json:"payloadEncoding,omitempty"`
	}{SourceTopic: topic, ConsumerGroup: group, RetryCount: busInitialAttempts, Error: cause.Error()}
	if json.Valid(payload) {
		message.Payload = json.RawMessage(payload)
	} else {
		message.Payload, _ = json.Marshal(base64.StdEncoding.EncodeToString(payload))
		message.PayloadEncoding = "base64"
	}
	body, _ := json.Marshal(message)
	return body
}

// decodeDeadLetter 将存储的死信信封解析为 model.DeadLetter。
func decodeDeadLetter(group string, partition int, offset int64, ts time.Time, key string, raw []byte) model.DeadLetter {
	var body struct {
		SourceTopic     string          `json:"sourceTopic"`
		Error           string          `json:"error"`
		RetryCount      int             `json:"retryCount"`
		Payload         json.RawMessage `json:"payload"`
		PayloadEncoding string          `json:"payloadEncoding"`
	}
	item := model.DeadLetter{Group: group, Partition: partition, Offset: offset, Time: ts, Key: key}
	if json.Unmarshal(raw, &body) != nil {
		item.Error = "死信内容无法解析"
		return item
	}
	item.SourceTopic, item.Error, item.RetryCount, item.PayloadEncoding = body.SourceTopic, body.Error, body.RetryCount, body.PayloadEncoding
	payload := string(body.Payload)
	if body.PayloadEncoding == "base64" {
		_ = json.Unmarshal(body.Payload, &payload)
	}
	payload, item.Truncated = model.TruncateUTF8Bytes(payload, busMaxDeadLetterPreview)
	item.Payload = payload
	return item
}

// extractReplayPayload 校验死信信封归属目标主题 target，并解码其原始载荷字节用于重新发布。
func extractReplayPayload(raw []byte, target string, partition int, offset int64) ([]byte, error) {
	var body struct {
		SourceTopic     string          `json:"sourceTopic"`
		Payload         json.RawMessage `json:"payload"`
		PayloadEncoding string          `json:"payloadEncoding"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || body.SourceTopic != target {
		return nil, fmt.Errorf("dead letter %d/%d does not belong to %s", partition, offset, target)
	}
	payload := []byte(body.Payload)
	if body.PayloadEncoding == "base64" {
		var encoded string
		if err := json.Unmarshal(body.Payload, &encoded); err != nil {
			return nil, err
		}
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, err
		}
		payload = decoded
	}
	return payload, nil
}

// busLaneFor 使用 FNV-1a 将非空消息键映射到确定的消费通道；消息键为空时回退为按序号取模。
func busLaneFor(key string, fallback int64, lanes int) int {
	if lanes <= 1 {
		return 0
	}
	if key == "" {
		return int(fallback % int64(lanes))
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(lanes))
}

// busSubscription 标识一条已注册的 topic/group 消费者订阅。
type busSubscription struct {
	ID    uint64
	Topic string
	Group string
}

// busGroupProgress 记录消费组当前在途消息数及最近一次完成时间。
type busGroupProgress struct {
	InFlight int64
	LastDone time.Time
}

// consumerTracker 集中管理 PostgreSQL 事件总线的活跃订阅、消费者错误及各组在途进度。
type consumerTracker struct {
	mu        sync.Mutex
	nextSubID uint64
	subs      map[uint64]busSubscription
	errors    map[string]error
	progress  map[string]*busGroupProgress
}

func newConsumerTracker() *consumerTracker {
	return &consumerTracker{
		subs:     map[uint64]busSubscription{},
		errors:   map[string]error{},
		progress: map[string]*busGroupProgress{},
	}
}

func (t *consumerTracker) AddSubscription(topic, group string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nextSubID++
	id := t.nextSubID
	t.subs[id] = busSubscription{ID: id, Topic: topic, Group: group}
	return id
}

// RemoveSubscription 删除指定 id 的订阅，并返回其 topic、group 以及是否仍有其他活跃订阅使用同一组合。
func (t *consumerTracker) RemoveSubscription(id uint64) (topic, group string, stillActive bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	sub, ok := t.subs[id]
	if !ok {
		return "", "", false
	}
	delete(t.subs, id)
	for _, other := range t.subs {
		if other.Topic == sub.Topic && other.Group == sub.Group {
			return sub.Topic, sub.Group, true
		}
	}
	return sub.Topic, sub.Group, false
}

// UniqueSubscriptions 返回按 (topic, group) 去重后的活跃订阅列表。
func (t *consumerTracker) UniqueSubscriptions() []busSubscription {
	t.mu.Lock()
	defer t.mu.Unlock()
	seen := make(map[string]busSubscription, len(t.subs))
	for _, s := range t.subs {
		seen[s.Topic+"\x00"+s.Group] = s
	}
	out := make([]busSubscription, 0, len(seen))
	for _, s := range seen {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Group < out[j].Group
	})
	return out
}

func (t *consumerTracker) SetError(group string, err error, closed bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err == nil {
		delete(t.errors, group)
		return
	}
	if !closed {
		t.errors[group] = err
	}
}

func (t *consumerTracker) ClearError(group string) {
	t.mu.Lock()
	delete(t.errors, group)
	t.mu.Unlock()
}

func (t *consumerTracker) Started(group string, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.progress[group]
	if p == nil {
		p = &busGroupProgress{LastDone: now}
		t.progress[group] = p
	}
	if p.InFlight == 0 {
		p.LastDone = now
	}
	p.InFlight++
}

func (t *consumerTracker) Finished(group string, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.progress[group]; p != nil {
		if p.InFlight > 0 {
			p.InFlight--
		}
		p.LastDone = now
	}
}

func (t *consumerTracker) Health(prefix string, now time.Time) error {
	t.mu.Lock()
	failed := make([]string, 0, len(t.errors))
	for group, err := range t.errors {
		failed = append(failed, group+": "+err.Error())
	}
	for group, p := range t.progress {
		if p.InFlight > 0 && now.Sub(p.LastDone) > busConsumerStallAfter {
			failed = append(failed, fmt.Sprintf("%s: %d messages without progress for %s", group, p.InFlight, now.Sub(p.LastDone).Round(time.Second)))
		}
	}
	t.mu.Unlock()
	if len(failed) > 0 {
		sort.Strings(failed)
		return fmt.Errorf("%s: %s", prefix, strings.Join(failed, "; "))
	}
	return nil
}
