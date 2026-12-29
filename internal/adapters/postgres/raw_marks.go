package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"iot-platform/internal/model"
)

// rawMarks 将每条原始消息在 raw_archive_index 上的两类状态更新——“已发布到队列”与“已尝试解析”——
// 按类别每数毫秒合并为一次批量 UPDATE，而非逐条执行语句。
// 它们不在正确性关键路径上：丢失发布标记只会导致发布重试任务重发（消费端按消息幂等处理），
// 丢失解析标记只会使解析状态保持未知；发布失败仍会同步落库记录。
type rawMarks struct {
	r       *Repository
	mu      sync.Mutex
	publish map[rawKey]publishMark
	parse   map[rawKey]parseMark
	wake    chan struct{}
	done    chan struct{}
	stopped chan struct{}
}

// rawKey 标识单条原始消息；receivedAt（未知时为 0）用于定位其所在的按月分区。
type rawKey struct {
	tenant, id string
	receivedAt int64
}

type publishMark struct {
	at       int64
	attempts int
}

type parseMark struct {
	at       int64
	message  string
	attempts int
}

const (
	rawMarkInterval   = 50 * time.Millisecond
	rawMarkBatch      = 2000
	rawMarkMaxRetries = 5
	rawMarkMaxPending = 50000
)

func newRawMarks(r *Repository) *rawMarks {
	m := &rawMarks{r: r, publish: map[rawKey]publishMark{}, parse: map[rawKey]parseMark{}, wake: make(chan struct{}, 1), done: make(chan struct{}), stopped: make(chan struct{})}
	go m.run()
	return m
}

func (m *rawMarks) addPublished(tenant, id string, receivedAt, at int64) {
	k := rawKey{tenant, id, receivedAt}
	m.mu.Lock()
	if _, exists := m.publish[k]; exists || len(m.publish) < rawMarkMaxPending {
		m.publish[k] = publishMark{at: at}
	}
	full := len(m.publish) >= rawMarkBatch
	m.mu.Unlock()
	if full {
		m.signal()
	}
}

func (m *rawMarks) addParsed(tenant, id string, receivedAt, at int64, message string) {
	k := rawKey{tenant, id, receivedAt}
	clean := model.SanitizePGText(message)
	m.mu.Lock()
	if _, exists := m.parse[k]; exists || len(m.parse) < rawMarkMaxPending {
		m.parse[k] = parseMark{at: at, message: clean}
	}
	full := len(m.parse) >= rawMarkBatch
	m.mu.Unlock()
	if full {
		m.signal()
	}
}

func (m *rawMarks) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *rawMarks) run() {
	defer close(m.stopped)
	ticker := time.NewTicker(rawMarkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.done:
			m.flush()
			return
		case <-ticker.C:
		case <-m.wake:
		}
		m.flush()
	}
}

// markMonth 返回标记所属的分区月份；零值月份用于归集接收时间未知的标记（匹配全部分区）。
func markMonth(receivedAt int64) time.Time {
	if receivedAt <= 0 {
		return time.Time{}
	}
	return monthStart(time.UnixMilli(receivedAt))
}

// monthRange 通过常量时间范围将批量更新限定在单个按月分区内，便于查询规划器执行分区裁剪。
func monthRange(month time.Time) string {
	if month.IsZero() {
		return ""
	}
	return fmt.Sprintf(" AND r.received_at >= %d AND r.received_at < %d", month.UnixMilli(), month.AddDate(0, 1, 0).UnixMilli())
}

const (
	publishBatchSQL = `UPDATE raw_archive_index AS r SET publish_attempts=r.publish_attempts+1,last_publish_error='',published_at=v.at
FROM unnest($1::text[],$2::text[],$3::bigint[]) AS v(tenant,id,at) WHERE r.tenant_id=v.tenant AND r.message_id=v.id`
	parseBatchSQL = `UPDATE raw_archive_index AS r SET parse_attempted_at=v.at,parse_error=v.message
FROM unnest($1::text[],$2::text[],$3::bigint[],$4::text[]) AS v(tenant,id,at,message) WHERE r.tenant_id=v.tenant AND r.message_id=v.id`
)

func bucketMarksByMonth[V any](marks map[rawKey]V) map[time.Time]map[rawKey]V {
	byMonth := make(map[time.Time]map[rawKey]V)
	for k, v := range marks {
		month := markMonth(k.receivedAt)
		if byMonth[month] == nil {
			byMonth[month] = map[rawKey]V{}
		}
		byMonth[month][k] = v
	}
	return byMonth
}

func requeueFailedMarks[V any](
	mu *sync.Mutex,
	pending map[rawKey]V,
	group map[rawKey]V,
	batchErr error,
	execOne func(rawKey, V) error,
	nextAttempt func(V) (V, bool),
	dropMsg string,
) {
	failed := group
	lastErr := batchErr
	if len(group) > 1 {
		failed = make(map[rawKey]V, len(group))
		for k, v := range group {
			if err := execOne(k, v); err != nil {
				lastErr = err
				failed[k] = v
			}
		}
	}
	dropped := 0
	mu.Lock()
	for k, v := range failed {
		next, keep := nextAttempt(v)
		if !keep {
			dropped++
			continue
		}
		if _, newer := pending[k]; !newer && len(pending) < rawMarkMaxPending {
			pending[k] = next
		}
	}
	mu.Unlock()
	if dropped > 0 {
		slog.Default().Warn(dropMsg, "dropped", dropped, "error", lastErr)
	}
}

// flush 按类别和分区月份分批落库待刷写标记；失败时隔离出错条目并限制重试次数，
// 防止单条非法标记拖垮整月批次或导致内存无限增长。
func (m *rawMarks) flush() {
	m.mu.Lock()
	publish, parse := m.publish, m.parse
	m.publish, m.parse = map[rawKey]publishMark{}, map[rawKey]parseMark{}
	m.mu.Unlock()
	if len(publish) == 0 && len(parse) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for month, group := range bucketMarksByMonth(publish) {
		m.flushPublishGroup(ctx, month, group)
	}
	for month, group := range bucketMarksByMonth(parse) {
		m.flushParseGroup(ctx, month, group)
	}
}

func (m *rawMarks) flushPublishGroup(ctx context.Context, month time.Time, group map[rawKey]publishMark) {
	tenants, ids, ats := make([]string, 0, len(group)), make([]string, 0, len(group)), make([]int64, 0, len(group))
	for k, v := range group {
		tenants, ids, ats = append(tenants, k.tenant), append(ids, k.id), append(ats, v.at)
	}
	query := publishBatchSQL + monthRange(month)
	if err := m.r.db.WithContext(ctx).Exec(query, pgTextArray(tenants), pgTextArray(ids), pgInt64Array(ats)).Error; err != nil {
		requeueFailedMarks(&m.mu, m.publish, group, err,
			func(k rawKey, v publishMark) error {
				return m.r.db.WithContext(ctx).Exec(query, pgTextArray([]string{k.tenant}), pgTextArray([]string{k.id}), pgInt64Array([]int64{v.at})).Error
			},
			func(v publishMark) (publishMark, bool) {
				v.attempts++
				return v, v.attempts < rawMarkMaxRetries
			},
			"dropped raw publish marks after retry limit",
		)
	}
}

func (m *rawMarks) flushParseGroup(ctx context.Context, month time.Time, group map[rawKey]parseMark) {
	tenants, ids, ats, messages := make([]string, 0, len(group)), make([]string, 0, len(group)), make([]int64, 0, len(group)), make([]string, 0, len(group))
	for k, v := range group {
		tenants, ids, ats, messages = append(tenants, k.tenant), append(ids, k.id), append(ats, v.at), append(messages, v.message)
	}
	query := parseBatchSQL + monthRange(month)
	if err := m.r.db.WithContext(ctx).Exec(query, pgTextArray(tenants), pgTextArray(ids), pgInt64Array(ats), pgTextArray(messages)).Error; err != nil {
		requeueFailedMarks(&m.mu, m.parse, group, err,
			func(k rawKey, v parseMark) error {
				return m.r.db.WithContext(ctx).Exec(query, pgTextArray([]string{k.tenant}), pgTextArray([]string{k.id}), pgInt64Array([]int64{v.at}), pgTextArray([]string{v.message})).Error
			},
			func(v parseMark) (parseMark, bool) {
				v.attempts++
				return v, v.attempts < rawMarkMaxRetries
			},
			"dropped raw parse marks after retry limit",
		)
	}
}

// close 刷写所有待处理标记并停止后台写入协程。
func (m *rawMarks) close() {
	select {
	case <-m.done:
	default:
		close(m.done)
	}
	<-m.stopped
}
