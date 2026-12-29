package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/model"
	"iot-platform/internal/ports"
)

const (
	busPollInterval         = 200 * time.Millisecond
	busCommitInterval       = 100 * time.Millisecond
	busCompactInterval      = time.Minute
	busCompactBudget        = 10 * time.Second
	busPublishLockNamespace = 1414283859 // 主题发布使用的 PostgreSQL 咨询锁命名空间。
	busMaxRestartDelay      = 30 * time.Second
)

type busRecord struct {
	ID        int64
	Topic     string
	Key       string
	Payload   []byte
	CreatedAt time.Time
}

type busStore interface {
	insertMessage(ctx context.Context, topic, key string, payload []byte) error
	ensureOffset(ctx context.Context, group, topic string) error
	loadOffset(ctx context.Context, group, topic string) (int64, error)
	saveOffset(ctx context.Context, group, topic string, committedID int64) error
	fetchBatch(ctx context.Context, topic string, afterID int64, limit int) ([]busRecord, error)
	countLag(ctx context.Context, topic, group string) (int64, error)
	listDeadLetters(ctx context.Context, topic string, limit int) (int64, []busRecord, error)
	getDeadLetter(ctx context.Context, topic string, id int64) (busRecord, error)
	compact(ctx context.Context) (int64, error)
	ping(ctx context.Context) error
}

type pgBusStore struct {
	db *gorm.DB
}

func (s *pgBusStore) insertMessage(ctx context.Context, topic, key string, payload []byte) error {
	// 在 nextval 分配 ID 之前先获取主题锁并持续到事务提交。
	// 消费者按 ID 推进，因此同一主题中较晚分配的 ID 绝不能早于较早发布的消息可见；
	// 哈希冲突只会串行化无关主题，不影响正确性。
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`SELECT pg_advisory_xact_lock($1, hashtext($2))`, int32(busPublishLockNamespace), topic).Error; err != nil {
			return err
		}
		return tx.Create(&eventBusMessageRow{Topic: topic, MessageKey: key, Payload: payload}).Error
	})
}

func (s *pgBusStore) ensureOffset(ctx context.Context, group, topic string) error {
	return s.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).
		Create(&eventBusOffsetRow{ConsumerGroup: group, Topic: topic, CommittedID: 0}).Error
}

func (s *pgBusStore) loadOffset(ctx context.Context, group, topic string) (int64, error) {
	if err := s.ensureOffset(ctx, group, topic); err != nil {
		return 0, err
	}
	var row eventBusOffsetRow
	err := s.db.WithContext(ctx).Select("committed_id").
		Where("consumer_group = ? AND topic = ?", group, topic).
		First(&row).Error
	return row.CommittedID, err
}

func (s *pgBusStore) saveOffset(ctx context.Context, group, topic string, committedID int64) error {
	return s.db.WithContext(ctx).Exec(`
		INSERT INTO event_bus_offset(consumer_group, topic, committed_id, updated_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (consumer_group, topic)
		DO UPDATE SET committed_id = GREATEST(event_bus_offset.committed_id, EXCLUDED.committed_id), updated_at = now()
	`, group, topic, committedID).Error
}

func toBusRecords(topic string, rows []eventBusMessageRow) []busRecord {
	out := make([]busRecord, len(rows))
	for i, r := range rows {
		out[i] = busRecord{ID: r.ID, Topic: topic, Key: r.MessageKey, Payload: r.Payload, CreatedAt: r.CreatedAt}
	}
	return out
}

func (s *pgBusStore) fetchBatch(ctx context.Context, topic string, afterID int64, limit int) ([]busRecord, error) {
	var rows []eventBusMessageRow
	if err := s.db.WithContext(ctx).
		Select("id", "message_key", "payload", "created_at").
		Where("topic = ? AND id > ?", topic, afterID).
		Order("id ASC").
		Limit(limit).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	return toBusRecords(topic, rows), nil
}

func (s *pgBusStore) countLag(ctx context.Context, topic, group string) (int64, error) {
	var lag int64
	err := s.db.WithContext(ctx).Raw(`
		SELECT count(*)
		FROM event_bus_message
		WHERE topic = $1
		  AND id > COALESCE((SELECT committed_id FROM event_bus_offset WHERE consumer_group = $2 AND topic = $1), 0)
	`, topic, group).Row().Scan(&lag)
	return lag, err
}

func (s *pgBusStore) listDeadLetters(ctx context.Context, topic string, limit int) (int64, []busRecord, error) {
	var total int64
	if err := s.db.WithContext(ctx).Model(&eventBusMessageRow{}).Where("topic = ?", topic).Count(&total).Error; err != nil {
		return 0, nil, err
	}
	if total == 0 {
		return 0, []busRecord{}, nil
	}
	var rows []eventBusMessageRow
	if err := s.db.WithContext(ctx).
		Select("id", "message_key", "payload", "created_at").
		Where("topic = ?", topic).
		Order("id DESC").
		Limit(limit).
		Find(&rows).Error; err != nil {
		return 0, nil, err
	}
	return total, toBusRecords(topic, rows), nil
}

func (s *pgBusStore) getDeadLetter(ctx context.Context, topic string, id int64) (busRecord, error) {
	var row eventBusMessageRow
	err := s.db.WithContext(ctx).
		Select("id", "message_key", "payload", "created_at").
		Where("topic = ? AND id = ?", topic, id).
		First(&row).Error
	if isNoRows(err) {
		return busRecord{Topic: topic}, model.ErrNotFound
	}
	return busRecord{ID: row.ID, Topic: topic, Key: row.MessageKey, Payload: row.Payload, CreatedAt: row.CreatedAt}, err
}

const (
	compactSubscribedSQL = `
		WITH min_offsets AS (
			SELECT topic, MIN(committed_id) AS min_id
			FROM event_bus_offset
			WHERE topic NOT LIKE 'iot.dlq.%' AND topic NOT LIKE '%.dlq'
			GROUP BY topic
		),
		victim AS (
			SELECT m.id
			FROM event_bus_message m
			JOIN min_offsets o ON m.topic = o.topic AND m.id <= o.min_id
			WHERE m.created_at < now() - interval '5 minutes'
			ORDER BY m.topic, m.id ASC
			LIMIT 5000
		)
		DELETE FROM event_bus_message
		WHERE id IN (SELECT id FROM victim)
	`
	compactUnsubscribedSQL = `
		WITH subscribed AS (
			SELECT DISTINCT topic FROM event_bus_offset
		),
		victim AS (
			SELECT m.id
			FROM event_bus_message m
			WHERE m.topic NOT LIKE 'iot.dlq.%'
			  AND m.topic NOT LIKE '%.dlq'
			  AND m.created_at < now() - interval '1 hour'
			  AND m.topic NOT IN (SELECT topic FROM subscribed)
			ORDER BY m.topic, m.id ASC
			LIMIT 5000
		)
		DELETE FROM event_bus_message
		WHERE id IN (SELECT id FROM victim)
	`
	compactRemainingSQL = `
		WITH offsets AS (
			SELECT topic, MIN(committed_id) AS min_id FROM event_bus_offset GROUP BY topic
		)
		SELECT count(*) FROM event_bus_message m
		LEFT JOIN offsets o ON o.topic = m.topic
		WHERE m.topic NOT LIKE 'iot.dlq.%' AND m.topic NOT LIKE '%.dlq' AND (
			(o.topic IS NOT NULL AND m.id <= o.min_id AND m.created_at < now() - interval '5 minutes')
			OR (o.topic IS NULL AND m.created_at < now() - interval '1 hour')
		)
	`
)

// compact 在时间预算内分小事务清理可回收记录。
// 每轮同时为已订阅与未订阅两类主题各清理一批，避免繁忙的已订阅主题饿死无订阅者的历史通知；
// 死信队列（DLQ）及未读记录始终保留。
func (s *pgBusStore) compact(ctx context.Context) (int64, error) {
	deadline := time.Now().Add(busCompactBudget)
	queries := []string{compactSubscribedSQL, compactUnsubscribedSQL}
	for {
		fullBatch := false
		for _, query := range queries {
			result := s.db.WithContext(ctx).Exec(query)
			if result.Error != nil {
				return 0, result.Error
			}
			fullBatch = fullBatch || result.RowsAffected == 5000
		}
		if !fullBatch {
			return 0, nil
		}
		if time.Now().After(deadline) {
			break
		}
	}
	// 仅在时间预算耗尽时统计剩余待清理条数；已排空的轮次已知无积压，避免每次定时扫描保留行。
	var remaining int64
	err := s.db.WithContext(ctx).Raw(compactRemainingSQL).Row().Scan(&remaining)
	return remaining, err
}

func (s *pgBusStore) ping(ctx context.Context) error {
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.PingContext(ctx)
}

// Bus 是基于 PostgreSQL 的持久化事件总线（EventBus），支持按消息键分区保序、
// 连续位点提交、瞬时故障阻塞保护、死信主题及积压指标统计。
type Bus struct {
	store        busStore
	tracker      *busTracker
	state        *consumerTracker
	metrics      BusMetrics
	mu           sync.Mutex
	closed       bool
	stopBg       context.CancelFunc
	subCancels   map[uint64]context.CancelFunc
	wg           sync.WaitGroup
	log          *slog.Logger
	lanes        int
	pollInterval time.Duration
	now          func() time.Time
	retryDelay   func(attempt int) time.Duration
	publishDLQ   func(ctx context.Context, topic, key string, payload []byte) error
	wake         map[string]map[string]chan struct{}
}

// NewBus 基于共享的 db 实例构造持久化的 PostgreSQL EventBus。
func NewBus(db *gorm.DB) *Bus {
	b := newBusWithStore(&pgBusStore{db: db})
	bgCtx, cancel := context.WithCancel(context.Background())
	b.stopBg = cancel
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		ticker := time.NewTicker(busCompactInterval)
		defer ticker.Stop()
		for {
			select {
			case <-bgCtx.Done():
				return
			case <-ticker.C:
				compactCtx, cCancel := context.WithTimeout(bgCtx, 15*time.Second)
				if err := b.compact(compactCtx); err != nil && bgCtx.Err() == nil {
					b.logger().Warn("compact postgres event bus", "error", err)
				}
				cCancel()
			}
		}
	}()
	return b
}

func newBusWithStore(store busStore) *Bus {
	b := &Bus{
		store:        store,
		tracker:      newBusTracker(),
		state:        newConsumerTracker(),
		lanes:        16,
		pollInterval: busPollInterval,
		now:          time.Now,
		retryDelay:   busBackoff,
		subCancels:   map[uint64]context.CancelFunc{},
		wake:         map[string]map[string]chan struct{}{},
	}
	b.publishDLQ = b.Publish
	return b
}

func (b *Bus) SetLogger(log *slog.Logger) {
	b.mu.Lock()
	b.log = log
	b.mu.Unlock()
}

func (b *Bus) SetMetrics(m BusMetrics) {
	b.tracker.SetMetrics(m)
	b.mu.Lock()
	b.metrics = m
	b.mu.Unlock()
}

func (b *Bus) compact(ctx context.Context) error {
	remaining, err := b.store.compact(ctx)
	b.mu.Lock()
	m := b.metrics
	b.mu.Unlock()
	if m != nil {
		value := float64(remaining)
		if err != nil {
			value = math.NaN()
		}
		m.Set("postgres_bus_compaction_pending", value)
	}
	return err
}

func (b *Bus) SetConsumerConcurrency(lanes int) {
	b.mu.Lock()
	b.lanes = lanes
	b.mu.Unlock()
}

func (b *Bus) SetMaxBlock(d time.Duration) {
	b.tracker.SetMaxBlock(d)
}

func (b *Bus) logger() *slog.Logger {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.log != nil {
		return b.log
	}
	return slog.Default()
}

func (b *Bus) wakeTopic(topic, group string) <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	groups := b.wake[topic]
	if groups == nil {
		groups = map[string]chan struct{}{}
		b.wake[topic] = groups
	}
	ch := groups[group]
	if ch == nil {
		ch = make(chan struct{}, 1)
		groups[group] = ch
	}
	return ch
}

func (b *Bus) notifyTopic(topic string) {
	b.mu.Lock()
	var channels []chan struct{}
	for _, ch := range b.wake[topic] {
		channels = append(channels, ch)
	}
	b.mu.Unlock()
	for _, ch := range channels {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (b *Bus) notifyAll() {
	b.mu.Lock()
	var channels []chan struct{}
	for _, groups := range b.wake {
		for _, ch := range groups {
			channels = append(channels, ch)
		}
	}
	b.mu.Unlock()
	for _, ch := range channels {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (b *Bus) Publish(ctx context.Context, topic, key string, payload []byte) error {
	if err := b.store.insertMessage(ctx, topic, key, payload); err != nil {
		return err
	}
	b.notifyTopic(topic)
	return nil
}

func (b *Bus) Subscribe(ctx context.Context, topic, group string, h ports.Handler) error {
	fullGroup := "iot-platform-" + group
	if err := b.store.ensureOffset(ctx, fullGroup, topic); err != nil {
		b.logger().Warn("initialize postgres event bus offset", "topic", topic, "group", group, "error", err)
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return errors.New("postgres event bus is closed")
	}
	subCtx, subCancel := context.WithCancel(ctx)
	subID := b.state.AddSubscription(topic, fullGroup)
	b.subCancels[subID] = subCancel
	lanes := max(b.lanes, 1)
	b.wg.Add(1)
	b.mu.Unlock()
	go func() {
		defer b.wg.Done()
		defer subCancel()
		defer func() {
			_, _, stillActive := b.state.RemoveSubscription(subID)
			b.mu.Lock()
			delete(b.subCancels, subID)
			if !stillActive {
				if groups := b.wake[topic]; groups != nil {
					delete(groups, fullGroup)
					if len(groups) == 0 {
						delete(b.wake, topic)
					}
				}
			}
			b.mu.Unlock()
		}()
		b.supervise(subCtx, topic, group, busMaxRestartDelay, func() error {
			return b.consume(subCtx, topic, group, fullGroup, lanes, h)
		})
	}()
	return nil
}

func (b *Bus) consume(ctx context.Context, topic, group, fullGroup string, lanes int, h ports.Handler) error {
	committed, err := b.store.loadOffset(ctx, fullGroup, topic)
	if err != nil {
		return err
	}
	b.state.ClearError(group)
	loopCtx, stopLoop := context.WithCancel(ctx)
	defer stopLoop()
	tracker := newSeqTracker(committed)
	queues := make([]chan busRecord, lanes)
	var workers sync.WaitGroup
	for i := range queues {
		queues[i] = make(chan busRecord, 16)
		workers.Add(1)
		go func(queue <-chan busRecord) {
			defer workers.Done()
			for rec := range queue {
				if loopCtx.Err() == nil && b.handle(loopCtx, topic, group, h, rec) {
					tracker.finish(rec.ID)
				}
				b.state.Finished(group, b.now())
			}
		}(queues[i])
	}

	commitCtx, stopCommits := context.WithCancel(context.Background())
	commitDone := make(chan struct{})
	go func() {
		defer close(commitDone)
		ticker := time.NewTicker(busCommitInterval)
		defer ticker.Stop()
		for {
			select {
			case <-commitCtx.Done():
				finalCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				b.commitReady(finalCtx, fullGroup, topic, tracker)
				cancel()
				return
			case <-ticker.C:
				b.commitReady(loopCtx, fullGroup, topic, tracker)
			}
		}
	}()

	wakeCh := b.wakeTopic(topic, fullGroup)
	cursor := committed
	var fetchErr error
	for loopCtx.Err() == nil && !b.isClosed() {
		batch, err := b.store.fetchBatch(loopCtx, topic, cursor, 256)
		if err != nil {
			if loopCtx.Err() == nil {
				fetchErr = err
			}
			break
		}
		b.state.ClearError(group)
		if len(batch) == 0 {
			timer := time.NewTimer(b.pollInterval)
			select {
			case <-loopCtx.Done():
				timer.Stop()
			case <-wakeCh:
				timer.Stop()
			case <-timer.C:
			}
			continue
		}
		for _, rec := range batch {
			if loopCtx.Err() != nil {
				break
			}
			tracker.start(rec.ID)
			b.state.Started(group, b.now())
			select {
			case queues[busLaneFor(rec.Key, rec.ID, lanes)] <- rec:
				cursor = rec.ID
			case <-loopCtx.Done():
				b.state.Finished(group, b.now())
			}
			if loopCtx.Err() != nil {
				break
			}
		}
	}

	for _, q := range queues {
		close(q)
	}
	workers.Wait()
	stopLoop()
	stopCommits()
	<-commitDone
	return fetchErr
}

// supervise 在 ctx 结束或总线关闭前以指数退避自动重启消费循环，并在订阅退出时清除瞬时消费组错误。
func (b *Bus) supervise(ctx context.Context, topic, group string, maxDelay time.Duration, consume func() error) {
	defer b.state.ClearError(group)
	delay := time.Second
	for ctx.Err() == nil && !b.isClosed() {
		err := consume()
		if err == nil || ctx.Err() != nil || b.isClosed() {
			return
		}
		b.state.SetError(group, err, b.isClosed())
		b.logger().Error("postgres event bus consumer stopped; restarting", "topic", topic, "group", group, "retryIn", delay.String(), "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, maxDelay)
	}
}

func (b *Bus) commitReady(ctx context.Context, fullGroup, topic string, tracker *seqTracker) {
	ready, ok := tracker.ready()
	if !ok {
		return
	}
	if err := busRetryUntilSuccess(ctx, 250*time.Millisecond, func() error {
		return b.store.saveOffset(ctx, fullGroup, topic, ready)
	}); err == nil {
		tracker.markCommitted(ready)
	}
}

// handle 持续调用 h 直至消息处理完成或 ctx 结束：
//   - 处理成功则确认完成；
//   - 返回 model.ErrPermanent 则立即转入死信队列；
//   - 其他错误按退避策略重试；若期间同组其他消息处理成功或超过 maxBlock，则转入死信队列。
func (b *Bus) handle(ctx context.Context, topic, group string, h ports.Handler, rec busRecord) bool {
	var handleErr error
	firstFailure := time.Time{}
	blockID := uint64(0)
	defer func() {
		if blockID != 0 {
			b.tracker.Unblock(group, blockID, b.now())
		}
	}()
	for attempt := 1; ; attempt++ {
		handleErr = h(ctx, rec.Payload)
		if handleErr == nil {
			b.tracker.Succeeded(group, b.now())
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if errors.Is(handleErr, model.ErrPermanent) {
			break
		}
		now := b.now()
		if firstFailure.IsZero() {
			firstFailure = now
		}
		if attempt >= busInitialAttempts {
			if b.tracker.SucceededSince(group, firstFailure) || now.Sub(firstFailure) >= b.tracker.MaxBlockDuration() {
				break
			}
			if blockID == 0 {
				blockID = b.tracker.Block(group, firstFailure, now)
				b.logger().Warn("message processing blocked by a transient failure; retrying until dependencies recover", "topic", topic, "group", group, "error", handleErr)
			}
			b.tracker.Count("consumer_retry_total")
			b.tracker.UpdateBlockedGauge(group, now)
		}
		timer := time.NewTimer(b.retryDelay(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
	dlq := encodeDeadLetter(topic, group, handleErr, rec.Payload)
	if busRetryUntilSuccess(ctx, 250*time.Millisecond, func() error {
		return b.publishDLQ(ctx, model.DLQTopic(group), rec.Key, dlq)
	}) != nil {
		return false
	}
	b.tracker.Count("dlq_published_total", "dlq_published_"+MetricGroup(group)+"_total")
	b.logger().Error("message moved to dead-letter topic", "topic", topic, "group", group, "error", handleErr)
	return true
}

func (b *Bus) Health(ctx context.Context) error {
	if err := b.state.Health("postgres event bus consumer unhealthy", b.now()); err != nil {
		return err
	}
	return b.store.ping(ctx)
}

func (b *Bus) Close() error {
	b.mu.Lock()
	b.closed = true
	stopBg := b.stopBg
	cancels := make([]context.CancelFunc, 0, len(b.subCancels))
	for _, cancel := range b.subCancels {
		cancels = append(cancels, cancel)
	}
	b.subCancels = map[uint64]context.CancelFunc{}
	b.mu.Unlock()
	if stopBg != nil {
		stopBg()
	}
	for _, cancel := range cancels {
		cancel()
	}
	b.notifyAll()
	b.wg.Wait()
	return nil
}

// ConsumerLag 返回各已订阅消费组的未提交消息积压数。
func (b *Bus) ConsumerLag(ctx context.Context) (map[string]int64, error) {
	subs := b.state.UniqueSubscriptions()
	lags := map[string]int64{}
	for _, s := range subs {
		lag, err := b.store.countLag(ctx, s.Topic, s.Group)
		if err != nil {
			return nil, fmt.Errorf("consumer lag of %s on %s: %w", s.Group, s.Topic, err)
		}
		lags[s.Group] += lag
	}
	return lags, nil
}

// GroupLag 返回指定消费组跨多个主题的总积压数。
func (b *Bus) GroupLag(ctx context.Context, group string, topics ...string) (int64, error) {
	fullGroup := "iot-platform-" + group
	var total int64
	for _, topic := range topics {
		lag, err := b.store.countLag(ctx, topic, fullGroup)
		if err != nil {
			return 0, fmt.Errorf("consumer lag of %s on %s: %w", group, topic, err)
		}
		total += lag
	}
	return total, nil
}

// DeadLetters 返回指定消费组保留的死信总数及最新死信条目。
func (b *Bus) DeadLetters(ctx context.Context, group string, limit int) (int64, []model.DeadLetter, error) {
	if _, ok := model.DeadLetterGroups[group]; !ok {
		return 0, nil, fmt.Errorf("unknown dead-letter group %q", group)
	}
	limit = min(max(limit, 1), 200)
	total, records, err := b.store.listDeadLetters(ctx, model.DLQTopic(group), limit)
	if err != nil {
		return 0, nil, err
	}
	items := make([]model.DeadLetter, 0, len(records))
	for _, r := range records {
		items = append(items, decodeDeadLetter(group, 0, r.ID, r.CreatedAt, r.Key, r.Payload))
	}
	return total, items, nil
}

// ReplayDeadLetter 将单条死信的原始载荷重新发布回该消费组的源主题。
func (b *Bus) ReplayDeadLetter(ctx context.Context, group string, partition int, offset int64) (model.DeadLetter, error) {
	target, ok := model.DeadLetterGroups[group]
	if !ok {
		return model.DeadLetter{}, fmt.Errorf("unknown dead-letter group %q", group)
	}
	if partition != 0 {
		return model.DeadLetter{}, fmt.Errorf("dead letter %d/%d not found: %w", partition, offset, model.ErrNotFound)
	}
	rec, err := b.store.getDeadLetter(ctx, model.DLQTopic(group), offset)
	if err != nil {
		return model.DeadLetter{}, fmt.Errorf("dead letter %d/%d not found: %w", partition, offset, err)
	}
	payload, err := extractReplayPayload(rec.Payload, target, partition, offset)
	if err != nil {
		return model.DeadLetter{}, err
	}
	if err = b.Publish(ctx, target, rec.Key, payload); err != nil {
		return model.DeadLetter{}, err
	}
	return decodeDeadLetter(group, 0, rec.ID, rec.CreatedAt, rec.Key, rec.Payload), nil
}

func (b *Bus) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

type seqTracker struct {
	mu        sync.Mutex
	pending   []int64
	done      map[int64]bool
	lastDone  int64
	committed int64
}

func newSeqTracker(initialCommitted int64) *seqTracker {
	return &seqTracker{
		done:      map[int64]bool{},
		lastDone:  initialCommitted,
		committed: initialCommitted,
	}
}

func (t *seqTracker) start(id int64) {
	t.mu.Lock()
	t.pending = append(t.pending, id)
	t.mu.Unlock()
}

func (t *seqTracker) finish(id int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.done[id] = true
	for len(t.pending) > 0 && t.done[t.pending[0]] {
		head := t.pending[0]
		delete(t.done, head)
		t.pending = t.pending[1:]
		if head > t.lastDone {
			t.lastDone = head
		}
	}
}

func (t *seqTracker) ready() (int64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lastDone > t.committed {
		return t.lastDone, true
	}
	return 0, false
}

func (t *seqTracker) markCommitted(id int64) {
	t.mu.Lock()
	if id > t.committed {
		t.committed = id
	}
	t.mu.Unlock()
}
