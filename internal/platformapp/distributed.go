package platformapp

import (
	"context"
	"encoding/json"
	"github.com/go-faster/city"
	"github.com/redis/go-redis/v9"
	"iot-platform/internal/adapters/clickhouse"
	"iot-platform/internal/adapters/kafka"
	"iot-platform/internal/adapters/s3"
	"iot-platform/internal/core"
	"iot-platform/internal/model"
	"iot-platform/internal/parser"
	"iot-platform/internal/ratelimit"
	"sync"
	"time"
)

type distributed struct {
	history *clickhouse.Repository
	stream  *kafka.Stream
	cache   *redis.Client
}

func (a *app) openDistributed() {
	p := a.cfg.Plane
	h, err := clickhouse.Open(a.ctx, p, a.repo)
	fatal(a.log, "open ClickHouse", err)
	archive, err := s3.Open(a.ctx, p)
	fatal(a.log, "open S3", err)
	k, err := kafka.Open(a.ctx, p)
	fatal(a.log, "open Kafka", err)
	cache := redis.NewClient(&redis.Options{Addr: p.RedisAddr, Password: p.RedisPassword})
	fatal(a.log, "open Redis", cache.Ping(a.ctx).Err())
	a.plane = &distributed{h, k, cache}
	a.limits = ratelimit.NewShared(cache)
	a.repo = h
	a.archive = archive
	a.stores.telemetryStats = h
	a.closers = append(a.closers, h.CloseShards, k.Close, func() { cache.Close() })
}
func (a *app) distributedRegistry() *parser.Registry {
	return parser.NewRegistry(parser.StandardParser{}, parser.ExternalParser{Root: a.cfg.DataDir, Archive: a.archive})
}

type dedupKey [2]uint64

func makeDedupKey(tenant, id, replay string) dedupKey {
	var stack [128]byte
	buf := stack[:0]
	if n := len(tenant) + len(id) + len(replay) + 2; n > len(stack) {
		buf = make([]byte, 0, n)
	}
	buf = append(buf, tenant...)
	buf = append(buf, 0)
	buf = append(buf, id...)
	buf = append(buf, 0)
	buf = append(buf, replay...)
	h := city.CH128(buf)
	return dedupKey{h.Low, h.High}
}

// partitionLane uses two pointer-free generations rotated every 5 minutes (10-minute
// dedup window) so the Go GC never scans dedup maps and rotation is O(1).
type partitionLane struct {
	state     core.StateCoalescer
	cur       map[dedupKey]struct{}
	prev      map[dedupKey]struct{}
	rotatedAt int64
}

func (a *app) consume() {
	a.engine.StartOutboxRelay(a.ctx)
	var lanes [kafka.Lanes]partitionLane
	now0 := time.Now().Unix()
	for i := range lanes {
		lanes[i] = partitionLane{
			state:     core.StateCoalescer{Write: a.postgresRepo.FlushStates, Limit: a.cfg.StateRows},
			cur:       map[dedupKey]struct{}{},
			rotatedAt: now0,
		}
	}
	writer := clickhouse.NewBatcher(a.plane.history, a.cfg.BatchRows, a.cfg.BatchInterval)
	defer writer.Close()
	const maxPerLane = 10000000 / kafka.Lanes
	err := a.plane.stream.Run(a.ctx, a.cfg.StateInterval, func(ctx context.Context, i int, batch []kafka.Input) error {
		lane := &lanes[i]
		now := time.Now().Unix()
		if now-lane.rotatedAt >= 300 || len(lane.cur) >= maxPerLane {
			lane.prev = lane.cur
			lane.cur = map[dedupKey]struct{}{}
			lane.rotatedAt = now
		}
		accepted := batch[:0]
		unique := make([]model.RawMessage, 0, len(batch))
		for _, v := range batch {
			r := v.Raw
			key := makeDedupKey(r.TenantID, r.MessageID, v.Replay)
			if _, ok := lane.cur[key]; ok {
				continue
			}
			if _, ok := lane.prev[key]; ok {
				continue
			}
			lane.cur[key] = struct{}{}
			accepted = append(accepted, v)
			unique = append(unique, r)
		}
		var recovered []model.RawMessage
		for _, v := range accepted {
			if v.Recovered && v.Replay == "" {
				recovered = append(recovered, v.Raw)
			}
		}
		var skip map[[3]string]bool
		if len(recovered) > 0 && a.plane != nil && a.plane.history != nil {
			var err error
			skip, err = a.plane.history.ExistingRaw(ctx, recovered)
			if err != nil {
				return err
			}
		}
		rows, err := a.engine.ProcessBatchSkip(ctx, unique, &lane.state, skip)
		if err != nil {
			return err
		}
		for j := range rows {
			rows[j].Replay = accepted[j].Replay != ""
			rows[j].Recovered = accepted[j].Recovered && !rows[j].Replay
			rows[j].RawJSON = accepted[j].RawJSON
			idx, err := json.Marshal(rows[j].Index)
			if err != nil {
				return err
			}
			rows[j].IdxJSON = string(idx)
			if rows[j].Message != nil {
				msgCopy := *rows[j].Message
				msgCopy.Raw = nil
				msg, err := json.Marshal(&msgCopy)
				if err != nil {
					return err
				}
				rows[j].MsgJSON = string(msg)
			}
		}
		return writer.Add(ctx, rows)
	}, func(ctx context.Context) error {
		if err := writer.Flush(ctx); err != nil {
			return err
		}
		var wg sync.WaitGroup
		errs := make([]error, len(lanes))
		for i := range lanes {
			idx := i
			wg.Go(func() {
				errs[idx] = lanes[idx].state.Flush(ctx, a.engine)
			})
		}
		wg.Wait()
		for _, e := range errs {
			if e != nil {
				return e
			}
		}
		return nil
	})
	if err != nil && a.ctx.Err() == nil {
		a.log.Error("processor stopped before offset commit", "error", err)
		a.cancel()
	}
}
