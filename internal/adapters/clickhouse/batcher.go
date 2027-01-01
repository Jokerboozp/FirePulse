package clickhouse

import (
	"context"
	"iot-platform/internal/core"
	"slices"
	"sync"
	"time"
)

type block struct {
	rows []core.Decoded
	ack  chan error
}
type Batcher struct {
	queues []chan block
	wg     sync.WaitGroup
}

func NewBatcher(r *Repository, limit int, interval time.Duration) *Batcher {
	b := &Batcher{queues: make([]chan block, len(r.shards))}
	for i, c := range r.shards {
		q := make(chan block, 2)
		b.queues[i] = q
		conn := c
		b.wg.Go(func() {
			const shardWriters = 2
			jobs := make(chan []core.Decoded, shardWriters)
			var writers sync.WaitGroup
			var inflight sync.WaitGroup
			var errMu sync.Mutex
			var failure error
			getErr := func() error {
				errMu.Lock()
				e := failure
				errMu.Unlock()
				return e
			}
			setErr := func(e error) {
				if e == nil {
					return
				}
				errMu.Lock()
				if failure == nil {
					failure = e
				}
				errMu.Unlock()
			}
			for range shardWriters {
				writers.Go(func() {
					for batch := range jobs {
						if getErr() == nil {
							ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
							setErr(write(ctx, conn, batch))
							cancel()
						}
						inflight.Done()
					}
				})
			}
			defer func() {
				close(jobs)
				writers.Wait()
			}()

			tick := time.NewTicker(interval)
			defer tick.Stop()
			var pending []core.Decoded
			dispatch := func() {
				if len(pending) == 0 {
					return
				}
				if getErr() != nil {
					pending = nil
					return
				}
				batch := pending
				pending = nil
				// 回放会重新计算受影响的小时桶，前后两批都要与其串行。
				replay := slices.ContainsFunc(batch, func(v core.Decoded) bool { return v.Replay })
				if replay {
					inflight.Wait()
				}
				inflight.Add(1)
				jobs <- batch
				if replay {
					inflight.Wait()
				}
				tick.Reset(interval)
			}
			for {
				select {
				case item, ok := <-q:
					if !ok {
						dispatch()
						inflight.Wait()
						return
					}
					if item.ack != nil {
						dispatch()
						inflight.Wait()
						item.ack <- getErr()
						continue
					}
					if getErr() != nil {
						continue
					}
					for len(item.rows) > 0 {
						n := min(limit-len(pending), len(item.rows))
						pending = append(pending, item.rows[:n]...)
						item.rows = item.rows[n:]
						if len(pending) == limit {
							dispatch()
							if getErr() != nil {
								break
							}
						}
					}
				case <-tick.C:
					dispatch()
				}
			}
		})
	}
	return b
}
func (b *Batcher) Add(ctx context.Context, rows []core.Decoded) error {
	buckets := make([][]core.Decoded, len(b.queues))
	for _, v := range rows {
		i := shard(v.Raw.TenantID, v.Raw.DeviceID, len(b.queues))
		buckets[i] = append(buckets[i], v)
	}
	for i, items := range buckets {
		if len(items) == 0 {
			continue
		}
		select {
		case b.queues[i] <- block{rows: items}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
func (b *Batcher) Flush(ctx context.Context) error {
	ack := make(chan error, len(b.queues))
	for _, q := range b.queues {
		select {
		case q <- block{ack: ack}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for range b.queues {
		select {
		case err := <-ack:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
func (b *Batcher) Close() {
	for _, q := range b.queues {
		close(q)
	}
	b.wg.Wait()
}
