package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"iot-platform/internal/config"
	"iot-platform/internal/model"
	"sync"
	"time"
)

const Raw = "fp.raw.ingest"

type Stream struct {
	client     *kgo.Client
	rows       int
	assigned   *sync.Map
	revokeCh   chan chan struct{}
	stopRevoke context.CancelFunc
}

func Open(ctx context.Context, p config.Plane) (*Stream, error) {
	codec := kgo.Lz4Compression()
	switch p.Compression {
	case "zstd":
		codec = kgo.ZstdCompression()
	case "none":
		codec = kgo.NoCompression()
	}
	opts := []kgo.Opt{kgo.SeedBrokers(p.Brokers...), kgo.ProducerBatchCompression(codec), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerLinger(2 * time.Millisecond), kgo.MaxBufferedBytes(64 << 20)}
	assigned := new(sync.Map)
	revokeCh := make(chan chan struct{}, 1)
	// Close 也会触发撤销回调，消费循环退出后不能再等待 checkpoint。
	revoking, stopRevoke := context.WithCancel(ctx)
	if p.Process() {
		opts = append(opts,
			kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
				for _, i := range parts[Raw] {
					assigned.Store(i, time.Now())
				}
			}),
			kgo.OnPartitionsRevoked(func(rctx context.Context, _ *kgo.Client, _ map[string][]int32) {
				done := make(chan struct{})
				select {
				case revokeCh <- done:
					select {
					case <-done:
					case <-revoking.Done():
					case <-rctx.Done():
					}
				case <-revoking.Done():
				case <-rctx.Done():
				}
			}),
			kgo.SessionTimeout(10*time.Second),
			kgo.HeartbeatInterval(3*time.Second),
			kgo.RebalanceTimeout(15*time.Second),
			kgo.ConsumerGroup("firepulse-processor"),
			kgo.ConsumeTopics(Raw),
			kgo.DisableAutoCommit(),
			kgo.FetchMaxWait(25*time.Millisecond),
		)
	}
	c, err := kgo.NewClient(opts...)
	if err != nil {
		stopRevoke()
		return nil, err
	}
	if err = c.Ping(ctx); err != nil {
		stopRevoke()
		c.Close()
		return nil, err
	}
	return &Stream{c, p.BatchRows, assigned, revokeCh, stopRevoke}, nil
}

func (s *Stream) Close() {
	s.stopRevoke()
	s.client.Close()
}

func (s *Stream) Publish(ctx context.Context, raws []model.RawMessage) error {
	records := make([]*kgo.Record, len(raws))
	for i, r := range raws {
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		records[i] = &kgo.Record{Topic: Raw, Key: []byte(r.TenantID + ":" + r.DeviceID), Value: b}
	}
	return s.client.ProduceSync(ctx, records...).FirstErr()
}

func (s *Stream) Replay(ctx context.Context, id string, r model.RawMessage) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.client.ProduceSync(ctx, &kgo.Record{Topic: Raw, Key: []byte(r.TenantID + ":" + r.DeviceID), Value: b, Headers: []kgo.RecordHeader{{Key: "replay", Value: []byte(id)}}}).FirstErr()
}

type Input struct {
	Recovered bool
	Raw       model.RawMessage
	RawJSON   string
	Replay    string
}

const Lanes = 16

// Partition handoffs flush and commit pending state via OnPartitionsRevoked so
// multiple PollRecords calls can pipeline without deadlocking rebalances.
func (s *Stream) Run(ctx context.Context, interval time.Duration, process func(context.Context, int, []Input) error, flush func(context.Context) error) error {
	defer s.stopRevoke()
	ctx, stop := context.WithCancelCause(ctx)
	var workers, outstanding sync.WaitGroup
	var queues [Lanes]chan []*kgo.Record
	for i := range queues {
		queues[i] = make(chan []*kgo.Record, 2)
		workers.Go(func() {
			for records := range queues[i] {
				if ctx.Err() == nil {
					batch, err := s.decode(ctx, records)
					if err == nil {
						err = process(ctx, i, batch)
					}
					if err != nil {
						stop(err)
					}
				}
				outstanding.Done()
			}
		})
	}
	defer func() {
		stop(nil)
		for _, q := range queues {
			close(q)
		}
		workers.Wait()
	}()

	pending := map[int32]*kgo.Record{}
	checkpoint := func() error {
		outstanding.Wait()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if err := flush(ctx); err != nil {
			return err
		}
		offsets := make([]*kgo.Record, 0, len(pending))
		for _, r := range pending {
			offsets = append(offsets, r)
		}
		if len(offsets) > 0 {
			commitCtx, commitCancel := context.WithTimeout(ctx, 5*time.Second)
			err := s.client.CommitRecords(commitCtx, offsets...)
			commitCancel()
			if err != nil {
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				return fmt.Errorf("commit raw offsets: %w", err)
			}
		}
		clear(pending)
		return nil
	}

	deadline := time.Now().Add(interval)
	pollMax := min(max(1, s.rows), 1000)
	for ctx.Err() == nil {
		var revoked chan struct{}
		select {
		case revoked = <-s.revokeCh:
		default:
		}
		if revoked == nil {
			pollWait := min(time.Until(deadline), 200*time.Millisecond)
			if pollWait < 10*time.Millisecond {
				pollWait = 10 * time.Millisecond
			}
			poll, cancel := context.WithTimeout(ctx, pollWait)
			f := s.client.PollRecords(poll, pollMax)
			cancel()
			for _, e := range f.Errors() {
				if !errors.Is(e.Err, context.DeadlineExceeded) {
					if ctx.Err() != nil {
						return context.Cause(ctx)
					}
					return e.Err
				}
			}
			var lanes [Lanes][]*kgo.Record
			for _, r := range f.Records() {
				i := int(r.Partition) % Lanes
				lanes[i] = append(lanes[i], r)
				pending[r.Partition] = &kgo.Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, LeaderEpoch: r.LeaderEpoch}
			}
			for i, records := range lanes {
				if len(records) == 0 {
					continue
				}
				outstanding.Add(1)
				select {
				case queues[i] <- records:
				case <-ctx.Done():
					outstanding.Done()
					return context.Cause(ctx)
				}
			}
			select {
			case revoked = <-s.revokeCh:
			default:
			}
		}
		if revoked == nil && time.Now().Before(deadline) {
			continue
		}
		err := checkpoint()
		if revoked != nil {
			close(revoked)
		}
		if err != nil {
			return err
		}
		deadline = time.Now().Add(interval)
	}
	return context.Cause(ctx)
}
func (s *Stream) Send(ctx context.Context, topic, key string, b []byte) error {
	return s.client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: b}).FirstErr()
}

func (s *Stream) decode(ctx context.Context, records []*kgo.Record) ([]Input, error) {
	batch := make([]Input, 0, len(records))
	for _, r := range records {
		at, _ := s.assigned.Load(r.Partition)
		assigned, _ := at.(time.Time)
		v := Input{Recovered: !r.Timestamp.After(assigned), RawJSON: string(r.Value)}
		if json.Unmarshal(r.Value, &v.Raw) != nil || v.Raw.Validate() != nil || string(r.Key) != v.Raw.TenantID+":"+v.Raw.DeviceID {
			if err := s.Send(ctx, "fp.dlq", string(r.Key), r.Value); err != nil {
				return nil, fmt.Errorf("dlq: %w", err)
			}
			continue
		}
		for _, h := range r.Headers {
			if h.Key == "replay" {
				v.Replay = string(h.Value)
			}
		}
		batch = append(batch, v)
	}
	return batch, nil
}
