// Package retention 清理超过保留期的流量驱动型数据，确保 PostgreSQL 存储规模受控。
package retention

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"iot-platform/internal/config"
	"iot-platform/internal/model"
)

// Store 由 PostgreSQL 仓储实现。
type Store interface {
	PurgeRange(ctx context.Context, table string, from, to time.Time, limit int) (int64, error)
}

// PartitionStore 由按月分区的大表存储实现；过期的整月分区可直接删除，无需逐行清理。
type PartitionStore interface {
	EnsurePartitions(ctx context.Context, now time.Time) error
	ExpiredPartitions(ctx context.Context, table string, cutoff time.Time) ([]model.TablePartition, error)
	DropPartition(ctx context.Context, table, partition string) (bool, error)
	DropEmptyLegacy(ctx context.Context, table string) (bool, error)
}

// Metrics 接收统计指标，由 *metrics.Registry 实现。
type Metrics interface {
	Add(string, uint64)
	Inc(string)
	Set(string, float64)
}

type Service struct {
	cfg      config.RetentionConfig
	store    Store
	metrics  Metrics
	log      *slog.Logger
	location *time.Location
	now      func() time.Time
	sleep    func(context.Context, time.Duration)
	lastRun  string
	// lastMaintained 记录上一次预创建未来分区的日期。
	lastMaintained string
}

func New(cfg config.RetentionConfig, store Store, metrics Metrics, log *slog.Logger, location *time.Location) *Service {
	if location == nil {
		location = time.Local
	}
	if log == nil {
		log = slog.Default()
	}
	return &Service{cfg: cfg, store: store, metrics: metrics, log: log, location: location, now: time.Now, sleep: sleepCtx}
}

// Table 表示单张表的数据保留规则。
type Table struct {
	Name string
	Days int
}

func (s *Service) tables() []Table {
	c := s.cfg
	return []Table{
		{model.RetentionReservations, c.ReservationDays},
		{model.RetentionStandardKeys, c.ReservationDays},
		{model.RetentionStandardMessages, c.StandardDays},
		{model.RetentionRawIndex, c.RawDays},
		{model.RetentionRawLog, c.RawDays},
		{model.RetentionStateEvents, c.StateEventDays},
		{model.RetentionAIToolCalls, c.AILogDays},
		{model.RetentionAIRuns, c.AILogDays},
		{model.RetentionAIConversations, c.AILogDays},
		{model.RetentionAlarms, c.AlarmDays},
		{model.RetentionNotifications, c.AlarmDays},
		{model.RetentionAudit, c.AuditDays},
		{model.RetentionDeviceCommands, c.TaskDays},
		{model.RetentionOnboarding, c.TaskDays},
		{model.RetentionReplays, c.TaskDays},
		{model.RetentionHealthInspections, c.TaskDays},
		{model.RetentionRuleFlowTraces, c.TaskDays},
	}
}

// Due 返回当日清理任务是否尚未执行且已过设定时刻，由调度器周期性检查。
func (s *Service) Due() bool {
	now := s.now().In(s.location)
	at, err := time.Parse("15:04", s.cfg.At)
	if err != nil {
		return false
	}
	start := time.Date(now.Year(), now.Month(), now.Day(), at.Hour(), at.Minute(), 0, 0, s.location)
	return now.After(start) && s.lastRun != now.Format(time.DateOnly)
}

// Tick 在到达执行时刻时触发清理，可安全接入集群单例调度器；
// 若其他实例接管导致当日重复执行，也只会发现无可删数据，具备幂等性。
func (s *Service) Tick(ctx context.Context) error {
	// 即使关闭数据保留清理，每日仍需提前创建未来分区。
	if ps, ok := s.store.(PartitionStore); ok {
		if today := s.now().In(s.location).Format(time.DateOnly); s.lastMaintained != today {
			if err := ps.EnsurePartitions(ctx, s.now()); err != nil {
				s.inc("partition_maintenance_failed_total")
				s.log.Error("create upcoming partitions", "error", err)
			} else {
				s.lastMaintained = today
			}
		}
	}
	if !s.cfg.Enabled || !s.Due() {
		return nil
	}
	_, err := s.RunOnce(ctx)
	if err == nil {
		s.lastRun = s.now().In(s.location).Format(time.DateOnly)
	}
	return err
}

// Result 记录单次清理中各表删除的行数。
type Result map[string]int64

// RunOnce 对所有配置表执行一轮清理；单表失败时记录错误并继续处理其余表。
func (s *Service) RunOnce(ctx context.Context) (Result, error) {
	result := Result{}
	var failures []error
	for _, table := range s.tables() {
		if table.Days <= 0 {
			continue
		}
		cutoff := config.Cutoff(s.now(), table.Days)
		if err := s.dropPartitions(ctx, table.Name, cutoff); err != nil {
			s.inc("retention_failed_total")
			s.log.Error("retention partition drop failed", "table", table.Name, "error", err)
		}
		deleted, err := s.purge(ctx, table.Name, cutoff)
		result[table.Name] = deleted
		if deleted > 0 && s.metrics != nil {
			s.metrics.Add("retention_deleted_total", uint64(deleted))
			s.metrics.Add("retention_deleted_"+table.Name+"_total", uint64(deleted))
		}
		if err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			s.inc("retention_failed_total")
			s.log.Error("retention purge failed", "table", table.Name, "error", err)
			failures = append(failures, fmt.Errorf("%s: %w", table.Name, err))
			continue
		}
		if deleted > 0 {
			s.log.Info("retention purge", "table", table.Name, "deleted", deleted, "before", cutoff.Format(time.RFC3339))
		}
		if ps, ok := s.store.(PartitionStore); ok {
			if dropped, err := ps.DropEmptyLegacy(ctx, table.Name); err != nil {
				s.log.Warn("drop emptied legacy partition", "table", table.Name, "error", err)
			} else if dropped {
				s.log.Info("retention dropped emptied legacy partition", "table", table.Name)
			}
		}
	}
	if len(failures) == 0 && s.metrics != nil {
		s.metrics.Set("retention_last_success_timestamp_seconds", float64(s.now().Unix()))
	}
	return result, errors.Join(failures...)
}

func (s *Service) purge(ctx context.Context, table string, to time.Time) (int64, error) {
	var total int64
	for {
		n, err := s.store.PurgeRange(ctx, table, time.Time{}, to, s.cfg.BatchSize)
		total += n
		if err != nil || n < int64(max(s.cfg.BatchSize, 1)) {
			return total, err
		}
		s.sleep(ctx, s.cfg.BatchPause)
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
	}
}

// dropPartitions 删除截止时间早于 cutoff 的按月分区。
// 仍含待处理消息的分区由逐行清理逻辑负责处理。
func (s *Service) dropPartitions(ctx context.Context, table string, cutoff time.Time) error {
	ps, ok := s.store.(PartitionStore)
	if !ok {
		return nil
	}
	parts, err := ps.ExpiredPartitions(ctx, table, cutoff)
	if err != nil {
		return err
	}
	for _, p := range parts {
		dropped, err := ps.DropPartition(ctx, table, p.Name)
		if err != nil {
			return err
		}
		if dropped {
			s.inc("retention_partitions_dropped_total")
			s.log.Info("retention dropped partition", "table", table, "partition", p.Name)
		}
	}
	return nil
}

func (s *Service) inc(name string) {
	if s.metrics != nil {
		s.metrics.Inc(name)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
