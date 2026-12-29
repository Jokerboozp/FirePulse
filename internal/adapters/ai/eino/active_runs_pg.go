package einoruntime

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"iot-platform/internal/ports"
)

const activeRunStopChannel = "ai_workflow_run_stop"

type activeRunRow struct {
	RunID        string    `gorm:"column:run_id;primaryKey"`
	TenantID     string    `gorm:"column:tenant_id"`
	Actor        string    `gorm:"column:actor"`
	WorkflowID   string    `gorm:"column:workflow_id"`
	WorkflowName string    `gorm:"column:workflow_name"`
	Model        string    `gorm:"column:model"`
	InstanceID   string    `gorm:"column:instance_id"`
	Status       string    `gorm:"column:status"`
	StartedAt    int64     `gorm:"column:started_at"`
	UpdatedAt    time.Time `gorm:"column:updated_at"`
}

func (activeRunRow) TableName() string { return "ai_workflow_active_run" }

// PostgresActiveRunStore 通过 ai_workflow_active_run 表与 LISTEN/NOTIFY
// 在多个 API 副本间协调活跃的 AI 工作流运行。
type PostgresActiveRunStore struct {
	db         *gorm.DB
	instanceID string
	log        *slog.Logger
}

// NewPostgresActiveRunStore 创建基于 db 的活跃运行存储实例。
func NewPostgresActiveRunStore(db *gorm.DB, instanceID string, log *slog.Logger) *PostgresActiveRunStore {
	return &PostgresActiveRunStore{
		db:         db,
		instanceID: strings.TrimSpace(instanceID),
		log:        log,
	}
}

func (s *PostgresActiveRunStore) Register(ctx context.Context, run ports.AIWorkflowRun) error {
	row := activeRunRow{
		RunID:        run.RunID,
		TenantID:     run.TenantID,
		Actor:        run.Actor,
		WorkflowID:   run.WorkflowID,
		WorkflowName: run.WorkflowName,
		Model:        run.Model,
		InstanceID:   s.instanceID,
		Status:       run.Status,
		StartedAt:    run.StartedAt,
		UpdatedAt:    time.Now(),
	}
	return s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "run_id"}},
		DoUpdates: clause.Assignments(map[string]any{"status": run.Status, "updated_at": gorm.Expr("now()")}),
	}).Create(&row).Error
}

func (s *PostgresActiveRunStore) Unregister(ctx context.Context, runID string) error {
	return s.db.WithContext(ctx).Where("run_id = ?", runID).Delete(&activeRunRow{}).Error
}

func (s *PostgresActiveRunStore) ListByTenant(ctx context.Context, tenantID string) ([]ports.AIWorkflowRun, error) {
	// 排除超过 30 分钟未更新的陈旧记录（通常来自异常退出、未及清理的实例）。
	var rows []activeRunRow
	if err := s.db.WithContext(ctx).
		Select("run_id", "tenant_id", "actor", "workflow_id", "workflow_name", "model", "status", "started_at").
		Where("tenant_id = ? AND updated_at > now() - interval '30 minutes'", tenantID).
		Order("started_at ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]ports.AIWorkflowRun, len(rows))
	for i, r := range rows {
		out[i] = ports.AIWorkflowRun{
			RunID:        r.RunID,
			TenantID:     r.TenantID,
			Actor:        r.Actor,
			WorkflowID:   r.WorkflowID,
			WorkflowName: r.WorkflowName,
			Model:        r.Model,
			Status:       r.Status,
			StartedAt:    r.StartedAt,
		}
	}
	return out, nil
}

type stopNotification struct {
	TenantID string `json:"tenantId"`
	RunID    string `json:"runId"`
}

func (s *PostgresActiveRunStore) RequestStop(ctx context.Context, tenantID, runID string) error {
	res := s.db.WithContext(ctx).Model(&activeRunRow{}).
		Where("run_id = ? AND tenant_id = ?", runID, tenantID).
		Updates(map[string]any{"status": "stopping", "updated_at": gorm.Expr("now()")})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ports.ErrAIWorkflowRunNotFound
	}
	payload, _ := json.Marshal(stopNotification{TenantID: tenantID, RunID: runID})
	return s.db.WithContext(ctx).Exec(`SELECT pg_notify($1, $2)`, activeRunStopChannel, string(payload)).Error
}

// ListenStops 订阅 PostgreSQL NOTIFY 消息，使任意副本可在毫秒级中止本进程内的运行。
func (s *PostgresActiveRunStore) ListenStops(ctx context.Context, onStop func(tenantID, runID string)) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := s.listenOnce(ctx, onStop); err != nil && ctx.Err() == nil {
			if s.log != nil {
				s.log.Warn("AI workflow stop listener reconnecting", "error", err)
			}
			timer := time.NewTimer(2 * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

func (s *PostgresActiveRunStore) listenOnce(ctx context.Context, onStop func(tenantID, runID string)) error {
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	sqlConn, err := sqlDB.Conn(ctx)
	if err != nil {
		return err
	}
	defer sqlConn.Close()
	if _, err := sqlConn.ExecContext(ctx, "LISTEN "+activeRunStopChannel); err != nil {
		return err
	}
	var listenErr error
	rawErr := sqlConn.Raw(func(driverConn any) error {
		pgxStdConn, ok := driverConn.(*stdlib.Conn)
		if !ok {
			return errors.New("unexpected database driver for LISTEN/NOTIFY")
		}
		pgConn := pgxStdConn.Conn()
		for {
			n, err := pgConn.WaitForNotification(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return nil
				}
				listenErr = err
				// 强制 database/sql 丢弃损坏的 LISTEN 连接，避免归还到连接池。
				_ = pgConn.Close(context.Background())
				return driver.ErrBadConn
			}
			var msg stopNotification
			if json.Unmarshal([]byte(n.Payload), &msg) == nil && msg.RunID != "" {
				onStop(msg.TenantID, msg.RunID)
			}
		}
	})
	if listenErr != nil {
		return listenErr
	}
	if rawErr != nil {
		return rawErr
	}
	unlistenCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := sqlConn.ExecContext(unlistenCtx, "UNLISTEN "+activeRunStopChannel); err != nil {
		// 若 UNLISTEN 失败则主动丢弃连接，避免仍带订阅状态的会话泄漏回共享连接池。
		_ = sqlConn.Raw(func(driverConn any) error {
			if pgxStdConn, ok := driverConn.(*stdlib.Conn); ok {
				_ = pgxStdConn.Conn().Close(unlistenCtx)
			}
			return driver.ErrBadConn
		})
	}
	return nil
}
