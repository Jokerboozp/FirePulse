package postgres

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"iot-platform/internal/model"
)

type pgxQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func queryJSONOne[T any](ctx context.Context, q pgxQuerier, sql string, args ...any) (T, error) {
	var v T
	var b []byte
	err := q.QueryRow(ctx, sql, args...).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, model.ErrNotFound
	}
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	return v, err
}

func queryJSON[T any](ctx context.Context, q pgxQuerier, capHint int, sql string, args ...any) ([]T, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]T, 0, max(0, capHint))
	for rows.Next() {
		var b []byte
		var v T
		if err = rows.Scan(&b); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(b, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func scanJSONKeyed[T any](ctx context.Context, q pgxQuerier, sql string, args []any, add func(string, T)) error {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var b []byte
		var v T
		if err = rows.Scan(&key, &b); err != nil {
			return err
		}
		if err = json.Unmarshal(b, &v); err != nil {
			return err
		}
		add(key, v)
	}
	return rows.Err()
}

func queryJSONMap[T any](ctx context.Context, q pgxQuerier, capHint int, sql string, args ...any) (map[string]T, error) {
	out := make(map[string]T, max(0, capHint))
	err := scanJSONKeyed(ctx, q, sql, args, func(k string, v T) { out[k] = v })
	if err != nil {
		return nil, err
	}
	return out, nil
}

//go:embed schema.sql
var schema string

// PoolOptions tune the PostgreSQL connection pool.
type PoolOptions struct {
	MaxConns          int32
	MaxConnLifetime   time.Duration
	HealthCheckPeriod time.Duration
	ConnectTimeout    time.Duration
}

func applyPoolOptions(config *pgxpool.Config, dsn string, o PoolOptions) {
	if o.MaxConns > 0 && !strings.Contains(dsn, "pool_max_conns") {
		config.MaxConns = o.MaxConns
	}
	if o.MaxConnLifetime > 0 {
		config.MaxConnLifetime = o.MaxConnLifetime
	}
	if o.HealthCheckPeriod > 0 {
		config.HealthCheckPeriod = o.HealthCheckPeriod
	}
	if o.ConnectTimeout > 0 {
		config.ConnConfig.ConnectTimeout = o.ConnectTimeout
	}
}

type Repository struct {
	pool *pgxpool.Pool
	// marks batches raw_archive_index bookkeeping; nil writes directly.
	marks *rawMarks
	// aiSecretKey encrypts AI provider API keys stored in ai_model_config.
	aiSecretKey []byte
}

// standardColumns encodes the stored body, properties, event and tags.
func (r *Repository) standardColumns(v model.StandardMessage) (body, props, event, tags []byte, err error) {
	if props, err = json.Marshal(v.Properties); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("marshal standard message properties: %w", err)
	}
	if body, err = json.Marshal(v); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("marshal standard message body: %w", err)
	}
	if event, err = json.Marshal(v.Event); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("marshal standard message event: %w", err)
	}
	if tags, err = json.Marshal(v.Tags); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("marshal standard message tags: %w", err)
	}
	return body, props, event, tags, nil
}

const countManagedDeviceChildrenSQL = `SELECT body->>'gatewayId' AS gateway_id,count(*) FROM device_registry WHERE tenant_id=$1 AND body->>'gatewayId' = ANY($2::text[]) AND ($3::text[] IS NULL OR id = ANY($3::text[])) GROUP BY body->>'gatewayId'`

func normalizePage(limit, offset int) (int, int) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 1000 {
		limit = 1000
	}
	if offset < 0 {
		offset = 0
	}
	return limit, offset
}

const recentUIActionsSQL = `
SELECT payload
FROM event_bus_message
WHERE topic=$1 AND created_at>=$2
  AND CASE
    WHEN pg_input_is_valid(convert_from(payload, 'UTF8'), 'jsonb') THEN
      CASE
        WHEN (convert_from(payload, 'UTF8')::jsonb)->>'tenantId' = $3 THEN
          CASE
            WHEN pg_input_is_valid((convert_from(payload, 'UTF8')::jsonb)->>'triggeredAt', 'bigint')
            THEN ((convert_from(payload, 'UTF8')::jsonb)->>'triggeredAt')::bigint >= $4
            ELSE false
          END
        ELSE false
      END
    ELSE false
  END
ORDER BY id DESC
LIMIT $5`

// RecentUIActions reads recent rule UI actions from the durable PG event bus
// so split worker/api processes share OPEN_PAGE linkages without extra storage.
func (r *Repository) RecentUIActions(ctx context.Context, tenant string, sinceMs int64, limit int) ([]model.UIActionEvent, error) {
	if limit <= 0 {
		limit = 20
	}
	since := time.UnixMilli(sinceMs)
	rows, err := r.pool.Query(ctx, recentUIActionsSQL, model.TopicUIAction, since, tenant, sinceMs, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.UIActionEvent, 0, limit)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var ev model.UIActionEvent
		if json.Unmarshal(raw, &ev) != nil || ev.TenantID != tenant || ev.TriggeredAt < sinceMs {
			continue
		}
		out = append(out, ev)
		if len(out) >= limit {
			break
		}
	}
	slices.Reverse(out)
	return out, rows.Err()
}

func NewWithOptions(ctx context.Context, dsn string, o PoolOptions) (*Repository, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	applyPoolOptions(config, dsn, o)
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	if err = waitForPostgres(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	r := &Repository{pool: pool}
	if err = r.Migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	r.marks = newRawMarks(r)
	return r, nil
}

// Compose restarts can start the API before Postgres accepts connections.
// Only retry startup connectivity, never credentials or migration failures.
func waitForPostgres(ctx context.Context, pool *pgxpool.Pool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		err := pool.Ping(ctx)
		if err == nil {
			return nil
		}
		var pgErr *pgconn.PgError
		var netErr net.Error // includes DNS while the Compose service is starting
		if errors.As(err, &pgErr) {
			if pgErr.Code != "57P03" {
				return err
			}
		} else if !errors.As(err, &netErr) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for postgres: %w: %v", ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}
