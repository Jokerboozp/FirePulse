package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"iot-platform/internal/model"
)

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func pgErrorCode(err error) string {
	var pgErr interface{ SQLState() string }
	if errors.As(err, &pgErr) {
		return pgErr.SQLState()
	}
	return ""
}

func isNoRows(err error) bool {
	return errors.Is(err, sql.ErrNoRows) || errors.Is(err, gorm.ErrRecordNotFound)
}

func queryJSONOne[T any](ctx context.Context, db *gorm.DB, query string, args ...any) (T, error) {
	var v T
	var b []byte
	err := db.WithContext(ctx).Raw(query, args...).Row().Scan(&b)
	if isNoRows(err) {
		return v, model.ErrNotFound
	}
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	return v, err
}

func queryJSON[T any](ctx context.Context, db *gorm.DB, capHint int, query string, args ...any) ([]T, error) {
	rows, err := db.WithContext(ctx).Raw(query, args...).Rows()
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

func scanJSONKeyed[T any](ctx context.Context, db *gorm.DB, query string, args []any, add func(string, T)) error {
	rows, err := db.WithContext(ctx).Raw(query, args...).Rows()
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

func queryJSONMap[T any](ctx context.Context, db *gorm.DB, capHint int, query string, args ...any) (map[string]T, error) {
	out := make(map[string]T, max(0, capHint))
	err := scanJSONKeyed(ctx, db, query, args, func(k string, v T) { out[k] = v })
	if err != nil {
		return nil, err
	}
	return out, nil
}

//go:embed schema.sql
var schema string

// PoolOptions 用于配置 PostgreSQL 连接池参数。
type PoolOptions struct {
	MaxConns          int32
	MaxConnLifetime   time.Duration
	HealthCheckPeriod time.Duration
	ConnectTimeout    time.Duration
}

// sanitizeDSNForStdlib 从 URL 与键值格式的 DSN 中移除仅 pgxpool 支持的查询参数（如 pool_max_conns），
// 并在提供 ConnectTimeout 时补充 connect_timeout，使 pgx/v5/stdlib 能够正常解析该 DSN。
func sanitizeDSNForStdlib(dsn string, o PoolOptions) (string, int) {
	poolMax := int(o.MaxConns)
	trimmed := strings.TrimSpace(dsn)
	if strings.HasPrefix(trimmed, "postgres://") || strings.HasPrefix(trimmed, "postgresql://") {
		if u, err := url.Parse(trimmed); err == nil {
			q := u.Query()
			if raw := q.Get("pool_max_conns"); raw != "" {
				if n, parseErr := strconv.Atoi(raw); parseErr == nil && n > 0 {
					poolMax = n
				}
				q.Del("pool_max_conns")
			}
			for _, k := range []string{"pool_min_conns", "pool_max_conn_lifetime", "pool_max_conn_idle_time", "pool_health_check_period"} {
				q.Del(k)
			}
			if o.ConnectTimeout > 0 && q.Get("connect_timeout") == "" {
				secs := max(1, int(o.ConnectTimeout/time.Second))
				q.Set("connect_timeout", strconv.Itoa(secs))
			}
			u.RawQuery = q.Encode()
			return u.String(), poolMax
		}
	}
	if trimmed != "" && strings.Contains(trimmed, "=") {
		dropKeys := map[string]bool{
			"pool_max_conns":           true,
			"pool_min_conns":           true,
			"pool_max_conn_lifetime":   true,
			"pool_max_conn_idle_time":  true,
			"pool_health_check_period": true,
		}
		parts := strings.Fields(trimmed)
		kept := make([]string, 0, len(parts)+1)
		hasConnectTimeout := false
		for _, part := range parts {
			k, v, ok := strings.Cut(part, "=")
			if !ok {
				kept = append(kept, part)
				continue
			}
			if k == "pool_max_conns" {
				if n, err := strconv.Atoi(strings.Trim(v, `"'`)); err == nil && n > 0 {
					poolMax = n
				}
				continue
			}
			if dropKeys[k] {
				continue
			}
			if k == "connect_timeout" {
				hasConnectTimeout = true
			}
			kept = append(kept, part)
		}
		if o.ConnectTimeout > 0 && !hasConnectTimeout {
			secs := max(1, int(o.ConnectTimeout/time.Second))
			kept = append(kept, "connect_timeout="+strconv.Itoa(secs))
		}
		return strings.Join(kept, " "), poolMax
	}
	return dsn, poolMax
}

func openGormDB(dsn string, o PoolOptions) (*gorm.DB, error) {
	cleanDSN, maxConns := sanitizeDSNForStdlib(dsn, o)
	db, err := gorm.Open(gormpostgres.Open(cleanDSN), &gorm.Config{
		Logger:                                   logger.Discard,
		SkipDefaultTransaction:                   true,
		DisableForeignKeyConstraintWhenMigrating: true,
	})
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		sqlDB.SetMaxOpenConns(maxConns)
		sqlDB.SetMaxIdleConns(min(maxConns, max(4, maxConns/2)))
	}
	if o.MaxConnLifetime > 0 {
		sqlDB.SetConnMaxLifetime(o.MaxConnLifetime)
	}
	idleTime := 5 * time.Minute
	if o.MaxConnLifetime > 0 && o.MaxConnLifetime < idleTime {
		idleTime = o.MaxConnLifetime
	}
	sqlDB.SetConnMaxIdleTime(idleTime)
	return db, nil
}

type Repository struct {
	db *gorm.DB
	// marks 用于批量刷写 raw_archive_index 的状态标记；为 nil 时直接写入数据库。
	marks *rawMarks
	// aiSecretKey 用于加密存储在 ai_model_config 中的 AI 模型服务 API 密钥。
	aiSecretKey []byte
}

// DB 暴露底层 GORM 句柄，供其他 PostgreSQL 适配器（事件总线、知识库、AI 运行记录）共享。
func (r *Repository) DB() *gorm.DB { return r.db }

// standardColumns 将标准消息编码为入库所需的 body、properties、event 与 tags 列。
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

// RecentUIActions 从持久化 PostgreSQL 事件总线读取近期规则界面联动动作，
// 使拆分的 worker 与 API 进程无需额外存储即可共享 OPEN_PAGE 联动记录。
func (r *Repository) RecentUIActions(ctx context.Context, tenant string, sinceMs int64, limit int) ([]model.UIActionEvent, error) {
	if limit <= 0 {
		limit = 20
	}
	since := time.UnixMilli(sinceMs)
	rows, err := r.db.WithContext(ctx).Raw(recentUIActionsSQL, model.TopicUIAction, since, tenant, sinceMs, limit).Rows()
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
	db, err := openGormDB(dsn, o)
	if err != nil {
		return nil, err
	}
	if err = waitForPostgres(ctx, db); err != nil {
		closeGormDB(db)
		return nil, err
	}
	r := &Repository{db: db}
	if err = r.Migrate(ctx); err != nil {
		closeGormDB(db)
		return nil, err
	}
	r.marks = newRawMarks(r)
	return r, nil
}

func closeGormDB(db *gorm.DB) {
	if db == nil {
		return
	}
	if sqlDB, err := db.DB(); err == nil && sqlDB != nil {
		_ = sqlDB.Close()
	}
}

// Compose 重启时 API 进程可能早于 PostgreSQL 就绪；
// 仅重试启动期连通性错误，绝不重试凭据错误或迁移失败。
func waitForPostgres(ctx context.Context, db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		err := sqlDB.PingContext(ctx)
		if err == nil {
			return nil
		}
		var netErr net.Error // 包含 Compose 服务启动阶段的 DNS 解析错误
		if code := pgErrorCode(err); code != "" {
			if code != "57P03" {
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
