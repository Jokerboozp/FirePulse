package postgres

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"path"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
)

// Migrate 结合了 GORM AutoMigrate（models.go 中声明式的 Go 结构体标签表结构演进）
// 与 PostgreSQL 专属基线 DDL 及编号迁移（扩展、部分/并发索引、按月分区、外键校验与数据回填）。
//
// 已执行的编号迁移会连同校验和一起记录在 schema_migration 中，
// 因此被篡改的历史迁移会被拒绝执行，避免各节点之间静默漂移。

//go:embed migrations
var migrationFiles embed.FS

const migrationLock = 728194602

const noTransactionDirective = "-- migrate:no-transaction"

type migration struct {
	version  int
	name     string
	checksum string
	sql      string
	noTx     bool
	run      func(context.Context, *gorm.DB) error
	// runConn 表示必须在固定会话连接上于事务外执行的 Go 迁移（如在各分区上并发建索引），
	// 实现必须具备幂等性。
	runConn func(context.Context, *gorm.DB) error
}

var goMigrations []migration

// registerMigration 注册以 Go 实现的数据迁移，它会在独立事务中按版本号顺序晚于更小版本的 SQL 迁移执行。
func registerMigration(version int, name string, run func(context.Context, *gorm.DB) error) {
	goMigrations = append(goMigrations, migration{version: version, name: name, checksum: "go:" + name, run: run})
}

// registerConnMigration 注册在事务外执行的 Go 迁移。
func registerConnMigration(version int, name string, run func(context.Context, *gorm.DB) error) {
	goMigrations = append(goMigrations, migration{version: version, name: name, checksum: "go:" + name, runConn: run})
}

func loadMigrations() ([]migration, error) {
	out := append([]migration(nil), goMigrations...)
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".sql") {
			continue
		}
		number, rest, ok := strings.Cut(strings.TrimSuffix(name, ".sql"), "_")
		version, convErr := strconv.Atoi(number)
		if !ok || convErr != nil || version <= 0 {
			return nil, fmt.Errorf("migration file %s must be named NNNN_name.sql", name)
		}
		data, err := migrationFiles.ReadFile(path.Join("migrations", name))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(data)
		text := string(data)
		// 保持已发布 0036 迁移文件的原始校验和不变；同时确保其约束扫描与 ALTER TABLE 指向同一张表，
		// 即使其他 schema 中存在同名表也不受影响。
		if name == "0036_knowledge_nullable_embedding.sql" {
			const selector = "t.relname = 'ai_knowledge_chunk'"
			if strings.Count(text, selector) != 1 {
				return nil, fmt.Errorf("unexpected constraint selector in %s", name)
			}
			text = strings.Replace(text, selector, "t.oid = 'ai_knowledge_chunk'::regclass", 1)
		}
		out = append(out, migration{version: version, name: rest, checksum: hex.EncodeToString(sum[:]), sql: text, noTx: strings.HasPrefix(strings.TrimSpace(text), noTransactionDirective)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	for i := 1; i < len(out); i++ {
		if out[i].version == out[i-1].version {
			return nil, fmt.Errorf("duplicate migration version %d (%s, %s)", out[i].version, out[i-1].name, out[i].name)
		}
	}
	return out, nil
}

// Migrate 执行基线表结构、所有待应用迁移以及 GORM AutoMigrate 收敛；
// 通过会话级咨询锁串行化并发启动节点（API 副本、worker、初始化任务）。
func (r *Repository) Migrate(ctx context.Context) error {
	return migrate(ctx, r.db)
}

func migrate(ctx context.Context, db *gorm.DB) error {
	migrations, err := loadMigrations()
	if err != nil {
		return err
	}
	return migrateWith(ctx, db, migrations)
}

func migrateWith(ctx context.Context, db *gorm.DB, migrations []migration) error {
	return db.WithContext(ctx).Connection(func(conn *gorm.DB) error {
		// 等待方通过轮询而非阻塞式 pg_advisory_lock 获取锁：
		// 阻塞语句会持有快照，导致正在执行的迁移中的 CREATE INDEX CONCURRENTLY 等待该快照，引发双方死锁。
		for {
			var locked bool
			if err := conn.WithContext(ctx).Raw(`SELECT pg_try_advisory_lock($1)`, int64(migrationLock)).Row().Scan(&locked); err != nil {
				return err
			}
			if locked {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
		}
		defer func() {
			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer unlockCancel()
			_ = conn.WithContext(unlockCtx).Exec(`SELECT pg_advisory_unlock($1)`, int64(migrationLock)).Error
		}()

		if err := conn.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec(schema).Error; err != nil {
				return err
			}
			return tx.Exec(`CREATE TABLE IF NOT EXISTS schema_migration (
  version integer PRIMARY KEY,
  name text NOT NULL,
  checksum text NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now()
)`).Error
		}); err != nil {
			return fmt.Errorf("baseline schema: %w", err)
		}
		pending, err := pendingMigrations(ctx, conn, migrations)
		if err != nil {
			return err
		}
		for _, m := range pending {
			if err = applyMigration(ctx, conn, m); err != nil {
				return fmt.Errorf("migration %04d_%s: %w", m.version, m.name, err)
			}
		}
		// 在首次初始化或任意 GORM 模型结构体标签发生变更时，收敛所有非分区 GORM 托管表及列。
		fp := gormModelsFingerprint()
		var appliedFP string
		fpErr := conn.WithContext(ctx).Raw(`SELECT checksum FROM schema_migration WHERE version = 0`).Row().Scan(&appliedFP)
		if fpErr != nil && !isNoRows(fpErr) {
			return fmt.Errorf("check gorm automigrate state: %w", fpErr)
		}
		if isNoRows(fpErr) || appliedFP != fp {
			if err = conn.WithContext(ctx).AutoMigrate(autoMigrateModels()...); err != nil {
				return fmt.Errorf("gorm automigrate: %w", err)
			}
			if err = conn.WithContext(ctx).Exec(`INSERT INTO schema_migration(version,name,checksum,applied_at) VALUES(0,'gorm_automigrate',$1,now()) ON CONFLICT(version) DO UPDATE SET checksum=EXCLUDED.checksum,applied_at=now()`, fp).Error; err != nil {
				return fmt.Errorf("record gorm automigrate: %w", err)
			}
		}
		if err = ensurePgBigmIndex(ctx, conn); err != nil {
			return fmt.Errorf("ensure pg_bigm index: %w", err)
		}
		return nil
	})
}

func gormModelsFingerprint() string {
	h := sha256.New()
	for _, m := range autoMigrateModels() {
		t := reflect.TypeOf(m)
		if t.Kind() == reflect.Ptr {
			t = t.Elem()
		}
		if tn, ok := m.(interface{ TableName() string }); ok {
			_, _ = io.WriteString(h, tn.TableName())
		}
		_, _ = io.WriteString(h, ":"+t.Name()+"\n")
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			_, _ = io.WriteString(h, f.Name+"|"+f.Type.String()+"|"+f.Tag.Get("gorm")+"\n")
		}
	}
	return "gorm:" + hex.EncodeToString(h.Sum(nil))
}

// ensurePgBigmIndex 在启动时收敛可选的 pg_bigm 扩展及 GIN 索引，
// 使在迁移 0031 之后才安装 pg_bigm 的数据库无需修改编号 SQL 也能自动补建 idx_ai_knowledge_chunk_content_bigm。
func ensurePgBigmIndex(ctx context.Context, conn *gorm.DB) error {
	var extSchema string
	var available, indexValid, tableExists bool
	if err := conn.WithContext(ctx).Raw(`SELECT
  COALESCE((SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'pg_bigm'), ''),
  EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_bigm'),
  EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
    WHERE c.relname = 'idx_ai_knowledge_chunk_content_bigm'
      AND c.relnamespace = current_schema()::regnamespace
      AND i.indisvalid),
  to_regclass('ai_knowledge_chunk') IS NOT NULL`).Row().Scan(&extSchema, &available, &indexValid, &tableExists); err != nil {
		return err
	}
	if !tableExists || (extSchema == "" && !available) || (extSchema != "" && indexValid) {
		return nil
	}
	if extSchema == "" {
		if err := conn.WithContext(ctx).Exec(`CREATE EXTENSION IF NOT EXISTS pg_bigm WITH SCHEMA public`).Error; err != nil {
			return err
		}
		extSchema = "public"
	}
	stmt := fmt.Sprintf(`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ai_knowledge_chunk_content_bigm ON ai_knowledge_chunk USING gin (content %s.gin_bigm_ops)`, quoteIdent(extSchema))
	if err := dropInvalidIndex(ctx, conn, stmt); err != nil {
		return err
	}
	return conn.WithContext(ctx).Exec(stmt).Error
}

// pendingMigrations 返回尚未记录的待执行迁移；若已应用的迁移文件内容发生变化则报错拒绝。
func pendingMigrations(ctx context.Context, conn *gorm.DB, migrations []migration) ([]migration, error) {
	var appliedRows []schemaMigrationRow
	if err := conn.WithContext(ctx).Select("version", "checksum").Find(&appliedRows).Error; err != nil {
		return nil, err
	}
	applied := make(map[int]string, len(appliedRows))
	for _, row := range appliedRows {
		applied[row.Version] = row.Checksum
	}
	var pending []migration
	for _, m := range migrations {
		if checksum, ok := applied[m.version]; !ok {
			pending = append(pending, m)
		} else if checksum != m.checksum {
			return nil, fmt.Errorf("migration %04d_%s was changed after it was applied", m.version, m.name)
		}
	}
	return pending, nil
}

// Pending 列出升级时将对 dsn 目标库应用的迁移清单且不修改数据库；若不存在 schema_migration 表则列出全部迁移。
func Pending(ctx context.Context, dsn string) ([]string, error) {
	migrations, err := loadMigrations()
	if err != nil {
		return nil, err
	}
	db, err := openGormDB(dsn, PoolOptions{MaxConns: 2})
	if err != nil {
		return nil, err
	}
	defer closeGormDB(db)
	var exists bool
	if err = db.WithContext(ctx).Raw(`SELECT to_regclass('schema_migration') IS NOT NULL`).Row().Scan(&exists); err != nil {
		return nil, err
	}
	pending := migrations
	if exists {
		if pending, err = pendingMigrations(ctx, db, migrations); err != nil {
			return nil, err
		}
	}
	names := make([]string, len(pending))
	for i, m := range pending {
		names[i] = fmt.Sprintf("%04d_%s", m.version, m.name)
	}
	return names, nil
}

// MigrateDSN 对 dsn 目标库执行基线建表、全部待应用迁移与 GORM AutoMigrate 后返回，供启动前升级流程使用。
func MigrateDSN(ctx context.Context, dsn string) error {
	db, err := openGormDB(dsn, PoolOptions{MaxConns: 4})
	if err != nil {
		return err
	}
	defer closeGormDB(db)
	return migrate(ctx, db)
}

func applyMigration(ctx context.Context, conn *gorm.DB, m migration) error {
	record := schemaMigrationRow{Version: m.version, Name: m.name, Checksum: m.checksum}
	if m.runConn != nil {
		if err := m.runConn(ctx, conn); err != nil {
			return err
		}
		return conn.WithContext(ctx).Create(&record).Error
	}
	if m.noTx {
		// 语句以仅含 ";" 的独立行分隔，使函数体等语句内部可包含分号，每条语句单独执行。
		for _, statement := range splitStatements(m.sql) {
			if err := dropInvalidIndex(ctx, conn, statement); err != nil {
				return err
			}
			if err := conn.WithContext(ctx).Exec(statement).Error; err != nil {
				return err
			}
		}
		return conn.WithContext(ctx).Create(&record).Error
	}
	return conn.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if m.run != nil {
			if err := m.run(ctx, tx); err != nil {
				return err
			}
		} else if err := tx.Exec(m.sql).Error; err != nil {
			return err
		}
		return tx.Create(&record).Error
	})
}

var concurrentIndex = regexp.MustCompile(`(?i)^CREATE\s+(?:UNIQUE\s+)?INDEX\s+CONCURRENTLY\s+IF\s+NOT\s+EXISTS\s+([a-z_][a-z0-9_]*)\s`)

// dropInvalidIndex 清理因 CREATE INDEX CONCURRENTLY 中断遗留的无效索引，
// 否则 IF NOT EXISTS 会使该无效索引永久残留。
func dropInvalidIndex(ctx context.Context, conn *gorm.DB, statement string) error {
	match := concurrentIndex.FindStringSubmatch(statement)
	if match == nil {
		return nil
	}
	var invalid bool
	err := conn.WithContext(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
  WHERE c.relname=$1 AND c.relnamespace=current_schema()::regnamespace AND NOT i.indisvalid)`, match[1]).Row().Scan(&invalid)
	if err != nil || !invalid {
		return err
	}
	return conn.WithContext(ctx).Exec(`DROP INDEX CONCURRENTLY IF EXISTS ` + quoteIdent(match[1])).Error
}

func splitStatements(sqlText string) []string {
	out := []string{}
	var current strings.Builder
	flush := func() {
		if statement := strings.TrimSpace(current.String()); statement != "" {
			out = append(out, statement)
		}
		current.Reset()
	}
	for _, line := range strings.Split(sqlText, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == ";" {
			flush()
			continue
		}
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		current.WriteString(line)
		current.WriteByte('\n')
	}
	flush()
	return out
}
