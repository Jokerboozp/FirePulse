package postgres

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"
	gormschema "gorm.io/gorm/schema"
)

func TestMigrationFilesAreWellFormed(t *testing.T) {
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range migrations {
		if m.run == nil && m.runConn == nil && strings.TrimSpace(m.sql) == "" {
			t.Fatalf("migration %04d_%s is empty", m.version, m.name)
		}
	}
}

func TestSplitStatementsUsesSeparatorLines(t *testing.T) {
	got := splitStatements("-- migrate:no-transaction\nCREATE INDEX CONCURRENTLY a ON t(x);\n;\n-- note\nCREATE INDEX CONCURRENTLY b ON t(y)\n")
	if len(got) != 2 || !strings.HasPrefix(got[0], "CREATE INDEX CONCURRENTLY a") || !strings.HasPrefix(got[1], "CREATE INDEX CONCURRENTLY b") {
		t.Fatalf("statements: %q", got)
	}
}

func TestVersionedMigrationsRunOnceInOrder(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	order := []string{}
	var mu sync.Mutex
	step := func(name string) func(context.Context, *gorm.DB) error {
		return func(ctx context.Context, tx *gorm.DB) error {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			return tx.WithContext(ctx).Exec(`INSERT INTO migration_probe(step) VALUES($1)`, name).Error
		}
	}
	list := []migration{
		{version: 1, name: "probe", checksum: "a", sql: `CREATE TABLE migration_probe(step text NOT NULL)`},
		{version: 2, name: "first", checksum: "go:first", run: step("first")},
		{version: 3, name: "index", checksum: "c", noTx: true, sql: "CREATE INDEX CONCURRENTLY migration_probe_idx ON migration_probe(step)\n;\n"},
		{version: 4, name: "second", checksum: "go:second", run: step("second")},
	}
	// 并发启动方应通过锁串行执行，且每一步只应用一次。
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- migrateWith(ctx, db, list) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if strings.Join(order, ",") != "first,second" {
		t.Fatalf("steps ran %v", order)
	}
	var count int
	if err := db.WithContext(ctx).Raw(`SELECT count(*) FROM schema_migration WHERE version BETWEEN 1 AND 4`).Row().Scan(&count); err != nil || count != 4 {
		t.Fatalf("recorded=%d err=%v", count, err)
	}
	if err := db.WithContext(ctx).Raw(`SELECT count(*) FROM pg_indexes WHERE indexname='migration_probe_idx'`).Row().Scan(&count); err != nil || count != 1 {
		t.Fatalf("concurrent index missing: %d %v", count, err)
	}
	// 内容被修改的已应用迁移必须被拒绝。
	changed := append([]migration(nil), list...)
	changed[0].checksum = "edited"
	if err := migrateWith(ctx, db, changed); err == nil || !strings.Contains(err.Error(), "changed after it was applied") {
		t.Fatalf("edited migration accepted: %v", err)
	}
	// 失败的迁移不应残留部分写入，且下次启动可继续重试。
	failing := append(append([]migration(nil), list...), migration{version: 5, name: "broken", checksum: "go:broken", run: func(ctx context.Context, tx *gorm.DB) error {
		if err := tx.WithContext(ctx).Exec(`INSERT INTO migration_probe(step) VALUES('partial')`).Error; err != nil {
			return err
		}
		return errors.New("boom")
	}})
	if err := migrateWith(ctx, db, failing); err == nil {
		t.Fatal("failure not reported")
	}
	if err := db.WithContext(ctx).Raw(`SELECT count(*) FROM migration_probe WHERE step='partial'`).Row().Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial migration kept: %d %v", count, err)
	}
	if err := db.WithContext(ctx).Raw(`SELECT count(*) FROM schema_migration WHERE version=5`).Row().Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed migration recorded: %d %v", count, err)
	}
	// "migrate --check" 仅列出下次启动需要应用的迁移。
	if pending, err := pendingMigrations(ctx, db, failing); err != nil || len(pending) != 1 || pending[0].version != 5 {
		t.Fatalf("pending=%v err=%v", pending, err)
	}
}

func TestInvalidConcurrentIndexIsRebuilt(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	// 存在重复数据时并发唯一索引会失败并遗留为无效索引。
	list := []migration{{version: 1, name: "table", checksum: "a", sql: `CREATE TABLE dup_probe(v int); INSERT INTO dup_probe VALUES (1),(1)`}}
	if err := migrateWith(ctx, db, list); err != nil {
		t.Fatal(err)
	}
	if err := db.WithContext(ctx).Exec(`CREATE UNIQUE INDEX CONCURRENTLY dup_probe_idx ON dup_probe(v)`).Error; err == nil {
		t.Fatal("expected the duplicate rows to fail the unique index")
	}
	if err := db.WithContext(ctx).Exec(`DELETE FROM dup_probe WHERE ctid=(SELECT min(ctid) FROM dup_probe)`).Error; err != nil {
		t.Fatal(err)
	}
	list = append(list, migration{version: 2, name: "index", checksum: "b", noTx: true, sql: "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS dup_probe_idx ON dup_probe(v)\n;\n"})
	if err := migrateWith(ctx, db, list); err != nil {
		t.Fatal(err)
	}
	var valid bool
	if err := db.WithContext(ctx).Raw(`SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE c.relname='dup_probe_idx' AND c.relnamespace=current_schema()::regnamespace`).Row().Scan(&valid); err != nil || !valid {
		t.Fatalf("index valid=%v err=%v", valid, err)
	}
}

func TestMigrateEnsuresPgBigmIndexAfter0031(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	var available bool
	if err := db.WithContext(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_bigm')`).Row().Scan(&available); err != nil {
		t.Fatal(err)
	}
	if !available {
		t.Skip("pg_bigm extension is not installed on test PostgreSQL")
	}
	if err := migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	// 模拟 0031 迁移执行时 pg_bigm 尚未安装导致索引缺失的数据库状态。
	if err := db.WithContext(ctx).Exec(`DROP INDEX IF EXISTS idx_ai_knowledge_chunk_content_bigm`).Error; err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	var valid bool
	if err := db.WithContext(ctx).Raw(`SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE c.relname='idx_ai_knowledge_chunk_content_bigm' AND c.relnamespace=current_schema()::regnamespace`).Row().Scan(&valid); err != nil || !valid {
		t.Fatalf("pg_bigm index was not recreated as valid: valid=%v err=%v", valid, err)
	}
}

func TestGormModelsDisableAutoUnixSecondsForInt64Timestamps(t *testing.T) {
	cache := &sync.Map{}
	namer := gormschema.NamingStrategy{}
	for _, m := range autoMigrateModels() {
		s, err := gormschema.Parse(m, cache, namer)
		if err != nil {
			t.Fatalf("parse model %T: %v", m, err)
		}
		for _, f := range s.Fields {
			if f.DataType == gormschema.Int || f.DataType == gormschema.Uint {
				if f.AutoCreateTime != 0 || f.AutoUpdateTime != 0 {
					t.Errorf("model %s.%s (bigint) must disable GORM auto-time (autoCreate=%d autoUpdate=%d) to avoid overwriting millisecond timestamps with Unix seconds",
						s.Table, f.DBName, f.AutoCreateTime, f.AutoUpdateTime)
				}
			}
		}
		// 数据库 DDL 在这两个单列上声明了 UNIQUE 约束，模型须保留 unique 标签，
		// 否则 GORM AutoMigrate 会尝试执行 DROP CONSTRAINT uni_<table>_<col> 导致启动失败。
		if s.Table == "device_registry" {
			if f := s.LookUpField("access_key"); f == nil || !f.Unique {
				t.Errorf("%s.access_key 必须保留 unique 标签以匹配数据库 UNIQUE 约束", s.Table)
			}
		}
		if s.Table == "gb_device" {
			if f := s.LookUpField("gb_device_id"); f == nil || !f.Unique {
				t.Errorf("%s.gb_device_id 必须保留 unique 标签以匹配数据库 UNIQUE 约束", s.Table)
			}
		}
	}
}

func TestSanitizeDSNForStdlib(t *testing.T) {
	urlDSN, maxConns := sanitizeDSNForStdlib("postgres://iot:secret@127.0.0.1:5432/iot?sslmode=disable&pool_max_conns=24&pool_health_check_period=15s", PoolOptions{ConnectTimeout: 5 * time.Second})
	if maxConns != 24 || strings.Contains(urlDSN, "pool_max_conns") || strings.Contains(urlDSN, "pool_health_check_period") || !strings.Contains(urlDSN, "connect_timeout=5") {
		t.Fatalf("unexpected url DSN result: dsn=%q maxConns=%d", urlDSN, maxConns)
	}
	kvDSN, maxConns := sanitizeDSNForStdlib("host=127.0.0.1 port=5432 user=iot dbname=iot pool_max_conns=18 pool_min_conns=2", PoolOptions{ConnectTimeout: 4 * time.Second})
	if maxConns != 18 || strings.Contains(kvDSN, "pool_max_conns") || strings.Contains(kvDSN, "pool_min_conns") || !strings.Contains(kvDSN, "connect_timeout=4") {
		t.Fatalf("unexpected kv DSN result: dsn=%q maxConns=%d", kvDSN, maxConns)
	}
}
