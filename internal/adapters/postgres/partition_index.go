package postgres

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

// createPartitionedIndex 在普通表或分区表上无阻塞构建索引：
// 先对每个已有分区并发建索引，再在父表上执行 ON ONLY 建索引并挂载各分区索引；
// 后续新建的分区会自动继承父表索引。每一步均幂等，迁移中断后可直接重试。
func createPartitionedIndex(ctx context.Context, conn *gorm.DB, table, index, definition string) error {
	var kind string
	if err := conn.WithContext(ctx).Raw(`SELECT relkind::text FROM pg_class WHERE oid=to_regclass($1)`, table).Row().Scan(&kind); err != nil {
		return fmt.Errorf("inspect %s: %w", table, err)
	}
	if kind != "p" {
		statement := `CREATE INDEX CONCURRENTLY IF NOT EXISTS ` + index + ` ON ` + quoteIdent(table) + ` ` + definition
		if err := dropInvalidIndex(ctx, conn, statement); err != nil {
			return err
		}
		return conn.WithContext(ctx).Exec(statement).Error
	}
	var leaves []string
	if err := conn.WithContext(ctx).Raw(`SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid WHERE i.inhparent=to_regclass($1) AND c.relkind='r' ORDER BY c.relname`, table).Scan(&leaves).Error; err != nil {
		return err
	}
	leafIndex := func(leaf string) string {
		name := leaf + "_" + index
		if len(name) > 63 {
			name = name[:63]
		}
		return name
	}
	for _, leaf := range leaves {
		statement := `CREATE INDEX CONCURRENTLY IF NOT EXISTS ` + leafIndex(leaf) + ` ON ` + quoteIdent(leaf) + ` ` + definition
		if err := dropInvalidIndex(ctx, conn, statement); err != nil {
			return err
		}
		if err := conn.WithContext(ctx).Exec(statement).Error; err != nil {
			return fmt.Errorf("index partition %s: %w", leaf, err)
		}
	}
	if err := conn.WithContext(ctx).Exec(`CREATE INDEX IF NOT EXISTS ` + index + ` ON ONLY ` + quoteIdent(table) + ` ` + definition).Error; err != nil {
		return err
	}
	for _, leaf := range leaves {
		var attached bool
		if err := conn.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid=to_regclass($1) AND inhparent=to_regclass($2))`, leafIndex(leaf), index).Row().Scan(&attached); err != nil {
			return err
		}
		if attached {
			continue
		}
		if err := conn.WithContext(ctx).Exec(`ALTER INDEX ` + index + ` ATTACH PARTITION ` + leafIndex(leaf)).Error; err != nil {
			return fmt.Errorf("attach index of %s: %w", leaf, err)
		}
	}
	return nil
}

// 原始消息发布重试任务每数秒查询一次已归档但未发布的消息，分区删除前也检查同一条件；
// 绝大多数行均已发布，使用部分索引可避免扫描全部按月分区。
func init() {
	registerConnMigration(18, "raw_pending_publish_index", func(ctx context.Context, conn *gorm.DB) error {
		return createPartitionedIndex(ctx, conn, "raw_archive_index", "raw_archive_index_pending_idx", "(archived_at) WHERE published_at = 0")
	})
}

// 原始消息列表在租户内按 (received_at, message_id) 倒序分页，游标翻页也基于该组合键；
// 此索引可同时支撑两种查询，无需对租户数据排序。
func init() {
	registerConnMigration(23, "raw_listing_index", func(ctx context.Context, conn *gorm.DB) error {
		return createPartitionedIndex(ctx, conn, "raw_archive_index", "raw_archive_index_listing_idx", "(tenant_id, received_at DESC, message_id DESC)")
	})
}

// 审计日志查询在租户内按最新时间倒序分页。
func init() {
	registerConnMigration(25, "audit_log_listing_index", func(ctx context.Context, conn *gorm.DB) error {
		return createPartitionedIndex(ctx, conn, "audit_log", "audit_log_tenant_created_idx", "(tenant_id, created_at DESC, id DESC)")
	})
}
