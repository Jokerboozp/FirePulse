package postgres

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"gorm.io/gorm"

	"iot-platform/internal/model"
)

// 大体量追加型表按服务端生成的时间列以 UTC 月份做范围分区，使留存清理可直接整月删表而非逐行删除。
// 迁移 10 在不中断写入的情况下完成建索引等准备工作；迁移 11 将原表重命名为 <table>_legacy
// 并作为切换点之前的分区挂载到新父表，无需拷贝数据或全表重扫。后续月份各自拥有独立分区，
// 默认分区用于兜底尚未提前创建月份分区时到达的数据。
//
// 尽管主键现已包含分区键，消息 ID 仍保持全局唯一：原始消息写入前先在 raw_ingest_reservation 占位，
// 标准消息先占用 standard_message_key，且插入时会跳过任意分区中已存在的 ID。

type partitionedTable struct {
	name, key string
	// timestamptz 为 true 表示分区键为 timestamptz，否则为 Unix 毫秒时间戳。
	timestamptz bool
	pk          []string
	// pending 非空时表示不可随分区一并删除的在途行条件（如未发布的原始消息、未处理的标准消息）。
	pending string
}

var partitionedTables = []partitionedTable{
	{name: "raw_archive_index", key: "received_at", pk: []string{"tenant_id", "message_id"}, pending: "published_at = 0"},
	{name: "raw_message_log", key: "received_at", pk: []string{"tenant_id", "message_id"}},
	{name: "standard_message", key: "created_at", pk: []string{"tenant_id", "message_id"}, pending: "processed_at = 0"},
	{name: "device_state_event", key: "created_at", timestamptz: true, pk: []string{"id"}},
	{name: "audit_log", key: "created_at", pk: []string{"id"}},
}

// partitionsAhead 指定在当前月份之后预先创建的未来月份分区数。
const partitionsAhead = 3

func partitionSpec(table string) (partitionedTable, bool) {
	for _, t := range partitionedTables {
		if t.name == table {
			return t, true
		}
	}
	return partitionedTable{}, false
}

func monthStart(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

func (t partitionedTable) bound(at time.Time) string {
	if t.timestamptz {
		return "'" + at.UTC().Format(time.RFC3339) + "'::timestamptz"
	}
	return fmt.Sprint(at.UnixMilli())
}

func (t partitionedTable) monthName(month time.Time) string {
	return fmt.Sprintf("%s_p%04d%02d", t.name, month.Year(), int(month.Month()))
}

var indexOn = regexp.MustCompile(`^CREATE (UNIQUE )?INDEX (\S+) ON (?:ONLY )?(?:public\.)?(\S+) USING (.*)$`)

// switchToPartitions 在迁移事务内将已完成准备的单张表切换为分区表。
func switchToPartitions(ctx context.Context, tx *gorm.DB, t partitionedTable) error {
	var kind string
	if err := tx.WithContext(ctx).Raw(`SELECT relkind::text FROM pg_class WHERE oid=to_regclass($1)`, t.name).Row().Scan(&kind); err != nil {
		return err
	}
	if kind == "p" {
		return nil
	}
	var cutoverMS int64
	if err := tx.WithContext(ctx).Raw(`SELECT cutover_ms FROM partition_cutover WHERE table_name=$1`, t.name).Row().Scan(&cutoverMS); err != nil {
		return fmt.Errorf("%s: cutover not prepared: %w", t.name, err)
	}
	cutover := time.UnixMilli(cutoverMS).UTC()
	legacy := t.name + "_legacy"
	type index struct{ name, def string }
	rows, err := tx.WithContext(ctx).Raw(`SELECT c.relname, pg_get_indexdef(i.indexrelid), i.indisprimary
FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid=to_regclass($1) ORDER BY c.relname`, t.name).Rows()
	if err != nil {
		return err
	}
	var indexes []index
	var primary string
	for rows.Next() {
		var ix index
		var isPrimary bool
		if err = rows.Scan(&ix.name, &ix.def, &isPrimary); err != nil {
			rows.Close()
			return err
		}
		switch {
		case isPrimary:
			primary = ix.name
		case ix.name == t.name+"_partition_key":
		default:
			indexes = append(indexes, ix)
		}
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	exec := func(sqlStmt string) error {
		if err := tx.WithContext(ctx).Exec(sqlStmt).Error; err != nil {
			return fmt.Errorf("%s: %w: %s", t.name, err, sqlStmt)
		}
		return nil
	}
	if err = exec(`ALTER TABLE ` + quoteIdent(t.name) + ` RENAME TO ` + quoteIdent(legacy)); err != nil {
		return err
	}
	// 旧主键不包含分区键；迁移 10 预先构建的唯一索引以相同列作为前导列，仍可支撑按 ID 查找。
	if primary != "" {
		if err = exec(`ALTER TABLE ` + quoteIdent(legacy) + ` DROP CONSTRAINT ` + quoteIdent(primary)); err != nil {
			return err
		}
	}
	// 将预建索引直接提升为旧分区主键而不重建，挂载时可直接复用为父表主键在该分区上的实现。
	if err = exec(`ALTER TABLE ` + quoteIdent(legacy) + ` ADD CONSTRAINT ` + quoteIdent(legacy+"_pkey") + ` PRIMARY KEY USING INDEX ` + quoteIdent(t.name+"_partition_key")); err != nil {
		return err
	}
	for _, ix := range indexes {
		if err = exec(`ALTER INDEX ` + quoteIdent(ix.name) + ` RENAME TO ` + quoteIdent(ix.name+"_legacy")); err != nil {
			return err
		}
	}
	if err = exec(`CREATE TABLE ` + quoteIdent(t.name) + ` (LIKE ` + quoteIdent(legacy) + ` INCLUDING DEFAULTS) PARTITION BY RANGE (` + quoteIdent(t.key) + `)`); err != nil {
		return err
	}
	if err = exec(`ALTER TABLE ` + quoteIdent(t.name) + ` ADD CONSTRAINT ` + quoteIdent(t.name+"_pkey") + ` PRIMARY KEY (` + strings.Join(append(append([]string(nil), t.pk...), t.key), ",") + `)`); err != nil {
		return err
	}
	// 父表沿用原有索引名，确保幂等基线建表脚本能识别已有索引，不会在各分区上重复构建。
	for _, ix := range indexes {
		m := indexOn.FindStringSubmatch(ix.def)
		if m == nil || m[1] != "" {
			// 不包含分区键的唯一索引仅保留在旧分区上。
			continue
		}
		if err = exec(`CREATE INDEX ` + quoteIdent(ix.name) + ` ON ` + quoteIdent(t.name) + ` USING ` + m[4]); err != nil {
			return err
		}
	}
	// 原表列（bigserial）拥有的序列需转归父表，避免后续删除旧分区时一并删掉序列。
	if err = tx.WithContext(ctx).Exec(`DO $$ DECLARE s record; BEGIN
FOR s IN SELECT pg_get_serial_sequence('` + legacy + `', a.attname) AS seq, a.attname FROM pg_attribute a
  WHERE a.attrelid=to_regclass('` + legacy + `') AND a.attnum>0 AND NOT a.attisdropped AND pg_get_serial_sequence('` + legacy + `', a.attname) IS NOT NULL
LOOP EXECUTE format('ALTER SEQUENCE %s OWNED BY %I.%I', s.seq, '` + t.name + `', s.attname); END LOOP; END $$`).Error; err != nil {
		return fmt.Errorf("%s: sequence ownership: %w", t.name, err)
	}
	if err = exec(`ALTER TABLE ` + quoteIdent(t.name) + ` ATTACH PARTITION ` + quoteIdent(legacy) + ` FOR VALUES FROM (MINVALUE) TO (` + t.bound(cutover) + `)`); err != nil {
		return err
	}
	if err = exec(`CREATE TABLE ` + quoteIdent(t.name+"_default") + ` PARTITION OF ` + quoteIdent(t.name) + ` DEFAULT`); err != nil {
		return err
	}
	for month := cutover; month.Before(monthStart(time.Now()).AddDate(0, partitionsAhead+1, 0)) || month.Equal(cutover); month = month.AddDate(0, 1, 0) {
		if err = createMonth(ctx, tx, t, month); err != nil {
			return err
		}
	}
	return nil
}

// createMonth 为切换点及之后的指定月份创建分区。
func createMonth(ctx context.Context, db *gorm.DB, t partitionedTable, month time.Time) error {
	if err := db.WithContext(ctx).Exec(`CREATE TABLE IF NOT EXISTS ` + quoteIdent(t.monthName(month)) + ` PARTITION OF ` + quoteIdent(t.name) +
		` FOR VALUES FROM (` + t.bound(month) + `) TO (` + t.bound(month.AddDate(0, 1, 0)) + `)`).Error; err != nil {
		return fmt.Errorf("create partition %s: %w", t.monthName(month), err)
	}
	return nil
}

func migratePartitions(ctx context.Context, tx *gorm.DB) error {
	if err := tx.WithContext(ctx).Exec(`SET LOCAL lock_timeout = '60s'`).Error; err != nil {
		return err
	}
	for _, t := range partitionedTables {
		if err := switchToPartitions(ctx, tx, t); err != nil {
			return err
		}
	}
	return nil
}

func init() { registerMigration(11, "partition_large_tables", migratePartitions) }

// isPartitioned 返回指定表是否已切换为分区表。
func (r *Repository) isPartitioned(ctx context.Context, table string) (bool, error) {
	var kind *string
	err := r.db.WithContext(ctx).Raw(`SELECT relkind::text FROM pg_class WHERE oid=to_regclass($1)`, table).Row().Scan(&kind)
	return err == nil && kind != nil && *kind == "p", err
}

// EnsurePartitions 为当前月及未来数月提前创建分区，避免数据落入默认分区。
// 若某个月份的数据已提前落入默认分区，则该月分区无法创建并将返回错误，相关数据仍可在默认分区中正常查询。
func (r *Repository) EnsurePartitions(ctx context.Context, now time.Time) error {
	var failures []error
	for _, t := range partitionedTables {
		partitioned, err := r.isPartitioned(ctx, t.name)
		if err != nil || !partitioned {
			failures = append(failures, err)
			continue
		}
		var cutoverMS int64
		if err = r.db.WithContext(ctx).Raw(`SELECT cutover_ms FROM partition_cutover WHERE table_name=$1`, t.name).Row().Scan(&cutoverMS); err != nil {
			failures = append(failures, err)
			continue
		}
		cutover := time.UnixMilli(cutoverMS).UTC()
		for month := monthStart(now); !month.After(monthStart(now).AddDate(0, partitionsAhead, 0)); month = month.AddDate(0, 1, 0) {
			if month.Before(cutover) {
				continue
			}
			if err = createMonth(ctx, r.db, t, month); err != nil {
				failures = append(failures, err)
			}
		}
	}
	return errors.Join(failures...)
}

var monthPartition = regexp.MustCompile(`_p(\d{4})(\d{2})$`)

// ExpiredPartitions 按时间从早到晚列出 table 中结束时间不晚于 cutoff 的按月分区。
func (r *Repository) ExpiredPartitions(ctx context.Context, table string, cutoff time.Time) ([]model.TablePartition, error) {
	spec, ok := partitionSpec(table)
	if !ok {
		return nil, nil
	}
	rows, err := r.db.WithContext(ctx).Raw(`SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid WHERE i.inhparent=to_regclass($1) ORDER BY c.relname`, spec.name).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.TablePartition{}
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			return nil, err
		}
		m := monthPartition.FindStringSubmatch(name)
		if m == nil || !strings.HasPrefix(name, spec.name+"_p") {
			continue
		}
		var year, month int
		if _, err := fmt.Sscanf(m[1]+" "+m[2], "%d %d", &year, &month); err != nil {
			continue
		}
		from := time.Date(year, time.Month(month), 1, 0, 0, 0, 0, time.UTC)
		if to := from.AddDate(0, 1, 0); !to.After(cutoff) {
			out = append(out, model.TablePartition{Name: name, From: from, To: to})
		}
	}
	return out, rows.Err()
}

// DropPartition 删除 table 的单个按月分区；若分区内仍有必须保留的在途行（未发布或未处理消息）则跳过删除。
func (r *Repository) DropPartition(ctx context.Context, table, partition string) (bool, error) {
	spec, ok := partitionSpec(table)
	if !ok || !strings.HasPrefix(partition, spec.name) {
		return false, fmt.Errorf("unknown partition %s of %s", partition, table)
	}
	return r.dropChild(ctx, spec, partition)
}

// DropEmptyLegacy 在留存清理清空旧分区数据后删除 legacy 分区。
func (r *Repository) DropEmptyLegacy(ctx context.Context, table string) (bool, error) {
	spec, ok := partitionSpec(table)
	if !ok {
		return false, nil
	}
	var exists bool
	if err := r.db.WithContext(ctx).Raw(`SELECT to_regclass($1) IS NOT NULL`, spec.name+"_legacy").Row().Scan(&exists); err != nil || !exists {
		return false, err
	}
	var empty bool
	if err := r.db.WithContext(ctx).Raw(`SELECT NOT EXISTS (SELECT 1 FROM ` + quoteIdent(spec.name+"_legacy") + `)`).Row().Scan(&empty); err != nil || !empty {
		return false, err
	}
	return r.dropChild(ctx, spec, spec.name+"_legacy")
}

func (r *Repository) dropChild(ctx context.Context, spec partitionedTable, child string) (bool, error) {
	dropped := false
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`SET LOCAL lock_timeout = '5s'`).Error; err != nil {
			return err
		}
		if spec.pending != "" {
			var pending bool
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM ` + quoteIdent(child) + ` WHERE ` + spec.pending + `)`).Row().Scan(&pending); err != nil || pending {
				return err
			}
		}
		if err := tx.Exec(`DROP TABLE ` + quoteIdent(child)).Error; err != nil {
			return err
		}
		dropped = true
		return nil
	})
	return dropped, err
}

// leafTables 返回实际承载 table 数据的叶表列表：分区表返回各子分区，非分区表返回表自身。
func (r *Repository) leafTables(ctx context.Context, table string) ([]string, error) {
	var out []string
	if err := r.db.WithContext(ctx).Raw(`SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid WHERE i.inhparent=to_regclass($1) AND c.relkind='r' ORDER BY c.relname`, table).Scan(&out).Error; err != nil {
		return nil, err
	}
	if len(out) == 0 {
		out = []string{table}
	}
	return out, nil
}
