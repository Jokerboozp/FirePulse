package platformapp

import (
	"context"
	"fmt"
	"os"
	"time"

	"iot-platform/internal/adapters/postgres"
	"iot-platform/internal/config"
)

// migrateCommand 执行 "iot-platform migrate [--check]"：应用数据库迁移后退出，
// 或携带 --check 仅列出升级待执行的迁移。平台正常启动时仍会自动迁移，
// 该命令便于在替换运行进程前预先迁移（并查看待迁移数量）。
func migrateCommand(args []string) int {
	check := len(args) == 1 && args[0] == "--check"
	if len(args) > 1 || len(args) == 1 && !check {
		fmt.Fprintln(os.Stderr, "usage: iot-platform [--env-file FILE] migrate [--check]")
		return 2
	}
	dsn := config.Load().PostgresDSN
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "IOT_POSTGRES_DSN is not set")
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	pending, err := postgres.Pending(ctx, dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "read migrations:", err)
		return 1
	}
	for _, name := range pending {
		fmt.Println(name)
	}
	if check {
		fmt.Fprintf(os.Stderr, "%d pending migration(s)\n", len(pending))
		return 0
	}
	if err = postgres.MigrateDSN(ctx, dsn); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		return 1
	}
	fmt.Fprintf(os.Stderr, "applied %d migration(s)\n", len(pending))
	return 0
}
