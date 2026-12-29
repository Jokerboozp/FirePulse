package config

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// LogLevel 读取 IOT_LOG_LEVEL。默认 info 级别不记录常规成功 HTTP 请求，
// debug 级别则记录每一次请求。
func LogLevel() (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("IOT_LOG_LEVEL"))) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("IOT_LOG_LEVEL must be debug, info, warn or error")
	}
}
