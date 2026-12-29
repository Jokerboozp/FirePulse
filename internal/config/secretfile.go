package config

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
)

// secretSuffixes 定义允许从文件读取的敏感环境变量后缀：对于此类变量 NAME，
// NAME_FILE 指向包含其值的文件路径，避免密钥直接暴露在进程环境变量中
// （例如 Compose secrets 挂载在 /run/secrets 下）。
var secretSuffixes = []string{"_SECRET", "_PASSWORD", "_TOKEN", "_KEY", "_DSN"}

const maxSecretFileBytes = 64 << 10

// ApplySecretFiles 为所有值为空的敏感变量 NAME 从对应的 NAME_FILE 读取内容并赋值。
// 文件末尾的换行符会被去除。同时设置 NAME 与 NAME_FILE，或文件不可读/超出大小限制时报错。
func ApplySecretFiles() error {
	var errs []error
	for _, entry := range os.Environ() {
		key, path, _ := strings.Cut(entry, "=")
		name, ok := strings.CutSuffix(key, "_FILE")
		if !ok || !isSecretName(name) || strings.TrimSpace(path) == "" {
			continue
		}
		if os.Getenv(name) != "" {
			errs = append(errs, fmt.Errorf("set either %s or %s, not both", name, key))
			continue
		}
		value, err := readSecretFile(path)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", key, err))
			continue
		}
		if err = os.Setenv(name, value); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", key, err))
		}
	}
	return errors.Join(errs...)
}

func isSecretName(name string) bool {
	if !strings.HasPrefix(name, "IOT_") && !strings.HasPrefix(name, "DEEPSEEK_") && !strings.HasPrefix(name, "OPENAI_") {
		return false
	}
	for _, suffix := range secretSuffixes {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

func readSecretFile(path string) (string, error) {
	f, err := os.Open(strings.TrimSpace(path))
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxSecretFileBytes+1))
	if err != nil {
		return "", err
	}
	if len(b) > maxSecretFileBytes {
		return "", fmt.Errorf("file is larger than %d bytes", maxSecretFileBytes)
	}
	return strings.TrimRight(string(b), "\r\n"), nil
}

// 显式指定的服务密码优先；Compose 密码仅作为本地开发场景下 DSN 未内嵌密码时的兜底。
func postgresDSN(dsn string) string {
	if value := os.Getenv("IOT_POSTGRES_PASSWORD"); value != "" {
		return withPassword(dsn, value)
	}
	if u, err := url.Parse(dsn); err == nil && u.User != nil {
		if _, ok := u.User.Password(); ok {
			return dsn
		}
	}
	return withPassword(dsn, os.Getenv("POSTGRES_PASSWORD"))
}

// withPassword 将密码写入 postgres:// 格式的 DSN；密码为空或 DSN 为 key=value 格式时原样返回。
func withPassword(dsn, password string) string {
	if password == "" || dsn == "" {
		return dsn
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Scheme == "" || u.User == nil {
		return dsn
	}
	u.User = url.UserPassword(u.User.Username(), password)
	return u.String()
}
