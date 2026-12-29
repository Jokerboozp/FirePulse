package config

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

// LoadEnvFile 加载安装脚本生成的字面量 KEY=VALUE 环境文件。
// 支持 UTF-8（含或不含 BOM）、CRLF、注释与引号包裹值。
// 不会对值执行 Shell 命令求值或变量展开；已有的进程环境变量（含空值）优先级更高。
func LoadEnvFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open environment file: %w", err)
	}
	defer file.Close()

	entries := make(map[string]string)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := scanner.Text()
		if lineNo == 1 {
			line = strings.TrimPrefix(line, "\ufeff")
		}
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		if !ok || !validEnvKey(key) {
			return fmt.Errorf("environment file line %d: expected KEY=VALUE", lineNo)
		}
		if strings.IndexByte(value, 0) >= 0 {
			return fmt.Errorf("environment file line %d: invalid value", lineNo)
		}
		if len(value) > 0 && (value[0] == '\'' || value[0] == '"') {
			end := strings.IndexByte(value[1:], value[0])
			if end < 0 {
				return fmt.Errorf("environment file line %d: unclosed quote", lineNo)
			}
			end++
			tail := strings.TrimSpace(value[end+1:])
			if tail != "" && !strings.HasPrefix(tail, "#") {
				return fmt.Errorf("environment file line %d: unexpected text after quote", lineNo)
			}
			value = value[1:end]
		} else if comment := strings.Index(value, " #"); comment >= 0 {
			value = strings.TrimSpace(value[:comment])
		}
		entries[key] = value
	}
	if err := scanner.Err(); err != nil {
		// 扫描错误可能被调用方包装返回，禁止包含文件内容。
		return fmt.Errorf("read environment file: %w", err)
	}
	for key, value := range entries {
		if _, exists := os.LookupEnv(key); !exists {
			if err := os.Setenv(key, value); err != nil {
				return fmt.Errorf("set environment variable %s: %w", key, err)
			}
		}
	}
	return nil
}

func validEnvKey(key string) bool {
	if key == "" {
		return false
	}
	for i, c := range key {
		if c != '_' && !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') && !(i > 0 && c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
