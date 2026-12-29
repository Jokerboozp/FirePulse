package model

import "strings"

// SanitizePGText 替换非法 UTF-8 序列并去除 NUL 字节，避免 PostgreSQL 文本列因 SQLSTATE 22021 拒收错误字符串。
func SanitizePGText(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	return strings.ReplaceAll(s, "\x00", "")
}

// TruncateRunes 将 s 截断至最多 maxRunes 个有效 UTF-8 字符。
func TruncateRunes(s string, maxRunes int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if maxRunes <= 0 {
		return ""
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

// TruncateUTF8Bytes 将 s 截断至最多 maxBytes 字节且不拆断 UTF-8 字符，并返回是否发生截断。
func TruncateUTF8Bytes(s string, maxBytes int) (string, bool) {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if maxBytes <= 0 {
		return "", s != ""
	}
	if len(s) <= maxBytes {
		return s, false
	}
	last := 0
	for i := range s {
		if i > maxBytes {
			break
		}
		last = i
	}
	return s[:last], true
}
