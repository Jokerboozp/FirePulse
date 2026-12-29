// Package version 报告当前运行的构建版本信息。发布镜像通过 -ldflags -X
// 注入 Version 与 Revision；源码运行时报告 "dev"，并在 Git 仓库内读取 Go 构建时记录的提交号。
package version

import "runtime/debug"

var (
	Version  = "dev"
	Revision = ""
)

// Commit 返回构建注入的修订号，或 Go 从 Git 嵌入的提交哈希。
func Commit() string {
	if Revision != "" {
		return Revision
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value
			}
		}
	}
	return ""
}
