package durablequeue

import (
	"golang.org/x/sys/windows"
	"os"
)

func lockQueue(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &windows.Overlapped{}); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// 原子替换前文件内容已完成落盘。Windows 不通过 os.File 暴露目录 fsync，
// 因此队列在该平台上提供进程重启级恢复保证。
func syncDirectory(string) error { return nil }
