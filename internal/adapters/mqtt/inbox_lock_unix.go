//go:build !windows

package mqttadapter

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// lockDirectory 获取独占非阻塞建议锁，进程退出时由操作系统自动释放，
// 避免崩溃后残留过期锁。持有者在文件中记录自身 PID，便于第二个实例提示占用者。
func lockDirectory(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		holder := lockHolder(f)
		f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			if holder != "" {
				return nil, fmt.Errorf("%w (holder pid %s)", ErrInboxInUse, holder)
			}
			return nil, ErrInboxInUse
		}
		return nil, err
	}
	// 尽力写入 PID：锁本身才是权威依据，PID 仅作诊断提示。
	if err = f.Truncate(0); err == nil {
		_, _ = f.WriteAt([]byte(strconv.Itoa(os.Getpid())), 0)
	}
	return f, nil
}

// lockHolder 返回当前持锁进程写入的 PID，未知时返回空字符串。
func lockHolder(f *os.File) string {
	var buf [32]byte
	n, _ := f.ReadAt(buf[:], 0)
	pid := strings.TrimSpace(string(buf[:n]))
	if _, err := strconv.Atoi(pid); err != nil {
		return ""
	}
	return pid
}

func unlockDirectory(f *os.File) {
	_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
	_ = f.Close()
}
