//go:build !windows

package common

import (
	"errors"
	"golang.org/x/sys/unix"
	"os"
	"time"
)

// The advisory lock is released by the kernel on process exit, including SIGKILL.
func LockFileExclusive(file *os.File, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			return err
		}
		if time.Now().After(deadline) {
			return errors.New("file lock timeout")
		}
		time.Sleep(time.Millisecond)
	}
}
func UnlockFile(file *os.File) { _ = unix.Flock(int(file.Fd()), unix.LOCK_UN) }

func LockFileShared(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_SH|unix.LOCK_NB)
}
