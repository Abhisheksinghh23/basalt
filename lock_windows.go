//go:build windows

package basalt

import (
	"os"
	"syscall"
)

// lockDir opens dir/LOCK with share mode 0, so a second open (any process)
// fails with a sharing violation. Windows releases it when the process exits.
func lockDir(path string) (*os.File, error) {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil, syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, ErrLocked
	}
	return os.NewFile(uintptr(h), path), nil
}

// Windows cannot fsync a directory handle through the os package; renames rely
// on NTFS metadata journaling. This is a documented durability caveat.
func syncDir(dir string) error { return nil }
