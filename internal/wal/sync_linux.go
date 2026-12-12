package wal

import (
	"errors"
	"os"
	"syscall"
)

// syncData flushes f's data and the metadata needed to read it back,
// including its size, with fdatasync. Unlike fsync it does not wait for
// timestamps to be journaled, which in a preallocated segment is the only
// metadata an append changes.
func syncData(f *os.File) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var serr error
	if err := rc.Control(func(fd uintptr) {
		for {
			serr = syscall.Fdatasync(int(fd))
			if !errors.Is(serr, syscall.EINTR) {
				return
			}
		}
	}); err != nil {
		return err
	}
	if serr != nil {
		return &os.PathError{Op: "fdatasync", Path: f.Name(), Err: serr}
	}
	return nil
}

// allocate reserves disk blocks for the first size bytes of f with
// fallocate, growing the file with zero bytes if it is shorter. A file
// system that cannot preallocate reports an error and the file is left as
// it was.
func allocate(f *os.File, size int64) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var aerr error
	if err := rc.Control(func(fd uintptr) {
		for {
			aerr = syscall.Fallocate(int(fd), 0, 0, size)
			if !errors.Is(aerr, syscall.EINTR) {
				return
			}
		}
	}); err != nil {
		return err
	}
	if aerr != nil {
		return &os.PathError{Op: "fallocate", Path: f.Name(), Err: aerr}
	}
	return nil
}

// preallocates reports whether allocate reserves space on this platform.
const preallocates = true
