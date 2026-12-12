//go:build !linux

package wal

import (
	"errors"
	"os"
)

// syncData is f.Sync. On macOS Go's Sync is fcntl(F_FULLFSYNC), which is
// what makes the drive flush its own cache; plain fsync there does not, so
// it is kept even though it costs milliseconds.
func syncData(f *os.File) error { return f.Sync() }

var errNoAllocate = errors.New("preallocation is not supported on this platform")

// allocate does nothing outside Linux: segments grow as they are written.
func allocate(*os.File, int64) error { return errNoAllocate }

// preallocates reports whether allocate reserves space on this platform.
const preallocates = false
