package wal

// Starting a log part way through. A follower seeded from its leader's
// snapshot holds no records before the segment that holds the snapshot's
// record, just as a log whose older segments were dropped does not. Create
// makes such a log, empty, whose first segment starts at a given record; its
// first record's link to the one before it cannot be checked, exactly as in
// a log that dropped its older segments, and every later link can.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// ErrExists means Create found a log already in the directory.
var ErrExists = errors.New("a log already exists in the directory")

// Create makes an empty log in dir whose first segment starts at record
// first, which must be at least 1. The directory is created if needed and
// must not hold a log already (ErrExists). The new segment and the manifest
// are durable when it returns; Open then opens the log, and Mirror appends
// the bytes of another log's segment that starts at first.
func Create(dir string, opts Options, first uint64) error {
	if first == 0 {
		return errors.New("wal: records are numbered from 1")
	}
	if opts.FS == nil {
		opts.FS = OSFS{}
	}
	fsys := opts.FS
	if err := MkdirAll(fsys, dir); err != nil {
		return err
	}
	lockf, err := fsys.Lock(filepath.Join(dir, lockName), true)
	if err != nil {
		return err
	}
	defer lockf.Close()
	if _, err := fsys.Stat(filepath.Join(dir, manifestName)); err == nil {
		return fmt.Errorf("%w: %s", ErrExists, dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	segs, err := listSegments(fsys, dir)
	if err != nil {
		return err
	}
	// Segment files without a manifest are left by a crash while a log was
	// being created, before any record could be appended.
	for _, s := range segs {
		path := filepath.Join(dir, segName(s))
		if st, err := fsys.Stat(path); err != nil || st.Size() != 0 {
			return fmt.Errorf("%w: segment %s exists without a manifest", ErrCorrupt, segName(s))
		}
		if err := fsys.Remove(path); err != nil {
			return err
		}
	}
	osf, err := fsys.OpenFile(filepath.Join(dir, segName(first)), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	var f File = osf
	if opts.WrapFile != nil {
		f = opts.WrapFile(osf)
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = fsys.SyncDir(dir)
	}
	if err == nil {
		err = writeManifest(fsys, dir, []uint64{first}, opts.WrapFile)
	}
	return err
}

// NewestSegment returns the first record of the newest segment of the log
// in dir, as its manifest lists it, without opening or locking the log. ok
// is false when the directory holds no log.
func NewestSegment(fsys FS, dir string) (first uint64, ok bool, err error) {
	if fsys == nil {
		fsys = OSFS{}
	}
	firsts, _, err := readManifest(fsys, dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return firsts[len(firsts)-1], true, nil
}
