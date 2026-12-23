package wal

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
)

// The manifest names the segments that make up the log, oldest first, by
// the index of each one's first record:
//
//	ledgerd-wal 2
//	1
//	48211
//	crc <crc32c of the lines above, 8 hex digits>
//
// Every segment but the last is sealed; the last one takes appends. The
// manifest is the authority on which segment files belong to the log: it is
// replaced atomically (temporary file, fsync, rename, directory fsync) when
// a segment is added or dropped, and a segment file it does not list is left
// over from an interrupted roll or drop.
//
// Version 2 marks a log whose records may be hash-chained (chain.go).
// Version 1 manifests are still read, and Open rewrites them as version 2
// before it appends a chained record, so a binary that predates the chain
// refuses the log instead of misreading it.
// ManifestName is the file name of a log directory's manifest.
const ManifestName = manifestName

const (
	manifestName    = "MANIFEST"
	manifestMagic   = "ledgerd-wal 2"
	manifestPrefix  = "ledgerd-wal "
	manifestVersion = 2
	lockName        = "LOCK"
)

// errAfterRename marks a manifest write that failed after the rename, when
// the directory may hold either version.
var errAfterRename = errors.New("manifest renamed but the directory fsync failed")

// EncodeManifest returns the manifest of a log whose segments start at the
// given record numbers, oldest first. Tools and tests use it to assemble a
// log directory from segment files.
func EncodeManifest(firsts []uint64) []byte { return encodeManifest(firsts) }

func encodeManifest(firsts []uint64) []byte { return encodeManifestVersion(manifestVersion, firsts) }

func encodeManifestVersion(version int, firsts []uint64) []byte {
	b := strconv.AppendInt([]byte(manifestPrefix), int64(version), 10)
	b = append(b, '\n')
	for _, f := range firsts {
		b = strconv.AppendUint(b, f, 10)
		b = append(b, '\n')
	}
	sum := crc32.Checksum(b, crcTable)
	b = append(b, "crc "...)
	b = appendHex32(b, sum)
	return append(b, '\n')
}

// decodeManifest returns the segments a manifest lists and its version.
func decodeManifest(data []byte) ([]uint64, int, error) {
	if len(data) == 0 || data[len(data)-1] != '\n' {
		return nil, 0, errors.New("manifest is truncated")
	}
	last := bytes.LastIndexByte(data[:len(data)-1], '\n') + 1
	body, tail := data[:last], data[last:len(data)-1]
	if !bytes.HasPrefix(tail, []byte("crc ")) {
		return nil, 0, errors.New("manifest has no checksum line")
	}
	sum, ok := parseHex32(tail[4:])
	if !ok || crc32.Checksum(body, crcTable) != sum {
		return nil, 0, errors.New("manifest checksum mismatch")
	}
	lines := bytes.Split(body[:max(len(body)-1, 0)], []byte("\n"))
	version := 0
	switch string(lines[0]) {
	case manifestPrefix + "1":
		version = 1
	case manifestPrefix + "2":
		version = 2
	}
	if len(lines) < 2 || version == 0 {
		return nil, 0, errors.New("manifest has an unknown format or no segments")
	}
	firsts := make([]uint64, 0, len(lines)-1)
	for _, ln := range lines[1:] {
		f, err := strconv.ParseUint(string(ln), 10, 64)
		if err != nil || f == 0 || (len(firsts) > 0 && f <= firsts[len(firsts)-1]) {
			return nil, 0, fmt.Errorf("manifest lists a bad segment %q", ln)
		}
		firsts = append(firsts, f)
	}
	if !bytes.Equal(encodeManifestVersion(version, firsts), data) {
		return nil, 0, errors.New("manifest is not in canonical form")
	}
	return firsts, version, nil
}

// readManifest returns the segments listed in dir's manifest and its
// version. A missing manifest is reported with an error matching
// os.ErrNotExist.
func readManifest(fsys FS, dir string) ([]uint64, int, error) {
	data, err := ReadFile(fsys, filepath.Join(dir, manifestName))
	if err != nil {
		return nil, 0, err
	}
	firsts, version, err := decodeManifest(data)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return firsts, version, nil
}

// writeManifest atomically replaces dir's manifest.
func writeManifest(fsys FS, dir string, firsts []uint64, wrap func(File) File) error {
	tmpPath := filepath.Join(dir, manifestName+".tmp")
	osf, err := fsys.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	var f File = osf
	if wrap != nil {
		f = wrap(osf)
	}
	if _, err := f.Write(encodeManifest(firsts)); err != nil {
		f.Close()
		fsys.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		fsys.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		fsys.Remove(tmpPath)
		return err
	}
	if err := fsys.Rename(tmpPath, filepath.Join(dir, manifestName)); err != nil {
		fsys.Remove(tmpPath)
		return err
	}
	if err := fsys.SyncDir(dir); err != nil {
		return fmt.Errorf("%w: %w", errAfterRename, err)
	}
	return nil
}

// SegmentPaths returns the paths of the segments listed in the manifest of
// the log in dir, oldest first. The last one is the segment taking appends.
func SegmentPaths(dir string) ([]string, error) {
	return SegmentPathsFS(OSFS{}, dir)
}

// SegmentPathsFS is SegmentPaths on the file system fsys.
func SegmentPathsFS(fsys FS, dir string) ([]string, error) {
	firsts, _, err := readManifest(fsys, dir)
	if err != nil {
		return nil, err
	}
	paths := make([]string, len(firsts))
	for i, f := range firsts {
		paths[i] = filepath.Join(dir, segName(f))
	}
	return paths, nil
}

func appendHex32(b []byte, v uint32) []byte {
	const digits = "0123456789abcdef"
	for s := 28; s >= 0; s -= 4 {
		b = append(b, digits[(v>>uint(s))&0xf])
	}
	return b
}

// parseHex32 accepts exactly 8 lower-case hex digits, so each value has one
// encoding.
func parseHex32(b []byte) (uint32, bool) {
	if len(b) != 8 {
		return 0, false
	}
	var v uint32
	for _, c := range b {
		switch {
		case c >= '0' && c <= '9':
			v = v<<4 | uint32(c-'0')
		case c >= 'a' && c <= 'f':
			v = v<<4 | uint32(c-'a'+10)
		default:
			return 0, false
		}
	}
	return v, true
}
