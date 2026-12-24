// Package backup keeps finished online backups somewhere: a Target takes the
// directory Ledger.Backup wrote and makes it a kept backup under its name.
//
// Two targets ship. FSTarget keeps backups as directories under a local
// root, staging each beside them and renaming it into place once complete.
// HTTPTarget uploads each file with PUT to a base URL, checksummed with
// RFC 9530 digests, retried with backoff and, for files larger than a
// chunk, resumable: an interrupted upload asks the receiver how much it
// holds and goes on from there. Either way the manifest, backup.json, is
// the last file kept, so a backup whose manifest can be read is complete.
package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// Target is where backups are kept.
//
// A backup is made in three steps: Stage names a local directory, the
// ledger writes the backup into it (Ledger.Backup), and Commit keeps it
// under its name. A staged directory that is not committed, or whose
// Commit fails, is the caller's to remove.
type Target interface {
	// Stage returns a local directory for a backup named name to be
	// written into: it does not exist (anything left there by an
	// interrupted backup is removed) and its parent does.
	Stage(name string) (string, error)
	// Exists reports whether a backup named name is already kept.
	Exists(ctx context.Context, name string) (bool, error)
	// Commit keeps the backup written in dir under name. files lists every
	// file in dir, in the order they are to be kept, the manifest last
	// (Files). On success dir no longer exists.
	Commit(ctx context.Context, name, dir string, files []File) error
	// Location names where a backup named name is kept, for answers and
	// logs: a path or a URL, never a secret.
	Location(name string) string
}

// ErrTarget marks a failure of the target itself (the receiver refused or
// could not be reached), as opposed to a failure to make the backup.
var ErrTarget = errors.New("the backup target failed")

// File is one file of a staged backup.
type File struct {
	// Path is the file's path in the backup, with forward slashes.
	Path string
	// Bytes and SHA256 (lowercase hex) are what the file must hold; when
	// SHA256 is empty the file is taken as it is and hashed when kept.
	Bytes  int64
	SHA256 string
}

// Files lists the files of a backup described by m, in the order a target
// keeps them: the snapshot, the log segments, the log manifest and the
// backup manifest last.
func Files(m *ledger.BackupManifest) []File {
	var out []File
	if m.Snapshot != nil {
		out = append(out, File{Path: m.Snapshot.Path, Bytes: m.Snapshot.Bytes, SHA256: m.Snapshot.SHA256})
	}
	for _, s := range m.Segments {
		out = append(out, File{Path: s.Path, Bytes: s.Bytes, SHA256: s.SHA256})
	}
	return append(out, File{Path: "wal/" + wal.ManifestName, Bytes: -1}, File{Path: ledger.BackupManifestName, Bytes: -1})
}

// checkName refuses a backup name that is not one path element.
func checkName(name string) error {
	if name == "" || name == "." || name == ".." || path.Base(name) != name || filepath.Base(name) != name {
		return fmt.Errorf("backup name %q is not a single path element", name)
	}
	return nil
}

// checkPath refuses a file path that leaves the backup.
func checkPath(p string) error {
	if !filepath.IsLocal(filepath.FromSlash(p)) || path.Clean(p) != p {
		return fmt.Errorf("backup file path %q is not inside the backup", p)
	}
	return nil
}

// stageIn returns <root>/.<name>.partial with anything left there removed.
func stageIn(root, name string) (string, error) {
	if err := checkName(name); err != nil {
		return "", err
	}
	dir := filepath.Join(root, "."+name+".partial")
	if err := os.RemoveAll(dir); err != nil {
		return "", err
	}
	return dir, nil
}

// hashFile returns the length and SHA-256 of the file at p, and checks them
// against f.
func hashFile(p string, f File) (int64, []byte, error) {
	r, err := os.Open(p)
	if err != nil {
		return 0, nil, err
	}
	defer r.Close()
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return 0, nil, fmt.Errorf("reading %s: %w", f.Path, err)
	}
	sum := h.Sum(nil)
	if f.Bytes >= 0 && n != f.Bytes {
		return 0, nil, fmt.Errorf("staged file %s holds %d bytes, the manifest says %d", f.Path, n, f.Bytes)
	}
	if f.SHA256 != "" && hex.EncodeToString(sum) != f.SHA256 {
		return 0, nil, fmt.Errorf("staged file %s has SHA-256 %x, the manifest says %s", f.Path, sum, f.SHA256)
	}
	return n, sum, nil
}

// FSTarget keeps backups as directories under a local root.
type FSTarget struct {
	// Root is the directory backups are kept in, one directory each.
	Root string
}

// NewFSTarget returns a target that keeps backups under root.
func NewFSTarget(root string) *FSTarget { return &FSTarget{Root: root} }

// Stage returns <root>/.<name>.partial: on the same file system as the
// kept backups, so Commit is a rename.
func (t *FSTarget) Stage(name string) (string, error) { return stageIn(t.Root, name) }

// Exists reports whether <root>/<name> exists.
func (t *FSTarget) Exists(_ context.Context, name string) (bool, error) {
	if err := checkName(name); err != nil {
		return false, err
	}
	_, err := os.Lstat(filepath.Join(t.Root, name))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	}
	return false, err
}

// Commit renames dir to <root>/<name> and syncs the root, so the backup's
// name appears only once every file in it is durable.
func (t *FSTarget) Commit(_ context.Context, name, dir string, _ []File) error {
	if err := checkName(name); err != nil {
		return err
	}
	if err := os.Rename(dir, filepath.Join(t.Root, name)); err != nil {
		return err
	}
	return wal.OSFS{}.SyncDir(t.Root)
}

// Location is <root>/<name>.
func (t *FSTarget) Location(name string) string { return filepath.Join(t.Root, name) }
