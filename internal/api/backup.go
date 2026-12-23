package api

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
	"github.com/laiwf94/ledgerd/internal/wal"
)

// Online backups (ledger/backup.go).
//
//	POST /v1/admin/backup     {"name": "nightly-2026-12-28"}   copy the ledger into <backup dir>/<name>
//
// The server writes the backup under the directory it was started with
// (Config.BackupDir, LEDGERD_BACKUP_DIR), never a path the caller names, so
// the admin token cannot be used to write files elsewhere. The copy is
// made under a hidden temporary name and renamed to its own once its
// manifest is synced, so a directory with the backup's name is always a
// finished backup. One backup runs at a time; reads and writes go on
// throughout. The answer comes when the backup is finished, however long
// that takes.

// backupNamePattern is what a backup's name may be: it becomes a directory name.
var backupNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type backupJSON struct {
	Name       string                 `json:"name"`
	Path       string                 `json:"path"`
	DurationMS int64                  `json:"duration_ms"`
	Manifest   *ledger.BackupManifest `json:"manifest"`
}

type backups struct {
	dir     string
	running chan struct{}
	now     func() time.Time

	mOK, mFailed, mBytes *metrics.Counter
}

func (s *Server) initBackups(cfg Config) {
	s.backups = backups{dir: cfg.BackupDir, running: make(chan struct{}, 1), now: time.Now}
	s.backups.mOK = s.m.Counter("ledgerd_backups_total", `result="ok"`, "Online backups, by result.")
	s.backups.mFailed = s.m.Counter("ledgerd_backups_total", `result="failed"`, "Online backups, by result.")
	s.backups.mBytes = s.m.Counter("ledgerd_backup_bytes_total", "", "Bytes written by finished online backups.")
}

// backup serves POST /v1/admin/backup.
func (s *Server) backup(w http.ResponseWriter, r *http.Request) error {
	if r.URL.RawQuery != "" {
		return badRequest("this endpoint takes no query parameters")
	}
	var body struct {
		Name string `json:"name"`
	}
	if err := decode(r, &body, true); err != nil {
		return err
	}
	b := &s.backups
	if b.dir == "" {
		return &apiError{http.StatusConflict, "backups_disabled", "backups are not configured: start the server with LEDGERD_BACKUP_DIR"}
	}
	name := body.Name
	if name == "" {
		name = "ledgerd-" + b.now().UTC().Format("20060102T150405Z")
	}
	if !backupNamePattern.MatchString(name) || name == "." || name == ".." {
		return badRequest("name must be 1 to 128 letters, digits, dots, dashes and underscores, starting with a letter or digit")
	}
	select {
	case b.running <- struct{}{}:
		defer func() { <-b.running }()
	default:
		return &apiError{http.StatusConflict, "backup_in_progress", "a backup is already running; retry once it has finished"}
	}
	target := filepath.Join(b.dir, name)
	if _, err := os.Lstat(target); err == nil {
		return &apiError{http.StatusConflict, "already_exists", fmt.Sprintf("a backup named %q already exists", name)}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	// Left by a backup that a crash or a failure to clean up interrupted.
	tmp := filepath.Join(b.dir, "."+name+".partial")
	if err := os.RemoveAll(tmp); err != nil {
		return err
	}
	// A large ledger takes longer to copy than the server's write timeout.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	start := time.Now()
	m, err := s.l.Backup(r.Context(), tmp)
	if err == nil {
		if err = os.Rename(tmp, target); err == nil {
			err = wal.OSFS{}.SyncDir(b.dir)
		} else {
			os.RemoveAll(tmp)
		}
	}
	by := "admin-token"
	if c := caller(r); c != nil {
		by = c.id
	}
	if err != nil {
		b.mFailed.Inc()
		s.log.Error("backup failed", "request_id", requestIDOf(r), "name", name, "by", by, "error", err.Error())
		switch {
		case errors.Is(err, ledger.ErrNoLog):
			return &apiError{http.StatusConflict, "backups_disabled", "this ledger runs in memory and has nothing on disk to back up"}
		case errors.Is(err, ledger.ErrBackupTarget):
			return &apiError{http.StatusConflict, "already_exists", fmt.Sprintf("a backup named %q already exists", name)}
		}
		return err
	}
	b.mOK.Inc()
	b.mBytes.Add(uint64(m.Bytes))
	out := backupJSON{Name: name, Path: target, DurationMS: time.Since(start).Milliseconds(), Manifest: m}
	s.log.Info("backup written", "request_id", requestIDOf(r), "name", name, "by", by, "bytes", m.Bytes,
		"first_record", m.FirstRecord, "last_record", m.LastRecord, "segments", len(m.Segments), "duration_ms", out.DurationMS)
	writeJSON(w, http.StatusCreated, out)
	return nil
}
