package api

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"time"

	"github.com/laiwf94/ledgerd/internal/backup"
	"github.com/laiwf94/ledgerd/internal/ledger"
	"github.com/laiwf94/ledgerd/internal/metrics"
)

// Online backups (ledger/backup.go).
//
//	POST /v1/admin/backup     {"name": "nightly-2026-12-28"}   copy the ledger and keep it as <name>
//
// The server keeps the backup in the target it was started with
// (Config.BackupTarget or Config.BackupDir: a local directory, or an HTTP
// PUT receiver), never a place the caller names, so the admin token cannot
// be used to write files elsewhere. The copy is staged under a hidden
// temporary name and committed to the target once its manifest is synced:
// renamed into place in a directory, or uploaded with the manifest last.
// Either way a backup whose manifest is there is a finished one. One
// backup runs at a time; reads and writes go on throughout. The answer
// comes when the backup is kept, however long that takes.

// backupNamePattern is what a backup's name may be: it becomes a directory name.
var backupNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type backupJSON struct {
	Name       string                 `json:"name"`
	Path       string                 `json:"path"`
	DurationMS int64                  `json:"duration_ms"`
	Manifest   *ledger.BackupManifest `json:"manifest"`
}

type backups struct {
	target  backup.Target
	running chan struct{}
	now     func() time.Time

	mOK, mFailed, mBytes *metrics.Counter
}

func (s *Server) initBackups(cfg Config) {
	s.backups = backups{target: cfg.BackupTarget, running: make(chan struct{}, 1), now: time.Now}
	if s.backups.target == nil && cfg.BackupDir != "" {
		s.backups.target = backup.NewFSTarget(cfg.BackupDir)
	}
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
	if b.target == nil {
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
	if exists, err := b.target.Exists(r.Context(), name); err != nil {
		return targetError(err)
	} else if exists {
		return &apiError{http.StatusConflict, "already_exists", fmt.Sprintf("a backup named %q already exists", name)}
	}
	// Stage clears what a crash or a failure to clean up left there.
	tmp, err := b.target.Stage(name)
	if err != nil {
		return err
	}
	// A large ledger takes longer to copy than the server's write timeout.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	start := time.Now()
	m, err := s.l.Backup(r.Context(), tmp)
	if err == nil {
		err = b.target.Commit(r.Context(), name, tmp, backup.Files(m))
	}
	if err != nil {
		os.RemoveAll(tmp)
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
		return targetError(err)
	}
	b.mOK.Inc()
	b.mBytes.Add(uint64(m.Bytes))
	out := backupJSON{Name: name, Path: b.target.Location(name), DurationMS: time.Since(start).Milliseconds(), Manifest: m}
	s.log.Info("backup written", "request_id", requestIDOf(r), "name", name, "by", by, "bytes", m.Bytes,
		"first_record", m.FirstRecord, "last_record", m.LastRecord, "segments", len(m.Segments), "duration_ms", out.DurationMS)
	writeJSON(w, http.StatusCreated, out)
	return nil
}

// targetError answers 502 backup_target_failed when the target itself
// failed, so a caller can tell an unreachable receiver from a server fault.
func targetError(err error) error {
	if errors.Is(err, backup.ErrTarget) {
		return &apiError{http.StatusBadGateway, "backup_target_failed", err.Error()}
	}
	return err
}
