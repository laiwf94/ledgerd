package main

import (
	"crypto/ed25519"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
	"github.com/laiwf94/ledgerd/internal/export"
)

var replicationCommands = map[string]func(*env, []string) int{
	"segments": cmdSegments,
	"fence":    cmdFence,
	"promote":  cmdPromote,
}

func cmdBackup(e *env, args []string) int {
	fs := e.flags("backup")
	name := fs.String("name", "", "the backup's name (a timestamp when empty)")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	b, err := e.client.Backup(e.ctx, *name)
	if err != nil {
		return e.fail(err)
	}
	return e.show(b, func(w *tabwriter.Writer) {
		m := b.Manifest
		snap := "-"
		if m.Snapshot != nil {
			snap = fmt.Sprintf("number %d at record %d, %d bytes", m.Snapshot.Number, m.Snapshot.Record, m.Snapshot.Bytes)
		}
		kvTable(w, row("name", b.Name), row("path", b.Path), row("took", (time.Duration(b.DurationMS)*time.Millisecond).String()),
			row("records", fmt.Sprintf("%d to %d", m.FirstRecord, m.LastRecord)), row("snapshot", snap),
			row("segments", strconv.Itoa(len(m.Segments))), row("bytes", u(m.Bytes)), row("epoch", u(m.Epoch)),
			row("started", timeStr(m.StartedAt)), row("finished", timeStr(m.FinishedAt)))
		if len(m.Segments) > 0 {
			fmt.Fprintln(w)
			fmt.Fprintln(w, "SEGMENT\tFIRST\tRECORDS\tBYTES\tSEALED\tSHA256")
			for _, s := range m.Segments {
				fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%t\t%s\n", s.Path, s.First, s.Records, s.Bytes, s.Sealed, s.SHA256)
			}
		}
	})
}

func cmdSegments(e *env, args []string) int {
	fs := e.flags("replication segments")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	l, err := e.client.Segments(e.ctx)
	if err != nil {
		return e.fail(err)
	}
	return e.show(l, func(w *tabwriter.Writer) {
		kvTable(w, row("first index", u(l.FirstIndex)), row("next index", u(l.NextIndex)), row("head", l.Head))
		fmt.Fprintln(w)
		fmt.Fprintln(w, "FIRST\tRECORDS\tBYTES\tSEALED\tCRC32C")
		for _, s := range l.Segments {
			fmt.Fprintf(w, "%d\t%d\t%d\t%t\t%s\n", s.First, s.Records, s.Bytes, s.Sealed, s.CRC32C)
		}
	})
}

func cmdFence(e *env, args []string) int {
	fs := e.flags("replication fence")
	epoch := fs.Uint64("epoch", 0, "the epoch the new leader was promoted at")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	if *epoch == 0 {
		return e.usageError("replication fence needs -epoch, the new leader's epoch")
	}
	f, err := e.client.Fence(e.ctx, *epoch)
	if err != nil {
		return e.fail(err)
	}
	return e.show(f, func(w *tabwriter.Writer) {
		kvTable(w, row("fenced", strconv.FormatBool(f.Fenced)), row("fenced at epoch", u(f.FencedAt)), row("own epoch", u(f.Epoch)))
	})
}

func cmdPromote(e *env, args []string) int {
	fs := e.flags("replication promote")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	p, err := e.client.Promote(e.ctx)
	if err != nil {
		return e.fail(err)
	}
	return e.show(p, func(w *tabwriter.Writer) {
		rows := [][2]string{row("role", p.Role), row("epoch", u(p.Epoch)), row("seq", u(p.Seq))}
		if o := p.OldLeader; o != nil {
			rows = append(rows, row("old leader", o.URL), row("old leader fenced", strconv.FormatBool(o.Fenced)),
				row("old leader caught up", strconv.FormatBool(o.CaughtUp)), row("records copied", u(o.RecordsCopied)))
			if o.Error != "" {
				rows = append(rows, row("old leader error", o.Error))
			}
		}
		kvTable(w, rows...)
	})
}

func cmdKeysReload(e *env, args []string) int {
	fs := e.flags("keys reload")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	r, err := e.client.ReloadKeys(e.ctx)
	if err != nil {
		return e.fail(err)
	}
	return e.show(r, func(w *tabwriter.Writer) {
		kvTable(w, row("generation", u(r.Generation)), row("keys", strconv.Itoa(r.Keys)),
			row("added", orDash(strings.Join(r.Added, ", "))), row("removed", orDash(strings.Join(r.Removed, ", "))),
			row("changed", orDash(strings.Join(r.Changed, ", "))), row("expired", orDash(strings.Join(r.Expired, ", "))))
	})
}

// cmdVerify checks the server's invariants, or with -export a journal
// export against the server's export key.
func cmdVerify(e *env, args []string) int {
	fs := e.flags("verify")
	file := fs.String("export", "", "check this export file (- for standard input) instead of the server's invariants")
	key := fs.String("key", "", "the trusted export key, base64 (by default the server's, from GET /v1/export/key)")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	if *file != "" {
		var in io.Reader = e.stdin
		if *file != "-" {
			f, err := os.Open(*file)
			if err != nil {
				return e.usageError("-export: %v", err)
			}
			defer f.Close()
			in = f
		}
		k, code := e.trustedKey(*key)
		if code != exitOK {
			return code
		}
		return e.verifyExport(in, k)
	}
	if *key != "" {
		return e.usageError("-key goes with -export")
	}
	inv, err := e.client.Invariants(e.ctx)
	if err != nil {
		return e.fail(err)
	}
	if inv.Violations == nil {
		inv.Violations = []string{}
	}
	code := e.show(inv, func(w *tabwriter.Writer) {
		result := "ok"
		if !inv.OK {
			result = fmt.Sprintf("FAILED: %d violations", len(inv.Violations))
		}
		s := inv.Stats
		kvTable(w, row("invariants", result), row("checked through seq", u(inv.CheckedThroughSeq)),
			row("took", fmt.Sprintf("%.1f ms", inv.DurationMS)), row("accounts", u(s.Accounts)), row("transfers", u(s.Transfers)),
			row("open pending", u(s.OpenPending)), row("idempotency keys", u(s.IdempotencyKeys)),
			row("log", fmt.Sprintf("%d bytes in %d segments, %d syncs", s.LogBytes, s.LogSegments, s.LogSyncs)))
		for _, v := range inv.Violations {
			fmt.Fprintf(w, "violation:\t%s\n", v)
		}
	})
	if code == exitOK && !inv.OK {
		return exitRefused
	}
	return code
}

// trustedKey is the key given, or the server's export key.
func (e *env) trustedKey(given string) (ed25519.PublicKey, int) {
	if given == "" {
		k, err := e.client.ExportKey(e.ctx)
		if err != nil {
			return nil, e.fail(err)
		}
		given = k.PublicKey
	}
	k, err := export.ParsePublicKey(strings.TrimSpace(given))
	if err != nil {
		return nil, e.usageError("export key: %v", err)
	}
	return k, exitOK
}

// verifyExport checks an export and prints the report: exit 0 when it is
// signed by the trusted key and matches its manifest, else 1.
func (e *env) verifyExport(in io.Reader, key ed25519.PublicKey) int {
	rep, err := export.Verify(in, key)
	if err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl: reading the export:", err)
		return exitTransport
	}
	code := e.show(rep, func(w *tabwriter.Writer) {
		rows := [][2]string{row("export", string(rep.Status)), row("signature", rep.Signature),
			row("file", fmt.Sprintf("%d entries in %d rows, %d bytes", rep.Entries, rep.Rows, rep.Bytes))}
		if m := rep.Manifest; m != nil {
			rows = append(rows, row("format", string(m.Format)), row("head seq", u(m.HeadSeq)),
				row("entries", fmt.Sprintf("%d to %d", m.FirstSeq, m.LastSeq)), row("key id", m.KeyID),
				row("created", timeStr(m.CreatedAt)))
		}
		if rep.Status == export.StatusDamaged && rep.IntactEntries > 0 {
			rows = append(rows, row("intact entries", u(rep.IntactEntries)))
		}
		kvTable(w, rows...)
		for _, p := range rep.Problems {
			fmt.Fprintf(w, "problem:\t%s\n", p)
		}
	})
	if code == exitOK && rep.Status != export.StatusVerified {
		return exitRefused
	}
	return code
}

// cmdExport writes the journal export to a file and verifies it against
// the server's export key. It is written beside its final name and takes
// that name only once complete and verified, so a cut-short or damaged
// download never does.
func cmdExport(e *env, args []string) int {
	fs := e.flags("export")
	file := fs.String("file", "", "where to write the export")
	var p ledgerd.ExportParams
	fs.StringVar(&p.Format, "format", "", "ndjson (the default) or csv")
	fs.StringVar(&p.From, "from", "", "the first time of the period, RFC 3339")
	fs.StringVar(&p.To, "to", "", "the end of the period (not included), RFC 3339")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	if *file == "" || *file == "-" {
		return e.usageError("export needs -file, a path to write to")
	}
	key, code := e.trustedKey("")
	if code != exitOK {
		return code
	}
	ex, err := e.client.Export(e.ctx, p)
	if err != nil {
		return e.fail(err)
	}
	defer ex.Close()
	tmp, err := os.CreateTemp(filepath.Dir(*file), "."+filepath.Base(*file)+".part-*")
	if err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl:", err)
		return exitTransport
	}
	defer os.Remove(tmp.Name()) // fails once renamed
	defer tmp.Close()
	n, err := io.Copy(tmp, ex)
	if err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl: downloading the export:", err)
		return exitTransport
	}
	if err := tmp.Sync(); err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl:", err)
		return exitTransport
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl:", err)
		return exitTransport
	}
	if !e.json() {
		fmt.Fprintf(e.stdout, "downloaded %d bytes, journal head %d\n\n", n, ex.HeadSeq)
	}
	if code := e.verifyExport(tmp, key); code != exitOK {
		fmt.Fprintf(e.stderr, "ledgerctl: the export did not verify; %s was not written\n", *file)
		return code
	}
	if err := os.Rename(tmp.Name(), *file); err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl:", err)
		return exitTransport
	}
	if !e.json() {
		fmt.Fprintf(e.stdout, "\nwrote %s\n", *file)
	}
	return exitOK
}
