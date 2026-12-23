package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

const restoreUsage = `usage: ledgerd restore [-to-seq N | -to-time T] [-json] backup dir

Builds a new data directory dir from a backup made by POST /v1/admin/backup,
holding the ledger as it stood at a point in time, then verifies it as
ledgerd verify does. backup is one backup directory, or a directory of
backups of the same ledger (such as LEDGERD_BACKUP_DIR), from which the
backup that reaches the point with the least log to replay is used. dir must
not exist; its parent must. Start a server on dir to serve the restored
ledger.

  -to-seq N    the ledger at log record N, the seq a write's Ledger-Seq
               header and /readyz report: every change up to and including N
  -to-time T   the ledger at time T (RFC 3339, such as 2027-01-02T15:04:05Z):
               every record written at or before T, up to the first after it
  (neither)    the newest point the backups hold

A backup can be restored to any record from its snapshot's to its last.
Every file is checked against the backup's manifest first, and the restored
directory is kept only when it verifies as sound.

Exit status: 0 restored and sound, 1 the backup is damaged or the restored
directory did not verify (and was removed), 3 restore could not run: bad
usage, no backup reaches the point, dir exists or a file is unreadable.
`

// restore runs the restore subcommand and returns the process exit code.
func restore(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, restoreUsage) }
	toSeq := fs.String("to-seq", "", "restore to this log record")
	toTime := fs.String("to-time", "", "restore to this time (RFC 3339)")
	asJSON := fs.Bool("json", false, "print the result as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitSound
		}
		return exitError
	}
	if fs.NArg() != 2 {
		fs.Usage()
		return exitError
	}
	var to ledger.RestoreTarget
	if *toSeq != "" && *toTime != "" {
		fmt.Fprintln(stderr, "ledgerd restore: give -to-seq or -to-time, not both")
		return exitError
	}
	if *toSeq != "" {
		n, err := strconv.ParseUint(*toSeq, 10, 64)
		if err != nil || n == 0 {
			fmt.Fprintln(stderr, "ledgerd restore: -to-seq must be a log record, a whole number from 1")
			return exitError
		}
		to.Seq = n
	}
	if *toTime != "" {
		t, err := time.Parse(time.RFC3339Nano, *toTime)
		if err != nil {
			fmt.Fprintln(stderr, "ledgerd restore: -to-time must be an RFC 3339 time, such as 2027-01-02T15:04:05Z")
			return exitError
		}
		to.Time = t
	}
	res, err := ledger.Restore(fs.Arg(0), fs.Arg(1), to)
	if err != nil {
		fmt.Fprintln(stderr, "ledgerd restore:", err)
		if res != nil && res.Verify != nil {
			printReport(stderr, res.Verify)
		}
		if errors.Is(err, ledger.ErrBackupDamaged) || errors.Is(err, ledger.ErrRestoreUnsound) {
			return exitDamaged
		}
		return exitError
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(res); err != nil {
			fmt.Fprintln(stderr, "ledgerd restore:", err)
			return exitError
		}
		return exitSound
	}
	for _, s := range res.Skipped {
		fmt.Fprintln(stdout, "skipped:", s)
	}
	fmt.Fprintf(stdout, "ledgerd restore %s from %s (records %d to %d)\n", res.Dir, res.Backup, res.From, res.To)
	from := "the first record"
	if res.Snapshot != 0 {
		from = fmt.Sprintf("snapshot %d", res.Snapshot)
	}
	at := ""
	if !res.RecordTime.IsZero() {
		at = ", written " + res.RecordTime.Format(time.RFC3339Nano)
	}
	fmt.Fprintf(stdout, "restored: %s and %d log segments, %d bytes, to record %d%s\n", from, res.Segments, res.Bytes, res.Record, at)
	if !res.Exact {
		fmt.Fprintf(stdout, "note: the backup ends before %s; this is its last record, and anything written after it is not in the backup\n",
			to.Time.Format(time.RFC3339Nano))
	}
	printReport(stdout, res.Verify)
	return exitSound
}
