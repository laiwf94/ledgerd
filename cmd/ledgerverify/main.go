// Command ledgerverify checks a file exported from ledgerd offline: a
// report export (GET /v1/reports/.../export, package reports) or a journal
// export (GET /v1/export, package export). It needs no server and no data
// directory, only the file and the server's public export key, so whoever
// receives a file (an auditor, a downstream system) can check it with a
// small binary of its own.
//
//	ledgerverify [-key base64 | -key-file path] [-json] file
//
// Exit status: 0 verified, 1 damaged (cut short, altered, not an export, a
// bad signature, or figures that don't add up), 2 intact but unsigned (no
// key given), 3 could not run.
package main

import (
	"bufio"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/laiwf94/ledgerd/internal/export"
	"github.com/laiwf94/ledgerd/internal/ledger/reports"
)

// Exit codes.
const (
	exitVerified = 0
	exitDamaged  = 1
	exitIntact   = 2
	exitError    = 3
)

const usage = `usage: ledgerverify [-key base64 | -key-file path] [-json] file

Checks a report export or a journal export from ledgerd against its signed
manifest. For a report export: every byte before the manifest against its
SHA-256 digest, that the header's periods are the calendar periods it names
and each period's header is the next of them, and that the figures add up
(closing is opening plus period, roll-ups are their subtrees, totals are
their lines). For a journal export: the running hashes, counts, order and
period, as ledgerd verify-export does. Either way, the Ed25519 signature is
checked against the trusted public key from GET /v1/export/key or the
server's startup log. file may be - for standard input.

Exit status: 0 verified, 1 damaged (cut short, altered, not an export, a bad
signature or figures that don't add up), 2 intact but unsigned (no key
given), 3 could not run.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("ledgerverify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, usage) }
	keyArg := fs.String("key", "", "trusted public key, base64")
	keyFile := fs.String("key-file", "", "file holding the trusted public key")
	asJSON := fs.Bool("json", false, "print the result as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitVerified
		}
		return exitError
	}
	if fs.NArg() != 1 || *keyArg != "" && *keyFile != "" {
		fs.Usage()
		return exitError
	}
	fail := func(err error) int {
		fmt.Fprintln(stderr, "ledgerverify:", err)
		return exitError
	}
	if *keyFile != "" {
		b, err := os.ReadFile(*keyFile)
		if err != nil {
			return fail(err)
		}
		*keyArg = string(b)
	}
	var trusted ed25519.PublicKey
	if *keyArg != "" {
		k, err := export.ParsePublicKey(strings.TrimSpace(*keyArg))
		if err != nil {
			return fail(err)
		}
		trusted = k
	}
	in := stdin
	if name := fs.Arg(0); name != "-" {
		f, err := os.Open(name)
		if err != nil {
			return fail(err)
		}
		defer f.Close()
		in = f
	}
	br := bufio.NewReaderSize(in, 1<<16)
	head, err := br.Peek(32)
	if err != nil && err != io.EOF {
		return fail(err)
	}
	var status export.Status
	var result any
	if reports.Sniff(head) {
		rep, err := reports.Verify(br, trusted)
		if err != nil {
			return fail(err)
		}
		status, result = rep.Status, rep
		if !*asJSON {
			printReport(stdout, rep)
		}
	} else {
		rep, err := export.Verify(br, trusted)
		if err != nil {
			return fail(err)
		}
		status, result = rep.Status, rep
		if !*asJSON {
			printJournal(stdout, rep)
		}
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(result); err != nil {
			return fail(err)
		}
	}
	switch status {
	case export.StatusVerified:
		return exitVerified
	case export.StatusIntact:
		return exitIntact
	}
	return exitDamaged
}

func printReport(w io.Writer, r *reports.Report) {
	fmt.Fprintf(w, "ledgerverify: report export %s\n", r.Status)
	if h := r.Header; h != nil {
		scope := "the whole ledger"
		if h.Branch != "" {
			scope = "branch " + h.Branch
		}
		if h.Currency != "" {
			scope += " in " + h.Currency
		}
		fmt.Fprintf(w, "header: %s, %s to %s by %s, %d periods, %s, at entry %d\n", h.Kind, h.From, h.To, h.Every, len(h.Periods), scope, h.AsOfSeq)
	}
	if m := r.Manifest; m != nil {
		fmt.Fprintf(w, "manifest: %s, key %s, created %s\n", m.Format, m.KeyID, m.CreatedAt.UTC().Format(time.RFC3339))
	}
	fmt.Fprintf(w, "file: %d periods in %d rows, %d bytes; signature %s\n", r.Periods, r.Rows, r.Bytes, r.Signature)
	for _, p := range r.Problems {
		fmt.Fprintln(w, "problem:", p)
	}
}

func printJournal(w io.Writer, r *export.Report) {
	fmt.Fprintf(w, "ledgerverify: journal export %s\n", r.Status)
	if m := r.Manifest; m != nil {
		period := "all time"
		if !m.From.IsZero() || !m.To.IsZero() {
			period = fmt.Sprintf("[%s, %s)", timeOrOpen(m.From), timeOrOpen(m.To))
		}
		fmt.Fprintf(w, "manifest: %s, %s, head %d, entries %d to %d, key %s, created %s\n",
			m.Format, period, m.HeadSeq, m.FirstSeq, m.LastSeq, m.KeyID, m.CreatedAt.UTC().Format(time.RFC3339))
	}
	fmt.Fprintf(w, "file: %d entries in %d rows, %d bytes; signature %s\n", r.Entries, r.Rows, r.Bytes, r.Signature)
	if r.Status == export.StatusDamaged && r.IntactEntries > 0 {
		fmt.Fprintf(w, "the first %d entries are as exported\n", r.IntactEntries)
	}
	for _, p := range r.Problems {
		fmt.Fprintln(w, "problem:", p)
	}
}

func timeOrOpen(t time.Time) string {
	if t.IsZero() {
		return "open"
	}
	return t.UTC().Format(time.RFC3339Nano)
}
