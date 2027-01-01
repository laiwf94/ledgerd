// Command ledgerctl is the command line of a ledgerd server: accounts,
// transfers, statements, reconciliation, backups, promotion and
// verification, each printed as a table or as the API's JSON.
//
// Usage:
//
//	ledgerctl [global flags] command [subcommand] [flags] [args]
//
// The global flags may come before the command or among its own flags:
//
//	-server URL     the server's base URL (LEDGERD_URL, default http://localhost:8080)
//	-token key      the API key or admin token (LEDGERD_TOKEN)
//	-o table|json   output format (default table)
//	-timeout d      how long a command may take, retries included (default 30s)
//
// Every call goes through the Go client (client/go): writes that take an
// Idempotency-Key get one, sent again on every retry, so a command that
// times out can be retried by the client without moving money twice. Give
// -key to choose the key yourself and run a command again safely after the
// process itself was lost.
//
// Amounts are integers in the minor unit of their currency, as in the API.
//
// Exit status: 0 done; 1 the server refused the request, or a check
// (verify, a refused batch) found a problem; 2 bad usage; 3 the server
// could not be reached or answered something that is not the API.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

// Exit codes.
const (
	exitOK        = 0
	exitRefused   = 1 // the server refused, or a check failed
	exitUsage     = 2
	exitTransport = 3 // no answer from the API
)

// userAgent is the User-Agent ledgerctl sends.
const userAgent = "ledgerctl/1"

const usage = `usage: ledgerctl [global flags] command [subcommand] [flags] [args]

Commands:
  status                              the server's role, journal head and epoch
  accounts create ID -currency C (-normal debit|credit | -type T | -parent P) [-code C]
                   [-non-negative] [-non-positive] [-meta k=v]...
  accounts list [-currency C] [-prefix P] [-type T] [-parent P] [-code C] [-meta k=v]... [-limit N] [-cursor C] [-all]
  accounts get ID [-as-of-seq N | -recorded-at T] [-effective-at T]
  accounts statement ID [-after-seq N] [-limit N] [-all]
  accounts freeze|unfreeze|close ID [-reason R]
  accounts limits ID
  accounts set-limit ID -kind overdraft|credit (-amount N | -unlimited) [-reason R]
  transfers create (-from A -to B -amount N | -posting account:debit|credit:amount ... | -file F)
                   [-currency C] [-pending] [-hold-timeout d] [-reference R] [-meta k=v]...
                   [-effective-at T] [-value-date D] [-next-open-period]
  transfers batch -file F             a JSON array of transfers, all or none
  transfers list [-account A] [-state S] [-currency C] [-reference R] [-desc] [-limit N] [-cursor C] [-all]
  transfers get ID
  transfers post ID [-amount N | -part account=amount ...]
  transfers void ID
  transfers increase ID (-amount N | -part account=amount ...)
  transfers extend ID -seconds N
  transfers reverse ID [-amount N | -part account=amount ...] [-reference R]
                   [-effective-at T] [-value-date D] [-next-open-period]
  schedules create -at T (-from A -to B -amount N | -posting ... | -file F) [transfers create flags]
                                      create the transfer at T, once; the schedule's ID is the transfer's
  schedules list [-state S] [-account A] [-after N] [-limit N] [-all]
  schedules get ID
  schedules cancel ID [-reason R]
  recon run ACCOUNT -file F [-camt] [-save] [-id ID] [-window-days N] [-from D] [-to D]
                    [-tolerance X | -tolerance-pct P] [-statement-account A]
  recon list [-account A] [-after N] [-limit N] [-all]
  recon get ID
  recon confirm|reopen ID (-match N ... | -all) [-note T]
  recon aging [-account A] [-as-of D]
  periods list                        the closed periods and the first open day
  periods close -through D [-reason R]
                                      close every value date through D, a day that has ended
  reports trial-balance [-from D] [-to D] [-branch A] [-currency C] [-as-of-seq N] [-include-zero]
  reports income-statement [-from D] [-to D] [-branch A] [-currency C] [-as-of-seq N] [-include-zero]
  reports balance-sheet [-to D] [-branch A] [-currency C] [-as-of-seq N] [-include-zero]
                                      reports folded from the journal by value date
  backup [-name N]                    copy the newest snapshot and the log after it to the backup target
  replication segments                the leader's log segments
  replication fence -epoch N          fence a leader after a follower was promoted at epoch N
  replication promote                 promote the follower at -server to leader
  verify                              recompute every balance on the server and check every invariant
  verify -export F [-key K]           check an export file against the server's export key (or K)
  export -file F [-format ndjson|csv] [-from T] [-to T]
                                      export the journal to F and verify it against the server's key
  keys reload                         reload the server's API key file

Global flags (before the command or among its flags):
  -server URL    the server's base URL (LEDGERD_URL, default http://localhost:8080)
  -token key     the API key or admin token (LEDGERD_TOKEN)
  -o table|json  output format (default table)
  -timeout d     how long a command may take, retries included (default 30s)

Writes take -key K to send K as the Idempotency-Key instead of a new one.
Amounts are integers in the minor unit of the currency.

Exit status: 0 done, 1 refused by the server or a check failed, 2 bad
usage, 3 no answer from the API.
`

// env runs one command.
type env struct {
	ctx    context.Context
	getenv func(string) string
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer

	// global flags
	server  string
	token   string
	output  string
	timeout time.Duration

	client *ledgerd.Client
	code   int // the exit code when parse fails
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run runs ledgerctl with args and returns the exit code.
func run(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer) int {
	e := &env{ctx: ctx, getenv: getenv, stdin: stdin, stdout: stdout, stderr: stderr,
		server: getenv("LEDGERD_URL"), token: getenv("LEDGERD_TOKEN"), output: "table", timeout: ledgerd.DefaultTimeout}
	if e.server == "" {
		e.server = "http://localhost:8080"
	}
	fs := e.flags("ledgerctl")
	fs.Usage = func() { fmt.Fprint(stderr, usage) }
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	rest := fs.Args()
	if len(rest) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	cmd, ok := commands[rest[0]]
	if !ok {
		if rest[0] == "help" {
			fmt.Fprint(stdout, usage)
			return exitOK
		}
		return e.usageError("unknown command %q", rest[0])
	}
	return cmd(e, rest[1:])
}

// commands maps a command to what runs it.
var commands map[string]func(*env, []string) int

func init() {
	commands = map[string]func(*env, []string) int{
		"status":      cmdStatus,
		"accounts":    sub("accounts", accountCommands),
		"transfers":   sub("transfers", transferCommands),
		"recon":       sub("recon", reconCommands),
		"periods":     sub("periods", periodCommands),
		"schedules":   sub("schedules", scheduleCommands),
		"reports":     sub("reports", reportCommands),
		"backup":      cmdBackup,
		"replication": sub("replication", replicationCommands),
		"verify":      cmdVerify,
		"export":      cmdExport,
		"keys":        sub("keys", map[string]func(*env, []string) int{"reload": cmdKeysReload}),
	}
}

// sub dispatches to the subcommands of a command.
func sub(name string, cmds map[string]func(*env, []string) int) func(*env, []string) int {
	return func(e *env, args []string) int {
		if len(args) == 0 {
			return e.usageError("%s needs a subcommand: %s", name, strings.Join(sortedKeys(cmds), ", "))
		}
		f, ok := cmds[args[0]]
		if !ok {
			return e.usageError("unknown subcommand %s %q; want one of %s", name, args[0], strings.Join(sortedKeys(cmds), ", "))
		}
		return f(e, args[1:])
	}
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// flags returns a flag set with the global flags on it.
func (e *env) flags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	fs.StringVar(&e.server, "server", e.server, "the server's base URL")
	fs.StringVar(&e.token, "token", e.token, "API key or admin token")
	fs.StringVar(&e.output, "o", e.output, "output format: table or json")
	fs.DurationVar(&e.timeout, "timeout", e.timeout, "how long the command may take, retries included")
	return fs
}

// parse parses a subcommand's flags, which may come before, after or
// among its positional arguments, and checks there are want of those
// (any number when want < 0).
func (e *env) parse(fs *flag.FlagSet, args []string, want int, what string) ([]string, bool) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			e.code = exitUsage
			if errors.Is(err, flag.ErrHelp) {
				e.code = exitOK
			}
			return nil, false
		}
		rest := fs.Args()
		if len(rest) == 0 {
			break
		}
		if len(args) > len(rest) && args[len(args)-len(rest)-1] == "--" {
			pos = append(pos, rest...)
			break
		}
		pos = append(pos, rest[0])
		args = rest[1:]
	}
	if want >= 0 && len(pos) != want {
		if want == 0 {
			e.code = e.usageError("%s takes no arguments, got %q", fs.Name(), pos)
		} else {
			e.code = e.usageError("%s needs %s", fs.Name(), what)
		}
		return nil, false
	}
	if e.output != "table" && e.output != "json" {
		e.code = e.usageError("-o %q: want table or json", e.output)
		return nil, false
	}
	c, err := ledgerd.New(e.server, ledgerd.WithToken(e.token), ledgerd.WithTimeout(e.timeout), ledgerd.WithUserAgent(userAgent))
	if err != nil {
		e.code = e.usageError("-server: %v", err)
		return nil, false
	}
	e.client = c
	return pos, true
}

func (e *env) usageError(format string, args ...any) int {
	fmt.Fprintf(e.stderr, "ledgerctl: "+format+"\n", args...)
	fmt.Fprintln(e.stderr, "run ledgerctl -h for usage")
	return exitUsage
}

// fail reports err and returns its exit code. An answer from the server
// is printed as its error body in JSON output.
func (e *env) fail(err error) int {
	var ae *ledgerd.Error
	if errors.As(err, &ae) {
		if e.json() {
			enc := json.NewEncoder(e.stderr)
			enc.SetIndent("", "  ")
			_ = enc.Encode(struct {
				Status int            `json:"status"`
				Error  *ledgerd.Error `json:"error"`
			}{ae.Status, ae})
		} else {
			fmt.Fprintln(e.stderr, "ledgerctl:", strings.TrimPrefix(ae.Error(), "ledgerd: "))
		}
		if ae.Code == "" {
			return exitTransport
		}
		return exitRefused
	}
	fmt.Fprintln(e.stderr, "ledgerctl:", strings.TrimPrefix(err.Error(), "ledgerd: "))
	return exitTransport
}

func (e *env) json() bool { return e.output == "json" }

// show prints v as JSON, or as the table table writes.
func (e *env) show(v any, table func(w *tabwriter.Writer)) int {
	if e.json() {
		enc := json.NewEncoder(e.stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(v); err != nil {
			fmt.Fprintln(e.stderr, "ledgerctl:", err)
			return exitTransport
		}
		return exitOK
	}
	w := tabwriter.NewWriter(e.stdout, 0, 0, 2, ' ', 0)
	table(w)
	if err := w.Flush(); err != nil {
		fmt.Fprintln(e.stderr, "ledgerctl:", err)
		return exitTransport
	}
	return exitOK
}

// more tells a table reader how to get the next page; JSON carries it in
// the page itself.
func (e *env) more(flagName, next string) {
	if !e.json() && next != "" {
		fmt.Fprintf(e.stderr, "more: run again with -%s %s, or -all\n", flagName, next)
	}
}

// keyOpt returns the call options for a write with an optional -key.
func keyOpt(key string) []ledgerd.CallOption {
	if key == "" {
		return nil
	}
	return []ledgerd.CallOption{ledgerd.WithIdempotencyKey(key)}
}

// kv is a repeatable k=v flag.
type kv map[string]string

func (m kv) String() string {
	parts := make([]string, 0, len(m))
	for _, k := range sortedKeys(m) {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, ",")
}

func (m kv) Set(s string) error {
	k, v, ok := strings.Cut(s, "=")
	if !ok || k == "" {
		return fmt.Errorf("want key=value, got %q", s)
	}
	m[k] = v
	return nil
}

// list is a repeatable string flag.
type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(s string) error { *l = append(*l, s); return nil }

// readInput reads a file named by a flag, - for standard input.
func (e *env) readInput(name string) ([]byte, error) {
	if name == "-" {
		return io.ReadAll(e.stdin)
	}
	return os.ReadFile(name)
}

// kvTable writes rows of name and value.
func kvTable(w io.Writer, rows ...[2]string) {
	for _, r := range rows {
		fmt.Fprintf(w, "%s:\t%s\n", r[0], r[1])
	}
}

func row(name, value string) [2]string { return [2]string{name, value} }

func timeStr(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

func timePtr(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return timeStr(*t)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func meta(m map[string]string) string {
	if len(m) == 0 {
		return "-"
	}
	return kv(m).String()
}
