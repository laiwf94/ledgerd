package main

import (
	"flag"
	"fmt"
	"text/tabwriter"
	"time"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

var periodCommands = map[string]func(*env, []string) int{
	"list":  cmdPeriodList,
	"close": cmdPeriodClose,
}

func cmdPeriodList(e *env, args []string) int {
	fs := e.flags("periods list")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	ps, err := e.client.Periods(e.ctx)
	if err != nil {
		return e.fail(err)
	}
	return e.show(ps, func(w *tabwriter.Writer) {
		kvTable(w, row("open from", orDash(ps.OpenFrom)), row("as of seq", u(ps.AsOfSeq)))
		fmt.Fprintln(w)
		fmt.Fprintln(w, "THROUGH\tCLOSED AT\tSEQ\tREASON")
		for _, p := range ps.Closed {
			fmt.Fprintf(w, "%s\t%s\t%d\t%s\n", p.Through, timeStr(p.ClosedAt), p.Seq, orDash(p.Reason))
		}
	})
}

func cmdPeriodClose(e *env, args []string) int {
	fs := e.flags("periods close")
	var req ledgerd.ClosePeriodRequest
	fs.StringVar(&req.Through, "through", "", "the last day to close, YYYY-MM-DD; it must have ended (UTC)")
	fs.StringVar(&req.Reason, "reason", "", "why, kept with the close")
	key := fs.String("key", "", "idempotency key")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	if req.Through == "" {
		return e.usageError("periods close needs -through YYYY-MM-DD")
	}
	p, err := e.client.ClosePeriod(e.ctx, req, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.show(p, func(w *tabwriter.Writer) {
		kvTable(w, row("through", p.Through), row("closed at", timeStr(p.ClosedAt)), row("seq", u(p.Seq)), row("reason", orDash(p.Reason)))
	})
}

// instant is a time flag: an RFC 3339 time, or a date for its first
// instant (UTC).
type instant struct{ t time.Time }

func (v *instant) String() string {
	if v == nil || v.t.IsZero() {
		return ""
	}
	return v.t.Format(time.RFC3339Nano)
}

func (v *instant) Set(s string) error {
	if t, err := time.Parse(time.DateOnly, s); err == nil {
		v.t = t
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return fmt.Errorf("want an RFC 3339 time or a date YYYY-MM-DD")
	}
	v.t = t.UTC()
	return nil
}

// datingFlags adds -effective-at, -value-date and -next-open-period.
type datingFlags struct {
	effective instant
	valueDate *string
	next      *bool
}

func addDatingFlags(fs *flag.FlagSet, what string) *datingFlags {
	d := &datingFlags{}
	fs.Var(&d.effective, "effective-at", "when "+what+" is effective (an RFC 3339 time or a date); by default when recorded")
	d.valueDate = fs.String("value-date", "", "the day "+what+" belongs to in the books, YYYY-MM-DD; by default the effective day (UTC)")
	d.next = fs.Bool("next-open-period", false, "move "+what+" to the first open day if it is dated into a closed period")
	return d
}

// apply sets the flags given on dt, leaving the rest as they are.
func (d *datingFlags) apply(dt *ledgerd.Dating) {
	if !d.effective.t.IsZero() {
		t := d.effective.t
		dt.EffectiveAt = &t
	}
	if *d.valueDate != "" {
		dt.ValueDate = *d.valueDate
	}
	dt.NextOpenPeriod = dt.NextOpenPeriod || *d.next
}

func (d *datingFlags) set() bool { return !d.effective.t.IsZero() || *d.valueDate != "" || *d.next }

// datesRows shows an entry's dates when it has any.
func datesRows(d ledgerd.Dates) [][2]string {
	if d.ValueDate == "" {
		return nil
	}
	rows := [][2]string{row("effective", timePtr(d.EffectiveAt)), row("value date", d.ValueDate)}
	if d.AdjustedFrom != "" {
		rows = append(rows, row("adjusted from", d.AdjustedFrom))
	}
	return rows
}
