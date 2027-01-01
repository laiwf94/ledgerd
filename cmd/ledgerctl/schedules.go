package main

import (
	"fmt"
	"strings"
	"text/tabwriter"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

var scheduleCommands = map[string]func(*env, []string) int{
	"create": cmdScheduleCreate,
	"list":   cmdScheduleList,
	"get":    cmdScheduleGet,
	"cancel": cmdScheduleCancel,
}

func cmdScheduleCreate(e *env, args []string) int {
	fs := e.flags("schedules create")
	var at instant
	fs.Var(&at, "at", "when to create the transfer: an RFC 3339 time, or a date for its first instant (UTC)")
	tf := addTransferFlags(fs, "the transfer of a POST /v1/scheduled-transfers body")
	key := fs.String("key", "", "idempotency key")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	if at.t.IsZero() {
		return e.usageError("schedules create needs -at, the time to create the transfer")
	}
	req, code, ok := tf.request(e, "schedules create")
	if !ok {
		return code
	}
	sc, err := e.client.ScheduleTransfer(e.ctx, ledgerd.ScheduleRequest{ExecuteAt: at.t, Transfer: req}, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showSchedule(sc)
}

func cmdScheduleGet(e *env, args []string) int {
	fs := e.flags("schedules get")
	pos, ok := e.parse(fs, args, 1, "a scheduled transfer ID")
	if !ok {
		return e.code
	}
	sc, err := e.client.GetScheduledTransfer(e.ctx, pos[0])
	if err != nil {
		return e.fail(err)
	}
	return e.showSchedule(sc)
}

func cmdScheduleCancel(e *env, args []string) int {
	fs := e.flags("schedules cancel")
	reason := fs.String("reason", "", "why, kept with the schedule")
	key := fs.String("key", "", "idempotency key")
	pos, ok := e.parse(fs, args, 1, "a scheduled transfer ID")
	if !ok {
		return e.code
	}
	sc, err := e.client.CancelScheduledTransfer(e.ctx, pos[0], *reason, keyOpt(*key)...)
	if err != nil {
		return e.fail(err)
	}
	return e.showSchedule(sc)
}

func cmdScheduleList(e *env, args []string) int {
	fs := e.flags("schedules list")
	var p ledgerd.ListScheduledTransfersParams
	fs.StringVar(&p.State, "state", "", "only those in this state: scheduled, executed, failed or cancelled")
	fs.StringVar(&p.Account, "account", "", "only those with a posting on this account")
	fs.Uint64Var(&p.After, "after", 0, "start after this number (next_after of the previous page)")
	fs.IntVar(&p.Limit, "limit", 0, "scheduled transfers per page (the server's default when 0)")
	all := fs.Bool("all", false, "read every page")
	if _, ok := e.parse(fs, args, 0, ""); !ok {
		return e.code
	}
	page, err := e.client.ListScheduledTransfers(e.ctx, p)
	if err != nil {
		return e.fail(err)
	}
	for *all && page.HasMore {
		p.After = page.NextAfter
		next, err := e.client.ListScheduledTransfers(e.ctx, p)
		if err != nil {
			return e.fail(err)
		}
		page.ScheduledTransfers = append(page.ScheduledTransfers, next.ScheduledTransfers...)
		page.HasMore, page.NextAfter, page.Outstanding = next.HasMore, next.NextAfter, next.Outstanding
	}
	if page.ScheduledTransfers == nil {
		page.ScheduledTransfers = []ledgerd.ScheduledTransfer{}
	}
	code := e.show(page, func(w *tabwriter.Writer) {
		fmt.Fprintln(w, "NUMBER\tID\tSTATE\tEXECUTE AT\tCURRENCY\tPOSTINGS\tREFERENCE")
		for _, sc := range page.ScheduledTransfers {
			fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%s\t%s\n", sc.Number, sc.ID, sc.State, timeStr(sc.ExecuteAt), sc.Transfer.Currency,
				postingsText(sc.Transfer.Postings), orDash(sc.Transfer.Reference))
		}
		fmt.Fprintf(w, "\noutstanding: %d\n", page.Outstanding)
	})
	if page.HasMore {
		e.more("after", u(page.NextAfter))
	}
	return code
}

// postingsText shows a transfer's postings on one line.
func postingsText(ps []ledgerd.PostingRequest) string {
	parts := make([]string, len(ps))
	for i, p := range ps {
		parts[i] = fmt.Sprintf("%s:%s:%d", p.Account, p.Direction, p.Amount)
		if p.Currency != "" {
			parts[i] += ":" + p.Currency
		}
	}
	return strings.Join(parts, " ")
}

func (e *env) showSchedule(sc *ledgerd.ScheduledTransfer) int {
	return e.show(sc, func(w *tabwriter.Writer) {
		rows := [][2]string{row("id", sc.ID), row("number", u(sc.Number)), row("state", sc.State), row("execute at", timeStr(sc.ExecuteAt)),
			row("created at", timeStr(sc.CreatedAt)), row("currency", sc.Transfer.Currency), row("postings", postingsText(sc.Transfer.Postings))}
		if sc.Transfer.Pending {
			rows = append(rows, row("pending", fmt.Sprintf("held %ds", sc.Transfer.TimeoutSeconds)))
		}
		if sc.Transfer.Reference != "" {
			rows = append(rows, row("reference", sc.Transfer.Reference))
		}
		if sc.RanAt != nil {
			rows = append(rows, row("ran at", timePtr(sc.RanAt)))
		}
		if sc.Seq != 0 {
			rows = append(rows, row("seq", u(sc.Seq)))
		}
		if sc.Error != nil {
			rows = append(rows, row("error", sc.Error.Code+": "+sc.Error.Message))
		}
		if sc.CancelledAt != nil {
			rows = append(rows, row("cancelled at", timePtr(sc.CancelledAt)), row("reason", orDash(sc.CancelReason)))
		}
		kvTable(w, rows...)
	})
}
