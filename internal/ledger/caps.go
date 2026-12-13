package ledger

import (
	"math"

	"github.com/laiwf94/ledgerd/internal/metrics"
)

// Caps bound what the ledger holds in memory (see Options.MaxAccounts).
// Accounts and open pending transfers are checked by the writer as a command
// runs, against the committed state plus what earlier commands of the same
// group commit added; idempotency keys are checked by Do before a keyed
// request is queued.
//
// A refusal is CodeResourceExhausted. The writer treats it like a request
// whose caller gave up before it ran: it is not written to the log and not
// kept for its idempotency key. That keeps recovery independent of the caps
// (the log only ever holds commands that fitted when they ran, and replay
// does not check caps), and it means a retry after an operator raises a cap,
// or after room frees up, runs the command fresh instead of getting the old
// refusal back.

// maxAccounts is the most accounts a ledger holds whatever its cap: journal
// lines number accounts in 32 bits (see journal.go).
const maxAccounts = math.MaxUint32

// caps are the limits a live txn checks. The zero value, which replay uses,
// checks nothing.
type caps struct {
	accounts, open int
	refused        *refusals
}

// roomForAccount refuses a new account when the ledger already holds the
// most it may.
func (t *txn) roomForAccount() *Error {
	if len(t.st.accounts)+t.newAccounts >= maxAccounts {
		return errf(CodeResourceExhausted, "the ledger holds the most accounts it can number, %d", maxAccounts)
	}
	if max := t.caps.accounts; max > 0 && len(t.st.accounts)+t.newAccounts >= max {
		t.caps.refused.accounts.Inc()
		return errf(CodeResourceExhausted, "the ledger holds its maximum of %d accounts", max)
	}
	return nil
}

// roomForPending refuses a new pending transfer when the most that may be
// open at once already are.
func (t *txn) roomForPending() *Error {
	if max := t.caps.open; max > 0 && t.st.open+t.open >= max {
		t.caps.refused.open.Inc()
		return errf(CodeResourceExhausted,
			"the ledger holds its maximum of %d open pending transfers; post, void or let some expire first", max)
	}
	return nil
}

// refusals counts refusals at each cap. The counters are nil until the
// ledger registers its metrics, which happens before the writer starts.
type refusals struct {
	accounts, open, keys *metrics.Counter
}
