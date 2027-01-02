# ledgerd design

ledgerd is built so that money is never created or lost: every change is a
balanced journal entry, every balance is the fold of its entries, and the
service checks both at startup and whenever an operator asks. A client that
times out can retry and get the original answer, including the original
error, without the payment happening twice. A response means the change is
on disk, and a crash at any byte loses only work that was never
acknowledged. Throughput should not collapse to the disk's flush rate, so
concurrent writes share each flush. It ships as one binary, uses the
standard library only, and has safe defaults.

This version does not do replicated failover (its first parts,
[shipping the log](#shipping-the-log) to read-only
[followers](#following-the-leader), are in), ledgers larger
than memory, or multi-currency entries. They are discussed under
[Past a single writer](#past-a-single-writer) and
[Accounts, entries and transfers](#accounts-entries-and-transfers).

## Accounts, entries and transfers

The model follows double-entry bookkeeping (Pacioli's *Summa*; Modern
Treasury's [Accounting for Developers](https://www.moderntreasury.com/journal/accounting-for-developers-part-i)
is a good modern account) and TigerBeetle's
[account and transfer model](https://docs.tigerbeetle.com/).

An account has an ID, an ISO 4217 currency (the minor-unit exponent comes from a
built-in table of active codes; codes without a minor unit such as XAU are
refused), a *normal balance* side, optional limit flags, an optional
`exchange` flag (see [multi-currency transfers](#multi-currency-transfers))
and bounded metadata.
An account keeps four running totals, all `int64` minor units:

```text
debits_posted   credits_posted   debits_pending   credits_pending
```

Clients see balances signed in the account's normal sense. For a
credit-normal account (a customer wallet, a liability on our books):

```text
posted    = credits_posted - debits_posted
pending   = credits_pending - debits_pending
available = credits_posted - debits_posted - debits_pending
```

Debit-normal accounts (cash at bank, an asset) swap the sides. *Available*
counts reservations that would lower the balance but not those that would
raise it: money is spendable once it arrives, not when it is promised.

Of the limit flags, `non_negative` refuses any entry that would take
`available` below zero (TigerBeetle's `debits_must_not_exceed_credits` on a
credit-normal account). `non_positive` refuses any entry that would take
`posted + incoming pending` above zero. They are the limits an account
opens with; [balance limits](#balance-limits) can raise, lower or remove
them later as amounts. A change that moves the balance *towards* the limit
is always allowed, so posting, voiding or expiring a reservation can never
be blocked by a limit.

A transfer is the business object a client
creates; journal entries are the immutable records of what happened to it.

| Operation | Entry kind | Effect per posting |
|---|---|---|
| single-phase transfer | `posted` | posted += amount |
| pending transfer | `pending` | pending += amount |
| post (capture) | `post_pending` | pending -= reserved, posted += captured |
| increase a hold | `increase_pending` | pending += increase |
| extend a hold | `extend_pending` | none; the entry has no lines |
| void | `void_pending` | pending -= reserved |
| timeout | `expire_pending` | pending -= reserved |
| reversal | `reversal` | posted += amount on the opposite side |

A transfer has 2 to 64 postings, each a debit or credit to a distinct
account. The postings are in the transfer's currency, or in two currencies
for a conversion, and debits must equal credits in each currency or the
transfer is refused. A conversion is one entry, so a crash cannot leave one
side done; it carries its rate, source and quote time, and its details are
in [multi-currency transfers](#multi-currency-transfers).

Money is `int64` minor units, never floating point. Every addition is
overflow-checked; in addition, posted plus pending on each side of an account
must fit in an `int64`, which guarantees the subtractions above cannot
overflow. A transfer that would break this is refused with `overflow`. Sums
across accounts (for the invariant checker) use a 128-bit accumulator.

Two-phase transfers follow TigerBeetle's
[two-phase transfers](https://docs.tigerbeetle.com/coding/two-phase-transfers/):
a pending transfer reserves its amounts against the limits; posting it can
capture less than the reservation (per posting, as long as the capture still
balances), and the rest is released; voiding releases everything. A pending
transfer has a timeout (default 24 h, at most 30 days). Posting is one-shot:
after a partial capture the remainder is gone, as with card authorizations.
While a hold is open it can grow and its timeout can move later; see
[changing a hold](#changing-a-hold).

History is immutable: there is no update or delete. A correction is a
reversal: a new transfer with the original postings' sides flipped, linked
both ways (`reverses` / `reversals`). Reversals may be partial and repeated
until the posted amount is used up; each posting tracks `reversed`. A
reversal is an ordinary entry, so limits apply: refunding a merchant that has
already paid out its balance is refused, not silently overdrawn. A reversal
cannot itself be reversed; post a new transfer instead.

### Freezing and closing accounts

An account is `open`, `frozen` or `closed`. Three logged commands move it:

| Command | From | To | Refused with |
|---|---|---|---|
| `freeze_account` | open | frozen | `invalid_state` if already frozen, `account_closed` if closed |
| `unfreeze_account` | frozen | open | `invalid_state` if open, `account_closed` if closed |
| `close_account` | open or frozen | closed | `failed_precondition` unless the posted balance is zero and both pending totals are zero; `account_closed` if closed |

Each takes an optional `reason` (up to 500 characters of printable text),
which the account reports with the time of the change as `status_reason`
and `status_changed_at`.

While an account is **frozen**, every entry that would move money through it
is refused with `account_frozen`: new single-phase or pending transfers in
either direction, posting a pending transfer that has a posting on it (in
full or in part), and reversals that touch it. Releasing a reservation is
not: a void or an expiry only gives back what was reserved, and blocking it
would also lock the money of the other side of the hold. So a hold on a
frozen account stays reserved until it is voided, expires, or the account is
unfrozen and the hold posted. Freezing does not change the account's
`version`, which counts journal entries; a client that needs to know the
status reads it.

**Closing** needs the account to hold nothing: posted debits equal posted
credits and no reservation is open on either side, so no void or expiry can
ever reach it later. A closed account can still be read, listed and have its
statement fetched, but every command that touches it is refused with
`account_closed`, and closing is final.

A status change is not a journal entry. The account keeps every change it
went through, oldest first, each with the journal head when it happened:
entries up to that head came before it, entries after it came under the new
status. A point-in-time read (`as_of_seq=N`) therefore reports the status as
of entry N, and the invariant checker proves that no entry touched an
account while it was frozen (other than a release) or closed. The rules are
checked in `post`, the one place every entry passes through, so batching,
replay and every command kind share them; a status change and the transfers
queued behind it in the same batch apply in order.

### Balance limits

An account has two limits, each an amount in minor units or none, both
measured on the account's normal side:

| Limit | Bounds | Opens at |
|---|---|---|
| overdraft `O` | `available` may not go below `-O` (outgoing reservations count) | 0 with `non_negative`, else none |
| credit `C` | `posted + incoming pending` may not go above `C` | 0 with `non_positive`, else none |

An overdraft limit is a wallet or current account that may go into the red
by up to `O`; a credit limit caps what a debit-normal receivable (a card or
loan balance) may reach, or what a wallet may hold. An account may have
both, bounding its balance on both sides.

The `set_limit` command (`POST /v1/accounts/{id}/limits` with
`{"kind":"overdraft"|"credit","amount":N}`, or `"unlimited":true` to remove
the limit, and an optional `reason`) changes one of them. One of `amount`
and `unlimited` must be given, so a missing field never removes a limit by
accident. Like a status change it is logged, writes no journal entry and
does not change `version`; it is refused with `account_closed` on a closed
account and allowed on a frozen one. The account keeps every change with
the journal head it happened at; a change made at head N has **effective
sequence** N+1: it governs entry N+1 onwards, and a point-in-time read as of
entry N or later reports it. Accounts report their limits as
`limits: {"overdraft", "credit", "effective_seq"}` (null where none is set;
`effective_seq` is that of the newest change, absent while the account has
its opening limits), and `GET /v1/accounts/{id}/limits` returns the limits
with every change: kind, amount (null when removed), effective sequence,
time and reason.

The rule an entry must pass is the same at every moment: it may not take
the balance past the limit in force, nor further past it than it already
was. Lowering a limit below what an account already uses is therefore
allowed, as when a credit line is cut: the account is over its limit and
can only move back towards it (money in, a hold posted for less or voided)
until it is within it again. The check runs in `post`, inside the writer, on
the balance as it stands after every earlier command in the batch, so a
limit change and the transfers queued around it apply in order and two
spends can never both pass against the same headroom. The invariant
checker applies the same rule to every account's history: each entry,
against the balance before it and the limits in force at its sequence.

### The chart of accounts

An account may name a `type`, a `code` and a `parent` when it is opened
(`internal/ledger/chart.go`); all three are optional and never change.
The type is one of `asset`, `liability`, `equity`, `revenue` and
`expense`. It implies the normal balance, debit for assets and expenses
and credit for the rest, so `normal_balance` may be left out; a contra
account, such as accumulated depreciation under assets, gives its own. A
code is 1 to 32 letters, digits and `_ . : -`, and no two accounts share
one (`already_exists`). A parent must exist (`not_found`), not be closed
(`account_closed`) and hold the same currency (`currency_mismatch`); the
child takes the parent's type, and naming another is `invalid_argument`.
Because a parent exists before its child and never changes, the accounts
form a forest without cycles. A tree is at most 8 levels deep
(`MaxAccountDepth`), which bounds the work per posting; the depth is found
by walking up when an account is opened rather than stored.

Every account in a tree, one with a parent or a child, keeps a **roll-up**:
the four totals of the account and all its descendants. It is maintained
in `post`, on the writer, where the account's own totals change: a line
that moves an account in a tree moves the roll-up of the account and of
each ancestor by the same posted and pending amounts, so posted, pending,
voided, expired and reversed entries all roll up, and money moving within
a subtree leaves the subtree's roll-up as it was. The changes are staged
next to the account checks and written only when the entry is accepted
(several lines of one entry that reach the same ancestor stage it once),
so a refused entry or a refused batch leaves no trace. A roll-up obeys the
rule every balance does, each side's posted plus pending within an
`int64`; an entry that would carry an ancestor past it is refused with
`overflow`. An account outside any tree pays one field test per line.
When an account gets its first child it starts its roll-up from its own
totals. Reads are O(1): an account with children reports `children` and a
`rollup` balance next to its own, and as of an earlier entry the roll-up is
the sum of the subtree's balances then, read from each account's history.

| Transfer from a leaf at depth | 0 (no tree) | 1 | 4 | 7 |
|---|---|---|---|---|
| ns per transfer, in memory, one at a time | 18,123 | 18,392 | 18,532 | 18,447 |
| allocations | 7 | 7 | 7 | 7 |

(`BenchmarkRollupPost`, 200,000 transfers, median of three on the 4-vCPU
2.1 GHz Xeon VM.) The staging reuses a slice kept on the writer's txn, so
roll-ups allocate nothing. Each account is 80 bytes larger in memory
(the three strings and a roll-up), 392 bytes instead of 312.

Snapshots (format 15) store each account's type, code and parent and, for
an account in a tree, its roll-up. Loading one rebuilds the code and child
indexes and checks the chart: every parent exists, in the same currency
and type, codes are unique, no account is more than 8 levels deep or on a
cycle, and every stored roll-up equals the totals of its subtree folded
from the journal; anything else makes the snapshot invalid. The invariant
checker recomputes every roll-up from the frozen view, children's
roll-ups plus the account's own totals, and counts each account's
children. API keys scoped to some accounts must have both the new account
and its parent in scope.

### Accounting periods and value dates

Every journal entry has two dates besides the time it was recorded
(`internal/ledger/period.go`): `effective_at`, the moment it counts from
in the effective view of a balance, and `value_date`, the UTC day it
belongs to in the books, which decides its accounting period. By default
an entry is effective when it is recorded and its value date is that
time's day. A single-phase transfer, alone or in a batch, and a reversal
may give either: `effective_at` to book late what happened earlier (or to
forward-date it), `value_date` for the day the books should carry it,
which defaults to `effective_at`'s day. A hold may not, since a
reservation is not booked; posting it is an entry of its own, effective
when it is recorded. Dates equal to the defaults are not kept.

Only entries with other dates carry them, as a `Dates` behind one pointer
in the compact journal's rarely set `jmore`, and the transfer an entry
creates shares the pointer, which makes it a transfer kept whole rather
than rebuilt from its entry (see [compact transfers](#compact-transfers)).
An undated entry costs nothing more, in memory or on the write path:
`DateSpec.EffectiveAt` is a pointer, because `omitzero` on a `time.Time`
boxes it to ask whether it is zero, an allocation on every command the
writer encodes. The feed, the export, webhooks and the API show
`effective_at`, `value_date` and `adjusted_from` only on entries and
transfers that have them.

**Closing a period.** `close_period` (`POST /v1/periods/close
{"through":"2027-01-31","reason":"..."}`, admin, unscoped keys only)
closes every value date through a day that has ended in UTC; today and
later days are `invalid_argument`, and periods close only forward
(`invalid_state` for a day already closed). The close is a logged command
like any other, recorded with the journal head and time it was made, so
replay, followers and point-in-time restore see it at exactly the same
place. From then on an entry is refused with `period_closed` (409) if its
value date is on or before the last closed day or its effective time is
before the first open day; with `"next_open_period": true` it is moved
instead, its value date to the first open day if it was closed and its
effective time to that day's first instant if it was earlier, with the
value date it asked for kept in `adjusted_from`. An entry nobody dated (a
post, a void, an expiry, an extension) is moved the same way without being
asked, which happens only when the clock runs back behind a close: the
day had to end before it could close. So no entry recorded after a close
is dated into it, by value date or effective time, and a report of a
closed period, which reads the journal by value date, never changes.
`GET /v1/periods` lists the closes and the first open day.

**Bi-temporal balances.** `GET /v1/accounts/{id}` reads a balance along
two axes. The recorded axis is what the ledger held: `as_of_seq`, as
before, or `recorded_at`, a time, which selects the entries recorded by
then. The effective axis, `effective_at`, counts of those only the
entries effective by that time. The default is now on both, so
`?effective_at=2027-01-15` is the balance on the 15th as known today, and
adding `recorded_at=2027-01-31T23:59:59Z` gives it as it was known at
month end, before any late entry booked in February. The answer says
`as_of_seq` and `effective_at`; status and limits are as recorded.

Both axes come from the account's history, which is in recorded order,
plus a small index, the timeline. Entry times almost always rise with the
sequence; an entry recorded at a time before an earlier entry's (the
clock stepped back) is *late*, and the latest time recorded so far before
each entry, which only rises, places every entry on the recorded axis, so
`recorded_at` is a binary search over the journal. An entry whose
effective time is not that recorded time, a dated entry or a late one,
is an *exception*, listed under each account it touches. The balance as
effective at `t` is then the history's balance at the last entry recorded
by `t` (a binary search, as for `as_of_seq`), minus the exceptions in that
prefix effective after `t`, plus the exceptions after it effective by `t`.
The cost is O(log n) plus the account's exceptions, and the index holds
nothing for an account that has none, which is almost every account. A
roll-up in the effective view is the sum of the subtree's effective
balances. A test checks both axes against a brute-force fold of the
journal over random histories with dated entries, holds and a clock that
runs back, live and after a restart.

Snapshots (format 16) store the closes, and the dates of each entry and
transfer that has them; loading one rebuilds the timeline, checks that
each transfer has its creating entry's dates and that only a creating
entry or one moved into the open period is dated, and checks the closes:
each closes a later day after the one before, after the day ended, at a
journal head no later than the snapshot's, and no entry after it is dated
into it. The invariant checker makes the same check of the closes over
its frozen view, and checks each transfer's dates against its entry.

### Trial balance and financial statements

Three reports read the books straight from the journal
(`internal/ledger/reports.go`): `GET /v1/reports/trial-balance`,
`balance-sheet` and `income-statement`. Each is a fold of the journal by
value date. An entry belongs to the day its value date names; a report
over `from` to `to` (inclusive, by default the ledger's beginning and the
ledger clock's day) counts the posted amounts of every entry dated in
those days, and everything dated before `from` as the opening balance.
Pending amounts are not in the books until they post, so a hold counts on
the day its post is dated and a voided or expired one never does. An
entry dated after `to`, such as a forward-dated payment, is left out.

- **Trial balance.** Every account's posted debits, credits and balance
  before the period (`opening`), in it (`period`) and through its end
  (`closing`), its closing balance in the `debit_balance` or the
  `credit_balance` column, and, for an account with children, the
  `rollup` of its subtree. `totals` add up each currency; for the whole
  ledger each balances (opening debits equal credits, period debits equal
  credits, and the two columns are equal), because every entry balances in
  each of its currencies. A branch need not.
- **Balance sheet.** At the end of `to`, per currency: `assets`,
  `liabilities` and `equity` sections, each the accounts of that type
  with their own balance and roll-up, and a `total` on the type's normal
  side, so a contra account (accumulated depreciation under assets)
  reduces it. `earnings` is revenue less expenses through `to`, which no
  closing entry has moved into equity, and `unclassified` the debit
  balance of accounts without a type, so that assets plus unclassified
  equal liabilities plus equity plus earnings: `balanced`. `from` does not
  apply and is refused.
- **Income statement.** Per currency, the `revenue` and `expenses`
  sections dated in the period, and `net_income`.

Every report takes `branch`, an account whose subtree alone it covers,
`currency`, `as_of_seq`, the journal entry to read the ledger at (the
newest by default), and `include_zero`; without it, accounts with nothing
in the report are left out, but a parent of one that has something stays.
Accounts come in chart order, each followed by its subtree, siblings by
code and then those without a code by ID, with a `depth` below the
report's top. The order depends only on codes and IDs, which never
change, so it is the same on a follower and after a restart, when the
snapshot loads accounts by ID. Amounts in different currencies are never
added. A total that would leave an `int64` is `overflow`, and a report of
more than 100,000 accounts (`MaxReportAccounts`) is refused, to be asked
for by branch or currency.

`closed` is true when every day through `to` is in a period closed at or
before `as_of_seq`. Since no entry recorded after a close may be dated
into it (see above), such a report is final: read at any later entry it
gives the same figures, which a test holds after a late entry is moved
into the open period.

**Cost.** The report copies what it needs of the accounts (ID, code,
type, parent, currency, normal balance) under the read lock, with the
journal, which is an immutable prefix (see [the compact
journal](#the-compact-journal)); the sort into chart order and the fold
run without the lock, so a report never holds up the writer for longer
than the copy. The fold reads each entry once: its value date as a day
number (the entry's time divided by a day, or the parsed `value_date` of
a dated entry), then the posted amount of each line whose account is in
the report into that account's opening or period totals. It allocates
per account, not per entry. [Report exports](#report-exports) split
the same fold into many periods in one pass.

| Report over a year of 1,000,000 two-line entries, 205 accounts | ms | ns per entry | allocations |
|---|---|---|---|
| trial balance | 16.7 | 16.7 | 55 |
| balance sheet | 16.4 | 16.4 | 73 |
| income statement | 16.0 | 16.0 | 66 |

(`BenchmarkReports`, in memory, on the 4-vCPU 2.1 GHz Xeon VM.) Ten million
entries take about a sixth of a second. A test folds random histories,
with dated entries, holds and posts, entry by entry through the journal's
own value dates and compares every account's figures for random periods,
branches and journal positions.

### Report exports

`internal/ledger/reports` writes a report for a run of periods as one file
an accountant can load and an auditor can check: a trial balance for each
month of a year, say, or the balance sheet at the end of each quarter.
`reports.Export` takes the report, the format (CSV or JSON), the days
`from` to `to` and the period length (`month`, `quarter` or `year`), and
the query's `branch`, `currency`, `as_of_seq` and `include_zero`. Periods
follow the calendar: a quarter starts in January, April, July or October,
so only the first and the last period may be partial. At most 120 periods
(`ledger.MaxReportPeriods`, ten years by month).

**One fold for every period.** `ledger.TrialBalances`,
`BalanceSheets` and `IncomeStatements` take the periods' first days and
read the journal once. The fold keeps one row of totals per slot, account
by account: slot 0 is everything dated before the first period, slot *p*
period *p*. Each entry's value date picks its slot with a binary search
over the period starts, repeated only when the day changes, which it
mostly does not from one entry to the next. The single-period reports are
the same fold with two slots. Each period's report is then built from the
slots, opening totals as the running sum of the slots before it (a balance
sheet counts everything through its end), and handed to a callback; the
export writes it out before the next is built. So an export holds the
fold's totals (at most 2^24, 256 MiB, refused beyond that with a hint to
narrow the report) and one period's report, not the year. `as_of_seq` is
pinned to the head when not given, so every period is read at the same
entry and the header can say which. A test checks, for random histories,
queries and splits, that each period's report from the one-pass fold is
the reference model's report of that period alone.

**Layout.** Both formats open with a header saying what the file covers and
listing its periods, give each period a header with its number, days and
whether it is closed, and end in a signed manifest:

```text
{"report":{"kind":"trial-balance","from":"2026-01-01","to":"2026-12-31","every":"month",
  "as_of_seq":10000201,"include_zero":false,"periods":[{"number":1,"from":"2026-01-01","to":"2026-01-31"},...]},
"periods":[
{"period":{"number":1,"from":"2026-01-01","to":"2026-01-31","closed":true},"trial_balance":{...}},
...
],
"manifest":{...},"signature":"<base64>"}
```

The JSON is one document (the newlines fall between tokens), whose
reports are exactly what `GET /v1/reports/...` returns for each period.
CSV starts with `#ledgerd-report {header}`, then a column header, then
rows that all carry `period,period_from,period_to,closed,row`, so a
spreadsheet can pivot on them. A trial balance has a `period` row opening
each period, an `account` row per account with its opening, period and
closing debits, credits and balance, its debit or credit balance and its
roll-up, and a `total` row per currency with `balanced`. A statement has a
`period` row, then per currency its sections' `account` and `total` rows
(`assets`, `liabilities`, `equity`, or `revenue`, `expenses`) and its own
lines: `earnings`, `unclassified` and `balanced`, or `net_income`. The
file ends in `#ledgerd-report-manifest {"manifest":...,"signature":...}`,
so readers that skip `#` comments see plain CSV.

**Signature.** The manifest (version, format, report, days, `as_of_seq`,
period and row counts, the byte count and SHA-256 of everything before
the manifest line, creation time, `key_id`) is signed with the server's
export key (see [exporting a period](#exporting-a-period)) over
`ledgerd report manifest v1\0` and the manifest's bytes. The context
differs from a journal export's, so neither signature passes for the
other, which a test holds. The header and period headers are inside the
digest, so what a file says it covers is signed with its figures. Nothing
is written when the report is refused before its first period (a bad
branch, a currency, too many periods), so the caller can still answer
with an error; a failure after that leaves a file with no manifest.

**Checking a file.** `cmd/ledgerverify` is a small standalone binary for
whoever receives a file: `ledgerverify [-key K | -key-file F] [-json]
file` reads a report export or a journal export, telling them apart by the
first line, with the exit codes of `ledgerd verify-export` (0 verified, 1
damaged, 2 intact but unsigned, 3 could not run). For a report it checks
the digest and the signature, that the header's periods are the calendar
periods its days and length give, that each period header is the next of
them and each report covers those days at the header's entry, branch and
currency, that no period is closed after an open one, and that the figures
add up: closing is opening plus period, balances follow from totals,
every roll-up is its subtree's closing totals (the depths and parents
must form the tree), totals and sections are the sums of their lines,
net income is revenue less expenses, and `balanced` is what the totals
say. A CSV file is read back into the same report structures as JSON, and
the tests require every period read back, in both formats, to equal the
report of that period read on its own. Every byte flipped, every cut at a
line, anything appended, the wrong key and a journal export's signature
are damage; a figure changed and the manifest signed again by the key
still fails the arithmetic. The verifier is fuzzed in CI.

**Cost.** A 12-month export of 10 million two-line entries over 205
accounts, in memory on the 4-vCPU 2.3 GHz Xeon VM (`BenchmarkExport`,
`-export.entries=10000000`), against the roadmap's bound of 10 s:

| 12 months of 10,000,000 entries | s | ns per entry | allocated |
|---|---|---|---|
| trial balance, CSV | 0.22 | 22.3 | 2.4 MB |
| trial balance, JSON | 0.22 | 22.3 | 3.4 MB |
| balance sheet, CSV | 0.24 | 23.9 | 2.2 MB |
| balance sheet, JSON | 0.24 | 24.0 | 2.5 MB |
| income statement, CSV | 0.26 | 25.8 | 2.0 MB |
| income statement, JSON | 0.24 | 24.1 | 2.2 MB |

Twelve periods cost about what one report does: the fold dominates, and
what is written per period is per account.

### Scheduled transfers

`schedule_transfer` (`POST /v1/scheduled-transfers
{"execute_at": ..., "transfer": {...}}`, `internal/ledger/schedule.go`)
stores a transfer to be created later. The transfer is validated as
`create_transfer` validates it, its accounts (posting and precondition)
must exist, and `execute_at` must be later than the ledger clock and at
most ten years ahead; balances, limits, status, preconditions and closed
periods are checked when it runs, against the ledger as it is then. The
schedule gets the ID the transfer will have, generated and logged like a
transfer's, so a client can watch for the transfer before it exists and
no schedule can create two: the ID is taken once.

**Running.** The writer keeps the waiting schedules in a heap by time
(ties by ID), next to the reservation timeouts. At the start of every
batch, after expiring due reservations, it pops every schedule due at or
before the batch's time and creates its transfer in the batch's
transaction, earliest first, each seeing the ones before it; the batch's
commands then see all of them. With nothing to do the sweep tick
(`SweepInterval`, 1 s) does the same, so a schedule runs within a second
of its time. The transfer is created exactly as a client's would be, at
the time it runs: `created_at` is then, a hold's timeout counts from
then, and an undated transfer is effective then. A run the rules refuse
(`limit_exceeded`, `account_frozen`, `failed_precondition`,
`period_closed`, ...) moves nothing: the schedule becomes `failed` with
the error, and nothing retries it. A scheduled hold is not refused at
`LEDGERD_MAX_OPEN_TRANSFERS` (see [caps](#caps-on-what-the-ledger-holds)),
because the schedule was counted against that cap when it was made and
because a run must give the same result on replay, which checks no cap.
`cancel_schedule` (`POST /v1/scheduled-transfers/{id}/cancel`) takes back
a schedule that has not run; a cancelled one stays in the heap until it
surfaces and is skipped, as an extended hold's old timeout is.

**Exactly once.** Each run is a log record of its own, `execute`, like
`expire`: it names the schedule, the time, and the entry the transfer
made, or the error it was refused with, and it is in the same fsync as
the batch it ran in. Replay runs the same transfer at the record's time
against the same state and must reach the same outcome, or recovery
stops with the log called damaged; it never consults the clock, so
recovery is deterministic and a follower applies the leader's runs
instead of running its own. A schedule that fell due while the ledger
was down is still waiting when it comes back, and runs at the first batch
or tick after recovery; one that ran before the crash has its record, and
is executed in the recovered state. The test restarts a ledger from the
log alone and from a snapshot with schedules run, failed, cancelled, due
during the outage and due later, and checks that each runs once.

Each schedule keeps its `number` (the order schedules were made in, which
the listing pages by), `state` (`scheduled`, `executed`, `failed`,
`cancelled`), `created_at`, and once it runs `ran_at` and `seq` or
`error`, or once cancelled `cancelled_at` and `cancel_reason`. A change
replaces the version the ledger holds, so a version a reader was handed
never changes. `GET /v1/scheduled-transfers` filters by `state` and by an
account a posting names; a scoped key must filter by an account in its
scope and sees only the schedules whose every account is in it.
Snapshots (format 17) store each schedule as the JSON of its current
version and the schedule a keyed schedule command returned; loading one
rebuilds the heap from the waiting ones and checks every schedule against
the journal, as invariant 14 does (see [what the invariant checker
proves](#what-the-invariant-checker-proves)).

### How the rules combine

Every entry that touches an account passes the checks in `post` in one
order, posting by posting: the account must exist (`not_found`), its status
must allow the entry (`account_closed`, or `account_frozen` unless the entry
only releases a reservation), it must hold the entry's currency
(`currency_mismatch`), the new totals must not overflow (`overflow`), and
the balance must stay within the limits in force (`limit_exceeded`). The
first failure refuses the whole entry and nothing is written. Status and limit commands are refused only by status:
`set_limit` works on a frozen account so a credit line can be arranged
during a review, and nothing works on a closed one. An account's life
therefore reads as one sequence of logged commands, which
`examples/demo.sh` walks over HTTP (step 10 onwards) and `TestDemoScript`
runs in CI:

| Step | Command | Outcome |
|---|---|---|
| open | `POST /v1/accounts` with `non_negative` | overdraft limit 0 |
| fund | transfer in | balance 200.00 |
| freeze | `POST /v1/accounts/{id}/freeze` | a payout is refused with `account_frozen`; listings show `status: frozen` |
| list | `GET /v1/accounts?metadata[cohort]=...&limit=1`, following `next_cursor` | one account per page, each page as of one entry |
| unfreeze, raise a limit | `/unfreeze`, then `/limits` with `{"kind":"overdraft","amount":5000}` | governs entries from `effective_seq`; a 230.00 payout leaves -30.00 |
| close | `POST /v1/accounts/{id}/close` | `failed_precondition` at -30.00; accepted once settled to zero, after which every command gets `account_closed` |

## One writer, shared fsyncs

All changes go through one writer goroutine, the way TigerBeetle runs a
single-threaded state machine. A request is validated (everything that does
not depend on state), queued, and then:

1. The writer takes every request that is waiting, up to `MaxBatch` (1024).
2. It expires due reservations, then applies each command in order to a
   *transaction* layered over the committed state. Each command checks
   everything before it changes anything, so a refused command leaves no
   trace and later commands in the batch see exactly the accepted ones.
3. It writes the log records for the whole batch with one write and one
   fsync.
4. Only then does it take the state lock briefly, publish the transaction,
   and reply.

Readers take a shared lock on the committed state and never see a change
that is not yet durable. While one batch is being flushed, the next one
queues up behind it; that queueing is the whole group-commit mechanism
(DeWitt et al., *Implementation Techniques for Main Memory Database
Systems*). Batch size adapts to load with no timer: an idle server flushes a
single transfer immediately.

On an Apple M4 Max, where Go's `fsync` is `F_FULLFSYNC` (about 4 ms), one
fsync per transfer caps out near 250 transfers/s regardless of concurrency.
With group commit the same disk does 2,000 transfers/s at 16 clients and
40,000 at 256 (`BenchmarkGroupCommit`); the number of transfers per fsync
tracks the number of waiting clients.

The cost of a single writer is that write throughput is bounded by one core. The state
machine costs about 3 µs per transfer in memory, far below the disk's cost, so
the disk remains the bottleneck. Partitioning is the answer beyond that (see
[Past a single writer](#past-a-single-writer)).

### Where a write spends its time

A slow write has four possible causes, and the writer tells them apart.
Each write passes through four stages, timed from four clock readings:
when the caller submits it, when the writer takes its batch, when the
batch is applied and encoded, and when its records are synced; the
caller's own reading when the reply arrives ends the last stage.

| Stage | From | To | Slow when |
|---|---|---|---|
| `queue` | `Do` queues the command | the writer takes its batch | batches ahead of it are slow, or the queue is long |
| `apply` | the writer takes the batch | its log records are encoded | the batch is large or its commands are costly |
| `fsync` | the records are encoded | the log has written and synced them | the disk is slow |
| `respond` | the records are synced | the caller has the reply | publishing, waking readers, or scheduling the caller |

A batch's apply and fsync are shared by every write in it, so each write
counts the batch's. A ledger without a log, or a batch that wrote nothing
(every command in it refused without an idempotency key), has no fsync
stage, and its apply stage runs to the end of encoding. A command refused
before it reaches the writer (an invalid request, a closed or fenced
ledger) has no stages, nor has one whose caller stopped waiting.

The writer stamps three times per batch and records the stages it can
see: each request's queue stage, and the batch's apply and fsync stages
once per batch, each counted once per request in it
(`Histogram.ObserveN`). Only the writer touches those three histograms, so
their counters see no contention. It puts the three times in each reply,
and the caller times its own respond stage, the only one that ends on its
goroutine, records it, and stores all four in its request's span. A write
whose caller stopped waiting counts in the writer's stages but not in
respond. The stages of a write add up to its whole time in `Do` but for
the validation before it is queued (`TestWriteStagesAttributeASlowWrite`
checks both, and that a held fsync shows as the fsync of the write being
synced and as queueing of the write behind it).

What it costs is clock readings: two a write on the caller's goroutine
and one more a batch on the writer's than the commit histogram already
took, at about 60 ns each on a 4-vCPU 2.1 GHz Xeon VM, and no allocation.
`BenchmarkWritePath` on that VM, before and after (200,000 transfers,
medians of four runs alternating with the build before):

| Transfers/s | In memory, 1 client | In memory, 64 clients | On disk, 1 client | On disk, 64 clients |
|---|---|---|---|---|
| Before | 84,100 | 236,400 | 13,330 | 84,360 |
| After | 80,400 | 234,200 | 13,030 | 84,390 |

A lone client in memory, where a transfer takes 12 µs end to end, pays
about 4% for its five clock readings; with the disk or concurrent clients
the difference is within the runs' spread.

**Traces.** The router reads the request's `traceparent` and `tracestate`
([W3C Trace Context](https://www.w3.org/TR/trace-context/)) as a receiver
should: version `ff`, a version `00` header that is not exactly 55
characters, uppercase or non-hex fields, and all-zero IDs are invalid, and
a later version is read as far as version 00's fields. A valid header is
continued: the server's span joins its trace with the caller's span as its
parent and keeps its flags. Otherwise a trace starts here, sampled as
`LEDGERD_TRACE_SAMPLE` says (by default not at all). Each
request's span gets a fresh random 64-bit ID. The span lives in the
router's per-request state, which is already in the request's context, so
it costs no allocation or context of its own: the ledger finds it under
the same key (`trace.ContextKey`), and `TestWritePathAllocs` still holds.

The request's log line names the trace and span, and for a write, its
stages in milliseconds (`queue_ms`, `apply_ms`, `fsync_ms`, `respond_ms`).

**Exemplars.** A sampled request (`traceparent` flags `01`) is kept as
the exemplar of the bucket it lands in, in each stage histogram and in
`ledgerd_http_request_duration_seconds`, replacing that bucket's previous
one. Unsampled requests never take the exemplar lock, so the common case
is still three atomic adds per observation. Exemplars appear only in
OpenMetrics, which `/metrics` serves when the scrape's `Accept` header
ranks `application/openmetrics-text` above `text/plain`, as Prometheus
does with exemplar storage on; the plain text format, the default, has no
place for them. In OpenMetrics a counter's family is named without its
`_total` suffix, `HELP` also escapes double quotes, and the exposition
ends with `# EOF`. Every series of a family is written together, sorted by
name and then labels, which both formats require.

**Sampling.** A trace that starts here is sampled when its trace ID's
last 8 bytes, read as a big-endian number, fall below the ratio times
2^64, the rule of OpenTelemetry's `TraceIdRatioBased` sampler and of W3C
Trace Context level 2, which makes those bytes random. The decision is a
function of the ID alone, so every service using the rule agrees on it,
and a lower ratio samples a subset of what a higher one does
(`TestSampler`). A continued trace keeps its caller's flag whatever the
ratio: the caller decided for the whole trace. Sampling decides three
things together: the exemplars on `/metrics`, the spans exported, and the
`01` flag on any call ledgerd makes for the request.

**Sending traces.** With `LEDGERD_OTLP_ENDPOINT` set, every sampled
request is sent to an OpenTelemetry collector over OTLP/HTTP with JSON
bodies (`internal/otlp`, on `net/http` and `encoding/json`, no new
dependency). The protocol's JSON mapping differs from plain protobuf JSON
in ways a collector checks: trace and span IDs are hex, not base64;
64-bit integers (times, `intValue`) are decimal strings; enums (span kind,
status code) are numbers; and field names are lowerCamelCase.

| Span | Kind | Parent | Name and attributes |
|---|---|---|---|
| the request | server | the caller's span, flagged remote, or none | `POST /v1/transfers`; `http.request.method`, `http.route`, `http.response.status_code`, `ledgerd.request_id`; status error and `error.type` for a 5xx only, as semantic conventions ask of a server span |
| each stage of its write | internal | the request's span | `ledger.queue`, `ledger.apply`, `ledger.fsync` (only when the batch reached the log), `ledger.respond` |

The stages run back to back, so the caller records the time it had the
reply (`Stages.End`) beside the four durations, and each stage's start
follows from them: the stage spans tile the write exactly
(`TestExportEncodesServerAndStageSpans`). Their IDs are drawn when the
batch is encoded, off the request's goroutine.

The request's goroutine only copies a finished span (about 250 bytes)
into a buffered channel after the reply is written, or, when the channel
is full, drops it and counts `ledgerd_otlp_spans_dropped_total{reason="queue_full"}`:
it never blocks, whatever the collector does (`TestExportNeverBlocks`
exports 10,000 spans in well under its 2-second bound with the collector
hung). One goroutine batches the queue, up to 512 requests or one second,
and posts each batch. A 429, 502, 503 or 504, or a request that cannot
reach the collector, is retried up to five attempts, waiting 0.5 s and
doubling to 10 s, or as long as `Retry-After` asks, capped at 10 s so one
collector cannot stall the queue for long; any other status is permanent,
and the batch is dropped and counted (`reason="export_failed"`). Spans a
collector reports rejected in a partial success are counted as
`reason="rejected"`. At shutdown the server stops taking requests first,
then gives the exporter up to 5 seconds to send what is queued.

What it costs, on a 4-vCPU 2.3 GHz Xeon VM: handing a span over is 17 to
29 ns and no allocation (`BenchmarkExport`), and only sampled requests
pay it; an unsampled request pays one comparison of the trace ID. Encoding
is about 5 µs per write (its server span and four stages, about 1.6 KB of
JSON, `BenchmarkEncode`) on the exporter's goroutine, so sampling every
request would cost a busy server a share of a core; a ratio of 1% or less,
the usual choice in production, makes it negligible.

### The monitoring stack

`deploy/monitoring` is what an operator needs to watch a deployment, and
it is tested like code, because a dashboard or alert that names a metric
the server does not expose fails silently: the panel reads "No data" and
the alert never fires.

| Part | What it holds |
|---|---|
| `prometheus/ledgerd.rules.yml` | recording rules for requests (rate, 5xx share, p99 by route) and the write path (p50 and p99 per stage, commit p99, commands, records per fsync), and 16 alerts |
| `prometheus/replication.rules.yml` | shipping throughput, follower apply time, and the lag alerts (see Replication lag) |
| `prometheus/ledgerd.rules.test.yml` | promtool unit tests: each important alert fires when it should and not before, with its labels and text |
| `grafana/dashboards/ledgerd.json` | one dashboard, every query narrowed by `$instance`, from the datasource variable |
| `compose.yml`, `keys.json` | a leader and a follower, Prometheus with exemplar storage, Grafana provisioned with the dashboard and both data sources, Jaeger, a load client |
| `check.sh` | the stack started and checked live, in CI |

Three checks keep them honest. `TestMonitoringStack` reads the rules and
the dashboard, collects every metric they name and every label value they
select on (`stage="fsync"`, `result="limited"`, `bucket="30+"`), runs a
leader and a follower configured as the stack runs them (its `keys.json`,
a backup directory, traces sent to a collector, plus a key that is rate
limited and expires so those families have series), writes, backs up and
reads back through the follower, and scrapes both with the scrape key from
`prometheus.yml`: every name and selection must be exposed. It also checks
that every recording rule used is defined once and used somewhere, every
alert has a severity, summary and description, panels do not overlap, and
Compose mounts only files that exist. It found the first gap at once:
`ledgerd_idempotent_replays_total` was created on the first replay, so a
rate over it had no series on a server that had never replayed; it is now
registered at start, as every other counter is. The promtool tests pin
the alerts' arithmetic, including that the 5xx share reads 0, not nothing,
on a server without errors, and that an idle route has no p99 series
(every route's histogram exists from the start). `check.sh` then runs
everything for real: promtool from the image the stack uses, both targets
up with the read-only key, every rule evaluating, the recording rules
carrying the load, a backup counted, an exemplar's trace found in Jaeger,
no `page` or `warn` alert firing, and Grafana answering through its data
source with the dashboard provisioned.

Some alerts need care to be quiet when nothing is wrong. A counter that
only some servers move, such as backups, alerts on staleness only where it
has moved since the server started (`LedgerdNoRecentBackup` is joined with
`ledgerd_backups_total{result="ok"} > 0`), so a server that takes no
backups raises nothing, and only once the counter has been watched for the
whole window (joined with the same series `offset 26h`): a counter first
scraped just after a backup is already 1 in every sample, shows no
increase, and fired at once without it, as the stack check found. Error shares are 0 rather than absent, so a panel
shows a flat line rather than "No data" and the alert's expression always
has a value to compare.

The process series (`process_*`, `go_*`) use the names of Prometheus'
client libraries, so existing dashboards and alerts recognise them, but
come from `runtime/metrics`, `getrusage` and `/proc/self/statm` at scrape
time: no `runtime.ReadMemStats`, which stops the world, and nothing running
between scrapes. One scrape reads `runtime/metrics` once for all the
gauges that use it.

## The log, and recovering from it

The log is a command log. Each line is:

```text
<crc32c, 8 lowercase hex digits>:<SHA-256 of the previous line, 64 lowercase hex digits> <JSON record>\n
```

where the CRC-32C covers everything between the colon and the newline (see
[the hash chain](#the-hash-chain)).

Records are `header` (format version), `cmd` (an accepted command with the
time it ran, the ID or, for a batch, IDs it generated and the entry
sequence it produced),
`expire` (a timeout released a reservation), `reject` (a refused command
that carried an idempotency key, with its error), `snapshot` (the point a
snapshot was taken at, below) and `epoch` (a follower was promoted to
leader; see [promoting a follower](#promoting-a-follower-and-fencing-the-old-leader)). Replay runs each `cmd`
through the same code at the recorded time, so the rebuilt state is
identical, and it checks that each record produces the sequence number the
log says it did. Expiries are records of their own, so recovery never
consults the clock.

On start the log directory is locked with an exclusive `flock` on its
`LOCK` file, so a second process pointed at the same directory refuses to
start instead of interleaving appends; the kernel drops the lock when the
process dies, even on `kill -9`. Then:

- A torn final line (no newline, or a bad checksum on the last line) in the
  newest segment belongs to a batch that was never acknowledged; it is
  dropped and the segment truncated. A line whose checksum is right but
  whose link to the record before it is wrong is not torn: no interrupted
  write produces one, so it stops startup even on the last line.
- Any other bad line, or a record that fails to replay, means the log was
  damaged after it was acknowledged. Startup stops with an error rather than
  guess which acknowledged transfers to throw away.
- Every invariant (below) is checked before the server accepts traffic.

### The hash chain

A CRC-32C finds a flipped bit, not a careful edit: anyone who changes a
record can recompute its checksum and the segment's seal. So every record
also carries the SHA-256 of the line before it, newline, checksum and link
included, and the first record of a log links to 32 zero bytes. Changing
any record changes its hash, which breaks the link the next record
carries; hiding that means rewriting every record after it, and the chain
then ends at a different head. Seals and the manifest are not records and
are not chained; a seal's checksum covers the links like everything else.

Open, `ledgerd verify` and every reader of the log follow the chain from
the oldest record kept. Once segments are dropped, the first remaining
record links to one that is gone, which nothing can check; every link after
it is checked. The newest record is linked to by nothing, so two things
stand in for a later record:

- every snapshot stores the hash of its own `snapshot` record (from
  snapshot format 13), and startup refuses a log whose record hashes to
  anything else, as `verify` does for every snapshot whose record it meets.
  A clean shutdown ends the log with a snapshot record, so after one, an
  edit of any record is refused at startup: records before the snapshot
  record by the next link, the snapshot record by the snapshot. Records
  before a snapshot are skipped at startup, not decoded, so for them only
  the chain can tell;
- `ledgerd verify` prints the chain head (`chain head:`, `log.head` in the
  JSON), the hash of the newest record. An operator who keeps it elsewhere,
  with a backup or in a ticket, can later prove the log has not been
  rewritten up to that record.

The tests rewrite the log at every position: a careful edit of each
record, and each record deleted, copied after itself, swapped with the
next or followed by a well-linked forged record. Every rewrite is damage
that cannot be repaired as a torn write, except deleting the newest
record, which leaves a sound log with a different head; after a clean
shutdown that too is refused, because the snapshot then has no record in
the log.

This is tamper evidence within one data directory, not proof against
someone who can rewrite the whole directory: they can rewrite the log and
the snapshots together. Keeping heads elsewhere is what closes that gap,
and the verifiable audit log later in the roadmap publishes them.

Logs written before the chain hold lines without a link (`<crc32c>
<JSON record>`). They still read back. The first start of a version with
the chain rewrites the manifest as version 2, so an older binary refuses
the log rather than take a chained last line for a torn write, and the
first record it appends links to the newest old one. From then on an
unlinked record after a linked one is damage, so the links cannot be
stripped off; `verify` reports where the chain starts
(`log.chained_from`), and records before that were never linked.

Hashing costs about 0.33 µs for a 300-byte record (`BenchmarkChainLink`),
nothing next to the fsync the record waits for. On the recovery benchmark
below, a full replay of 1 million entries takes 9.0 s instead of 8.7 s,
since every record is hashed, and opening from a snapshot is unchanged.

### Segments

The log is a directory, `wal/` under the data directory, of segment files
and a manifest. Records are numbered from 1 across the whole log, and each
segment is named after the number of its first record
(`00000000000000048211.seg`). Appends go to the newest segment. When a
batch would take it past `LEDGERD_SEGMENT_BYTES` (64 MiB by default) it is
sealed and the batch starts a new one; a batch never spans two segments, so
it is still one write and one fsync. A segment that already holds records
is sealed even if one batch alone is larger than the limit.

A sealed segment ends with a footer line:

```text
#seal <first record> <records> <bytes> <crc32c of those bytes> <crc32c of the line so far>
```

where `<bytes>` is the length of the segment before the footer. Record
lines start with a hex digit, so a footer is never mistaken for a record.
A sealed segment is never written again and describes itself completely:
it can be checked, copied or archived on its own. On start every sealed
segment must end exactly at a footer that matches its contents (first
record, count, length and checksum); a sealed segment cut short, with a
flipped bit, or with anything after its footer stops startup. Only the
newest segment may end in a torn line, which includes a torn footer.

The manifest (`MANIFEST`) lists the segments by first record, oldest
first, and ends with a CRC-32C of everything above it:

```text
ledgerd-wal 2
1
48211
crc 3f2a9c01
```

It is replaced atomically (temporary file, fsync, rename, directory fsync)
and is the authority on which files make up the log. Each segment must
start where the one before it ends; a listed segment that is missing stops
startup. Sealing is ordered so every crash point is recoverable: the footer
is written and fsynced, then the next segment is created and fsynced, then
the manifest listing it is written. On start, a newest segment that is
already sealed means the crash came before the manifest, and Open finishes
the roll; an unlisted, empty segment past the end is removed.

Segments are how the log is compacted. Once a snapshot is written and the
older snapshots are pruned, every sealed segment whose records all come
before the oldest kept snapshot's `snapshot` record is deleted: the
manifest is rewritten first, then the files are removed, so a crash leaves
at most unlisted older files, which the next start removes. Recovery always
starts from one of the kept snapshots, so it never needs those records.
Disk use therefore follows the snapshot interval, not the ledger's age,
and idempotency keys past their retention leave the disk with their
segments (snapshots do not copy expired keys). This replaces the earlier
compaction, which rewrote the whole log at startup to drop expired keys.
With snapshots turned off nothing is dropped. Failing to drop is logged
and retried after the next snapshot or start; it costs disk space only.
`ledgerd_log_segments` and `ledgerd_log_segments_dropped_total` report the
segment count and drops.

### Preallocation and the flush

An append that grows a file leaves the file system two things to make
durable besides the data: the new size and, at block boundaries, the
blocks it just allocated. On ext4 and XFS that is a journal commit on
every flush. So on Linux the newest segment is reserved ahead of the
write position with `fallocate`, 4 MiB at a time and never past the
segment size (`wal.Options.Preallocate`), and segments, manifests and
snapshots are synced with `fdatasync` instead of `fsync`. Writing into
reserved space changes neither size nor block map, so the sync has only
data to flush; `fdatasync` also skips the timestamps that `fsync` would
journal. `fdatasync` still makes a size change durable, so a seal, which
truncates the reserved space away, is safe with it too.

The reserved space reads as zero bytes, and every record and seal ends
with a newline, so zeros at the end of the newest segment are never part
of the log. Open and `verify` read the newest segment only up to its last
non-zero byte and then apply the usual rules: a damaged final line is a
torn write, anything else is damage. A torn write inside the reserved
space therefore reads exactly as it did at the end of a growing file.
Open cuts the reserved space off with the torn tail and reserves again on
the next append. Sealing writes the footer, truncates the segment to end
at it, and syncs; a crash between the footer and the truncation leaves a
sealed newest segment that ends in zeros, which Open treats as the
interrupted roll it is. Zeros after the seal of any older segment are
damage. `verify` shows the reserved bytes beside the newest segment
(`+4194304 reserved`) and `reserved` in JSON. The power-loss file system
implements preallocation too, so every cut test also cuts with growth
that may or may not have reached the disk. If `fallocate` fails (a file
system without it), the log grows as before and tries again only after
the next 4 MiB.

On macOS Go's `Sync` is `fcntl(F_FULLFSYNC)`, the only call that makes
the drive flush its own cache; plain `fsync` there is not durable across a
power cut. It is kept, and segments are not preallocated. CI runs the
log's tests on macOS as well and prints the flush cost on both platforms
(`BenchmarkFlush`).

The cost of one durable append of a 200-byte record (`BenchmarkFlush`,
5,000 appends, medians of 3, ext4 on a 4 vCPU 2.3 GHz Xeon VM):

| | segment grows | preallocated |
|---|--:|--:|
| `fsync` | 77 µs | 51 µs |
| `fdatasync` | 84 µs | 44 µs |

The same benchmark on CI's runners (medians of 3; shared machines, so the
spread between runs is wide):

| Runner | `fsync`, grows | `fsync`, preallocated | `fdatasync`, grows | `fdatasync`, preallocated |
|---|--:|--:|--:|--:|
| Linux, AMD EPYC 9V74, 4 vCPU | 338 µs | 173 µs | 231 µs | 98 µs |
| macOS, Apple M1 (virtual), 3 vCPU | 716 µs | 590 µs | 799 µs | 830 µs |

On macOS all four are the same `F_FULLFSYNC` into a growing file, so its
row is one cost measured four times: 0.6 to 0.8 ms on that virtual disk.

Preallocation is most of the gain; `fdatasync` helps only once the size no
longer changes. Through the ledger (`BenchmarkWritePath`, on disk, medians
of 3), one client goes from 9,400 to 14,200 transfers/s and 64 clients
from 111,000 to 129,000. On an Apple M4 Max `F_FULLFSYNC` takes about
4 ms, as in [One writer, shared fsyncs](#one-writer-shared-fsyncs), so
there the flush is fifty to a hundred times dearer and group commit
matters even more.

A data directory from an earlier version holds the log as one file,
`ledger.wal`. On first start it is adopted as segment 1: hard-linked into
`wal/`, the manifest written, then the old name removed. A crash at any
point of that leaves either the old layout, which is adopted again, or the
new one.

The crash test writes a workload of accounts, single-phase and two-phase
transfers, captures, reversals, an expiry and a keyed rejection, recording
the state after each acknowledged command. It then truncates the log at
every byte offset and recovers each prefix: the result must equal the
state after some acknowledged prefix, never go backwards as the offset grows,
and satisfy every invariant.

A second crash test does the same across segments and snapshots. It writes
a workload with 900-byte segments and a snapshot every three records, keeps
every segment and snapshot file the run produced, and rebuilds the data
directory as a crash would leave it with the log cut at every byte: inside
a record, inside a seal, right after a seal before the next segment exists,
and in a new, empty segment. Each cut is recovered three ways: from the log
alone, from the two newest snapshots the cut log has records for with the
segments before them dropped, and with the newest of those never renamed
(a half-written temporary file in its place) and the two before it present.
The log alone must recover an acknowledged state that never goes backwards;
each version with snapshots must recover exactly what the log alone does.

### Power loss

A truncated log is only one thing a power cut can leave. An fsync covers one
file's data; a new, renamed or removed name is durable only once its
directory is fsynced; and until then, writes may reach the disk partly, in
any order, or not at all. The log and the snapshots go through a small file
system interface (`wal.FS`), and the tests run them on `internal/wal/faultfs`,
an in-memory file system that keeps every file's synced bytes and every
directory's synced entries apart from what changed since. A power cut keeps
the synced state plus a random selection of the rest, chosen per file and per
directory: none of it, all of it, a prefix whose last write may be torn, a
random subset in order, or (for file data) a random subset applied out of
order. A rename survives whole or not at all. The one thing it does not do is
tear a single write into pieces that are not a prefix; the log assumes an
interrupted append leaves a prefix.

Two tests cut the power thousands of times. The log test appends batches,
rolls and seals segments, drops old ones and adopts a legacy single-file log,
with cuts landing inside Open, between a batch's write and its fsync, in the
middle of a roll and inside a drop; every acknowledged record must replay at
its index, followed by at most a prefix of the batch in flight. The ledger
test runs the reference-model workload below and cuts the power in the middle
of concurrent commands, during expiry sweeps, while a snapshot is written in
the background and while segments are dropped. The ledger must open after
every cut, every acknowledged command must still be there with the result it
was given, and the model, fed whatever the recovered log holds, must agree on
every balance, transfer and invariant. Both tests require every kind of loss
to have happened at least once.

This found one real gap: the data directory and `wal/` were created without
fsyncing their parents, so a power cut could take a new ledger's whole log,
acknowledged transfers included, with the directory entry that held it. Directories are now created by
`wal.MkdirAll`, which fsyncs the parent of each one it creates.

Storage errors are fail-stop. If a write or fsync fails, the ledger stops
accepting writes (HTTP 503, `/readyz` fails) and keeps serving reads of the
last durable state. It does not retry the fsync: after a failed fsync the
kernel may already have dropped the dirty pages, so neither the file nor a
retry can be trusted ([PostgreSQL's fsync() surprise](https://lwn.net/Articles/752063/);
Rebello et al., *Can Applications Recover from fsync Failures?*). A restart
recovers from what is really on disk, and clients learn the outcome of the
ambiguous requests by retrying with their idempotency keys. The tests inject
both failures and check exactly that.

They also fail each step of a segment roll in turn (writing the seal,
fsyncing it, creating the next segment, fsyncing it, fsyncing the
directory, writing the manifest, renaming it and fsyncing the directory
after the rename). The batch that needed the new segment is refused, the
ledger stops, and after a restart the keyed retry runs once, the log rolls
again and `ledgerd verify` reports the directory sound. Each step of
writing a snapshot (creating the temporary file, writing it, fsyncing it,
renaming it, fsyncing the directory, pruning old snapshots, dropping
segments) is failed the same way. A snapshot failure is not fatal: the
ledger keeps accepting writes, drops no segment on the strength of the
failed snapshot, takes the next one as usual and restarts to the same state.
Finally the power is cut on faultfs right before each of those snapshot
steps, including between the rename and the directory fsync, where the
rename may or may not survive and the temporary file's own entry was never
synced. Whatever comes back opens to exactly the state acknowledged before
the cut, takes new snapshots past the one cut short and restarts cleanly.

### Snapshots

Replaying every command ever accepted makes restart time grow with the
ledger's age, so the writer also takes snapshots: every
`LEDGERD_SNAPSHOT_EVERY` log records (100,000 by default), after recovery
if it replayed at least that many, and on a clean shutdown. A snapshot holds
everything the state machine holds: each account with its totals and
version, every transfer, the journal, and the idempotency keys still kept
with their stored results.

Between two batches, the writer appends a `snapshot` record carrying the
snapshot's number and the journal head, fsynced like any batch, then copies
the state as of that record. The copy costs a pass over accounts, transfers
and keys (journal entries are immutable and shared); a background goroutine
sorts, encodes and writes it while commits continue. The file goes to a
temporary name, is fsynced, renamed to `snapshot-<number>.snap` and the
directory fsynced, so a crash leaves the whole file or none. The two newest
snapshots are kept.

On start, Open loads the newest snapshot that reads back intact, then reads
the log: records up to that snapshot's `snapshot` record are only
checksummed and followed along the hash chain, not decoded or run, and
replay starts after it. The snapshot record must carry the snapshot's head,
and its line must hash to the chain head the snapshot stores. A damaged snapshot is skipped for an
older one, or for a full replay while the log still starts at record 1.
The segments before the oldest kept snapshot may have been dropped, so if
the log starts later than record 1 and no snapshot reads back intact,
startup stops. A snapshot whose record is not in the log (a log restored
from an older copy, say) stops startup, because the two disagree about
history. Failing to write a snapshot is logged and counted in
`ledgerd_snapshots_total{result="failed"}`; it costs restart time, never
data.

The file is binary: the magic `LDGSNAP1`, then frames of a big-endian
`uint32` length, a CRC-32C and up to about 64 KiB of items. Items (tag byte,
varints and length-prefixed strings) never span frames. A header gives the
format version, snapshot number, head and item counts; accounts, transfers,
entries and keys follow; a footer counts the frames before it. Loading
checks every frame's checksum, every count, that entries are numbered 1 to
head and each is listed by exactly one transfer, and refolds each account's
entries, which must reproduce its stored totals and version; history rows
are rebuilt by that fold. The tests flip the low and high bit of every byte,
and cut the file at every byte, of a snapshot with every kind of state, and
each damaged copy is refused.

On a 4-vCPU 2.1 GHz Xeon virtual machine, opening a ledger of 1 million
single-phase transfers takes 9.4 s replaying the log and 2.5 s from a
snapshot at the head; a 10,000-entry tail after the snapshot adds about
0.15 s of replay (`BenchmarkRecovery`). Most of what remains grows with the
ledger, not the tail: decoding the 157 MB snapshot (about 1.7 s, much of it
building maps and garbage collection) and the startup invariant check (about
0.75 s, measured before the checker moved to a frozen view). Both shrink once state lives on disk rather than wholly in memory.

### Checking a data directory offline

`ledgerd verify [-json] [dir]` checks a data directory without starting the
server and without writing to it, so it can run against a backup, a copy
taken off a dead machine, or a stopped server before an upgrade. It takes
the log's `LOCK` (opened read-only, never created), so it refuses a
directory a server has open and no server can start while it runs.

It reads every file and checks:

- every segment: each record's CRC-32C and its link to the record before
  it, the seal's counts and checksums,
  that segments follow each other in the manifest without a gap, that
  every sealed segment ends at its seal, and which segment files the
  manifest does not list;
- every snapshot: frame checksums, counts and the refold of each account's
  entries (everything Open checks), and then every invariant of the state
  it holds;
- the log against the snapshots: replay starts at record 1 while the log
  still has it, otherwise at the oldest intact snapshot whose record is in
  the log, and at each later `snapshot` record the replayed state must
  equal that snapshot exactly (accounts with history rows, transfers,
  journal, open reservations and their timeouts, and every idempotency key
  the snapshot kept), and the record's line must hash to the chain head
  the snapshot stores;
- every invariant of the fully replayed state.

Damage does not stop the checksum pass: replay stops at the first problem,
but every later segment is still read, so one report lists everything.

The verdict is one of three exit codes:

| Exit | Verdict | Meaning |
|---|---|---|
| 0 | sound | Every check passed; the server would start without changing a file. |
| 1 | damaged | The server would refuse to start (a damaged sealed segment, a gap, a bad manifest, a newest snapshot the log does not mark, no snapshot standing in for dropped segments), or a file passes its checksums but breaks an invariant or disagrees with the log. |
| 2 | repairable | Nothing acknowledged is lost and the server would start: a torn final write (never acknowledged, since acknowledgement follows the fsync), a roll, drop or upgrade a crash interrupted, a leftover temporary file, or a damaged or unmarked snapshot that startup skips. A normal start repairs the log; a skipped snapshot is replaced by the next one written, or can be deleted. |
| 3 | | Verify could not run: bad usage, a directory in use, or nothing to check. |

`-json` prints the full report: each segment with its records, size, seal
and problem; each snapshot with its head, the log record that marks it and
whether it matched; and the replayed head and counts.

### On-disk formats

A data directory holds:

```text
<data>/
  snapshot-00000000000000000041.snap       newest two snapshots, named by snapshot number
  snapshot-00000000000000000042.snap
  snapshot-00000000000000000043.snap.tmp   only while a snapshot is being written
  export.key                               Ed25519 seed signing export manifests, base64, mode 0600
  FENCE                                    only on a leader that a promoted follower replaced: the newer epoch
  FENCE.tmp                                only while FENCE is replaced
  seed/                                    a follower only, while it is seeded from its leader's snapshot:
    snapshot-00000000000000000057.snap     the leader's snapshot, and
    wal/                                   the leader's log from the segment holding its record
    READY                                  written once the copy has been checked; it then replaces snapshots and wal/
  wal/
    LOCK                                   flock target; holds no data
    MANIFEST                               which segments make up the log
    MANIFEST.tmp                           only while the manifest is replaced
    00000000000000048211.seg               sealed segment (records 48211 ...)
    00000000000000052977.seg               newest segment, takes appends
```

Every name is fixed width, so sorting names sorts by number. All checksums
are CRC-32C (Castagnoli); in text files they are 8 lower-case hex digits.

**Segment** (`wal/<first record, 20 digits>.seg`). Text, one record per line,
then a footer once sealed:

```text
<crc32c>:<sha256 of the previous line> <json record>\n          repeated
#seal <first> <records> <bytes> <crc32c of the first <bytes> bytes> <crc32c of this line up to here>\n
```

A record is a JSON object with `"t"` naming its type and only the fields
that type uses. Unknown fields are refused. A record's JSON is at most 16
MiB; readers take lines up to 1 MiB in place and assemble longer ones in a
buffer of their own, so replay memory follows the longest record actually
in the log.

| `t` | Fields | Written when |
|---|---|---|
| `header` | `v` (log format version, 1) | first record of a new log |
| `cmd` | `time`, `cmd` (the command as accepted), `seq` (last entry it produced, if any), `id` (the ID it generated for a new transfer, reversal or scheduled transfer), `ids` (the IDs it generated for a batch's transfers, in order), `idem` (`scope`, `key`, request `hash`) if it had a key | a command is accepted |
| `reject` | `time`, `idem`, `err` (`code`, `message`, and `item`, the refused transfer's index, for a batch) | a command with an idempotency key is refused |
| `expire` | `time`, `id`, `seq` | a pending transfer times out |
| `execute` | `time`, `id` (the scheduled transfer, and the transfer it creates), then `seq` (the entry its transfer made) or `err` (`code`, `message`: why the transfer was refused) | a scheduled transfer falls due and runs |
| `snapshot` | `time`, `snap` (snapshot number), `seq` (journal head), `epoch` (the log's epoch, omitted while 0) | a snapshot is taken |
| `epoch` | `time`, `seq` (journal head), `epoch` (the new epoch, one past any the follower had seen) | a follower is promoted to leader |

**Fence** (`FENCE`). Text, replaced atomically like the manifest:

```text
ledgerd-fence 1
<epoch, a positive integer without leading zeros>
crc <crc32c of the two lines above>
```

A damaged fence file stops the server from starting and makes `ledgerd
verify` report the directory damaged: it records that a newer leader
exists, so guessing past it could let an old leader write again.

**Manifest** (`wal/MANIFEST`). Text:

```text
ledgerd-wal 2
<first record of each segment, oldest first, one per line>
crc <crc32c of every line above>
```

**Snapshot** (`snapshot-<number, 20 digits>.snap`). Binary:

```text
"LDGSNAP1"
frame*      uint32 big-endian payload length | uint32 big-endian crc32c of payload | payload
```

A payload is a run of whole items; a frame is closed once it passes 64 KiB,
and a reader refuses one over 4 MiB. Inside items, `u` is an unsigned
varint, `i` a signed (zig-zag) varint, `str` a `u` length then bytes, `bool`
one byte 0 or 1, `time` a `bool` (set) then, if set, `i` Unix seconds and
`u` nanoseconds, and `meta` a `u` count then key and value `str` pairs in key
order. Items, in file order:

| Tag | Item | Fields |
|---|---|---|
| `H` | header, first | `u` format version (18), `u` snapshot number, `u` journal head, `time` taken, `u` counts of accounts, transfers, entries and keys; from format 8 `u` count of webhook endpoints and `u` newest webhook version; from format 9 `u` counts of monitor definitions, balance monitors and balance alerts; from format 11 `u` count of reconciliation runs; from format 13 `bool` chained, then if set the 32-byte SHA-256 of the snapshot's log record line; from format 16 `u` count of period closes; from format 17 `u` count of scheduled transfers |
| `P` | period close, oldest first, from format 16 | `str` last day closed (YYYY-MM-DD), `str` reason, `time` closed, `u` journal head when closed |
| `S` | scheduled transfer, by number, from format 17 | `str` the JSON of its current version, as `GET /v1/scheduled-transfers/{id}` answers it |
| `A` | account, by ID | `str` ID, `str` currency, `i` exponent, `str` normal balance, `bool` non-negative, `bool` non-positive, from format 7 `bool` exchange, from format 15 `str` type, code and parent, `meta`, `time` created; `i` debits posted, credits posted, debits pending, credits pending; `u` version; `u` count then per status change `u` journal head, `time`, `str` status, `str` reason; `u` count then per limit change `u` journal head, `time`, `str` kind, `i` amount (-1 for none), `str` reason; from format 15 `bool` in a tree, then if set the roll-up's four totals as above |
| `T` | transfer, in the order of the entries that created them from format 14 (any transfer that is not created by an entry of its own, which only deliberately damaged state holds, after those by ID), by ID before | `str` ID, state, currency; `u` posting count then per posting `str` account, `str` direction, `i` amount, posted, reversed, and from format 7 `str` currency (empty for the transfer's own); `str` reference, `meta`, `time` created, `time` expires, `str` reverses; `u` count then `str` reversal IDs; `u` count then per entry `u` sequence, `str` kind; from format 5 a balancing byte (0 none, else bit 0 `balance_debit`, bit 1 `balance_credit`) followed, when not 0, by `i` requested amount and `i` amount; from format 7 a rate: `bool` set, then if set `str` base, quote, rate and source and `time` quoted, present exactly when a posting names another currency; from format 16 dates: `bool` set, then if set `time` effective, `str` value date and `str` adjusted from, equal to its creating entry's |
| `E` | journal entry, by sequence from 1 | `u` sequence, `time`, `str` kind, transfer ID, currency; `u` line count then per line `str` account, `str` direction, `i` posted, `i` pending, and from format 7 `str` currency (empty for the entry's own); from format 6 `time` expires, set only on an `extend_pending` entry, which alone has no lines; from format 7 a rate as in `T`, only on the entry that creates a multi-currency transfer and equal to that transfer's; from format 16 dates as in `T`, set only when they are not the defaults |
| `I` | idempotency key, oldest first | `str` key, 32-byte request hash, `time` stored, flags byte (1 error, 2 account result, 4 transfer result, 8 batch result, 16 error names a batch item, 32 webhook result, 64 monitor result, 128 reconciliation result); then if flagged: `str` code and message, and `u` item index if flag 16; an account as in `A` with `u` version, the four totals, `u` as-of sequence, then `str` status, `str` status reason and `time` changed, then `i` overdraft and credit limits (-1 for none) and `u` effective sequence, then from format 18 `u` count of children and, if above zero, the four roll-up totals; a transfer as in `T`; `i` count of reservations expired; `u` number of batch transfers if flag 8; then an endpoint as in `W` if flag 32; then, if flag 64, a monitor: a definition as in `D` followed by the fields of `M` after its definition; then, if flag 128, `str` run ID, `u` run number, `u` matches changed; from format 16 a second flags byte (1 period result, and from format 17 2 scheduled transfer result) and, if set, a close as in `P`, then a scheduled transfer as in `S` |
| `B` | one transfer of a batch result, right after its `I` item, in batch order | a transfer as in `T` |
| `W` | webhook endpoint, by ID, from format 8 | `str` ID, URL, secret, account filter; `u` count then `str` kinds; `str` currency filter; from format 10 `str` alert mode, alert monitor, alert account; `u` max batch, `time` created, `u` version, `u` position, `u` next dead letter ID; `u` count then per dead letter `u` ID, after sequence, through sequence, entries, attempts, `str` error, `time` failed, `bool` replaying |
| `D` | monitor definition, numbered from 0, from format 9: the live monitors' in ID order, then deleted monitors' in the order of their first alert | `str` ID, account; condition: `str` field, `str` operator, `i` value; `str` description, `time` created, `u` first entry watched |
| `M` | balance monitor, by ID, from format 9 | `u` its definition; `bool` condition met, `u` last alert, `u` alert count |
| `L` | balance alert, by sequence from 1, from format 9 | `u` its monitor's definition, `u` entry sequence, `u` index of the entry's line on the monitor's account, `bool` triggered (else cleared) |
| `R` | reconciliation run, by number from 1, from format 11; its `Q` and `K` items follow it | `str` ID, account, currency, first day, last day (YYYY-MM-DD); `u` window days; from format 12 `i` tolerance (minor units) and `i` tolerance in basis points; `u` as-of sequence, `time` saved; `u` match count, `u` break count; `bool` reviewed (the matches carry statuses) |
| `Q` | one match of the run before it, in order | a line: `u` row, `str` external ID, `str` date, `i` amount, `str` reference; `u` movement count then per movement `u` entry sequence, `str` transfer ID, `str` date, `i` amount; `str` matched by; if the run is reviewed `str` status (empty for proposed), `time` changed, `str` note |
| `K` | one break of the run before it, in order | `str` kind; `bool` then a line as in `Q`; `bool` then a movement as in `Q` |
| `Z` | footer, alone in the last frame | `u` number of frames before it |

Each format carries a version: the log's `header` record, the manifest's
first line and the snapshot's `H` item. A reader refuses a version it does
not know, so a changed layout must come with a new version number.
Manifest version 2 marks a log that may hold hash-chained lines; version 1
manifests are still read and rewritten as version 2 on the first start.
Snapshot format 2 added account status, format 3 limit changes, format 4 batch
results, format 5 balancing records, format 6 hold increases and
extensions (`increase_pending` and `extend_pending` entries, and the
timeout an extension sets), format 7 multi-currency transfers (the
exchange flag, posting and line currencies, and rates), format 8 webhook
endpoints, format 9 balance monitors and alerts, format 10 the alert
subscriptions of webhook endpoints (older endpoints have none), format
11 saved reconciliation runs, format 12 their tolerances, format 13 the
chain head (older files are not compared with the chain), format 14
lists transfers in creation order rather than by ID, format 15 adds
the chart of accounts (older accounts have no type, code or parent) and
format 16 accounting periods and entry dates (older ledgers have neither) and
format 17 scheduled transfers (older ledgers have none) and format 18
the children and roll-up of an account a keyed command returned (older
files dropped them, so a retry after loading one answers without them); format 1 and 2
files, which lack those fields, still load with every account open and at
the limits its flags give, and format 3 to 8 files, written before
batches, balancing transfers, hold changes, multi-currency transfers,
webhooks, monitors or saved reconciliations existed, load as they are; a file older than 6 holding either new entry
kind is refused. A batch result is spread
over `B` items, and a run over `Q` and `K` items, because thousands of
transfers or matches can be more than one frame holds. New command kinds in `cmd` records keep
the log at version 1: an older binary refuses a log holding a command it
does not know, as an unknown field, rather than misreading it.

### Restoring a copied directory

A data directory is self-contained, so restoring a server is copying its
directory to another place or machine and starting `ledgerd` on the copy.
The copy must be taken while no server has the directory open (after a
clean stop, or after the process or machine has died): the log, manifest
and snapshots are written at different moments, so a copy taken under a
running server can mix files from different points in time; a running
server is copied with an [online backup](#online-backups) instead. Then:

1. Run `ledgerd verify` on the copy. `0` or `2` means it holds every
   acknowledged write; `1` means it does not, so restore an older copy.
2. Start `ledgerd` on the copy. Startup completes any interrupted roll,
   drop or snapshot and removes the debris.
3. Clients retry every request that did not get an answer with the same
   `Idempotency-Key`. A request that reached the log replays its original
   answer; one that did not runs now. Either way it applies exactly once.

The end-to-end test (`cmd/ledgerd/e2e_test.go`) does exactly this with the
real binary. Each of three rounds runs a `ledgerd` process with 4 KiB
segments and a snapshot every 500 records, loads it from 8 concurrent
clients with transfers, holds that are posted or voided, and reversals, and
sends it `SIGKILL` once it has written a new snapshot and dropped segments,
which is usually while the next snapshot, roll or drop is in progress. The
directory is copied, `ledgerd verify` must exit 0 or 2 on the copy, and the
next round's server starts on the copy. That server must replay every
acknowledged request, with the same transfer ID, when it is resent with its
key; the request each client had in flight is resent and may be either a
replay or new. Every account's four totals must then equal the totals
folded from the acknowledged history, and the invariant checker must be
clean. After the last round the copy is stopped cleanly, `verify` must
report it sound, and a restart must give the same balances. Across runs the
kills left torn tails, half-written snapshots, interrupted rolls, leftover
manifests and segments an interrupted drop had not yet removed, all
reported as repairable.

### Online backups

`POST /v1/admin/backup` copies a running ledger without pausing it
(`Ledger.Backup`). A backup is exactly what recovery needs: the newest
snapshot and the log from the segment holding that snapshot's record to
the end, which is what the ledger itself would start from and what a
seeded follower copies. It is laid out as a data directory, so `Open` and
`ledgerd verify` take it as they are:

```
<name>/snapshot-<n>.snap     the snapshot file, byte for byte
<name>/wal/MANIFEST          a log manifest naming the segments copied
<name>/wal/<first>.seg       each segment: sealed ones whole, the last up to its length when read
<name>/backup.json           the backup's manifest, written last
```

No lock is taken that a commit waits for. The files already have the
properties a consistent copy needs: snapshot files never change once
renamed into place, sealed segments never change, and the newest segment
grows only by whole batches after their fsync, so a copy bounded by its
length when it was opened (`wal.ReadSegment`) holds whole, durable
records and ends on a batch boundary. The copy therefore is the state
after some acknowledged batch, never a mix. The steps:

1. **Pin the log.** Segments behind the oldest kept snapshot are dropped
   after every snapshot, which could delete a segment the backup has not
   copied yet. A pin (`dropSegments` takes the lowest pinned record into
   account) keeps every segment from the oldest one on while the backup
   runs; it moves up to the snapshot's segment once the snapshot is
   chosen, and is released at the end, so the next snapshot drops as
   usual.
2. **Take a fresh snapshot.** A leader with snapshots on waits for any
   snapshot being written, then asks the writer for one: the writer marks
   it between two batches, as it marks every snapshot (an appended
   `snapshot` record and the copy of the state, the same pause as a
   periodic snapshot), and the backup writes the file. The copy's log tail
   is then a few batches, so a restore replays little. Nothing is taken
   when nothing has been written since the last snapshot. A follower
   snapshots only where its leader's log does and a ledger with snapshots
   off takes none, so those copy their newest snapshot, or the whole log
   from record 1.
3. **Copy the snapshot**, checking its length and CRC-32C against the
   file's as it was opened.
4. **Copy the segments** from the snapshot's segment on, each up to its
   length at the moment it is opened, checking the copy's CRC-32C against
   the log's. A segment that was sealed by the time it was opened is
   followed by the next; the copy ends with the first one that was still
   taking appends. The log manifest naming them is written beside them.
5. **Write `backup.json`**: the format (`ledgerd-backup 1`), start and
   end times, the snapshot (number, record, file), the first and last
   record held, every segment (first record, records, sealed), the epoch,
   and for every file its path, length, CRC-32C and SHA-256. Every file
   and both directories are fsynced first, the manifest after it.

The server writes backups only under `LEDGERD_BACKUP_DIR`, which must be
absolute and outside the data directory (or uploads them from there to
`LEDGERD_BACKUP_URL`, see [backup targets](#backup-targets)), and takes a
name rather than a path, so the admin token cannot write elsewhere. The
directory is created (mode 0700) at start when it is missing, so one that
cannot be made stops the server instead of failing the first backup. A backup is made under
`.<name>.partial` and renamed to `<name>` once its manifest is synced (and
the directory fsynced), so a directory with a backup's name is always a
finished one; a failed backup removes its partial copy, and one left by a
crash is removed by the next backup of that name. One backup runs at a
time (409 `backup_in_progress`), names are never reused (409
`already_exists`), and the request answers when the copy is done, without
the usual write timeout. A request that is cancelled stops the copy.
`ledgerd_backups_total{result="ok"|"failed"}` and
`ledgerd_backup_bytes_total` count them, and each backup is logged with
who asked.

The tests take backups while four writers commit continuously on a ledger
with 4 KiB segments and a snapshot every 25 records, so snapshots, rolls
and drops happen during each copy; the writers hold while each finished
backup is checked, so the ledger does not grow for as long as the checks
take. Every backup must match its manifest
file by file, verify as sound, open at exactly its manifest's last record
with every invariant holding, and hold each writer's transfers up to a
point: no fewer than the previous backup held and no more than had been
acknowledged once it finished. Further tests pin the log through 300
records with a snapshot every 20 and require it to keep its first segment, then drop it once
released; check that a fresh snapshot is taken only when something was
written; back up a ledger with snapshots off (the whole log from record
1) and a follower; and refuse an existing target, an in-memory ledger and
a cancelled request, leaving nothing behind.

### Backup targets

Where a finished backup is kept is a `backup.Target` (`internal/backup`):
`Stage(name)` names a local directory that does not exist yet (clearing
anything an interrupted backup left there), the ledger writes the backup
into it, and `Commit(name, dir, files)` keeps it, with the files in the
order they are to be kept and `backup.json` last (`backup.Files`).
`Exists(name)` refuses a name in use and `Location(name)` is what the
answer and the log show. The endpoint never names a place itself, so the
admin token still cannot write anywhere but the configured target.

- **Directory** (`FSTarget`, `LEDGERD_BACKUP_DIR` alone). The backup is
  staged as `<dir>/.<name>.partial`, on the same file system, and
  committed by renaming it to `<dir>/<name>` and fsyncing `<dir>`, as
  described above.
- **HTTP PUT** (`HTTPTarget`, `LEDGERD_BACKUP_URL`). The backup is staged
  under `LEDGERD_BACKUP_DIR`, each file is uploaded to
  `<url>/<name>/<path>`, `backup.json` last, and the staged copy is
  removed once everything is kept. `Exists` is `HEAD
  <url>/<name>/backup.json` (2xx kept, 404 or 410 not). Before anything is
  sent each staged file is hashed and checked against the length and
  SHA-256 in the manifest, so a file damaged on the local disk is never
  uploaded. Every request carries `Repr-Digest: sha-256=:...:` (RFC 9530)
  for the whole file and `Content-Digest` for its body, so the receiver
  can check each body and the file it assembles; when the receiver
  answers with a `Repr-Digest` it must be the file's.

  A file no larger than `LEDGERD_BACKUP_CHUNK` (8 MiB by default) is one
  PUT. A larger one is uploaded resumably, with the protocol the common
  object stores use for resumable PUT: `Content-Range: bytes */<size>`
  with no body asks how much the receiver holds, which answers 308 with
  `Range: bytes=0-<n>` (or none, for nothing) or 2xx once it holds the
  whole file and its digest matches; each chunk then goes as
  `Content-Range: bytes <a>-<b>/<size>`, from the offset the receiver
  last gave, which may be less than was sent. A receiver holding a
  different file under the name (another `Repr-Digest`) discards it. The
  upload begins with the question, so a file an earlier attempt finished
  is not sent again and one it half sent goes on where it stopped. A
  chunk is hashed and then sent from the file, so an upload holds a copy
  buffer, not a chunk. `LEDGERD_BACKUP_CHUNK=0` puts every file in one
  request, for servers that know nothing of ranges.

  Network errors, 408, 425, 429 and 5xx are retried with exponential
  backoff (250 ms doubling to 30 s, each wait drawn from its upper half)
  and a longer `Retry-After` is honoured up to the cap; after a failure
  in a resumable upload the next request asks again where to go on.
  Eight failures in a row without the receiver holding more fail the
  backup; any progress resets the count, so a long upload over a flaky
  link finishes as long as it keeps moving. Other answers (401, 403,
  400 for a digest that does not match) fail it at once.
  `LEDGERD_BACKUP_TOKEN` is sent as a bearer token, over https or plain
  http to a loopback address only, and URLs with credentials, a query or
  a fragment are refused. A failure of the target itself answers 502
  `backup_target_failed`, so a caller can tell an unreachable receiver
  from a server fault; nothing staged is left behind either way.

The tests run a receiver that implements the protocol and fails on
purpose: 503s, 429 with `Retry-After`, connections cut halfway through a
body and chunks only half kept, in many orders. Every upload must arrive
byte for byte with `backup.json` completed last, every request must
carry the configured header and stay within a chunk, waits must double up
to the cap, and the receiver must read at most one chunk more than the
backup per failure. An upload resumes a half-sent file from the offset
the receiver holds, sends nothing again for files it holds whole, and
replaces a different file under the name; it gives up after the retry
budget, at once on 403 or a digest the receiver gets wrong, on a
cancelled request, and before sending anything when a staged file does
not match the manifest. A real backup of a ledger whose log rolled and
dropped segments, uploaded through a receiver failing every few requests,
verifies as sound and opens at its manifest's last record with every
balance.

### Point-in-time restore

`ledgerd restore` (`ledger.Restore`) builds a new data directory from a
backup, holding the ledger as it stood at a chosen point, and verifies it:

```
ledgerd restore [-to-seq N | -to-time T] [-json] <backup or directory of backups> <new dir>
```

Any prefix of the log that ends on a record boundary is a state the ledger
was in: each record is one whole command (a batch is one record), applied
at once, and crash recovery already rebuilds the state from exactly such a
prefix. A backup holds a snapshot and the log from the segment holding the
snapshot's record to its last record, so it can rebuild every point from
the snapshot's record to its last (from record 1 when it has no snapshot).
The steps:

1. **Read the manifest** and check its shape before trusting any of it:
   the format, every segment at `wal/<first>.seg` and every one but the
   last sealed, each segment starting where the one before ended, first
   and last record agreeing with the segments, the snapshot at
   `snapshot-<n>.snap` with its record inside the log. A path outside that
   layout is damage, so a manifest cannot point the restore at other files.
2. **Choose the cut**, the last record to keep. `-to-seq N` is record `N`,
   the position every response's `Ledger-Seq` header and `/readyz` report,
   so restoring to the `Ledger-Seq` a write answered with includes that
   write and everything before it. `-to-time T` scans the records from the
   snapshot's and keeps every one up to the first written after `T`, by the
   time the writer stamped it; the log's header has no time, so a time
   before the first command is refused rather than giving an empty ledger.
   When the backup holds a record written after `T`, the cut is exact. When
   it does not, the backup ended first: the restore reaches its last record
   and says so (`exact: false`), because whatever was written between the
   backup and `T` is not in it. With neither, the cut is the last record.
3. **Choose the backup.** From a directory of backups of one ledger (such
   as `LEDGERD_BACKUP_DIR`), unfinished ones (no `backup.json`) are passed
   over and unreadable ones listed as skipped; the restore takes the backup
   whose cut is furthest, and of those the one whose snapshot is newest, so
   the least log is replayed. Backups are scanned newest first and one that
   ends before the best cut so far is not read. When no backup reaches the
   point, the error lists the records each one holds.
4. **Check every file** of the chosen backup against its manifest: length,
   CRC-32C and SHA-256, and the total.
5. **Lay out the directory.** The snapshot is copied as it is, the
   segments before the cut's whole, and the segment holding the cut up to
   the end of the cut's line (`wal.ScanRecords` gives each record's end
   offset), without its seal, so it becomes the newest segment and takes
   appends again; a `MANIFEST` names them. Nothing is re-encoded: the hash
   chain, the snapshot's stored link to its record and every checksum are
   the ledger's own. Every file and directory is fsynced.
6. **Verify.** `Verify` runs on the new directory. It is kept only when it
   is sound and its log ends exactly at the cut; otherwise it is removed and
   the report printed. `0` is restored and sound, `1` a damaged backup or a
   restore that did not verify, `3` a restore that could not run (usage, no
   backup reaches the point, the directory exists).

A server started on the directory opens at the cut, with its balances,
holds, idempotency keys and limits as they were there, and appends from the
next record, at the epoch its log had there. A `FENCE` file is
never part of a backup, so a restore of a fenced leader's log takes writes.

How far back a restore reaches is set by the backup's snapshot: a backup of
a leader takes a fresh snapshot, so it restores to the points written while
it ran; a follower's backup or one with snapshots off reaches back to the
follower's newest snapshot or to record 1. Restoring to arbitrary earlier
points means keeping backups that reach them.

The tests restore a backup of a ledger with 2 KiB segments and no snapshots
to every one of its records and to the time of every command (and half a
second after it), and each restored ledger must open at that record, keep
every invariant and hold what the live ledger held there. A follower's
backup, which starts at a snapshot mid-log, is restored to every record
from the snapshot's on and must match the leader; earlier records, later
ones and earlier times are refused, leaving nothing behind. A cut inside a
sealed segment must take 30 more writes, survive a restart and verify. From
a directory of three backups, an unfinished one and a bad one, each point
must come from the right backup, and a time between backups must reach the
earlier one's end and say it is not exact. A flipped byte, a manifest
pointing outside the layout, an existing directory and both targets at once
are refused. Through the real binary, a server backs itself up over the
admin API, `ledgerd restore -to-seq` the `Ledger-Seq` of its fifteenth
transfer gives a directory that verifies, and a server started on it
answers with exactly fifteen transfers at that `Ledger-Seq`.

The end-to-end test (`TestBackupUnderLoadRestoreCompare`) runs the real
binary with 4 KiB segments and a snapshot every 500 records. Eight clients
send transfers, holds, posts, voids and reversals, each with an
`Idempotency-Key`. Two backups are taken over the admin API, about 1,000
and 2,000 requests in, while those clients keep writing, and the clients
then send about 1,000 more. A run on a 4-vCPU machine copied 7 and 14
segments in 14 and 31 ms, and 62 and 133 requests were answered during
the copies. `ledgerd restore` then runs against the directory of backups,
for each backup's snapshot record, its last record, two records chosen
between them and a time during the second backup. Each restore must come
from the backup that reaches its point and verify as sound, and a server
started on it must report that record. Log positions and journal seqs
differ (opening an account is a record but not an entry), so the
restored state is compared with the live one at the restored server's
journal head, the `as_of_seq` its answers carry. At that head:

- Every account's balances, version, status and limits must equal the
  live server's `GET /v1/accounts/{id}?as_of_seq=` byte for byte.
- The journal feed must equal the live feed up to that entry, byte for
  byte.
- Every balance must equal the clients' own record of answered requests
  whose entry is at or before the head.
- Every one of those requests must replay by its key as the same transfer.
- No transfer created after the head may exist.
- Every invariant must hold.

The same comparison works by hand: read an account on the restored server,
then read it on the live one with `?as_of_seq=` set to the `as_of_seq` the
restored server answered with.

### Richer transfers across a kill

`TestRicherTransfersSurviveKillNine` (`cmd/ledgerd/richer_e2e_test.go`)
runs this week's three motivating cases through the real binary, first one
step at a time with every balance checked after each step, then under load
across crashes:

- **A split payout.** One batch captures a 100.00 order into a
  non-negative escrow account, pays 60.00 and 25.00 to two sellers and 5.00
  of VAT, and sweeps what is left to the platform with a `balance_debit`
  transfer asking for 10,000.00; the sweep moves exactly 10.00 and the five
  entries are consecutive. A second batch promises 55.00 out of a 50.00
  capture and is refused with `limit_exceeded` at item 2; the capture and
  the first payment are not applied.
- **A hotel hold that grows.** A 500.00 card holds 200.00 at check-in, the
  minibar adds 60.00 with an increase, a 300.00 upgrade is refused because
  the card has only 240.00 left, a late checkout extends the hold by two
  days, and checkout posts 245.00 of the 260.00 held. The transfer's
  entries are `pending`, `increase_pending`, `extend_pending`,
  `post_pending`, and the card ends at 255.00.
- **A USD to EUR conversion.** 100.00 USD at 0.9234 with a 1.00 USD fee is
  one transfer with five postings and one entry, its rate and quote time
  (in UTC) recorded. The same conversion two cents short of the rate is
  refused with the exact conversion in the message, and nothing moves.

Then 6 clients run payouts, stays (hold, increase, extend, post) and
conversions on accounts of their own, two of them converting only, and the
server is killed with `SIGKILL` twice once it has acknowledged 600 more
requests and written a new snapshot, so every kill lands with conversions
and usually a batch unanswered. Each time the directory is copied,
`ledgerd verify` must exit 0 or 2 on the copy and the next server runs on
it. On that server every acknowledged request, walk-through and load alike,
must replay its original answer byte for byte; the request each client had
unanswered is resent and may be a replay or run now. Then every account's
four totals must equal the acknowledged requests, debits must equal credits
in USD and in EUR, the invariant checker must be clean, and listing every
transfer through `fx_usd` must find exactly the acknowledged conversions,
each posted with one entry, both currencies balanced and the rate. A batch
or conversion written in part would leave a balance, a currency sum or that
listing wrong. Across runs, unanswered batches, conversions, holds,
increases, extensions and posts were each found both written and not
written. After a clean stop the copy verifies as sound and restarts to the
same balances. The test takes about 1.3 s, or 8 s under `-race`.

## Retrying with an idempotency key

The semantics are Stripe's
([idempotent requests](https://docs.stripe.com/api/idempotent_requests),
[Designing robust and predictable APIs with idempotency](https://stripe.com/blog/idempotency)):

- The first request with an `Idempotency-Key` executes. Its result, success
  or error, is stored and returned to every later request with the same key
  and the same parameters, with `Idempotent-Replayed: true` and the original
  status code. An overdraft stays an overdraft on retry even after the account
  is funded, which is what makes retries safe.
- The same key with different parameters is refused with
  `idempotency_key_reused` (422). Parameters are compared as a SHA-256 of the
  method, path and the decoded body re-encoded canonically, so whitespace and
  field order don't matter.
- A request arriving while the first is still executing waits for it, and
  gets `idempotency_in_progress` (409) if its own deadline passes first.
- Requests that fail validation are not stored (the client can fix the
  request and reuse the key), and nor are requests the ledger never executed
  (canceled before the writer reached them, or storage unavailable).
- Keys are scoped per API key, so two clients can neither collide nor read
  each other's results. Rotating an API key therefore starts a fresh key space.
- Keys are kept for `LEDGERD_IDEMPOTENCY_TTL` (default 24 h, like Stripe).

What makes this safe is that the effect and the key are one log record,
fsynced together. There is no window where a transfer is durable but its key
is not (a retry would double-charge) or the reverse (a retry would return a
result that does not exist).

## Atomic batches

`POST /v1/transfers/batch` takes up to 8,190 transfers, the number of
events TigerBeetle accepts in one request, and commits them as one unit.
It is TigerBeetle's chain of linked events: the transfers run in the order
given, each seeing the balances, versions and holds the ones before it
left, so a batch can fund an account and spend from it, and a precondition
on a later transfer is checked against the version the earlier ones
produced. If any transfer is refused, none of them happens.

The batch is one `create_batch` command. Validation checks every transfer
as it would a single one, then that the batch fits in one log record: the
encoded command, plus 67 bytes for each generated ID at the longest an ID
can be, plus 4 KiB for the record's other fields, must be at most
`MaxBatchBytes` (16 MiB, the log's record limit). A batch that passes can
therefore always be logged, and the writer never meets a record it cannot
write. On success the record is a `cmd` with `ids`, the generated IDs in
order, and `seq`, the last of the batch's consecutive entries; replay runs
the batch with those IDs and checks it ends at that entry. A refused batch
with an idempotency key is a `reject` record whose error carries `item`.

All or nothing inside a group commit needs a way to take the batch back out
of a transaction that other commands share. A single command never needs
one, because it checks everything before it changes anything. A batch
cannot: its third transfer may depend on what its first did. So the batch
runs under a *savepoint*. While one is set, the first time the transaction
hands out an account or replaces a transfer it keeps its own copy as it was
(or notes that it had none), and the savepoint records the lengths of the
append-only parts: entries, history rows, new timeouts, new transfer IDs,
and the open count. Rolling back restores those copies, deletes what was
new, and cuts the append-only parts back. Commands before and after the
batch in the same group commit are unaffected and see none of it, not even
its generated IDs. The cost is one map entry and one account copy per
account the batch touches, paid only by batches.

The response lists one result per transfer. On success each is `created`
with the transfer. On failure the status and error are the refused
transfer's (`limit_exceeded` 422 for an overdraft, for example), the error's
`item` is its index and its message starts `transfers[i]: `, and the
results list it as `failed` and every other transfer as `not_applied`.
Validation errors about one transfer name it the same way. One
`Idempotency-Key` covers the whole batch: a retry returns every transfer of
the original, or the original refusal naming the same transfer, even once
the batch would succeed.

### What a batch costs

`BenchmarkBatch` (`internal/ledger`) submits batches of 1, 100 and 8,190
two-posting transfers from one client, back to back, into 64 accounts, and
compares them with a plain `create_transfer`. Each command is its own group
commit, so on disk every batch is one log write and one fsync, which the
benchmark checks. Snapshots are off, so it measures the commit path alone.
`BenchmarkBatchHTTP` (`internal/api`) sends the same commands through the
HTTP handler without a network, so it adds authentication, JSON decoding
and the response. Allocations and bytes are counted across the whole
process while the timer runs, writer and background goroutines included.
Medians of three 3-second runs on a 4 vCPU 2.3 GHz Xeon VM, where an fsync
takes about 0.2 ms:

| Command | In memory | On disk | Over HTTP (in memory) | Allocs per transfer (memory / HTTP) | Heap bytes per transfer (memory / HTTP) | Log bytes per transfer |
|---|---|---|---|---|---|---|
| `create_transfer` | 79,000 /s | 4,850 /s | 29,900 /s | 6 / 52 | 1,930 / 11,140 | 335 |
| batch of 1 | 58,500 /s | 4,660 /s | 23,900 /s | 15 / 72 | 2,900 / 12,490 | 351 |
| batch of 100 | 228,000 /s | 128,000 /s | 131,500 /s | 5.3 / 10.0 | 2,280 / 3,570 | 169 |
| batch of 8,190 | 262,000 /s | 218,000 /s | 139,900 /s | 5.0 / 9.1 | 2,310 / 5,110 | 167 |

A batch of 1 costs a little more than a plain transfer (nine allocations
and about 4 µs for the batch wrapper and its savepoint), so a client with
one transfer should send it on its own. From 100 transfers up, the cost per
transfer stops depending on the round trip to the writer and the fsync: a
batch of 8,190 on disk runs nearly as fast as in memory, about 45 times one
client sending single transfers, and its log record takes 167 bytes per
transfer against 335, since the command's fields are written once for the
batch. What is left per transfer, about 4 µs and 2.3 KB in five
allocations, is what the ledger keeps: the transfer and its postings, the
journal entry's lines, its list of entries and its ID (see [What the write
path allocates](#what-the-write-path-allocates)). Over HTTP, decoding and
encoding add about 3.5 µs and 2.8 KB per transfer at 8,190; a full batch
takes about 59 ms to commit, 1.1 MB in and 2.9 MB out. The HTTP figures
include about 19 allocations per request that `httptest` makes to build
the request and record the response, which a real connection's server
makes differently.

### What the write path allocates

Every allocation the writer makes is work for the garbage collector, which
runs alongside it and, with Go's default settings, lets the heap grow to
twice what is live before it collects. So the write path allocates only
what it hands on to someone who keeps it: the state, the caller or the
log. Everything else is reused:

- **The transaction.** The writer keeps one `txn` and resets it for each
  group commit: its maps are cleared and its slices cut back to zero
  length, keeping their storage, with every element cleared so nothing of
  the last batch stays reachable. Recovery replays through the same txn.
- **Account copies.** A command works on a copy of each account it
  touches, so readers keep seeing the committed state while the batch is
  being fsynced. Commit copies the balance, version, status and limits
  back into the state's account, so for an account that already existed
  the copy is garbage afterwards; the txn keeps those copies and uses them
  for the next batch's accounts. A new account's copy becomes the state's
  account and is never reused. Outcomes hold account states by value, so
  nothing else points at a copy.
- **Requests.** `Do` takes a request and its reply channel from a pool and
  copies the command into it, so neither the request, the channel nor the
  command escapes to the heap. A request goes back to the pool only after
  its caller has received the reply; the writer never touches a request
  after replying to it. A caller that gives up before the reply leaves its
  request to the garbage collector, because the writer may still answer
  it.
- **Log records.** The writer encodes a batch's records with one
  `json.Encoder` into one buffer it keeps, and the log frames them into a
  second kept buffer for its single write. Each record is byte for byte
  what `json.Marshal` gives (a test checks this), so the log format is
  unchanged. Either buffer is dropped once a batch grows it past 4 MiB,
  so one large batch doesn't pin its memory.
- **IDs and HTTP.** A transfer ID is built in place and costs one
  allocation, the string. The router makes one allocation per request for
  its response wrapper, the request's ID and principal together, stores
  them in the context once, sets the fixed response headers from shared
  slices that no response changes, counts the request through a counter
  it looked up once per route and status code, and logs it with typed
  attributes. Request bodies are read into pooled buffers of up to 64 KiB.

`BenchmarkWritePath` (`internal/ledger`) measures `Do` alone for
single-phase transfers between existing accounts, with the commands built
before the timer, counting allocations across every goroutine.
`TestWritePathAllocs` fails if a transfer takes more than 6. Before and
after, on the VM above (200,000 transfers, medians of three runs):

| | Allocs per transfer | Heap bytes per transfer | In memory, 1 client | In memory, 64 clients |
|---|---|---|---|---|
| Before | 26 (27 on disk) | 4,260 (4,610 on disk) | 64,000 /s | 177,000 /s |
| After | 6 | 1,800 | 84,000 /s | 196,000 /s |

What remains are the transfer, its postings, the journal entry's lines,
its list of entries, its ID and the caller's outcome. Over HTTP a single
transfer fell from 89 to 52 allocations and from 14,760 to 11,140 bytes,
and the throughput of one client through the handler rose from 24,200 to
29,900 transfers/s (`BenchmarkBatchHTTP`). Of what is left there, about 19
allocations are the test harness's, and most of the rest are JSON decoding
and encoding and the write's timeout.

## Balancing transfers

A transfer may carry `balance_debit`, `balance_credit` or both
(TigerBeetle's `balancing_debit` and `balancing_credit`). The amount given is
then a maximum: the transfer moves the lesser of it and what each flagged
account can take without crossing its limits. A sweep asks for more than an
account could hold and moves whatever is there; a loan repayment asks for
the payment and stops at what is owed. Only two-posting transfers can
balance, since cutting one leg of a larger transfer has no single answer;
validation refuses others with `invalid_argument`.

The room is measured on the account's normal side, with a limit that is not
set counting as zero:

| Posting on the account's | Moves | Room |
|---|---|---|
| normal side (raises the balance) | `posted + incoming pending` up | `C - (posted + incoming pending)` |
| other side (lowers the balance) | `available` down | `available + O` |

Both quantities move by exactly the posting's amount whether it posts or
reserves, so the rule is the same for a balancing hold, and open
reservations count against the room of later balancing transfers. Counting
an unset limit as zero is TigerBeetle's rule (a balancing debit never takes
the debit account's debits past its credits), and it holds on either normal
balance: a credit-normal wallet with no limits is swept down to zero, and a
debit-normal loan with no limits is repaid down to zero. Where a limit is
set, the transfer may use all of it, overdraft included. The room is
computed in saturating arithmetic, so limits near the int64 range cannot
overflow it.

The flagged accounts are checked for existence, status and currency first,
with the usual errors, so a frozen account with nothing in it is
`account_frozen`, not a limit error. If the room is zero or less the
transfer is refused with `limit_exceeded` ("nothing to balance against");
ledgerd never writes an entry for zero. Only the flagged side is cut: the
other account still passes every check in `post`, so a balancing debit into
an account at its credit limit is refused as usual. Inside a batch a
balancing transfer sees what the transfers before it did, so "fund, then
sweep" is one record.

The transfer's postings hold the amount that moved, and `balancing`
(`balance_debit`, `balance_credit`, `requested_amount`, `amount`) records the
request; it is absent on other transfers. The amount is not in the log:
replay recomputes it from the same state, so the log, a snapshot and a
keyed retry (which returns the original result even after balances change)
all agree. The invariant checker refuses a balancing record its postings
do not bear out (two postings, opposite directions, both of `amount`, which
is positive and at most `requested_amount`, and never on a reversal).

## Changing a hold

A hold (a pending transfer) can change in two ways while it is open, both
logged commands with an `Idempotency-Key` like any other, both recorded in
the transfer's `entries` and in the journal:

- **Increase** (`POST /v1/transfers/{id}/increase`, `increase_pending`)
  reserves more, as when a hotel raises a card hold for an extra night. The
  body is shaped like a partial post: `amount` for a two-posting transfer,
  or `postings` naming how much more each posting reserves, balanced, at
  least one. The entry has a line for each posting that grows, with only a
  pending amount, and each posting's `amount` grows by it. The lines go
  through `post` like a new hold's: the accounts must exist, be open and
  hold the currency, no total may overflow, and no limit may be crossed, so
  an increase past what a wallet has is `limit_exceeded` and changes
  nothing. A balancing hold cannot be increased (`invalid_state`): its
  amount is what its limits allowed when it was made, and a new balancing
  hold takes whatever more there is. Posting the hold later captures up to
  the grown amount, and a void or expiry releases all of it.
- **Extend** (`POST /v1/transfers/{id}/extend`, `extend_pending`) moves the
  timeout to `timeout_seconds` (1 s to 30 days) from now. The new timeout
  must be later than the one the hold has; timeouts never move earlier
  (`invalid_state`), and voiding is the way to release early. An extension
  moves no money, so its entry has no lines: no balance, account version or
  statement row changes. The entry carries the new timeout in
  `expires_at`, the one entry kind that does. The old timeout stays in the
  expiry heap, where the sweep skips it because it no longer matches the
  transfer, and a snapshot schedules only the current one.

Both are refused with `not_found`, `invalid_state` (not pending) or
`transfer_expired`, and while any of the hold's accounts is frozen
(`account_frozen`): freezing stops a reservation from growing or lasting
longer, while a void or expiry still releases it. The sweep runs before
every group commit, so a hold whose timeout has passed is already expired
when an increase or extension reaches it. Neither can appear inside an
atomic batch, which holds new transfers only.

The invariant checker ties a hold to its entries: each listed entry exists,
belongs to the transfer and has the kind listed; increases and extensions
follow the `pending` entry and come before any post, void or expiry; each
posting's `amount` equals what the `pending` and `increase_pending` entries
reserved on its account; each extension's timeout is later than the one
before; and an extended hold expires at its last extension's timeout. Only
`extend_pending` entries have no lines and a timeout.

## Multi-currency transfers

A currency conversion is one transfer, so it is one journal entry and one
log record: a crash can never leave the USD side done and the EUR side not.
Its postings are in two currencies. `currency` is the transfer's own (the
*base*), and a posting in the other (the *quote*) says so with its own
`currency`. A transfer may name at most two; a three-way conversion is two
transfers in an [atomic batch](#atomic-batches).

```json
{"currency": "USD",
 "postings": [
   {"account": "alice_usd", "direction": "debit",  "amount": 10000},
   {"account": "fx_usd",    "direction": "credit", "amount": 10000},
   {"account": "fx_eur",    "direction": "debit",  "amount": 9234, "currency": "EUR"},
   {"account": "alice_eur", "direction": "credit", "amount": 9234, "currency": "EUR"}],
 "fx": {"rate": "0.9234", "source": "ecb", "quoted_at": "2026-11-12T09:00:00+01:00"}}
```

**Balanced per currency.** Debits equal credits in USD and, separately, in
EUR. Nothing ever adds cents to euro cents, so the per-currency totals the
invariant checker sums across accounts stay exact, and every account still
holds one currency: a posting is refused with `currency_mismatch` unless
its currency is its account's.

**The rate is recorded.** `fx` is required when there are two currencies
and refused when there is one. `rate` is how many major units of the quote
one major unit of the base buys, as a plain decimal string (never a JSON
number, a fraction or an exponent: the ledger stores exactly what was
sent), `source` says where it came from, and `quoted_at` when; it is kept in
UTC. The transfer and the entry that creates it carry it as
`{"base","quote","rate","source","quoted_at"}`; later entries of the same
transfer (a post, void, expiry, increase) do not repeat it.

**Exchange accounts.** An account opened with `"exchange": true` is the
ledger's position in one currency on the far side of conversions: a USD
exchange account takes in the dollars a customer sells, a EUR one pays out
the euros. The rate is checked against what moves through the exchange
accounts, not against every posting, so a fee or a spread can sit on
another account in either currency within the same entry. In each currency
the exchange accounts' net movement (credits minus debits) must be
non-zero, the two nets must have opposite signs, and the quote net must be
the base net times the rate, rescaled between the currencies' minor units,
rounded either way to a whole unit: 100.01 USD at 0.9234 is 92.349234 EUR,
so 92.34 and 92.35 pass and 92.36 does not. Any rounding rule a client uses
passes; a stale amount or a wrong rate does not. The arithmetic is exact
(`math/big`); the refusal is `invalid_argument` with the exact conversion
in its message. The exchange accounts' balances are the ledger's open
currency position, and their statements are its conversion history.

**Holds, posts and reversals.** A multi-currency hold reserves in both
currencies and a void or expiry releases both. Amounts a client names for
a partial post, an increase or a partial reversal must balance in each
currency and agree with the rate in the same way; taking what is left
(posting a hold in full, reversing the remainder) is not checked again,
because the parts already checked fix it, and rounding on each part may
leave a remainder a unit off the rate. A reversal carries the original's
rate when it sends back both currencies; reversing only a fee in the base
currency is an ordinary single-currency reversal; reversing only one side
of the conversion is refused. A balancing transfer has two postings, so it
is never multi-currency.

A transfer is listed under both its currencies (`GET
/v1/transfers?currency=EUR` finds a USD to EUR conversion).

## Preconditions instead of locks

Each account has a `version`, the number of entries that have touched it. A
transfer may carry preconditions `{account, version}` and/or
`{account, posted_balance}`; if any does not hold when the writer reaches the
transfer, it is refused with `failed_precondition` (412). This is the usual
read-decide-write pattern (Modern Treasury exposes the same idea as a ledger
account lock version) without holding locks across a client round trip.

## Reading balances and statements

Each account keeps its history as rows of `(sequence, line, balance
after)`, so a balance as of entry *n* is a search over that account's rows,
and a statement is the same rows paged by `after_seq`, each with its signed
posted and pending change and the running balance after it.

### How account history is stored

A row held as a value takes 48 bytes: the sequence, the line and four
totals. Neighbouring rows of one account differ little, so the history
(`internal/ledger/history.go`) keeps each row as its difference from the
row before, in one byte array per account:

- a header byte whose low four bits say which totals changed (a transfer
  changes one or two of the four) and whose high four bits hold the line,
  with 15 meaning "15 or more, the rest follows as a varint";
- the sequence minus the previous row's, as a varint: 0 for a second line
  of the same entry, 1 or 2 bytes for an account that is touched every few
  hundred entries;
- for each changed total, the new value minus the old as a zig-zag
  varint, computed with wrapping arithmetic so any pair of `int64` values
  round-trips.

Every 32 rows a mark records where the next block's bytes begin and the
full sequence and balance before it. A balance as of entry *n* is a binary
search over the marks and the decoding of at most one block; a statement
decodes forward from the block its first line is in. The array and the
marks are only ever appended to, so a copy of an account's history taken
under the read lock is a consistent prefix that the feed, the alert
expander and the invariant checker read with no lock while the writer
appends, as they did with a slice of rows (`TestHistoryPrefix` runs this
under the race detector). The bytes are built from the journal on every
start, from the log or a snapshot, and never written to disk, so the
formats on disk are unchanged.

The byte array and the marks grow by append only while they are small:
up to 64 KiB of rows and 8,192 marks (262,144 rows). Past that, an account
that every entry touches, such as a fee or settlement account with tens of
millions of rows, goes on in fixed-size chunks of 64 KiB and 8,192 marks,
so its history is never copied to grow. A block never spans two chunks: a
block starts a new chunk when fewer than 32 rows of the largest size (61
bytes) would fit in the current one, which wastes at most 3% of a chunk.
The chunks hang off one pointer that is nil for every smaller history, and
adding a chunk replaces what it points to rather than changing it, so a
copy still reads its prefix (`TestHistoryChunks`, 302,000 rows with copies
read under the race detector while the original grows). Small histories
pay two words each for this: the mixed workload below went from 11.37 to
11.77 bytes per row at 20,000 commands.

`BenchmarkHistory` (`internal/ledger`) builds two ledgers of 200,000
commands in memory: "mixed" spreads transfers and holds (a fifth, each
later posted or voided) over 1,000 accounts with amounts from 1 to
1,000,000 minor units, and "hot" sends every transfer from one source to
one of 64 sinks. Bytes per row count each array's capacity and, after the
change, the 104-byte history header of each account (a slice header of 24
before). Reads are on the busiest account, at random places. Medians of
three 2-second runs on a 4 vCPU 2.3 GHz Xeon VM:

| | Bytes per row, mixed | Bytes per row, hot | Balance as of, mixed / hot | 100-line statement, mixed / hot |
|---|---|---|---|---|
| Rows as values | 61.4 | 56.5 | 97 ns / 307 ns | 6.2 µs / 9.3 µs |
| Encoded rows | 7.6 | 6.6 | 246 ns / 369 ns | 6.9 µs / 9.6 µs |

History takes an eighth of the memory it did. A read as of an entry pays
up to 0.15 µs to decode its block, and a statement costs about the same as
before, since the entries it reads dominate. The decoder reads
one-byte varints, the common case, without a call. `TestHistoryBytesPerRow`
(20,000 commands) fails if the mixed workload takes more than 12 bytes a
row or the hot one more than 10. The write path keeps its 6 allocations per transfer, and its
heap bytes per transfer fell from about 1,900 to 1,480
(`BenchmarkWritePath`, in memory). Committed transfers are
immutable objects (a change publishes a new copy), so `GET /v1/transfers/{id}`
hands out a pointer without copying or holding a lock while it encodes.

### Secondary indexes

Reads that are not by ID go through ordered secondary indexes
(`internal/ledger/index.go`): accounts by currency and by metadata
`key=value` pair, and transfers by state, currency, posting account,
reference and metadata pair, plus every account and every transfer. Each
index maps a key to an ordered set. Accounts are ordered by ID. A transfer
is identified by the sequence number of the journal entry that created it,
which is unique, never changes and survives restarts, so a member costs
8 bytes and sets come out in creation order; the entry at that sequence
names the transfer.

A set is a list of sorted chunks of at most 256 keys. Appending past the
last key, which is how transfers arrive, fills the last chunk and then
starts a new one, so sets built in order are packed full; inserting or
removing elsewhere moves at most one chunk's keys, a chunk that fills splits
in two, and one that falls below a quarter full merges into a neighbour.

`txn.commit` updates the indexes with everything it publishes, under the
write lock, so a reader holding the read lock sees indexes that agree with
the accounts and transfers. Only a transfer's state can change after it is
created (its currency, accounts, reference and metadata are fixed), so a
post, void or expiry moves one member between two state sets. Replay goes
through the same commit, so the log rebuilds the indexes as it replays.

Snapshots do not store the indexes: an index read from disk could not be
trusted without checking each member against its record, which costs the
same as building it. Loading a snapshot rebuilds them from the accounts (in
ID order, as stored) and the transfers (in the order of the entries that
created them), so every member is an append and nothing is sorted; the
three groups of transfer indexes, which share no sets, are filled on three
goroutines. On the 4-vCPU 2.1 GHz Xeon VM, rebuilding the indexes of 1
million entries (955,224 transfers over 10,000 accounts) takes about
0.28 s and they take 47 bytes of heap per transfer (`BenchmarkIndexes`).
Keeping them up to date costs about 1.5% of the CPU on the in-memory
commit path.

`Ledger.CheckIndexes` compares every index with one built by a full scan.
The tests run it wherever they check invariants (the reference model,
crash, power-cut and recovery tests), `ledgerd verify` runs it on the
replayed state, and verify's comparison of a snapshot with the log covers
the indexes too. Unlike the invariant checker it holds the read lock for
the whole scan, so it is for tests and offline checks.

### Listing accounts

`GET /v1/accounts` pages through accounts in ID order (`Ledger.ListAccounts`,
`internal/ledger/list.go`). Filters are `currency=`, `type=`, `parent=`,
`code=` and any number (up to 8) of `metadata[key]=value` pairs, and an
account must match all of them. `code=` names at most one account and
`parent=` walks only that account's children, from indexes the ledger
keeps beside the accounts, so neither scans. The
listing walks the smallest index set that every match must be in (all
accounts, the currency's set, or a metadata pair's set) and checks the other
filters on each account; a filter value no account has answers at once with
an empty page. `prefix=` needs no index of its own: every set is in ID order,
so the walk starts at the prefix and stops at the first ID past it, and costs
the accounts with the prefix rather than a scan.

A page is read under one read lock, so every balance on it is as of the same
journal entry, returned as `as_of_seq`. It resumes after the last ID the
previous page examined. Accounts are never deleted and their ID, currency
and metadata never change, so a walk that runs while other clients write
returns every matching account that existed when it began exactly once, in
ID order; an account created during the walk appears if and only if its ID
sorts after the position the walk had reached. `has_more` is exact when a
page fills: the listing looks one match further before it answers.

`limit` is 1 to 1,000 (default 100). One request examines at most
`max(16 × limit, 4096)` candidates, so a combination of filters that rarely
matches cannot hold the read lock for long: when the budget runs out the
page comes back short, possibly empty, with `has_more` and a cursor to
continue from. On the 4-vCPU 2.1 GHz Xeon VM, with 100,000 accounts, a page
of 100 takes about 20 µs unfiltered and 17 µs by currency; two filters that
match 100 accounts together out of 25,000 scan the full budget in about
0.48 ms per page (`BenchmarkListAccounts`).

The position is carried in an opaque cursor (`internal/api/cursor.go`): a
version byte, the listing it belongs to, an 8-byte SHA-256 prefix of the
canonical filter string, the position, and a 16-byte HMAC-SHA256 over all of
it, base64url-encoded. A cursor edited by a client, used with different
filters or for another listing, or signed with another key is refused with
`invalid_argument`. The `limit` may change between pages. The signing key is
`LEDGERD_CURSOR_SECRET` when it is set; otherwise it is derived from the set
of API keys, so cursors survive restarts without more configuration and stop
working (clients start the listing again) when the key set changes. Unknown
or repeated query parameters are refused, so a misspelt filter is an error
rather than a listing of everything.

### Listing transfers

`GET /v1/transfers` pages through transfers in the order they were created
(`Ledger.ListTransfers`), oldest first, or newest first with `order=desc`.
Filters are `account=` (a posting on that account), `state=` (`pending`,
`posted`, `voided` or `expired`), `currency=`, `reference=` and up to 8
`metadata[key]=value` pairs; a transfer must match all of them. As with
accounts, the listing walks the smallest index set every match must be in
and checks the other filters on each transfer, and a filter value no
transfer has answers at once with an empty page. A page holds whole
transfers, as `GET /v1/transfers/{id}` returns them, and `as_of_seq`.

The position is the sequence number of the journal entry that created the
last transfer the page examined, the same 8-byte key the indexes order
transfers by. Transfers are never deleted, and only their state changes
after they are created, so a walk returns each transfer at most once and in
order, and returns every transfer that existed when the walk began and
matched its filters for the whole walk. A transfer whose state changes
mid-walk is listed if it matched when its page was read: a hold posted
during a `state=pending` walk may be missed by both that walk and a
`state=posted` walk that had already passed it. Posted, voided and expired
are final states, so walks of those never miss anything. An oldest-first
walk reaches transfers created after it began; a newest-first walk starts
at the head when its first page is read and never does. The order picks the
cursor's listing kind, so a cursor from one order is refused by the other,
and leaving `order` out is the same listing as `order=asc`. Limits and the
scan budget are the same as for accounts.

`reference=` is the lookup by external reference: the walk reads only the
reference's own index set, so finding the transfers that carry a payout or
invoice ID costs the number of such transfers, not a statement scan of
their accounts. On the 4-vCPU 2.1 GHz Xeon VM with 200,000 transfers among
1,000 accounts (`BenchmarkListTransfers`), a page of 100 takes about 17 µs
unfiltered in either order, 7 µs for one account's transfers and 14 µs for
pending ones (one in ten); a reference carried by 20 transfers is answered
in about 1.2 µs.

### Following the journal

`GET /v1/entries` is the journal feed (`Ledger.Entries`,
`internal/ledger/feed.go`): every journal entry in sequence order, as the
journal holds it (sequence, time, kind, transfer, lines with their posted
and pending amounts, and the rate or new timeout where the entry has one).
A consumer keeps the sequence of the last entry it processed and asks for
`after_seq=` that; sequences start at 1, are dense and never reused, so the
consumer resumes exactly where it stopped, after a restart of either side.
The position is a plain number rather than a signed cursor: it is the same
number every entry, statement line and `as_of_seq` carries, and a consumer
may change its filters when it resumes. An `after_seq` past the head is
refused, which tells a consumer pointed at the wrong ledger, or at a copy
restored from before its position, that it is ahead of the data.

Filters are `account=` (entries with a line on that account), `kind=` (a
comma-separated list of entry kinds) and `currency=` (entries in that
currency: an entry of a transfer in it, or of a conversion that has it as
its other currency); an entry must match all of them. A hold extension has
no lines, so it matches no account filter, and it is in its transfer's
currencies.

The journal is append-only and an entry never changes once it is committed,
which is what the invariant checker already relies on to read the journal
prefix without a lock. A feed request takes the read lock only to note the
journal slice (and, with an account filter, the account's history rows,
also append-only), releases it, and scans, filters and encodes with no lock
held; a currency filter that meets a hold extension looks up its
transfer's other currency under the read lock, an O(1) map read. A feed
reader therefore never holds up a commit, however large its pages or slow
its connection, and a commit never changes a page being read.
`TestEntriesDoNotBlockCommits` commits a transfer at every entry the feed
examines and fails if one has to wait.

With an account filter the walk reads only that account's history rows,
so it costs the account's entries, not the journal's. Other filters scan
the journal from `after_seq`; one request examines at most
`max(64 × limit, 65,536)` entries, and when that budget runs out the page
comes back short, possibly empty. The response's `next_after_seq` is the
last sequence the page examined, not the last one it returned: an entry
that did not match will never match, so resuming from there skips nothing
and returns nothing twice. A page that fills stops at its last entry when
another match follows; one that runs out of matches reports the head it
read, so a filtered consumer polling at the tail does not rescan the same
entries. `has_more` is `next_after_seq < head_seq`: the feed has entries it
has not examined yet, and the consumer should ask again at once rather than
wait. `limit` is 1 to 1,000 (default 100).

The feed is served from the journal in memory, not by reading segment
files. The log is a command log, so a segment holds commands rather than
entries, and segments behind the oldest kept snapshot are deleted; the
journal is rebuilt from the snapshot and the segments after it at startup
and holds every entry since sequence 1, so the feed serves the whole
history after segments are dropped (`TestEntriesAfterSegmentsDropped`).

The reference-model test walks the feed every round, with filters on every
kind, each currency and a sample of accounts, from the start and from a
random sequence, with page sizes that change from page to page, and
requires each walk to equal the model's own journal filtered the same way,
entry for entry and line for line. `TestEntriesFollowConcurrentWrites` and
`TestEntriesFollowOverHTTP` follow the feed while clients write and require
every entry exactly once, in order. On the 4-vCPU 2.1 GHz Xeon VM with
200,000 entries among 1,000 accounts (`BenchmarkEntries`), a page of 100
takes about 14 µs unfiltered, 12 µs for one account's entries and 90 µs
for a kind that is one entry in a hundred.

### The live entry stream

`GET /v1/entries/stream` (`internal/api/stream.go`) serves the same feed as
Server-Sent Events, with the same `account=`, `kind=`, `currency=`,
`alerts=` and `after_seq=` parameters (no `limit` or `cursor`). Each journal entry is one
event:

```text
id: 42
event: entry
data: {"seq":42,"kind":"posted","transfer_id":"tr_...","lines":[...]}
```

The event's id is the entry's sequence, so an `EventSource` that loses its
connection reconnects with `Last-Event-ID: 42` and the stream resumes right
after it. A reconnect repeats the original URL, so `Last-Event-ID` wins over
the `after_seq` in it. Nothing is skipped and nothing is sent twice by the
server; a consumer that had received an event but not finished processing
it when it dropped sees it again only if it resumes from an older id, which
is the at-least-once a consumer gets from storing its position after
processing. The stream opens with `retry: 2000`, asking clients to wait two
seconds before reconnecting. A `Last-Event-ID` or `after_seq` past the head
is refused with 400 before the stream starts, like the paged feed.

A stream does not queue entries for its consumer and the writer never does
any work per stream. The journal is append-only and in memory, so a stream
keeps only its position and reads the next page of the feed itself, up to
256 entries, with the state lock held only to note the journal's length.
When a page reaches the head, the stream waits on `Ledger.EntriesGrown`: a
channel the writer closes after publishing a commit that appended entries.
The channel exists only while someone waits, so a commit with no stream
open allocates nothing, and one close wakes every waiting stream. A stream
takes the channel before reading a page, so an entry committed between the
read and the wait still wakes it (`TestEntriesGrown`).

An idle stream sends a heartbeat every 15 seconds
(`api.Config.StreamHeartbeat`), which keeps proxies from closing the
connection and tells the consumer how far the stream has looked:

```text
event: heartbeat
id: 57
data: {"head_seq":57}
```

Its id is the stream's position, not the last entry sent: entries in
between did not match the filter and never will, so a consumer that
resumes from it does not rescan them. An `EventSource` records the id
without needing a listener for `heartbeat` events.

Each connection has one buffer, which holds at most one page of events, and
each write of it gets its own deadline, 10 seconds by default
(`api.Config.StreamWriteTimeout`); the server's `WriteTimeout`, meant for
one response, does not end a stream. A consumer that stops reading fills its
TCP window, the write misses its deadline, and the server closes the
connection, counts it in `ledgerd_entry_stream_slow_disconnects_total` and
logs it; the consumer reconnects with `Last-Event-ID` once it is ready. The
number of open streams is capped at 1,024 (`api.Config.MaxStreams`), and a
stream past the cap is refused with 503 `unavailable` and counted in
`ledgerd_entry_stream_refused_total`. `ledgerd_entry_streams` is the number
open and `ledgerd_entry_stream_events_total` the entries sent. On shutdown,
`http.Server.Shutdown` waits for handlers, so the server registers
`Server.CloseStreams` with `RegisterOnShutdown`: every stream ends at once
and new ones are refused with 503, and clients resume from the restarted
server with their last id.

`TestEntryStreamDeliversAndResumes` reads 300 entries of history across
pages of the stream, then live entries as they commit, then reconnects with
`Last-Event-ID` after commits made while disconnected and requires the
sequences to continue with no gap or repeat, with and without filters.
`TestEntryStreamFollowsConcurrentWrites` has three consumers follow 4
concurrent writers, one of them dropping after 50 entries and resuming,
and requires each to see every entry once and in order, and the filtered
one to see exactly what the paged feed returns.
`TestEntryStreamHeartbeatCarriesPosition` checks that a stream nothing
matches hears only heartbeats whose ids follow the head, and that resuming
from one returns the next match. `TestEntryStreamDisconnectsSlowConsumers`
opens a stream on a socket that never reads, with 4 KiB socket buffers and
4,000 entries to send, and requires the server to close it within the write
timeout and free its slot for a consumer that keeps up; removing the
per-write deadline makes it fail. `TestEntryStreamUnderServerTimeoutsAndShutdown`
keeps a stream open for a second past a 200 ms read and write timeout and
then requires `Shutdown` to end it and return. On the 4-vCPU 2.1 GHz Xeon
VM (`BenchmarkEntryStream`), one consumer catches up on 49,140 entries over
HTTP at about 290,000 entries a second, JSON decoding on the client
included, and a transfer's round trip from its request to its event
arriving on a stream waiting at the head, fsync included, takes about
0.4 ms.

### Signed webhooks

A webhook endpoint is a URL that ledgerd POSTs journal entries to, in
sequence order, until the receiver answers 2xx. It is registered with
`POST /v1/webhooks` under an ID the client picks, with the feed's filters
(`account`, `kinds`, `currency`) and alert subscription (`alerts`,
`alert_monitor`, `alert_account`, see [balance monitors](#balance-monitors)),
a `max_batch` of 1 to 1,000 entries per
delivery (default 100) and an optional `after_seq`: by default delivery
starts at the journal head, so only new entries are sent; 0 sends the whole
journal. At most 4,096 endpoints exist at once.

**State in the log.** An endpoint, how far delivery to it has got and its
dead letters are ledger state, changed only by logged commands, exactly as
balances are:

| Command | Issued by | Effect |
|---|---|---|
| `create_webhook` | `POST /v1/webhooks` | registers the endpoint at its starting position |
| `delete_webhook` | `DELETE /v1/webhooks/{id}` | removes it; delivery stops |
| `webhook_progress` | the dispatcher, after a delivery | moves the position, records or clears a dead letter |
| `replay_webhook` | `POST /v1/webhooks/{id}/replay` | moves the position back, or marks dead letters for redelivery |

So the delivery position is fsynced in the same group commits as the
transfers, survives `SIGKILL` and power loss like any acknowledged command,
is carried by snapshots (format 8), dropped segments and all, and is
compared by `ledgerd verify` when it checks a snapshot against the log.
Webhook commands write no journal entries, so they change no balance,
version or feed position and wake no entry stream. They take idempotency
keys like every other write.

The position is the last journal sequence the endpoint has dealt with:
delivered, dead-lettered, or examined and not matched by its filter. Every
change gives the endpoint a new version from one counter for the whole
ledger, so a version is never reused, even by an endpoint deleted and
created again under the same ID. A `webhook_progress` names the version it
was computed from and is refused with `failed_precondition` once anything
else changed the endpoint. A delivery that was in flight when an operator
replayed or deleted the endpoint therefore can never move the position
forward over the replay: the worker reads the endpoint again and carries on
from where the replay put it.

**Delivery.** The dispatcher (`internal/webhook`) runs one goroutine per
endpoint. Each reads the feed from the endpoint's position with its filter,
up to `max_batch` entries, without the state lock (see
[following the journal](#following-the-journal)), and POSTs them as one
delivery:

```text
POST <url>
Content-Type: application/json
Ledgerd-Webhook-Id: orders.1041.1043
Ledgerd-Signature: t=1763190000,v1=5f2c...e9

{"id":"orders.1041.1043","endpoint":"orders","entries":[{"seq":1041,...},{"seq":1042,...},{"seq":1043,...}]}
```

The signature is HMAC-SHA256, keyed with the endpoint's secret, over the
Unix timestamp, a full stop and the raw body, as Stripe signs its
webhooks. A receiver recomputes it in constant time and rejects a timestamp
more than five minutes from its clock, so a captured delivery cannot be
replayed later (`webhook.Verify` does both, and accepts several `v1` values
so a receiver keeps working while a secret is rotated). The secret is 24 to
256 printable characters; one is generated (`whsec_` and 32 random bytes)
when the client gives none. It is returned on creation and when the
endpoint is read by ID, never in listings or logs. It is stored in the log
and snapshots as given; encrypting data at rest is later work in the plan.
The delivery ID is the endpoint and the first and last sequence, so every
attempt at the same entries carries the same ID.

Only after a 2xx does the worker log `webhook_progress` with the new
position. A crash, a lost response, a storage error or a refused progress
command means the same entries are sent again; nothing is ever skipped.
Delivery is therefore at least once and, per endpoint, in sequence order;
a receiver that must not apply an entry twice keeps the highest sequence it
has applied and ignores entries at or below it (a replay, flagged `"replay":
true`, is the one deliberate exception, handled by the example receiver
below). A filtered endpoint whose filter
matches nothing still has its position logged once its scan runs 4,096
entries ahead, so a restart does not rescan a long unmatched stretch.

**Retries and dead letters.** Any answer but 2xx, a redirect, a connection
error or an attempt over `LEDGERD_WEBHOOK_TIMEOUT` (10 s) is a failure. The
next attempt waits `LEDGERD_WEBHOOK_BACKOFF` (1 s) doubled for each failure
so far, capped at `LEDGERD_WEBHOOK_BACKOFF_MAX` (1 h), with the lower half
jittered so endpoints that failed together do not retry together. After
`LEDGERD_WEBHOOK_MAX_ATTEMPTS` (20, about nine hours) the delivery becomes a
dead letter: its range of sequences, entry count, attempts, last error and
time, logged in the same `webhook_progress` that moves the position past
it, and the worker carries on with the next entries. Attempts are counted
in memory, so a restart gives a failing delivery a fresh set. An endpoint
holds at most 1,000 dead letters; with that many, the next failed delivery
is not dead-lettered but retried at the longest delay, so nothing is
dropped while an operator looks.

**Replay.** `POST /v1/webhooks/{id}/replay` takes one of `after_seq`
(move the position back, never forward, so everything after it is
delivered again), `dead_letters` (a list of IDs) or `all_dead_letters`. A
marked dead letter is redelivered, with the endpoint's filter over its
range, which the append-only journal still holds unchanged, before the
worker carries on from its position. Accepted, it is removed; refused
every attempt, it stays with its attempts added and is no longer marked.

**Cost.** The writer does nothing per endpoint: workers read the journal
themselves and wait on `EntriesGrown` at the head and on a second wake-up,
`WebhooksChanged`, that the writer closes after a commit that changes an
endpoint, at no cost while nobody waits. An idle endpoint is a goroutine
and its endpoint record. A delivery costs one HTTP request and one small
log record, which shares its fsync with whatever else is committing.

`internal/webhook` tests every behaviour against real HTTP receivers that
verify each signature: 100 transfers from 4 concurrent writers arrive
exactly once and in order, at an endpoint delivering from the start and
one from the head; a filtered endpoint skips 4,596 unmatched entries and
logs its position past them; a 500, a 302 and a 429 are retried with
growing delays under the same delivery ID; a timed-out attempt and an
unreachable endpoint fail and dead-letter with their errors; a dead letter
survives a restart, a failed replay adds its attempts and a successful one
removes it; a replay made while a delivery is blocked in the receiver wins
over that delivery's progress; positions survive restarts and snapshots
while the receiver is down and no entry is delivered twice; when the
receiver accepted but the disk failed before the position was logged, the
entries are sent again after the restart; 1,003 failing deliveries fill
the dead-letter list and the rest are held, not dropped, until the receiver
recovers. In `internal/ledger` the snapshot round trip, every-byte cut and
bit-flip tests include endpoints with filters, dead letters in each state
and keyed results, and `ledgerd verify` reports a snapshot whose endpoints
differ from the log.

**Delivery under crashes and network faults.**
`TestWebhookDeliveryUnderKillNineAndNetworkFaults` (`cmd/ledgerd`) runs
the real binary with four endpoints: everything in batches of 40, one
account's entries, hold entries only, and everything one entry per
delivery. Each receiver sits behind a faulty network: while faults are on,
each request meets one with probability 0.35: a 503 before the body is
read, a TCP reset before or partway through the body, a delivery read in
full and then cut off without an answer, or an answer that comes after the
1 s `LEDGERD_WEBHOOK_TIMEOUT`. Receivers also stop listening for 50 to 250
ms at a time, so the sender meets connection refused. Four clients write
transfers, holds, posts, voids and reversals while the server is killed
with `SIGKILL` three times, each time once every receiver has had new
deliveries in that round, and once while one receiver is down so the
restarted server must keep retrying until it returns. After the last
restart the faults stop and every endpoint's position must reach the last
entry its filter matches. Every delivery a receiver read is then held
against the journal feed with the same filter:

- every signature verifies, and a delivery ID always carries the same
  entries;
- every matching entry arrived at least once, nothing else arrived, and
  each arrived entry is identical to the journal's, so no delivered entry
  was lost by a kill;
- each delivery is a run of consecutive matching entries that starts no
  later than just after the furthest entry already received, so no entry
  ever arrives before one that precedes it;
- no endpoint has dead letters, every acknowledged request replays after
  each restart, and the stopped directory verifies as sound.

A run makes about 6,000 requests, about 320 of them faulty (most requests
are the one-entry endpoint catching up after the faults stop), and
receivers see a few hundred entries more than once; a few of those had
been answered 200 before a kill landed ahead of the logged position. Three
deliberately broken dispatchers each fail with the skipped entries named:
one that treats a 503 as delivered, one that logs one entry past what it
delivered, and one that resumes from the head instead of its logged
position after a restart. The test takes about 6 s, or 12 to 14 s under
`-race`.

**The example receiver.** `examples/webhook` shows the receiving side in
standard-library Go alone, so the code can be lifted into any service. It
verifies the signature before parsing the body (a wrong secret, a tampered
body, a missing header and a timestamp more than `-tolerance`, five
minutes, from its clock are each a 401), checks that the `Ledgerd-Webhook-Id`
header names the body's delivery, and accepts several `-secret` values
during a rotation. It records what it has applied in an append-only NDJSON
file of the entries themselves, the format of the feed and the export:

1. the entries of a delivery whose sequences it does not hold are
   compacted to one line each and appended in one write;
2. the file is fsynced, and only then are those sequences counted as held
   and the delivery answered 200; a failed write is truncated away and
   answered 500 so the server retries, and a failed fsync stops the
   process, since what reached the disk is then unknown;
3. on start it reads the file back into the set of held sequences. A last
   line without its newline or that is not an entry was cut short by a
   crash before its fsync, so it was never answered and will be sent again:
   it is truncated away. Damage anywhere else, or a sequence held twice,
   stops the receiver rather than being guessed at.

Within an endpoint entries arrive in order, so skipping every entry at or
below the highest applied would be enough for ordinary deliveries. A
replayed dead letter breaks that: it comes after later entries, and may
hold entries the receiver applied when its answer was lost. Keeping the
set of held sequences (8 bytes each here; a unique key in a real service's
database) covers both, and a real service applies the entry and records
its sequence in one transaction instead of a file.

`TestWebhookExampleReceiverAcrossCrashes` (`cmd/ledgerd`) builds the
example and runs it as a separate process receiving from the real binary
(`max_batch` 25, `LEDGERD_WEBHOOK_MAX_ATTEMPTS=4`) while three writers post
transfers. In each of three rounds the receiver is killed with `SIGKILL`
after applying at least 100 new entries, so deliveries are in flight, and
kept down until the server has dead-lettered a delivery; it is restarted on
its file, forged deliveries are sent to it, and once it has applied 100
more the server is killed with `SIGKILL` too. After a last restart the
endpoint must reach the head, the dead letters are replayed until none is
left, and the file is held against the feed: every journal entry exactly
once, each identical to the feed's, and in sequence order apart from
entries inside a replayed dead letter's range. Then a replay with
`after_seq` 0 sends the whole journal again as ordinary deliveries: the
receiver must report every entry as a duplicate, apply none, and leave its
file byte for byte unchanged. Every refusal it logged must be one of the
16 forged deliveries, all 401, and a SIGTERM must stop it cleanly with the
journal's entry count. A receiver that does not skip duplicates fails at
its next start (an entry held twice), and one that skips everything at or
below its highest sequence, replays included, loses the dead letters'
entries. The test takes about 1 s, 5 s under `-race`. The example's own
tests check its verifier against `webhook.Sign` and `webhook.Verify` for
18 headers, apply overlapping, repeated and replayed deliveries once, cut
four kinds of torn last line, and refuse to open three kinds of damaged
file.

### Exporting a period

`GET /v1/export?from=&to=&format=` writes every journal entry whose time is
in `[from, to)` (either end open) as one file, NDJSON or CSV, for loading
into a warehouse or handing to an auditor. Three properties matter: the
file never sits in memory, it never holds up a commit, and the receiver
can tell that it is whole and came from this ledger.

**Streaming.** The handler takes a `ledger.Journal`, the journal slice as
of the head, under the read lock: O(1), the same trick as the feed. Every
entry up to that head is immutable, so the walk holds no lock at all. Each
matching entry is encoded into one small buffer, hashed and passed to a
64 KiB `bufio.Writer` over the connection; nothing is kept per entry. In
`internal/export`, `TestExportMemoryIsFlat` exports 400,000 entries (110
MiB of NDJSON, 85 MiB of CSV) while forcing a GC every 16 MiB and the live
heap grows by at most 9 KiB. The server's write timeout covers a whole
response, so like the live stream every buffer write gets its own deadline
(`StreamWriteTimeout`); a client that stops reading is disconnected,
counted in `ledgerd_exports_failed_total`, and its file has no manifest.
Entry times come from the wall clock, which may step back, so the period is
a filter over the journal in sequence order, not a binary search. At most 4
exports run at once (429 `resource_exhausted` beyond that), since each
scans the journal.

One cost to know: an export pins the journal's backing array as of its
start. When the journal grows past its capacity during a long export, the
old array stays alive until the export ends, as it does for a feed page.
That goes away when state moves to disk (#37).

**Formats.** NDJSON lines are the feed's entry JSON byte for byte. CSV has a
header and one row per entry line, `seq,time,kind,transfer_id,
entry_currency,line,account,direction,currency,posted,pending,expires_at,
fx_base,fx_quote,fx_rate,fx_source,fx_quoted_at,effective_at,value_date,
adjusted_from`; an entry with two lines
is two rows with the same `seq` and `line` 0 and 1, and an
`extend_pending` entry, which has no lines, is one row with the line
columns empty. The three date columns are empty for an entry whose dates
are the defaults (effective at its time, on that time's UTC day). Times
are RFC 3339 in UTC with nanoseconds. Manifest version 2 added the date
columns; a version 1 export, whose CSV has the first 17 columns only,
still verifies, and its header must be version 1's.

**Manifest.** The last line describes the file:

```text
{"manifest":{"version":2,"format":"csv","from":"...","to":"...","head_seq":4211,
  "entries":3917,"rows":7834,"first_seq":7,"last_seq":4198,"bytes":1290412,
  "sha256":"...","checkpoints":[{"entries":65536,"seq":...,"bytes":...,"sha256":"..."}],
  "created_at":"...","key_id":"c32de43a3701c641"},"signature":"<base64>"}
```

In CSV the line starts with `#ledgerd-export `, so CSV readers that skip `#`
comments (Go's `csv.Reader.Comment`, pandas' `comment=`) read only the
rows. `sha256` is the SHA-256 of every byte before the manifest line, and
each checkpoint is the SHA-256 of the prefix up to the end of its entry,
every 65,536 entries; `hash.Hash.Sum` does not disturb the running state,
so checkpoints cost one finalisation each. `head_seq` pins what the file
claims: every entry up to that head whose time is in the period, so two
exports of a closed period agree unless the clock stepped back.

**Signature.** The manifest is signed with Ed25519 over the bytes
`ledgerd export manifest v1\0` followed by the manifest object exactly as
written; the verifier keeps those bytes rather than re-encoding them. A
public key, not an HMAC, because the people who check an export (an
auditor, a warehouse loader) should not be able to make one. The key is
`LEDGERD_EXPORT_KEY` (a 32-byte seed in base64) when set, else
`<data>/export.key`, made with mode 0600 on first start (temporary file,
fsync, rename, directory fsync) so it survives restarts and travels with a
copied data directory, else a random key that lasts until exit for an
in-memory ledger. The server logs the public key at startup and serves it
at `GET /v1/export/key`; `key_id` is the first 8 bytes of its SHA-256.

**Checking a file.** `ledgerd verify-export [-key K | -key-file F] [-json]
file` (or `export.Verify`) reads the file once with bounded memory and
checks the hashes and checkpoints, the counts and sequence range, that
entries rise in sequence order to at most `head_seq`, that CSV rows of one
entry carry consecutive line numbers, that every entry time is in the
period, that nothing follows the manifest, and the signature against the
trusted key. Exit 0 is verified; 1 is damaged (cut short, edited, not an
export, or a bad signature), with the first checkpoint that disagrees
narrowing where; 2 is intact but unchecked, because without a trusted key
anyone could have written a matching manifest; 3 is could not run.

Measured on a 4 vCPU 2.1 GHz Xeon VM (`BenchmarkExport`,
`BenchmarkVerify`, 100,000 entries in the mix above): writing runs at
about 640,000 entries/s (185 MB/s) as NDJSON and 690,000 entries/s (154
MB/s) as CSV, and verifying at about 370,000 entries/s (106 MB/s) for
NDJSON and 147,000 entries/s (32 MB/s) for CSV.

### Balance monitors

A balance monitor watches one account's `posted`, `pending` or `available`
balance (signed in the account's normal-balance sense, as the account shows
it) against a value with `less_than`, `less_than_or_equals`, `equals`,
`not_equals`, `greater_than_or_equals` or `greater_than`, the conditions
Modern Treasury's ledger balance monitors offer. Each time a journal entry
makes the condition true it raises a `triggered` balance alert, and each
time an entry makes it false again a `cleared` one. Alerts mark crossings,
not states: creating a monitor whose condition already holds records
`condition_met: true` and raises nothing, and a balance that stays below a
threshold raises one alert, not one per entry.

| Command | Issued by | Effect |
|---|---|---|
| `create_monitor` | `POST /v1/balance-monitors` | starts watching from the next journal entry, with the condition's current state |
| `delete_monitor` | `DELETE /v1/balance-monitors/{id}` | stops watching; its alerts stay in the feed |

**Derived as commits apply.** Monitors are ledger state and change only
through those logged commands. Alerts are not logged at all: `txn.commit`
derives them under the write lock from the entries it is publishing. It
walks the batch's history rows (one per journal line, in sequence order,
each with the account's balance right after its entry) and evaluates the
monitors on the row's account, in ID order, against that balance. A
monitor whose state flips is changed in place under the write lock
(readers copy it under the read lock) and an alert is appended to an
append-only list. A group commit can hold several commands,
so each monitor change carries the sequence the next entry would have had
when its command ran, and commit applies it between exactly those entries:
a monitor created halfway through a group commit does not see the entries
before it, and one deleted halfway does not see those after. Replay runs
one record per transaction and so produces the same alerts in the same
order; `TestMonitorChangesApplyBetweenTheEntriesOfACommit` runs the same
commands both ways and compares. Evaluating per row means a batch that
takes an account below a threshold and back raises both alerts, one per
entry. Each account's monitors are kept in a slice in ID order next to
the account map, so an account without monitors costs one map lookup per
line and one with 1,000 costs 1,000 comparisons.

**What an alert costs.** A stored alert is 24 bytes: a pointer to its
monitor's definition (one per `create_monitor`, shared by the monitor and
all its alerts), the entry's sequence, the index of the line, and the
direction. Everything else the feed shows, the time, transfer, currency
and balance, is read back from the journal entry and the account's history
row for that line, which the ledger keeps anyway. A crossing allocates
nothing beyond its share of the list's growth. `BenchmarkMonitorFanout`
(4 vCPU 2.1 GHz Xeon VM, in memory) commits one transfer at a time on an
account with no monitors, with 1,000 monitors none of which cross, and with
1,000 that all cross on every transfer:

| Monitors on the account | Alerts per transfer | Time per transfer | Allocations | Bytes |
|---|---|---|---|---|
| 0 | 0 | 17 to 22 µs | 27 | 4.0 KB |
| 1,000, none crossing | 0 | 24 to 26 µs | 27 | 4.0 KB |
| 1,000, all crossing | 1,000 | 83 to 263 µs (83 to 263 ns per alert) | 27 | 127 KB |

The spread in the last row is the garbage collector scanning the growing
alert list. `BenchmarkAlertFeedPage` reads one page of 1,000 alerts in
about 150 µs (150 ns per alert, 3 allocations). A first version stored each
alert fully expanded (about 240 bytes) and made a new monitor version per
crossing; the all-crossing case then ran out of memory at 20,000 transfers
(20 million alerts) and made 1,027 allocations per transfer.

**The alert feed.** `GET /v1/balance-alerts?after_seq=&monitor=&account=&limit=`
pages through alerts by their own sequence number exactly as the journal
feed pages through entries: `next_after_seq` is the last alert the page
examined, `has_more` and `head_seq` say whether more were already raised.
The list is append-only and alerts never change, so a request takes the read
lock only to note its length and scans with no lock held. Each alert carries
the monitor, its condition, the account and currency, `event`, the
`entry_seq` and `transfer_id` that crossed it and the account's full balance
after that entry, so it can be acted on without another read and lined up
with the journal feed. `monitor_from_seq` is the monitor's first watched
entry: a monitor deleted and created again under the same ID starts over,
and this tells the two apart.

**Alerts with their entries.** The journal feed, the live stream and webhook
endpoints can subscribe to alerts with `alerts=include` or `alerts=only`,
narrowed by `alert_monitor=` and `alert_account=`. Then every entry they
send carries, in `alerts`, the wanted alerts it raised, in the order they
were raised. `only` sends just the entries that raised one (and that the
entry filters match); `include` sends what the entry filters match and,
as well, every entry that raised one, so an endpoint filtered on one
account can still hear of crossings on another. An alert is appended in
the same commit as the entry that raised it, so a consumer's position in
the journal is its position in the alerts: a stream resumes them from
`Last-Event-ID`, and an endpoint's position, dead letters and replays
(all ranges of journal sequences) cover them with no state of their own.
The subscription is fixed when an endpoint is created and kept in
snapshots (format 10), so a replayed dead letter carries exactly the
alerts it first did.

The feed finds the entries that raised alerts by walking the alert list,
which is in journal order, next to the entries: `only` walks the alerts
alone, and `include` with an account filter merges them with the account's
history rows, so neither scans the journal. A walk that passes 1,024 alerts
of other monitors in a row hands the entry it has reached to the page,
which counts it against its scan budget, so a page stays bounded however
many alerts it skips. Nothing is copied per subscriber; an alert is
expanded from its 24 bytes only when a page carries it.
`TestEntriesWithAlertsMatchBruteForce` checks pages against a brute-force
answer for every mode and a spread of filters, page sizes, budgets and
yields over random workloads with monitors created and deleted along the
way, and `TestAlertsRideWithTheirEntries` delivers to real receivers
across a dead letter, its replay, a full replay and a restart.

`BenchmarkAlertFanout` (4 vCPU 2.1 GHz Xeon VM, in memory, receiver on
the same machine) commits one entry that crosses a monitor and waits until
every endpoint subscribed to the account's alerts has accepted it over
HTTP, signed, and logged its position:

| Subscribers | Deliveries per second | Per delivery | Allocations per delivery | Until all have it, p50 / p99 | The crossing's commit, p50 |
|---|---|---|---|---|---|
| 1 | 3,700 to 8,700 | 115 to 270 µs | 167 (17 KB) | 0.07 to 0.13 ms / 0.5 to 4.3 ms | 10 to 16 µs |
| 100 | 22,000 to 24,000 | 41 to 45 µs | 147 (13 KB) | 3.6 to 4.1 ms / 10 ms | 52 to 59 µs |
| 1,000 | 25,000 to 27,000 | 37 to 40 µs | 141 (13.5 KB) | 36 ms / 68 to 98 ms | 3.2 ms |

Nearly all of a delivery is the HTTP round trip, the JSON encoding and the
signature; reading the feed is a small part. The commit of the next
crossing waits behind the 1,000 `webhook_progress` commands that the
previous one's deliveries log through the same writer, which is why its
p50 rises to 3.2 ms with 1,000 subscribers; positions are still logged
one per delivery.

**Recovery and checks.** Snapshots (format 9) carry monitors and alerts, and
`ledgerd verify` compares both with what replaying the log produces. The
invariant checker checks that every alert sits on a line of its monitor's
account, that its direction agrees with the balance the account's history
holds after that line, the alternation and each monitor's state (item 10
[below](#what-the-invariant-checker-proves)). Commits that create, delete
or cross monitors during a check save a copy of what they change into the
frozen view, as they do for accounts, so freezing stays O(1); the checker
copies the monitor map once under the read lock. `TestAlertsMatchTheJournal`
derives the expected alerts from nothing but the journal (folding each
account's lines and evaluating every monitor after each entry) for the
reference model's random workloads, with 27 monitors over every field and
operator, and requires exactly the ledger's list, field for field, after a
restart from the log and from a snapshot. Those monitors also run through
the reference-model, power-cut and snapshot-plus-tail tests, where the
checker and the snapshot-versus-replay comparison cover them.

## Matching a bank statement

`POST /v1/accounts/{id}/reconcile` takes a CSV statement
(`external_id,date,amount,currency,reference`) and matches it against the
account's posted movements. Amounts are decimals in major units, signed so a
positive amount raises the account's normal balance, parsed exactly with the
currency's exponent (more decimals than the currency has is an error, never a
rounding). The parser is bounded (4 MiB, 10,000 lines, field lengths) and
fuzzed: anything it accepts must survive a format-and-parse round trip.
A bank's ISO 20022 camt.053 file is accepted too; see
[camt.053 statements](#camt053-statements) below.

Matching runs in four passes:

1. By reference: a line whose reference equals a movement's reference is the
   same transaction. This pass runs in three rounds over the lines: first
   every line takes a free movement with its reference and exactly its
   amount (`reference`); then a line left over may take a *batch* of two or
   more free movements with its reference that sum to it
   (`reference_batch`); only then is a line with its reference on a
   movement of another amount reported as an *amount mismatch* rather than
   as two unrelated breaks. The rounds keep a batch from taking a movement
   that another line matches exactly. Movements are indexed by reference
   and by reference and amount, and the rounds take from the front of
   those lists or move a cursor along them, so 10,000 lines against
   100,000 movements under one reference take about 70 ms rather than 2
   seconds, and four times the input takes about four times as long
   (`TestReferenceMatchingScales`).
2. By amount and date: remaining lines, in date order, take the earliest free
   movement with the same amount whose date is within `window_days` (default
   3, for settlement lag) before or after. For this interval structure the
   greedy choice matches as many lines as any assignment can; a test compares
   it with a maximum bipartite matching on random inputs, with and without a
   tolerance, so batches and near-matches never cost an exact match. A
   union-find "next free" index per amount keeps the pass near-linear when
   thousands of movements share an amount.
3. Batches by amount and date: a remaining line, in date order, may take a
   batch of two or more free movements dated within the window whose
   amounts sum to it (`amount_date_batch`): a payout batch, a card
   settlement or a sweep that the bank shows as one line. A union-find
   "next free" index over movements in date order skips the ones earlier
   batches took.
4. Near-matches by amount and date: with a tolerance, a remaining line may
   take a free movement within the window whose amount is within the
   tolerance of its own (`amount_date_near`). Pass 1 likewise tries a
   near-match by reference (`reference_near`) before it reports an amount
   mismatch. See [near-matches](#near-matches-within-a-tolerance) below.

A batch's candidates are the free movements with the line's sign and no
larger than it. If they sum to the line all together they are the batch (up
to 1,000 movements; no other set can then sum to it, since every amount is
positive). Otherwise, if there are at most 256 candidates, a depth-first
subset-sum search runs over them, largest first, cutting a branch when the
movements left cannot reach the amount and never trying the same amount
twice at one depth, so each distinct set of amounts is visited once.

A batch is proposed only when it is the *only* set of candidates that sums
to the line. Among a few hundred movements of assorted amounts some subset
hits almost any total by coincidence, and a wrong batch is worse than a
break: it hides the real one and takes movements from other lines. So the
search goes on past the first solution, and a line with a second one, or
whose batch could swap a movement for another of the same amount, stays a
break and is counted in the summary's `batch_ambiguous`. A random test
checks the search against an exhaustive count of subsets on small sets: it
finds a batch exactly when one subset sums to the line and reports
ambiguity exactly when more than one does. In practice a payout batch
matches by reference, where the candidates are only the transfers that
carry the payout's reference; amount and date alone settle sparse windows,
such as a weekly sweep of a few movements.

Subset sum is NP-complete, so the search is bounded by work rather than by
the inputs being kind: a step is a scanned candidate or a search node, a
line may spend 50,000 and a whole reconciliation 2,000,000. A line whose
search runs out of steps, or has more than 256 candidates (scanning stops
at 1,001, more than any batch can hold), stays a break
and is counted in `batch_searches_cut`. The cost of a hostile statement is
therefore fixed, and the result does not depend on the machine or on time:
the same statement and movements give the same report whatever order they
arrive in (tested by shuffling). Measured on one core of a 2.1 GHz Xeon:
10,000 lines, none matchable, against 100,000 movements in their window
take 60 to 80 ms (`TestBatchWorstCase`), and against 256 movements no subset of
which reaches any line, so that every line exhausts its steps until the
total runs out, 11 ms (`BenchmarkBatchWorstCase`). A month of 500
interleaved payouts of 20 movements each among 10,000 movements takes 7 ms
(`BenchmarkPayoutBatches`): the 250 with a reference all match the 20
transfers they pay, and the 250 without one, which share their window with
hundreds of movements, are left as breaks rather than matched by
coincidence. The ordinary `BenchmarkReconcile` (5,000 lines, no batches)
is unchanged at 9 to 10 ms.

A batch match lists its movements as `postings`, in journal order, with
`days_apart` the furthest of them from the line and no single
`transfer_id` or `seq`; the summary counts `batch_matches`.

### Near-matches within a tolerance

Card fees, rounding and FX spreads make a bank line differ a little from
the movement it settles, and exact matching reports each one as an amount
mismatch or as two breaks. `tolerance=` (an amount in the account's
currency, such as `0.05`) and `tolerance_pct=` (a percentage of the
statement line, at most 10 with at most two decimals, such as `0.25`) set
a run's tolerance. With both, the larger applies to each line: a line of
amount *a* may differ from its movement by up to max(`tolerance`,
|*a*| × `tolerance_pct` / 100), rounded down to a minor unit and computed
exactly in 128 bits (`money.Tolerance`, the one rule the matcher and the
ledger's check share). The report and a saved run carry `tolerance` in
minor units and `tolerance_bp` in basis points.

Only lines and movements still open after the exact rounds and batches are
considered, so a tolerance never takes a movement some line matches
exactly or a batch needs, and without one nothing changes. A candidate
moves the line's way (never across zero, and a zero movement moves neither
way) and is within the tolerance: by reference, a free movement with the
line's reference at any date, tried before amount mismatches are reported;
by amount and date, a free movement within the window, tried after
batches.

A near-match is proposed only when the line and the movement are each
other's only candidate. Choosing the nearest movement looks natural but is
wrong too often: under a percentage tolerance the number of unrelated
movements within reach of a line grows with the line's amount, and among
5,000 settlements in a month with a 0.5% tolerance each line has about six,
so a fee of up to 0.49% cannot be told from coincidence. Picking the
nearest paired 73% of lines with another settlement's movement
(`BenchmarkNearMatches/fees`, measured while designing this); the rule
pairs 247 lines, leaves the other 4,619 as breaks counted in
`near_ambiguous`, and gets 12 wrong (coincidental exact amounts included).
With a 2-cent rounding tolerance the same month matches 4,878 lines near,
leaves 101 open and pairs 19 wrongly (`BenchmarkNearMatches/rounding`),
so a tolerance should be as tight as the fee schedule allows.
Each pass decides over the state at its start, so the order of the lines
does not matter, and one round is enough: a pair that are each other's
only candidate can be taken without changing anything for any other line
or movement. A random test checks, against brute force over every line and
movement, that each near-match is valid and that no such pair is left
among the open lines and free movements, and that shuffling the inputs
does not change the report.

Free movements and open lines are each indexed by amount (sorted groups,
by date within a group, with union-find "next untaken" indexes), so a line
finds up to two candidates and a movement a rival line by scanning only
the amounts in reach. From the movement's side, a line of amount *l* can
reach a movement *m* only if |*l* - *m*| ≤ max(`tolerance`, |*m*| × bp /
(10,000 - bp)), which bounds the scan. A step is a probed amount or an
examined movement or line; a search may spend 10,000 steps and a
reconciliation 1,000,000, and a line whose search runs out stays a break
counted in `near_searches_cut`. On one core of a 2.3 GHz Xeon, 10,000 lines
against 100,000 movements under one reference, all within a 10% tolerance,
take 75 to 105 ms (each line stops at its second candidate), and the same
without references, every amount in reach but outside the window, 90 to
140 ms (every line runs out of steps; `TestNearWorstCase`). The 5,000-line
benchmarks take 21 to 26 ms against 11 to 16 ms for exact matching alone
(`BenchmarkReconcile`).

A near-match has one movement, `matched_by` `reference_near` or
`amount_date_near`, and `difference`, the line's amount minus the
movement's; the summary counts `near_matches`. Like any match it is
proposed until a reviewer confirms or reopens it.

The passes together are checked against a second, naive implementation
of these rules (`modelReconcile` in `internal/recon/model_test.go`), which
scans every line and movement for every search and tries every subset for
every batch. On 30,000 random statements mixing references, refunds, zero
amounts, payout batches, fees and clusters of repeated amounts, with and
without a tolerance, the two must give identical reports, summary counts
included (`TestMatchingAgreesWithModel`). Each report is also held to
maximum bipartite matchings: its exact matches by amount and date are as
many as any assignment of what pass 1 left allows, and its one-to-one
matches, exact and near, are no more than a maximum matching of the lines
and movements outside batches. The model found that pass 1 counted a zero
movement as moving a negative line's way, which pass 4 never did; zero now
moves neither way in both.

What is left is *missing in ledger* (statement lines) or *missing in
statement* (movements dated inside the period). Movements up to the window
outside the period are candidates for matching but are not reported as
missing. The report never changes the ledger; fixing a break is a transfer or
a reversal. Dates are UTC.

### camt.053 statements

Banks send end-of-day statements as ISO 20022 camt.053
(BankToCustomerStatement) XML. With `Content-Type: application/xml` (or
`text/xml`) the reconcile endpoint reads one with `recon.ParseCamt053`
(internal/recon/camt053.go), which accepts every version of the message
(namespace `urn:iso:std:iso:20022:tech:xsd:camt.053.001.NN`) and turns each booked entry (`Ntry`) into one statement line, the
same `Line` the CSV parser produces, so matching, tolerances, batches and
saved runs work unchanged:

| Line field | From the entry |
|---|---|
| amount | `Amt` in its `Ccy`, positive for `CRDT` (money into the account) and negative for `DBIT`; exact to the currency's minor unit, with trailing zero decimals allowed (`500.00` JPY), never rounded |
| date | booking date (`BookgDt/Dt`, or the calendar date the bank wrote in `BookgDt/DtTm`), else the value date |
| external_id | the bank's entry reference `AcctSvcrRef`, else `NtryRef`, else the `AcctSvcrRef` of its only transaction, else `entry-N` for the Nth entry of the file |
| reference | a batch entry's `NtryDtls/Btch/PmtInfId`; for one transaction its `EndToEndId`, structured creditor reference (`RmtInf/Strd/CdtrRefInf/Ref`: RF, QRR), first `RmtInf/Ustrd` line or `PmtInfId`; for several transactions the `PmtInfId` they all share; `NOTPROVIDED` and text that is not printable or longer than 128 bytes are passed over |
| row | the entry's position in the file plus one, so the first entry is row 2 as the first CSV data row is, and rows stay distinct when a file is all on one line |

A sign follows money, not debits and credits: money into the bank
account raises the balance of the ledger account that mirrors it, whichever
its normal balance. Only booked entries (`Sts` `BOOK`, or `Sts/Cd` `BOOK`
from version 08) become lines; pending (`PDNG`) and information (`INFO`)
entries are left out and counted in the response's
`camt053.skipped_entries`. A reversal (`RvslInd` true) is the opposite
indicator of the entry it reverses, so it needs no special case. A batch
booking is one line, so the payouts it settles match it as a batch by its
`PmtInfId` (`TestCamt053Batch`).

A file may hold statements for several accounts. All of them must be for
the same account unless `statement_account=` names one, by IBAN or other
identification, ignoring case and spaces; the response's
`camt053.statements` lists every statement with its account, entry and
booked counts and whether it was read.

The parser streams `encoding/xml` tokens and keeps only those fields, so
its memory beyond the file is the lines it returns. Its limits: 4 MiB and
10,000 entries as for CSV, elements nested at most 32 deep, at most 1,024
bytes of text in any element it reads, one `Document`, UTF-8 only, and no
document type declaration (so no entity is ever defined, let alone
expanded) or processing instruction. Elements of other namespaces, such as
supplementary data, are skipped whatever their names. Errors give the line
of the file and the entry number. An element the parser reads that the schema
allows once in its place (an entry's `Amt`, say) is an error if it appears
twice. 10,000 entries with transaction details (2.7 MB)
parse in 110 to 130 ms on one core of a 2.1 GHz Xeon, of which 87 ms is
`encoding/xml` tokenizing (`BenchmarkCamt053`). The tests parse samples in
the layouts of three market practices, a German DK statement
(camt.053.001.02), a Swiss Payment Standards statement with a QR-bill batch
booking (001.04) and a version 08 file with date-time bookings and two
accounts (testdata/camt053, with fictitious accounts and amounts); the
fuzz target (`FuzzCamt053`) requires that anything accepted has rows
increasing from 2 and unique external IDs and is a CSV statement the CSV
parser reads back to the same lines.

### Saved reconciliation runs

With `save=true` the report is also kept as a *run* (`id=` names it, or the
server generates `rec_` and 20 hex digits). The API logs it with a
`save_reconciliation` command holding the period, the window, the journal
head it was computed against (`as_of_seq`, read under the same lock as the
movements), and every match and break with its statement line and ledger
movements. The result is stored, not recomputed on replay: a run keeps
meaning what it meant when it was saved after the matching rules change,
and replay, snapshots (format 11; tolerances from format 12) and `ledgerd
verify` see the same runs. A run keeps its `tolerance` and `tolerance_bp`.
An `Idempotency-Key` covers the statement and the query, not the journal,
so a retry after new entries gets the original run back.

The ledger does not trust what it is given. Before accepting a run, the
writer checks that every movement it names is a posted change on the run's
account with the amount (signed in the account's normal-balance sense),
transfer and UTC date the journal has at that sequence, no later than
`as_of_seq`; that no movement or statement line appears twice; that a match's
movements sum exactly to its line and move the same way; that a
reference match joins a line to a movement of the same amount whose
transfer carries the line's reference, an amount-and-date match one of the
same amount within the window, a batch 2 to 1,000 movements in journal
order, each carrying the line's reference (`reference_batch`) or within the
window (`amount_date_batch`), a near-match one movement the line's way
whose amount differs from the line's by at least one minor unit and no
more than the run's tolerance, carrying the line's reference
(`reference_near`) or within the window (`amount_date_near`), an amount
mismatch a line and movement with one reference and different amounts, and a missing-in-statement break a
movement inside the period. A run that fails is refused with
`failed_precondition` and nothing is stored. The same check
(`reconProblem`) runs when a snapshot is loaded and in the invariant
checker, so a stored run always describes the journal truthfully, and a
command whose run would not fit in one 16 MiB log record is refused before
it is logged.

Review changes only the status of matches: `POST
/v1/reconciliations/{id}/confirm` moves proposed or reopened matches to
*confirmed*, `.../reopen` moves proposed or confirmed ones to *reopened*,
which puts the line and movement back among the open items. Each takes
`matches` (ids from 1, in the run's order) or `"all": true`, and an optional
`note` kept with each changed match along with the time. Naming a match
that already has the status asked for is `failed_precondition`; `all`
leaves such matches alone and reports how many it `changed`. A run is
never edited otherwise; reconciling again makes a new run.

Runs are immutable values. A review commits a new run value holding a new
status slice (nil while every match is proposed), so readers, snapshots and
earlier responses keep the old one without a lock, and the invariant
checker's frozen view saves the run a review replaces. `GET
/v1/reconciliations` lists runs oldest first by number, `?account=`,
`after=` and `limit=`, with `next_after` and `has_more`; listings carry
the summary (matches proposed, confirmed and reopened, breaks by kind),
and `GET /v1/reconciliations/{id}` adds every match with its status,
`days_apart`, `status_changed_at` and note, and every break. A stored
match costs about 210 bytes of heap and 57 more once its run has been
reviewed (measured on the heap of a ledger reopened with and without a
10,000-match run); at most 10,000 runs and 2,000,000 matches and breaks are
kept.

### Aging of open breaks

`GET /v1/reconciliations/breaks/aging` sorts the open breaks of every saved
run, or with `?account=` of one account's runs, into four buckets by age:
0-2, 3-7, 8-30 and 30+ (31 days and older). An item's age is whole days
from its earliest date (the statement line's booking date, the movement's
journal date, the earlier of the two for an amount mismatch) to `as_of=`,
today in UTC by default; an item dated after that day is 0 days old. Each
bucket gives the open count, the count by kind (`amount_mismatches`,
`missing_in_ledger`, `missing_in_statement`, `reopened_matches`), the
oldest date in it and a total per currency: a line's or movement's amount
without its sign, the difference for an amount mismatch, the line's amount
for a reopened match, summed in 128 bits so no total overflows.

A break is open until a later run on the same account names its statement
line (by external ID) or its movement (by sequence) again, as a match or as
a break: the newest run's verdict on an item replaces older ones, so a
break a later statement matched is closed, one found broken again counts
once, as the newer run's break, and a reopened match is open, with its line
and movements, until a later run names one of them. `TestOpenGroupsMatchDefinition`
compares this with a direct quadratic reading of the rule on random runs
that share lines and movements.

Nothing is stored for the report. Runs never change once committed (a
review commits a new run value), so the ledger keeps a summary of the open
items grouped by account, day and kind and rebuilds it, outside the
ledger's lock, only when the run pointers differ from those it was built
from. A report or a scrape then costs one pass over the groups: about 85 µs
for a ledger with 2,000,000 open breaks over 365 days, whose summary takes
280 ms and 73 MB of transient allocation to rebuild (`BenchmarkOpenGroups`).
The same summary feeds the gauge
`ledgerd_recon_open_breaks{bucket="0-2"|"3-7"|"8-30"|"30+"}`, counted as of
the clock.

### A camt.053 payout statement, end to end

Step 15 of `examples/demo.sh` reconciles a bank's camt.053 statement for an
operating account against the ledger, and `TestDemoScript` checks every
line it prints, on two runs across a restart. The ledger holds three card
sales the processor pays out together under the reference `po-...`
(120.00, 80.00 and 45.50), an estimated processing fee of 7.36 under
`fee-po-...` and a 100.00 wire to the shop. The bank's statement has five
entries:

| Entry | camt.053 | Outcome |
|---|---|---|
| 245.50 CRDT | one entry with `Btch/PmtInfId` `po-...` | `reference_batch` of the three sales |
| 7.39 DBIT | `RmtInf/Ustrd` `fee-po-...` | `reference_near` with `tolerance=0.05`: the processor rounded the fee 0.03 higher, recorded as `difference` -0.03 |
| 100.00 DBIT | `Refs/EndToEndId` of the wire | `reference` |
| 2.50 DBIT | an account charge the ledger has not booked | `missing_in_ledger` |
| 60.00 CRDT | `Sts` `PDNG` | skipped and counted in `camt053.skipped_entries` |

The run is saved (`save=true`), its three matches are confirmed with a note,
and the aging report for the account shows the charge as one open break in
the 0-2 day bucket, as does `ledgerd_recon_open_breaks{bucket="0-2"}`. The
demo then books the charge as a transfer and reconciles the same statement
again: the new run matches the charge by amount and date, and because it
names the line again the break is closed and the account has no open
breaks. Both runs, the review and the closed break survive the restart, and
`ledgerd verify` checks them offline.

## What the invariant checker proves

`GET /v1/admin/invariants` and startup both run the checker:

1. every journal entry balances in each currency, posted and pending; it
   spans at most two currencies, carries a rate exactly when it creates a
   transfer in two, for that pair, and a posted or pending one moves through
   exchange accounts what its rate says (see
   [multi-currency transfers](#multi-currency-transfers));
2. per currency, total debits equal total credits across all accounts;
3. every account's totals equal the fold of the entries that touch it, and
   its running balances and version agree with that fold;
4. no entry took an account past the balance limit in force at its
   sequence, or further past it than the account already was; every
   limit history is in journal order with known kinds and amounts; and the
   account's totals are not past its current limit beyond where its last
   entry left them;
5. every account's pending totals equal the open pending transfers' postings
   to it, and the count of open transfers matches;
6. every transfer's posted and reversed amounts agree with its postings and
   its reversals, a balancing transfer's record agrees with its two
   postings, every posting is in its account's currency, and a
   multi-currency transfer has the rate of the entry that created it;
7. every transfer's entries exist and are its own, every hold reserves on
   each posting exactly what its `pending` and `increase_pending` entries
   reserved, it was increased or extended only while open, and it expires at
   its last extension's timeout (see [changing a hold](#changing-a-hold));
8. every account's status history follows the rules (open to frozen and
   back, open or frozen to closed, never out of closed, in journal order),
   no entry touched an account while it was closed or, other than a void or
   expiry, while it was frozen, and a closed account holds nothing;
9. every webhook endpoint's position and dead letters lie within the
   journal, its version within the versions handed out, and its dead letter
   IDs increase (see [signed webhooks](#signed-webhooks));
10. every balance monitor watches an existing account and says truly
    whether its condition holds of the balance now, and its alert count and
    last alert match the alert list; every balance alert names an entry in
    journal order no earlier than its monitor's first, and a line of that
    entry on the monitor's account, says triggered exactly when its
    condition holds of the balance the account's history has after that
    line, and follows the previous alert of the same monitor with the
    opposite event (see
    [balance monitors](#balance-monitors));
11. every saved reconciliation run is numbered in order and describes the
    journal truthfully, as when it was saved: each movement it names is a
    posted change to its account with the journal's amount, transfer and
    date, nothing appears twice, every match and break is what its kind
    says, its summary counts its items, and its match statuses are valid
    (see [saved reconciliation runs](#saved-reconciliation-runs));
12. every account has as many children as name it as their parent, and
    every account in a tree has a roll-up equal to its own totals plus
    its children's roll-ups (see
    [the chart of accounts](#the-chart-of-accounts));
13. the accounting periods close later days in turn, each after its day
    ended and at a journal head no later than the newest, no entry
    recorded after a close is dated into it by value date or effective
    time, and every transfer has the dates of the entry that created it
    (see [accounting periods and value dates](#accounting-periods-and-value-dates)).
14. the scheduled transfers are numbered in the order they were made; one
    waiting or cancelled has no transfer, one failed has an error and no
    transfer, one executed names the entry that created its transfer at
    the time it ran, none ran before its time, and the count of waiting
    ones is right (see [scheduled transfers](#scheduled-transfers)).

The checker is linear in the journal size, but commits do not wait for it.
It checks a frozen, copy-on-write view of the committed state as of the
journal head when it started, and reports that head
(`checked_through_seq`). Taking the view costs O(1) under the write lock:
the journal and the list of account IDs are append-only, so their prefixes
need no copy and no lock. What a commit changes in place, an account's
totals, version, history length, status history and limit history, or which version of a transfer the map
points at, it first saves into the view, once per account or transfer, while
a check runs. Committed transfers are never modified, so saving one is
saving a pointer. The checker reads accounts and transfers through the view
in chunks of 1,024 under the shared lock and does all the folding and
comparing outside it, so a commit waits for one chunk at most. Transfers are
enumerated from the journal prefix in journal order (each is created by
exactly one entry, so a creating entry whose transfer lists another entry
first is a second creation or a wrong reference), which also checks that
the transfer map and the journal agree, without collecting or sorting
their IDs. Each account's history rows are checked in the same pass over
the journal: every line must be the next row of its account's history,
read by a cursor per account, with the running balance, limit and status
checks made there, so the history is never checked by reading the journal
at random. One check
runs at a time; the extra memory is the saved copies of what was touched
during the check, plus the per-account working set the check always needed.

On a ledger of 10 million entries over 100,000 accounts (4-vCPU 2.1 GHz
Xeon virtual machine, in memory), a full check takes 9.7 s. Single
transfers committed back to back during it took p50 15 µs, p99 274 µs and
at most 2.9 ms (p99 57 µs on an idle ledger), and 435,781 of them finished
while it ran. The previous checker held the shared lock for the whole scan,
14.8 s on the same ledger, and a transfer submitted at its start waited for
all of it (`TestCommitLatencyStaysFlatDuringAudit`, with
`LEDGERD_AUDIT_ENTRIES=10000000`; CI runs it at 200,000 entries).

## Checking the ledger against an independent model

`TestMatchesReferenceModel` runs random workloads against the real ledger:
concurrent batches of single-phase and pending transfers (with overflow-sized
amounts, wrong currencies, unknown accounts and stale preconditions mixed
in), posts, partial posts, voids, reversals, clock advances that expire
reservations, idempotent retries (including concurrent duplicates), key reuse
with different requests, and crash-restarts from a copy of the log with a
torn half-batch appended. The same workload freezes, unfreezes and closes
accounts, sets and removes overdraft and credit limits (often below what an
account already uses), opens new accounts with metadata, and puts
references and metadata on transfers and reversals.

It also sends every richer transfer the API has:

- **atomic batches** of one to three random transfers, some followed by a
  "fund, then sweep" pair whose sweep depends on the funding before it, so
  a refusal at any item must undo the transfers before it;
- **balancing transfers** with `balance_debit`, `balance_credit` or both,
  often sweeps asking for more than there is, on every combination of
  normal side and limit, posted and pending;
- **hold changes**: increases by an amount, by a scaled share of every
  posting or by random per-posting amounts (including ones that overflow),
  and extensions to 1 to 8 seconds from now, which may or may not be later
  than the current timeout;
- **conversions** between USD, EUR and JPY (so the rate rescales between
  exponents both ways) through an exchange account in each currency,
  sometimes with a fee in the base currency, rounded down or up, a few
  units off the rate, or through an account that is not an exchange
  account; and partial posts, increases and reversals of them with amounts
  scaled to keep the rate within rounding or miss it, amounts for only one
  currency, and amounts that balance in sum but not in each currency;
- **the chart of accounts**: every run starts with a USD asset tree three
  levels deep whose leaf is a contra account, a revenue and an expense
  account. Half the accounts the workload opens get a
  type, a code (some already taken), a parent (mostly one of the newest
  accounts, so trees grow, sometimes in another currency, of another type
  or not opened), and often no normal side, so the type implies it;
- **dates and periods**: a quarter of single-phase transfers and
  reversals give a value date, an effective time or both, from twelve days
  back to three ahead, half of them with `next_open_period`; and now and
  then `close_period` closes one to three more days from two weeks back,
  or tries a day already closed or today.

The model has its own rules for each: a batch runs its transfers in order
and puts its maps and journal head back if one is refused, reporting the
item; a balancing transfer moves the lesser of the request and each flagged
account's room, worked out on the normal side with an unset limit counting
as zero; an increase reserves more through the same line checks as a new
hold and is refused on a balancing hold; an extension writes an entry with
no lines and moves only the timeout; and a conversion is checked against
its own `big.Rat` arithmetic and exponent table, not the ledger's
`money` package. An account is placed by the model's own chart rules (a
free code; a parent that exists, is open, is in the same currency and of
the same type, and is less than eight levels deep; a type that implies
the normal side), and a line on an account in a tree is checked against
the roll-up of the account and of each ancestor, each summed afresh from
the subtree's totals, so a posting that would overflow an ancestor is
refused. The model dates each entry itself: refused with `period_closed`
in a closed period, or moved to the first open day keeping the date it
asked for. Returned and stored transfers are compared in full,
including posting currencies, the rate and its source and quote time, the
balancing record, the timeout, the list of entries with their sequence
numbers, the reversals and the dates.

The order the writer chose is read back from the log (every operation carries
an idempotency key, so even refusals are recorded), and a separate
single-threaded model replays the same operations in that order. The model
keeps balances as `big.Int` and shares no code with the ledger; it has its
own status and limit rules and its own journal head, and it keeps each
account's history of totals, status changes and limit changes. After every
round these must agree with the ledger:

- every result code, every returned transfer and every returned account;
- every account's balance, version, metadata, status, limits, type, code,
  parent, child count and roll-up now, and the same as of an earlier
  journal entry (a point-in-time read checked against the model's
  histories), and its limit history;
- every roll-up equals the account's own totals plus its children's
  roll-ups, all as the ledger returns them, and the model's sum of the
  subtree;
- every other round, the trial balance, the balance sheet and the income
  statement, for the whole ledger and for a random query (a period, sometimes
  open-ended or backwards; a branch, sometimes of an account never opened;
  a currency; an earlier entry; with and without zero accounts). Each
  must equal, line for line in chart order and total for total, the
  model's fold of its own journal by value date, with `big.Int` sums so
  that a total past an int64 must be refused with `overflow`. Across the
  whole ledger every currency must balance; and the trial balance of a
  closed period must read the same at the entry it closed at as now;
- every invariant;
- per currency, across all accounts, debits posted equal credits posted and
  debits pending equal credits pending, summed from what the ledger
  returns;
- the listings. Account listings are walked with every currency and
  metadata filter the workload uses, and transfer listings with a sample of
  filters by state, currency, account, reference, metadata and
  combinations, in both orders, with values nothing has among them. Pages
  change size from one to the next (1 to 1,000) and every page must be as
  of the model's head. Each walk must be exactly the model's answer, found
  by scanning its own maps: the same items in the same order, each as the
  model describes it.

The listings are what prove the secondary indexes against the model rather
than against a scan of the ledger's own state. `TestModelCatchesBrokenIndexes`
runs the workload with the indexes broken after every round the way eight
upkeep bugs would leave them (a state never moved, expiries not moved, only
the first posting indexed by account, reversal references or hold metadata
not indexed, the newest transfer left out, accounts filed under the wrong
currency, a second metadata pair dropped), compares only the listings, and
requires each one to be caught; a control run with nothing broken must come
out clean. Changing the index code itself the same way (voids left in
pending, reversals not indexed by reference) also fails the model test with
`CheckIndexes` turned off.

The test also asserts that the workload reached every outcome (each error
code including `account_frozen` and `account_closed`, each operation
including every lifecycle and limit command, batches committed and rolled
back after an earlier item, increases and extensions, balancing transfers
that moved, were cut and found no room, conversions accepted, refused off
the rate and reversed, expiries, replays, crashes), so a passing run cannot
be a vacuous one. Deliberately broken versions of the ledger fail it: the
balancing room on the wrong side, no clamp, a rollback that keeps accounts
or the open count, the rate check off or a unit too lenient, per-posting
amounts summed across currencies, an increase that does not grow the
posting, an extension that does not move the timeout or ignores a frozen
account, increases allowed on balancing holds, and a reversal that drops
the rate. The power-cut and snapshot tests use the same generator and
accounts, so all of these also cross power cuts and snapshots.

## Limits

| Limit | Value | Why |
|---|---|---|
| Postings per transfer | 64 | Bounds the work and record size of one command. |
| Preconditions per transfer | 64 | Same. |
| Metadata | 20 keys, 40-char keys, 500-char values | Stripe's per-key limits, fewer keys. |
| IDs | 64 chars, `[A-Za-z0-9][A-Za-z0-9_.:-]*` | Safe in paths and logs. |
| Reference | 128 chars | |
| Status and limit reason | 500 chars | Same as a metadata value. |
| Balance limit | 0 to 2^63-1 minor units, or none | |
| Idempotency key | 255 printable ASCII chars | Stripe's limit. |
| Idempotency retention | 24 h (1 min to 30 days) | Memory is proportional to keys in the window. |
| Pending timeout | 1 s to 30 days, default 24 h | |
| JSON body | 1 MiB, 16 MiB for a batch | Checked before decoding. |
| Batch | 8,190 transfers, and at most 16 MiB in its log record | TigerBeetle's request size; one record, one fsync. |
| Currencies per transfer | 2 | One rate per transfer; a three-way conversion is two transfers in a batch. |
| Exchange rate | positive plain decimal, 30 digits | Exact, no floats or exponents; `big.Rat` checks it. |
| Rate source | 1 to 64 chars | |
| Statement CSV | 4 MiB, 10,000 lines | |
| Statement camt.053 | 4 MiB, 10,000 entries, 32 levels of elements, 1,024 bytes of text in an element read | Streamed; no DTDs or entities. |
| Reconciliation | 4 at once, period 366 days, window 31 days, 100,000 movements | Bounds memory per request. |
| Saved reconciliation runs | 10,000 runs, 2,000,000 matches and breaks in all, one 16 MiB log record per run | Runs live in memory; a stored match is about 210 bytes. |
| Batch matches | 1,000 movements per batch; the search runs over at most 256 candidates, 50,000 steps per line and 2,000,000 per reconciliation | Subset sum is exponential; the budget fixes the worst case and keeps reports deterministic. |
| Statement page | 1,000 lines | |
| Listing page | 1,000 accounts or transfers, 8 metadata filters, max(16 × limit, 4,096) candidates scanned | Bounds the time a listing holds the read lock. |
| Log record | 16 MiB | Sized for the largest batch; validation guarantees every accepted command fits (tested). Other commands encode to under 256 KiB. |
| Group commit | 1,024 commands per fsync | |
| Balance monitors | 100,000, at most 1,000 per account; description 256 chars | Every line on an account is evaluated against each of its monitors on the writer. |
| API keys | 1,000 keys, 64 account prefixes each, key file 1 MiB | Every request compares its token with every key in constant time; a reload of 1,000 keys takes about 3 ms. |
| Rate limit | 0 (none) to 1,000,000 requests a second, burst 1 to 1,000,000; one bucket per limited key | Token buckets live in memory, one per key in the current set. |
| Request deadline | 5 s | A timed-out write may still commit; retry with the key to find out. |
| Accounts, open pending transfers, idempotency keys | No cap unless `LEDGERD_MAX_ACCOUNTS`, `LEDGERD_MAX_OPEN_TRANSFERS` or `LEDGERD_MAX_IDEMPOTENCY_KEYS` sets one (up to 2^40); accounts stop at 2^32 - 1 whatever the cap, since journal lines number them in 32 bits | Everything the ledger holds is in memory; a cap turns running out of it into a clean refusal. See [Caps on what the ledger holds](#caps-on-what-the-ledger-holds). |

### Caps on what the ledger holds

The whole ledger lives in memory, so an operator who sizes a machine needs
a way to say "no more than this" that fails one request instead of the
process. Three caps do that, each off by default:

| Variable | Counts | Checked |
|---|---|---|
| `LEDGERD_MAX_ACCOUNTS` | accounts, open or not | by the writer, when `create_account` runs |
| `LEDGERD_MAX_OPEN_TRANSFERS` | pending transfers not yet posted, voided or expired; separately, scheduled transfers not yet run or cancelled | by the writer, when a pending transfer (alone or in a batch) is created, and when a transfer is scheduled; a scheduled transfer's run is not refused at the cap, since it was counted when it was scheduled |
| `LEDGERD_MAX_IDEMPOTENCY_KEYS` | keys kept for retries, plus keyed requests still running | by `Do`, before a keyed request is queued |

A request past a cap gets **429 `resource_exhausted`** and a message naming
the cap. The writer counts against the committed state plus everything the
same group commit has already added, so 64 concurrent `create_account`
requests against a cap of 10 create exactly 10 (tested). A batch that
would open one transfer too many is refused whole, with `item` naming that
transfer, like any other refused batch item. Single-phase transfers, and
posting, voiding, increasing or extending a transfer that is already open,
are never refused by the open-transfer cap. A key already kept still
replays at the key cap, and requests without a key still run. Before
refusing a key, `Do` drops keys past their retention, so a full key store
frees up as keys age out.

A refusal is not the command's result. The writer treats it as it treats a
request whose caller left before it ran: nothing is written to the log, and
the result is not kept under the request's idempotency key. Two things
follow from that:

- **Recovery never looks at the caps.** The log only holds commands that
  fit when they ran, and replay executes them with no caps at all. Lowering
  a cap below what a ledger already holds is allowed: the ledger starts as
  before and refuses new work until it is back under the cap.
- **A retry runs fresh.** Once an operator raises a cap, or a pending
  transfer is posted or expires, or older keys age out, the same request
  with the same `Idempotency-Key` executes instead of getting the refusal
  back.

`ledgerd_capacity_refusals_total{cap="accounts"|"open_transfers"|"idempotency_keys"}`
counts refusals.

### What a large ledger costs

`BenchmarkScale` builds a ledger of N journal entries on disk (batches of
1,000 single-phase transfers between 10,000 accounts, two lines each),
closes it, which writes a snapshot, reopens it, and reports the live heap
per entry before and after the reopen, the peak resident memory of the
process, the snapshot size and the startup time:

```console
$ go test -run=^$ -bench=Scale -benchtime=5000000x -timeout=60m ./internal/ledger/
```

Medians of 3 on a 4 vCPU Xeon VM with 16 GB of memory, before and after
the journal went compact (next section) and transfers went compact (the
section after it):

| Entries | Journal | Live heap per entry, built / reopened | Peak RSS | Snapshot per entry | Startup from the snapshot | Of which the invariant check |
|--:|---|--:|--:|--:|--:|--:|
| 1,000,000 | `Entry` values (2.1 GHz) | 870 B / 814 B | 1.26 GB | 217 B | 5.3 s | 1.8 s |
| 1,000,000 | compact (2.3 GHz) | 693 B / 662 B | 0.94 GB | 217 B | 4.8 s | 1.8 s |
| 5,000,000 | `Entry` values (2.1 GHz) | 841 B / 789 B | 5.8 GB | 217 B | 28.7 s | 10.4 s |
| 5,000,000 | compact (2.3 GHz) | 668 B / 637 B | 4.47 GB | 217 B | 26.3 s | 10.0 s |
| 1,000,000 | compact, compact transfers (2.1 GHz) | 231 B / 231 B | 0.49 GB | 217 B | 4.9 s | 2.2 s |
| 5,000,000 | compact, compact transfers (2.1 GHz) | 213 B / 214 B | 2.32 GB | 217 B | 28.5 s | 13.5 s |
| 20,000,000 | compact, compact transfers (2.1 GHz, one run, `GOMEMLIMIT=13GiB`) | 225 B / 213 B | 8.87 GB | 218 B | 131.8 s | 60.0 s |
| 1,000,000 | chunked (2.3 GHz, one run) | 228 B / 231 B | 0.38 GB | 217 B | 2.5 s | 0.58 s |
| 5,000,000 | chunked (2.3 GHz, one run) | 213 B / 213 B | 1.75 GB | 217 B | 13.3 s | 2.7 s |
| 20,000,000 | chunked (2.3 GHz, one run, `GOMEMLIMIT=13GiB`) | 213 B / 213 B | 7.16 GB | 218 B | 53.4 s | 12.7 s |
| 50,000,000 | chunked (2.3 GHz, one run, `GOMEMLIMIT=13GiB`) | 212 B / 212 B | 12.86 GB | 218 B | 146.9 s | 30.1 s |

Peak RSS covers the whole run: the built ledger and, after it is closed,
the reopened one, plus the collector's headroom. A heap profile of the
reopened 1,000,000-entry ledger (`-scale.heapprofile`) attributes the
662 bytes an entry costs like this (the profile samples, so rows are
within a few bytes):

| What | Bytes per entry |
|---|--:|
| The `Transfer` struct (208 bytes in a 224-byte size class) | 223 |
| Its two postings | 137 |
| The transfers map | 58 |
| The entry's slot in the journal (`jentry`, 64 bytes) | 64 |
| The entry's two lines (`jline`, 24 bytes each, carved from slabs) | 48 |
| Secondary indexes (by state, currency and account) | 46 |
| The transfer ID string | 32 |
| The transfer's entry references | 29 |
| Account history (two rows, delta-encoded) | 14 |

That was before transfers went compact (the section after next). The
journal change took the entry and its lines from 252 of 814 bytes to 112;
what was left was mostly the transfer, whose struct, postings, map slot, ID
and entry references came to about 480 bytes, with postings that repeated
the legs its first entry holds. Compact transfers took the 5,000,000-entry
ledger from 637 to 214 bytes per entry; the profile of the reopened
1,000,000-entry ledger now reads:

| What | Bytes per entry |
|---|--:|
| The entry's slot in the journal (`jentry`, 64 bytes) | 64 |
| The entry's two lines (`jline`, 24 bytes each) | 47 |
| Secondary indexes (by state, currency and account) | 45 |
| The transfer ID string, shared by the entry and the transfer | 32 |
| The transfer's slot in the transfer index (8 bytes at a load between 3/8 and 3/4) | 16 |
| Account history (two rows, delta-encoded) | 17 |

50 million entries did not fit the 16 GB machine at first. At 20 million
the peak (8.87 GB) came while the ledger was built, at about twice the
live heap: the collector's headroom, plus the copy each append-only slice
made when it grew (the journal's slots alone are 1.3 GB at 20 million and
3.2 GB at 50 million, and growing them copied the lot). A 50 million entry
run with `GOMEMLIMIT=13GiB` was killed for lack of memory 14 minutes in.
Startup also grew faster than the entry count, 6.6 µs per entry at 20
million against 5.7 µs at 5 million. Four changes fixed both ("chunked"
in the table):

- the journal's slots live in fixed-size chunks (see the next section),
  and so does a long account history, so nothing the size of the ledger
  is copied to grow, or allocated as one object when a snapshot loads;
- the invariant checker visits transfers in journal order instead of
  collecting every transfer ID (800 MB of string headers at 50 million)
  and sorting them, then reading each transfer at random;
- it checks each account's history rows in its one ordered pass over the
  journal, with a cursor per account, instead of reading the journal entry
  of every row at random;
- snapshots list transfers in the order of their creating entries (format
  14), so writing one sorts nothing and loading one fills the journal and
  the transfer index in order.

Startup per entry is now 2.48 µs at 1 million, 2.66 µs at 5 million and
2.67 µs at 20 million; at 50 million it is 2.94 µs, with the collector
working close to `GOMEMLIMIT`. The invariant check is linear, at 0.55 to
0.63 µs per entry from 1 to 50 million. 50 million entries run on the 16
GB machine with a peak of 12.86 GB for the whole run (building the ledger,
closing it and starting it again) and start from their snapshot in 147 s:

```console
$ GOMEMLIMIT=13GiB go test -run=^$ -bench=Scale -benchtime=50000000x -timeout=90m ./internal/ledger/
BenchmarkScale-4  50000000  5548 ns/op  212.3 heap-B/entry  30.07 invariant-check-s  12856 peak-RSS-MB  212.3 reopen-heap-B/entry  218.0 snapshot-B/entry  146.9 startup-s
```

The caps above bound accounts, open transfers and keys; the journal
itself grows with every entry.

### The compact journal

Committed entries are not kept as `Entry` values. An `Entry` is 128 bytes
and each of its lines 64 more, nearly all of it string headers: every line
carries its account ID, direction and currency, every entry its kind,
transfer ID and currency. The journal (`internal/ledger/journal.go`)
holds a `jentry` of 64 bytes per entry and a `jline` of 24 bytes per line:

| Field | Held as |
|---|---|
| Sequence | the position in the journal |
| Time | Unix nanoseconds in an `int64`; a time outside 1678 to 2262 goes in the overflow record |
| Kind | a small integer |
| Transfer ID | a string sharing the transfer's copy |
| Currency | a 32-bit number in the ledger's currency table |
| Lines | a slice of `jline`, carved from 4,096-line slabs; nil for `extend_pending` |
| A line's account | a 32-bit number: the order accounts were added in, in a table of IDs kept beside the journal |
| A line's direction | a bool |
| Timeout, rate, lines in a second currency | one pointer to an overflow record, nil on every other entry, so a plain entry allocates nothing of its own |

The `jentry` slots are held in chunks of 8,192 (512 KiB,
`internal/ledger/chunked.go`), not one slice: a slice of 50 million slots
is 3.2 GB, and append grows it by copying it into a new array a quarter
larger, so for a moment it needs 7 GB and the collector its headroom on
top. A chunk is allocated once and never moves; only the first, which
starts at one slot and doubles to a full chunk so that a small ledger
stays small, is ever copied. Every chunk in the directory is held at its
full length and a new one is appended past every copy's length, so a
journal taken under the read lock still reads without it while the writer
appends (`TestChunkedPrefix`). A snapshot load knows the entry count and
allocates every chunk at once. Reading entry *n* costs one more indexed
load than it did.

The writer still builds entries as `Entry` values in its transaction and
converts them as it commits, after the accounts the same commit creates.
Readers build `Entry` values back: the feed, the export, statements and
the invariant checker read fields or fill one reused `Entry` per entry
without allocating, and anything handed to a client is a fresh copy, so
the API and the snapshot format are unchanged. The tables are append-only,
like the journal, so a journal taken under the read lock is read without
it. Account numbers are not stored anywhere on disk: a snapshot names
accounts by ID and numbers them in the order it loads them, so `ledgerd
verify` compares journals entry by entry as clients see them, not number
by number. Because numbers are 32 bits, a ledger holds at most
4,294,967,295 accounts and refuses the next with `resource_exhausted`,
whatever `LEDGERD_MAX_ACCOUNTS` says.

The write path is no slower: one client commits 88,500 transfers/s in
memory and 15,400/s on disk against 82,900/s and 13,700/s before (medians
of 5, `BenchmarkInMemory` and `BenchmarkWritePath`), still with 6
allocations per transfer.

### Compact transfers

Most transfers say nothing their journal entry does not. A single-phase
transfer is posted, in the entry's currency, created at the entry's time,
lists that one entry, and its postings are the entry's lines with
`posted` equal to `amount` and nothing reversed. Held as a `Transfer` it
cost about 450 bytes on top of the entry: the struct, the postings, the
entry reference, a map slot and the map's share of the ID. The transfer
store (`internal/ledger/xfers.go`) keeps it as one 8-byte slot:

- **The index.** Transfers are found by ID through a hash table of the
  sequence numbers of the entries that created them. The ID is not stored
  again: a probe compares with the creating entry's transfer ID, which the
  journal holds anyway, and the slot's top 24 bits hold part of the ID's
  hash, so a probe that misses rarely reads the journal. Slots use linear
  probing at a load of at most 3/4. The table is split into 256 shards
  that grow on their own, so a commit never rehashes more than 1/256 of
  the transfers: at 50 million that is about 200,000 slots, not all of
  them. Sequence numbers are held in 40 bits, which is a trillion entries.
- **Plain transfers** are the slot and nothing else. Reading one builds
  the `Transfer` from its creating entry, in one allocation for up to two
  postings.
- **Extras.** A plain transfer with a reference or metadata has those in a
  small record filed by its creating entry. Any other transfer (pending,
  two-phase, reversed, a reversal, a balancing or multi-currency one) is
  kept whole there, as an immutable `*Transfer` as before. A change files a
  new record, so a snapshot copies the map of records and nothing else.
- **Odd transfers.** A transfer whose first entry is not in the journal or
  names another ID cannot be indexed by it. Committed commands never make
  one; a state damaged on purpose, as the invariant checker's tests do,
  keeps them in a plain map so that they still read, count and list.

Whether a transfer is plain is decided against its entry when it is filed,
by comparing every field, so a read gives back exactly what was committed
and `ledgerd verify` still compares transfers field by field. A transfer
read from the store is the caller's own copy; the committed one cannot be
changed through it. The writer appends a commit's entries before it files
its transfers, so the entry is there to compare with.

A snapshot still lists every transfer in full. Until format 14 it listed
them by ID, which meant sorting every ID to write one (7.6 of the 13.2
seconds a 5 million entry snapshot took to write, with a random journal
read for each comparison) and, to load one, marking and indexing entries
in random order. From format 14 transfers come in the order of the entries
that created them, which a bitmap of the journal gives in linear time; the
reader never relied on the order, so older readers' checks and the items
themselves are unchanged. Loading one cannot compare a transfer with its entry yet,
since transfers come first in the file: the loader marks each entry's slot
with the transfer that lists it, keeps a 64-bit fingerprint of a
plain-looking transfer (ID, currency, time, and each posting's account,
direction and amount, hashed with a per-process seed) in its creating
entry's slot, and refuses the snapshot when the entry, read later, does
not match it. Nothing else is held for a plain transfer while loading, so
the load's peak is the ledger itself.

The cost is on reads: a lookup hashes the ID and builds the transfer.
The write path is unchanged at 6 allocations per transfer, and one client
commits 89,500 transfers/s in memory and 13,000/s on disk against 90,700/s
and 12,700/s before (64 clients: 230,000/s and 90,400/s against 221,000/s
and 87,600/s; medians of 5, `BenchmarkWritePath`), all within noise. The
invariant checker builds every transfer, into storage it reuses chunk by
chunk, and takes 2.2 s per million entries instead of 1.5 s at 1 million
and 13.5 s instead of 10.0 s at 5 million. Loading the snapshot got faster,
so startup is the same at 1 million (4.9 s) and 8% slower at 5 million
(28.5 s against 26.3 s).

## The OpenAPI contract

`api/openapi.yaml` is the API in OpenAPI 3.1: 49 operations, every
request and response schema, the query parameters of each, and the
`ErrorCode` enum. It is maintained by hand. Tests in `internal/api`
(`openapi_test.go`) fail when it and the server disagree, in five ways.

- **Routes.** The spec's operations must be exactly the patterns the
  server registers, with the permission each needs as `x-permission`, a
  required path parameter for each wildcard, and `security: []` on the
  routes that need no key.
- **Error codes.** `ErrorCode` must be exactly the codes the server can
  send. The test reads them from the source with `go/ast`: the ledger's
  `Code` constants, and the code of every `apiError` literal, `writeError`
  call and `"code"` map key in the API package. A code that is not a
  literal or a ledger constant fails the test, so none can hide behind a
  variable.
- **Fields.** A corpus of requests (`openapi_corpus_test.go`) calls every
  route at least once with success and a few with errors. The server
  tells a test observer the Go value of every body it decodes and every
  JSON response it writes, with the route. The observer is a field no
  production caller sets, checked with one nil test. Request types are
  compared with their schema field by field through reflection, both ways:
  a field the spec lacks fails, and so does a property the server would
  refuse as unknown. Response values are compared the same way, structs by
  type, so a field left out by `omitempty` still counts, and maps by the
  keys they hold. Each response is also validated against its schema
  (types, required properties, enums, formats, no extra properties). NDJSON
  export lines, CSV headers and stream events are validated too.
- **Query parameters.** The handlers read query strings in many ways,
  which reflection cannot see, so the test probes. It takes every string
  literal in the package's source as a candidate name and sends it to each
  route twice, with `~!` and with `1`. If the answer changes against a name
  the route cannot know, with the name masked in error messages, the route
  reads it and the spec must declare it. Every declared parameter must
  change the answer the same way. About 20,000 probes take under a second
  in process. The few names a route reads only to refuse them, such as
  `cursor` on the feeds, are listed in the test, which checks the refusal.
- **Well-formedness.** Every `$ref` resolves, every object schema sets
  `additionalProperties`, every operation has an ID, a summary, a tag and a
  success response.

The module has no dependencies, so the test reads the YAML with a small
reader of its own (`yaml_test.go`). It accepts block mappings and
sequences, quoted and block scalars, and one-line flow collections. It
refuses what lies outside that subset, and plain scalars that YAML 1.1
readers take differently (`yes`, dates, octal), so every reader sees the
same document. Its result equals PyYAML's on the spec, and the spec passes
`openapi-spec-validator`.

## The Go client

`client/go` (package `ledgerd`) wraps every operation of the spec in a
typed method. It imports only the standard library and nothing of the
server, so its types are its own: they mirror the schemas, with pointers
where null or absence means something (`Limits.Overdraft`, a
precondition's `Version`, a webhook's `AfterSeq`).

**Which calls are retried.** The question is whether a second attempt can
change the outcome.

- Writes that take an `Idempotency-Key` get one generated (32 random hex
  digits) unless the caller gives one, and every attempt sends the same
  key with the same bytes. The server stores the result with the key in
  the same log record as the effect, so a retry after a lost answer, a
  timeout (504 `deadline_exceeded`), 500, 502, 503 or a cut connection
  gets the first run's result, marked `Idempotent-Replayed`, and nothing
  runs twice. 409 `idempotency_in_progress` (the first request with the
  key is still running) is retried too. A stored error is final: an
  overdraft stays an overdraft.
- Reads are retried on the same answers.
- Writes without a key (webhook, replication and admin endpoints, and
  keyed writes when automatic keys are turned off) are retried only when
  the server cannot have run them: the connection was refused, the answer
  was 429 `rate_limited` (refused before the body is read), or a 429 or
  503 carried `Retry-After`. Fencing is retried like a keyed write, since
  fencing at the same epoch again changes nothing; a promotion never is,
  as a second one would move the epoch again.
- 503 `lagging` (a read with `min_seq` ahead of the server) is retried; 421
  `read_only` and `fenced` are not, as the request belongs on another
  server.

The keyed operations are exactly those whose spec declares the
`Idempotency-Key` parameter, which the contract test checks.

**How long it waits.** Retry *n* waits between half and all of
`BaseDelay · 2^(n-1)`, capped at `MaxDelay` (50 ms and 2 s by default,
five attempts), and never less than the server's `Retry-After`. If the
context's deadline would pass before the next attempt, the call returns
the last error at once rather than sleeping into the deadline. A call
whose context has no deadline gets one of 30 s, retries included.
Streams (the entry stream, exports, segments and snapshots) get none.

**Read-your-writes.** The client keeps the highest `Ledger-Seq` it has
seen. With `WithReadYourWrites` every read sends it as `min_seq` unless
the call gives its own, so a client reading from followers sees its own
writes and never goes back in time.

**The live stream.** `StreamEntries` reads the Server-Sent Events and
remembers the ID of the last event, entry or heartbeat. When the
connection ends it reconnects with `Last-Event-ID`, backing off while
connections keep ending before an event arrives, so every entry reaches
the callback once and in order. An event it cannot read ends the stream
with an error rather than looping on it.

**Contract tests.** The tests start the real API on a ledger on disk and
call all 49 operations through the client, which decodes strictly in the
tests so a field the server sends and a client type lacks fails. A proxy
in front of the server lets the first request of every write key and read
URL run and then cuts the connection without an answer. Each keyed write
must then come back as a replay of its first run, which shows on every
route that the client keeps its key and the server honours it (the
unsaved reconciliation, a pure read whose key the server does not keep,
is the one exception). The test fails if an operation of the spec was not
called, or if the client and the spec disagree on which operations take
a key. Writing it found four routes whose spec lacked the header. Another
test runs eight clients making 320 transfers while every third write's
answer is lost: every balance, version and the transfer count must come
out exactly once. Unit tests against scripted servers check each retry
rule, the waits, deadlines, errors that are not JSON, and the stream's
reconnects.

**The wallet example.** `examples/wallet` is an application written only
against the client: a marketplace's wallets topped up in an atomic batch,
orders held and then captured in full, in part or voided, merchants paid
out in a batch of pending transfers that the bank settles or rejects, and
the bank's statement reconciled until no break is left. A webhook
receiver inside the program applies each delivered entry once to its own
view of the accounts, which must equal the ledger's balances to the cent
before the run goes on. Its tests run it against the real API and
dispatcher, also with every other webhook answer lost. Step 16 of
`examples/demo.sh` runs it after the curl steps, under its own account
IDs (`-run w-<run>`), so `TestDemoScript` runs it against the real binary
twice: built beforehand, and through `go run` as a user without
`LEDGERD_WALLET` gets it. Each run must leave no webhook endpoint behind.

## The client conformance suite

`client/conformance` is shared by every client library: the Go client
now, and the TypeScript, Python and Java SDKs later. A contract test
written separately for each library would drift from the others and from
the server. Here there is one set of fixtures, and each side is checked
against it.

**Cases.** Each file under `cases/` is a sequence of steps that starts on
an empty ledger. A step names its `operation` (the spec's `operationId`),
the request (method, path, query, headers, body, and whether it carries
the suite's key, none or an unknown one) and the recorded response
(status, the headers clients act on, body). A step can capture values
from its response body by JSON pointer, such as a generated transfer ID.
Later steps refer to them as `{{name}}` in their requests and in their
expected responses, including inside error messages. `vary` lists the
pointers whose values change between runs. For those only the JSON type
is compared, and an RFC 3339 time must stay one.

**Held to the server.** The suite's tests run every case against the API
on a ledger on disk and compare each response exactly: every member, the
digits of every number, and the recorded headers, with none extra.
`-update` rewrites the responses. It runs each case on two fresh servers
at once, and marks as varying whatever they answered differently, along
with request IDs, times and captured values. Captured values are written
as `{{name}}` wherever they recur. A further test checks each step
against `api/openapi.yaml`: the operation exists, the method and path are
its own, and each error code is in `ErrorCode`. Together the cases must
cover every accounts, transfers and monitors operation, health, readiness
and the journal listing, and twelve error codes. Those twelve are the
ones a client can get for its own requests from a healthy leader. The
files must stay in canonical form, so a rewrite's diff shows only what
changed.

**Held to a client.** `Replay` serves a case. It accepts a request only
if it is the next step's: same method, path, query, listed headers,
`Authorization` and body. Bodies are compared as JSON, and a member left
out because it is empty, or `{}` sent for no body, counts as equal, as it
does for the server. A replay answers with the recorded response,
variables expanded to the recorded values. A repeat of the step just
answered is answered again, so retries pass. Anything else gets a 418
saying what differed, and `Err` lists those requests and any steps never
made. The Go client's `TestConformance` makes the typed call for each
step, with arguments decoded strictly from the fixture's request: a
member the client's request type lacks fails the test. It then encodes
the result, or the `*Error` with a batch's results, and compares it with
the recorded body. It also checks the status, the replayed flag and
`Ledger-Seq`. The client decodes strictly, so a member the server sends
that a client type lacks fails too. A replay of each case driven by the
case's own raw requests must pass, so a failure is the library's, not the
suite's.

## The command line

`ledgerctl` (cmd/ledgerctl) is a thin layer over the Go client: each
command is one or a few client calls, and the client's retry rules apply
unchanged. A write that times out on the network is retried with its key.
`-key` gives a key that outlives the process, so an operator can run a
command again after a lost terminal and get the first run's result back.

**Commands.** `status`; `accounts create|list|get|statement|freeze|
unfreeze|close|limits|set-limit`; `transfers create|batch|list|get|post|
void|increase|extend|reverse`; `recon run|list|get|confirm|reopen|aging`;
`periods list|close`; `reports trial-balance|balance-sheet|income-statement`; `backup`;
`replication segments|fence|promote`; `verify`; `export`;
`keys reload`. Flags may come before, after or among the arguments, and
`--` ends them. The global `-server`, `-token`, `-o` and `-timeout` go
before the command or among its flags; `LEDGERD_URL` and `LEDGERD_TOKEN`
set the first two.

**Output.** `-o json` prints exactly what the API answered: the same
objects, pages and field names. `-all` walks every page into one page
with `has_more` false. Tables print the same values. Amounts stay in minor
units, as the API has them, so no rounding or currency table sits between
the operator and the ledger. A table that is one page of several says on
stderr how to fetch the next, so stdout stays a clean table for tools
like `awk`. A refusal is printed as `code (HTTP status): message`, or in
JSON mode as `{"status": ..., "error": {...}}` on stderr.

**Exit codes** separate what a script must tell apart:

| Code | Meaning |
|------|---------|
| 0 | done |
| 1 | the server refused (a 4xx or 5xx with an API error code), or a check failed: `verify` found a violation or a damaged or wrongly signed export, a batch was refused (the per-item results are still printed), `status` found the server not ready or fenced |
| 2 | bad usage: unknown command, missing or conflicting flags, a request file that does not decode (unknown fields are refused, so a misspelt field never silently disappears) |
| 3 | no answer from the API: the server could not be reached, or something other than ledgerd answered (a proxy's 502) |

**Verification.** `verify` asks the server to recompute every balance
from the journal (`GET /v1/admin/invariants`). `verify -export F` checks
an export file offline with the same code as `ledgerd verify-export`,
trusting the server's `GET /v1/export/key` or a key given with `-key`.
`export -file F` downloads to a temporary file beside `F` and checks the
whole file against the server's key. It renames the file to `F` only when
it verifies, so a cut-short or altered download never takes the name.

**Replication.** `replication promote` is sent to the follower and is
never retried, like the client's `Promote`. `replication fence -epoch N`
fences the old leader. `status` shows a fenced leader's role, head and
fence instead of failing with an error, and exits 1 because the server is
not ready.

**Tests.** The tests run every command against the real API on a ledger
on disk, in both output formats. A transfer made twice with one `-key`
exists once. A refused batch prints each item's status and creates
nothing. A statement read a page at a time ends at the account's balance.
A reconciliation is saved, confirmed, reopened and aged. A backup lands
in the target. An export verifies, and fails with one changed byte or
another server's key. A follower is promoted and the old leader is fenced
and reports it. A stub server checks a violation and a non-API answer.
Each usage error is checked to exit 2.

## The history checker

`histcheck` (cmd/histcheck) checks the server from the outside, as a
client would see it. It runs a real `ledgerd` binary as a child process
on a fixed loopback port and data directory and drives it over HTTP
through the Go client. While the load runs it kills the server with
`SIGKILL` at random intervals (`-kill-min` to `-kill-max`) and starts it
again in the same place. The only thing it knows about the server is
what the API answered.

**The workload.** Each client issues one operation at a time: a move, a
hold, a post or void of one of its own acknowledged holds, or a reversal
of one of its acknowledged moves. Every operation has its own
Idempotency-Key, and every transfer it creates carries the operation's ID
in its metadata (`hc_op`). When an attempt gets no answer (a reset
connection, a refused connection, a timeout, a 5xx), the client sends it
again with the same key, so a retry that crosses a crash must be answered
with the stored result. With probability `-abandon` it gives up instead,
which leaves writes the server may or may not have made. An answer with a
final 4xx is a refusal. After `-duration` no new operations start, and
operations still without an answer are retried for up to `-drain`.

Each operation ends in one of three outcomes:

| Outcome | Meaning | What the ledger must hold |
|---|---|---|
| acked | the server answered with success | the transfer exactly once, under the ID in the answer |
| unknown | no answer, and the client gave up | the transfer at most once |
| refused | a final error | nothing; the workload only sends valid requests, so a refusal fails the run |

**The check.** After the load, the server is killed once more and
restarted, so the state checked is a recovered one. histcheck reads the
invariant check (`GET /v1/admin/invariants`), every account and every
transfer, streaming the transfers page by page into the checker so a long
run does not hold them all in memory. Then:

- every operation that creates a transfer (move, hold, reverse) is found
  by its `hc_op` as many times as its outcome allows. A second copy of
  any operation is a doubled write, and a missing acknowledged one is a
  lost write;
- each transfer has the two postings, amount and currency of its
  operation, in any order (a reversal keeps the order of the postings it
  sends back). A reversal reverses its move's transfer, and the move's
  postings record the reversed amount only if the reversal exists;
- each transfer is in the state its history allows. A move or reversal is
  posted. A hold is pending unless a post or void was acknowledged, which
  makes it posted (in full) or voided. An unknown post or void allows
  either. Nothing else may change it;
- every transfer belongs to an operation that creates one. A transfer
  with no `hc_op`, an unknown ID or the ID of a post or void is a phantom;
- every account's four totals equal the sum of the listed transfers
  (pending amounts of pending transfers, posted amounts of posted ones),
  every account the run made is listed, and no transfer posts to an
  account the server does not list;
- the server's invariant check passes and counts as many transfers as it
  lists.

Last, the server is stopped with `SIGTERM` and must exit cleanly, and
`ledgerd verify` must find its directory sound.

**Output.** A summary (or `-json`) with the seed, kills, longest
recovery, outcomes, retries, answers served by replay, unknown operations
that were applied, and every violation. `-history` writes each operation
and its outcome as JSON lines. The data directory is kept when a run
fails. Exit codes: 0 the history checks out, 1 a check failed, 2 bad
usage, 3 the run could not finish (ledgerd would not start or exited by
itself). `-seed` makes the workload and the kill times repeatable. The
moments the kills land relative to requests depend on scheduling, so a
seed narrows a failure down rather than replaying it exactly.

**Tests.** The checker's unit tests start from a hand-built history with
every kind and outcome a correct server allows. They break it in 23 ways a
faulty server could: a lost, doubled or phantom transfer, a refused write
that was applied, another transfer ID, a wrong amount, direction or
currency, a lost post or void, a hold posted unasked, half a post, an
unrecorded reversal, a reversal of the wrong transfer, a balance off by
one, a missing account, and invariant failures. Each must be named. The
end-to-end test builds `ledgerd` from the tree and runs histcheck for 6
seconds at full speed with 6 clients, killing the server every 200 to
600 ms, with small segments and frequent snapshots. It must pass, and the
history file must hold every operation. A server run with no data
directory loses everything at the first kill, and histcheck must fail it
for lost writes, missing accounts, refusals and an unsound directory. A
3-minute local run at full speed (8 clients, seed 20261228) made 631,849
operations through 53 kills and passed: 602 operations went unanswered
and were given up, 80 of which the server had applied (once each), 795
needed more than one attempt, and 57 acknowledged answers were replays of
a result stored before a kill. Recovery took at most 3.3 s, with half a
million transfers in the ledger. Memory grows with the history (about 350
MB of histcheck's own at that size), so long runs should set `-rate`; the
default of 200 operations a second keeps a 30-minute run near 360,000
operations.

**Nightly.** `.github/workflows/nightly.yml` runs histcheck every night
for 30 minutes against a ledgerd built from main: 8 clients at 500
operations a second over 10 accounts, a kill every 0.5 to 5 s, 256 KiB
segments so the log rolls and drops segments under the kills, and the
date as the seed so a failing night can be run again by hand with the
same workload (`workflow_dispatch` takes a duration and a seed). A
3-minute run of the same settings made 83,170 operations through 58 kills
with recovery under 0.5 s and about 100 MB of histcheck's own memory, so
a night is near 800,000 operations and 600 kills. The report goes to the
job summary. A failed run keeps the data directory, the history and the
checker's log as an artifact for 14 days. `TestNightlyWorkflow` parses
the job's command line with histcheck's own flag parser, so a renamed or
tightened flag fails the ordinary CI run instead of the next night.

## API keys and scopes

A key (`internal/api/keys.go`) is an ID, a secret, a set of permissions
(`read`, `write`, `reconcile`, `admin`) and optionally account ID prefixes.
Keys come from `LEDGERD_API_KEYS`, each with every permission and no
prefixes and named `env-1`, `env-2`..., and from the JSON file named by
`LEDGERD_KEY_FILE`. The file is decoded strictly and checked whole before
storage is opened: IDs valid and distinct, secrets at least 16 characters,
distinct and different from the admin token, permissions known and not
repeated, prefixes valid account IDs. A bad file stops the server; there is
no partial key set.

Authorization happens in three places, all in the API layer and all before
the ledger sees a command:

1. The route table gives every route exactly one permission (`authRead`,
   `authWrite`, `authReconcile`, `authAdmin`; `/v1/admin` is `authOperator`,
   which takes the admin token when one is set and otherwise an `admin` key
   from loopback, which must also be unscoped, since the invariants and
   key reloads cover every account and every key). The route wrapper
   refuses a key without it. `TestPermissionMatrix` calls every registered
   route with a key holding each of the 15 non-empty sets of permissions
   and fails if a route has no case, so a new route cannot ship without
   one; `TestScopeMatrix` does the same for account scopes, calling every
   route with a scoped key inside and outside its scope.
2. Every command goes through `Server.do`, which calls `authorizeCommand`
   first. It lists the accounts the command touches: the new account; every
   posting and precondition account of a transfer, or of every transfer in
   a batch; the postings of the transfer a post, void, increase, extend or
   reverse names (looked up; a transfer's postings never change); the
   account of a status change, limit, monitor or saved run; the monitor's
   or run's account for deletes and reviews. Any account outside the key's
   prefixes refuses the command. A command it does not know needs an
   unscoped key, so adding a command cannot open a gap.
3. Reads check in their handlers: an account path, the `prefix=` of the
   account listing, and the `account=` (and, with `alerts=`, the
   `alert_account=`) of listings and feeds, which a scoped key must give.
   Endpoints over every account (metrics, the export, webhooks, which can
   deliver every entry) are wrapped in `wholeLedger` and need an unscoped
   key.

An account the caller named is refused with 403 whether it exists or not,
which tells the caller nothing. A transfer, monitor or run the caller named
by its own ID and that touches an account outside the scope answers with
the ledger's own not-found error, byte for byte, so a scoped key cannot
probe which IDs other tenants used. A transfer counts as outside the scope
if any of its postings is: a tenant key does not see the transfers between
its accounts and the platform's unless the platform account is in its
prefixes too. Entries matched by `account=` show every line of the entry,
counterparty accounts included, as a statement does.

The idempotency scope of a request is a fingerprint of the key's secret,
not its ID, so a key moved from `LEDGERD_API_KEYS` into the file keeps its
idempotency space and two keys never share one. Each request log line
carries `key` (the ID); secrets are never logged.

Authentication hashes the bearer token with SHA-256 and compares the digest
with every key's in constant time, selecting the match with
`subtle.ConstantTimeSelect`, so the time taken depends only on the number of
keys. On the 4-vCPU VM that is 0.16 µs with 4 keys and 23 µs with the
maximum of 1,000 (`BenchmarkKeyLookup`).

Since only digests are compared, the server never needs a secret itself.
A key may give `secret_sha256` (64 hex digits, either case) instead of
`secret`, and a `LEDGERD_API_KEYS` entry `sha256:<hex>` does the same; a
key giving both forms, neither, or a malformed digest is refused, and
duplicate detection and the admin-token check compare digests, so the same
secret given once plainly and once hashed is still caught. A hashed key
has the same identity as its plain form: the same idempotency scope (a
fingerprint of the digest) and the same `principal`, so moving a key from
`secret` to `secret_sha256` changes nothing for its clients. The digest is
unsalted SHA-256, which is right for random bearer tokens of 16 characters
or more (`ledgerd key-hash -new` makes 32 random bytes) and wrong for
passwords; the docs say so. `BenchmarkHashedKeyLookup` (1,000 hashed keys,
each with an expiry) runs at 23 µs, the same as `BenchmarkKeyLookup` with
1,000 plain keys: the expiry check is one comparison after the match.

A key with `expires_at` keeps it in its `principal`. Authentication checks
it after the constant-time match, against the server clock
(`Config.Clock`, which tests replace), and answers 401 `key_expired` from
the expiry instant on, everywhere a key is accepted, `/v1/admin` included;
the request log still names the key. Expired keys are not an error in the
file, so a key lapsing never makes a later reload fail; the server logs a
warning at start for keys already past expiry and a reload reports them in
`expired`. An entry stream arms a timer for its key's expiry next to the
reload channel and ends when it fires, the same way it ends when a reload
revokes the key. A changed `expires_at` counts as a changed key, so a
stream re-checks it on the reload.

### Reloading keys

The key set is an immutable `keyset` behind an `atomic.Pointer`. A request
loads the pointer once, in the route wrapper, and keeps the `principal` it
found (a pointer into that set, which nothing ever writes) in its context
until it finishes. A reload, from `SIGHUP` or `POST /v1/admin/keys/reload`,
reads the key file, checks it with `CheckKeys` together with the
`LEDGERD_API_KEYS` keys and the admin token, builds a new set and stores
it; nothing is applied unless every check passes, so a bad edit leaves the
running keys alone. Reloads take a mutex so generations and the
added/removed/changed lists in the audit line follow each other. The swap
costs readers nothing: authentication is one atomic load, as before.

Long-lived requests are the one place where "finish on the old set" would
be wrong, since an entry stream can stay open for days on a key that was
revoked. Each set has a `replaced` channel that the reload closes after
storing the new one. A stream selects on it while it waits for entries and
checks it between pages; when it fires, the stream looks its key up by ID
in the new set and carries on only if the secret, permissions and prefixes
are unchanged. Otherwise it ends (`ledgerd_entry_stream_revoked_total`) and
the client reconnects, authenticating against the new set and its new
scope. Closing the channel wakes every stream at once without the reload
having to know which streams exist.

The cursor signing key is derived from the key secrets at start when
`LEDGERD_CURSOR_SECRET` is unset (from the digest, for a hashed key, so a
set of plain keys derives the key it always did; with hashed keys, setting
`LEDGERD_CURSOR_SECRET` keeps the signing key out of the key file), and a
reload keeps it: cursors handed out
before a reload still work after it, and only a restart with a different
key set invalidates them.

### Rate limits

Every key in the current set may have a token bucket (`internal/api/ratelimit.go`):
`burst` tokens at most, refilled continuously at `per_second`. The route
wrapper takes one token right after authentication, before the permission
check, the body limit and the handler, so a refused request costs a hash,
a mutex and a JSON error and never queues on the writer. A batch takes one
more per transfer once its body is decoded, up to the burst, so a client
cannot buy a thousand writes with one token and a batch larger than the
burst can still pass on a full bucket. If those extra tokens are not there,
the batch is refused whole and counted as limited; the door token stays
spent. `Retry-After` is the time until the missing tokens arrive, rounded
up to whole seconds and at least 1.

Buckets are attached to the `principal` of each limited key when a key set
is built, before it is published, so admitting a request is a pointer
dereference and one uncontended mutex: about 0.1 µs, 0.17 µs with four
goroutines on one bucket (`BenchmarkRateLimitTake`, 4 vCPU), against 0.17
µs for the key lookup itself. The map behind them is keyed by key ID and
rebuilt on every reload from the new set alone, so it holds at most one
bucket per limited key (1,000 file keys plus the `LEDGERD_API_KEYS` keys)
however many tokens clients forge or keys are rotated: an unknown token is
refused before a bucket is looked at. A key keeping its ID across a reload
keeps its bucket and its tokens (cut to a lower burst, never raised), so a
reload cannot be used to refill a flooding key. The metrics are read from
that map at scrape time and drop with it.

Fairness is per key, not per connection: `TestRateLimitFairnessUnderAFloodingKey`
floods one key at 200 a second with 16 connections while a second key
writes steadily; over 2.5 s the flooding key gets at most burst + rate ×
time of its ~18,000 requests in (540 of a bound of 541), every one of the
other key's writes is accepted, and the ledger holds exactly the admitted
transfers. A client that wants more must be given a bigger bucket or more
keys; buckets are not shared between servers, so behind several replicas
the limit applies to each.

### Access control end to end

`TestAccessControlEndToEnd` (`cmd/ledgerd/access_e2e_test.go`) runs the
whole month against the real binary, in the order an operator meets it.
The key file holds only digests (`secret_sha256`), checked by reading the
file back for the secrets.

1. A read-only reporting key reads a balance, then sends a transfer, a
   hold, a batch, an account and a key reload. Each gets 403
   `permission_denied` naming the key and the permission it lacks, from
   the route wrapper, so none reaches the writer: the newest transfer, every
   balance and the account it tried to open are unchanged.
2. Three writers on the ops key and two readers on the reporting key send
   requests without pause while both are rotated the way the README
   recommends: the file gains the new IDs and `SIGHUP` loads it; the clients
   switch to the new secrets; the file loses the old IDs and the new ops key
   calls `POST /v1/admin/keys/reload`, which names both as removed. No
   request fails at any step (each admitted request finishes on the set it
   was admitted with, and both sets hold the secret a client uses at every
   instant), the old secrets then get 401, the new reporting key is still
   refused writes, and merchant and bank balances equal the sum of every
   acknowledged transfer.
3. After a clean stop `ledgerd verify` reports the directory sound. A copy
   has one transfer record rewritten the careful way: its amount inflated
   in both postings so the record still balances, its CRC recomputed and
   its link to the record before it kept. Startup stops with `hash chain
   broken` at the next record and exit status 1, and `ledgerd verify`
   reports `damaged` with exit status 1. The original directory starts with
   the same balances and still refuses the retired secrets.

The test takes under a second (about 4 s under the race detector), and
complements the in-process tests: the permission and scope matrices over
every route, the careful edit of every record in `internal/wal` and
`internal/ledger`, and the flooding-key fairness test above.

## Measuring under load

`cmd/ledgerbench` measures the server the way its clients see it, over
HTTP, rather than the writer in process. Three choices shape what it
reports.

**Open-loop arrivals.** A load generator that waits for each answer
before sending the next request (a closed loop) slows down exactly when
the server does, so a 300 ms stall shows up as one slow request instead
of the hundreds that real clients would have queued behind it (Gil Tene's
"coordinated omission"). ledgerbench schedules arrivals on a timetable
fixed in advance: arrival *n* is due at *n*/rate seconds after the start,
or after exponential gaps with `-arrival poisson`. Arrivals go to a queue
whether or not earlier ones have finished, up to `-workers` run at once,
and each latency is measured from the arrival's due time, so time spent
waiting for a free worker counts. A test drives a fake target that stalls
for 300 ms once at 1,000 arrivals a second: the open loop charges the
stall to about 300 arrivals (p75 above 20 ms), the closed loop to one.
`-rate 0` still runs a closed loop, which is the right tool for finding
the most the server can take, and the report says which mode ran.

**Histograms.** Latencies go into a fixed-size log-linear histogram in
the manner of HdrHistogram: exact below 256 ns, then each power of two cut
into 128 sub-buckets, so a percentile is reported at most 1/128 (0.79%)
above the true value, never below it, across the whole range of a
`time.Duration` in 58 KiB. Recording costs about 2 ns and no allocation.
Each worker keeps its own histograms and they are added together at the
end, so recording takes no lock. Only successful requests enter the
latency histograms; failures are counted by status and error code
(`422 limit_exceeded`), `transport` (no answer) or `cancelled`.

**Accounting for every arrival.** Each run reports the arrivals due in
the measured window (`offered`) and splits them into `completed`, `failed`
(any request of the arrival failed) and `unsent` (still queued when
`-drain` ran out after the window closed). Throughput is completed
arrivals over the time from the start of the window to the last
completion, so a server that falls behind is credited with what it served,
not with what was offered. Arrivals during `-warmup` run but are not
counted. The exit status is non-zero if any arrival failed or was unsent.

The workloads use only operations every ledger in the comparison has
(open accounts, transfer, reserve, post, void, read a balance), behind a
small `Target` interface, so the same timetable and choices of accounts
(seeded by `-seed`) can drive another ledger. Accounts are opened without
limits so no transfer is refused for funds and every failure is a real
one. `transfers` picks two distinct accounts uniformly; `two-phase`
reserves and then posts the reservation, or voids `-void-share` of them,
recording the second request from when it could start; `hot` sends
`-hot-share` of transfers through one of `-hot` accounts, where ledgers
that lock accounts contend; `reads` looks up balances. Requests are
encoded without reflection and responses read whole so connections are
reused, which keeps the generator's own cost small next to the server's.
`-pid` samples the server's `VmRSS` every 100 ms from `/proc` and reports
the peak, the last sample and the kernel's `VmHWM`.

First figures, on a 4 vCPU 2.3 GHz Xeon VM with the generator on the same
machine, 10,000 accounts, a data directory on local disk and every
transfer fsynced (10 s measured after 2 s of warmup; one server process
for the five runs, in this order, so later runs start on a larger ledger):

| Workload | Loop | Throughput | p50 | p99 | p99.9 | Server RSS after |
|---|---|---|---|---|---|---|
| transfers | closed, 64 workers | 25,008/s | 2.21 ms | 9.31 ms | 22.5 ms | 563 MiB |
| transfers | open, 5,000/s | 5,000/s | 0.76 ms | 154 ms | 222 ms | 702 MiB |
| two-phase | open, 2,000/s | 2,000/s | 1.36 ms | 234 ms | 300 ms | 772 MiB |
| hot | open, 5,000/s | 5,000/s | 0.78 ms | 92 ms | 152 ms | 926 MiB |
| reads | open, 10,000/s | 10,000/s | 0.22 ms | 3.69 ms | 7.63 ms | 968 MiB |

The same open loop of transfers at 5,000/s against a fresh server with
snapshots off had a p99 of 4.9 ms and a p99.9 of 29 ms at 128 MiB. The
open loop exposes stalls of 100 to 300 ms on the ledger that already holds
a few hundred thousand transfers, which a closed loop hides, and memory
grows by about 2 KiB per journal entry; both are what the rest of week 7
(fewer allocations, compact per-account history, the 50 million entry
ledger) is measured against.

### Other ledgers and containers

The comparison drives each ledger through the same `Target` interface
from the same timetable, so only the adapter differs. `-target formance`
speaks Formance Ledger's v2 API. Formance has neither account creation
nor pending transfers, so the adapter maps them onto what it has, as its
documentation suggests:

| Operation | ledgerd | Formance | TigerBeetle |
|---|---|---|---|
| open account | `POST /v1/accounts` | metadata on the address (`POST /v2/{ledger}/accounts/{address}/metadata`), after creating the ledger if missing | `create_accounts`, up to 8,189 to a request; `exists` counts as created |
| transfer | one transfer | one transaction of one posting, `?force=true` so a source may go negative as an account opened without limits may | `create_transfers` with one transfer |
| reserve | pending transfer | move to an escrow account `<debit>:hold:<n>` | one transfer flagged `pending`, no timeout |
| post / void | post or void the pending transfer | move from escrow to the credit account, or back to the debit account | one transfer flagged `post_pending_transfer` (amount all ones: the whole pending amount) or `void_pending_transfer` |
| balance | `GET /v1/accounts/{id}` | `GET /v2/{ledger}/accounts/{address}?expand=volumes` | `lookup_accounts` with one ID |

Each step is one request and one committed transaction on both sides, so
the request counts match. A fake of the v2 API in the tests enforces
Formance's rules (address pattern, a ledger created once, refusal of an
overdraft without `force`, `errorCode` answers), and every workload is run
against it checking that balances sum to zero and every escrow ends empty.

`-target tigerbeetle` speaks TigerBeetle's own binary protocol over TCP
(`-url tcp://host:port`), written here with the standard library because
TigerBeetle's Go client needs cgo. It follows TigerBeetle 0.18's sources:

- Every message is a 256-byte header and a body. The header's first 16
  bytes are a checksum of the rest of the header, which carries a checksum
  of the body. TigerBeetle's checksum is AEGIS-128L used as a MAC with an
  all-zero key and nonce, the input absorbed as associated data, keeping a
  128-bit tag. Go's standard library has AES but not a single AES round,
  so `aegis.go` builds the round from the S-box and four 1 KiB tables and
  AEGIS-128L on top. It matches TigerBeetle's test vectors, a full AES-128
  built from the same round matches `crypto/aes` on the FIPS-197 vector,
  and checksumming a create_transfers request and its reply costs about
  2.6 µs on the VM above, which is included in TigerBeetle's latencies.
- Each connection registers a client session (a random 128-bit client ID,
  operation `register`, request number 0, a zero `RegisterRequest`) and
  sends `ping_client` as TigerBeetle's clients do. The reply's commit
  number becomes the session number and its `batch_size_limit` caps
  request bodies. Every later request carries the session, a request
  number one higher than the last, and as `parent` the `context` of the
  previous reply, so the replica can check the client's hash chain.
- Request and reply bodies use the multi-batch encoding: the events, then
  a trailer padded to a whole event holding each batch's event count and,
  last, the number of batches, the padding filled with 0xffff. The adapter
  always sends one batch.
- A reply is accepted only if both checksums hold, the frame is clean, it
  names this client, request number and request checksum, the same
  operation and cluster, and its op equals its commit. Pongs and replies to
  earlier requests are skipped; an eviction ends the session with its
  reason (`client_release_too_low`, `no_session`, ...).

Each call takes a session from a pool of `-workers` sessions, capped at
`-tb-sessions` (32), so as with the HTTP targets each request in flight
carries one operation. The cap is TigerBeetle's: a 0.18.0 replica serves
32 client connections and closes the 33rd and later as soon as they
connect, which the first run against a live replica showed as a register
failing with EOF for every worker past the 32nd. Workers beyond the cap
wait for a free session, and the wait counts in their latency; a register
that the replica closes unanswered is reported with a pointer to
`-tb-sessions`. TigerBeetle's own clients instead batch the events
of concurrent callers into one request; driving it one event per request
measures it doing the same work per request as the others, and is the
setting where its batching cannot help. A session whose request failed in
transit, timed out or was cancelled is closed and replaced, since its
request numbers and hash chain can no longer be trusted; a refused event
(`exceeds_credits`, `pending_transfer_already_posted`, ...) is counted
under that name and the session is kept. Account IDs are the FNV-128a hash
of the workload's account names, and transfer IDs put the generator's
start time in the high 64 bits and a counter in the low ones, so they rise
as TigerBeetle prefers. `-tb-cluster`, `-tb-ledger` and `-tb-release` (the
client release presented, which the cluster must accept: not newer than
its own release nor older than its oldest supported client) match the
cluster being measured.

The tests run every workload against a fake one-replica cluster that
checks what a replica checks: both checksums, a zero frame and protocol 0,
the cluster ID, the release (evicting a client that is too old or too
new), register before anything else, the session number, request numbers
rising by one, each parent equal to the previous reply's context, the
multi-batch body, and the state machine's rules for the events (IDs not 0
or the largest, accounts different and on the same ledger, a pending
transfer posted or voided once, `post_pending_transfer` with the all-ones
amount posting the whole amount). After each run every pending amount is
settled and debits posted equal credits posted. Other tests corrupt a
reply's body, send replies for another request, cluster, operation or
batch layout, evict mid-run, and leave a request unanswered until its
timeout or cancellation, and check each is refused and the session
replaced.

`-docker IMAGE` makes the run measure the deployment as well as the
traffic. It runs `docker run --detach` with each `-docker-flag` before the
image and each `-docker-arg` after it, publishing `-docker-port` on a free
port of 127.0.0.1 (or using `-url` as given, for `--network=host`), reads
the container's main process ID, start time and image back with `docker
inspect`, and asks the target whether it is ready every 2 ms until it is.
The report's `container` section gives the image's size as the sum of
the layer sizes `docker image history` prints, which are uncompressed
under both of Docker's image stores (`docker image inspect`'s `Size`
also counts the compressed blobs under the containerd store, the default
since Docker 29), the time from invoking `docker
run` to the first ready answer, which includes creating the container, and
the time from Docker's start of the process to that answer, which is the
cold start the roadmap's 100 ms target is about. The resident memory of
the container's main process is then sampled from `/proc` as with `-pid`,
which needs the generator on the same Linux machine as the daemon. The
container and its anonymous volumes are removed whether the run worked or
not; if the target never answers ready within `-ready-timeout`, the error
carries the end of the container's output.

Against the image built from this repository's Dockerfile (14.0 MiB of layers, on
the 4 vCPU VM above, port published through Docker's proxy), an empty
ledgerd answered ready 230 to 290 ms after Docker started its process, or
about 170 ms with `--network=host`, where the same binary started as a
plain process answers in 37 ms; the difference is the container's
runtime setup, which the other ledgers' containers pay too. A closed loop
of 64 workers committed 11,700 fsynced transfers/s through the published
port (p50 5.1 ms, p99 13 ms) at 144 MiB resident.

`bench/run.sh` turns this into the head-to-head comparison in
[bench/RESULTS.md](../bench/RESULTS.md). It runs every target in a fresh
container with the same workloads and settings. Formance gets a fresh
PostgreSQL for every run, and that database's memory is sampled
alongside the service, as PSS summed over its processes so that shared
buffers count once. TigerBeetle and Formance publish their images only
on ghcr.io, so the script builds equivalents from their official
release archives, pinned by SHA-256. The TigerBeetle entry point formats
a one-replica cluster on first start, and that time counts in its cold
start. Docker's default seccomp profile refuses io_uring, so
TigerBeetle's container runs without it.

On the 4 vCPU 2.3 GHz VM, through Docker's published port with every
write synced, a closed loop of 64 workers committed 17,000 transfers/s on
ledgerd (p99 11.1 ms), 2,200/s on TigerBeetle (p99 53 ms, one event per
request, which its 8-prepare pipeline bounds) and 481/s on Formance with
PostgreSQL (p99 302 ms). Resident memory was 1.0 GiB for ledgerd after
510,000 transfers, 3.0 GiB for TigerBeetle from the start (it allocates
everything up front), and 152 MiB for Formance plus 1.2 GiB of PostgreSQL
PSS. The full tables and the reading of them are in
[bench/RESULTS.md](../bench/RESULTS.md).

### The regression gate

Every pull request against main is benchmarked against main on the same
CI runner (`.github/workflows/bench.yml`, which runs `bench/gate.sh`), and
the check fails when the change is more than 5% worse. Each push to main
is measured the same way against the commit it replaced, since work also
lands on main directly. Absolute figures
from a shared runner mean little from one day to the next, so the gate
never compares with a stored number: it builds ledgerd at the base commit
and from the pull request, drives both with one `ledgerbench` build, and
compares them with each other.

- **What runs.** Each build serves two runs per round, each from a fresh
  process on an empty data directory on disk, every transfer fsynced:
  `transfers` as a closed loop of 64 workers, and `transfers` as an open
  loop at 4,000 arrivals a second. Runs are 10 s after 2 s of warmup with
  2,000 accounts, five rounds per build, about five minutes in all.
- **What is judged.** The closed loop is judged on throughput. Its
  latency only restates its throughput (64 requests are always in
  flight), so it is not judged. The open loop offers both builds the same
  arrivals, so it is judged on p99 latency and on the server's peak
  resident memory, which then cover the same work. Memory sampled during
  a closed loop would grow with throughput and penalise a faster build.
  A pull request run with any failed or unsent arrival fails the gate
  whatever its figures.
- **Noise.** Rounds alternate the order (base then head, then head then
  base), so drift in the machine during the job falls on both builds
  alike, and each figure is the median of five runs, so one bad run
  cannot decide it. `ledgerbench compare` reads the two sets of reports,
  prints a Markdown table with every run's value into the job summary,
  and exits 1 on a regression; the reports are kept as an artifact.

On the 4 vCPU VM, the gate run with the same commit as base and head
(an A/A run) showed medians within 0.3% for throughput (32,500/s, runs
spread over 3%), 2.6% for p99 (1.6 ms) and 0.9% for peak RSS (40 MiB).
With 12 µs of busy work and a 256-byte leak added to each transfer, it
failed with throughput down 12.3% and peak RSS up 58%; p99 at 4,000/s
did not move, because that rate leaves the server idle most of the time.

Its first run on a GitHub Actions runner (4 CPUs) compared two commits
that changed only the benchmark tooling, so ledgerd itself was the same on
both sides: throughput 31,279/s against 31,448/s (-0.5%), p99 1.22 ms
against 1.18 ms (-3.4%) and peak RSS 39.8 against 40.3 MiB (+1.2%). One
base run had a p99 of 77.6 ms, a stall on the runner's disk, and the
median of five left it out.

## Hardening

- API keys (at least 16 characters) are compared as SHA-256 digests with
  `subtle.ConstantTimeCompare` against every configured key, so timing reveals
  neither which key nor which prefix matched. Keys carry permissions and
  account prefixes; see [API keys and scopes](#api-keys-and-scopes).
- Admin endpoints need `LEDGERD_ADMIN_TOKEN` (which must differ from every API
  key). Without one they answer only loopback clients that present an API
  key with the `admin` permission. Behind a proxy or in a container, set the
  token.
- Per-key token buckets refuse a flooding key with 429 before its body is
  read; see [Rate limits](#rate-limits).
- Strict JSON: unknown fields, trailing data, floats and strings for amounts
  are refused; bodies are capped before they are read.
- Errors from storage or bugs return a generic message and the request ID;
  details go only to the server log. Secrets and request bodies are never
  logged.
- Client request IDs are kept only if they match a safe pattern.
- The log and its directory are created with modes 0600 and 0700. The
  container runs as a non-root user on a distroless image.

## Shipping the log

Replication starts with copying the log. A follower copies the leader's
segment files byte for byte over HTTP rather than a stream of decoded
commands, because the files already carry everything a copy needs to be
checked: every record its CRC-32C and its hash-chain link, every sealed
segment a seal over all of it. A follower's copy is therefore a log that
`Open` and `ledgerd verify` accept exactly as they accept the leader's,
and it ends at the same chain head.

`GET /v1/replication/segments` lists the segments, oldest first, with each
one's first record, record count, length, CRC-32C and whether it is
sealed, plus the next index and the chain head, all taken under the log's
lock at one instant. `GET /v1/replication/segments/{first}?offset=N`
returns one segment's bytes from offset N to its length at the time of
the request, with these headers:

| Header | Value |
|---|---|
| `Ledgerd-Segment-First` | the segment's first record |
| `Ledgerd-Segment-Records` | records in it now |
| `Ledgerd-Segment-Offset` | where the body starts |
| `Ledgerd-Segment-End` | where it ends: the segment's length now (`Content-Length` is End minus Offset) |
| `Ledgerd-Segment-Sealed` | `true` once nothing more will be written to it |
| `Ledgerd-Segment-Crc32c` | CRC-32C of bytes 0 to End |

The checksum covers the whole prefix rather than the body, so it needs no
second pass over the file and a resumed copy checks everything it holds:
the follower continues its own CRC over the body and compares. A copy cut
off part way asks again from the length it has (see [Following the
leader](#following-the-leader)). When a segment reads
`sealed` and the copy has all of it, the next segment starts at First plus
Records; while it is the newest, the follower asks again from End for what
was appended since.

Reads take nothing from the writer. The newest segment only grows, by
whole batches, after each batch's fsync, and the log records its length
and checksum under its lock only then, so a read bounded by that length
sees whole, durable records however many appends run meanwhile; the space
preallocation reserves past it is never sent. The file is opened under the
same lock, so a segment dropped after a snapshot stays readable to a read
already under way; one dropped before is 410 `segment_dropped`, and the
follower must then start from a snapshot instead. The log keeps each
segment's checksum as it writes (and rebuilds it from each seal on start),
so the listing costs no I/O. Each read streams through a 64 KiB buffer with
a write deadline per write, like the export, so a 64 MiB segment needs no
more memory than a small one and a follower that stops reading is
disconnected; at most 8 reads run at once.

The log holds every command, webhook secrets included, so both endpoints
need the `admin` permission on a key without account prefixes.
`ledgerd_replication_shipped_bytes_total` and
`ledgerd_replication_segment_reads_total` count what was sent. The tests
copy a log in small pieces at random offsets while the leader keeps
writing and rolling segments, then open the copy: it must hold the
leader's bytes exactly, end at the same head and, through the API, open as
a ledger with the same balances and no broken invariant.

## Following the leader

A follower (`LEDGERD_FOLLOW=<leader url>`, `ledger.Options.Follower`) is a
read-only copy of a leader built on log shipping. Its log is the leader's,
byte for byte, and its state is what replaying that log gives, so it
answers every read endpoint, statements, listings, the feed, the live
stream, exports and the invariant checker, as of the records it has
applied. Every write is refused with 421 `read_only` (HTTP's "send this to
another server"), expiry sweeps do not run and webhooks are not delivered:
a reservation expires on the follower when the leader's expiry record
arrives, and only the leader calls endpoints.

The client (`internal/replica`) asks the leader for the segment its own
log ends in, from its own length: `GET /v1/replication/segments/{first}?offset=N`
with an unscoped `admin` key (`LEDGERD_FOLLOW_KEY`). The body is gathered
up to 1 MiB and cut at the last line end, and each piece goes to
`Ledger.ApplyShipped`, which hands it to `wal.Log.Mirror` and then applies
the records:

1. Mirror accepts bytes only for the end of the newest segment, and only
   whole lines. Each record's CRC-32C and hash-chain link to the line
   before it are checked against the follower's own head, as `Open`
   checks them; a seal must describe the segment exactly, records, length
   and checksum, and be the last line. Nothing is written unless all of it
   passes, so damaged bytes, or bytes from a log that has diverged, change
   nothing.
2. The bytes are written with one write and one fsync, like a leader's
   batch. A seal closes the copy of the segment and starts the next one,
   so the follower's segments are the leader's segments.
3. The records are applied by the code recovery uses, under the same lock
   the leader's writer commits under, so readers see whole records and
   never a record that is not on the follower's disk. Waiting feed and
   stream readers are woken as on the leader.

When the body is complete, the CRC-32C the follower carried over its own
copy must equal the leader's `Ledgerd-Segment-Crc32c` for the same length;
with every record already linked to its predecessor this catches only
unchained records written before the chain, but it checks the whole prefix
at no cost on every poll. A body cut off by the network leaves every whole
line it carried applied, and the next request starts after them. A sealed
segment that has been copied whole moves the follower on to the next one
at once; when the leader had nothing new the follower waits
`LEDGERD_FOLLOW_POLL` (100 ms by default) and asks again. Failures are
retried with a delay that doubles from the poll interval to 5 s, so a
restarted leader is picked up again on its own. Failures that asking again
cannot cure (a diverged log, a leader holding less than the follower, a
refused key, a segment the leader has dropped) are retried at 5 s and
logged at error level each time.

A follower writes a snapshot wherever the leader's log records one: the
state at that record is the leader's state at that record, the time is
the record's, and the chain head is that record's line hash, so the file
holds what the leader's does and recovery checks it against the log the
same way. It then drops the segments that snapshot makes redundant from
its own copy, like the leader. It never appends a record of its own, not
even the snapshot record a leader writes on a clean shutdown, so after any
restart, a SIGKILL included, it opens its log (dropping a torn tail like
any log) and asks for the bytes after its tail. A storage failure, or a
record its state cannot apply, stops it as a failed write stops a leader:
`/readyz` answers 503 and a restart recovers from its disk.

### Seeding a follower from the leader's snapshot

A leader drops the segments behind its older kept snapshot, so a new
follower of a leader that has done so, or one stopped or behind for longer
than the leader's two kept snapshots, would continue its copy in a segment
the leader no longer has (410 `segment_dropped`). Such a follower is seeded
from the leader's newest snapshot instead: the snapshot plus the log from
the segment holding its record on is exactly what the leader itself would
recover from.

`GET /v1/replication/snapshot` streams the newest snapshot file whose
record the log still holds, byte for byte, with `Ledgerd-Snapshot` (its
number), `-Record` (the index of its log record), `-Segment` (the first
record of the segment holding that record) and `-Crc32c` (of the whole
file) headers. Snapshot files never change once renamed into place, and
one removed by a newer snapshot after it is opened stays readable through
the open file, so the read takes no lock. The file holds every idempotency
key and webhook secret, so it needs the same unscoped `admin` key as the
log, shares the log reads' limit of 8 at once, and is counted in
`ledgerd_replication_snapshot_reads_total` and
`ledgerd_replication_shipped_bytes_total`.

Before its ledger opens, a follower (`replica.Seed`) compares the segment
its own copy continues in (1 for an empty directory) with the oldest one
the leader lists. When the leader still has it nothing changes; when the
leader cannot be asked, the follower starts from its own copy and finds out
later. Otherwise it stages a copy in `<data>/seed/`, which is laid out as a
data directory of its own (`ledger.Seed`):

1. The snapshot is written to `seed/snapshot-<n>.snap` (temporary name,
   fsync, rename), its length and CRC-32C checked as it arrives.
2. `seed/wal/` is created as an empty log whose first segment starts at
   the snapshot's segment (`wal.Create`). Like a log whose older segments
   were dropped, its first record's link to the one before cannot be
   checked; every later link can.
3. The leader's segments are copied into it with `wal.Log.Mirror`, exactly
   as a following follower copies them, until the log holds the
   snapshot's record.
4. A trial follower is opened on `seed/`. That is a full recovery: the
   snapshot must read back, its record must be in the log with the same
   journal head and chain hash, and the recovered state must keep every
   invariant. Only a copy that recovers from that very snapshot goes on.
5. `seed/READY` is written and fsynced; from here the staged copy wins.
   The old `wal/` and snapshots are removed, `seed/wal` is renamed to
   `wal/`, the staged snapshot is moved beside it, and `seed/` is removed,
   with a directory fsync after each step.

Opening a ledger first looks for `seed/`: with `READY` it redoes whatever
of step 5 is left (every part of it can be redone), and without it removes
`seed/`, leaving the old copy as it was. A crash therefore leaves the old
copy or the new one, never a mix, and a copy that fails any check is
discarded without touching the old one. A failed attempt (a response cut
short, a damaged snapshot, a segment the leader dropped meanwhile) is
retried with a delay doubling from the poll interval to 5 s, and counted
in `ledgerd_follower_seeds_total{result="ok"|"failed"}`.

A follower that falls behind while it runs gets 410 for its next segment.
It stops following and logs it; the server then closes its listener,
follower and ledger, seeds the directory as above and opens and serves
again, in the same process. Reads are not served while it re-seeds.

`ledgerd_follower_fetches_total{result="ok"|"failed"}`,
`ledgerd_follower_records_applied_total` and
`ledgerd_follower_bytes_applied_total` count the client's work, and
`/readyz` reports `"role": "follower"`. The tests feed a follower a
leader's log through every kind of command, segment rolls and drops, leader
snapshots and restarts and follower restarts, with readers and the
invariant checker running against it, and require the same accounts,
transfers, journal, indexes, monitors, webhooks, reconciliation runs,
expiry schedule and idempotency keys after every round. Over HTTP they cut
responses at random bytes and require the follower to catch up exactly;
point it at a leader with another history, a shorter log, a dropped first
segment or the wrong key and require it to change nothing and say why;
and run a leader and a follower as processes, SIGKILL the follower part
way and require it to catch up, serve the leader's reads byte for byte
and end with the leader's segments and a directory `ledgerd verify`
accepts. Seeding is tested on a new follower and on one whose old copy the
leader has outrun, through responses cut at random bytes and snapshots
with a flipped byte, a wrong length, a wrong checksum or another leader's
history, all of which must leave the old copy as it was; an install is
stopped at every one of its removes and renames and the next start must
hold exactly the seeded copy; and a server whose follower is cut off from
its leader while the leader drops its segment must seed itself again and
serve the leader's reads.

### Reading your writes from a follower

A follower is behind its leader by however long shipping and applying
take, so a client that writes to the leader and then reads from a follower
can miss its own write. Every response to an authenticated request
therefore carries `Ledger-Seq`, the server's position: the index of the
newest log record its state reflects (`Ledger.Position`). A read sent with
`min_seq=N` is answered only from a state that reflects record N.

- The position counts log records, not journal entries. Every write that
  changes anything appends a record (a command, a rejection kept for its
  idempotency key, an expiry, a snapshot marker), so opening an account or
  setting a limit moves the position though it adds no entry; a journal
  head would leave those writes invisible. It is therefore not the seq
  that `as_of_seq` and `after_seq` take.
- The follower's log is the leader's byte for byte, so a position names
  the same state on both. The leader sets it after the batch holding a
  write commits and before the write is answered, so a write's
  `Ledger-Seq` is at or after its own record. A follower sets it after
  applying each record, under the same lock readers take.
- A read takes the position before its handler runs, so a read's
  `Ledger-Seq` is a lower bound on what it saw. Passing the newest
  `Ledger-Seq` a client has seen as `min_seq` gives it read-your-writes
  and monotonic reads across any mix of followers and the leader.
- A server behind `min_seq` holds the read until it reaches the position,
  woken as records are applied (`Ledger.WaitPosition`; a channel closed
  only when someone waits, so the writer pays one atomic load per
  commit). It waits at most `LEDGERD_READ_WAIT` (2 s by default, 0 to 1
  minute; 0 answers at once) and then answers 503 `lagging` with
  `Retry-After: 1`, its position as `seq`, the asked `min_seq` and the
  difference as `lag_records`, so the client can retry, try another
  follower or read from the leader. Waits and timeouts are counted in
  `ledgerd_read_waits_total` and `ledgerd_read_lagging_total`.
- The router takes `min_seq` out of the query before the handler parses
  it, so every read endpoint, strict query parsers and cursors included,
  takes it unchanged; writes ignore it. Unauthenticated requests, the
  health probes and refused requests carry no `Ledger-Seq`; `/readyz`
  reports the position as `seq`.

### Replication lag

A follower's position names the same record on its leader, so lag is
counted in records and measured against what the leader itself reports.
Every segment read is answered with the leader's `Ledger-Seq` (taken
before the handler runs) and the records of the segment up to the end it
sends; the larger of the two is the leader's position as of that answer.
`replica.Follower.Lag` and three gauges report:

- `ledgerd_follower_lag_records`: the leader's position in the newest
  answer less the follower's position now. It falls as the follower
  applies what the answer carried, so it is exact while the leader
  answers and stays at the last figure while it does not.
- `ledgerd_follower_lag_seconds`: how long ago the follower last held
  every record the leader had. Each answer for the leader's newest
  segment (an unsealed one, so nothing comes after it) is a claim that
  the leader had at most that position when the request was sent: the
  segment is read after the request arrives and the leader's state never
  runs ahead of its log. Once the follower's position reaches it, the
  follower is known to have been in sync at the request's send time. The
  figure is the time since the newest such moment, so it never
  understates how stale the follower's reads are. A follower that keeps
  up reads about one poll interval plus a round trip; one whose leader
  is unreachable, refuses it, or that stopped on an error reads more with
  every second. That makes it the one to alert on; before the first
  answer it counts from the follower's start.
- `ledgerd_follower_leader_seq`: the leader's position in the newest
  answer.

The three are exposed only while a follower runs: closing it, as
promotion does, removes them, so a promoted server raises no lag alert.
`ledgerd_follower_apply_seconds` is a histogram of each
`Ledger.ApplyShipped` call, one write, one fsync and the records' apply,
of up to 1 MiB; shipping throughput is the rate of
`ledgerd_follower_records_applied_total`,
`ledgerd_follower_bytes_applied_total` and, on the leader,
`ledgerd_replication_shipped_bytes_total`. The recording rules and alerts
in `deploy/monitoring/prometheus/replication.rules.yml` are checked against a
running leader and follower by `internal/replica/lag_test.go`, which also
holds a follower under a steady 2,000 transfers a second to under a
second of lag (it measures about 10 ms with the race detector), stalls the
leader's bodies to see exactly the records held back and a staleness that
grows, and sees both fall to nothing once the bodies flow.

## Promoting a follower and fencing the old leader

When the leader is lost, or must be retired, an operator promotes a
follower: `POST /v1/admin/promote`, with the admin token like the other
`/v1/admin` endpoints. Promotion is manual on purpose: deciding that a
leader is gone is the hard part of failover, and an automatic rule that
gets it wrong makes two leaders. What the server guarantees is that,
however the decision is made, the two can never both append.

Each leader writes at an **epoch**, a number that only grows along a log.
A log starts at epoch 0. Promotion, on a follower:

1. stops the replication client, so no more of the old leader's log
   arrives, and checks that the follower holds a log and has not stopped
   on an error;
2. tells the old leader, at the URL it followed, of the new epoch, one
   past the highest the follower has seen in its log or in a fence
   (below), with `POST /v1/replication/fence` and the follow key; the old
   leader is often down, which is why it is being replaced, so this waits
   at most 5 s;
3. when the old leader confirms it is fenced, copies the rest of its log
   (`replica.CatchUp`): the same segment reads and checks as following,
   each carrying the new epoch, until a read brings nothing new. A fenced
   leader appends nothing more, so that read ends its log, and every
   write it acknowledged, up to the instant the fence arrived, is now on
   the follower. Cut responses are asked again, for at most 10 s;
4. appends an `epoch` record with the new epoch through the same
   `wal.Log.Append` and fsync as any batch, with the journal head as
   `seq`;
5. becomes a leader in place: the writer starts, commands are taken,
   expiry sweeps run, snapshots are written on the leader's schedule and
   webhook delivery starts. The listener stays open throughout, and the
   answer gives the new epoch's first record as `seq` and, for the old
   leader, `fenced`, `caught_up`, `records_copied` and the `error` that
   stopped either step.

Fencing before the last copy is what makes a failover lose nothing the
old leader acknowledged while it can be reached: copying first and fencing
after would leave a window in which the old leader acknowledges writes
the follower never sees. Writes are refused from the fence until the epoch
record, which is the time one last copy takes. The promotion goes on if
the operator's request is cancelled, so it is never left between steps.
An old leader that cannot be reached, or whose log cannot be copied to
the end (it went down after the fence, or it dropped the segment the
follower needed), is reported and the follower is promoted with what it
has; see below for what that costs.

The epoch record is in the log, so every follower of the new leader
applies it and knows the epoch, and a promoted follower that restarts
reads it back. Every `snapshot` record carries the log's epoch, so
recovery and `ledgerd verify` know it from the snapshot record they start
at once the segment holding the `epoch` record is dropped; replay checks
that each `epoch` record raises the epoch and that each `snapshot`
record's epoch is the log's, and refuses the log otherwise.

**Fencing.** A server told of an epoch above its own (`Ledger.Fence`)
writes it to `FENCE` in its data directory (temporary file, fsync, rename,
directory fsync) and from then on appends nothing: no command, no expiry,
and not the snapshot record a clean shutdown writes. The check and every
append of the writer happen under one mutex, which a batch takes only
around its append, so once Fence returns no batch can reach the log; a
batch that was executing when the fence arrived is refused whole, and none
of its writes was acknowledged. Writes get 421 `fenced`, `/readyz`
answers 503 `fenced` so a load balancer takes the server out of rotation,
and reads, the replication endpoints and the invariant checker keep
working. `Open` reads `FENCE` back, so a restart keeps the fence; a fence
file that does not read back stops the server rather than let it guess.
Should writing the file fail, the server stays fenced in memory until it
stops. `ledgerd_epoch`, `ledgerd_fenced` and `ledgerd_promotions_total`
report the state.

An old leader learns of the new epoch from whoever reaches it first with
it: the promoting server, an operator calling `POST
/v1/replication/fence` by hand, or any replication request. The follower
client sends its own epoch in a `Ledger-Epoch` header on every segment
request, and the replication endpoints fence a server whose epoch is
lower before they answer. So a promoted server restarted by mistake with
`LEDGERD_FOLLOW` still pointing at its old leader fences that leader with
its first request, and then refuses the old leader's log, which no longer
continues its own (the records after its copy diverge, so the chain links
do not match). Only an unscoped `admin` key can fence, as only it can read
the log.

**After a promotion.** Remove `LEDGERD_FOLLOW` from the promoted server's
configuration before it next restarts. A follower whose copy is at or
behind the point where the promoted follower stopped copying continues
unchanged when pointed at the new leader: the new leader's log is the old
one up to there, then the epoch record. A follower that had copied further
holds records the new leader never had; its log has diverged and it must
be seeded again from an empty directory. The fenced old leader is in the
same position: if every record it wrote reached the promoted follower, it
can restart as a follower of the new leader (its fence is then below the
log's epoch and means nothing); otherwise its unshipped records were never
acknowledged to anyone through the new leader and it is seeded again.

What promotion cannot do is recover writes from an old leader it cannot
reach: shipping is asynchronous, so a write acknowledged in the last
moments before the leader was lost may exist only on the old leader's
disk. If that machine can come back, start it again before promoting
(the answer then says `caught_up`); otherwise `Ledger-Seq` and the
followers' positions (`/readyz` `seq`) show how far each follower got,
and the operator promotes the one furthest along. An old leader that was
down at the promotion is not fenced until a replication request at the
new epoch, or an operator's fence call, reaches it, so keep clients away
from it when it comes back.

**The failover drill** (`TestFailoverDrill`) runs a leader and a follower
as processes. Eight clients write transfers, holds, posts, voids and
reversals with idempotency keys; the leader is killed with SIGKILL with
batches in flight, restarted on its own disk, and the same clients, which
know nothing of the failover, go on writing to it while its follower is
cut off from it by a partition and falls hundreds of records behind. The
follower is then promoted with the stale clients still writing. Every
request the old leader acknowledged, before the kill and after its
restart, must replay on the new leader with its key and transfer ID, the
new leader's balances must be exactly the acknowledged history, and its
invariants must hold. From the fence on the old leader refuses every
write with 421 `fenced`, also after two restarts; its log must end one
record before the new leader's epoch record, every request it refused
must be new to the new leader, and `ledgerd verify` must report it fenced
and the new leader sound at epoch 1. `TestCatchUpAfterTheFence` does the
same in process with responses cut at random bytes, and
`TestCatchUpRefuses` checks that a leader is fenced by the catch-up's own
requests and that another history, a refused key or a leader that never
answers copies nothing.

### The compose drill

`TestFailoverDrill` runs processes on one host; `examples/replication`
runs the same procedure the way an operator would, against the container
image, over a container network, with only the documented HTTP API and
configuration. `compose.yml` names its nodes `node1` to `node3` instead of
giving them roles: each takes `LEDGERD_FOLLOW` from `NODEn_FOLLOWS`
(`.env` starts `node1` as the leader), and its `LEDGERD_FOLLOW_KEY` is set
only when that is not empty, since a server that follows no one refuses a
follow key. A failover is then a configuration change and a `docker
compose up -d` of the nodes it changes, each keeping its volume. Segments
are 256 KiB and a snapshot is written every 100 records, so a short drill
seals segments, writes snapshots and drops old segments.

`drill.sh` builds the image from the working tree and:

1. waits for `/readyz` to report `node1` as leader and the others as
   followers at epoch 0;
2. writes about 2,400 transfers through `node1` in batches and one more on
   its own, reads that one back from both followers with its `Ledger-Seq`
   as `min_seq` (the answer's own `Ledger-Seq` must not be lower), checks
   both refuse a write with 421 `read_only`, waits for
   `ledgerd_follower_lag_records` to reach 0 and compares every balance;
3. starts a client sending one transfer at a time to `node1`, each with
   its own idempotency key, and promotes `node2` once a couple of hundred
   are acknowledged. The promotion must report `node1` fenced and copied
   to its end, and the client's next request must be refused with 421
   `fenced`. Every transfer the client saw acknowledged is then fetched
   from `node2`, the last request is retried there with its key and must
   replay the same transfer, and `node2`'s balances must equal the fenced
   `node1`'s. `node1` must refuse writes and answer 503 on `/readyz`, also
   after a restart, which reads `FENCE` back;
4. rebuilds the cluster as the section above describes: `node3` is
   recreated following `node2` and must report epoch 1 and read a new
   write with `min_seq`; `node1`, every record of which reached `node2`,
   is recreated following `node2` and must do the same; then `node2` is
   recreated without `LEDGERD_FOLLOW` and must come back the leader at
   epoch 1, with its followers reconnecting and reading its next write;
5. waits for both followers to reach lag 0 and requires the same `/readyz`
   `seq` and `head`, the same balances, the same chain head (from `GET
   /v1/replication/segments`) and a passing invariant checker on all three
   nodes. It stops them and runs `ledgerd verify` on each volume, which
   must report sound at epoch 1. The chain heads are compared while the
   nodes run because a leader stopped cleanly appends one last snapshot
   record that followers stopped with it need not have copied.

The drill takes about 30 s after the image is built. CI runs it as its own
job on every push and pull request, so a change that breaks the image,
the configuration a follower needs, or the procedure the README gives
fails there. What it cannot show, and `TestFailoverDrill` does, is a
leader killed mid-batch and a follower cut off from it by a
partition: the drill promotes with `node1` reachable, which is the case
that must lose nothing.

## Past a single writer

To survive the loss of a machine, the batch append goes behind Raft (or a
managed log), so a batch is committed on a quorum before it is
acknowledged. The writer already produces exactly one append per batch,
which is the unit a consensus round would carry. Followers replay the same
command log and serve reads, statements and the invariant checker without
touching the leader.

Beyond one writer's throughput, ledgers are sharded by account. Transfers
within a shard stay single-writer. Cross-shard transfers become two-phase
across shards: a pending transfer on each side, posted together, which this
model already supports, coordinated by a small transfer manager with its own
log.

History that no longer fits in memory would be split: balances and open
transfers stay in memory, and old entries move to an LSM or columnar store
keyed by `(account, sequence)`. Statements and as-of reads then read cold
history, and compaction can write balance checkpoints so recovery starts
from the last checkpoint instead of the first entry.

Idempotency keys are already part of the log. A sharded deployment keeps
them with the shard that executed the command and routes retries by key.
