package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/laiwf94/ledgerd/internal/ledger"
)

// TestBackupUnderLoadRestoreCompare is the end-to-end backup test. A real
// ledgerd process takes two backups through POST /v1/admin/backup while
// eight clients keep writing, and the clients go on writing after each.
// ledgerd restore then rebuilds the ledger from the directory of backups at
// several log records inside each backup and at a time, and a server is
// started on every restored directory. Each must hold exactly what the live
// ledger held at that point: every account's balances, version, status and
// limits equal the live server's answer with as_of_seq at the restored
// journal head; the journal feed equals the live feed up to that head; the
// balances equal the clients' own history of answered requests up to it;
// every answered request up to it replays by its Idempotency-Key with the
// same transfer, and no transfer created after it exists.
func TestBackupUnderLoadRestoreCompare(t *testing.T) {
	const nClients, perPhase = 8, 1000
	accounts := []string{"cash", "bank", "clearing", "fees", "alice", "bob", "carol", "dave", "erin", "frank"}
	clients := make([]*e2eClient, nClients)
	entrySeqs := make([][]uint64, nClients) // the journal entry each answered op wrote
	for i := range clients {
		clients[i] = &e2eClient{n: i, rng: rand.New(rand.NewPCG(uint64(i), 9)), accounts: accounts, reversed: map[int]bool{}}
	}
	root := t.TempDir()
	dir, backups := filepath.Join(root, "data"), filepath.Join(root, "backups")
	p := spawn(t, dir, "LEDGERD_BACKUP_DIR="+backups)
	t.Cleanup(func() { p.cmd.Process.Kill() }) // a no-op once it has stopped
	for i, a := range accounts {
		normal := "debit"
		if i%2 == 1 {
			normal = "credit"
		}
		if _, err := send(p.base, "POST", "/v1/accounts", fmt.Sprintf(`{"id":%q,"currency":"EUR","normal_balance":%q}`, a, normal), ""); err != nil {
			t.Fatal(err)
		}
	}

	// The clients write until stopped; every op they start is answered.
	var acked atomic.Int64
	var stop atomic.Bool
	var wg sync.WaitGroup
	errc := make(chan error, nClients)
	for i, c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if c.acked == len(c.ops) {
					c.next()
				}
				method, path, body := c.ops[c.acked].request(c.ids)
				id, seq, err := sendEntry(p.base, method, path, body, c.ops[c.acked].key)
				if err != nil {
					errc <- fmt.Errorf("client %d op %d (%s): %v", c.n, c.acked, c.ops[c.acked].kind, err)
					return
				}
				c.ids[c.acked] = id
				entrySeqs[i] = append(entrySeqs[i], seq)
				c.acked++
				acked.Add(1)
			}
		}()
	}
	waitAcked := func(n int64) {
		deadline := time.Now().Add(2 * time.Minute)
		for acked.Load() < n {
			if time.Now().After(deadline) || len(errc) > 0 {
				stop.Store(true)
				wg.Wait()
				close(errc)
				for err := range errc {
					t.Error(err)
				}
				t.Fatalf("only %d requests answered, waiting for %d", acked.Load(), n)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	type taken struct {
		name     string
		m        ledger.BackupManifest
		duringOp int64 // requests answered while the backup ran
	}
	var made []taken
	for _, name := range []string{"under-load-1", "under-load-2"} {
		waitAcked(acked.Load() + perPhase)
		before := acked.Load()
		res, err := sendRaw(p.base, "POST", "/v1/admin/backup", fmt.Sprintf(`{"name":%q}`, name), "")
		if err != nil || res.status != 201 {
			t.Fatalf("backup %s: %d %v %s\n%s", name, res.status, err, res.body, p.stderr)
		}
		var v struct {
			Manifest ledger.BackupManifest `json:"manifest"`
		}
		if err := json.Unmarshal(res.body, &v); err != nil || v.Manifest.Snapshot == nil {
			t.Fatalf("backup %s: %v\n%s", name, err, res.body)
		}
		made = append(made, taken{name, v.Manifest, acked.Load() - before})
	}
	waitAcked(acked.Load() + perPhase)
	stop.Store(true)
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Error(err)
	}
	if t.Failed() {
		t.FailNow()
	}
	_, _, liveHead := getRaw(t, p.base, "/readyz")
	for _, b := range made {
		m := b.m
		t.Logf("backup %s: snapshot at record %d, records %d to %d, %d segments, %d bytes in %v; %d requests answered meanwhile",
			b.name, m.Snapshot.Record, m.FirstRecord, m.LastRecord, len(m.Segments), m.Bytes, m.End.Sub(m.Start).Round(time.Millisecond), b.duringOp)
		if m.LastRecord >= liveHead || m.Snapshot.Record > m.LastRecord {
			t.Fatalf("backup %s ends at record %d, the live ledger at %d", b.name, m.LastRecord, liveHead)
		}
		if code, out := verifyDir(t, filepath.Join(backups, b.name)); code != exitSound {
			t.Fatalf("backup %s does not verify: %d\n%s", b.name, code, out)
		}
	}
	if made[1].m.Snapshot.Record <= made[0].m.LastRecord {
		t.Fatalf("the second backup's snapshot (record %d) is not after the first backup (to %d)", made[1].m.Snapshot.Record, made[0].m.LastRecord)
	}

	// Points to restore to: each backup's snapshot record, its last record
	// and records in between, chosen at random but reproducibly, and a time
	// inside the second backup's records.
	rng := rand.New(rand.NewPCG(7, 7))
	type point struct {
		seq  uint64
		time time.Time
	}
	var points []point
	for _, b := range made {
		lo, hi := b.m.Snapshot.Record, b.m.LastRecord
		seqs := []uint64{lo, hi}
		for range 2 {
			seqs = append(seqs, lo+rng.Uint64N(hi-lo+1))
		}
		slices.Sort(seqs)
		for _, s := range slices.Compact(seqs) {
			points = append(points, point{seq: s})
		}
	}
	points = append(points, point{time: made[1].m.Start.Add(made[1].m.End.Sub(made[1].m.Start) / 2)})

	liveAccounts := func(entry uint64) map[string]map[string]any {
		got := map[string]map[string]any{}
		for _, a := range accounts {
			got[a] = accountJSON(t, p.base, "/v1/accounts/"+a+"?as_of_seq="+strconv.FormatUint(entry, 10))
		}
		return got
	}
	liveFeed := entryFeed(t, p.base, 0)

	for i, pt := range points {
		args := []string{"-json"}
		what := fmt.Sprintf("record %d", pt.seq)
		if pt.seq != 0 {
			args = append(args, "-to-seq", strconv.FormatUint(pt.seq, 10))
		} else {
			what = "time " + pt.time.Format(time.RFC3339Nano)
			args = append(args, "-to-time", pt.time.Format(time.RFC3339Nano))
		}
		target := filepath.Join(root, fmt.Sprintf("restored-%d", i))
		restoreStart := time.Now()
		code, out, errOut := runRestore(append(args, backups, target)...)
		var res ledger.RestoreResult
		if err := json.Unmarshal([]byte(out), &res); err != nil || code != exitSound || !res.Exact ||
			res.Verify == nil || res.Verify.Status != ledger.StatusSound {
			t.Fatalf("restore to %s: %d %v\n%s%s", what, code, err, out, errOut)
		}
		if pt.seq != 0 && res.Record != pt.seq {
			t.Fatalf("restore to %s reached record %d", what, res.Record)
		}
		if pt.seq == 0 && (res.Record < made[1].m.Snapshot.Record || res.Record > made[1].m.LastRecord || res.RecordTime.After(pt.time)) {
			t.Fatalf("restore to %s reached record %d written %v, outside the second backup's records %d to %d",
				what, res.Record, res.RecordTime, made[1].m.Snapshot.Record, made[1].m.LastRecord)
		}
		wantBackup := made[0].name
		if res.Record > made[0].m.LastRecord {
			wantBackup = made[1].name
		}
		if filepath.Base(res.Backup) != wantBackup {
			t.Fatalf("restore to %s used %s, want %s", what, res.Backup, wantBackup)
		}

		restoredIn := time.Since(restoreStart)
		r := spawn(t, target)
		t.Cleanup(func() { r.cmd.Process.Kill() })
		_, _, pos := getRaw(t, r.base, "/readyz")
		if pos != res.Record {
			t.Fatalf("restore to %s: the restored server is at record %d, want %d", what, pos, res.Record)
		}
		got := map[string]map[string]any{}
		var entry uint64
		for _, a := range accounts {
			got[a] = accountJSON(t, r.base, "/v1/accounts/"+a)
			e, _ := got[a]["as_of_seq"].(float64)
			if entry != 0 && uint64(e) != entry {
				t.Fatalf("restore to %s: accounts read at journal entries %d and %v", what, entry, e)
			}
			entry = uint64(e)
		}

		// The live ledger at the restored journal head.
		want := liveAccounts(entry)
		for _, a := range accounts {
			delete(got[a], "as_of_seq")
			delete(want[a], "as_of_seq")
			g, _ := json.Marshal(got[a])
			w, _ := json.Marshal(want[a])
			if string(g) != string(w) {
				t.Errorf("restore to %s, account %s:\nrestored %s\nlive at entry %d %s", what, a, g, entry, w)
			}
		}
		feed := entryFeed(t, r.base, 0)
		n, _ := slices.BinarySearchFunc(liveFeed, entry+1, func(e feedEntry, s uint64) int { return int(e.seq) - int(s) })
		if len(feed) != n || (n > 0 && feed[n-1].seq != entry) {
			t.Fatalf("restore to %s: the restored journal has %d entries, the live journal %d up to entry %d", what, len(feed), n, entry)
		}
		for i := range feed {
			if string(feed[i].raw) != string(liveFeed[i].raw) {
				t.Fatalf("restore to %s, journal entry %d:\nrestored %s\nlive %s", what, feed[i].seq, feed[i].raw, liveFeed[i].raw)
			}
		}

		// The clients' own history up to the restored head.
		upTo := make([]*e2eClient, nClients)
		inside, after := 0, 0
		for i, c := range clients {
			k, _ := slices.BinarySearch(entrySeqs[i], entry+1)
			cp := *c
			cp.acked = k
			upTo[i] = &cp
			inside += k
			after += c.acked - k
		}
		wantTotals, gotTotals := model(upTo), map[string]totals{}
		for _, a := range accounts {
			b := got[a]["balance"].(map[string]any)
			gotTotals[a] = totals{int64(b["debits_posted"].(float64)), int64(b["credits_posted"].(float64)),
				int64(b["debits_pending"].(float64)), int64(b["credits_pending"].(float64))}
			if gotTotals[a] != wantTotals[a] {
				t.Errorf("restore to %s, account %s: restored %+v, the answered requests up to entry %d give %+v", what, a, gotTotals[a], entry, wantTotals[a])
			}
		}
		if t.Failed() {
			t.FailNow()
		}
		// Nothing created after the head exists; then every request up to
		// it replays as the same transfer.
		for i, c := range clients {
			for j := upTo[i].acked; j < c.acked; j++ {
				if k := c.ops[j].kind; k == "transfer" || k == "hold" || k == "reverse" {
					if code, body, _ := getRaw(t, r.base, "/v1/transfers/"+c.ids[j]); code != 404 {
						t.Fatalf("restore to %s: transfer %s from entry %d after the head %d is there: %d %s", what, c.ids[j], entrySeqs[i][j], entry, code, body)
					}
				}
			}
		}
		replayAcknowledged(t, r.base, upTo)
		checkInvariants(t, r.base)
		r.stop(t)
		t.Logf("restore to %s: record %d (journal entry %d) from %s, snapshot %d and %d segments in %v; %d answered requests inside, %d after",
			what, res.Record, entry, filepath.Base(res.Backup), res.Snapshot, res.Segments, restoredIn.Round(time.Millisecond), inside, after)
	}
	compareBalances(t, p.base, accounts, clients)
	p.stop(t)
}

type rawResult struct {
	status int
	body   []byte
	seq    uint64 // Ledger-Seq
}

func sendRaw(base, method, path, body, idemKey string) (rawResult, error) {
	req, err := http.NewRequest(method, base+path, strings.NewReader(body))
	if err != nil {
		return rawResult{}, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := e2eHTTP.Do(req)
	if err != nil {
		return rawResult{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return rawResult{}, err
	}
	seq, _ := strconv.ParseUint(resp.Header.Get("Ledger-Seq"), 10, 64)
	return rawResult{resp.StatusCode, data, seq}, nil
}

// sendEntry sends a keyed write and returns the transfer it answered with
// and the journal entry the write added: the newest of the transfer's.
func sendEntry(base, method, path, body, idemKey string) (id string, entry uint64, err error) {
	res, err := sendRaw(base, method, path, body, idemKey)
	if err != nil {
		return "", 0, err
	}
	if res.status/100 != 2 {
		return "", 0, fmt.Errorf("%s %s: %d %s", method, path, res.status, res.body)
	}
	var v struct {
		ID      string            `json:"id"`
		Entries []ledger.EntryRef `json:"entries"`
	}
	if err := json.Unmarshal(res.body, &v); err != nil || len(v.Entries) == 0 {
		return "", 0, fmt.Errorf("%s %s: no entries in %s (%v)", method, path, res.body, err)
	}
	for _, e := range v.Entries {
		entry = max(entry, e.Seq)
	}
	return v.ID, entry, nil
}

// getRaw reads path and returns the status, body and Ledger-Seq; for
// /readyz, which takes no key, the seq is the log position it reports.
func getRaw(t *testing.T, base, path string) (int, string, uint64) {
	t.Helper()
	res, err := sendRaw(base, "GET", path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if path == "/readyz" {
		var v struct {
			Seq uint64 `json:"seq"`
		}
		if err := json.Unmarshal(res.body, &v); err != nil || res.status != 200 {
			t.Fatalf("readyz: %d %v %s", res.status, err, res.body)
		}
		return res.status, string(res.body), v.Seq
	}
	return res.status, string(res.body), res.seq
}

func accountJSON(t *testing.T, base, path string) map[string]any {
	t.Helper()
	code, body, _ := getRaw(t, base, path)
	var v map[string]any
	if err := json.Unmarshal([]byte(body), &v); err != nil || code != 200 {
		t.Fatalf("GET %s: %d %v %s", path, code, err, body)
	}
	return v
}

type feedEntry struct {
	seq uint64
	raw json.RawMessage
}

// entryFeed reads the whole journal feed after afterSeq.
func entryFeed(t *testing.T, base string, afterSeq uint64) []feedEntry {
	t.Helper()
	var out []feedEntry
	for {
		code, body, _ := getRaw(t, base, fmt.Sprintf("/v1/entries?after_seq=%d&limit=%d", afterSeq, ledger.MaxListLimit))
		var page struct {
			Entries      []json.RawMessage `json:"entries"`
			HasMore      bool              `json:"has_more"`
			NextAfterSeq uint64            `json:"next_after_seq"`
		}
		if err := json.Unmarshal([]byte(body), &page); err != nil || code != 200 {
			t.Fatalf("entries: %d %v %s", code, err, body)
		}
		for _, raw := range page.Entries {
			var e struct {
				Seq uint64 `json:"seq"`
			}
			if err := json.Unmarshal(raw, &e); err != nil {
				t.Fatal(err)
			}
			out = append(out, feedEntry{e.Seq, raw})
		}
		if !page.HasMore {
			return out
		}
		afterSeq = page.NextAfterSeq
	}
}
