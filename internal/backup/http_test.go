package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const chunk = 1000

// staged is a backup written into a staging directory: files of every size
// that matters around a chunk, the manifest last.
type staged struct {
	dir   string
	files []File
	data  map[string][]byte
	total int64
}

func stage(t *testing.T, tg Target, name string) *staged {
	t.Helper()
	dir, err := tg.Stage(name)
	if err != nil {
		t.Fatal(err)
	}
	s := &staged{dir: dir, data: map[string][]byte{}}
	r := rand.New(rand.NewPCG(1, 2))
	add := func(p string, n int, known bool) {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		dst := filepath.Join(dir, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, b, 0o600); err != nil {
			t.Fatal(err)
		}
		f := File{Path: p, Bytes: -1}
		if known {
			sum := sha256.Sum256(b)
			f = File{Path: p, Bytes: int64(n), SHA256: hex.EncodeToString(sum[:])}
		}
		s.files = append(s.files, f)
		s.data[p] = b
		s.total += int64(n)
	}
	add("snapshot-7.snap", 2*chunk+500, true)
	add("wal/00000000000000000001.seg", chunk, true)
	add("wal/00000000000000000040.seg", chunk+1, true)
	add("wal/00000000000000000090.seg", 0, true)
	add("wal/MANIFEST", 60, false)
	add("backup.json", 700, false)
	return s
}

// httpFixture is a receiver behind a test server and a target for it whose
// waits are recorded instead of slept.
type httpFixture struct {
	rc    *receiver
	srv   *httptest.Server
	tg    *HTTPTarget
	mu    sync.Mutex
	waits []time.Duration
}

func newHTTPFixture(t *testing.T) *httpFixture {
	t.Helper()
	f := &httpFixture{rc: newReceiver(t)}
	f.srv = httptest.NewServer(f.rc)
	t.Cleanup(f.srv.Close)
	tg, err := NewHTTPTarget(f.srv.URL+"/backups/", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tg.ChunkBytes, tg.Retries = chunk, 4
	tg.Backoff, tg.MaxBackoff = 100*time.Millisecond, time.Second
	tg.Header = http.Header{"Authorization": {"Bearer sekrit"}}
	tg.sleep = func(ctx context.Context, d time.Duration) error {
		f.mu.Lock()
		f.waits = append(f.waits, d)
		f.mu.Unlock()
		return ctx.Err()
	}
	f.tg = tg
	return f
}

// check requires the receiver to hold exactly the staged files under name,
// the manifest completed last, and the staging directory to be gone.
func (f *httpFixture) check(t *testing.T, name string, s *staged) {
	t.Helper()
	f.rc.mu.Lock()
	defer f.rc.mu.Unlock()
	if len(f.rc.objects) != len(s.files) {
		t.Fatalf("receiver holds %d objects, want %d", len(f.rc.objects), len(s.files))
	}
	for p, want := range s.data {
		o := f.rc.objects["/backups/"+name+"/"+p]
		if o == nil || !o.complete || !bytes.Equal(o.data, want) {
			t.Fatalf("%s did not arrive whole", p)
		}
	}
	if o := f.rc.objects["/backups/"+name+"/backup.json"]; o.order != len(s.files) {
		t.Fatalf("backup.json was completed %d of %d", o.order, len(s.files))
	}
	for _, r := range f.rc.log {
		if r.auth != "Bearer sekrit" {
			t.Fatalf("%s %s without the configured header", r.method, r.path)
		}
	}
	if _, err := os.Stat(s.dir); !os.IsNotExist(err) {
		t.Fatalf("staging directory left behind: %v", err)
	}
}

func TestHTTPTargetUploads(t *testing.T) {
	f := newHTTPFixture(t)
	ctx := context.Background()
	if ok, err := f.tg.Exists(ctx, "n1"); err != nil || ok {
		t.Fatalf("exists before: %v %v", ok, err)
	}
	s := stage(t, f.tg, "n1")
	if err := f.tg.Commit(ctx, "n1", s.dir, s.files); err != nil {
		t.Fatal(err)
	}
	f.check(t, "n1", s)
	// Small files are one PUT each; larger ones ask first, then send a
	// chunk per request: 3 for the snapshot, 2 for the chunk+1 segment.
	var puts, ranges, queries int
	for _, r := range f.rc.log {
		if r.method == http.MethodPut {
			puts++
		}
		if r.bytes < 0 {
			t.Fatalf("%s %s was sent without a length", r.method, r.path)
		}
		switch {
		case strings.HasSuffix(r.contentRange, "*/2500") || strings.HasSuffix(r.contentRange, "*/1001"):
			queries++
		case r.contentRange != "":
			ranges++
			if r.bytes > chunk {
				t.Fatalf("a request carried %d bytes, more than a chunk", r.bytes)
			}
		}
	}
	if puts != 4+1+3+1+1+1 || queries != 2 || ranges != 5 || len(f.waits) != 0 {
		t.Fatalf("requests: %d, %d queries, %d ranges, %d waits: %+v", puts, queries, ranges, len(f.waits), f.rc.log)
	}
	if f.rc.bytesIn != s.total {
		t.Fatalf("receiver read %d bytes for %d", f.rc.bytesIn, s.total)
	}
	if ok, err := f.tg.Exists(ctx, "n1"); err != nil || !ok {
		t.Fatalf("exists after: %v %v", ok, err)
	}
	if got := f.tg.Location("n1"); got != f.srv.URL+"/backups/n1/" {
		t.Fatalf("location %s", got)
	}
}

// Every kind of passing failure on the way: the upload resumes from what
// the receiver holds and sends little more than the backup.
func TestHTTPTargetRetriesAndResumes(t *testing.T) {
	f := newHTTPFixture(t)
	faults := map[int]fault{2: unavailable, 4: drop, 7: half, 9: throttled, 11: drop, 14: unavailable, 15: unavailable, 17: half}
	f.rc.fault = func(n int, _ *http.Request) fault { return faults[n] }
	s := stage(t, f.tg, "n2")
	if err := f.tg.Commit(context.Background(), "n2", s.dir, s.files); err != nil {
		t.Fatal(err)
	}
	f.check(t, "n2", s)
	// Half of a chunk is progress, except at 17, where half of the
	// one-byte chunk is nothing and counts as a failure.
	failed := 1
	for _, k := range faults {
		if k != half {
			failed++
		}
	}
	if len(f.waits) != failed {
		t.Fatalf("waited %d times for %d failures: %v", len(f.waits), failed, f.waits)
	}
	throttle := false
	for _, w := range f.waits {
		if w > f.tg.MaxBackoff {
			t.Fatalf("waited %s, more than the cap", w)
		}
		throttle = throttle || w == f.tg.MaxBackoff // Retry-After: 3 capped at 1s
	}
	if !throttle {
		t.Fatalf("Retry-After was not honoured: %v", f.waits)
	}
	// Each failure costs at most the chunk it interrupted.
	if f.rc.bytesIn > s.total+int64(len(faults))*chunk {
		t.Fatalf("receiver read %d bytes for %d", f.rc.bytesIn, s.total)
	}
}

// An upload a previous attempt left half done goes on where it stopped; a
// different file under the name is replaced.
func TestHTTPTargetResumesEarlierAttempt(t *testing.T) {
	f := newHTTPFixture(t)
	s := stage(t, f.tg, "n3")
	snap := s.data["snapshot-7.snap"]
	f.rc.objects["/backups/n3/snapshot-7.snap"] = &object{data: append([]byte(nil), snap[:1700]...), repr: sha(snap)}
	f.rc.objects["/backups/n3/wal/00000000000000000040.seg"] = &object{data: []byte("other"), repr: sha([]byte("other file"))}
	if err := f.tg.Commit(context.Background(), "n3", s.dir, s.files); err != nil {
		t.Fatal(err)
	}
	f.check(t, "n3", s)
	for _, r := range f.rc.log {
		if strings.HasSuffix(r.path, ".snap") && r.contentRange != "bytes */2500" && r.contentRange != "bytes 1700-2499/2500" {
			t.Fatalf("snapshot resent from the start: %+v", f.rc.log)
		}
	}
	if f.rc.bytesIn != s.total-1700 {
		t.Fatalf("receiver read %d bytes, want %d", f.rc.bytesIn, s.total-1700)
	}

	// Already complete: nothing is sent again.
	s = stage(t, f.tg, "n3")
	f.rc.mu.Lock()
	f.rc.log, f.rc.bytesIn = nil, 0
	f.rc.mu.Unlock()
	if err := f.tg.Commit(context.Background(), "n3", s.dir, s.files); err != nil {
		t.Fatal(err)
	}
	if f.rc.bytesIn != int64(len(s.data["wal/MANIFEST"])+len(s.data["backup.json"])+chunk) {
		t.Fatalf("a repeated upload sent %d bytes", f.rc.bytesIn)
	}
}

func TestHTTPTargetFailures(t *testing.T) {
	ctx := context.Background()

	t.Run("refused", func(t *testing.T) {
		f := newHTTPFixture(t)
		f.rc.fault = func(int, *http.Request) fault { return forbidden }
		s := stage(t, f.tg, "x")
		err := f.tg.Commit(ctx, "x", s.dir, s.files)
		if !errors.Is(err, ErrTarget) || !strings.Contains(err.Error(), "403") || len(f.rc.log) != 1 || len(f.waits) != 0 {
			t.Fatalf("%v after %d requests", err, len(f.rc.log))
		}
	})
	t.Run("gives up", func(t *testing.T) {
		f := newHTTPFixture(t)
		f.rc.fault = func(int, *http.Request) fault { return unavailable }
		s := stage(t, f.tg, "x")
		err := f.tg.Commit(ctx, "x", s.dir, s.files)
		if !errors.Is(err, ErrTarget) || len(f.rc.log) != f.tg.Retries+1 || len(f.waits) != f.tg.Retries {
			t.Fatalf("%v after %d requests, %d waits", err, len(f.rc.log), len(f.waits))
		}
		// Backoff doubles up to the cap; jitter keeps each in [d/2, d].
		for i, w := range f.waits {
			d := min(f.tg.Backoff<<i, f.tg.MaxBackoff)
			if w < d/2 || w > d {
				t.Fatalf("wait %d is %s, want %s to %s", i, w, d/2, d)
			}
		}
	})
	t.Run("connection drops every time", func(t *testing.T) {
		f := newHTTPFixture(t)
		f.rc.fault = func(int, *http.Request) fault { return drop }
		s := stage(t, f.tg, "x")
		if err := f.tg.Commit(ctx, "x", s.dir, s.files); !errors.Is(err, ErrTarget) || len(f.waits) != f.tg.Retries {
			t.Fatalf("%v, %d waits", err, len(f.waits))
		}
	})
	t.Run("receiver keeps losing chunks", func(t *testing.T) {
		f := newHTTPFixture(t)
		// The first chunk of the snapshot is kept, then everything is
		// forgotten each time: never holding more is not progress.
		f.rc.fault = func(n int, _ *http.Request) fault {
			if n > 2 {
				return forget
			}
			return none
		}
		s := stage(t, f.tg, "x")
		err := f.tg.Commit(ctx, "x", s.dir, s.files)
		if !errors.Is(err, ErrTarget) || !strings.Contains(err.Error(), "nothing new") || len(f.waits) != f.tg.Retries {
			t.Fatalf("%v, %d waits", err, len(f.waits))
		}
	})
	t.Run("receiver holds another file", func(t *testing.T) {
		f := newHTTPFixture(t)
		f.rc.fault = func(int, *http.Request) fault { return lie }
		s := stage(t, f.tg, "x")
		if err := f.tg.Commit(ctx, "x", s.dir, s.files); !errors.Is(err, ErrTarget) || !strings.Contains(err.Error(), "the receiver holds") {
			t.Fatal(err)
		}
	})
	t.Run("staged file damaged", func(t *testing.T) {
		f := newHTTPFixture(t)
		s := stage(t, f.tg, "x")
		p := filepath.Join(s.dir, "wal", "00000000000000000001.seg")
		b, _ := os.ReadFile(p)
		b[10] ^= 1
		os.WriteFile(p, b, 0o600)
		if err := f.tg.Commit(ctx, "x", s.dir, s.files); err == nil || !strings.Contains(err.Error(), "SHA-256") {
			t.Fatal(err)
		}
		if err := f.tg.Commit(ctx, "x", s.dir, []File{{Path: "snapshot-7.snap", Bytes: 1}}); err == nil || !strings.Contains(err.Error(), "holds 2500 bytes") {
			t.Fatal(err)
		}
		for _, p := range []string{"../x", "/etc/passwd", "a/../../b", "./a"} {
			if err := f.tg.Commit(ctx, "x", s.dir, []File{{Path: p, Bytes: -1}}); err == nil || !strings.Contains(err.Error(), "not inside") {
				t.Fatalf("%s: %v", p, err)
			}
		}
		if err := f.tg.Commit(ctx, "a/b", s.dir, nil); err == nil {
			t.Fatal("a name with a slash was taken")
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		f := newHTTPFixture(t)
		f.rc.fault = func(int, *http.Request) fault { return unavailable }
		cctx, cancel := context.WithCancel(ctx)
		f.tg.sleep = func(context.Context, time.Duration) error { cancel(); return cctx.Err() }
		s := stage(t, f.tg, "x")
		if err := f.tg.Commit(cctx, "x", s.dir, s.files); !errors.Is(err, context.Canceled) || len(f.rc.log) != 1 {
			t.Fatalf("%v after %d requests", err, len(f.rc.log))
		}
	})
	t.Run("exists", func(t *testing.T) {
		f := newHTTPFixture(t)
		f.rc.fault = func(n int, _ *http.Request) fault {
			if n == 1 {
				return unavailable
			}
			return forbidden
		}
		if _, err := f.tg.Exists(ctx, "x"); !errors.Is(err, ErrTarget) || len(f.rc.log) != 2 {
			t.Fatalf("%v after %d requests", err, len(f.rc.log))
		}
		if _, err := f.tg.Exists(ctx, ".."); err == nil {
			t.Fatal("name .. was taken")
		}
	})
}

// With ChunkBytes 0 every file is one PUT, so a server that knows nothing
// of ranges or digests takes the backup.
func TestHTTPTargetPlainServer(t *testing.T) {
	f := newHTTPFixture(t)
	f.rc.plain = true
	s := stage(t, f.tg, "p")
	if err := f.tg.Commit(context.Background(), "p", s.dir, s.files); !errors.Is(err, ErrTarget) || !strings.Contains(err.Error(), "501") {
		t.Fatalf("resumable upload to a plain server: %v", err)
	}
	f.rc.mu.Lock()
	f.rc.objects, f.rc.log = map[string]*object{}, nil
	f.rc.mu.Unlock()
	f.tg.ChunkBytes = 0
	f.rc.fault = func(n int, _ *http.Request) fault {
		if n == 1 {
			return drop
		}
		return none
	}
	if err := f.tg.Commit(context.Background(), "p", s.dir, s.files); err != nil {
		t.Fatal(err)
	}
	f.check(t, "p", s)
	if len(f.rc.log) != len(s.files)+1 {
		t.Fatalf("%d requests for %d files and one retry", len(f.rc.log), len(s.files))
	}
}

func TestNewHTTPTarget(t *testing.T) {
	for _, u := range []string{"ftp://h/x", "/relative", "http://", "https://u:p@h/x", "https://h/x?a=1", "https://h/x#f", "https://h/x?", "::"} {
		if _, err := NewHTTPTarget(u, t.TempDir()); err == nil {
			t.Fatalf("%q was taken", u)
		}
	}
	tg, err := NewHTTPTarget("https://store.example/b%20c/", "/s")
	if err != nil {
		t.Fatal(err)
	}
	if got := tg.fileURL("n", "wal/MANIFEST"); got != "https://store.example/b%20c/n/wal/MANIFEST" {
		t.Fatal(got)
	}
	if tg.ChunkBytes != DefaultChunkBytes || tg.Retries != DefaultRetries || tg.Client == nil {
		t.Fatalf("defaults: %+v", tg)
	}
}
