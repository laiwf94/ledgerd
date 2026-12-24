package backup

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// receiver is a resumable PUT receiver as http.go describes it, kept in
// memory, with faults a test can inject before each request is handled.
type receiver struct {
	t *testing.T
	// plain makes it a server that knows nothing of Content-Range or
	// digests: it stores every PUT body whole and refuses ranges with 501.
	plain bool

	mu      sync.Mutex
	objects map[string]*object
	log     []request
	bytesIn int64
	// fault, when set, is asked about every request, numbered from 1,
	// before it is handled.
	fault func(n int, r *http.Request) fault
}

type object struct {
	data     []byte
	repr     string
	complete bool
	// order is when the object was completed, counted from 1.
	order int
}

// request is what the receiver saw of one request.
type request struct {
	method, path, contentRange, auth string
	bytes                            int64
}

type fault int

const (
	none fault = iota
	unavailable
	throttled // 429 with Retry-After: 3
	drop      // read half the body, then cut the connection without an answer
	half      // keep only the first half of the chunk
	forbidden
	lie    // answer success with a digest of something else
	forget // lose everything held of the file, and say so
)

func newReceiver(t *testing.T) *receiver {
	return &receiver{t: t, objects: map[string]*object{}}
}

func (rc *receiver) completed() int {
	n := 0
	for _, o := range rc.objects {
		if o.complete {
			n++
		}
	}
	return n
}

func (rc *receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rc.mu.Lock()
	n := len(rc.log) + 1
	rc.log = append(rc.log, request{method: r.Method, path: r.URL.Path, contentRange: r.Header.Get("Content-Range"), auth: r.Header.Get("Authorization"), bytes: r.ContentLength})
	f := none
	if rc.fault != nil {
		f = rc.fault(n, r)
	}
	rc.mu.Unlock()

	switch f {
	case unavailable:
		http.Error(w, "try later", http.StatusServiceUnavailable)
		return
	case throttled:
		w.Header().Set("Retry-After", "3")
		http.Error(w, "slow down", http.StatusTooManyRequests)
		return
	case forbidden:
		http.Error(w, "no", http.StatusForbidden)
		return
	case drop:
		io.CopyN(io.Discard, r.Body, r.ContentLength/2)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			rc.t.Errorf("hijack: %v", err)
			return
		}
		conn.Close()
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.bytesIn += int64(len(body))
	o := rc.objects[r.URL.Path]
	switch r.Method {
	case http.MethodHead:
		if o == nil || !o.complete {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Repr-Digest", o.repr)
		w.WriteHeader(http.StatusOK)
		return
	case http.MethodPut:
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	cr := r.Header.Get("Content-Range")
	if rc.plain {
		if cr != "" {
			w.WriteHeader(http.StatusNotImplemented)
			return
		}
		rc.objects[r.URL.Path] = &object{data: body, complete: true, order: rc.completed() + 1}
		w.WriteHeader(http.StatusCreated)
		return
	}
	repr := r.Header.Get("Repr-Digest")
	if repr == "" {
		http.Error(w, "Repr-Digest is required", http.StatusBadRequest)
		return
	}
	if cd := r.Header.Get("Content-Digest"); cd != "" && cd != sha(body) {
		http.Error(w, "Content-Digest does not match the body", http.StatusBadRequest)
		return
	}
	if o != nil && o.repr != repr {
		// Another file under this name: discard it.
		delete(rc.objects, r.URL.Path)
		o = nil
	}
	finish := func(o *object, status int) {
		if sha(o.data) != o.repr {
			delete(rc.objects, r.URL.Path)
			http.Error(w, "the file does not match Repr-Digest", http.StatusBadRequest)
			return
		}
		if !o.complete {
			o.complete, o.order = true, rc.completed()+1
		}
		if f == lie {
			w.Header().Set("Repr-Digest", sha([]byte("something else")))
		} else {
			w.Header().Set("Repr-Digest", o.repr)
		}
		w.WriteHeader(status)
	}
	incomplete := func(o *object) {
		if o != nil && len(o.data) > 0 {
			w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", len(o.data)-1))
		}
		w.WriteHeader(StatusResumeIncomplete)
	}
	if cr == "" {
		o = &object{data: body, repr: repr}
		rc.objects[r.URL.Path] = o
		finish(o, http.StatusCreated)
		return
	}
	spec, ok := strings.CutPrefix(cr, "bytes ")
	rng, total, ok2 := strings.Cut(spec, "/")
	size, err := strconv.Atoi(total)
	if !ok || !ok2 || err != nil {
		http.Error(w, "bad Content-Range", http.StatusBadRequest)
		return
	}
	if rng == "*" {
		if o != nil && o.complete {
			finish(o, http.StatusOK)
			return
		}
		incomplete(o)
		return
	}
	a, b, _ := strings.Cut(rng, "-")
	first, err1 := strconv.Atoi(a)
	last, err2 := strconv.Atoi(b)
	if err1 != nil || err2 != nil || last-first+1 != len(body) || last >= size {
		http.Error(w, "Content-Range does not match the body", http.StatusBadRequest)
		return
	}
	if o == nil {
		o = &object{repr: repr}
		rc.objects[r.URL.Path] = o
	}
	if o.complete {
		finish(o, http.StatusOK)
		return
	}
	if first > len(o.data) {
		incomplete(o) // a gap: the sender asks again
		return
	}
	if f == half {
		body = body[:len(body)/2]
	}
	if f == forget {
		o.data = nil
		incomplete(o)
		return
	}
	o.data = append(o.data[:first], body...)
	if len(o.data) == size {
		finish(o, http.StatusCreated)
		return
	}
	incomplete(o)
}

func sha(b []byte) string {
	s := sha256.Sum256(b)
	return digest(s[:])
}

// writeTree writes every complete object under prefix into dir.
func (rc *receiver) writeTree(t *testing.T, prefix, dir string) {
	t.Helper()
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for p, o := range rc.objects {
		rel, ok := strings.CutPrefix(p, prefix)
		if !ok || !o.complete {
			continue
		}
		dst := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, o.data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
