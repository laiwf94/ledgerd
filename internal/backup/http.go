package backup

// Uploads with HTTP PUT. Each file of a backup named <name> is put at
// <base>/<name>/<path>, the manifest last. Every request carries
//
//	Repr-Digest: sha-256=:<base64>:      the whole file's SHA-256 (RFC 9530)
//	Content-Digest: sha-256=:<base64>:   the request body's SHA-256, when it has one
//
// so the receiver can check each body and the file it assembles, and must
// answer a request that does not match with 400 (or 422). A file no larger
// than ChunkBytes, or any file when ChunkBytes is 0, is one PUT, which any
// server that takes PUT accepts; a failure retries it from the start.
//
// A larger file is uploaded resumably, in chunks, the way the common
// object stores' resumable PUT works:
//
//	PUT  Content-Range: bytes */<size>          (no body) how much do you hold?
//	PUT  Content-Range: bytes <a>-<b>/<size>    bytes a to b, inclusive
//
// The receiver answers 308 with "Range: bytes=0-<n>" for a file it holds
// the first n+1 bytes of (no Range header: none), or 200, 201 or 204 once it
// holds the whole file and its digest matches Repr-Digest. A receiver that
// holds a different file under the name (another Repr-Digest) discards it
// and answers as if it held none. The upload starts with the question, so
// what an earlier attempt sent is not sent again, then sends a chunk at a
// time from the offset the receiver gives, which may be less than was sent.
// After a failure it waits, asks again and goes on from the answer.
//
// Failures that may pass (a network error, 408, 425, 429 and every 5xx) are
// retried with exponential backoff and jitter, honouring Retry-After, up to
// Retries times in a row without progress; anything else fails the upload at
// once. When the receiver returns Repr-Digest on success it must match.

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// StatusResumeIncomplete is the status a resumable receiver answers with
// while it holds part of a file.
const StatusResumeIncomplete = 308

// HTTPTarget uploads backups with PUT. Use NewHTTPTarget; the zero value
// is not usable.
type HTTPTarget struct {
	base    *url.URL
	staging string

	// Client makes the requests (default: a client with a 1 minute timeout
	// per request).
	Client *http.Client
	// Header is added to every request, such as Authorization.
	Header http.Header
	// ChunkBytes is the most a request carries; files larger than it are
	// uploaded resumably. 0 puts every file in one request.
	ChunkBytes int64
	// Retries is how many failures in a row, without the receiver holding
	// more than before, an upload survives.
	Retries int
	// Backoff is the first wait after a failure, doubling after each up to
	// MaxBackoff.
	Backoff, MaxBackoff time.Duration
	// Log, when set, records each retry.
	Log *slog.Logger

	sleep func(context.Context, time.Duration) error
}

// Defaults for NewHTTPTarget.
const (
	DefaultChunkBytes = 8 << 20
	DefaultRetries    = 8
	DefaultBackoff    = 250 * time.Millisecond
	DefaultMaxBackoff = 30 * time.Second
)

// NewHTTPTarget returns a target that uploads to base, an http or https URL
// without a query, fragment or credentials, staging each backup under the
// local directory staging first.
func NewHTTPTarget(base, staging string) (*HTTPTarget, error) {
	u, err := url.Parse(base)
	if err != nil {
		return nil, fmt.Errorf("backup URL: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("backup URL must be an absolute http or https URL")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("backup URL must not have credentials, a query or a fragment")
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	u.RawPath = ""
	return &HTTPTarget{
		base: u, staging: staging,
		Client:     &http.Client{Timeout: time.Minute},
		ChunkBytes: DefaultChunkBytes, Retries: DefaultRetries,
		Backoff: DefaultBackoff, MaxBackoff: DefaultMaxBackoff,
		sleep: sleepCtx,
	}, nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// fileURL is <base>/<name>/<p>, each element escaped.
func (t *HTTPTarget) fileURL(name, p string) string {
	u := *t.base
	u.Path = t.base.Path + "/" + name + "/" + p
	return u.String()
}

// Location is <base>/<name>/.
func (t *HTTPTarget) Location(name string) string {
	u := *t.base
	u.Path = t.base.Path + "/" + name + "/"
	return u.String()
}

// Stage returns <staging>/.<name>.partial.
func (t *HTTPTarget) Stage(name string) (string, error) { return stageIn(t.staging, name) }

// Exists asks for <base>/<name>/backup.json with HEAD: kept when it answers
// 2xx, not kept on 404 or 410.
func (t *HTTPTarget) Exists(ctx context.Context, name string) (bool, error) {
	if err := checkName(name); err != nil {
		return false, err
	}
	target := t.fileURL(name, "backup.json")
	var exists bool
	err := t.retry(ctx, target, func() (bool, error) {
		resp, err := t.do(ctx, http.MethodHead, target, nil, 0, nil)
		if err != nil {
			return false, err
		}
		drain(resp)
		switch {
		case resp.StatusCode/100 == 2:
			exists = true
			return true, nil
		case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
			return true, nil
		}
		return false, statusError(http.MethodHead, target, resp)
	})
	return exists, err
}

// Commit uploads every file in order, checking each against files first,
// and removes dir once the manifest is uploaded.
func (t *HTTPTarget) Commit(ctx context.Context, name, dir string, files []File) error {
	if err := checkName(name); err != nil {
		return err
	}
	for _, f := range files {
		if err := checkPath(f.Path); err != nil {
			return err
		}
		if err := t.upload(ctx, name, filepath.Join(dir, filepath.FromSlash(f.Path)), f); err != nil {
			return err
		}
	}
	return os.RemoveAll(dir)
}

// upload puts one file.
func (t *HTTPTarget) upload(ctx context.Context, name, local string, f File) error {
	size, sum, err := hashFile(local, f)
	if err != nil {
		return err
	}
	file, err := os.Open(local)
	if err != nil {
		return err
	}
	defer file.Close()
	target := t.fileURL(name, f.Path)
	repr := digest(sum)
	if t.ChunkBytes <= 0 || size <= t.ChunkBytes {
		return t.retry(ctx, target, func() (bool, error) {
			// The body is the whole file, so its digest is the file's.
			resp, err := t.do(ctx, http.MethodPut, target, io.NewSectionReader(file, 0, size), size, http.Header{
				"Repr-Digest": {repr}, "Content-Digest": {repr},
			})
			if err != nil {
				return false, err
			}
			defer drain(resp)
			if resp.StatusCode/100 != 2 {
				return false, statusError(http.MethodPut, target, resp)
			}
			return true, checkRepr(target, resp, repr)
		})
	}
	return t.resumable(ctx, target, file, size, repr)
}

// resumable uploads a file in chunks, from the offset the receiver holds.
func (t *HTTPTarget) resumable(ctx context.Context, target string, file *os.File, size int64, repr string) error {
	offset := int64(-1) // unknown: ask first
	// best is the most the receiver has held: only holding more than that
	// is progress, so a receiver that keeps losing what it was sent still
	// runs out the retries.
	best := int64(0)
	return t.retry(ctx, target, func() (bool, error) {
		if offset < 0 {
			resp, err := t.do(ctx, http.MethodPut, target, nil, 0, http.Header{
				"Repr-Digest": {repr}, "Content-Range": {fmt.Sprintf("bytes */%d", size)},
			})
			if err != nil {
				return false, err
			}
			drain(resp)
			done, held, err := resumeState(target, resp, size, repr)
			if err != nil || done {
				return done, err
			}
			// Not progress: what it holds may be what it held before.
			offset, best = held, max(best, held)
			return false, nil
		}
		n := min(t.ChunkBytes, size-offset)
		csum, err := hashSection(file, offset, n)
		if err != nil {
			return false, err
		}
		resp, err := t.do(ctx, http.MethodPut, target, io.NewSectionReader(file, offset, n), n, http.Header{
			"Repr-Digest":    {repr},
			"Content-Digest": {digest(csum)},
			"Content-Range":  {fmt.Sprintf("bytes %d-%d/%d", offset, offset+n-1, size)},
		})
		if err != nil {
			offset = -1
			return false, err
		}
		drain(resp)
		done, held, err := resumeState(target, resp, size, repr)
		if err != nil {
			if retryable(err) {
				offset = -1
			}
			return false, err
		}
		if done {
			if offset+n != size {
				return false, fmt.Errorf("%w: PUT %s: the receiver says the upload is complete at byte %d of %d", ErrTarget, target, offset+n, size)
			}
			return true, nil
		}
		sent := offset
		offset = held
		if held > best {
			best = held
			return false, errProgress
		}
		return false, &retryError{fmt.Errorf("%w: PUT %s: the receiver kept nothing new of bytes %d-%d", ErrTarget, target, sent, sent+n-1), 0}
	})
}

// resumeState reads a resumable receiver's answer: done, or how many bytes
// it holds.
func resumeState(target string, resp *http.Response, size int64, repr string) (bool, int64, error) {
	switch {
	case resp.StatusCode/100 == 2:
		return true, size, checkRepr(target, resp, repr)
	case resp.StatusCode != StatusResumeIncomplete:
		return false, 0, statusError(http.MethodPut, target, resp)
	}
	r := resp.Header.Get("Range")
	if r == "" {
		return false, 0, nil
	}
	last, ok := strings.CutPrefix(r, "bytes=0-")
	n, err := strconv.ParseInt(last, 10, 64)
	if !ok || err != nil || n < 0 || n >= size {
		return false, 0, fmt.Errorf("%w: PUT %s: the receiver answered 308 with Range %q for a file of %d bytes", ErrTarget, target, r, size)
	}
	return false, n + 1, nil
}

// errProgress makes retry call again at once, with the failure count reset.
var errProgress = errors.New("progress")

// retryError is a failure that may pass, with the wait the receiver asked for.
type retryError struct {
	err   error
	after time.Duration
}

func (e *retryError) Error() string { return e.err.Error() }
func (e *retryError) Unwrap() error { return e.err }

func retryable(err error) bool {
	var r *retryError
	return errors.As(err, &r)
}

// retry calls step until it reports done, fails with an error that is not
// retryable, or fails Retries+1 times in a row. A step that returns
// errProgress is called again at once and resets the count.
func (t *HTTPTarget) retry(ctx context.Context, target string, step func() (bool, error)) error {
	failures := 0
	wait := t.Backoff
	for {
		done, err := step()
		switch {
		case done && err == nil:
			return nil
		case errors.Is(err, errProgress):
			failures, wait = 0, t.Backoff
			continue
		case err == nil:
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var r *retryError
		if !errors.As(err, &r) {
			return err
		}
		failures++
		if failures > t.Retries {
			return fmt.Errorf("%w (after %d attempts)", err, failures)
		}
		d := wait/2 + rand.N(wait/2+1)
		if r.after > d {
			d = min(r.after, t.MaxBackoff)
		}
		if t.Log != nil {
			t.Log.Warn("backup upload retrying", "url", target, "attempt", failures, "wait", d.String(), "error", err.Error())
		}
		if err := t.sleep(ctx, d); err != nil {
			return err
		}
		wait = min(wait*2, t.MaxBackoff)
	}
}

// do sends one request. A transport failure comes back as a retryError.
func (t *HTTPTarget) do(ctx context.Context, method, target string, body io.Reader, n int64, h http.Header) (*http.Response, error) {
	if body == nil || n == 0 {
		body = http.NoBody // not sent chunked
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, err
	}
	req.ContentLength = n
	for k, v := range t.Header {
		req.Header[k] = v
	}
	for k, v := range h {
		req.Header[k] = v
	}
	resp, err := t.Client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return nil, &retryError{fmt.Errorf("%w: %s %s: %v", ErrTarget, method, target, err), 0}
	}
	return resp, nil
}

// statusError describes an unexpected answer; it is retryable for 408, 425,
// 429 and 5xx.
func statusError(method, target string, resp *http.Response) error {
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	err := fmt.Errorf("%w: %s %s: %s", ErrTarget, method, target, resp.Status)
	if s := strings.TrimSpace(string(msg)); s != "" {
		err = fmt.Errorf("%w: %s", err, s)
	}
	switch c := resp.StatusCode; {
	case c == http.StatusRequestTimeout, c == http.StatusTooEarly, c == http.StatusTooManyRequests, c >= 500:
		var after time.Duration
		if s, perr := strconv.Atoi(resp.Header.Get("Retry-After")); perr == nil && s > 0 {
			after = time.Duration(s) * time.Second
		}
		return &retryError{err, after}
	}
	return err
}

// checkRepr fails when the receiver reports a digest other than ours.
func checkRepr(target string, resp *http.Response, want string) error {
	got := resp.Header.Get("Repr-Digest")
	if got == "" {
		return nil
	}
	for _, d := range strings.Split(got, ",") {
		if alg, _, ok := strings.Cut(strings.TrimSpace(d), "="); ok && alg == "sha-256" {
			if strings.TrimSpace(d) != want {
				return fmt.Errorf("%w: PUT %s: the receiver holds %s, the file is %s", ErrTarget, target, strings.TrimSpace(d), want)
			}
			return nil
		}
	}
	return nil
}

// digest formats a SHA-256 as an RFC 9530 field value.
func digest(sum []byte) string { return "sha-256=:" + base64.StdEncoding.EncodeToString(sum) + ":" }

// hashSection returns the SHA-256 of n bytes at off, read through a small
// buffer: a chunk is hashed, then sent from the file, never held whole.
func hashSection(f *os.File, off, n int64) ([]byte, error) {
	h := sha256.New()
	if got, err := io.Copy(h, io.NewSectionReader(f, off, n)); err != nil || got != n {
		return nil, fmt.Errorf("reading %s at %d: %d of %d bytes: %v", f.Name(), off, got, n, err)
	}
	return h.Sum(nil), nil
}

// drain reads what is left of a body, so the connection is reused.
func drain(resp *http.Response) {
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
}
