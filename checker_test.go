package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("/missing", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	mux.HandleFunc("/boom", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) })
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestCheck(t *testing.T) {
	srv := newServer(t)

	// A server that is started and immediately closed gives a
	// deterministic "connection refused" with no real network needed.
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()

	tests := []struct {
		name       string
		url        string
		wantState  State
		wantStatus int
		wantErrIs  error // nil means "any / none"
	}{
		{"healthy", srv.URL + "/ok", Up, 200, nil},
		{"not found", srv.URL + "/missing", Down, 404, ErrBadStatus},
		{"server error", srv.URL + "/boom", Down, 500, ErrBadStatus},
		{"timeout", srv.URL + "/slow", Timeout, 0, context.DeadlineExceeded},
		{"connection refused", deadURL, Down, 0, nil},
		{"malformed url", "http://[::1", Down, 0, nil},
	}

	c := &Checker{Client: http.DefaultClient, Timeout: 200 * time.Millisecond}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := c.Check(context.Background(), tc.url)
			if got.State() != tc.wantState {
				t.Errorf("state = %s, want %s (err=%v)", got.State(), tc.wantState, got.Err)
			}
			if got.Status != tc.wantStatus {
				t.Errorf("status = %d, want %d", got.Status, tc.wantStatus)
			}
			if tc.wantErrIs != nil && !errors.Is(got.Err, tc.wantErrIs) {
				t.Errorf("errors.Is(err, %v) = false; err = %v", tc.wantErrIs, got.Err)
			}
			if tc.wantState != Up && got.Err == nil {
				t.Error("expected a non-nil error")
			}
		})
	}
}

func TestCheckErrorMentionsURL(t *testing.T) {
	srv := newServer(t)
	c := &Checker{Client: http.DefaultClient, Timeout: 100 * time.Millisecond}
	url := srv.URL + "/slow"
	got := c.Check(context.Background(), url)
	if got.Err == nil || !strings.Contains(got.Err.Error(), url) {
		t.Fatalf("error %v should contain URL %q", got.Err, url)
	}
}

func TestCheckParentCancel(t *testing.T) {
	srv := newServer(t)
	c := &Checker{Client: http.DefaultClient, Timeout: 5 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got := c.Check(ctx, srv.URL+"/ok")
	if !errors.Is(got.Err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", got.Err)
	}
}

func TestRunReturnsEveryResult(t *testing.T) {
	tests := []struct {
		name    string
		n       int
		workers int
	}{
		{"one worker", 5, 1},
		{"fewer workers than jobs", 20, 3},
		{"more workers than jobs", 2, 10},
		{"zero workers falls back to one", 4, 0},
		{"no urls", 0, 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			urls := make([]string, tc.n)
			for i := range urls {
				urls[i] = "u" + string(rune('a'+i))
			}
			fake := func(ctx context.Context, u string) Result { return Result{URL: u, Status: 200} }

			seen := map[string]bool{}
			for r := range Run(context.Background(), urls, tc.workers, fake) {
				seen[r.URL] = true
			}
			if len(seen) != tc.n {
				t.Fatalf("got %d distinct results, want %d", len(seen), tc.n)
			}
		})
	}
}

// The pool must never run more than `workers` checks at the same time.
func TestRunBoundsConcurrency(t *testing.T) {
	const workers, jobs = 3, 12
	var running, peak atomic.Int64

	fake := func(ctx context.Context, u string) Result {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		running.Add(-1)
		return Result{URL: u, Status: 200}
	}

	urls := make([]string, jobs)
	for i := range urls {
		urls[i] = "x"
	}
	for range Run(context.Background(), urls, workers, fake) {
	}
	if peak.Load() > workers {
		t.Fatalf("peak concurrency %d exceeded %d workers", peak.Load(), workers)
	}
	if peak.Load() < 2 {
		t.Fatalf("peak concurrency %d: work was not concurrent", peak.Load())
	}
}

// Proof of concurrency: total time ~ slowest batch, not the sum.
func TestRunIsFasterThanSequential(t *testing.T) {
	const jobs, each = 8, 100 * time.Millisecond
	fake := func(ctx context.Context, u string) Result {
		time.Sleep(each)
		return Result{URL: u}
	}
	urls := make([]string, jobs)
	start := time.Now()
	for range Run(context.Background(), urls, 8, fake) {
	}
	if el := time.Since(start); el > jobs*each/2 {
		t.Fatalf("took %v; expected well under sequential %v", el, jobs*each)
	}
}

// Cancelling the context must stop the pool and close the results channel
// (no goroutine left blocked).
func TestRunStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fake := func(ctx context.Context, u string) Result {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
		return Result{URL: u, Err: ctx.Err()}
	}
	urls := make([]string, 100)
	ch := Run(ctx, urls, 4, fake)
	time.AfterFunc(50*time.Millisecond, cancel)

	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not shut down after cancel")
	}
}

func TestReadURLs(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    []string
	}{
		{"simple", "http://a\nhttp://b\n", []string{"http://a", "http://b"}},
		{"blank lines and comments", "# comment\n\nhttp://a\n  http://b  \n\n", []string{"http://a", "http://b"}},
		{"empty file", "", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "urls.txt")
			if err := os.WriteFile(p, []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			got, err := readURLs(p)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReadURLsMissingFile(t *testing.T) {
	if _, err := readURLs(filepath.Join(t.TempDir(), "nope.txt")); err == nil {
		t.Fatal("expected error for missing file")
	}
}

func BenchmarkRun(b *testing.B) {
	fake := func(ctx context.Context, u string) Result { return Result{URL: u, Status: 200} }
	urls := make([]string, 100)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for range Run(context.Background(), urls, 8, fake) {
		}
	}
}
