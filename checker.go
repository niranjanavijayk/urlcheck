package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// DefaultTimeout is the per-request deadline required by the assignment.
const DefaultTimeout = 3 * time.Second

// ErrBadStatus is wrapped when a server answers with a 4xx/5xx status code.
var ErrBadStatus = errors.New("bad status")

// State is the high-level outcome of one check.
type State string

const (
	Up      State = "UP"
	Down    State = "DOWN"
	Timeout State = "TIMEOUT"
)

// Result is the outcome of checking a single URL.
type Result struct {
	URL      string
	Status   int
	Duration time.Duration
	Err      error
}

// State classifies a Result. Timeouts are detected with errors.Is, which
// works because every error on the way up is wrapped with %w.
func (r Result) State() State {
	switch {
	case r.Err == nil:
		return Up
	case errors.Is(r.Err, context.DeadlineExceeded):
		return Timeout
	default:
		return Down
	}
}

// Checker performs HTTP health checks with a per-request timeout.
type Checker struct {
	Client  *http.Client
	Timeout time.Duration
}

// NewChecker returns a Checker using the default client and 3s timeout.
func NewChecker() *Checker {
	return &Checker{Client: http.DefaultClient, Timeout: DefaultTimeout}
}

// Check sends a GET request to url. Each request gets its own context with
// a deadline derived from the parent ctx, so Ctrl+C or a parent timeout
// also cancels it.
func (c *Checker) Check(ctx context.Context, url string) Result {
	start := time.Now()
	res := Result{URL: url}

	reqCtx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel() // always release the timer

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		res.Err = fmt.Errorf("%s: build request: %w", url, err)
		res.Duration = time.Since(start)
		return res
	}

	resp, err := c.Client.Do(req)
	if err != nil {
		// %w keeps context.DeadlineExceeded reachable via errors.Is.
		res.Err = fmt.Errorf("%s: %w", url, err)
		res.Duration = time.Since(start)
		return res
	}
	defer resp.Body.Close()

	res.Status = resp.StatusCode
	res.Duration = time.Since(start)
	if resp.StatusCode >= 400 {
		res.Err = fmt.Errorf("%s: %w: %d", url, ErrBadStatus, resp.StatusCode)
	}
	return res
}

// CheckFunc is the signature the worker pool needs; it lets tests inject
// a fake checker.
type CheckFunc func(ctx context.Context, url string) Result

// Run checks all urls using a pool of exactly `workers` goroutines and
// streams results on the returned channel as they complete (any order).
//
// Channel ownership:
//   - the producer goroutine closes `jobs` (it is the only sender)
//   - a closer goroutine closes `results` after every worker has exited
//
// If ctx is cancelled the producer stops feeding jobs, workers drain and
// exit, and no goroutine is left blocked.
func Run(ctx context.Context, urls []string, workers int, check CheckFunc) <-chan Result {
	if workers < 1 {
		workers = 1
	}
	jobs := make(chan string)
	results := make(chan Result)

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for u := range jobs {
				select {
				case results <- check(ctx, u):
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	go func() { // producer
		defer close(jobs)
		for _, u := range urls {
			select {
			case jobs <- u:
			case <-ctx.Done():
				return
			}
		}
	}()

	go func() { wg.Wait(); close(results) }()
	return results
}
