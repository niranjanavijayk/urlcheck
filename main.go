package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// readURLs reads one URL per line, ignoring blank lines and # comments.
func readURLs(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open url file: %w", err)
	}
	defer f.Close()

	var urls []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		urls = append(urls, line)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read url file: %w", err)
	}
	return urls, nil
}

func printResult(r Result) {
	switch r.State() {
	case Up:
		fmt.Printf("%-8s %s  %dms\n", Up, r.URL, r.Duration.Milliseconds())
	case Timeout:
		fmt.Printf("%-8s %s\n         %s\n", Timeout, r.URL, context.DeadlineExceeded)
	default:
		fmt.Printf("%-8s %s\n         %s\n", Down, r.URL, reason(r.Err))
	}
}

// reason returns a short, human-friendly cause. For bad HTTP statuses it
// reports the status; otherwise it reports the innermost (root) error,
// e.g. "no such host". The full wrapped error is still available to callers.
func reason(err error) string {
	if errors.Is(err, ErrBadStatus) {
		return err.Error() // "<url>: bad status: 404"
	}
	root := err
	for e := errors.Unwrap(root); e != nil; e = errors.Unwrap(root) {
		root = e
	}
	return root.Error()
}

func main() {
	file := flag.String("file", "", "path to file with one URL per line (required)")
	workers := flag.Int("workers", 4, "number of concurrent workers")
	timeout := flag.Duration("timeout", DefaultTimeout, "per-request timeout")
	flag.Parse()

	if *file == "" || *workers < 1 {
		flag.Usage()
		os.Exit(2)
	}

	urls, err := readURLs(*file)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	if len(urls) == 0 {
		fmt.Fprintln(os.Stderr, "error: no URLs found in", *file)
		os.Exit(1)
	}

	// Bonus: stop cleanly on Ctrl+C / SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	checker := NewChecker()
	checker.Timeout = *timeout

	start := time.Now()
	var up, down, timedOut, done int
	for r := range Run(ctx, urls, *workers, checker.Check) {
		printResult(r)
		done++
		switch r.State() {
		case Up:
			up++
		case Timeout:
			timedOut++
		default:
			down++
		}
	}

	if ctx.Err() != nil {
		fmt.Printf("\nInterrupted: %d of %d URLs checked\n", done, len(urls))
	}
	fmt.Printf("\nChecked %d URLs in %.2fs\n", done, time.Since(start).Seconds())
	fmt.Printf("%d up  |  %d down  |  %d timed out\n", up, down, timedOut)
}
