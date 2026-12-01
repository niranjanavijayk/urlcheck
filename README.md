# urlcheck: Concurrent URL Health Checker

**Go Advanced Assignment**

A command-line tool, written in Go, that checks many URLs concurrently and
reports whether each one is **UP**, **DOWN** or **TIMEOUT**.

| | |
|---|---|
| Author | NIRANJANA VIJAY K |
| Repository | https://github.com/niranjanavijayk/urlcheck |
| Go version | 1.22 or newer |
| Dependencies | None (standard library only) |

---

## 1. Task

Build a command-line tool that checks many URLs at once and reports their status.

| # | Requirement | Where it is implemented |
|---|---|---|
| 1 | Read URLs from a file, one per line (flag `-file`) | `readURLs` in `main.go` |
| 2 | Check them with a worker pool of N goroutines (flag `-workers`) | `Run` in `checker.go` |
| 3 | Give each request a 3-second context timeout | `Checker.Check` uses `context.WithTimeout` (`DefaultTimeout = 3s`) |
| 4 | Wrap errors with the URL; detect timeouts with `errors.Is` | `fmt.Errorf("%s: %w", url, err)` and `Result.State()` |
| 5 | Print each result, then a summary and the total time | `printResult` and the summary in `main.go` |
| 6 | Write table-driven tests that pass with `-race` | `checker_test.go` |

**Rules:** standard library only (`net/http`, `context`, `sync`, `flag`); code must pass `go vet` and `gofmt`.

**Bonus:** `errgroup.SetLimit` rewrite, benchmark, clean stop on Ctrl+C (status in [section 8](#8-bonus-items)).

---

## 2. Project structure

```
urlcheck/
├── go.mod
├── main.go             CLI: flags, file reading, output, summary, Ctrl+C handling
├── checker.go          Result type, Checker.Check (HTTP + timeout), Run (worker pool)
├── checker_test.go     Table-driven tests, pool tests, benchmark
├── urls.txt            Sample input (includes a URL that always times out)
├── slowserver/
│   └── main.go         Local test server: /slow hangs for 10s, /ok replies at once
├── screenshots/        Proof of runs
└── README.md
```

---

## 3. How to run

```bash
# Optional: start the local slow server in a second terminal (listens on :9000)
go run ./slowserver

# Run the checker
go run . -file urls.txt -workers 4
```

### Flags

| Flag | Default | Description |
|---|---|---|
| `-file` | *(required)* | Path to a file with one URL per line. Blank lines and lines starting with `#` are ignored. |
| `-workers` | `4` | Number of concurrent worker goroutines (minimum 1). |
| `-timeout` | `3s` | Per-request timeout. The assignment value is 3 seconds. |

### Sample output

Real run with 4 workers on the sample `urls.txt` (10 URLs):

```
UP       https://github.com  188ms
UP       https://gobyexample.com  241ms
UP       https://pkg.go.dev  426ms
DOWN     https://example.invalid
         lookup example.invalid: no such host
UP       http://localhost:9000/ok  2ms
DOWN     https://www.wikipedia.org
         https://www.wikipedia.org: bad status: 403
DOWN     https://this-domain-does-not-exist-12345.com
         lookup this-domain-does-not-exist-12345.com: no such host
DOWN     https://httpbin.org/status/404
         https://httpbin.org/status/404: bad status: 404
UP       https://go.dev  1203ms
TIMEOUT  http://localhost:9000/slow
         context deadline exceeded

Checked 10 URLs in 3.45s
5 up  |  4 down  |  1 timed out
```

Results print in **completion order**, not input order, because workers finish
at different times. The total time is close to the slowest request (about 3s,
because of the timeout), not the sum of all requests. That shows the work is
running concurrently. With 10 workers the same list finishes in 3.00s (see
Figure 3).

---

## 4. Implementation

### 4.1 Worker pool (`Run`)

`Run(ctx, urls, workers, check)` starts exactly `workers` goroutines. They read
URLs from a `jobs` channel and send outcomes to a `results` channel.

```
producer ──► jobs ──► worker 1 ─┐
                  ├─► worker 2 ─┼──► results ──► main (prints)
                  └─► worker N ─┘
```

Channel ownership is explicit, so nothing is closed twice or left blocked:

1. The **producer** goroutine is the only sender on `jobs`, so it closes `jobs`.
2. Each worker exits when `jobs` is closed (its `range` loop ends).
3. A **closer** goroutine waits on a `sync.WaitGroup`, then closes `results`.
   This ends the `range` loop in `main`.

Every send and receive also `select`s on `ctx.Done()`. If the context is
cancelled, all goroutines exit, so there are no goroutine leaks.

### 4.2 Per-request timeout (`Checker.Check`)

Each request creates its own context with
`context.WithTimeout(parent, 3*time.Second)` and calls `defer cancel()`.
Because it derives from the parent context, cancelling the parent (Ctrl+C)
also cancels in-flight requests.

### 4.3 Error handling

- Every error is wrapped with the URL using `%w`:
  `fmt.Errorf("%s: %w", url, err)`.
- `Result.State()` classifies each result:

  | Condition | State |
  |---|---|
  | `Err == nil` | `UP` |
  | `errors.Is(err, context.DeadlineExceeded)` | `TIMEOUT` |
  | anything else (DNS failure, connection refused, HTTP 4xx/5xx) | `DOWN` |

- HTTP 4xx/5xx responses wrap the sentinel error `ErrBadStatus`, so they can be
  identified with `errors.Is(err, ErrBadStatus)`.
- Errors are never compared with `==`.

### 4.4 Choosing the worker count

URL checking is I/O-bound: each goroutine spends most of its time waiting on
the network, so the worker count is not limited by CPU cores. The default is
**4**, which matches the sample run. For longer lists, 10 to 20 workers reduce
total time. Going much higher risks hitting file-descriptor limits and
rate limiting on the target servers, and it opens more connections than
needed. The `-workers` flag lets you tune this per run.

Measured on the 10-URL sample list: 4 workers finished in 3.45s and 10 workers
in 3.00s, which is the 3-second timeout of the slowest URL.

---

## 5. Testing

```bash
go test -race -count=1 ./...        # pass/fail summary
go test -race -count=1 -v ./...     # lists every test and sub-test
```

On Windows, `-race` needs cgo: install a C compiler (gcc) and set
`CGO_ENABLED=1` (PowerShell: `$env:CGO_ENABLED=1`).

| Test | What it verifies |
|---|---|
| `TestCheck` (table-driven) | Healthy (200), 404, 500, timeout, connection refused, and malformed URL each give the correct state, status and `errors.Is` result |
| `TestCheckErrorMentionsURL` | The wrapped error message contains the URL |
| `TestCheckParentCancel` | Cancelling the parent context surfaces `context.Canceled` |
| `TestRunReturnsEveryResult` (table-driven) | Every URL gets a result for 1 worker, fewer or more workers than jobs, 0 workers (falls back to 1), and an empty list |
| `TestRunBoundsConcurrency` | Never more than N checks run at the same time |
| `TestRunIsFasterThanSequential` | Total time is well under the sequential sum |
| `TestRunStopsOnCancel` | Cancelling the context shuts the pool down and closes `results` |
| `TestReadURLs` (table-driven) | Blank lines, comments and whitespace are handled; a missing file returns an error |

All tests use local `httptest` servers or fake check functions, so they need
no internet access.

---

## 6. Code quality checks

```bash
go vet ./...       # no output expected
gofmt -l .         # no output means all files are formatted
```

---

## 7. Benchmark

```bash
go test -bench=. -benchmem
```

In PowerShell, quote the flag: `go test '-bench=.' -benchmem`.

`BenchmarkRun` measures the pool overhead using a fake checker with 100 URLs
and 8 workers. Measured result (Intel Core i5-1235U, Windows):

```
BenchmarkRun-12    13657    96690 ns/op    844 B/op    13 allocs/op
```

That is about 97 µs to schedule and collect 100 checks, so the pool itself adds
very little cost compared with network requests.

---

## 8. Bonus items

| Bonus | Status |
|---|---|
| Add a benchmark | Done (`BenchmarkRun`) |
| Stop cleanly on Ctrl+C | Done, see Figure 7 (`signal.NotifyContext`; prints how many URLs were checked before the interrupt) |
| Rewrite the pool with `errgroup.SetLimit` | Not done. `errgroup` lives in `golang.org/x/sync`, which is outside the standard-library-only core. |

---

## 9. Screenshots

Proof of the tool running, tested, and passing quality checks.

### Figure 1: Local slow server started
Starts `slowserver` on port 9000. Its `/slow` endpoint hangs for 10 seconds, so it is used to exercise the timeout path.

```bash
go run ./slowserver
```

![Figure 1: Local slow server started](screenshots/01-slowserver.png)

### Figure 2: Sample run with 4 workers
Shows all three outcomes: **UP**, **DOWN** (HTTP 403/404 and DNS failures) and **TIMEOUT**, followed by the summary and total time.

```bash
go run . -file urls.txt -workers 4
```

![Figure 2: Sample run showing UP, DOWN and TIMEOUT results](screenshots/02-run.png)

### Figure 3: Total time is about 3 seconds
The program reports `Checked 10 URLs in 3.00s`, which is the slowest request (the 3-second timeout), not the sum of all requests. This shows the checks run concurrently. `TotalSeconds` from `Measure-Command` is slightly higher because `go run` compiles first.

```powershell
Measure-Command { go run . -file urls.txt -workers 10 | Out-Default }
```

![Figure 3: Total run time is about 3s](screenshots/03-timing.png)

### Figure 4: Tests pass with the race detector
The test suite passes with the race detector enabled.

```powershell
go test -race -count=1 ./...
```

![Figure 4: go test -race passing](screenshots/04-test-race.png)

### Figure 5: `go vet` and `gofmt` are clean
No warnings from `go vet`, and `gofmt -l .` lists no files.

```powershell
go vet ./...; gofmt -l .; echo clean
```

![Figure 5: go vet and gofmt report no issues](screenshots/05-vet-fmt.png)

### Figure 6 (bonus): Benchmark
Benchmark of the worker pool using a fake checker (about 97 µs, 844 B and 13 allocations per run of 100 URLs).

```powershell
go test '-bench=.' -benchmem
```

![Figure 6: Benchmark output](screenshots/06-bench.png)

### Figure 7 (bonus): Clean stop on Ctrl+C
Pressing Ctrl+C mid-run stops the tool immediately and reports how many URLs were checked. The URL in progress is reported as DOWN (interrupt), not TIMEOUT.

```powershell
.\urlcheck.exe -file urls.txt -workers 1 -timeout 10s
```

![Figure 7: Clean stop on Ctrl+C](screenshots/07-ctrl-c.png)

---

## 10. Limitations

- Only `GET` requests are sent; redirects are followed by the default HTTP client.
- URLs that return HTTP 4xx or 5xx are reported as **DOWN** together with the status code.
- The output order depends on which worker finishes first.