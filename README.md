# LogFlow — SIS 2: Concurrent Processing

LogFlow validates and analyzes batches of timestamped log lines in memory. Each task has a unique ID, status and result containing total, INFO, WARN, ERROR counts and error percentage. No external dependencies are required.

## Run

```sh
go run .
go test ./...
go test -race ./...
go vet ./...
gofmt -l .
```

On Windows the race detector requires CGO and a compatible C compiler (e.g. MinGW-w64 GCC). The module retains the original Go version from SIS 1.

## Architecture

```text
CreateTask -> in-memory storage (map[int]Task)
Submit(id) -> buffered channel (capacity 5)
                  |       |       |
               worker  worker  worker
                  |       |       |
              Process logs outside lock
                          |
              save result under RWMutex
```

`NewService(LogProcessor{})` creates a service. `Start(3, 5)` starts three reusable workers and a queue for five waiting task IDs. The worker count and capacity are configurable (at least two workers and positive capacity). `CreateTask` validates and stores a pending task. `Submit(id)` is nonblocking; it returns immediately on acceptance or returns `ErrQueueFull` if no queue space is available. A rejected task remains pending and may be submitted later. Workers consume IDs from the channel, process independent batches and store results by ID. Completion order is unspecified. `GetTask(id)` returns a snapshot and can run concurrently with workers.

## Lifecycle

```text
Pending -> Queued -> Processing -> Completed
                            |----> Failed
```

Only pending tasks can be submitted. Duplicate submissions and resubmissions of completed or failed tasks are rejected. Failed tasks retain an error message and no successful result. Queue-full and stopped-pool errors do not change task status. Creation and retrieval remain available after shutdown; submission is rejected.

The original synchronous `ProcessTask` API remains available before the pool starts, preserving SIS 1 tests and retry-on-error behavior. Once a pool is started, processing must use Submit to enforce the worker limit. The pool is single-use and cannot restart. Starting while synchronous processing is active is rejected.

## Synchronization

`Service.mu` protects the task map, next ID, pool lifecycle, and atomic check/update operations. `GetTask` uses a read lock. `Submit` checks the status, sends without blocking and records Queued under the same write lock; a worker cannot transition to Processing until that lock is released. No lock is held during actual log analysis. Stored logs and results are copied before exposure to callers; the processor receives its own log slice. Processor implementations must support concurrent calls to Validate and Process; the default stateless LogProcessor does.

## Shutdown

`Shutdown` acquires the same write lock as Submit, marks the pool stopped, and closes its queue exactly once. This prevents send-on-closed-channel races. It releases the lock before waiting on the worker WaitGroup. Workers range over the queue, draining all accepted tasks before returning. Multiple shutdown calls are safe. Shutdown before Start is a no-op. Running tasks are not forcibly interrupted.

## Tests

The original SIS 1 tests cover validation, IDs, retrieval, results, duplicate processing and isolation. New tests use channel barriers to prove overlapping processing, bounded concurrency, full queue rejection, lifecycle, failures, concurrent access, duplicate submissions and shutdown safety. Timeouts are test safeguards, not artificial processing delays.
