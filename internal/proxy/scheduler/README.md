# Scheduler Package

The `scheduler` package owns the proxy's task queues and the scheduling loops
that drive task execution. It was extracted verbatim from the proxy root
package's `task_scheduler.go` (issue #44761) and now depends only on the shared
task model (`taskmodel`) plus `pkg/v3`.

## Overview

The proxy exposes four task queues:

- **DdQueue** (definition) — DDL tasks such as create/drop collection, alias,
  index, database, resource-group operations.
- **DmQueue** (manipulation) — DML tasks: insert/delete/upsert.
- **DqQueue** (query) — search and query tasks, with a separate queue for
  requery and lexical highlight tasks. Each queue has its own dispatch loop
  and worker pool so a Search waiting on a subtask can finish even when the
  main pool is full. Each queue admits up to `proxy.maxTaskNum` pending
  tasks. External Search and Query requests use the main queue.
- **DcQueue** (control) — data-control operations such as flush.

RPC handlers and Search tasks enqueue work. Each task runs
`PreExecute -> Execute -> PostExecute` under bounded concurrency.

DML uses execution slots: a read-dependent upsert releases its slot while waiting
for readiness or read-retry backoff, and reacquires it for every read and before
continuing the mutation. Suspended tasks retain their stack and appear in the
active task registry, but do not count against `MaxTaskNum` execution slots.
The unissued queue remains bounded. Read retries have a separate `MaxTaskNum`
capacity; additional read-dependent upserts fail with `TooManyRequests` instead
of queuing readiness waits ahead of ordinary DML. This bounds suspended requests
without retaining the old pool's total in-flight limit. RPC cancellation and
deadlines still apply. Scheduler shutdown cancels readiness waits and slot
acquisition, without waiting for ordinary DML to finish.

## Responsibilities

1. **Queues** (`DdTaskQueue`, `DmTaskQueue`, `DqTaskQueue`, `DcTaskQueue`) —
   each maintains an unissued list and an active map, plus the enqueue/dequeue
   and task-lookup primitives.
2. **`TaskScheduler`** — owns the queues and their loops (`definitionLoop`,
   `controlLoop`, `manipulationLoop`, and one `queryLoop` for each DQL queue),
   and exposes `Start`/`Close`.
3. **TSO + ID allocation** — `Enqueue` allocates a timestamp (or an ID from the
   meta cache for tasks that skip timestamp allocation) before a task is
   unissued.
4. **Metrics** — `GetMetrics` reports pending/executing task counts and
   timing, consumed by the proxy's quota/system-info metrics. Both DQL queues
   contribute to the `dql` metrics.

## Architecture

```
┌───────────────────────────────────────────────────────────────┐
│                       TaskScheduler                            │
│                                                               │
│   DdQueue ──► definitionLoop ──► processTask(Pre/Exec/Post)   │
│   DmQueue ──► manipulationLoop ──► processTask                 │
│   DqQueue (main)     ──► queryLoop ──► main pool               │
│   DqQueue (subtasks) ──► queryLoop ──► subtask pool            │
│   DcQueue ──► controlLoop ──► processTask                      │
│                                                               │
│   queues hold: unissued list · active map · TSO allocator      │
└───────────────────────────────────────────────────────────────┘
```

### Key types

```go
func NewTaskScheduler(ctx context.Context, tsoAllocator taskmodel.TsoAllocator,
    opts ...SchedOpt) (*TaskScheduler, error)

func (s *TaskScheduler) Start() error
func (s *TaskScheduler) Close()
func (s *TaskScheduler) GetMetrics() []metricsinfo.TaskQueueMetrics
func (s *TaskScheduler) ClearDQLQueue(taskType string, reason string) ClearTaskQueueResult
```

The `TaskScheduler` exposes its queues as fields (`DdQueue`, `DmQueue`,
`DqQueue`, `DcQueue`) so the proxy's RPC handlers can call `Enqueue` directly.

## Dependency rule

`scheduler` imports `taskmodel` (for `Task`/`DMLTask`/`TsoAllocator` and the
channel/timestamp types) and `pkg/v3` (`conc`, `metrics`, `metricsinfo`, `merr`,
`paramtable`, `tsoutil`, `typeutil`). It has no `internal/*` imports and never
imports the proxy root package, so the one-way `proxy -> scheduler -> taskmodel`
edge stays acyclic.

## Related components

- **taskmodel** (`internal/proxy/taskmodel/`): the interfaces this package
  schedules against.
- **proxy root** (`internal/proxy/`): constructs the scheduler in `Proxy.Init`
  and enqueues concrete tasks from `impl.go` / `snapshot_impl.go`; consumes
  `GetMetrics` from `metrics_info.go`.

## ExecuteDQL queue

ExecuteDQL adds a fifth queue, `ExecuteDQLQueue`, for batch orchestration.
`proxy.executeDQL.maxTaskNum` sets both its worker count and waiting capacity
(default 64 each), independently of DQL. Workers pop only when free, so a
saturated worker pool leaves all waiting batches inside the admission bound.
A canceled waiter removes its task while it is still queued. `GetMetrics`
reports this queue separately as `execute_dql`.

Each batch admits at most `proxy.executeDQL.maxConcurrencyPerTask` active
Search items (default 16), capped by `proxy.executeDQL.maxTaskNum`. Requested
concurrency defaults to 4. A request for 16 allows 64 active batches to offer
1024 items to the ordinary DQL queue; no Proxy-wide active-item semaphore is
added. Ordinary Search and internal subtasks use the independent queues, dispatchers,
and execution pools introduced by #55711 on master.

ExecuteDQL derives its execution context from both the caller and
`TaskScheduler.Context()`. `Close` cancels that context and waits for the
ExecuteDQL workers, including searches still unwinding after a timeout response.
Batch result finalization belongs to the concrete task and the scheduler runs
the standard success-only `PreExecute -> Execute -> PostExecute` sequence.
