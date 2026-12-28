# Segment load scheduling on 3.0

This backport uses the priority and sequence ordering from [Milvus #56066][master]
with the synchronous readers and separate MIDDLE, HIGH and LOW pools in 3.0.

## Ordering pending work

The CPU queues, transient memory budget and `OpContext` use the same
`milvus::LoadSchedulingPriority` from `milvus-common`. An explicit runtime
priority takes precedence over the configured priority. A nested submission
with the same sequence keeps an inherited Urgent priority unless it has an
explicit override. A different sequence starts with its own priority.

Field and index translators and JSON stats bind their configured priority
when constructing a child `storage::LoadContext`. By default, the child keeps
only the resolved priority, sequence and cancellation token. Translators
can use different defaults without changing their shared parent. With no
parent, a nested load reuses the active sequence. A root starts a new one.
`LoadCellBatchAsync` uses the child's priority for both pool selection and
scheduling. Only the pool selection and two-class reader interfaces project
Urgent to HIGH.

`LookupSegmentPk`, primary-key materialization and output-field reads also
use a child context and track their own storage usage. Their configured
default is High. `FetchOutputFields` uses `LoadContext::ForFieldRead` to
also carry the co-load hints, pinned segment snapshot and its owner, trace
context and parent span into each field read. Pinning sorted primary-key
chunks for query predicates explicitly requests Urgent.

Search and query demand reads use the internal Urgent priority. They still
route to HIGH for readers and index configurations that understand only
HIGH and LOW. Load and Reopen allocate an operation sequence at submission.
Synchronous warmup uses the configured load priority unless the caller
overrides it. As of [#56901](https://github.com/milvus-io/milvus/pull/56901),
async warmup copies the sequence, uses its own cancellation token and sets
a LOW override. A prefetch worker coordinates this work, and the field
reader submits its batches to LOW even for a HIGH configuration.

Demand reads and synchronous HIGH warmup compete in HIGH. Async warmup
and demand reads use separate reader pools but still share the transient
memory budget and, when enabled, the file writer pool.

Each pool runs independent weighted rounds. When all three classes have
pending work, workers take 32 Urgent, 8 High and 1 Low task per round. Empty
classes forfeit their turns. An idle queue starts over with Urgent. The weights
count tasks, so they do not guarantee a share of CPU time. Running work cannot
be preempted.

Within each class a heap selects the oldest ready sequence. Each group has
a concurrent FIFO. Workers reserve a task under the scheduler lock and pop
it after unlocking. Ordinary tasks receive a sequence at enqueue time and
use a separate FIFO whose head competes with the High heap. This avoids
allocating a group for each ordinary task.

Folly request contexts carry the local priority and sequence to nested work.
`LoadCellBatchAsync` binds the destination group once per batch submission
scope. The scope keeps the group alive and request contexts hold weak
references. A different executor resolves the group in its own registry.
MIDDLE tasks and the readers they wait for use independent workers.

## Transient memory

Before submission, field batches and index slices share the existing
`TransientMemoryBudget`. When requests block, the budget uses its own
32/8/1 round and selects waiters by sequence, then FIFO for ties. Only a
successful reservation consumes quota. A selected request waits for enough
bytes even when a smaller request would fit. Oversized requests can run
alone. Cancellation removes the waiter and lets the next request proceed.

Index refill uses nonblocking `TryAcquire`. It yields to queued waiters and
drains in-flight work before making a blocking reservation. Already reserved
bytes remain charged until released. This policy does not preempt a running
read or change the cache layer's own admission rules.

## Local writes

With positive `common.diskWriteNumThreads`, the shared `FileWriteWorkerPool`
applies the same scheduling rules to writes and final flushes. The writer's
I/O priority still controls buffering and rate limiting. Changes between
positive worker counts preserve the executor and its queue. Disabling the pool
drains accepted work before a subsequent configuration can create a new pool.
With the pool disabled, callers write directly.

[master]: https://github.com/milvus-io/milvus/pull/56066
