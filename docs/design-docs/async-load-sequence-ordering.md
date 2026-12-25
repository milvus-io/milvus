# Async segment load scheduling

Concurrent segment loads can interleave their field and index work at every
coroutine suspension. A single operation can therefore queue repeatedly behind
work that started later. The scheduler carries an operation's sequence through
both CPU execution and resource admission so they can order work within each
priority class consistently.

## Operation sequence

Each async segment load or reopen allocates a process-local `sequence_id` from
`milvus-common` before submitting its future. The future constructs an
`OpContext` with that sequence and its own cancellation token. A subsequent
operation on the same segment receives a new number.

Field readers, index loaders and JSON statistics use that context to bind the
sequence to their executors. Child field and index loads reuse the parent's
sequence, including when a batch waits for admission. Parallel output-field
reads and primary-key lookups share the parent's sequence, priority and
cancellation token while accounting for bytes independently. Eager column-group
warmup also receives the caller context. Background cache warmup captures the
sequence by value at submission and constructs its own context with the cache
slot's cancellation token. This allows warmup to outlive the submitting context.

The sequence is local to the process. It is used for pending-work ordering and
has no meaning as a segment identifier or a completion timestamp. The queue
uses zero for work with no bound sequence and places it after numbered work
within its priority class.

## CPU executor

The shared executor uses Folly's `CPUThreadPoolExecutor` with one ready-group
heap per priority class. Each `(priority, sequence_id)` group has a concurrent
FIFO. Workers reserve tasks in weighted priority rounds, selecting the lowest
sequence first within the chosen class and preserving FIFO order for ties. The
round skips empty classes and resets when no work is pending. Task reservations
consume quota independently of task duration. The executor does not preempt
running work or enforce completion order across workers.

Submitting to an already-ready group avoids the scheduling mutex. The mutex
protects group activation, selection and reservation. Consumers take reserved
tasks from the FIFO outside that lock. The group registry holds weak references
and removes groups when they are destroyed.

Each group's FIFO uses `boost::lockfree::queue` of task pointers. The producer
owns a task until the queue has allocated its node and published the pointer;
only then are the ready state and wakeup count updated. Allocation failure
releases the rejected task without publishing it. Consumers own and release
popped tasks, and queue teardown drains queued callables before dropping group
ownership to break adapter/group reference cycles. Boost recycles queue nodes
until the group is destroyed; task objects are allocated and released individually.

The executor adapter captures the sequence in Folly `RequestContext` before
each submission, including resumption from an I/O completion thread. Executor
switches bind the sequence from the currently awaited executor. Other executors
retain their own queue policies. The adapter also preserves an explicitly bound
`URGENT` class across these switches. Search sets a local runtime override
in its operation context. When Search misses the cache and reaches the async
load pipeline, CPU work and resource admission use `URGENT`. Two-class
readers handle the override as `HIGH`. The Search CPU pool and wire priorities
are unchanged. Detached warmup creates its own context and keeps its
configured priority. A Search that joins an existing cache load waits for
that load at the priority it was submitted with.

## Resource admission

The admission controller uses the same ordered classes and weights in a
separate round that counts admitted requests. In each priority class the queue
is ordered by sequence, with FIFO ties. Pending requests hold no byte or slot
reservation. Successful admissions consume one quota, and an admitted request
holds its reservation until the lease is released.

If the selected head lacks bytes or slots, it keeps its turn. Other classes
wait even if a smaller request could fit. A request in the same class with an
earlier sequence can still acquire available capacity. This policy lets large
requests make progress but can delay other work. Cancellation removes the
queued request without consuming quota. Capacity changes and cancellation
trigger another admission check. The controller completes promises after
releasing its lock.

The admission metrics include pending requests, oldest wait and queue wait
outcomes for `urgent`, `high` and `low`.

## MIDDLE and LocalFileIOPool executors

`ThreadPools::GetExecutor(MIDDLE)` and `LocalFileIOPool` (when
`queryNode.segcore.load.localFileIO.threadPoolSizeFactor > 0`) use the same grouped priority/sequence queue
with independent registries, heaps and `32:8:1` weighted rounds, while
retaining their existing thread factories, metrics and resize/drain lifecycles.
Sealed segment field, column-group, index and JSON-stats submissions to
`MIDDLE` copy the operation's `sequence_id` and resolved priority (preserving
`LoadSchedulingPriority::Urgent` for Search demand loads) via
`ThreadPools::GetMiddleLoadExecutor`. Growing segment field and column-group
loads use the same binding, creating an operation context when callers have
none. Synchronous growing recovery uses the resolved admission priority
to select batch workers. Low runs on the LOW pool, and High and Urgent run
on the HIGH pool. The coordinating task stays on MIDDLE.
`RunLocalFileIOAsync` and `AsyncLoadPipeline` forward the bound priority
and sequence into `LocalFileIOPool`.

## Implementation ownership

`storage/LoadScheduling.h/.cpp` owns the shared task queue, executor bindings
and process-wide scheduling weights. ASYNC_LOAD, MIDDLE and LocalFileIOPool
instantiate independent queues from this implementation. The shared weight
setter updates existing pools and admission; lazy pool creation takes the latest
weight snapshot without creating the default async pool.

`storage/AsyncLoadExecutor.h/.cpp` only manages the default async pool's thread
factory, worker count and lifetime. The shared `OpContext::runtime_load_priority`
holds an optional `milvus::LoadSchedulingPriority`. High (0) and Low (1) match the
wire values. Urgent (2) is local to the schedulers. The CPU and admission queues
still take weights in Urgent, High, Low order. `storage/LoadPriority.h` converts
configured priorities and projects Urgent to High for two-class readers.

An operation can span translators with different configured priorities.
The root context can therefore leave its priority unset. When Milvus creates
a child `storage::LoadContext`, it inherits the parent's runtime priority if
present. Otherwise it converts the load's configured priority to
`LoadSchedulingPriority`. This leaves the parent unchanged. The child also
observes cancellation from the parent and the calling coroutine.

The async reader and data pipeline resolve priority before scheduling work.
CPU scheduling, admission and finalization use the same internal priority.
Legacy batch readers still select a High or Low worker pool, while admission
keeps all three priority classes and the operation sequence.

Synchronous packed index readers bind the operation's priority, sequence and
merged cancellation token once per load. Individual slices and coalesced reads
of adjacent entries share this context. Only worker selection maps Urgent to
High. Ordered streams use nonblocking refill while holding earlier slices and
pass the sequence when they need to queue. Vector loaders pass the child
context to Knowhere for the duration of native deserialization.

Weight updates are serialized, but the separate queues do not switch atomically.
The snapshot lock is released before taking any pool-owner lock; creation reads
the snapshot while holding its own owner lock. Admission callbacks run after the
configuration locks are released. Task submission does not read configuration.

## Configuration

```yaml
queryNode:
  segcore:
    load:
      useSequenceQueue: true
      schedulingWeights: "32,8,1"
```

These settings are not exported in the generated default YAML; add them manually
when overriding the defaults.

`useSequenceQueue` defaults to true and is read at startup before pool creation.
False selects Folly's default two-priority queue for ASYNC_LOAD and LocalFileIOPool,
and its default FIFO queue for MIDDLE. Urgent and High share the high class in
the two-priority queues; weights do not apply to default CPU queues. Sequence and
priority metadata remain available to admission, whose policy is unchanged.
This is a CPU queue implementation fallback, not a full FIFO admission mode.
Existing pools never switch implementations; restart QueryNode or standalone
to apply a change. Task submission and dequeue do not read this configuration.

The three positive integers control the `URGENT`, `HIGH` and `LOW` classes in
that order. Invalid values fall back to `32,8,1`. The CPU scheduler counts
reserved tasks and admission counts admitted requests. The two rounds are
independent. The setting applies at startup and refreshes dynamically for existing
pools and admission. Updates affect subsequent scheduling decisions without
interrupting running tasks; the pools do not switch weights atomically.
`queryNode.segcore.storageV2.asyncLoadSchedulingWeights` remains a fallback for the earlier configuration key.

This design uses the [`OpContext` sequence API][common-sequence] in
`milvus-common/1.0.0-9c892db`.

[common-sequence]: https://github.com/zilliztech/milvus-common/pull/154
