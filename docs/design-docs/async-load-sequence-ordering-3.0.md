# Segment load sequence ordering on 3.0

This backport applies the queue ordering from [Milvus #56066][master] to the
existing synchronous read paths in 3.0.

Assign an operation sequence at Load and Reopen submission. When segcore submits
field, column-group, or index work, it binds that sequence to Folly's request
context. A worker inherits the binding when it submits another task. Cache
misses and warmups bind the sequence from their operation context before
submitting read work. The cache warmup holds its own cancellation token and a
copy of the sequence.

The MIDDLE, HIGH, and LOW thread pools each dequeue the smallest sequence in
their own queue. Equal sequences are taken in submission order. A task without
an operation sequence gets a new sequence on enqueue, so those tasks preserve
FIFO order relative to one another. The queue stores these tasks in a FIFO
per priority and compares its head with the smallest ready load sequence.
This avoids allocating a group for every ordinary task. The ordering applies
to pending work. Different workers can complete tasks in a different order.

Each pool uses the grouped queue from `storage/LoadScheduling.cpp` in #56066.
The 3.0 adapter submits every task at Folly's `MID_PRI` within its destination
pool. Only one priority class has work, so the weighted rounds always select
that class. A heap orders ready groups by sequence. Each group has a concurrent
FIFO. Workers reserve a task under the scheduler lock and pop it after unlocking.

`LoadCellBatchAsync` binds the destination group once per batch submission
scope. The scope keeps the group alive and Folly request contexts hold weak
references. When a worker submits to a different pool or the group has expired,
the destination looks up the sequence in its own registry.

The existing HIGH and LOW routing determines which reader pool handles a task.
Search continues to route demand reads to HIGH. MIDDLE tasks and the reads they
wait for use independent worker pools. The sequence queue orders tasks after
admission to the transient memory budget.

When `common.diskWriteNumThreads` is positive, `FileWriteWorkerPool` uses its
own sequence queue for writes and final flushes. All writers submit at
`MID_PRI`, so an older LOW load can precede a newer HIGH load. The writer's
I/O priority still controls buffering and rate limiting. Changes between
positive worker counts preserve the executor and its queue. Disabling the pool
drains accepted work before a subsequent configuration can create a new pool.
With the pool disabled, callers write directly.

[master]: https://github.com/milvus-io/milvus/pull/56066
