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
FIFO order relative to one another. The ordering applies to pending work.
Different workers can complete tasks in a different order.

The existing HIGH and LOW routing determines which reader pool handles a task.
Search continues to route demand reads to HIGH. MIDDLE tasks and the reads they
wait for use independent worker pools. The sequence queue orders tasks after
admission to the transient memory budget.

[master]: https://github.com/milvus-io/milvus/pull/56066
