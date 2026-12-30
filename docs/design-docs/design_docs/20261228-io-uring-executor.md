# Scheduling local file I/O with io_uring

`IoUringExecutor` runs a Folly EventBase on a dedicated thread named
`MILVUS_URING`. The worker creates and destroys its `IoUringBackend` on
that thread. File requests and EventBase notifications share one Linux
ring. Its submission and completion queues each have 256 entries, leaving
room for internal polling even at the limit of 128 file operations.

Callers provide one independent operation per request and keep its
buffers and descriptor alive until the task completes. Folly uses
`user_data` to match completions to suspended tasks. Each operation must
produce exactly one completion. Start with a zero-initialized submission
entry and leave its SQE flags clear. The executor accepts openat, read,
write, fsync, close, single-shot poll and nop. It rejects unsupported
entries before enqueueing.

Before starting the worker, `TryCreate()` opens a temporary ring of the
same size to check support for poll, open, read, write, sync and close.
A no-op submission checks that the process is allowed to enter the ring.
The probe checks space for the backend's socket pair and timer descriptor
alongside the ring. It releases all descriptors before starting Folly.
The worker installs Folly's timer and signal polls before accepting file
requests. If either submission fails, startup closes the ring without
retrying a poll that could wait indefinitely for a timer or signal.

`TryCreate()` returns a ready executor on success. It returns `nullptr`
when the kernel denies or lacks io_uring support, Folly reports its backend
unavailable, or an internal poll cannot be installed. This can include
temporary failures. Other setup failures throw a `SegcoreError`. The factory
joins the worker if startup fails. After successful startup, drain all
tasks before destroying the executor off the event thread.
The executor has no dependency on a file writer or a local I/O pool.

## Request flow

Each request carries a `LoadOrder` with its priority and sequence ID.
The EventBase thread calls `GetLoadSchedulingWeights()` once per batch.
In the example below, the High queue serves sequence 5 before 12 and leaves
the unnumbered request (0) until last.

![The EventBase thread schedules queued requests, submits a batch to Linux and releases slots before resuming callers.](../assets/graphs/io-uring-executor/io-uring-request.svg)

## Admission

The event thread owns the queues and submits batches. By default, a ring
admits up to 64 operations at a time. Each batch reads the current limit, from
1 to 128. An increase takes effect on the next arrival or completion. A
decrease lets existing requests drain. At most 16 syncs can run at once.
For limits from 2 through 16, one slot stays available for other operations.
A limit of 1 serializes all operations.

`SetMaxInflight()` leaves the waiting queue unbounded. Each waiter retains
its coroutine frame, and the caller must keep its buffers alive. Callers
must limit outstanding requests or bytes before allocating buffers and
submitting work. Keep that budget reserved until the request completes.

Each batch uses the existing load scheduling weights for Urgent, High and
Low. A weight change starts a new round. Once no requests are queued,
prepared or in flight, the next burst starts with Urgent. Within each
class, numbered requests run in sequence order, followed by unnumbered
requests. Syncs and ordinary operations have separate queues so a blocked
sync cannot stall other work. Each queue preserves arrival order for ties.

When both queue heads have the same sequence, syncs go first. Each
priority counts how often syncs win these ties across batches. Once the
count reaches the sync limit (16 by default), ordinary I/O wins the next
tie. Admitting ordinary I/O resets that priority's count. With one slot,
this alternates syncs and ordinary I/O. Cancelled waiters consume no turn.

This bound matters when other priorities occupy most slots. For example,
at eight High requests per Low request, Low syncs can repeatedly pass a
Low close without ever filling 16 sync slots. When the concurrency cap
blocks a sync, its class keeps its turn. Ordinary I/O uses a separate
weighted round in the meantime.

## Completion and failure

The scheduler passes each admitted request to `IoUringBackend::submitNextLoop`.
Folly prepares the batch, submits it and delivers the kernel results.
In Folly 2026.04.20, a submission error after a short submit can leave
the count of pending entries too high. The worker is the only submitter
and kernel submission polling is disabled. After each poll the backend checks any remaining count
against the actual submission queue. This keeps shutdown from waiting for
a duplicate completion. If entries remain and the poll neither submits
an entry nor returns a completion, the worker waits one millisecond before
retrying. Normal batches have no added delay.

Each completion releases its slot before the caller resumes. Use a non-inline
executor to run continuations off the ring thread. If an inline continuation
waits synchronously for another result from the same ring, the thread
cannot deliver that result.

`Submit()` inherits the current coroutine's cancellation token. Callers
with another cancellation source can merge the tokens once and pass the
result with `co_withCancellation`. For cleanup that must run after
cancellation, use `co_withCancellation(folly::CancellationToken{}, task)`.

Cancellation removes waiting requests even when the ring is full. The last
cancellation check happens at admission, before charging scheduling quota.
After admission, Folly owns submission and the task waits for its completion
even if cancelled. A kernel completion error affects only that operation.

Folly does not report which entries the kernel accepted on a partial
submission. The executor cannot safely release buffers or replay a close
based on elapsed time. It sets no submission deadline and does not rebuild
the ring. A persistent submission failure can leave tasks waiting indefinitely.

`Result::res` holds the operation result or a negative errno.
The `received_cqe` flag identifies a kernel completion. A malformed close
can fail before removing the descriptor, while a flush error can occur
after removal. The executor rejects malformed close entries locally so
the caller retains the descriptor in that case.
