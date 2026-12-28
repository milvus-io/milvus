# Scheduling local file I/O with io_uring

`IoUringExecutor` runs a 128-entry Linux ring on a dedicated Folly EventBase
thread named `MILVUS_URING`. The worker creates its EventBase after the
thread starts and destroys it on that same thread during shutdown.

Callers provide one independent operation per request and keep its
buffers and descriptor alive until the task completes. The executor uses
`user_data` to match completions to suspended tasks. Each operation must
produce exactly one completion. Start with a zero-initialized submission
entry and leave its SQE flags clear. The executor accepts openat, read,
write, fsync, close, single-shot poll and nop. It rejects unsupported
entries before enqueueing.

The executor checks kernel support for open, write, sync and close during
initialization. If initialization fails, destroy the executor to release
its ring and notification fd. Callers must drain all tasks before destroying
the executor off its event thread. The executor has no dependency on a file
writer or a local I/O pool.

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

An eventfd wakes the completion handler. It releases ring slots before
resuming callers. Use a non-inline executor that runs continuations off
the ring thread. An inline continuation can delay submissions, completions
and retry timers. If it waits synchronously for another result from the
same ring, the thread cannot deliver that result.

Cancellation removes waiting requests even when the ring is full. The last
cancellation check happens when a request enters a batch, before charging
its scheduling quota. After that point cancellation cannot withdraw the
request, including during preparation or a retry after a partial submission.

An interrupted submit is retried. After a partial submission, only the
remaining entries are retried. The first `-EAGAIN` starts a one-second
budget for that batch. Partial progress and completions never extend it.
With I/O in flight, the next completion or a 32 ms timer triggers a retry.
Otherwise the delay doubles from 1 ms to 32 ms.

When the executor stops submitting, cancelled requests still waiting in the
queues receive `-ECANCELED`. Other waiters and unaccepted batch entries
receive the submission error (`-EAGAIN` on timeout). Without a kernel
submission polling thread (SQPOLL), those entries cannot run later.
Accepted operations keep their buffers until completion. After a timeout,
new requests receive `-EAGAIN` while those operations drain.

Once the old ring closes, the next request creates a fresh ring on the
same event thread and registers the existing eventfd. A failed rebuild
returns its error to that request. For one second subsequent requests
receive `-EAGAIN` before another request can try again. Other terminal
submission errors still disable the executor. A kernel completion error
affects only its own operation.

The `received_cqe` flag identifies a kernel completion. A malformed close
can fail before removing the descriptor, while a flush error can occur
after removal. The executor rejects malformed close entries locally so
the caller retains the descriptor in that case.
