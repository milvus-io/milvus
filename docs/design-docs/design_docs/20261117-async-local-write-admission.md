# Async waiting for local writes

## Scope

Provide the waiting primitives required by a future `PositionedFileWriter::WriteAtAsync`.
The existing `FileWriter`, `PositionedFileWriter`, and `ChunkTarget` APIs remain synchronous.
No io_uring submission, file layout change, new configuration, or production async caller is included here.

## Rate allowance

`WriteRateLimiter::Acquire` remains the nonblocking token attempt. The new
`AcquireWithWait` and coroutine `AcquireAsync` use that same token bucket and
share the retry policy. A successful request can grant only part of the requested
bytes. Limited grants retain the existing alignment and priority-ratio rules;
unlimited priorities and forced progress retain the existing full-request return.

A `WaitState` belongs to one logical write and survives all its partial grants.
The synchronous positioned-write helper now uses `AcquireWithWait` with that state.
Async callers must likewise retain it until their write finishes or fails.

When tokens are exhausted, the sync path sleeps the thread and the async path
awaits a cancellable Folly timer. Neither holds the limiter mutex while waiting.
The existing policy is preserved: more than 20 unsuccessful attempts or more
than 5 seconds of accumulated requested waits permits the remaining bytes and
resets the counters. This is not a strict bandwidth ceiling or a wall-clock deadline.
Partial grants do not reset these counters. Dynamic configuration is re-read on
retry; it does not immediately wake an already scheduled timer.

The priority-ratio fast-path reads use atomics so that concurrent configuration
is safe without adding a mutex to unlimited requests. Refill-period reads take
the existing mutex. Bucket state remains protected by that mutex.

## Write concurrency

`LocalFileIOPool::AcquireWritePermitAsync` returns a coroutine task yielding the
same move-only `WritePermit` used by synchronous callers. Both interfaces reserve
from `active_write_permits_` under `permit_mutex_`. Zero remains unlimited and
returns an empty permit. Async queue entries are allocated only on contention.

A waiter transitions once from pending to granted or cancelled under the mutex.
A grant reserves the slot before waking the coroutine; a cancellation unlinks the
waiter without consuming a slot. The terminal-state winner posts its Baton outside
all pool locks. This permits inline continuations to acquire permits or configure
the pool without deadlocking. The queued permit is also RAII-owned so that an
unconsumed completed result returns its reservation.

Release and configuration changes admit available async waiters. Shrinking a
limit retains outstanding reservations until they drain; disabling the limit
wakes all queued waiters with empty permits. Async waiters are FIFO. There is no
FIFO or starvation guarantee between synchronous and asynchronous callers.

## Cancellation and ownership

Both coroutine APIs merge an explicit cancellation token with their caller's
coroutine token. A cancellation observed before a grant throws
`folly::OperationCancelled`. Cancellation concurrent with granting can lose:
the caller then receives the grant. Rate tokens are consumed, not leased; a
write permit is returned on destruction. A future io_uring caller must keep both
its buffer and write permit alive until every submitted I/O has completed, even
when its task is cancelled.

## Verification

`WriteAdmissionTest` covers shared token accounting, partial aligned grants,
retry exhaustion, accumulated waits across partial grants, executor progress
while waiting, explicit/inherited cancellation, mixed sync/async permits,
resize/disable/re-enable, discarded grants, inline continuation re-entry, and
cancellation racing release. Existing FileWriter tests cover actual buffered and
direct writes, error paths, and concurrent configuration.

The standalone validation harness uses the project's cached compiler/dependency
settings and the changed production sources. It is not a full Milvus build or an
io_uring throughput benchmark. Folly's default singleton vault recognizes cgo
entry points; a standalone C++ test main must initialize Folly as the normal
Milvus C++ unit-test main already does.

Local verification on 2026-11-17: all 13 new cases and 64 existing FileWriter
cases passed in the standalone harness. The cancellation/release race and
inline-continuation cases also passed 100 repetitions (10,000 cancellation/release
races). The existing `InvalidDiskConfigDoesNotPublishState` case was excluded:
compiling its `storage_c.cpp` dependency with the cached generated headers fails
on missing `TextMatchFuzzy` and `TypeSchema` definitions. No source or generated
files were changed to bypass that mismatch. Full Milvus build, integration tests,
and performance measurements remain unverified.
