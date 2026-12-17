# Async waiting for local writes

## Scope

Synchronous and asynchronous positioned writes share one byte budget.
The [positioned writer design](20261119-io-uring-positioned-writer.md) describes
the pool and io_uring backends.

## Rate allowance

`WriteRateLimiter::Acquire` remains the nonblocking token attempt. The new
`AcquireWithWait` and coroutine `AcquireAsync` use that same token bucket and
share the retry policy. A successful request can grant only part of the requested
bytes. Limited grants retain the existing alignment and priority-ratio rules;
unlimited priorities receive the full request.

A `WaitState` belongs to one logical write and survives all its partial grants.
The synchronous positioned-write helper now uses `AcquireWithWait` with that state.
Async callers must likewise retain it until their write finishes or fails.

When tokens are exhausted, the sync path sleeps the thread and the async path
awaits a cancellable Folly timer. Neither holds the limiter mutex while waiting.
After 20 unsuccessful attempts or 5 seconds of accumulated requested waits,
a writer may borrow one refill at its priority ratio, rounded down to alignment
with a minimum of one aligned block. All writers share a single outstanding
advance. Future refills repay that advance before supplying fresh tokens.
The threshold resets the retry counters even when another writer already
borrowed the allowance. It does not impose a wall-clock deadline.
Partial grants do not reset these counters. Dynamic configuration is re-read on
retry; it does not immediately wake an already scheduled timer.

The priority-ratio fast-path reads use atomics so that concurrent configuration
is safe without adding a mutex to unlimited requests. Refill-period reads take
the existing mutex. Bucket state remains protected by that mutex.

## Cancellation and ownership

The coroutine merges an explicit cancellation token with its caller's
coroutine token. A cancellation observed before a grant throws
`folly::OperationCancelled`. A concurrent grant can win, in which case
the caller receives the grant. Rate tokens are consumed on grant.
The synchronous and asynchronous writers share a bandwidth limiter.
`common.diskWriteNumThreads` controls only the dedicated local I/O pool.

## Verification

`WriteAdmissionTest` covers shared token accounting, partial aligned grants,
retry exhaustion, accumulated waits across partial grants, executor progress
while waiting, and explicit/inherited cancellation. Existing FileWriter tests cover actual buffered and
direct writes, error paths, and concurrent configuration.

The standalone validation harness uses the project's cached compiler/dependency
settings and the changed production sources. It is not a full Milvus build or an
io_uring throughput benchmark. Folly's default singleton vault recognizes cgo
entry points; a standalone C++ test main must initialize Folly as the normal
Milvus C++ unit-test main already does.

Historical verification on 2026-11-17: all 13 prototype cases and 64 existing
FileWriter cases passed in the standalone harness. The prototype included the
global write-permit limit later removed by the load-scheduling change (#56066).
The existing `InvalidDiskConfigDoesNotPublishState` case was excluded:
compiling its `storage_c.cpp` dependency with the cached generated headers fails
on missing `TextMatchFuzzy` and `TypeSchema` definitions. No source or generated
files were changed to bypass that mismatch. Full Milvus build, integration tests,
and performance measurements remain unverified.
