# Async waiting for local writes

## Scope

Sequential and positioned writes share one byte budget.
The [local writer design](20261119-io-uring-positioned-writer.md) describes
the pool and io_uring backends.

## Rate allowance

`WriteRateLimiter::Acquire` remains the nonblocking token attempt. The new
`AcquireWithWait` and coroutine `AcquireAsync` use that same token bucket and
share the retry policy. A successful request can grant only part of the requested
bytes. Limited grants retain the existing alignment and priority-ratio rules;
unlimited priorities receive the full request.

A `WaitState` belongs to one logical write and survives all its partial grants.
The blocking file worker uses `AcquireWithWait` with that state.
Each chunk worker retains its state across successive blocks. Concurrent workers
keep separate counters so they do not charge each other for overlapping waits.

When tokens are exhausted, blocking pool appends and chunk batches sleep
on their worker. Positioned and native asynchronous writes await a
cancellable Folly timer. Neither holds the limiter mutex while waiting.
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
`queryNode.segcore.load.localFileIO.threadPoolSizeFactor` sizes the dedicated
local I/O pool independently of the native ring.

## Verification

`WriteAdmissionTest` covers shared token accounting, partial aligned grants,
retry exhaustion, accumulated waits across partial grants, executor progress
while waiting, and explicit/inherited cancellation. The file writer tests
cover actual buffered and direct writes, error paths and concurrent configuration.
