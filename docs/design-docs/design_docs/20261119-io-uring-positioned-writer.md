# Asynchronous positioned writes with pool and io_uring backends

## Scope and configuration

`PositionedFileWriter::WriteAtAsync` supports two backends selected by
`common.diskWriteBackend`: `pool` (default) and `io_uring`. Both use the same
asynchronous rate and write-permit waits described in
[Async waiting for local writes](20261117-async-local-write-admission.md).

QueryNode initializes and watches this setting through its existing disk-write
configuration path. Invalid values are rejected before changing writer settings.
Each writer captures the backend when opened; configuration changes affect new
writers. `common.diskWriteMode` independently selects buffered or direct I/O.
The synchronous FileWriter retains its syscall path. File-backed ChunkTarget
materialization now records a positioned-write plan as described below.

The pool backend runs `pwrite` through `RunLocalFileIOAsync`. When
`common.diskWriteNumThreads` is zero, it uses the shared async executor; otherwise
it uses LocalFileIOPool. The same setting limits concurrent logical writes across
sync and async callers, including io_uring. Waiting for rate tokens or a write
permit suspends the coroutine instead of sleeping a worker thread.

## Submission and completion

`AsyncFileIO` performs one write and returns bytes written or negative errno.
The io_uring instance lazily creates one Folly EventBase completion thread.
Each backend admits at most 64 requests at a time. The ring has 128 entries,
with maxSubmit 64 because Folly sizes its submission queue to twice maxSubmit.
Polling and registered file descriptors are disabled.

Folly builds without liburing, or ring initialization reporting NotAvailable,
use the pool backend. Allocation and other unexpected initialization exceptions
propagate. An initialized backend never replays failed I/O through the pool.
The Conan recipe is updated to the liburing 2.15-enabled Folly recipe.

The writer obtains a shared write permit, prepares any direct-I/O alignment
buffer, asynchronously acquires byte allowance, and submits chunks of at most
64 MiB. Short writes advance the buffer and offset; EINTR retries the unfinished
chunk without charging its allowance again. Zero writes and other negative
results become FileWriteFailed. Direct-I/O tail padding and final truncation are
shared with the synchronous implementation. Neither path adds an fsync guarantee.

## Cancellation, errors, and ownership

The caller owns the writer and input bytes until the task completes. Concurrent
non-overlapping ranges are allowed. Finish and destruction must follow all tasks.
Cancellation while waiting for admission or rate tokens can complete immediately.
Cancellation after submission waits for its completion before releasing the
buffer or permit. Queued work checks cancellation before issuing a syscall.
The io_uring completion callback posts a non-cancellable Baton; the pool helper
likewise drains its worker operation. No kernel cancellation request is needed.

`WriteAtAsync` merges explicit and inherited cancellation and reports FollyCancel.
A real write failure takes precedence over cancellation observed at completion.
Other exceptions propagate. The backend captures errno on the pwrite worker;
io_uring already returns negative errno. There is no conversion through strings.

Both AsyncIndexEntryReader and LegacyIndexFileIO now await IndexFileTarget's async
write. Their existing scopes join all issued children before Finish or cleanup.
Slice buffers, target ownership, and load-admission leases remain alive across
the write. Preparation, Finish, and cleanup still use the blocking I/O executor.
Legacy disk-duration measurement now includes time waiting for the async backend.

## Validation and limits

The focused tests exercise real io_uring disjoint writes with one coroutine worker,
both backend choices with buffered/direct tail writes, short writes and EINTR,
ENOSPC/EBADF/EIO and zero results, pre-submission and in-flight cancellation,
alignment-buffer and permit lifetime, backend selection, and C configuration
validation. The real io_uring case skips only when the environment lacks support;
when Folly's independent availability probe succeeds it requires the actual
io_uring backend. Existing admission and FileWriter cases provide regression
coverage. Go configuration has a focused parameter-table test.

Validation uses a standalone executable with the production sources and cached
project dependencies. It is not a full Milvus build, an index-load integration
test, or a throughput benchmark. The 64-request window is a bounded initial
choice, not a measured optimum. Kernel/seccomp initialization fallback and
cancellation racing a real kernel completion are not deterministically injected;
fallback writes and completion-drain ownership are tested separately.

Local results on 2026-11-19: all 91 C++ cases passed (65 existing FileWriter,
13 admission, and 13 async positioned-writer cases), with the real io_uring
case executed rather than skipped. Both migrated caller translation units and
storage_c.cpp compiled. The Go parameter test passed, and initcore built against
the current source C headers. The standalone executable linked the cached
liburing-enabled Folly and explicitly linked libaio for the known shared-library
dependency gap; this does not establish that the complete Conan graph builds.
Full QueryNode integration, full Milvus build, and performance remain unverified.


## Chunk write plans (2026-11-26)

`calculate_size` determines field lengths and 4 KiB-aligned group offsets. The
existing serializers then record a `ChunkWritePlan` in `MmapChunkTarget`; the
same serializer still writes directly to memory targets. This preserves the
existing bitmap, header, payload and padding layout without a second encoder.
Temporary headers are copied into a coalesced metadata arena. Stable Arrow and
prepared-writer data is borrowed while retaining its owner. Zero-fill and Arrow
boolean expansion are deferred until block assembly.

`release()` is the synchronous wait boundary. The plan fills at most two aligned
1 MiB staging buffers and invokes `PositionedFileWriter::WriteAtAsync` for an
io_uring backend. Each batch drains all requests before reporting failures or
reusing its buffers. The pool backend, including unavailable-uring fallback,
uses synchronous `WriteAt` on the current caller: chunk finalization may already
occupy the only local I/O worker, so submitting back to that pool and waiting
would deadlock. No serializer needs an asynchronous counterpart.

`PositionedFileWriter::Finish` preserves optional buffered fdatasync. LOW final
sync temporarily uses IDLE I/O priority; HIGH/MIDDLE retain the worker priority.
All source owners and temporary serialization data are released before mmap
population. A failed write, sync or mapping leaves the target owning cleanup.

The two-block bound covers staging buffers only, not retained Arrow inputs,
writer preparation state, plan descriptors or copied metadata. Translator
loading estimates additionally reserve staging memory for file-backed materialization;
existing source/serialization estimates remain estimates. The first version
assembles all blocks into staging buffers, including contiguous input; it does
not claim zero-copy I/O or a measured throughput gain.

Local validation on 2026-11-26: the standalone production-source executable
passed 136 tests in eight suites, including real io_uring, immediate-versus-plan
byte comparisons, sliced/empty booleans, direct/buffered writes, owner lifetime,
two-request cancellation/error draining, pool self-deadlock prevention, and
final-sync write admission. The four affected translator production units also
compiled. The three modified translator test units compiled with their existing
narrowing warnings downgraded, but those suites were not linked or executed.
Full Milvus build, translator integration and throughput remain unverified.
