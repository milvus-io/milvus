# Asynchronous positioned writes with pool and io_uring backends

## Scope and configuration

`PositionedFileWriter::WriteAtAsync` supports two backends selected by
`common.diskWriteBackend`: `pool` (default) and `io_uring`. Both use the same
asynchronous rate waits described in
[Async waiting for local writes](20261117-async-local-write-admission.md).

QueryNode initializes all disk-write settings at startup. Changes to
`common.diskWriteBackend` and `common.diskWriteLowPriorityIdle` refresh only
the async write settings, preserving the worker pool and available rate tokens.
An invalid backend leaves both settings unchanged. If it also prevented a
full configuration refresh, correcting it retries that refresh under the same lock.
Each writer captures the backend when opened; configuration changes affect new
writers. `common.diskWriteMode` independently selects buffered or direct I/O.
The synchronous FileWriter retains its syscall path. File-backed ChunkTarget
materialization now records a positioned-write plan as described below.

The pool backend runs `pwrite` through `RunLocalFileIOAsync`. When
`common.diskWriteNumThreads` is zero, it uses the shared async executor; otherwise
it uses LocalFileIOPool. The setting controls the dedicated pool's worker count.
Waiting for rate tokens suspends the coroutine.

## Submission and completion

`AsyncFileIO` returns a descriptor, a byte count, zero or negative errno.
The native backend submits OPENAT, WRITE and CLOSE through `IoUringExecutor`, which
owns a liburing ring driven by a `ScopedEventBaseThread`. The ring has 128
entries. Its EventBase admits up to 64 in-flight requests, freeing slots on
completion even when the caller's worker is blocked. A loop callback batches
waiters using the configured URGENT, HIGH and LOW quotas. Within a class
numbered loads run in sequence order, followed by unnumbered requests.
Ties keep arrival order. Chunk finalizers capture the order before blocking. Pool writes
use the local executor's scheduler directly. A nonblocking eventfd registered with io_uring delivers
completion notifications to an EventHandler. There is no custom blocking
thread loop or cross-thread queue mutex. CQEs are consumed before coroutine
frames resume. SQPOLL, IOPOLL and registered files are off.

The executor copies an already prepared SQE and reserves its user_data for
completion tracking. Its contract supports independent operations with exactly
one CQE each, including read, write, fsync and nop; it does not support linked,
multishot or completion-suppressed requests. Callers retain referenced buffers
and fds until Submit completes. Business priority mapping belongs to AsyncFileIO.

Only LOW writes set an explicit SQE priority (IDLE), controlled by
`common.diskWriteLowPriorityIdle` (default true). All other writes, including
URGENT, HIGH and MIDDLE, leave `sqe.ioprio` at zero. Disabling the setting
also leaves LOW at zero, using the submitting thread's I/O priority.
Changes apply when preparing each SQE, including writes on open files.
The kernel scheduler may ignore this hint and buffered writeback may lose it.
Pool scheduling and final LOW fdatasync priority remain unchanged.

Linux declares and links liburing 2.15 directly, independently of Folly's
io_uring build option. Non-Linux builds use pool. ENOSYS, EPERM, EACCES and
EOPNOTSUPP from ring setup, opcode probing or eventfd registration fall back
to pool. Kernels without the probe or any of the three required opcodes also
use pool.
Allocation and other resource errors propagate. After initialization, short submissions and EINTR are handled
without duplicating accepted SQEs. A submission failure stops the backend,
drains accepted requests, destroys the ring, and fails unaccepted work. Future
requests report the terminal error; they are never replayed through pool.
Individual CQE errors do not poison the ring. Shutdown detaches the handler and destroys the ring on its EventBase before
stopping the worker; callers must finish tasks before destroying the backend,
writer or data, and must destroy the executor outside its event thread.

The writer prepares any direct-I/O alignment buffer, asynchronously acquires
byte allowance, and submits chunks of at most
64 MiB. Short writes advance the buffer and offset; EINTR retries the unfinished
chunk without charging its allowance again. Zero writes and other negative
results become FileWriteFailed. Direct-I/O tail padding and final truncation are
shared with the synchronous implementation. Neither path adds an fsync guarantee.

## Cancellation, errors, and ownership

The caller owns the writer and input bytes until the task completes. Concurrent
non-overlapping ranges are allowed. Finish and destruction must follow all tasks.
Chunk creation and release merge the load token with coroutine cancellation.
Cancellation before open submission leaves the existing path alone. After successful
open the target owns cleanup, even if cancellation raced the request.
Close ignores cancellation. A close CQE consumes the descriptor even on error.
If submission failed before the kernel accepted close, the writer still owns
the descriptor and its destructor closes it inline.
Synchronous writes check it between rate-limit waits. A failed window
cancels peer finalizers, including writes in progress. The ring thread removes
cancelled waiters even when all 64 slots are occupied.
Cancellation after submission waits for its completion before releasing the
buffer.
The ring worker consumes each CQE before posting a non-cancellable Baton. The pool helper
likewise drains its worker operation. No kernel cancellation request is needed.

`WriteAtAsync` merges explicit and inherited cancellation and reports FollyCancel.
A real write failure takes precedence over cancellation observed at completion.
Other exceptions propagate. The backend captures errno on the pwrite worker;
io_uring already returns negative errno. There is no conversion through strings.

AsyncIndexEntryReader and LegacyIndexFileIO await IndexFileTarget preparation,
writes and finalization. Both join outstanding writes before finishing or
cleaning up. Slice buffers, target ownership and load-admission leases remain
alive across the write. Directory creation, truncation and cleanup run on the
local-file executor. The pool backend also runs open, sync and close inline
on the calling worker to avoid requeuing to a single occupied worker.
Legacy disk-duration measurement now includes time waiting for the async backend.

## Validation and limits

The focused tests exercise real io_uring disjoint writes with one coroutine worker,
both backend choices with buffered/direct tail writes, short writes and EINTR,
ENOSPC/EBADF/EIO and zero results, pre-submission and in-flight cancellation,
alignment-buffer lifetime, backend selection, and C configuration
validation. The real io_uring case skips only when the environment lacks support;
the native executor tests also exercise ring initialization independently. Rate limiter and FileWriter cases provide regression
coverage. Go configuration has a focused parameter-table test.

Validation uses a standalone executable with the production sources and cached
project dependencies. It is not a full Milvus build, an index-load integration
test, or a throughput benchmark. The 64-request window is a bounded initial
choice, not a measured optimum. Kernel/seccomp initialization fallback and
cancellation racing a real kernel completion are not deterministically injected;
fallback writes and completion-drain ownership are tested separately.

Historical results on 2026-11-19: all 91 C++ cases passed (65 existing FileWriter,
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
prepared-writer data is borrowed. The caller retains Arrow arrays until
release returns. Adjacent rows are combined only within one values buffer. Zero-fill and Arrow
boolean expansion are deferred until block assembly. Legacy ARRAY payloads use
one plan entry per field. The plan locates the first row of each block using the
existing offset table and reads the prepared rows directly into staging buffers.

`releaseAsync()` awaits the plan. Synchronous callers wait in `release()`. The plan processes 1 MiB blocks.
When a block lies within one contiguous source or owned metadata range, the
writer can borrow its bytes until completion. Direct I/O additionally requires
4 KiB alignment of the address, file offset and length. Blocks that cross ranges,
need conversion or zero filling, or lack alignment use staging buffers allocated
on demand.

For multi-block io_uring writes, two coroutines each own at most one staging
buffer. Each claims the next 1 MiB range from a shared atomic offset as soon as
its previous `PositionedFileWriter::WriteAtAsync` completes. Borrowed blocks
follow the same limit. If either worker fails, it cancels its peer. The plan
waits for both workers to drain before returning or propagating errors.
The pool backend, including unavailable-uring fallback,
uses synchronous `WriteAt` on the current caller: chunk finalization may already
occupy the only local I/O worker, so submitting back to that pool and waiting
would deadlock. No serializer needs an asynchronous counterpart.

`PositionedFileWriter::FinishAndMapAsync` maps the original descriptor
before closing it. The plan fills the entire chunk, including zero padding,
so only a direct write with an unaligned tail needs ftruncate. Index files
may contain unwritten regions and still require ftruncate to set their length.
The plan drops staging buffers before mmap population. If close fails after
mmap, a scope guard unmaps the region and the target retains path cleanup.

Optional buffered writeback runs fdatasync on the local worker for both
backends. This keeps writeback concurrency bounded by the available workers.
LOW temporarily uses thread-local IDLE priority. The priority guard never
spans a coroutine suspension. Open and close use the same load ordering
as writes and leave the kernel priority field zero.

The two-block bound covers staging buffers only, not retained Arrow inputs,
writer preparation state, plan descriptors or copied metadata. Translator
loading estimates additionally reserve staging memory for file-backed materialization;
the estimate still reserves two blocks even if all writes borrow source data.
Synchronous batches and async manifest windows charge those blocks once
because their cells are finalized sequentially.
Skipping the staging copy does not eliminate kernel copies or guarantee a
throughput gain.

Historical validation on 2026-11-26: the standalone production-source executable
passed 136 tests in eight suites, including real io_uring, immediate-versus-plan
byte comparisons, sliced/empty booleans, direct/buffered writes, owner lifetime,
two-request cancellation/error draining, pool self-deadlock prevention, and
final-sync write admission. The four affected translator production units also
compiled. The three modified translator test units compiled with their existing
narrowing warnings downgraded, but those suites were not linked or executed.
Full Milvus build, translator integration and throughput remain unverified.


## Native ring validation (2026-12-03)

The native backend replaces Folly IoUringBackend; Folly still supplies coroutine
waiting and the pool executor. Focused production-source tests cover actual
writes beyond the 64-request window, direct and buffered writes, SQE priorities,
EINTR and genuinely partial submissions, submission failure without replay,
partial failure with accepted requests drained, cancellation while submission
is held, invalid-fd CQEs followed by a successful write, and destruction after
tasks have completed. Initialization fallback/resource failures and shutdown
racing live API calls are not fault-injected; callers must drain before destruction.

The final-source standalone production-source executable passed 108 tests in
five suites. The six native ring cases also passed 100 repetitions (600 test
executions), with no skips.

The native backend passed a full `make build-cpp` and a final incremental
build/install against the final source. At this point, `make verifiers` failed
on explicit cancellation throws in the segcore error-boundary check.
Full QueryNode integration,
real device priority effects, peak memory and throughput remain unverified.


## EventBase integration validation (2026-12-04)

The executor is now independent of AsyncFileIO and uses ScopedEventBaseThread,
EventHandler and an EventBase loop callback. The final source passed CMake
reconfiguration and the milvus_core target build/link. The standalone executable
compiled from production sources passed 110 tests in five suites; eight native
ring cases passed 100 repetitions (800 executions), with no skips. New checks
verify submissions run on an EventBase thread, generic write/fsync/read/nop
operations, and eight concurrent callers sharing the bounded executor. Existing
partial-submission, failure, cancellation and ownership checks also passed.

The error-boundary script also failed at this stage. Full verifiers and QueryNode
integration are not established by this refactor. Initialization-failure
injection, destruction racing live calls, and performance comparison remain
unverified. The terminal submission-failure policy remains unchanged.


## Cancellation handling after rebase

The rate limiter uses Folly's `co_stopped_may_throw` for pre-cancelled requests.
This preserves the same `folly::OperationCancelled` result as cancellation
during a rate wait. `WriteAtAsync` translates that result and reports explicit
cancellation checks as `ErrorCode::FollyCancel`. A backend `-ECANCELED` result
requires a cancelled token to qualify as cancellation. Otherwise it is a write
failure. Other I/O failures take precedence over concurrent cancellation.

The standalone segcore error-boundary check now passes.
