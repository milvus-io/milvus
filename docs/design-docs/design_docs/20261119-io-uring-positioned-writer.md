# Asynchronous file writes for QueryNode loads

QueryNode uses `SequentialFileWriter` for append streams and
`PositionedFileWriter` for known-size files. The [local file writer
interfaces](20261223-local-file-writer-interfaces.md) share a file handle,
[write rate admission](20261117-async-local-write-admission.md) and error
handling across both backends.

## Configuration

Except for `queryNode.mmap.writeback`, the settings below are internal to
`queryNode.segcore.load.localFileIO` and omitted from shipped YAML templates.
Set the backend, io_uring request limit and LOW write priority under this prefix.
Write mode, buffer size and rate limits still accept the legacy
`common.diskWrite*` settings when the new key is absent or has its default
value. Remove the corresponding legacy setting when migrating.

| Setting | Effect |
| --- | --- |
| `writeBackend` | Defaults to `pool`. Select `io_uring` on Linux to submit open, write, optional data sync and close through liburing. Configuration changes apply to subsequent loads. |
| `ioUringMaxInflight` | Limits outstanding requests across the process. Accepts 1 to 128. Missing or invalid values use 64. The pool ignores this setting. |
| `writeLowPriorityIdle` | Defaults to true. Only a LOW write with effective LOW scheduling priority sets `IOPRIO_CLASS_IDLE`. All other SQEs keep priority zero. Disabling the option also leaves LOW at zero. Changes apply to the next SQE on open files. |
| `writeMode` | Selects buffered or direct writes. An explicit per-file mode takes precedence. Otherwise HIGH uses buffered I/O. |
| `threadPoolSizeFactor` | Sets dedicated local workers per effective CPU, default 1, capped at 1024 workers. Zero selects the shared async executor. The ring has its own request limit. |
| `queryNode.mmap.writeback` | Requests a final data sync for buffered mmap chunks. The pool temporarily sets IDLE for LOW writeback. Native sync requests use the file's scheduling order and leave SQE priority at zero. |

QueryNode applies all settings together after registering watchers and on
each change. An invalid backend is rejected before mutating native state.
Unchanged rate settings retain the available credits and any outstanding
advance. The device scheduler may ignore the hint, and buffered writeback
may lose the submitting priority.

## File lifecycle

Chunk loaders select the backend once per load. Packed and legacy index loads
use the same selection for staging, opening files, publishing and cleanup.
Cleanup skips unopened targets so it cannot retry failed ring initialization.
Standalone callers select a backend before opening a writer. The writer
keeps the load priority and sequence through close.

- For streams of unknown size, use `SequentialFileWriter::OpenAsync` and
  serialize `WriteAsync` calls on the file. The writer buffers partial blocks
  and submits each block at the number of bytes already
  written. Only a completed block advances the offset. A failed block write
  invalidates the stream. Synchronous callers use `Write` and
  `Finish` with the same pinned backend.
- Pass the exact size, including zero, to `PositionedFileWriter::OpenAsync`.
  Use `WriteAtAsync` for disjoint ranges. Only `MmapChunkTarget` can write a
  complete chunk and map it through the same descriptor. Positioned writers
  allocate no sequential buffer. Keep each source alive through completion.

1. Prepare the directory on the selected worker. Open the file through the
   selected backend. Cancellation before submission leaves an existing file
   untouched. A successful open transfers cleanup responsibility to the target.
2. Write sequential blocks or disjoint ranges. Each task owns any direct-I/O
   alignment buffer and borrows its descriptor and input until completion. Individual submissions
   are capped at 64 MiB. Short writes advance the offset and buffer. EINTR
   retries the remaining bytes without another rate charge.
3. Join all started writes. Index files can contain holes, so truncate them
   to the declared length. A sequential stream or chunk plan needs truncation
   only if direct I/O padded its tail. When buffered writeback is enabled,
   the pool calls `fdatasync` on its worker. The native path awaits
   `IORING_OP_FSYNC` with `IORING_FSYNC_DATASYNC` before mapping or closing.
   Both synchronize file data and metadata needed to retrieve it, including
   file length. Neither requires unrelated metadata updates. Once finalization
   begins, cancellation cannot interrupt the sync. A failed sync fails the
   write and releases the descriptor through cleanup.
4. Verify the length with `fstat` and map a nonempty chunk through its
   original descriptor before closing. A failed close unmaps the region. The target retains cleanup responsibility until the
   chunk guard is installed. Close ignores cancellation. A close completion,
   including an error, consumes the descriptor. If submission failed before
   acceptance, the writer closes the descriptor during cleanup.

Native writes and mmap chunk finalization bypass the local pool.
Directory operations, mapping and necessary truncation remain synchronous.
Other users of the pool include local reads and third-party index operations.

Both index readers await each slice callback before releasing its input and
admission lease. A failure cancels pending work. All started slices drain
before cleanup. Checksums are combined in entry order. Pool-backed index
writes schedule `pwrite` on the local executor. Independent async open and
finish requests also use that executor. An append that fits the buffer needs
no dispatch. A larger append queues one batch covering all of its blocks.
A chunk finalizer performs its blocking file work on its current worker.
Native io_uring submissions bypass the local file pool.

## Chunk materialization

Single fields and column groups share the same layout and serializers. Each
column has its logical length and starts on a 4 KiB boundary. Memory targets
consume bytes immediately. An mmap target records a `ChunkWritePlan` that
borrows Arrow buffers and retains the prepared column writers. Source arrays
stay alive through finalization. The plan exposes contiguous byte ranges
directly and assembles mixed ranges, booleans, zeros and legacy ARRAY rows
on demand.

`MmapChunkTarget` verifies the total size with the writer, then reads the
plan in blocks of up to 1 MiB. The pool worker writes them inline. For
multi-block plans on io_uring, two coroutines each claim the next block
when their previous write completes. If one fails, it cancels its peer.
Both drain before the target releases borrowed data.

Each loop uses a private `PositionedFileWriter::WriteBatch` to retain its
rate-limit wait budget and reuse one aligned buffer. The target borrows
contiguous bytes and assembles other ranges into that buffer on demand.
The writer uses the same buffer for unaligned direct writes and tail padding.

Cells in a read window or synchronous batch finalize sequentially. Admission
therefore charges staging once per window or batch. The estimate reserves
two blocks even for borrowed data and includes retained vector-array row
tables and sparse offsets for the largest cell in that batch or window.
The plan copies row and element validity bits from Arrow as it fills each
block. Arrow input and range metadata are additional to the staging limit.

## Ring scheduling and failure handling

`IoUringExecutor` owns a 128-entry ring on a Folly EventBase thread. Each
submission batch reads the current limit. Raising it takes effect on the
next arrival or completion. Lowering it lets outstanding operations finish
before admitting more work below the new limit. Neither change recreates the ring.

The scheduler applies the configured URGENT, HIGH and LOW weights, then
sequence order within each class. Unnumbered loads follow numbered ones.
At most 16 requests can run data syncs. When the limit is 2 to 16, the
scheduler reserves one slot for other operations. A limit of 1 serializes
all operations, including syncs. If every pending request is blocked,
the scheduler keeps the current priority and its remaining quota until
a request can run.
On equal sequences, an eligible sync takes precedence to release
the file and its admission lease sooner. Each queue preserves FIFO order
for ties.

An eventfd wakes the completion handler. It consumes completion entries and
releases slots before resuming callers, even when their executors are busy.

Linux links liburing directly. The executor accepts independent operations
with one completion per submission and reserves `user_data` for tracking.
Linked, multishot and completion-suppressed operations are unsupported.

| Condition | Handling |
| --- | --- |
| Unsupported platform, missing probe or missing OPENAT, WRITE, FSYNC or CLOSE | Use the pool. Setup, probe or eventfd registration errors ENOSYS, EPERM, EACCES and EOPNOTSUPP also select the pool. Other initialization errors propagate. |
| Cancellation | Remove pending requests even when the ring is full. Drain submitted I/O before releasing buffers. A real I/O error takes precedence. A backend ECANCELED counts as cancellation only with a cancelled token. |
| Partial submission | Retry only the unaccepted suffix. Retry EINTR. A terminal submit failure drains accepted requests, tears down the ring and fails pending and future requests until restart. No replay through the pool. |
| Individual completion failure | Fail that operation and leave the ring available. A zero-byte result for a nonempty write is a write failure. |
| Shutdown | Callers must drain their tasks first. Destroy the executor outside its event thread. Detach the handler and destroy the ring before stopping the thread. |
