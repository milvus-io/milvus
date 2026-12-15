# DataNode I/O budgets

A sequential scan leaves the network idle while DataNode decodes and processes
a batch. Prefetching independently in each reader hides that latency, but the
number of batches in memory then grows with merge fan-in. On the write side,
a buffer per partition has the same problem.

DataNode shares one read round across the active inputs and one write budget
across the active outputs. DataCoord separately estimates how much memory the
task needs to run alongside other tasks. This distinction matters when a task
retains data across rounds or makes temporary copies during decoding.

## From a plan to a batch

For a streaming task, the I/O basis `t` is the smaller of the decoded input
size and the task's target segment size. If any input size is missing, the
partial sum can underestimate the scan, so the task uses its target. The
pool's segment size is a fallback only when the task has no usable basis or
target.

[DataCoord](../../../internal/datacoord/taskresource/resource.go) applies the
memory floor before multiplying by the task's admission factor `f`. It passes
the original basis separately from the memory grant. For example, with the
default 64 MiB floor, a 48 MiB Import V2 task reserves 192 MiB and still has
a 48 MiB I/O basis. Older import requests that omit `read_basis_bytes` can
recover an approximate basis from half the grant under the old 2× model.

[DataNode](../../../internal/datanode/taskcost/read.go) divides the basis once
for each stage. Let `n` be the number of simultaneous input streams and `k`
the number of destinations accumulating rows independently.

| Quantity | Bytes |
| --- | --- |
| Streaming task reservation | `f * max(t, minTaskMemory)` |
| Read batch per stream | `t / readBatchCount / n` |
| Write buffer per destination | `2 * t / writeBufferCoefficient / k` |

The reservation retains its minimum even when `f` is below 1. Each byte
share rounds down to at least one byte because zero can mean unlimited.
Both divisors under `common.storage` default to 4.

The fixed `2 * t` represents one input and one output working set. The
active write buffers together use half of `t` by default. Builders, routing
buckets and storage writers use the same per-destination size. Segment and
binlog boundaries determine layout without changing that size.

For example, Reshard with a 1 GiB basis, one reader and four buckets reads
256 MiB per round and buffers 128 MiB per bucket. Increasing `f` from 2 to 3
raises the reservation from 2 GiB to 3 GiB. Sizing buffers from the larger
grant would grow each bucket to 192 MiB and spend 256 MiB of the additional
reservation on buffered rows. Keeping both sizes unchanged leaves that memory
available for decoding, buffer growth and in-flight uploads.

## One batch ahead

While the consumer processes batch N, the reader can prepare N+1. The reader
starts N+2 only after the consumer takes N+1. A queue with one free slot
would let the producer enqueue N+1 and start N+2 while N is still in use.
Reshard hands the prepared batch directly to the router. Merge keeps one
record per input and starts one read when it takes that record. The merge
retains the record because advancing a reader releases its previous result.
It joins outstanding reads before closing readers, including on error. A
manifest scan that already overlaps fetch and decode needs no additional
prefetch queue.

For Parquet import, independent columns decode the same row range in
parallel. Sub-fields sharing a struct reader stay together. All columns
finish before the reader advances the range or checks the batch size.

A native reader receives its share as `read_batch_bytes`. Storage plans
chunks across and within column groups in the same round, then validates
the results before advancing the cursors. For a partial projection, the
reader sums the estimated in-memory sizes of the selected columns. Formats
without a usable breakdown retain the group estimate. Compressed byte
ranges describe what to fetch, separately from decoded memory.

Column groups can end at different rows. The reader retains the unmatched
rows for alignment while continuing to plan reads across groups. Refilling
only the shortest group would turn parallel reads into small serial requests.

A TEXT column can store references to large objects (LOBs). Before resolving
them, the segment reader divides the same batch budget by the sum of the
projected LOB fields' average widths. Each width uses the files' total
uncompressed bytes and total rows. Reusing a file can reduce its live row
count without changing either total. The reader keeps the configured row
limit, and unusually long values can exceed the estimate.

Thread pools determine how many requests can execute concurrently. With
automatic pool sizing, a dedicated DataNode defaults to four reader threads
per CPU and an Arrow I/O coefficient of four. Explicit pool settings take
precedence. Other roles retain their existing defaults. Pool sizes do not
enter either byte calculation.

## Task estimates

The [scheduler](20260827-datanode-cpu-memory-slots.md) accounts for data that
must remain live across batches. Each task kind has its own factor under
[`dataCoord.taskResource`](../../../configs/milvus.yaml). Most default to 2.
Import V2 and Reshard default to 3. FM index builds, standalone text and JSON
statistics, segment copy and external refresh default to 1.

### Compaction and clustering

Sort retains the whole segment to reorder rows. A sorted merge instead holds
a reader and delete map for every open input. A split processes one input at
a time. DataCoord and DataNode use `CanMergeSort` to select the same path.

Let `r` be the sum of resident input costs for sorted merge or the largest
such cost for split. Each cost includes the delete map and, for V1, the
largest encoded and decoded binlog chunks per field. With
`m = max(t, minTaskMemory)`, the scheduler adds `max(0, r - m)` to the
streaming reservation.
The scaled basis already covers one input working set. Charging the excess
once avoids scaling the same resident data twice.

A schema append uses the larger of the projected input and the added columns,
bounded by the target. A full rewrite also accounts for resident inputs.
A metadata-only change pays the minimum. L0 compaction keeps target Bloom
filters live while processing deletes, so its basis includes both the input
deltas and the target filter statistics. A packed deltalog writer can span
input batches. A legacy writer materializes a whole object on close, so
high fan-out can produce many small logs. Only these legacy targets use the
local staging described below. Staging stores the matches for each target,
including a delete that matches several filters. Replay never probes the
filters again.

Scalar clustering counts distinct keys across the entire input to choose
range boundaries. High cardinality can make that state grow with the full
decoded input, which determines its reservation. Vector clustering uses the
bounded segment basis. Both use the bounded basis for I/O. Analyze accounts
for the clustering key alone.

### Import and Reshard

PreImport V2 and V3 scans share one target across files and account for
decoding. A metadata-only V3 Parquet scan accounts for the footer response
and the Arrow destination by scaling the footer limit before applying the
minimum. NumPy and backup metadata reads use the minimum.

Import V2 shares reads across files and writes across assigned segments.
Snapshot delete maps and bitmaps are charged once after scaling the row
estimate. Reshard reads one stream and routes rows by channel and partition.
Each pair counts as one destination. `fragmentSizeInMB` guides source
grouping and sets the target logical size of a sorted fragment. It does
not change the write share.

Reshard, Import V2, L0 import and legacy L0 compaction share the same
output buffer. A destination that fits its share writes directly. Even an
exact fit can be the last batch. When another row would overflow the
buffer, staging is useful only if one replay batch can hold more than the
share. The destination then appends its records, including its final tail,
to one task-local Arrow IPC file. Each destination tracks its own ranges.
The file is created on the first spill and removed when the task exits.

All readers and direct writes drain before replay. A single writer
(`k = 1`) handles all staged destinations in order. The reader can prepare
one more batch while the previous write runs. Each batch groups consecutive
pieces for one destination up to `ReadBatchBytes(1)`. An indivisible row
can stand alone. Import uses the smaller of one read round and the target
fragment size for replay. Reshard takes the target from its plan. Import V2
and L0 import use the configured target. With a 1 GiB basis and four
destinations, each 128 MiB share already fits a default fragment. These
writers can upload independently while reading continues. With 1,024
destinations, each 512 KiB share can spill on overflow so replay combines
the pieces. The target never clips a direct write buffer.

Import files share the buffers of their assigned segments. The segment
picker runs once during routing. Each output batch becomes one sync task.
Packed writers consume its records in order and close once, so V3 performs
one manifest transaction for the batch. L0 import writes one deltalog per
batch. A source file boundary does not force a sync.

Import V3 merges one group of fragments at a time into a single output.
Multi-pass merges use the same write buffer size for intermediate Arrow IPC
records and final output. Each pass closes its readers before committing
the output.

### Indexes and statistics

Vector and scalar indexes account for the indexed field. BM25 accounts for
the selected fields. FM uses its modeled build peak, including the suffix
array. A disk build can consume batches incrementally, whereas an in-memory
build can retain a complete tensor after the reader advances. For a dense,
non-nullable internal vector, the manifest scan copies each Arrow slice
directly into the final tensor. Storage chooses the read rounds just as it
does for other scans. The destination layout determines the copy offset
and never sets a second batch size.

Standalone text and JSON statistics each reserve at least 512 MiB per task
for dictionary construction. Inline builds raise the parent reservation to
at least `f * 512 MiB` once across all fields. Parallel text builds use one
worker per whole GiB granted, with at least one worker and at most one per
field.

## Ownership and publication

Each destination can have one buffer being filled and one being written.
When the next buffer is ready, the producer waits for the previous write
to finish before handing it off. Slow writes can therefore stall production
and eventually prefetch. Other destinations can continue writing. There is
no barrier between read rounds. Both buffers use the same write share.

For Reshard the handoff covers sorting, encoding and uploading one bucket's
fragment. Import V2 files that target the same segment share a single
outstanding sync. L0 compaction tracks each target segment independently.
A multi-segment writer can fill the next segment while closing its predecessor.
Each clustering bucket has its own multi-segment writer.

A complete object such as a manifest already has a known length. Passing it
to the S3 CRT client lets the transport choose a single or multipart PUT
without staging another copy. A Parquet writer streams bytes as it encodes
them. It finishes encoding one column group at a time and can start the
next group while the previous upload is being acknowledged. The writer
waits for every started upload, including on error, before returning.

A failed handoff leaves the current buffer with its producer. The task drains
outstanding writes before releasing resources and publishes results only
after all writes succeed. The scheduling estimate cannot bound process RSS.

Sort and sorted merge retain compatible string slices in output row order
to avoid reading the segment back for text indexing. Indexing starts after
the segment writer finishes. The native builder consumes at most 65,536
rows per Arrow slice so it can release temporary string views and check
for cancellation between slices. The original buffers stay pinned through
the native load. If a later chunk is incompatible, the
entire field falls back to persisted data. Combining a retained prefix with
a fresh scan would duplicate rows.

## Verification

For fixed input, target and fan-out, changing one task's factor should change
its reservation while preserving the batch and buffer sizes at the readers
and writers. Uneven column groups exercise row alignment and the handoff
between rounds. Cancellation during upload must leave no partial result
visible. After filtering and segment rollover, a resident text build must
produce the same row order as a build from persisted data.
