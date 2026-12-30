# DataNode I/O budgets

## Goals

DataNode overlaps network I/O with decoding, routing and encoding.
At a fixed task size, adding input files or output partitions should
divide the same batch budget among more readers or writers. A slow
upload should eventually stop its producer from reading more data.

DataCoord estimates the memory needed to run tasks together. Reserving
space for an entire streaming scan can leave workers idle. Reserving one
read batch for a sort misses the input retained for reordering. The choice
depends on which data survives the next batch. DataNode sizes I/O within the admitted memory, using known input and phase sizes to limit allocations.

## From a plan to a batch

For a segment-bounded scan, the I/O basis `t` is the smaller of the
estimated input and the task's target segment size. If an input
size is missing, the scan uses its target because a partial sum can
underestimate the work. When the plan lacks a target, the configured
segment size supplies the bound. The [task estimates](#task-estimates)
below describe tasks that size their work by a field, a whole segment
or state retained across batches.

[DataCoord](../../../internal/datacoord/taskresource/resource.go) sends the
memory estimate in `task_memory`. Hummer supplies the same property for
legacy slot-only requests. The existing `read_basis_bytes` is useful when
an input or a phase has a smaller working set than the memory reservation.

[DataNode](../../../internal/datanode/taskcost/read.go) divides the admitted
memory `M` between the read and write budgets. Let `n` be the number of
simultaneous input streams and `k` the number of destinations accumulating
rows independently.

| Quantity | Maximum bytes |
| --- | --- |
| Read batch per stream | `M / 2 / readBatchCount / n` |
| Write buffer per destination | `M / writeBufferCoefficient / k` |

A known input or phase size can reduce these shares. For example, a scalar
clustering task may reserve memory for the full input while its I/O remains
bounded by the target segment. Direct requests without a memory estimate
retain the data-basis fallback. The scheduler's minimum and multiplier are
already reflected in the memory grant. External refresh shares the same
read and write limits across its concurrent function-output builders.

Each byte share rounds down with a minimum of one byte because zero can
mean unlimited. A segment or file boundary can end a write early without
changing the buffer size.

## What stays live at the peak

### Why both divisors default to four

Consider a routing stage with one batch in use and one being prepared.
Each destination can fill its next buffer while the previous write
finishes. The two settings under `common.storage` control different
parts of this overlap.

| Owner | Logical payload across the task | At `M = 2 GiB` with defaults |
| --- | --- | ---: |
| Readers, current and next round | `M / readBatchCount` | 512 MiB |
| Producers, one buffer per destination | `M / writeBufferCoefficient` | 512 MiB |
| Writers, one pending handoff per destination | `M / writeBufferCoefficient` | 512 MiB |

A read divisor of four lets two rounds overlap using half an input
working set. The divisor sizes a round. A scan spanning many segments
can take more than four rounds. A write divisor of four lets two sets
of output buffers overlap using one output working set.

With four readers, each gets 64 MiB per round.
With sixteen destinations, each gets 32 MiB per buffer. Changing either
count divides the same total among more owners, up to rounding.

With the defaults the three sets hold up to `0.75 * M` when full and distinct. The remaining quarter covers temporary work and differences between logical and allocated sizes. Changing only the read divisor to two would
use that entire margin. Changing only the write divisor to two would
bring the total to `1.25 * M`.
Larger divisors shrink each transfer and can increase request overhead.
These are logical targets. Process RSS also depends on the allocator,
shared buffers and other tasks.

### Accounting for allocations

The table describes one streaming stage. To estimate a task peak, trace
each allocation from its first use to its last owner. Count a buffer once
when ownership moves. A slice can keep the whole allocation live. During
a copy, count both allocations until the original can be released.

| Memory | What determines its size | When it can be reused |
| --- | --- | --- |
| Streaming payload | Active rounds and output handoffs above | The consumer releases a batch or the write completes |
| State retained across batches | For example, a merge's delete maps, the full sort input or a build tensor | The last reader, sort or index builder using it finishes |
| Temporary allocations | Compressed and decoded pages, Arrow capacity growth, sorted columns and encoder buffers | The operation releases the old representation or closes the encoder |
| Shared allocations | Client pools such as the S3 CRT buffer pool | The client can reuse blocks across requests and tasks, including after a task ends |

Compare successive phase peaks only after the earlier workers have
drained. For example, replay can reuse the scan's working set. A sort
during replay still holds its input while constructing sorted columns.
An open writer can retain encoder state for each column group even
between calls. Count these allocations across live writers separately
from any shared client pool. The same buffer size at two layers does
not imply that they share an allocation.

A row wider than its share, an unusually large decoded page or a
retained slice can exceed a logical target. A queue retaining one more
batch per round can grow with the entire input. No fixed admission
factor covers that growth.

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
parallel. Sub-fields sharing a struct reader stay together. The reader
checks the batch size after all columns finish the range. A wide range
can therefore cross the byte target. File bytes, decoded column values
and the Arrow buffers built from those values can coexist during decoding.

For an index build, DataNode passes the share as `read_batch_bytes`. Milvus
[sets the Storage batch size](../../../internal/core/src/storage/loon_ffi/util.cpp)
for that reader. The packed batch reader plans chunks across column
groups by row offset. It may exceed the byte target to obtain rows for
every requested column. Groups can end at different offsets, so the
reader retains unmatched rows for the next batch.

Thread pools determine how many requests can execute concurrently. With
automatic pool sizing, a dedicated DataNode defaults to four reader threads
per CPU and an Arrow I/O coefficient of four. Explicit pool settings take
precedence. Other roles retain their existing defaults. Pool sizes do not
enter either byte calculation.

## Task estimates

The [scheduler](20260827-datanode-cpu-memory-slots.md) accounts for data that
must remain live across batches. Five categories share the admission factors under
[`dataCoord.taskResource`](../../../configs/milvus.yaml): vector index, scalar
index (including FM), statistics, compaction (including clustering and
Analyze), and import (including Reshard, copy and external refresh).
Import defaults to 3 to cover routing and sorting. The other four factors
default to 2. FM uses half its modeled peak as the basis so the default
scalar factor reserves the peak once, subject to the working-set minimum.
CopySegment and ExternalRefresh use configured memory bases (1 GiB by
default), scaled by the import factor.
With the default factor, each reserves 3 GiB.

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
deltas and the target filter statistics. L0 buffers the matches for each
target, including a delete that matches several filters. Replay never
probes the filters again. For a batch of `rows` keys and `k` filters the
hit slices hold `rows * k` booleans. For example, 8,192 keys and 1,024 filters
use 8 MiB for the flags alone. Splitting the probe into parallel calls
does not reduce this total. The next batch reuses the slices, so capacity
tracks the largest batch seen, independent of the number of batches.

L0 compaction writes one deltalog per matched target. A full buffer
ends a batch. Only the last batch closes the writer, both during the
scan and during [replay](#writer-sizing-for-high-fan-out). For example,
a target with 8 MiB of deletes and a 512 KiB write share can receive
16 batches and still produce one log.

The legacy uploader needs one contiguous encoded object. The writer
fills in the header at close without copying the payload. The object
stays live through upload and can exceed the write share. When the same
keys match several targets, these objects can coexist and exceed the
task reservation.

When a legacy destination can reuse JSON, the staged record
preserves the selected JSON values alongside the keys and timestamps.
Replay forwards them in order without another JSON encoding pass. Packed
writers consume only keys and timestamps.

Scalar clustering counts distinct keys across the entire input to choose
range boundaries. High cardinality can make that state grow with the full
decoded input, which determines its reservation. Vector clustering uses the
bounded segment basis. Both use the bounded basis for I/O.

Analyze accounts for the clustering key alone. The native reader knows
the sampled tensor size only after the training limit has been rounded
down to whole rows. It uses that size as `t` and applies the same minimum
and divisor for sampling and assignment. The minimum does not change
the sample count or the tensor allocation. Assignment produces one centroid
ID per row. Analyze queues these encoded mappings separately from the
segment writers. Slow uploads can retain several mappings until completion.

Compaction and external refresh limit function inputs before execution.
Fixed vector widths determine the row limit. Sparse results have unknown
width, so each call handles at most 4,096 rows. The actual result sizes
then determine Arrow batch boundaries. For native lists, each column
also has a separate limit of half the signed 32-bit child offset range.

### Import and Reshard

The V2 checker advances active jobs before sizing pending imports.
V2 and V3 share up to eight concurrent file probes per coordinator.
PreImport V2 and V3 scans use the sum of source file sizes, bounded by the
target segment size, as their read basis. The coordinator records source object
sizes when creating tasks, expanding backup and L0 prefixes to their concrete
objects. Recovery probes only missing sizes for unfinished scans, with one
deadline across jobs. Any remaining unknown size falls back to the target.
The import memory factor applies after the working-set minimum. Metadata-only
V3 tasks use the same minimum, including a larger configured Parquet footer
when necessary.

Import V2 shares reads across files and writes across assigned segments.
Snapshot delete maps and bitmaps are charged once after scaling the row
estimate. Reshard uses the preimport input size (falling back to physical
file size) for grouping and memory admission. Recovery prefers the saved
input estimate, then the legacy measured size, then per-file statistics
from completed PreImport tasks. Incomplete statistics fall back to the
segment target. Reshard reads one stream and routes rows by channel and
partition. Each pair counts as one destination.

Both paths [gather selected rows](../../../internal/datanode/importv2/hash.go)
into Arrow records while the decoded source batch is still live. Import V2
can keep earlier records in a sync task until upload completes. Reshard separates
routing from sorting. Sorting can hold input, reordered columns and
encoder state at once.
For a known 1 GiB input basis, import reserves 3 GiB. The input basis
still limits a read round to 256 MiB and all write buffers to 512 MiB.
The remaining headroom covers the overlapping working sets.

Reshard sorts a full fragment even when the input estimate is small.
For admission, it takes the larger of the segment-bounded input and
`fragmentSizeInMB` (in bytes). The task stores this fragment target so
dispatch and retries use the same value as admission. The shared import
factor covers sorting and I/O together. The fragment target also guides source grouping and
sets sort boundaries independently of the read and write buffers.

Reshard uses logical row widths for fragment boundaries and accounts for
protobuf expansion of legacy arrays when buffering records. Each bucket records
the row count and total bytes for each planned fragment. A row that
exceeds the target forms its own fragment. The index determines sort
boundaries during replay and never triggers a buffer flush. Several
pieces can form one sort input. A piece crossing a boundary supplies
Arrow slices to adjacent sorts without copying the rows.

Import V2, L0 import and both L0 compaction formats use the same
[writer plan](#writer-sizing-for-high-fan-out). The source read window
does not select the write mode or change replay boundaries. For example,
with a 26 MiB basis and two destinations, each share is 6.5 MiB at the
default coefficient. The 16 MiB read minimum does not combine two shares
into a larger upload. Both destinations stage even their last partial
batch and replay one at a time because the basis is below 32 MiB.

Import files share the buffers of their assigned segments. The 3.0 picker
selects a candidate for each batch at routing time. Replay preserves that
assignment. Each output batch becomes one sync task. Its input remains
available through retries. A high fan-out can therefore increase the file
count in Import V2 and L0 import.
Packed writers consume its records in order and close once, so V3 performs
one manifest transaction for the batch. L0 import writes one deltalog per
batch. A source file boundary does not force a sync.

Import V3 merges one group of fragments at a time into a single output.
Intermediate and final passes use the same write buffer. The local IPC
writer splits that buffer into messages sized for one reader in the
widest group of the next round. For example, if 256 fragments merge into
two runs, a 64 MiB read round gives each run 32 MiB. Splitting after
decoding would retain the entire message in each reader. One oversized
row stays intact. Each pass closes its readers before committing the output.

### Indexes and statistics

Vector and scalar indexes account for the indexed field. BM25 accounts for
the selected fields. FM uses its modeled build peak, including the suffix
array. A streaming scan can finish a batch and release the Arrow buffers
while a vector build still holds every vector collected so far.

#### Vector tensor ownership

On 3.0, [VectorMemIndex](../../../internal/core/src/index/VectorMemIndex.cpp)
uses `VectorBuildBuffer` to gather dense vectors and embedding lists.
[VectorDiskIndex](../../../internal/core/src/index/VectorDiskIndex.cpp)
can read eligible dense manifest input into an owned tensor when the
index accepts memory input. Other disk builds keep their file-backed
path. Sparse builds retain the existing sparse row representation.

The materializer collects physical vectors in one pass. Counting valid
vectors first would require another scan when metadata lacks that count.
Instead, the materializer chooses an initial capacity from the field layout
and appends each batch at the next free offset. Validity and embedding
offsets preserve the mapping to logical rows. For non-nullable dense input,
the manifest scan can copy Arrow slices directly into the final tensor.
Storage chooses the read rounds independently of the destination layout.

| Input | Initial tensor capacity | Reason |
| --- | --- | --- |
| Non-nullable dense | `rows * row_bytes` | Each row contributes exactly one vector. |
| Nullable dense | `min(field_size, rows * row_bytes)` | A null row contributes no vector. |
| Vector array, including embedding lists | `field_size` | A parent row can contain multiple vectors. |

[DataCoord](../../../internal/datacoord/taskresource/resource.go) sets
`field_size` from [GetFieldBinlogSize](../../../internal/datacoord/meta/segment_info.go).
It uses the recorded memory size of the field or its column group, falling
back to the segment size when field statistics are missing. Parquet file
compression alone therefore cannot explain a difference between capacity
and payload. If the estimate is too small, the buffer grows as vectors arrive.
Without a recorded capacity, nullable vectors and vector arrays allocate
as batches arrive.

At handoff, `Take()` moves a full buffer directly to the builder and
releases an empty one. For `0 < used < capacity`, it allocates exactly
`used` bytes, copies the valid prefix once and releases the original
allocation before returning. Transferring the larger buffer would keep
its unused capacity alive for as long as the index owns the tensor.
Copying even a nearly full buffer gives the builder the same guarantee
for every input size. It retains only the vector payload.

During the copy, the two allocations total `capacity + used` bytes.
The scheduler uses the estimated field input and `vectorIndexMemoryFactor`
(default 2) to allow for temporary overlap. A projected field can have a smaller admission estimate than the
column group used to size the initial allocation.
For example, a 4 GiB payload in a 6 GiB allocation requires 10 GiB of
tensor allocations during the copy and retains 4 GiB afterwards. A 4 GiB
admission basis reserves 8 GiB at the default factor. This temporary excess
is an accepted cost of the one-pass build. The reservation guides placement.
The materializer needs no runtime budget check or threshold for unused
capacity. Reducing `read_batch_bytes` cannot remove the overlap at handoff.

#### Text and JSON statistics

Standalone text and JSON statistics reserve `f * max(t, 512 MiB)`, where
`t` is the combined input of the selected fields and both factors default
to 2. Apply the dictionary floor once per task. A 128 MiB input therefore
reserves 1 GiB and a 768 MiB input reserves 1.5 GiB. The reader uses the
general 64 MiB minimum. The 512 MiB dictionary allowance and the admission
factor do not enlarge its window. For TEXT, 3.0 estimates the input
as the larger of the recorded size and 64 KiB per row to account for LOB
bodies during admission. Reads use the
recorded field or column group size, as they do for ordinary TEXT indexes.
Storage forms a batch of references before resolving LOBs. The resulting
text can therefore exceed the batch target.

Inline builds raise the parent reservation to at least `f * 512 MiB` once
across all fields. Text and JSON builds use one worker per whole GiB granted,
with at least one worker and at most one per field. More concurrent field
readers divide the same read basis among them.

## Ownership and publication

[OutputCommits](../../../internal/storage/output_commits.go) tracks one
pending write per destination. When the next buffer is ready, the
producer waits for the previous write to finish before handing it off.
Other destinations can continue writing until their own handoffs block.
Both buffers use the same write share.

Import V2 files that target the same segment share a single outstanding sync.
Each clustering bucket closes its current segment before opening the
next, keeping one writer per active bucket during direct writes and
replay. Reshard publishes descriptors in planned order
after all fragment uploads succeed.

A failed handoff leaves the current buffer with its producer. The task drains
outstanding writes before releasing resources and publishes results only
after all writes succeed.

Sort and sorted merge retain compatible string slices in output row order
to avoid reading the segment back for text indexing. Indexing starts after
the segment writer finishes. The worker sends at most 65,536
rows per Arrow slice so it can release temporary string views and check
for cancellation between slices. The original buffers stay pinned through
the synchronous build. If a later chunk is incompatible, the
entire field falls back to persisted data. Combining a retained prefix with
a fresh scan would duplicate rows.

## TODO for the next Storage upgrade

Storage `2b00448b` on 3.0 opens and reads column groups in sequence
on the packed batch path. Chunks within a group can run in parallel.
A packed writer closes its column groups in sequence. DataNode can still
overlap independent readers and writers using the task budgets above.

Once [milvus-storage #902](https://github.com/milvus-io/milvus-storage/pull/902)
lands, update the official dependency to open, read and close column
groups in parallel. Verify row alignment, file ordering and error propagation
with uneven groups. Repeat the multi-group measurements with the same
task budgets.

The same upgrade can preserve native error codes from key retrieval
across the Parquet callback. The current reader reports transient and
allocation failures separately. Other plugin failures without a matching
Storage status surface as a storage error. Plugin diagnostics can contain
key material and must stay out of returned errors.

## Evidence for the default factors

The original master experiment ran 20 workloads once each on a
dedicated DataNode with the default I/O
settings on 2026-12-15. The development build included local changes on
top of [this Milvus revision](https://github.com/milvus-io/milvus/commit/ff6ba04550badb1ed0017e30e5032ecd2065d57e)
and used milvus-storage `8fcb990e`. These measurements
explain the factor choices for that build. They predate the switch back
to the Storage version pinned by Milvus master and the change to
input-based reservations for standalone text and JSON statistics.

The table records the original choice of factors. A 3.0 comparison
needs the same row groups and inputs on both builds. Report the raw heap
delta and a separate series subtracting measured jemalloc thread caches
and shared CRT pool allocations at each sample and at the starting point.

The reservation comes from the task request. The observed peak is the
largest sampled sum of Go `HeapAlloc` and jemalloc `stats.allocated`
during the task, minus that sum just before it started. Each sample pairs
the two heap readings. The change in process allocations can include
shared buffers and objects awaiting collection. Sampling can miss short
peaks, and reclamation of earlier allocations can reduce the increase.

| Task | Reservation (MiB) | Peak heap increase (MiB) |
| --- | ---: | ---: |
| Sorted merge | 2,048 | 1,385.6 |
| Vector clustering | 2,048 | 1,339.1 |
| Import V2 | 3,072 | 2,565.1 |
| Reshard | 3,072 | 2,514.5 |
| Scalar index | 128 | 190.8 |
| Import V3, one task with two fragments | 292.5 | 372.2 |

At a 1 GiB basis the first two samples fit within `2 * t`. Import V2
and Reshard both exceeded `2 * t` and stayed below `3 * t`. This
motivated the default import factor of three.

Only the last two tasks exceeded their reservations in this run. At the
combined peaks the native heap had grown by 187.5 MiB and 356.8 MiB,
respectively. An earlier Import V3 run showed native allocations persisting
past upload and dropping in blocks of about 128 MiB after an idle interval.
That pattern is consistent with CRT pool reuse. The samples cannot assign
a particular block to a task, so the table includes the full increase.
To attribute a repeatable excess, compare the lifetime of task allocations
with the reuse of shared buffers across tasks.

## Writer sizing for high fan-out

At `t = 1 GiB`, increasing the number of destinations from 16 to 1,024
shrinks each buffer from 32 MiB to 512 KiB. Both cases hold 512 MiB of
accumulating rows. Opening a writer for each destination, however, can
multiply encoder and multipart upload state by 64. A shared I/O pool only
limits running calls. A writer can survive across calls.

[WriterPlan](../../../internal/datanode/taskcost/read.go) chooses the mode
before routing for Import V2, L0 import, Reshard, L0 compaction and
clustering. The
per-writer estimate `w` comes from `common.storage.writerMemorySizeInMB`
(default 32 MiB). It preserves the write share selected by the task budget.

- If the write share is at least `w` and no sort is required, stream
  directly. The share already limits fan-out. No separate writer limit
  applies.
- Otherwise, finish routing to local storage before uploading. Preserve
  the original write share during replay. Run at most
  `max(1, floor(t / max(w, s)))` writers, where `t` is the effective working
  set capped by half the admission grant, and `s` is the largest logical
  sort input planned from the staged pieces, or zero without sorting.
  [Replay](../../../internal/storage/output_replay.go) takes a slot before
  assembling a sort input and releases it after close or abort. When all
  slots are occupied, the producer cannot assemble another fragment.

With a 1 GiB basis and 1,024 destinations this permits 32 unsorted
writers, or eight when the largest sort input is 128 MiB. Reading a
fragment in 512 KiB pieces
does not reduce the amount retained for sorting. A writer can hold
sort input and native buffers simultaneously, so `max(w, s)`
does not bound their sum. Actual native memory depends on the backend
and column groups. The task reservation already allows for encoder state,
temporary allocations and shared upload buffers. Charging another `w`
per writer would count that allowance twice. For a small task or a single
oversized row, one writer still has to make progress.

[Staged outputs](../../../internal/storage/output_spill.go) share a local
file per task and schema. Even the last partial buffer goes to disk.
The file holds Arrow IPC records in append order with an in-memory range
index per destination. With encryption enabled, each record is sealed
with AES-GCM using a random task-local key and its ordinal as authenticated
data. The key stays in memory. Final writes continue to use the encryption support of their storage
format.

Allow local space for all routed rows, including repeated L0 matches
and IPC overhead. A disk error fails the task. Replay stops scheduling
on failure and drains active writers before removing the file. DataNode
startup removes abandoned files after a crash.

## Invariants and verification

- **Change the admission factor alone.** For fixed input and target,
  the read basis and total write share stay unchanged. Compare per-stream
  shares at the same concurrency. Never use the difference between the
  grant and logical payload for another queue.
- **Trace the [tensor handoff](#vector-tensor-ownership).** A full buffer
  moves without a second allocation. For a partial buffer, count both
  allocations during the copy and only the valid payload afterwards.
  Neither path needs another scan to count vectors.
- **Delay consumption or upload.** Hold batch N and check that N+2 cannot
  start. Block a write and check that the next handoff to the same
  destination waits. Adding more rounds must not accumulate pending batches.
- **Increase fan-out at fixed input.** Check the sum of read and write
  shares separately. Track live writers, column groups and per-target
  state as well. A constant sum of row buffers says nothing about those
  counts.
- **Account for new state across rounds.** Identify its owner, size and
  release point. If the size follows the entire input or the number of
  targets, revisit the task estimate. For a peak above the estimate,
  separate live task data from temporary copies and shared pool growth
  before changing a factor.
- **Check correctness at handoff.** Uneven column groups must preserve
  row alignment. Filtering and segment rollover must preserve text index
  row order. On cancellation, drain writes and publish no partial result.
