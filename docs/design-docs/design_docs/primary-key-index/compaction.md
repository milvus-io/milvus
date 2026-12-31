# Primary Key Index Compaction

- **Created:** 2026-10-16
- **Author:** bigsheeper
- **Status:** Draft
- **Component:** DataCoord, DataNode, `internal/datacoord/pkindex/compaction`, `internal/datanode/pkindex/compaction`
- **Related work:** Primary Key Index Manifest Service (`manifest.md`), Primary Key Index Core Library (`core-library.md`), issue #52305

## Summary

The primary key index keeps one LSM tree for each vchannel. The manifest of
the vchannel lists the SST files of the tree, newest first.

A **handover** is the step in which the streaming node uploads its frozen
in-memory data as SST files and commits them to the manifest as a flush (see
"Handover cycle" in `core-library.md`). Each flush adds tables to the front of
the list.

Compaction merges a contiguous range of these tables into new tables and
replaces the range in the manifest. DataCoord plans the work and commits the
result. A data node does the merge. The manifest service stays the only
writer of the manifest.

## Problem

Without compaction, the table list of a vchannel grows with each handover.
This has two costs:

- **Read cost.** A lookup probes every table whose key range covers the key.
  User primary keys are often random, so every flushed table covers almost
  the whole key space. The number of probes grows with the number of tables.
- **Space cost.** An upsert writes a new value for a key that an older table
  already holds. A delete writes a tombstone. The old values and the
  tombstones stay in object storage forever.

## Scope

In scope:

- The run structure of the manifest and the checks of the compaction edit.
- The trigger rules and the planning in DataCoord.
- The task orchestration in the generic task scheduler of DataCoord.
- The merge on the data node.
- The link with the GC of the manifest service.

Out of scope: see "Known Limits and Follow-ups".

## Runs in the Manifest

A **run** is a set of tables whose key ranges do not overlap. The proto field
`SSTRef.sorted_run_id` in `pkg/proto/pkindex.proto` records it.

```protobuf
message SSTRef {
  ...
  // 0: the SST came from a flush and is a run of its own (an L0 table).
  // Otherwise the SSTs of one compaction share one run id; their key
  // ranges do not overlap and they are listed in ascending key order.
  int64 sorted_run_id = 7;
}
```

Rules of the model:

- **Flushed table.** A table with run id 0 comes from a flush. This document
  also calls it an L0 table. Each flushed table is a run of its own. A flush
  always writes run id 0. `applyFlush` sets the field to 0 and ignores the
  value in the request.
- **Compacted run.** All outputs of one compaction share one nonzero run id.
  Their key ranges do not overlap. The list holds them in ascending key order.
  The tables of one run have the same age, so their order in the list does not
  tell new from old.
- **Flushed-table prefix.** The flushed tables are always a prefix of the
  newest-first list. A flush adds tables only at the front. A compaction
  never puts a flushed table behind a run.
- **Run id source.** DataCoord takes the run id from its cluster's ID allocator
  when it plans the task. The allocator also gives the SST IDs, so a run id is
  unique.

The list stays flat. A reader that does not know runs still gets correct
results: it checks the min and max key of each table, and the order inside a
run does not matter.

### Checks of the compaction edit

`applyCompaction` in `internal/datacoord/pkindex/manifest/manager.go` applies
a compaction to the current manifest. It keeps the rules of the manifest
service: the inputs are a contiguous range of the list in the same order, and
the outputs take the position of the inputs. It adds these checks, in
`checkRunEdit` and `checkL0Prefix`:

1. The inputs do not split a run. The table before the first input and the
   table after the last input must not share a nonzero run id with that input.
2. The outputs form one new run. All outputs have the same nonzero run id,
   and the list does not contain this run id.
3. Each output has a min key that is not above its max key.
4. The key ranges of the outputs are in ascending order and do not overlap.
5. After the edit, the flushed tables are still a prefix of the list.

A failed check returns `ErrStaleEdit`. The same error covers a concurrent edit
and a malformed compaction.

Two more rules apply:

- **Empty outputs.** The manager accepts empty outputs. This occurs when all
  keys of the inputs are tombstones and the task drops tombstones. The task in
  DataCoord rejects an empty result when it does not drop tombstones, because
  then the inputs hold live entries.
- **Applied retry.** When no input is in the list and every output is in the
  list, the manager returns the current version and writes nothing. For
  non-empty outputs, this proves that the edit took effect, because the
  outputs have new IDs that no other edit can add. For empty outputs, the
  check reduces to "no input is in the list". Another compaction that replaced
  the same inputs also satisfies it.
- **Duplicate outputs.** An output ID that is already in the list, or that the
  outputs repeat, returns `ErrDuplicateSST`. The manager does this check before
  the run checks. It does not delete its cache entry for this error.

A flush and a compaction still commute. A flush adds tables at the front. A
compaction replaces a range that starts and ends at a run boundary. It does not
split a run, and the flushed tables stay a prefix.

## Trigger Rules

The planner splits the list into groups: one group per flushed table and one
group per compacted run (`groupSSTs` in
`internal/datacoord/pkindex/compaction/summary.go`). The size of a group is the
sum of the `size` of its tables. The rules are in `policy.go`.

| Rule | Condition | Inputs | Drops tombstones | Score |
|---|---|---|---|---|
| Flushed tables (`l0`) | The list has at least `l0Trigger` flushed tables | The oldest flushed tables, at least two, at most `maxInputTables`, and at most `maxInputBytes` once two are in | Only when no compacted run follows the flushed tables, so the inputs reach the end of the list | flushed tables / `l0Trigger` |
| Size-tiered merge (`merge`) | At least `minMergeRuns` consecutive compacted runs, with the largest at most `sizeRatio` times the smallest and the sum at most `maxInputBytes` | All tables of the best window. The best window has the most compacted runs, then the fewest bytes | Only when the window ends at the last compacted run | compacted runs in the window / `minMergeRuns` |
| Space amplification (`spaceamp`) | At least two compacted runs, an oldest run larger than 0 bytes, and bytes outside the oldest run at least `spaceAmpRatio` times the oldest run | Every table of the list | Always | (total - oldest run) / (oldest run × `spaceAmpRatio`) |

Notes:

- **Tombstones.** A tombstone hides older values of its key. It can drop only
  when no older table can hold the key. Thus a merge drops tombstones only
  when its inputs reach the end of the list.
- **Choice per vchannel.** `evaluate` takes the rule with the highest score.
  On equal scores the flushed-table rule wins, then the merge rule, then the
  space rule.
- **Caps.** `maxInputBytes` applies to the flushed-table rule and to the merge
  rule. `maxInputTables` applies to the flushed-table rule only. The space rule
  has no cap, because its purpose is to rewrite every table.
- **Why the space rule.** Upserts make the newer runs hold overwrites of keys
  in the older runs. The merge rule alone never merges a small new run into a
  large old run. Without the space rule, the space and read cost have no
  bound.

The inspector reads the configuration again on each inspection.
`Config.normalize` in `config.go` replaces a value that would make a rule
meaningless. `logCorrections` logs the corrections each time the set of
corrections changes:

| Field | Bad value | Value used |
|---|---|---|
| `l0Trigger`, `minMergeRuns`, `maxInputTables` | Below 2 | 2 |
| `sizeRatio` | Below 1 | 1 |
| `spaceAmpRatio` | 0 or below | 1 |
| `maxInputBytes` | 0 or below | No cap |
| `targetFileSize` | 0 or below | 32 MiB |
| `maxConcurrent` | Below 1 | 1 |
| `dataCoord.slot.pkindexCompactionUsage` | Below 1 | 1 |

## Planning and Orchestration

The coordinator side is in `internal/datacoord/pkindex/compaction`. DataCoord
builds it in `initPKIndex` in `internal/datacoord/pkindex_service.go`. The
switch `dataCoord.enableCompaction` of segment compaction does not control it.

```
manifest.Manager ──ManifestChanged──▶ Inspector ◀──ManifestChanged── GC round
                                         │ score, plan, allocate IDs
                                         ▼
                                     task table (memory only)
                                         │
                                         ▼
                              generic task scheduler ──CreateTask──▶ data node
                                         │ QueryTask ◀───────────────┘
                                         ▼
                              CommitCompaction ──▶ manifest.Manager
task table ──InFlightOutputs──▶ GC
```

### Inspector

`Inspector` keeps a summary of each `(collectionID, indexID, vchannel)` target
(`manifest.Target`) that it knows. It learns of manifests through the
`manifest.Observer` interface:

- The manifest manager calls `ManifestChanged` after each commit and
  `ManifestDropped` when `DropIndex` removes a target's pointer (the inspector
  drops its summary, dirty flag, and cooldown for that target).
- The GC calls `ManifestChanged` with each current manifest that a round
  reads. The GC does not report a target whose layout check fails.
- With `dataCoord.enableGarbageCollection=false` or an invalid GC configuration,
  DataCoord disables the GC. The inspector then learns only from commits.

The inspector keeps the highest version per vchannel and marks the vchannel
as changed. Every 10 seconds (`inspectInterval`), it does these steps:

1. It skips a changed vchannel that has a task or is in its failure cooldown.
2. It scores the other changed vchannels. A vchannel with no rule that applies
   loses its mark.
3. It sorts the candidates by score, then by the time of the first change that
   is not planned yet.
4. It launches candidates until `maxConcurrent` tasks are in flight.

To launch a task, the inspector reads the full manifest with
`Manager.Current`, passing the highest version it has observed. If the cached
manifest is older, the manager reloads the pointer and body under its existing
vchannel lock. This lets a GC notification advance planning even when another
coordinator committed the newer version and no further flush occurs. A read
error starts the failure cooldown. Each lookup has a 10-second deadline.
`Current` returns a retriable error immediately if another operation holds the
vchannel lock, so that candidate cannot block all planning behind its lock
wait. Remote reads use the lookup context; a failed candidate keeps its dirty
mark and enters the existing cooldown while inspection moves on. When
`Current` returns no manifest, the
inspector forgets the vchannel. Otherwise
the inspector plans on this manifest and allocates two IDs: the task ID and
the run ID. When allocation fails, the vchannel keeps its mark, and the next
inspection tries again. ID allocation uses the Inspector context, so Close
cancels an outstanding allocation. The candidate loop stops on cancellation
and checks it again after allocation before registering a task. Task output
ID allocation similarly uses the task context. A vchannel has at most one task at a time.

### Task

`Task` in `task.go` implements `task.Task` of the generic task scheduler of
DataCoord. Its type is `taskcommon.PKIndexCompaction`. It estimates CPU and
memory for placement; `dataCoord.slot.pkindexCompactionUsage` remains for legacy
workers. The scheduler passes its selected resource unchanged through
`CreateTaskOnWorker` and the CreateTask properties to the executor. It calls the node through three
wrappers in `internal/datacoord/session/cluster.go`:
`CreatePKIndexCompaction`, `QueryPKIndexCompaction` and
`DropPKIndexCompaction`. The contract of these wrappers:

- A non-nil error is a transport failure or a node that cannot be reached
  (`merr.ErrNodeNotFound`).
- Query state `taskcommon.None` with a nil error means that the node does not
  know the task.
- A failed task carries its class in `CompactionResult.retriable` and its text
  in the reason.

### Task resource estimate

`Task.GetTaskResource` reads only the input SST references. Let N be the input
count, S the sum of input sizes, E the sum of input entry counts, and T the
configured target file size. The writers supply positive SST file sizes.

```
B = min(T, S)
D = max(input.num_entries / input.size)
K = min(E, ceil(B * D))
memory = max(minTaskMemory,
             2 * (N * 256 KiB + B + max(B, 16 MiB) + K * 8 bytes))
CPU = defaultCPU
```

The per-reader allowance covers blocks, indexes and reader objects. B reserves
writer index and encoding buffers; max(B, 16 MiB) reserves an upload buffer,
including the local ChunkManager path that reads the whole file. Pebble retains
4-byte filter hashes and creates a roughly 1.25-byte/key filter on close;
8 bytes/key also allows for the filter in the concurrently uploaded table.
The factor of two allows temporary buffers, growth and delayed garbage collection.
The estimate saturates at MaxInt64 and uses the existing task resource floor.
No new resource configuration is introduced.

These are initial scheduling allowances, not measured peak-RSS bounds. Output
compression, local key-density skew and oversized entries can exceed the
estimate; using the densest input reduces dilution by less dense tables but does
not bound output density. Streaming remote uploads can use less memory than the
uniform upload allowance. For 64 inputs of 128 MiB at 16 bytes/entry and a
128 MiB target, the estimate is 672 MiB.

The executor records the supplied resource on the task. QuerySlot includes all
accepted InProgress tasks, including those waiting for Parallelism, and excludes
terminal tasks. Drop retains the booking until canceled execution and its deferred
cleanup exit. Existing disk admission and the executor's parallelism limit remain;
there is no second CPU/memory estimator or cross-executor memory budget on the worker.

### Task table in memory only

The task table (`table.go`) holds each task from its creation until it
finishes or fails. It is not persisted. A coordinator restart forgets all tasks
in flight. This is safe for these reasons:

- A forgotten task is never committed, so the manifest does not change.
- Its outputs are in no manifest and not in the in-flight set. The GC collects
  them as orphans after `dataCoord.pkindex.gc.grace`.
- On the data node, the executor deletes a finished or failed task that no
  coordinator queries for `dataNode.pkindex.compaction.terminalTaskTTL`. See
  "Terminal TTL" below.

The cost is the work of the tasks that were in flight, at most
`maxConcurrent` merges.

### Output IDs and the GC

Each dispatch reserves a fresh output ID range of
`ceil(inputBytes / targetFileSize) × 2 + 4` IDs (`outputIDCount` in
`plan.go`). Positive targets below 1 MiB are raised to 1 MiB with a correction
log; non-positive targets retain the 32 MiB default. If the reservation still
exceeds the allocator's `MaxUint32` batch limit, the task fails before allocation.
Its Inspector slot is released through the normal terminal callback, and after
the cooldown a new plan reads the current configuration. Transient allocation
failures remain retryable. The count calculation saturates above the limit
without overflowing. The task ID and the run ID stay the same across dispatches. A
retry never reuses an ID range, because the node of an earlier attempt can
still write objects under the old IDs.

`Inspector.InFlightOutputs` is the `gc.InFlightOutputs` source of the GC. It
returns a snapshot of the current half-open ID range of the task of the
`(collectionID, indexID, vchannel)` target, or an empty range. GC tests each scanned SST ID against this range;
it does not expand unused reserved IDs into a slice or live-map entries.
The GC reads this range before the pointer, so a commit between the two reads
cannot lose its outputs. A task records its range only after the dispatch succeeds. Thus a
node can upload for a short time before the range is in the set. The `grace`
of the GC covers this time. The range of an earlier attempt is not protected.
The GC collects it as orphans.

### Commit

`Task.QueryTaskOnWorker` commits a finished result. It runs on the check pool
of the scheduler, so each step has a bound:

1. It checks that the result belongs to the current attempt. Each output must
   have the run ID of the task and an ID inside the current range. A result of
   an earlier attempt puts the task back to dispatch.
2. It rejects an empty result when the task does not drop tombstones.
3. It calls `CommitCompaction` with a deadline of 10 s. Compaction uses
   `TryLock` on the manager's existing vchannel lock. A busy lock returns
   `ErrUnavailable` immediately, so a slow flush or GC cannot make this call
   wait for the lock beyond its deadline and delay the next scheduler polling
   round. Flush and GC keep their existing lock acquisition.
4. On success, or an applied retry, the task finishes.
5. It checks `pkindex.ErrCorrupted` first and fails the task. A missing
   manifest body can also carry `ErrUnavailable`; corruption takes precedence.
   Otherwise, on `pkindex.ErrUnavailable`, a deadline or a cancel, it waits
   with an exponential backoff from 1 s to 60 s, then commits again. The task stays in
   the table, so the GC keeps its outputs. Each scheduler round still queries
   the node first. If the node is lost during the backoff, the task goes back
   to dispatch, and the outputs of the first attempt become orphans.
6. On `ErrStaleEdit` or `ErrNoManifest`, the task fails with a warning. Other
   errors, for example `ErrDuplicateSST`, fail the task with an error log.

A query transport error, or a terminal state without a result payload, makes
the task query the node again at the next scheduler round. This has no limit.

When `applyCompaction` returns `ErrStaleEdit`, the manager deletes the cache
entry of the vchannel. The next load reads the pointer and the body from the
stores.

A finished or failed task leaves the table, and the inspector marks its
vchannel as changed. The inspector does not plan a failed vchannel again for
600 seconds (`failureCooldown`).

With empty outputs, an applied retry cannot be distinguished from a competing
compaction that already replaced all inputs. This no-op success leaves the
winning manifest intact, but `Finished` and the finished/input-byte metrics do
not prove this task published an edit. The inspector reevaluates the vchannel.
Exact attribution would require persisted edit identity or commit history;
checking the base version alone cannot identify which writer advanced it.

The inputs of a committed compaction stay in object storage for some time.
The GC deletes them only after no retained manifest version lists them and
they are older than `grace`.

## Execution on the Data Node

The data node side is in `internal/datanode/pkindex/compaction`. The shell
`internal/datanode/pkindex.go` builds the `Executor` and serves the three
task RPCs.

### Messages

```protobuf
message CompactionRequest {
  int64 task_id = 1;
  int64 collection_id = 2;
  string vchannel = 3;
  string sst_base_path = 4;    // Manifest.sst_base_path
  repeated SSTRef inputs = 5;  // newest first, a contiguous slice of the list
  int64 sorted_run_id = 6;            // the run id of every output
  int64 output_id_begin = 7;   // outputs take IDs from [begin, end)
  int64 output_id_end = 8;
  int64 target_file_size = 9;
  bool drop_tombstones = 10;
  index.StorageConfig storage_config = 11; // owning cluster storage
  int64 index_id = 12;
  repeated int64 dropped_partition_ids = 13; // sorted, deduplicated active DropPartition IDs
  int64 expire_before_us = 14;               // safe UTC microsecond watermark; 0 disables TTL purge
}

message CompactionResult {
  common.Status status = 1;
  repeated SSTRef outputs = 2;  // ascending key order, all with sorted_run_id
  int64 entries_processed = 3;
  bool retriable = 4;           // set with a failed task
}
```

### One run of a task

1. **Download.** The task downloads each input to `in/<id>.sst` and opens it
   with `sst.ExpectSize(ref.size)`. A size that differs, or a bad footer or
   block, is `pkindex.ErrCorrupted`. A missing object is also
   `ErrCorrupted`.
2. **Merge and purge operators.** `Merge` in `merge.go` runs a k-way merge on a
   min-heap ordered by key, then by input position. For one key, the entry of
   the newest input wins (last writer wins). The winning entry then passes
   through any active `Operator`s in order:
   - `dropPartitionOperator` (when `dropped_partition_ids` is non-empty): decodes
     each non-tombstone `PKEntry` and rewrites entries whose `PartitionID` is in
     `dropped_partition_ids` to a `0x00` tombstone.
   - `ttlPurgeOperator` (when `expire_before_us > 0`): decodes each
     non-tombstone `PKEntry` and rewrites entries with `IsExpired(expire_before_us)`
     (17-byte `0x03` entries whose `ExpireAtUs <= expire_before_us`) to a `0x00`
     tombstone. Non-TTL 9-byte `0x01` entries (including `ttl_field IS NULL`)
     pass through untouched.
   On non-bottommost compaction (`drop_tombstones = false`), `emit` preserves
   the `0x00` tombstone so older live versions in deeper SSTs cannot be
   resurrected. On bottommost compaction (`drop_tombstones = true`), `emit`
   physically drops both original and operator-emitted tombstones.
   In DataCoord `Inspector.launch`, `expire_before_us` is computed strictly
   after `makePlan` succeeds as `min(checkpoint_time_tick physical us, TSO physical us) - 7d`
   (clamped to `0` when the timestamp is zero/non-positive or `<= 7d`, disabling
   TTL purge safely) via `TimestampAllocator` (never falling back to local wall
   clock on TSO errors). The hardcoded 7-day grace window keeps expired entries
   present in the primary key index across non-iterator `BeginTs`/`ReadTimestamp`
   read windows, `Bounded` staleness, cross-cluster clock skew, and CDC
   replication lag (including `SwitchOver`, assuming CDC lag stays below 7 days).
   `dropped_partition_ids` is populated on all plans; `RetiredPartitions` is set
   only on full-manifest plans covering `[0, len(groups)-1]`.
   The merge holds one iterator per input and one copied key in memory.
3. **Split.** `splitOutput` in `output.go` writes the entries to `out/`. It
   takes the IDs from the reserved range in order. It closes a table when the
   estimated on-disk size of the writer reaches `target_file_size`. The
   estimate counts the pending data block before compression and does not
   count the filter block. When the range has no more IDs, the task fails.
4. **Upload.** Each table goes to `pkindex.SSTKey(sst_base_path, id)` when it
   closes. The upload queue holds one table. Thus up to two closed tables, one
   in the queue and one in upload, and the open table can be on the local disk
   at the same time. The first upload failure stops the merge at the next
   table close.
5. **Finish.** The task reports `Finished` only after the last upload. The
   outputs are in ascending key order.

### Executor rules

- **Task storage initialization.** Every request carries its owning cluster's
  `StorageConfig`. After acquiring an execution slot, the worker creates one
  Store for that task, used by both downloads and uploads. It does not fall
  back to node-local storage configuration or cache clients across tasks.
  A missing config fails the task. Empty addresses are resolved by the provider
  factory, including provider defaults and Azure connection strings.
  Initialization has a one-minute cancellation timer. On success the timer is
  stopped, and the client context remains alive until task execution ends,
  because credential providers can retain it for token refresh. Drop and node
  shutdown cancel initialization as well as transfers. A failed task's next
  attempt creates a fresh client.
- **Merge failure.** A merge or output-finalization failure cancels the uploader
  before waiting for it to exit. The uploader skips queued tables after
  cancellation. The task preserves the original error and its retry category;
  the task context itself is not canceled to stop the uploader. Objects already
  uploaded remain orphans for GC.
- **Disk admission.** After removing the previous attempt of the same task ID,
  `Create` atomically checks capacity and reserves `2 × inputBytes`. The first
  reservation starts a pool with the current free disk minus one `diskMargin`.
  Queued, running and terminal tasks retain their reservation until Drop or
  the reaper successfully removes their directory. When the pool empties, the
  next admission samples a new budget. Keeping the budget fixed while the pool
  is in use avoids subtracting a task's full reservation from free disk that
  already excludes its written files. Each admission also checks that current
  free disk is at least `2 × inputBytes + diskMargin`. Insufficient capacity
  returns retriable `ServiceUnavailable`; a disk query or cleanup failure is
  `pkindex.ErrIO` (`IoFailed`). This pool coordinates this executor's estimates,
  not other disk users. Concurrent external writes and underestimated SST sizes
  can still exhaust disk; freed external space does not grow an existing pool.
- **Parallelism.** At most `dataNode.pkindex.compaction.parallelism` tasks
  run at once. A value below 1 becomes 1. A waiting task is `InProgress` and
  holds a slot.
- **Resources and slots.** `Executor.Resource` sums the supplied CPU/memory
  prices of queued and running tasks for QuerySlot. `Executor.Slots` sums the
  per-task `task_slot` forwarded in `CreateTask` properties across `InProgress`
  tasks (falling back to local `dataCoord.slot.pkindexCompactionUsage` if a
  request omits a positive slot). A finished or failed task holds no slot.
  `QuerySlot` subtracts this from the free slots of the node. The data node and
  DataCoord both raise a slot value below 1 to 1.
- **Task identity.** Create, Query, Drop, reaping and shutdown use the pair
  `(clusterID, taskID)` from the worker protocol properties. Two clusters may
  use identical task and SST IDs without sharing task state or scratch files.
  A transport retry for an existing pair carrying the same
  `[output_id_begin, output_id_end)` range is idempotent: it refreshes the
  task's last query time and leaves the accepted attempt untouched. A request
  with a different output ID range replaces the earlier attempt. The lock for
  that pair serializes Create and Drop
  through cancellation, waiting for execution to exit, directory cleanup and
  replacement registration. Different cluster/task pairs proceed independently. The
  task-map lock is never held while waiting for execution. Cleanup failure
  keeps the old task and its disk reservation tracked for retry and prevents
  replacement by a new attempt.
- **Cancel.** A task that fails because a cancel stopped its context reports a
  retriable failure. A cancel is never the fault of the request. The download
  loop checks cancellation before each input, and file copying checks between
  reads and before sync/publication. These checks stop subsequent work; they
  do not interrupt a file-system read, write or fsync already in progress.
- **Transfer timeout.** Each SST download and upload has its own one-hour
  deadline. This bounds stalled object-store requests without timing out a
  whole merge or counting time waiting for a worker. Expiry is reported as a
  retriable failure, releasing the execution slot; Drop or terminal reaping
  removes the directory and releases its disk reservation. Store initialization
  uses its separate one-minute budget and the same error classification.
  Local file-system calls already in progress still have to return before the
  deadline can be observed.
- **Unknown task.** The node reports `taskcommon.None` for a task that it does
  not know. The coordinator then dispatches the task again.
- **Terminal TTL.** Each query refreshes the last query time of the task. The
  scheduler normally calls `DropTask` right after it reads a terminal state,
  so the TTL is only a fallback, for example after a coordinator restart. A
  finished or failed task that no one queries for `terminalTaskTTL` loses its
  task entry and its local directory. The reaper runs every TTL/4, so the
  deletion occurs between TTL and 1.25 × TTL. A running task does not expire.
  Before deletion the reaper takes the per-task lock and rechecks candidate
  identity and last query time, so it cannot delete a replacement or a task
  refreshed since the scan. Cleanup failures retain the candidate for retry.

### Local directory

```
<localStorage.path>/pk_index/_compaction/
  <hex(clusterID)>-<taskID>-<outputIdBegin>/
    in/    inputs, deleted when the run ends
    out/   outputs, each deleted after its upload
```

- The hex-encoded cluster ID separates tenants without introducing path
  separators; the output ID begin separates attempts of the same task.
- The executor clears this scratch root before its first task. The coordinator dispatches
  the lost tasks again.
- The root is inside the reserved `pk_index` namespace, which ordinary local
  import validation rejects as a source. `_compaction` is separate from numeric
  collection directories and the per-vchannel paths scanned by PK-index GC.
  It is also outside `cache/`, which QueryNode clears on non-POSIX startup; a
  QueryNode restart sharing the local root cannot delete running compaction
  files. Executor cleanup touches only `_compaction`. The former top-level
  `pkindex_compaction` directory is left untouched: it was not reserved against
  import staging.
  Operators of earlier development builds may inspect and remove obsolete
  scratch there manually; no automatic migration or deletion runs there.
- The name has no node ID, because the node ID changes at each start. Thus
  two data nodes must not share one `localStorage.path`.
- `Drop` cancels the task and deletes its directory. Uploaded outputs stay in
  object storage for the GC.

## Failure Handling

| Failure | Detection | Result |
|---|---|---|
| Data node lost | Query returns `merr.ErrNodeNotFound` | Drop on the node (best effort), back to dispatch with a new ID range |
| Task unknown to the node (node restart, or TTL expired) | Query state `None` | Back to dispatch with a new ID range |
| Transient remote store failure during download or upload | `ErrUnavailable`, `retriable` is true | Back to dispatch with a new ID range |
| Permanent remote store failure (permissions, credentials, missing bucket, oversized object) | Existing storage error code; `retriable` is false | Task fails, vchannel cooldown; an operator must correct the cause |
| Local disk failure | `ErrIO`, `retriable` is true | Back to dispatch with a new ID range |
| Not enough free disk | `Create` returns `ServiceUnavailable` | The task stays in Init. The scheduler tries again later |
| Corrupt or missing input | `ErrCorrupted`, `retriable` is false | Task fails, vchannel cooldown. The manifest refers to a bad object, so an operator must check it |
| Output IDs exhausted | Error with no category | Task fails, vchannel cooldown |
| Commit unavailable or timed out | `ErrUnavailable`, deadline | Commit again after a backoff of 1 s to 60 s. Outputs stay protected |
| Stale edit | `ErrStaleEdit` | Task fails, vchannel cooldown, manager cache entry deleted. Outputs become orphans |
| Duplicate output ID | `ErrDuplicateSST` | Task fails, vchannel cooldown. The manager cache entry stays. Outputs become orphans |
| Query transport error, or terminal state without payload | Query returns an error that is not `ErrNodeNotFound` | Query again at the next round, with no limit |
| Node lost during the commit backoff | Query returns `merr.ErrNodeNotFound` | New attempt with a new ID range. The outputs of the first attempt become orphans |
| Coordinator restart | Task table is empty | Tasks in flight are forgotten and never committed. Outputs become orphans. The node deletes the tasks after `terminalTaskTTL` |
| Zombie node (the coordinator moved the task, the old node still runs) | The coordinator queries only the current node. `stale` rejects a result outside the current range | The old attempt is never committed. The GC collects its outputs |
| Missing `StorageConfig` or storage initialization failure | `Query` reports `Failed`; missing config has `retriable` false, provider init errors follow remote-store classification | Missing config or permanent init error fails the task with vchannel cooldown; transient/timeout init error returns to dispatch with a new ID range |
| Flush during the task | Not a failure | The commit succeeds, because a flush and a compaction commute |

A failed task never deletes its outputs. The GC is the only delete path.

## Known Limits and Follow-ups

- **Upgrade order.** Upgrade all DataNodes eligible for task scheduling before
  DataCoord. Deployment orchestration must enforce this order. The scheduler does not
  filter workers by support for the new PK-index compaction task type. If the
  prerequisite is violated, an old worker can repeatedly reject dispatch with
  `ServiceUnimplemented` until it is upgraded; dispatch backoff defaults to a
  maximum of 60 seconds.
- **Streaming node refresh.** No code makes the streaming node poll for a
  compacted manifest and install it. This is follow-up work.
- **Purge operators.** `dropPartitionOperator` and `ttlPurgeOperator` purge
  dropped-partition and TTL-expired entries during compaction (emitting `0x00`
  tombstones on non-bottommost runs and physically dropping them on bottommost
  runs). Reroute operators remain follow-up work.
- **Manual trigger.** No RPC starts a compaction.
- **Tombstone-ratio trigger.** `SSTRef` has no tombstone count, so no rule
  uses one.
- **Reads on demand from object storage.** The data node and the streaming
  node download whole tables. The GC has no input for tables that a streaming
  node reads on demand.
- **Retry cap.** When the task of a vchannel fails again and again, the
  inspector plans the vchannel again after each cooldown. A task that goes back to dispatch has no attempt limit.
- **Capacity provisioning.** Every eligible data node must have enough memory
  and local disk for the plans selected by the policy, including a full
  space-amplification merge. The scheduler does not select a smaller plan or
  exclude a node based on its free disk. Disk reservations include waiting
  tasks, but admission can keep rejecting a plan until operators add capacity.
  Rejections are logged; scheduler pending-task counts and queueing latency
  expose tasks that cannot start. Terminal compaction failure counters do not
  count admission rejections.
- **Local publish space.** Disk admission reserves `2 × inputBytes`; this is
  an estimate, not a hard upper bound. With local storage, publishing an SST
  copies it to the destination on the same volume before deleting its scratch
  file. Provision space for this additional copy, output-size variation,
  concurrent work and retained/orphan objects. For disjoint inputs producing
  one similarly sized output, additional task usage can approach `3 × inputBytes`.
  With split outputs, each successful upload removes its scratch file, so the
  whole output does not remain duplicated. The default 1 GiB margin may cover
  this extra usage but does not guarantee admission safety. ENOSPC is logged
  as a retryable local I/O failure; unchanged capacity can lead to repeated
  failed attempts. This PR does not add local-specific admission accounting
  or a rename/hard-link upload path.
- **Open input files.** A merge keeps one reader per input SST until it exits.
  Provision the process/container file-descriptor limit for all concurrently
  executing compactions plus the other DataNode work, as well as memory for
  their readers. Space-amplification merges have no input cap; the ordinary
  merge rule caps bytes, not table count. File-open failures are logged and
  retried, so an unchanged FD limit can cause repeated failures. Sequential
  readers within a sorted run are follow-up work.
- **Policy updates on quiet vchannels.** Threshold updates are read on the
  next evaluation; they do not mark all vchannels dirty. A quiet vchannel
  needs a newer manifest notification (for example, the next flush). A GC
  notification with the same version is deduplicated, and the next inspector
  tick alone does not apply the new threshold. Until then, existing tables
  remain correct, but the new read/space-amplification target is not enforced.
- **Inspector seed at start.** The inspector starts empty. It learns of a
  vchannel from the next commit or the next GC round. The first GC round
  starts after `dataCoord.pkindex.gc.interval` (1 hour by default). If GC is
  disabled, no round will seed quiet vchannels after a restart; only a new
  manifest commit discovers each such vchannel again. This is an accepted
  operating limit when disabling GC. It does not affect query correctness,
  but compaction targets for those vchannels are not enforced. There is no
  independent startup scan.
- **Collection and dropped-index cleanup.** Dropped-index GC (`internal/datacoord/pkindex/gc/index_gc.go`) removes manifest pointers and objects of dropped collections/indexes after their tolerance window and notifies `ManifestDropped` so the inspector drops the target's summary, dirty flag, and cooldown.
- **Larger ID range after exhaustion.** A task that runs out of output IDs
  fails. The next plan uses the same range formula.

## Parameters

| Parameter | Default | Meaning |
|---|---|---|
| `dataCoord.pkindex.compaction.l0Trigger` | 4 | Flushed tables that trigger their merge |
| `dataCoord.pkindex.compaction.minMergeRuns` | 4 | Minimum consecutive runs in a merge |
| `dataCoord.pkindex.compaction.sizeRatio` | 4 | Largest run divided by smallest run, at most |
| `dataCoord.pkindex.compaction.spaceAmpRatio` | 1 | Bytes outside the oldest run, divided by the oldest run, that trigger a full merge |
| `dataCoord.pkindex.compaction.maxInputBytes` | 8 GiB | Input cap of the flushed-table and merge rules |
| `dataCoord.pkindex.compaction.maxInputTables` | 64 | Flushed tables in one compaction, at most |
| `dataCoord.pkindex.compaction.maxConcurrent` | 16 | Tasks in flight across all vchannels |
| `dataCoord.pkindex.compaction.targetFileSize` | 32 MiB | Size at which an output table closes; positive values below 1 MiB are clamped to 1 MiB |
| `dataCoord.slot.pkindexCompactionUsage` | 4 | Slots of one task |
| `dataNode.pkindex.compaction.terminalTaskTTL` | 600 s | Time a finished or failed task waits for a query before the node deletes it. A value of 0 or below gives 1 minute |
| `dataNode.pkindex.compaction.parallelism` | 4 | Tasks that run at once on one node |
| `dataNode.pkindex.compaction.diskMargin` | 1 GiB | Free disk a task needs on top of twice its input bytes |

`slot.pkindexCompactionUsage`, `terminalTaskTTL`, `parallelism`, and
`diskMargin` are read at startup and require component restart. A negative
`diskMargin` is logged and treated as zero; it must not wrap into an unsigned
value and reject every task.

### Outputs selected by GC

`manifest.ErrSSTReclaimed` means that the commit added no output reference.
The task drops the worker attempt and returns to Init. Its next dispatch
allocates a fresh output ID range and repeats the work. It does not retry
CommitCompaction with the rejected IDs. A retry of an already applied
compaction still succeeds, even if GC has since raised the reclaimed SST ID.
