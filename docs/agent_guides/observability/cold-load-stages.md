# Cold Load latency attribution

## QueryView load stages

Use `milvus_qv_stage_duration_seconds{component="queryNode"}` to follow a
segment from metadata fetch to completion. For end-to-end physical load latency,
use `physical_load/total`. Each attempt starts after metadata fetch and ends
after cleanup and any reservation release, including failed preparation and
queued cancellation. Admission retries share the same timer. QV catchup runs
separately. Check **Physical load outcomes / second** alongside successful P99.
Early failures can lower P99 by removing slow attempts from the success sample.

When **Physical loads queued** rises, compare **Physical loads running** and
**Retryable admission refusals / second** for the same QueryNode. Repeated
refusals count once per attempt. If refusals stay low, check `pool_blocked`
for time spent waiting for a worker slot.

In **In-flight load bytes**, compare the estimated added bytes (`used`) with
the applied byte cap (`limit`) for the same QueryNode. With no cap, `used`
is still sampled and `limit` stays zero. In `observe` mode, compare `target` with
the fixed limit and check **Dynamic inflight events since startup** for
`would_block`, the number of additional refusals predicted by the controller.

Use the following stages to locate delays.

1. `load_info/fetch` covers the metadata request.
2. `physical_load_prepare/total` covers manifest resolution and plan preparation
   through submission or failure on the NodeScheduler worker.
3. `physical_load_scheduler/total` starts at submission and ends after cleanup
   and reservation release. Its `queued` stage includes admission attempts and
   retry delays. Its `worker` stage includes cleanup. Tasks canceled before
   worker entry still record cleanup.

Within the worker, `physical_load/execute_segment` measures sealed loading and
field validation. Only a new non-L0 base records a separate `physical_load/delta`
timer. Within sealed loading, `csegment_load` measures the native call,
`sync_json_stats` updates JSON stats, and `sealed_post_load` updates index
metadata and patches entry counts. For a new non-L0 base,
`physical_load/pk` overlaps sealed execution only when reading eager or
source-table PK stats. Lazy and virtual PK setup runs inline. L0 records PK
work before `execute_read`. A read on an existing base reuses PK state and
emits no PK sample.
A successful `sync_json_stats` means the function returned normally. It includes
disabled stats, fallback to LoadInfo after a manifest error, and skipped fields
with incompatible formats. Check the QueryNode warnings for these cases.
For a private read, `physical_load/execute_read` includes native execution and
validation. Only a new L0 base also loads historical deletes in that stage.
Reopening an existing base reuses its delete state.
The `segment_load` operation measures Pacer calls
across load paths. Both `segment_load/reserve` and
`physical_load_scheduler/admission` report retryable capacity refusals as
`not_ready`. A canceled or expired context takes precedence.

Do not add overlapping stages. Each admission attempt produces a sample, so one
task can contribute several. Historical `segment_load_attempt` samples include
preparation and cannot be compared directly with scheduler totals.

## Native Load phases and parallel tasks

`internal_core_segment_load_duration_seconds{stage,result}` records one sample
for each of 14 phases and `total` per invocation of
`ChunkedSegmentSealedImpl::Load` or `ExecuteLoadPlan`. These phases partition
native execution wall time,
share its final success/error outcome, and include time up to an exceptional
exit. Phases not reached are zero. Empty diff phases still include their checks.
Native cancellation is included in `error`, matching the native stage family.

For prepared plans, `prepare` measures execution-time validation of the captured
state; a stale plan is recorded as an error. Earlier `PrepareLoadPlan` metadata
I/O, resource estimation and Go admission are outside this native execution
timer.

| Active phase | Boundary |
|---|---|
| `lock_wait` | Existing reopen mutex acquisition. |
| `prepare` | Legacy Load: published snapshot, mutable load-info copy, GetLoadDiff. Prepared execution: validate the captured state. |
| `clone_state` | Clone runtime/published state, construct staged committer. |
| `indexes` | Load and replace index batches, including all worker waits. |
| `reload_columns` | Reload existing columns. |
| `column_groups` | Manifest column groups, reader creation, eager/lazy group batches. |
| `text_lob` | Initialize text LOB paths. |
| `field_data` | Load and replace legacy binlog batches. |
| `text_indexes` | Load text-index batches. |
| `json_stats` | Load and replace JSON stats/indexes. |
| `default_fields` | Fill default-value fields. |
| `create_text_indexes` | Create missing text indexes. |
| `finalize` | Drop/retire obsolete resources and finalize staged state. |
| `publish` | Compact runtime info, build delta, publish, return cleanup. |

The existing `internal_core_query_stage_duration_seconds` family adds:

- `load_indexes_batch`, `load_column_groups_batch`: whole batch wall time.
- `load_indexes_wait`, `load_column_groups_wait`: the contained WaitAllFutures.
- `load_index_queue/run`, `load_column_group_queue/run`: MIDDLE pool submission
  to worker entry, then the complete worker body, including staged commit.

Queue/run observations are emitted together at worker completion and share that
worker's success/error outcome, including cancellation at entry. Batch/worker
metrics also cover Reopen. Workers can run concurrently: their sums are work
time, not batch latency. Queue gauges do not measure outstanding queue depth.

## Manifest calls

The Go family uses `component="storage"` and one of five fixed operations:
`manifest_create`, `manifest_preload`, `manifest_postsync`,
`manifest_reopen`, `manifest_other`. Resolver-local repeated lookups reuse the
same result and do not produce another FFI read.

Each GetManifestStats attempt records all five stages once with its final outcome:

```text
total
├── properties: construct FFI properties in Go
├── transaction_begin: complete existing loon_transaction_open FFI call
├── get_manifest: convert native manifest to its C representation
└── extract_stats: copy the C stats into Go maps
```

Failures retain time spent in the completed or failed FFI calls; later stages
that were not reached contribute zero. A failed JSON-stats
lookup can be observed as a manifest error even when the existing caller fallback
allows its outer load to succeed.

`transaction_begin` includes native filesystem initialization, cache lookup,
file reads, deserialization, path resolution and any SDK retries performed by
the call. The existing FFI does not expose those internal boundaries or cache
hit/miss, byte and 503/retry counters. These metrics cannot separate them or
attribute the entire call to S3. All instrumentation stays in Milvus and uses
the unchanged dependency ABI. Storage locking and paths are unchanged; labels do not contain object IDs.

## Queries

Add instance/pod selectors and use a window containing only the target round,
including its completions. Mean Go stage duration in milliseconds:

```promql
1000 * sum by (stage) (
  increase(milvus_qv_stage_duration_seconds_sum{
    component="queryNode",operation="physical_load_scheduler",result="success"}[5m])
) / sum by (stage) (
  increase(milvus_qv_stage_duration_seconds_count{
    component="queryNode",operation="physical_load_scheduler",result="success"}[5m])
)
```

Use the same sum/count expression with
`internal_core_segment_load_duration_seconds` for native phase means.
For manifest attribution, filter operations to
`manifest_(create|preload|postsync)` and group by `operation,stage`.
Check `_count` and result distributions before comparing populations.
Prometheus can scrape between individual phase observations; allow a final
scrape after the workload settles. Historical runs cannot recover missing stages.

## Source and validation

- `internal/querynodev2/qnview/segment_resource_{manager,preparation}.go`
- `internal/querynodev2/segmentload/scheduler/metrics.go`
- `internal/querynodev2/segmentload/{execute,pacer}.go`
- `internal/querynodev2/segments/native_load.go`
- `internal/storagev2/packed/{manifest_read_metrics,stats_resolver,ffi_stats,packed_reader_ffi}.go`
- `internal/core/src/monitor/{SegmentLoadMetrics,QueryMetrics}.{h,cpp}`
- `internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp`

Third-party source, dependency versions and build integration remain unchanged.
Milvus tests cover existing FFI success/error paths, resolver origin and local
reuse, and native phase partitioning. The Go manifest tests can link against the unmodified storage
library; they do not validate native cache hit/miss or SDK retry attribution.
