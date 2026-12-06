# Online index replacement on Milvus 3.0

Related issue: [#40062](https://github.com/milvus-io/milvus/issues/40062).

## Goal

Allow an operator to change the type or build parameters of a named index on
a loaded collection. DataCoord builds the new generation in the background.
QueryCoord uses its existing segment distribution and reopen tasks to switch
each sealed segment when its replacement is ready. Queries can continue using
the previous generation throughout the build.

## API and admission

Extend the existing `AlterIndex(AlterIndexRequest) -> common.Status` RPC with a
boolean `rebuild` flag. The database, collection and index name identify the
current generation. The caller needs the existing `CreateIndex` privilege.

| Request | Parameters | Result |
| --- | --- | --- |
| `rebuild=false` (default) | Set configurable properties in `extra_params`, or remove them with `delete_keys`. | Keep the existing property-alteration rules, load-state checks and physical index ID. |
| `rebuild=true` | Supply the complete target build definition in `extra_params`. Leave `delete_keys` empty. | Allocate a new index ID and build the replacement asynchronously. |

Use the same parameter encoding, validation and algorithm defaults as
`CreateIndex`. Supply `index_type`, the existing `metric_type` for a vector
index, and the target algorithm's `params` (a dictionary in PyMilvus, encoded
as JSON on the wire). Omitted optional build parameters take the target
algorithm's defaults. A rebuild request with only a load property, such as
`mmap.enabled`, is invalid.

The proposed PyMilvus keyword argument changes `M` from 16 to 32 on an
existing HNSW index with cosine distance.

```python
from pymilvus import MilvusClient

client = MilvusClient(uri="http://localhost:19530")
client.alter_index_properties(
    collection_name="items",
    index_name="vec_idx",
    rebuild=True,
    properties={
        "index_type": "HNSW",
        "metric_type": "COSINE",
        "params": {"M": 32, "efConstruction": 200},
    },
)
info = client.describe_index(collection_name="items", index_name="vec_idx")
print(info["state"], info["indexed_rows"], info["total_rows"])
```

Success acknowledges the atomic metadata change. The caller can immediately
describe the new generation by name. `Finished` uses the existing
`DescribeIndex` build criterion. Query serving may still use an older index
on some segments. If a build fails, the new generation remains visible as
`Failed` and available older artifacts can continue serving. After an RPC
timeout, describe the index to check which definition was accepted before
submitting another change.

The first release covers physical scalar indexes, independently identifiable
physical JSON-path indexes, and ordinary dense-vector indexes on native
collections. The name, field, normalized JSON path and cast type, and vector
metric stay fixed. Reject missing indexes, incompatible field/index types,
out-of-range build parameters and search parameters such as `ef` or `nprobe`
supplied as build parameters. Reject external collections, clusters configured
with a CDC replication topology, and deployments where the participating nodes
lack the required capability. An unloaded collection can be rebuilt and picks
up its applicable definitions on its next load.

## Index generations

Persist `generation_state` and `generation` on each physical index definition.
`Current = 0` and generation zero are the protobuf defaults, so existing
records read as the first generation. `Retired = 1` keeps an older definition
available for serving. `IsDeleted` retains its separate cleanup meaning.

For `vec_idx`, changing HNSW `M` from 16 to 32 produces these records in one
metadata commit:

| After acceptance | IndexID | generation | generation_state | IsDeleted | M |
| --- | --- | --- | --- | --- | --- |
| Old definition | 101 | 0 | Retired | false | 16 |
| New definition | 202 | 1 | Current | false | 32 |

DataCoord rechecks the current generation at DDL commit. A logical index has
one undeleted current definition and each accepted rebuild gets the next
generation and a fresh physical ID. Allocate these identities under the
existing collection DDL guard and carry them in the broadcast so replay
applies the same two records. Retries of a segment build retain its generation.
Public `DescribeIndex`, `ListIndexes` and `GetIndexStatistics`
expose only the current generation. Ordinary `CreateIndex` retains its
same-field and name collision rules against current definitions.

Build scheduling and segment admission must distinguish current requirements
from retired artifacts retained for queries. A newly flushed or compacted
segment needs a build for the current generation. Keeping an older definition
for fallback must not require that segment to build the retired index.

Admission is per (collection, index name). A second alter of that name is
allowed once the current generation is `Finished` or `Failed`, even if some
replicas have yet to reopen. Reject it in other build states. Other index names
can build concurrently. A segment still serving `101` may move directly to a
ready `303`. A late result for `202` must preserve the newer selection.

## Build, publish and serve

```mermaid
flowchart TD
    A["AlterIndex commits 101 Retired and 202 Current"] --> B["Notify TargetObserver of the new index definitions"]
    B --> C["IndexInspector schedules missing builds for 202"]
    C --> D["A finishes and DataCoord persists its SegmentIndex"]
    D --> E["IndexChecker compares the target with Worker distribution"]
    E --> F["GetIndexInfos selects A: 202 and B: 101"]
    F --> G["Executor sends A's reopen through the shard leader"]
    G --> H["Worker opens A with 202 and reports the installed index"]
    H --> I["QueryCoord observes the change on the expected replica"]
```

**Publish the definitions.** After both generations are durable, use
`IndexDefinitionsChanged` to queue the updated definition version for
`TargetObserver`. The shard leader in the StreamingNode (SQN) and the
relevant Worker QueryNodes receive the definition update asynchronously.
The checker needs the current definition and the undeleted retired
definitions eligible for fallback. Preserve that internal visibility when
filtering public lookups to the current generation.
[Alter callback](../../../internal/datacoord/ddl/alter_index.go) ·
[Target observer](../../../internal/querycoordv2/observers/target_observer.go)

**Build and select artifacts.** The inspector schedules missing
`(SegmentID, IndexID)` builds for the current generation. Each completed
`SegmentIndex` supplies the physical index ID, build ID, index version and
file keys. Use this metadata for publication. Index replacement does not
require writing index entries into segment manifests. For each segment and
logical index, `GetIndexInfos` selects the current generation's usable
artifact, or the newest usable undeleted retired generation while the current
one is unavailable. Preserve other logical indexes, including distinct JSON
paths. An explicitly skipped no-training build follows the existing load
behavior for that segment.
[Index inspector](../../../internal/datacoord/index/inspector.go) ·
[GetIndexInfos](../../../internal/datacoord/index_service.go)

**Schedule and observe reopen.** `IndexChecker` already lists collection
indexes and batches segment IDs in its requests for build information. Extend
the comparison to match the intended `IndexID` and `BuildID`. A match on
`FieldID` alone can pick up the wrong generation. Keep an installed fallback
out of redundant-index cleanup until the replacement can be loaded. In the
example, only A needs an `ActionTypeReopen`. The executor sends
`LoadSegments(scope=Reopen)` through the SQN to A's Worker. Use the same
selection for initial load, balancing and reopen. Pair the definition version
with the selected files and reject stale requests before they replace a newer
read state. Confirm installation using the Worker's reported segment
distribution for the target replica.
[Index checker](../../../internal/querycoordv2/checkers/index_checker.go) ·
[Executor](../../../internal/querycoordv2/task/executor.go) ·
[Worker distribution report](../../../internal/querynodev2/data_distribution_report.go)

## Retirement and garbage collection

```mermaid
flowchart TD
    A["DataCoord scans index definitions in its existing GC pass"] --> B{"Current generation 202 Finished?"}
    B -->|No| W["Keep 101 and retry on a later pass"]
    B -->|Yes| C{"Every expected replica of every target segment reports 202?"}
    C -->|No or missing report| W
    C -->|Yes| D{"101 still Retired and 202 still Current?"}
    D -->|No| W
    D -->|Yes| E["DataCoord marks physical ID 101 as IsDeleted"]
    E --> F["Notify QueryCoord of the changed index definitions"]
    F --> G["GC deletes eligible files and removes SegmentIndex by BuildID"]
```

Collect undeleted retired candidates in the same definition traversal that
collects deleted indexes. For `101`, DataCoord first evaluates the current
generation's aggregate state using `DescribeIndex` semantics. If it is
`Finished`, call QueryCoord within MixCoord to check the current load target
against `SegmentDistManager`. For every sealed segment that should use this
index, require a positive report of `202` on every expected replica. A missing
report or a replica still reporting `101` defers cleanup. This reuses the
existing Worker distribution reports.

Under the metadata update lock, verify that `101` is still retired and `202` is
still current before marking `101.IsDeleted`. If `303` has become current,
retry against it on a later pass. Notify QueryCoord through
`notifyIndexDefinitionsChanged` as for `DropIndex`. New index lookups exclude
`101`. Existing DataCoord GC checks nonterminal build tasks and snapshot
protection, deletes eligible files, then removes the corresponding
`SegmentIndex` by `BuildID`. A segment can remain uncompacted throughout.
[Drop callback](../../../internal/datacoord/ddl/drop_index.go) ·
[Index metadata](../../../internal/datacoord/index/meta.go) ·
[DataCoord GC](../../../internal/datacoord/gc/garbage_collector.go)

The report check covers the current target. It does not drain in-flight
load or reopen requests. For example, a replica can obtain `101`'s file paths
just before `202` becomes ready and then leave the target during scale-down.
If the remaining replicas all report `202`, GC can remove the files before the
departing Worker's request reads them. That request can fail.

## Verification plan

- Replace a scalar index type, change HNSW build parameters, and replace a
  dense-vector index with another type using the same metric. Verify immediate
  visibility by name, build progress and query availability.
- Hold B's build back while A's completes. Inspect the batched index response,
  A's reopen request and the replica reports. Exercise the same selection
  through initial load and balance, including independent JSON paths.
- Reject a second alter while the current generation is building. Admit one
  after `Failed` and after `Finished` with a delayed reopen. Replay the DDL
  after restart and deliver an older reopen after a newer generation.
- Test a missing replica report, a changed target after scale-down, an
  in-flight load holding old file paths, and a snapshot-pinned build. Verify
  exactly when `IsDeleted` is set and when files can be removed.
