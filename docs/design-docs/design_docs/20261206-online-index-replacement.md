# Online index replacement with QueryViews

Related issue: [#40062](https://github.com/milvus-io/milvus/issues/40062).

## Goal

Allow an operator to change the type or build parameters of a named index
while the collection continues to serve queries. DataCoord keeps the old
physical index available while it builds the replacement. QueryCoord cuts over
one sealed segment at a time. The operator can follow the new build by the
original index name without releasing or reloading the collection.

This proposal covers native StorageV3 segments with index publication to the
segment manifest enabled.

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
    A["AlterIndex commits 101 Retired and 202 Current"] --> B["PublishIndexes refreshes the loaded collection's LoadInfo"]
    B --> C["IndexInspector schedules missing builds for 202"]
    C --> D["Segment A finishes and DataCoord publishes its manifest"]
    D --> E["Recompute the collection DataView"]
    E --> F["Balancer pins A to 202 and B to 101 in the new QueryView"]
    F --> G["SyncQueryView delivers the per-segment requirements"]
    G --> H["Worker loads or reopens each segment with its selected index"]
    H --> I["Confirm the selected index and data version in the Up View"]
```

**Publish the definition at acceptance.** Extend the rebuild branch of the
`AlterIndex` callback to persist both generations, call `PublishIndexes` and
notify the inspector. This follows the existing `CreateIndex` publication
order. For a loaded collection, the new LoadInfo can reference both `101` and
`202`. An unloaded collection has no active LoadInfo to refresh.
[Create callback](../../../internal/datacoord/ddl/create_index.go) ·
[Load requirements](qviews/collection_load_info.md)

**Publish each build independently.** The inspector checks for missing work by
`(SegmentID, IndexID)` and allocates a segment-specific `BuildID`. New work
targets the current generation. When A's build produces files, DataCoord
commits the new manifest revision, advances A's manifest pointer and requests
asynchronous DataView recomputation. For example, revision 10 can contain
`101` and revision 11 can contain both physical IDs. The DataView carries
A's required manifest version. An artifact-free completion follows the
existing no-training path. There is no collection-wide build barrier.
[Build publication](../../../internal/datacoord/index/task.go) ·
[DataView](qviews/data_view.md)

**Select once per segment and logical index.** Extend the balancer's
`materialize` step to obtain artifact availability for the planned segment
revision and persist the chosen index ID with that segment's manifest
requirement in the QueryView. A can select `202` while B continues to select
`101`. On load or reopen, the Worker QueryNode filters the manifest by that
exact ID before assembling `SegmentLoadInfo.IndexInfos`. A resident segment
prepares a successor ReadState. Existing queries keep their original read.
A single immutable collection LoadInfo containing both definitions is
insufficient to express this per-segment choice.
[View builder](../../../internal/views/coord/balancer/allocate.go) ·
[Worker index resolution](../../../internal/querynodev2/qnview/segment_manifest_indexes.go)

## Retirement and garbage collection

```mermaid
flowchart TD
    A["DataCoord scans index definitions in its existing GC pass"] --> B{"Current generation 202 Finished?"}
    B -->|No| W["Keep 101 and retry on a later pass"]
    B -->|Yes| C{"No surviving QueryView selects 101?"}
    C -->|No| W
    C -->|Yes| D["Serialize final check and mark with new View registration"]
    D -->|Generation changed| W
    D -->|Still eligible| E["Set IsDeleted on physical ID 101"]
    E --> F["RecomputeDataView and PublishIndexes"]
    F --> G["GC deletes eligible files and retracts the manifest entry"]
```

Collect undeleted retired candidates during the existing index-definition
scan. Once the current generation is `Finished`, DataCoord asks QueryCoord,
within MixCoord, whether any registered View still selects the old index for
any segment. Include preparing, serving and retiring Views until final durable
removal. Wait for View references to be restored after a restart. Serialize
the last no-reference check and deletion mark with registration of a new
View selecting `101` for that collection. An earlier registration keeps `101`
alive. A plan that arrives after the mark must replan. Recheck the generation
before marking so that a concurrent alter to `303` invalidates a check on `202`.
[View removal](../../../internal/views/coord/coordview/shard_view_manager.go)

After the mark, follow the `DropIndex` callback by recomputing the DataView and
refreshing the active LoadInfo through `PublishIndexes`. Its candidates for this
logical index now contain only `202`. Retry the refresh if the mark succeeded
but publication failed. Existing GC respects unfinished build tasks and
snapshot pins. For a manifest-backed build it deletes eligible files and
retracts the entry by `IndexID` and `ExpectedBuildID`. A retained LoadInfo can
still list `101` as a candidate even when none of its Views selects `101`.
Keep its logically deleted definition until historical LoadInfo lookup no
longer needs it. Physical file retirement and definition removal therefore
have separate checks.
[Drop callback](../../../internal/datacoord/ddl/drop_index.go) ·
[Historical LoadInfo lookup](../../../internal/views/coord/loadmgr/load_info_store.go) ·
[DataCoord GC](../../../internal/datacoord/gc/garbage_collector.go)

A Worker normally reports Dropped after its queries and preparation work
finish. If service discovery removes a Worker while a View is Dropping,
QueryCoord counts its cleanup as complete. An outstanding lazy read in the
lost process may then fail.
[Node-loss handling](../../../internal/views/coord/coordview/state_machine.go)

## Verification plan

- Replace a scalar index type, change HNSW build parameters, and replace a
  dense-vector index with another type using the same metric. Verify the name
  immediately resolves to the new definition and queries remain available.
- Delay B's build. Check the same View loads only `202` on A and only `101` on
  B. After B finishes, check its next View and verify an old read can finish.
- Test concurrent same-name admission, a failed build, and an alter to `303`
  while a replica still serves `101`. Replay the DDL after restart and verify
  the committed IDs and generations are preserved.
- Hold a View selecting `101` across a GC pass. Exercise a concurrent View
  registration, retained LoadInfo lookup, a pinned snapshot and a lost Worker.
  Verify the deletion mark, file cleanup and final definition removal at their
  respective boundaries.
