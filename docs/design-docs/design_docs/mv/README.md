# Materialized views over a collection

A materialized view (MV) stores selected rows and columns from one existing collection. Clients can build an index on the target, load it, and query or search it by name while the source remains unloaded.

Each source shard starts maintaining the target at its own CreateMaterializedView WAL record. Currently, an existing row enters the target only if a later write supplies a matching version. The proposed [historical backfill](backfill.md) would also include matching rows visible at each shard's cut.

## Public API

Suppose `events` has a primary key `id`, a scalar `score`, and a vector `embedding`. The following CreateMaterializedView request creates a searchable collection with two user fields. It reads `score` to evaluate the predicate and stores only `id` and `embedding`.

```json
{
  "dbName": "default",
  "materializedViewName": "selected_events",
  "query": {
    "collectionName": "events",
    "filter": "score >= 80",
    "outputFields": ["id", "embedding"]
  }
}
```

| Field | Contract |
| --- | --- |
| `materializedViewName` | Canonical name of the target. Collections, MVs, and aliases share a namespace within each database. |
| `query.collectionName` | Canonical name or alias of an ordinary collection in the same database. The source can use the default partition and named partitions. Partition-key sources are outside the scope of this version. |
| `query.filter` | Optional static scalar predicate. An empty filter selects all rows. Supported forms include comparisons with literals, ranges, membership, null checks, and Boolean combinations. Only a true result selects the row. |
| `query.outputFields` | Ordered, nonempty list of distinct, declared top-level source fields. The list must explicitly include the source primary key. |

RootCoord derives the target schema from the selected fields, preserving type, type parameters, nullability, and primary-key identity. A filter that excludes nulls still produces a target column with the source column's declared nullability.

Create has create-if-absent semantics. A retry returns the existing target ID when the canonical target name, source ID, bound predicate, and ordered projected field IDs match. Any other use of the target name conflicts.

DropMaterializedView takes the database and canonical target name, for example `{"dbName":"default","materializedViewName":"selected_events"}`. An authorized drop of an absent target succeeds. Both RPCs have dedicated response messages. The same public protocol supports synchronous and asynchronous clients. [Protocol definitions](protocol.md)

## Catalog, authorization, and DDL

The target owns a CollectionID, schema, partitions, segments, indexes, load state, and grants. RootCoord persists its definition in a separate MV catalog record keyed by target identity. On recovery, RootCoord reconstructs the target as a collection and rebuilds the source-to-target dependency index used by source DDL.

The query definition preserves the user's filter text and output field names. The source binding maps those names, including filter-only references, to stable source field IDs. A source rename or an alias reassignment therefore preserves the meaning of an existing definition. A source schema change must preserve the identities and compatible representations of all referenced fields. The target schema and generation rule are fixed at creation.

| Operation | Admission and effects |
| --- | --- |
| Create or drop an MV | RootCoord takes a shared database-name lock and exclusive locks on the canonical source name and the requested target name. The source lock serializes dependent DDL. The target lock prevents two sources, or a collection and an MV, from claiming the same name. RootCoord resolves names again under the locks before authorizing the request. |
| Authorize access | Create requires CreateMaterializedView in the database and Query on the resolved source. Drop requires DropMaterializedView on the target. Direct reads use the target's grants. Existing role and wildcard grants apply to a new target. Creation does not copy source grants. |
| Inherit partitions | Each active source partition receives a same-named target partition with its own ID. A source CreatePartition broadcast includes the ID allocated for each target. A source DropPartition checks the source partition and every mapped target partition under the source lock. Deletion proceeds after load intent and all preparing or serving QueryViews have released them. LoadPartitions revalidates partition IDs under the same lock. |
| Drop a collection | Dropping the source cascades to its MVs. Dropping one MV removes only its own binding and collection resources. Clients write through the source. |

## Online maintenance

1. **Establish the boundary.** RootCoord allocates the target collection and partition IDs. The Broadcaster sends CreateMaterializedView with the full target definition to the source VChannels and the ControlChannel. Each source shard installs the binding at its create record. Create currently uses SyncUp to wait for earlier L1 segments and L0 deletes to flush. The target VChannel uses the same PChannel and offset with the target CollectionID. The catalog records the ControlChannel DDL TimeTick and each shard's own DDL TimeTick. Drop uses the same source channels and identifies the target by ID.
2. **Assign segments before WAL append.** Insert V1, Insert V2 and Upsert V2 use the same partition assignment table. The writer reserves the source segment and one segment per active MV in a single batch, using each source partition's row count and byte size for its targets. A retry replaces the assignments using the current local bindings. A selective filter can therefore seal an underfilled segment. Recording the assignments makes replay deterministic and avoids decoding a batch for each predicate on the append path.
3. **Filter and project during consumption.** The source and target SegmentViews use their own assignments and share the immutable source body. Each target evaluates its bound predicate, selects columns in declaration order, and preserves the selected rows' primary keys and timestamps. Each target advances its own logical TimeTick and checkpoint. Outstanding WAL message references hold back the PChannel checkpoint.
4. **Apply upserts and deletes.** Retaining the source primary key lets the target consume deletes by key and timestamp. Upsert V2 carries explicit delete effects. Each target applies them even when the filter rejects every new row. Deletes invalidate only versions older than the write’s final TimeTick. In an explicit transaction, every effect uses the Commit TimeTick. The targets share the source Delete TransformLog and use their own partition mapping and L0 materialization frontier. Empty derived inserts and deletes are valid and allow consumers to advance.
5. **Flush and serve the target.** A target flush persists its own segments. The query path uses the target's load state and QueryView, and resolves its VChannel to the source VChannel for query MVCC. [Flush, query visibility, and handoff](flush-and-query-handoff.md)

## Proposed historical backfill

Under a two-sided Barrier, the ACK for source VChannel `i` pairs its Create TimeTick `B_i` with a pinned source DataVersion `D_i`. DataCoord holds the pins throughout backfill and reads only shard `i` from `D_i`. The existing projector builds historical rows while online writes continue.

Source GC preserves L0 deletes needed by any retained DataView. The target independently retains deletes after `B_i` for the incoming historical rows. RootCoord releases DDL locks before waiting for all shards to publish together, including empty shards. For a loaded MV, Create and reads also wait for QueryView handoff. An unloaded MV completes Create at publication.

## Scope and extensions

Ordinary compaction operates on the target's materialized segments. Aggregation would require group identity, aggregate state, and update rules. Independent partitioning can add a routing strategy with its expression, bound field IDs, and durable layout. Nested accessors would also need rules for result type and nullability.

Direct queries name the MV. A future optimizer that rewrites a source query must establish that the MV covers the requested rows, columns, and history, including data that predates the create boundary. Authorization would follow the source object named by the caller.
