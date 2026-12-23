# Materialized views over a collection

A materialized view (MV) stores selected rows and columns from one collection. CreateMaterializedView combines [historical backfill](backfill.md) with ongoing writes at a separate WAL boundary on each source shard. Clients can index, load, query and search the target by name while the source remains unloaded.

## Public API

Suppose `events` has a primary key `id`, a scalar `score` and a vector `embedding`. This request evaluates `score` and stores two user fields.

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
| `materializedViewName` | Canonical target name. Collections, MVs and aliases share a namespace within each database. |
| `query.collectionName` | Canonical name or alias of an ordinary collection in the same database. The source can use the default partition and named partitions. |
| `query.filter` | Optional static scalar predicate. An empty filter selects all rows. Supported forms include comparisons with literals, ranges, membership, null checks and Boolean combinations. Only a true result selects a row. |
| `query.outputFields` | Ordered, nonempty list of distinct, declared top-level source fields. The list must explicitly include the source primary key. |

The target preserves each selected field's type, type parameters, nullability and primary-key identity. Filtering out nulls leaves the column's declared nullability unchanged. A referenced function output must be available before WAL append.

Create succeeds once the complete history has been published, including an empty result. The target can remain unloaded. A timeout detaches the caller from an accepted Create. A retry with the same canonical name, source ID, bound predicate and ordered projected field IDs joins the job or returns the published ID. A conflicting definition or object type fails.

DropMaterializedView takes the database and canonical target name, for example `{"dbName":"default","materializedViewName":"selected_events"}`. An authorized drop of an absent target succeeds. Both RPCs have dedicated responses for synchronous and asynchronous clients. [Protocol definitions](protocol.md)

`DescribeCollection` reports `collection_type` for both kinds of collection. PyMilvus exposes this field in `describe_collection()` as `CollectionType.Normal` or `CollectionType.MaterializedView`. A cataloged MV has the latter type even while backfill is pending. The type does not indicate load readiness.

## Creation and visibility

1. RootCoord resolves the source, binds fields and allocates independent target collection and partition IDs. It broadcasts the full definition to the source VChannels and the ControlChannel.
2. Each source shard installs the binding at its Create record. A two-sided Barrier closes earlier inserts and deletes and holds later flushes until the local consuming ACK is durable. The ACK pairs the shard's Create TimeTick with a pinned source DataVersion.
3. DataCoord adopts the exact inputs and protects post-cut deletes before RootCoord creates the target DataView and catalog entry. The target is discoverable for authorization, retries and dependent DDL. QueryCoord rejects loads while history is pending.
4. The final callback starts the durable job. RootCoord releases the DDL locks before waiting. DataNodes project historical rows while online writes continue. DataCoord publishes all historical outputs alongside the online data and opens load admission before waking Create callers. [Flush and QueryView handoff](flush-and-query-handoff.md)

## Catalog, authorization and DDL

The target owns its schema, partitions, segments, indexes, load state and grants. RootCoord persists the definition separately by target ID and rebuilds the source dependency index on recovery. The definition preserves the original filter and output names. Its binding records source field IDs, including filter-only fields. Renaming the source or reassigning an alias leaves the existing binding intact. Source schema changes must preserve the identities and compatible representations of referenced fields.

| Operation | Admission and effects |
| --- | --- |
| Create or drop an MV | RootCoord takes a shared database-name lock and exclusive locks on the canonical source and requested target names. It resolves the names again under the locks. Load and dependent partition DDL serialize on the source. |
| Authorize access | CreateMaterializedView and DropMaterializedView are separate database privileges, scoped like CreateCollection and DropCollection. Grant each on `*` in the target database. Create also requires Query on the canonical source resolved under the DDL locks. Drop needs no source grant. Direct reads use the target's own grants. |
| CreatePartition on the source | Each MV inherits a same-named partition with a new target partition ID recorded in the broadcast. A partition created after the cut receives online writes only. |
| DropPartition on the source | Load intent and preparing or serving QueryViews must release the source and mapped target partitions. DataCoord excludes the original partition ID from pending jobs and drains its work before removing data. Reusing the name allocates fresh IDs. |
| DropMaterializedView | A SyncUp broadcast removes the binding from the source shards. The callback cancels pending work and drains workers before tearing down this target. Recreating its name starts a new generation at fresh cuts. |
| DropCollection on the source | The callback releases all dependent MVs, including pending targets, before tearing down source data and DataViews. |

## Online maintenance

The target VChannel shares its source's PChannel and offset and uses the target CollectionID. Before appending an Insert V1, Insert V2 or Upsert V2, the writer reserves source and target segments together. Each reservation uses the input partition's row count and byte size. A selective predicate can leave a segment underfilled. Retries use the current bindings. Replay uses the assignments recorded in the WAL header.

During consumption each target evaluates its predicate on the shared source body, projects fields in order and preserves row IDs, primary keys and effective timestamps. It advances its own logical TimeTick and checkpoint even for an empty projection. Outstanding WAL references hold back the physical checkpoint.

Deletes use primary keys and timestamps. Upsert V2 propagates its delete effects even when the new row fails the predicate. A delete hides strictly older versions, so a replacement at the same tick survives. Explicit transactions use the commit TimeTick. Targets share the source Delete TransformLog and maintain their own partition mapping and L0 materialization progress.

## Scope

Clients write through the source and read the MV directly. The target supports ordinary indexing, compaction and load operations. Its definition and inherited partitioning are fixed. MV sources, partition-key sources, aggregation, independent routing and transparent query rewriting are outside this contract. Truncation is disabled on both sides of an active binding.

Existing online-only MVs keep their original coverage. Drop and recreate such a target to include earlier rows. See [upgrade and recovery limits](backfill.md#compatibility-and-rollback).
