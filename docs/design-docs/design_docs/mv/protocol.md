# Materialized view protocol

The public protocol addresses objects by name. The catalog and WAL identify admitted objects by ID so that replay can distinguish successive objects with the same name. Existing message definitions below show only the relevant fields. [API and lifecycle](README.md)

## SDK, Proxy, and RootCoord

The public service and privilege enum are defined in the milvus-proto repository, in `proto/milvus.proto` and `proto/common.proto`.

```proto
service MilvusService {
  // Service additions.
  rpc CreateMaterializedView(CreateMaterializedViewRequest) returns (CreateMaterializedViewResponse) {}
  rpc DropMaterializedView(DropMaterializedViewRequest) returns (DropMaterializedViewResponse) {}
}

message MaterializedViewQuery {
  string collection_name = 1; // Canonical name or alias of the source in the target database.
  string filter = 2; // Static Boolean predicate on a source row. Empty selects every row.
  repeated string output_fields = 3; // Ordered, distinct top-level source fields. Must include the primary key.
}

message CreateMaterializedViewRequest {
  option (common.privilege_ext_obj) = {
    object_type: Global // Check the database-scoped global resource.
    object_privilege: PrivilegeCreateMaterializedView // Creation privilege checked for this RPC.
    object_name_index: -1 // The global resource has no object-name argument.
  };
  string db_name = 1; // Database in which to resolve both names.
  string materialized_view_name = 2; // Canonical target name used for reservation and idempotency.
  MaterializedViewQuery query = 3; // Source name, filter, and projection to bind under the DDL locks.
}

message CreateMaterializedViewResponse {
  common.Status status = 1; // Outcome of creation or an idempotent retry.
  int64 materialized_view_id = 2; // Target CollectionID, including on an equivalent retry.
  string materialized_view_name = 3; // Canonical name registered for the target.
}

message DropMaterializedViewRequest {
  option (common.privilege_ext_obj) = {
    object_type: Collection // Check the target collection resource.
    object_privilege: PrivilegeDropMaterializedView // Privilege required to drop the target.
    object_name_index: 2 // Field 2 supplies the target name for authorization.
  };
  string db_name = 1; // Database containing the target.
  string materialized_view_name = 2; // Canonical name of the MV to drop.
}

message DropMaterializedViewResponse {
  common.Status status = 1; // Outcome of the drop request.
}

message DescribeCollectionResponse {
  // Addition to the standard DescribeCollection response.
  bool is_materialized_view = 23; // True when the catalog object is a materialized view.
}
```

```proto
enum ObjectPrivilege {
  // Additions to the existing privilege enum.
  PrivilegeCreateMaterializedView = 97; // Create an MV in the database. RootCoord also checks Query on the source.
  PrivilegeDropMaterializedView = 98; // Drop the named target collection as an MV.
}
```

Proxy forwards the name-based request and the authenticated caller identity. RootCoord resolves the source and target under the DDL locks. [RootCoord service](../../../../pkg/proto/root_coord.proto)

```proto
service RootCoord {
  // Service additions.
  rpc CreateMaterializedView(milvus.CreateMaterializedViewRequest) returns (milvus.CreateMaterializedViewResponse) {}
  rpc DropMaterializedView(milvus.DropMaterializedViewRequest) returns (milvus.DropMaterializedViewResponse) {}
}
```

## Catalog and field identity

QueryDefinition preserves the declared field names. SourceBinding records which fields they identified at creation. For example, selecting `id` and `embedding` with `score >= 80` requires three source field IDs and two target user fields. The partition directory describes which partitions the target owns. The routing strategy describes how to select one. [Definition and routing types](../../../../pkg/proto/materialized_view.proto)

```proto
message QueryDefinition {
  string filter = 1; // Original filter expression with source names. Empty selects all rows.
  repeated string output_fields = 2; // Original output expressions in order. Each is a source field name in v1.
}

message SourceBinding {
  int64 source_collection_id = 1; // Identity of the source collection resolved under the DDL locks.
  map<string, int64> source_field_ids = 2; // Source identifiers bound to FieldIDs, including filter-only references.
}

message MaterializedViewPartitioning {
  oneof strategy { // Routing strategy used during writes and recovery.
    InheritedPartitions inherit_source = 1; // Maintain one target partition per source partition.
  }
}

message InheritedPartitions {
  repeated InheritedPartitionPair pairs = 1; // Active pairs. IDs are unique on each side and order is immaterial.
}

message InheritedPartitionPair {
  int64 source_partition_id = 1; // Stable ID from the source partition directory.
  int64 target_partition_id = 2; // ID of the corresponding partition owned by the target.
}
```

RootCoord stores the complete target definition. Recovery reconstructs each VChannel name from the PChannel, the relevant CollectionID, and the offset. ControlChannel timestamps describe catalog changes. Source VChannel timestamps describe when each shard saw the corresponding DDL. [Catalog protocol](../../../../pkg/proto/etcd_meta.proto)

```proto
message MaterializedViewInfo {
  schema.CollectionSchema schema = 1; // Target fields, order, IDs, types, nullability, and primary key.
  materialized_view.QueryDefinition query_definition = 2; // Original filter and ordered projection.
  MaterializedViewMeta meta = 3; // Object identity, source binding, partition layout, and shard metadata.
}

message MaterializedViewMeta {
  int64 materialized_view_id = 1; // Target CollectionID used by the catalog, segments, indexes, and load state.
  string materialized_view_name = 2; // Canonical target name in its database.
  int64 db_id = 3; // Stable ID of the database that owns the target.
  materialized_view.SourceBinding source_binding = 4; // Source collection and field identities.
  repeated PartitionInfo partitions = 5; // Target's own partition directory.
  repeated MaterializedViewShard shards = 6; // Target layout in source shard order, with per-shard DDL timestamps.
  uint64 create_timetick = 7; // Create WAL TimeTick on the ControlChannel.
  uint64 update_timetick = 8; // ControlChannel TimeTick of the latest metadata DDL. Initially the create tick.
  optional CollectionState collection_state = 9; // Collection lifecycle state used to restore visibility and resume cleanup.
  materialized_view.MaterializedViewPartitioning partitioning = 10; // Routing strategy and its parameters.
}

message MaterializedViewShard {
  string physical_channel = 1; // PChannel shared by the source and target shards.
  uint32 offset = 2; // Numeric VChannel suffix used by both shards. Zero is valid.
  uint64 create_timetick = 3; // Create WAL TimeTick on this source VChannel. Online coverage starts here.
  uint64 update_timetick = 4; // Latest relevant DDL TimeTick on this source VChannel.
}
```

## DDL and row writes in the WAL

CreateMaterializedView (message type 53) carries the complete target definition. DropMaterializedView (message type 54) addresses the binding by source channel and target ID. CreatePartition records every new target partition ID. DropPartition uses the inherited mapping in effect at its position in the WAL. [WAL messages](../../../../pkg/proto/messages.proto)

```proto
message CreateMaterializedViewMessageHeader {
  int64 db_id = 1; // Database in which the target is created.
  int64 materialized_view_id = 2; // Allocated target CollectionID shared by all copies of the broadcast.
}

message CreateMaterializedViewMessageBody {
  etcd.MaterializedViewInfo materialized_view_info = 1; // Full catalog definition. The append results supply the actual DDL TimeTicks.
}

message DropMaterializedViewMessageHeader {
  int64 db_id = 1; // Database that owns the target.
  int64 materialized_view_id = 2; // Target CollectionID to unbind on this source channel.
}

message DropMaterializedViewMessageBody {
  // The header and destination channel identify the binding.
}

message MaterializedViewPartitionCreation {
  int64 materialized_view_id = 1; // CollectionID of the target that inherits the new partition.
  int64 target_partition_id = 2; // Target partition ID allocated once for all shards and retries.
}
```

```proto
message CreatePartitionMessageHeader {
  int64 collection_id = 1; // Source CollectionID.
  int64 partition_id = 2; // Newly allocated source PartitionID.
  repeated MaterializedViewPartitionCreation materialized_view_partitions = 3; // One allocation for each target that inherits this source partition.
}
```

Legacy Insert V1 uses an InsertRequest body. [Insert V2 and Upsert V2](../wal/upsert_message.md) use InsertRows with separate primary keys and row IDs. All three headers use PartitionSegmentAssignment. StreamingNode assigns all source and target segments together before append. Each target reads the source rows, evaluates its predicate and accounts for the original input budget even when no rows match.

Upsert delete effects have independent keys and partition scopes. The target translates each named partition through the inherited mapping and preserves all-partitions scope. Derived inserts and deletes share one commit position and one retained source handle. The consumer flattens explicit transactions into a single target transaction. These derived messages exist only in memory.

```proto
message PartitionSegmentAssignment {
  int64 partition_id = 1; // Source PartitionID.
  uint64 rows = 2; // Input row count for pre-append size estimation.
  uint64 binary_size = 3; // Input byte count for pre-append size estimation.
  SegmentAssignment segment_assignment = 4; // Segment assigned to the source batch.
  repeated MaterializedViewInsertAssignment materialized_view_assignments = 5; // One assignment per active MV for this source partition.
}

message MaterializedViewInsertAssignment {
  int64 materialized_view_id = 1; // Target CollectionID.
  int64 partition_id = 2; // Target PartitionID selected by the inherited mapping.
  SegmentAssignment segment_assignment = 3; // Preassigned segment for matching rows in this batch.
}
```

## StreamingNode recovery state

Each target VChannel owns a VChannelMeta. Its ShardState restores the predicate, projection, and partition routing. Target segments reuse SegmentAssignmentMeta and its statistics. WALSummary indexes target insert records by the target VChannel. Deletes share the source TransformLog, and each target persists its own L0 materialization frontier. [Streaming protocol](../../../../pkg/proto/streaming.proto) and [WALSummary](../wal/summary.md)

```proto
message VChannelMeta {
  // Fields used for MV maintenance and recovery.
  string vchannel = 1; // Target VChannel name.
  uint64 checkpoint_time_tick = 4; // TimeTick through which the channel metadata has consumed WAL records.
  uint64 transform_materialized_time_tick = 5; // Delete TimeTick through which this channel has produced L0 output.
  materialized_view.ShardState materialized_view = 9; // Bound execution state for an MV shard.
}

message ShardState {
  int64 source_collection_id = 1; // Source identity used with the target PChannel and offset to recover its source VChannel.
  plan.Expr predicate = 2; // Bound row predicate. An absent predicate selects all rows.
  repeated int64 projected_source_field_ids = 3; // Source FieldIDs in target user-column order.
  MaterializedViewPartitioning partitioning = 4; // Partition strategy and mapping in effect at this channel checkpoint.
}
```

Queries use the standard target QueryView and segment versions. The shard binding supplies the source VChannel for the MVCC wait. [Query visibility and handoff](flush-and-query-handoff.md)
