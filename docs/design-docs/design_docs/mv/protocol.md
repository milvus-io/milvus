# Materialized view protocol

The public protocol addresses objects by name. The catalog and WAL identify admitted objects by ID so that replay can distinguish successive objects with the same name. Existing message definitions below show only the relevant fields. [API and lifecycle](README.md)

## SDK, Proxy, and RootCoord

The public service and privilege enum are defined in the milvus-proto repository, in `proto/milvus.proto` and `proto/common.proto`.

```proto
service MilvusService {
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
  common.Status status = 1; // For an anchored Create, success means the full history is published.
  int64 materialized_view_id = 2; // Target CollectionID on success, including an equivalent retry.
  string materialized_view_name = 3; // Canonical name registered for the target.
}

message DropMaterializedViewRequest {
  option (common.privilege_ext_obj) = {
    object_type: Global // Check the database-scoped global resource.
    object_privilege: PrivilegeDropMaterializedView // Privilege required to drop the target.
    object_name_index: -1 // The global resource has no object-name argument.
  };
  string db_name = 1; // Database containing the target.
  string materialized_view_name = 2; // Canonical name of the MV to drop.
}

message DropMaterializedViewResponse {
  common.Status status = 1; // Outcome of the drop request.
}

enum CollectionType {
  Normal = 0; // Default for non-view collections and responses from older servers.
  MaterializedView = 1; // Includes cataloged views awaiting backfill.
}

message DescribeCollectionResponse {
  CollectionType collection_type = 23;
}
```

```proto
enum ObjectPrivilege {
  PrivilegeCreateMaterializedView = 97; // Create an MV in the database. RootCoord also checks Query on the source.
  PrivilegeDropMaterializedView = 98; // Drop an MV in the database.
}
```

Both MV privileges belong to the database admin group. Proxy and RootCoord check the corresponding privilege on the Global object `*` in the target database. The collection DDL privileges alone do not authorize MV DDL.

Proxy forwards the name-based request and the authenticated caller identity. RootCoord resolves the source and target under the DDL locks. [RootCoord service](../../../../pkg/proto/root_coord.proto)

```proto
service RootCoord {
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
  uint64 create_timetick = 3; // Local cut B_i. History covers earlier effects and online maintenance covers later ones.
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

## Broadcast checkpoint and source version

Create uses Barrier and the source CollectionID. Drop uses SyncUp and leaves the anchor unset. The compatibility bit is true for both modes. A reader that only understands this bit cannot enforce a Barrier. [WAL header](../../../../pkg/proto/messages.proto) · [Broadcast task](../../../../pkg/proto/streaming.proto)

```proto
enum BroadcastAckMode {
  BROADCAST_ACK_MODE_UNSPECIFIED = 0; // Decode the legacy ack_sync_up bit.
  BROADCAST_ACK_MODE_NONE = 1; // Append can acknowledge the message.
  BROADCAST_ACK_MODE_SYNC_UP = 2; // Wait for earlier consuming-side dependencies.
  BROADCAST_ACK_MODE_BARRIER = 3; // Also fence later flushes until the consuming ACK is durable.
}

message BroadcastHeader {
  uint64 broadcast_id = 1; // Identity shared by all copies and retries.
  repeated string vchannels = 2; // Channel order used by the checkpoint array.
  repeated ResourceKey Resource_keys = 3; // DDL guards reacquired on recovery.
  bool ack_sync_up = 4 [deprecated = true]; // Compatibility bit for older readers.
  BroadcastAckMode ack_mode = 5; // Ordering contract for this broadcast.
  int64 data_view_collection_id = 6; // Source collection to pin on each business channel. Zero disables capture.
}

message BroadcastTask {
  repeated AckedCheckpoint acked_checkpoints = 4; // One slot per broadcast channel.
}

message AckedCheckpoint {
  uint64 time_tick = 3; // Local Create cut B_i on a source shard. Catalog ordering on the control copy.
  google.protobuf.Any ack_once_meta = 4; // MaterializedViewBackfillShard for an anchored source ACK.
  view.DataVersion ack_data_version = 5; // Exact source version D_i saved with that ACK.
}
```

The [DataView](../../../../pkg/proto/view.proto) is collection-wide. The worker selection uses only the acknowledged shard. Parallel arrays bind each base to one revision and one delete cursor.

```proto
message DataVersion {
  int64 streaming_version = 1; // Streaming publication generation.
  int64 compact_version = 2; // Membership or revision changes within that generation.
}

message DataViewOfShard {
  string vchannel = 1; // Select the source shard for this cut.
  repeated DataViewOfPartition partitions = 2; // Selected bases grouped by source partition.
  uint64 growing_transform_start_after_timetick = 3; // WAL frontier W.
  uint64 compacted_transform_start_after_timetick = 4; // Minimum selected base cursor A, or W when empty.
}

message DataViewOfPartition {
  int64 partition_id = 1; // Source partition ID for inherited routing.
  repeated int64 segment_ids = 2 [packed = true]; // Selected segment identities.
  repeated int64 segment_manifest_versions = 3 [packed = true]; // Positive V3 revision or zero for unversioned files.
  repeated uint64 segment_transform_start_after_timeticks = 4 [packed = true]; // C(s) for each exact base.
}
```

## Durable backfill records

The [DataCoord protocol](../../../../pkg/proto/data_coord.proto) separates the job, frozen file descriptors and per-base progress. The target ID identifies one generation. The definition supplies the source ID and each shard's `B_i`. The corresponding ACK supplies `D_i` and the digest.

```proto
message MaterializedViewBackfillShard {
  string source_channel = 1; // VChannel selected from the pinned collection version.
  view.DataVersion data_version = 2; // Must match the checkpoint's ack_data_version.
  bytes input_digest = 3; // SHA-256 over the ordered base cursors and descriptors.
}

message MaterializedViewBackfillInput {
  int64 target_id = 1; // Together with base.segmentID, identifies a frozen unversioned input.
  CompactionSegmentBinlogs base = 2; // Exact source identity, storage, insert logs and attached deltas.
  int64 rows = 3; // Physical input count before deletes and filtering.
}

message MaterializedViewBackfillJob {
  enum State {
    Prepared = 0; // Inputs adopted. The final callback still needs to start scheduling.
    Running = 1; // Target registered. Work can be scheduled or resumed.
    Canceling = 2; // Stop dispatch and drain assignments before releasing references.
    Published = 3; // Terminal marker saved with the target DataView.
  }
  int64 target_id = 1; // Job key. A published marker retains only identity and state.
  State state = 2; // Recovery action for this target generation.
  etcd.MaterializedViewInfo materialized_view = 3; // Original target schema, binding, ID pairs and local cuts.
  schema.CollectionSchema source_schema = 4; // Source fields and storage properties at adoption.
  repeated MaterializedViewBackfillShard shards = 5; // One entry per shard in definition order.
  repeated int64 excluded_source_partitions = 6; // Dropped partition IDs excluded from work and publication.
}

message MaterializedViewBackfillUnit {
  int64 target_id = 1; // Target generation that owns the work.
  int64 base_id = 2; // Pinned source segment. The unit key is (target_id, base_id).
  int64 plan_id = 3; // Attempt identity used by the scheduler and worker.
  int64 segment_id = 4; // Reserved target segment ID, including for an ultimately empty unit.
  int64 node_id = 5; // Worker recorded before dispatch and queried on recovery.
  bool completed = 6; // Output registration finished or an empty result was accepted.
  bool empty = 7; // A completed unit has no physical output.
}
```

## Historical worker plan and result

The global scheduler sends an ordinary CompactionV2 task to a DataNode. The base and all L0s belong to the source. The destination, writer settings and allocated IDs belong to the target. The worker receives the frozen selection directly. [DataCoord messages](../../../../pkg/proto/data_coord.proto)

```proto
enum CompactionType {
  MaterializedViewBackfillCompaction = 14; // Project one source base into a different collection.
}

message CompactionPlan {
  int64 planID = 1; // Fresh identity for this attempt.
  repeated CompactionSegmentBinlogs segmentBinlogs = 2; // One base followed by applicable committed L0s.
  CompactionType type = 5; // MaterializedViewBackfillCompaction.
  string channel = 7; // Target VChannel.
  int64 total_rows = 9; // Exact physical source row count before filtering.
  schema.CollectionSchema schema = 10; // Frozen source schema for reading bound fields.
  int64 begin_logID = 17; // Compatibility copy of the first reserved log ID.
  IDRange pre_allocated_segmentIDs = 18; // Half-open range containing one target segment ID.
  int64 slot_usage = 19; // Scheduler charge using the mix compaction slot setting.
  IDRange pre_allocated_logIDs = 21; // Half-open target log range.
  string json_params = 22; // Writer configuration derived from the target schema.
  repeated common.KeyValuePair plugin_context = 29; // Storage plugin context supplied at dispatch.
  MaterializedViewBackfillPlan materialized_view_backfill = 33; // Bound projection and base cursor.
}

message MaterializedViewBackfillPlan {
  etcd.MaterializedViewInfo materialized_view = 1; // Original target schema, routing, definition and shard cuts.
  uint64 transform_start_after_timetick = 2; // Exclusive lower bound C(s) for standalone L0 deletes.
}

message CompactionSegmentBinlogs {
  int64 segmentID = 1; // Source base or L0 ID.
  repeated FieldBinlog fieldBinlogs = 2; // Frozen insert logs for an unversioned base.
  repeated FieldBinlog deltalogs = 4; // Attached base deltas or standalone L0 logs for unversioned storage.
  string insert_channel = 5; // Source VChannel shared by every input.
  SegmentLevel level = 6; // Legacy, L1 or L2 base in slot zero. L0 in later slots.
  int64 collectionID = 7; // Bound source collection.
  int64 partitionID = 8; // Source partition. L0 also accepts the all-partitions ID.
  int64 storage_version = 10; // Reader format for this input.
  string manifest = 11; // StorageV3 root and exact positive revision for rows and deltas.
  uint64 commit_timestamp = 14; // Effective time override for base rows or standalone L0 deletes.
}

message CompactionPlanResult {
  int64 planID = 1; // Must match the outstanding attempt.
  CompactionTaskState state = 2; // Only completed results can be staged.
  repeated CompactionSegment segments = 3; // One target output or none for an empty projection.
  string channel = 4; // Target VChannel, including for an empty result.
  CompactionType type = 5; // Identifies the backfill result handler.
  common.Status fail_status = 6; // Typed worker failure.
  int64 partition_id = 7; // Inherited target partition, including for an empty result.
}

message CompactionSegment {
  int64 segmentID = 2; // Reserved target ID.
  int64 num_of_rows = 3; // Positive selected count, bounded by total_rows.
  repeated FieldBinlog insert_logs = 4; // Compressed target logs or V3 column-group summaries.
  repeated FieldBinlog field2StatslogPaths = 5; // Packed storage statistics logs.
  repeated FieldBinlog deltalogs = 6; // Empty because historical deletes have already been applied.
  string channel = 7; // Same target VChannel as the plan.
  int64 storage_version = 10; // Writer format for the target.
  string manifest = 12; // Exact target StorageV3 manifest with embedded statistics.
  Statistics stats = 16; // Absolute footprint of this new segment.
}

message SegmentInfo {
  bool is_importing = 17; // Keeps staged historical L1s out of the loadable projection.
  bool is_invisible = 28; // Set during staging. Publication restores the normal sort policy.
  string manifest_path = 32; // Registered manifest for a versioned segment.
  uint64 commit_timestamp = 36; // Zero on historical output to preserve individual row times.
  uint64 transform_start_after_timetick = 42; // Exclusive replay start. Set to B_i on historical output.
  bool retained_l0_on_compaction = 46; // Parent first retired under DataView-based L0 retention.
}
```

For example, source `q_11v1` and target `q_22v1` share PChannel `q` and offset 1. A base from partition 111 maps to target partition 222. With `C(s) = 30` and `B_i = 100`, standalone deletes at 30 and 100 are outside the replay interval. A delete at 60 hides a row at 40 and preserves its replacement at 60.

The reader supports unversioned inputs and exact StorageV3 manifests. StorageV2 output uses compressed log IDs resolved under the target identity. StorageV3 uses synthetic group IDs and a validated target manifest root. Projected TEXT values require StorageV3 and are rewritten under the target partition's LOB path. DataCoord checks the result identity and storage before registering it. [Publication and recovery](backfill.md#publish-and-recover)
