# Materialized View 协议

下文列出各层的消息以及持久字段的含义。已有服务和消息只展示相关成员。创建示例和权限语义见[主设计](README.md)。

## SDK、Proxy 与 RootCoord

公开协议位于 milvus-proto 的 `proto/milvus.proto` 和 `proto/common.proto`。入口请求以名称定位对象。

```proto
service MilvusService {
  // 已有类型，本节列出新增成员。
  rpc CreateMaterializedView(CreateMaterializedViewRequest) returns (CreateMaterializedViewResponse) {}
  rpc DropMaterializedView(DropMaterializedViewRequest) returns (DropMaterializedViewResponse) {}
}

message MaterializedViewQuery {
  string collection_name = 1; // 当前库中已存在的源 Collection 正式名或 alias，创建时解析为实际源表 ID。
  string filter = 2; // 对每条源行求值的静态布尔表达式，留空表示全部行命中。
  repeated string output_fields = 3; // 按目标列顺序列出的源字段名。首版要求非空、无重复、包含源 PK，仅支持已声明的顶层列。
}

message CreateMaterializedViewRequest {
  option (common.privilege_ext_obj) = {
    object_type: Global // 创建权限按库内的 Global 资源检查。
    object_privilege: PrivilegeCreateMaterializedView // 本 RPC 要求的创建权限。
    object_name_index: -1 // 创建操作按 Global 资源检查，无目标对象名字段索引。
  };
  string db_name = 1; // 创建目标所在的数据库，也是解析源表名和 alias 的作用域。
  string materialized_view_name = 2; // 要创建的物化视图正式名，用于库内名称占用和同名创建的幂等判定。
  MaterializedViewQuery query = 3; // 描述目标如何从源行过滤、投影而来。创建时按源 Schema 校验并绑定。
}

message CreateMaterializedViewResponse {
  common.Status status = 1; // 本次创建或幂等重试的结果，调用方先检查该状态。
  int64 materialized_view_id = 2; // 成功时返回目标自身的 CollectionID。同名同定义重试返回原 ID。
  string materialized_view_name = 3; // 成功时返回已登记的目标正式名。
}

message DropMaterializedViewRequest {
  option (common.privilege_ext_obj) = {
    object_type: Collection // 删除权限作用于具体的目标 Collection。
    object_privilege: PrivilegeDropMaterializedView // 本 RPC 要求的删除权限。
    object_name_index: 2 // 从请求字段 2 取目标正式名用于鉴权。
  };
  string db_name = 1; // 查找待删除对象的数据库。
  string materialized_view_name = 2; // 待删除物化视图的正式名，也是本次鉴权的对象名。传入 alias 时拒绝。
}

message DropMaterializedViewResponse {
  common.Status status = 1; // 删除操作的结果，供客户端判断成功或读取错误信息。
}

message DescribeCollectionResponse {
  // 已有类型，本节列出新增成员。
  bool is_materialized_view = 23; // 标明当前对象是否来自物化视图 Catalog，供通用 Collection 客户端识别。普通表为 false。
}
```



```proto
enum ObjectPrivilege {
  // 已有类型，本节列出新增成员。
  PrivilegeCreateMaterializedView = 97; // 在指定数据库创建物化视图的权限。RootCoord 同时检查实际源表的 Query 权限。
  PrivilegeDropMaterializedView = 98; // 按正式名删除指定物化视图的权限。
}
```

Proxy 将同一公开请求转发给 RootCoord，名称绑定和 DDL 准入在 RootCoord 的资源锁内完成。[RootCoord 服务协议](../../../../pkg/proto/root_coord.proto)


```proto
service RootCoord {
  // 已有类型，本节列出新增成员。
  rpc CreateMaterializedView(milvus.CreateMaterializedViewRequest) returns (milvus.CreateMaterializedViewResponse) {}
  rpc DropMaterializedView(milvus.DropMaterializedViewRequest) returns (milvus.DropMaterializedViewResponse) {}
}
```

## 目标 Catalog 和字段绑定

QueryDefinition 保存原始生成逻辑，SourceBinding 保存创建时解析出的源字段身份。例如只输出 `id, embedding`，过滤条件为 `score >= 80`，则 SourceBinding 登记三个源 FieldID，目标 Schema 只有两个用户字段。源表改名后可继续按源 ID 解析。分区目录记录目标拥有哪些分区，继承映射记录源分区写入哪个目标分区；恢复时按 ID 建索引，映射对的顺序没有语义。[生成逻辑和路由协议](../../../../pkg/proto/materialized_view.proto)


```proto
message QueryDefinition {
  string filter = 1; // 原始过滤表达式，保留源字段名，空串表示全选。
  repeated string output_fields = 2; // 按声明顺序保存原始输出表达式，首版每项为源顶层字段名。
}

message SourceBinding {
  int64 source_collection_id = 1; // RootCoord 在 DDL 锁内解析出的源表身份。
  map<string, int64> source_field_ids = 2; // 单源词法作用域内，每个被引用的源字段标识符对应的 FieldID，包含只出现在表达式内的输入。
}

message MaterializedViewPartitioning {
  oneof strategy { // 创建和恢复时必须识别所选策略，首版仅支持继承源分区。
    InheritedPartitions inherit_source = 1; // 在目标中为每个源分区维护一个对应分区。
  }
}

message InheritedPartitions {
  repeated InheritedPartitionPair pairs = 1; // 当前生效的源、目标分区对。两侧 ID 各自唯一，列表顺序没有路由语义。
}

message InheritedPartitionPair {
  int64 source_partition_id = 1; // 源表中该分区的 ID。
  int64 target_partition_id = 2; // 继承策略下与该源分区对应的目标分区 ID。
}
```

RootCoord 持久化目标 Collection 的完整描述。以 `physical_channel`、相应一侧的 CollectionID 和 `offset` 还原源、目标 VChannel 名称。通道级的创建和更新时刻取该 shard 上实际追加的消息，整个对象的时刻取 ControlChannel 消息。[Catalog 协议](../../../../pkg/proto/etcd_meta.proto)


```proto
message MaterializedViewInfo {
  schema.CollectionSchema schema = 1; // 目标当前的数据 Schema，包含有序字段、FieldID、类型、可空性和 PK，恢复目标 Collection 时使用。
  materialized_view.QueryDefinition query_definition = 2; // 目标的生成逻辑，保存从入口 DSL 提取的过滤条件及有序投影。
  MaterializedViewMeta meta = 3; // 目标对象的身份以及与源表、字段、分区和通道的绑定。
}

message MaterializedViewMeta {
  int64 materialized_view_id = 1; // 目标自身的 CollectionID，用来定位 Catalog 记录和目标的段、索引及加载资源。
  string materialized_view_name = 2; // 库内正式名。名称解析以此为准，创建时同步到目标 Schema。
  int64 db_id = 3; // 目标所属数据库的稳定 ID，与目标 ID 共同定位 Catalog 记录。
  materialized_view.SourceBinding source_binding = 4; // 生成逻辑引用的实际源表及源字段 ID。
  repeated PartitionInfo partitions = 5; // 目标 Collection 自己的分区列表，用于恢复目标布局。
  repeated MaterializedViewShard shards = 6; // 按源 Shard 顺序保存目标布局及各 Shard 的 DDL TimeTick。
  uint64 create_timetick = 7; // CreateMaterializedView 在 ControlChannel 上的 WAL TimeTick，创建确认后固定。
  uint64 update_timetick = 8; // 最近一次改变本对象元数据的 DDL 在 ControlChannel 上的 WAL TimeTick，创建时等于 create_timetick。
  optional CollectionState collection_state = 9; // 通用 Collection 的 DDL 生命周期状态，供恢复时判断对象可见性及是否需要继续清理。
  materialized_view.MaterializedViewPartitioning partitioning = 10; // 目标分区的路由策略及参数。继承策略保存源、目标分区 ID 的对应关系。
}

message MaterializedViewShard {
  string physical_channel = 1; // 源与目标 Shard 共用的 PChannel 名。
  uint32 offset = 2; // 源 VChannel 名中 v 后的非负整数后缀，两端构造 VChannel 名时使用同一值，0 是有效后缀。
  uint64 create_timetick = 3; // CreateMaterializedView 在该源 VChannel 上的 WAL TimeTick，即本 Shard 在线维护的起点 B。
  uint64 update_timetick = 4; // 最近一次作用于本 Shard 的元数据 DDL 在该源 VChannel 上的 WAL TimeTick，创建时等于 create_timetick。
}
```

## DDL 与持续写入的 WAL 消息

Create 广播直接携带完整的目标定义；Drop 通过广播目的通道和目标 ID 确定待解绑的对象。源分区创建时要把新分配的目标分区 ID 固定在日志中。删除源分区时可以使用该位置已生效的继承映射。[WAL 消息协议](../../../../pkg/proto/messages.proto)


```proto
message CreateMaterializedViewMessageHeader {
  int64 db_id = 1; // 本次创建所属的数据库 ID。
  int64 materialized_view_id = 2; // 本次登记并启用的目标 CollectionID，各通道的创建记录共用此 ID。
}

message CreateMaterializedViewMessageBody {
  etcd.MaterializedViewInfo materialized_view_info = 1; // 创建时完整的目标对象记录，含 Schema、生成逻辑和 Meta，实际 DDL TimeTick 在追加后由广播结果补齐。
}

message DropMaterializedViewMessageHeader {
  int64 db_id = 1; // 待删除目标所属的数据库 ID。
  int64 materialized_view_id = 2; // 本条删除日志作用的目标 CollectionID，回放时按此区分同名对象。
}

message DropMaterializedViewMessageBody {
  // 广播目的通道和 header 中的目标 ID 已能定位要移除的本地路由。
}

message MaterializedViewPartitionCreation {
  int64 materialized_view_id = 1; // 此次创建目标分区的物化视图 CollectionID。
  int64 target_partition_id = 2; // RootCoord 为该目标单独分配的 PartitionID，所有 Shard 及重试复用此 ID。
}
```



```proto
message CreatePartitionMessageHeader {
  int64 collection_id = 1; // 源表 ID。
  int64 partition_id = 2; // 新分配的源分区 ID。
  repeated MaterializedViewPartitionCreation materialized_view_partitions = 3; // 为每个继承该分区的目标固定本次分配。
}
```

Insert V1 沿用一个 InsertRequest body。对每个源分区，写前分配记录本批数据可写入的目标段，消费时计算命中行数。


```proto
message PartitionSegmentAssignment {
  int64 partition_id = 1; // 源分区 ID。
  uint64 rows = 2; // 源批次行数，用于写前估算。
  uint64 binary_size = 3; // 源批次数据大小，用于写前估算。
  SegmentAssignment segment_assignment = 4; // 本批源数据写入的源段。
  repeated MaterializedViewInsertAssignment materialized_view_assignments = 5; // 每个生效的目标各一项。
}

message MaterializedViewInsertAssignment {
  int64 materialized_view_id = 1; // 消费该批输入的目标 CollectionID。
  int64 partition_id = 2; // 按当前继承映射确定的目标 PartitionID。
  SegmentAssignment segment_assignment = 3; // 复用普通分配结果，其 segment_id 是本批命中行的唯一目标段，append 前必须填入。
}
```

## StreamingNode 的持久状态

每个目标 VChannel 自己持有 VChannelMeta。恢复时利用其中的 ShardState 重建在线执行所需的谓词、投影和分区路由。目标段沿用已有 SegmentAssignmentMeta 及其统计。WALSummary 使用目标 VChannel 的 Insert 记录恢复已确定的分配；Delete 复用源 TransformLog，目标 VChannel 持久化自己的 `transform_materialized_time_tick`。[Streaming 协议](../../../../pkg/proto/streaming.proto) · [WAL Summary](../wal/summary.md)


```proto
message VChannelMeta {
  // 节选与目标维护直接相关的字段。
  string vchannel = 1; // 目标自身的 VChannel 名称。
  uint64 checkpoint_time_tick = 4; // 此通道的元数据已消费到的位置。
  uint64 transform_materialized_time_tick = 5; // 本通道已物化为 L0 的 Delete 进度。
  materialized_view.ShardState materialized_view = 8; // 目标通道的绑定和执行参数。
}

message ShardState {
  int64 source_collection_id = 1; // 本通道绑定的源表 ID，结合外层 VChannelMeta.vchannel 的 PChannel 和 offset 还原来源通道。
  plan.Expr predicate = 2; // 消费和重放时逐行过滤使用的已绑定谓词，缺省表示全选。
  repeated int64 projected_source_field_ids = 3; // 按目标用户列顺序取数的源 FieldID，供恢复已编译投影。
  MaterializedViewPartitioning partitioning = 4; // 本通道 checkpoint 处生效的分区策略与路由参数。
}
```

QueryView 沿用普通 Collection 的段归属和版本协议。查询端可从 shard 绑定还原源 VChannel，使用源的查询 MVCC 时钟。[查询交接流程](flush-and-query-handoff.md)
