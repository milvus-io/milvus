# 普通 Materialized View

在已有 Collection 上创建一个只读的 Materialized View（MV），使客户端可以按目标名称独立建索引、加载、Query 和 Search。每个源 shard 从自己的 CreateMaterializedView WAL 记录开始维护目标。已有源数据的历史回填、聚合以及将源查询透明改写到 MV 属于后续工作。

## 创建与删除

例如，源表 `events` 包含主键 `id`、标量 `score` 和向量 `embedding`。以下 CreateMaterializedView 请求只物化满足条件的行，目标 Schema 按声明顺序包含 `id` 和 `embedding`。查询目标时可以直接搜索 `embedding`，源表可以保持未加载。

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

| DSL 字段 | 约束 |
| --- | --- |
| `materializedViewName` | 当前数据库中的正式名，与 Collection 和 alias 共用命名空间。 |
| `query.collectionName` | 当前库内普通源表的正式名或 alias。首版支持按默认分区或普通显式分区组织的源表。 |
| `query.filter` | 可省略或为空，表示接收全部行。支持执行器可绑定的静态标量条件，如比较、区间、IN、空值判断及布尔组合。只物化谓词结果为真的行。常量直接写入表达式。 |
| `query.outputFields` | 非空的有序字段名列表，每项为一个已声明的源顶层列，不可重复，必须显式包含源 PK。允许引用仅用于过滤的列而不输出该列。 |

目标 Schema 由直接投影推导，沿用对应源列的数据类型、类型参数、可空性和主键标记。即使 filter 排除了空值，目标仍保留源列声明的可空性。访问器、计算列作为投影表达式以及 PartitionBy 需要额外的类型、可空性或路由规则。

Create 具有 CreateIfNotExist 语义。相同正式名、实际源 CollectionID、绑定后的谓词以及同序的输出 FieldID 返回已有目标 ID。同名异定义、普通表或 alias 占名均冲突。Create 成功表示创建广播和目录登记已确认，目标覆盖各 shard 创建边界之后的在线写入；此前写入的源行不会因创建或 Flush 进入目标。

DropMaterializedView 的请求是 `{"dbName":"default","materializedViewName":"selected_events"}`。使用正式目标名并通过鉴权后，目标已不存在也返回成功。两种 RPC 均有独立的 response，Python SDK 暴露同步和异步入口。完整字段见[协议](protocol.md)。

## 对象身份、授权与生命周期

RootCoord 在源表正式名的 Broadcaster 资源锁内解析实际源表、校验权限、绑定字段；目标名称锁同时保护命名空间。Proxy 传递名称和调用者身份。锁内重新解析可避免等待资源锁期间 alias 切换导致鉴权对象与绑定对象不同。

MV 有自己的 CollectionID、Schema、分区、段、索引、加载状态和权限。目录以目标 ID 保存独立的 MaterializedViewInfo，恢复时构造普通读链路需要的 Collection。持久化的 QueryDefinition 保存用户声明的字段名，SourceBinding 将所有引用绑定到稳定的源 FieldID，包括只出现在 filter 中的引用。源表或其 alias 后续改名不会重新选择数据来源。

| 操作 | 对源表及目标的影响 |
| --- | --- |
| 授权 | 创建需要库作用域的 CreateMaterializedView 和实际源表的 Query。删除需要目标的 DropMaterializedView。直接 Query/Search 等按目标授权。创建时不复制源表的 grants，已有适用的角色和通配授权照常生效。 |
| 分区增删 | 创建时为每个有效源分区分配同名、独立 ID 的目标分区。源 CreatePartition 在一条广播中携带每个继承目标的新分区 ID。源 DropPartition 在同一源表锁下检查源分区及所有映射目标分区的加载意图和仍在准备或提供服务的视图；全部释放后才准入并级联删除。 |
| Alter | 普通表的 Schema 演进须保持目标所引用的字段身份和表示兼容性，检查范围包括只用于过滤的字段。首版拒绝直接修改 MV 定义或 Schema。 |
| 删除 | 显式 DropMaterializedView 移除这个目标；删除源表级联清理其 MV。源 DML 是目标数据的唯一写入入口。 |

## 持续写入

1. **建立边界。** RootCoord 分配目标 ID、分区 ID，广播完整的 MaterializedViewInfo。每个源 VChannel 上的创建记录位置就是该 shard 的边界 B。创建时封段，随后在 StreamingNode 上建立源、目标 VChannel 的绑定。二者使用同一 PChannel 和 offset，以各自的 CollectionID 构造名称。ControlChannel 的 DDL TimeTick 和各 shard 自身的 DDL TimeTick 分别记录。
2. **写前分段。** 源 Insert 的每个分区携带源分配，以及每个活跃 MV 的目标 CollectionID、目标 PartitionID 和目标 SegmentID。写入端按源批次的行数和大小估算目标段，在 WAL append 前固定分配。过滤选择率低时可能提前封段，但重放可以直接沿用相同的目标段 ID，写前也无需为每个 MV 解包求值。
3. **消费时过滤、裁列。** 源和各 MV 的 SegmentView 从同一条 WAL 消息读取各自的分配和 body。目标按绑定谓词选择行，再按输出顺序取列，沿用所选行的 PK 和时间戳。目标维护自己的逻辑 TimeTick、段统计、WAL summary 和 checkpoint。未消费完的 WAL 引用约束 PChannel checkpoint 的推进。
4. **Upsert 和 Delete。** 目标保留源 PK，因此可以消费源 Delete 的 PK 和时间戳，无需在删除时重算旧行的 filter。完整 Upsert 对旧版本的删除和对新版本的条件插入一起决定目标结果，可以跨越过滤边界。Delete TransformLog 在源通道共享，目标使用继承分区映射和自己的 L0 物化进度。某批对目标产生零行 Insert 或零项 Delete 也合法，消费进度仍应前进。
5. **独立 Flush 和查询。** Flush 作用于目标自己的段。查询按目标 VChannel 选择其 QueryView 和段，并通过对应源 VChannel 的 MVCC 进度等待可见时间。目标持续加载时，QueryView 可以从 growing 切换到已加载的 sealed 数据。[Flush 与在线交接](flush-and-query-handoff.md)

## 实现分工与扩展点

| 工作块 | 首版落点和后续边界 |
| --- | --- |
| Coord 持久化 | 以 Schema、QueryDefinition、Meta 恢复目标。首版只有在线维护，未来历史回填需要单独的进度状态。 |
| 持续写入 | 源 WAL 固定目标段分配，目标消费时执行行列裁剪，独立推进 Flush 和恢复。 |
| 离线 compaction | 已物化的目标段进入普通 Collection 的段管理流程。历史源段回填是额外工作。 |
| DDL 和 SDK | 独立 Create/Drop RPC，现有 Python SDK 实现；Go SDK 封装可沿用同一入口协议。 |
| 指定 MV 查询 | 对目标执行普通 Load、Query 和 Search。每个目标的服务视图独立维护。 |
| 源查询改写 | 延后。规划器需要证明谓词、投影和数据覆盖范围满足原查询，且按用户请求的源对象鉴权。尤其要处理创建边界之前的源数据。 |

未来独立分区可扩展 partitioning 策略，记录分区表达式、所引用的字段身份和可恢复的路由布局。聚合 MV 需要定义分组、聚合状态和更新规则；现有 SourceBinding 可继续表达这些表达式中引用的源字段。
