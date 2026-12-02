# MV 的 Flush 与 QueryView 在线交接

对一个持续加载的 MV 执行 Flush，有两个可以分别观察的结果：目标段已持久化，以及新的 QueryView 已经可以用 sealed 段提供查询。要验证第二个结果，需要让客户端在同一次 Load 期间跨过 QueryView 切换点。Release 后重新 Load 可以验证恢复读取，但无法观察原先提供服务的视图如何交接。

## 从 growing 到 sealed

| 阶段 | 目标 shard 的行为 | 查询看到的数据 |
| --- | --- | --- |
| 在线写入 | 目标 SegmentView 从源 WAL body 取命中行和投影列，写入预分配的目标段。 | 目标 growing 段可以提供读取。强一致查询通过源 VChannel 的 MVCC 进度等待请求时间戳。 |
| Flush | 目标 Flush 将自己的段封存、持久化，段归属仍为目标 Collection 和目标分区。封段的 DataVersion 标识段可从哪个版本起按 sealed 处理。 | 正在服务的旧版本仍可按自己的版本读取 growing 数据。客户端收到 Flush 返回和 QueryView 完成交接是两个观察点。 |
| 准备新版本 | Coordinator 根据目标 shard 的 DataView 准备新的 QueryView，等所需节点及 sealed 段就绪。 | 交接前继续使用可服务的版本。 |
| Handoff | Coordinator 将新 QueryView 切为 Up，并让旧 Up 转为 Down。每次查询按选定版本确定要读取的段。 | 新版本从 sealed 段读取已交接的数据；后续插入仍可从新的 growing 段读取。 |

目标和源共享查询可见时间，但各自维护段、DataView、QueryView 和加载状态。因此观察 handoff 要匹配**目标 CollectionID 和每一个目标 shard**。相关实现见[目标消息消费](../../../../internal/streamingnode/server/wal/vchannel/materialized_view.go)、[段查询快照](../../../../internal/streamingnode/server/wal/vchannel/segment/query_snapshot.go)和[交接状态机](../../../../internal/views/coord/coordview/shard_view_manager.go)。通用机制见[DataView](../qviews/data_view.md) 和 [QueryView 状态机](../qviews/query_view_state_machine.md)。

## 端到端验证

2026-12-02 在 Milvus `4db500f954` 和 PyMilvus `c7cea7a231` 的 standalone 上完成。用两个 shard 建源表，仅对 MV 建 FLAT/L2 索引并 Load 一次。测试期间保持此次加载，在后台 Flush 目标，前台持续执行强一致 Query 和 Search。搜索上限大于预期行数，逐次比较排序后的完整主键列表，包含重复次数。

| 操作与判据 | 实际观察 |
| --- | --- |
| 源表插入主键 0–63，`score = id % 2`。MV 为 `filter: score == 1`，`outputFields: [id, v]`。 | Query 和 Search 均读到 1–63 中的全部 32 个奇数主键。Flush 前，两种读取显式跳过 growing 均为空。 |
| Flush 目标，同时循环执行普通强一致 Query 和 Search。 | 20 轮读取每轮均返回精确的 32 个主键。Flush 开始后，两个目标 shard 都记录了 `CoordViewHandoffToNewUp`。 |
| 等两个目标 shard 交接后，再令 Query 和 Search 跳过 growing。 | 两者仍读到相同的 32 个主键。目标有两个已加载段，分别为 10 行和 22 行。 |
| 插入 65 和 66，再从源表删除已封段的主键 1。 | 两种读取都包含 65，排除 1 和 66，其余奇数主键仍在。交接后的 sealed 数据、新 growing 数据及删除可共同参与强一致读取。 |

复验时应从 Flush 前的日志位置开始筛选目标 VChannel 的交接事件，并同时检查切换前后的 sealed-only 读取。这样能排除初次 Load 的日志，也能发现只完成了部分 shard 交接的情况。本次覆盖单节点双 shard 的在线交接。多副本跨节点切换和交接瞬间故障恢复需要单独验证。
