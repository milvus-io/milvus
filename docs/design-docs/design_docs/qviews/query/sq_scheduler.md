# QueryView Phase 2 的节点内查询调度

一个 Search RPC 可以命中数千个段。若每个 RPC 各自向底层线程池扇出，仅限制 RPC 数仍会让单个宽请求压满节点，也难以判断时间花在等槽还是执行。QueryView 在每个 QN 和 SN 上各建一个 SQScheduler。该角色上所有 Phase 2 Search 和 Query 共享同一批执行槽，Proxy 继续负责跨 worker 归并和重试。[需求及验收场景](https://github.com/milvus-io/milvus/issues/56134) · [节点执行边界](query_execution.md)

## 一次 RPC 如何推进

```text
SearchOnView / QueryOnView（含流式）
  │
  ▼
Framework 准入，持有一个 RPC 名额
  │
  ├─ OpenScope，等待 View 与 MVCC 可读
  ├─ LocalOptimizer，Pin 实际要读的段
  ├─ 释放拓扑租约，保留固定读引用
  ▼
BeginSQ → SQHandle
  │
  ├─ 提交就绪阶段 ──→ pending FIFO
  │                       ↓ 有可用槽
  │                    execution 算子
  │                       ↓ 完成或出错
  ├─ RPC goroutine ←── Future
  │       ↓ 需要下一阶段时再次提交
  └─ Close，返回结果，归还 RPC 名额
```

| 边界 | 接口与责任 |
| --- | --- |
| RPC | 服务层检查节点能否服务。公共 Framework 实现 Search、Query、两种流式接口及 Statistics，负责请求校验、准入和协调。流式入口从第一次 Recv 之前占用名额，覆盖分块发送直到返回。流式 Search 接受普通 ANN 和 Group By，Unary Hybrid 可包含多个子查询。 |
| 读状态 | `SegmentHandleProvider.OpenScope(ctx, ReadScope)` 绑定 shard、View 版本、MVCC 和选段范围，返回带有 `Local`、`Pin` 和 `Release` 的作用域。RPC goroutine 在租约内调用轻量 `LocalOptimizer`，随后 `Pin` 取得独立的 `PinnedSegments`。QN 可根据 PK 统计裁剪 sealed 段，SN 从 growing runtime 获得相应句柄。空选段也要遵循 provider 的有效性检查。 |
| 逻辑请求 | `BeginSQ(ctx, SQInput[SQMeta])` 为有执行工作的 Search 或 Query 建立一个 `SQHandle`。子查询共用该 handle。各个 `Submit…` 接口接收就绪输入，返回类型化的 `Future[T]`。`Done` 用于等待通知，`Await` 返回阶段结果或错误。`Fail(cause)` 将首个错误传播给关联操作，`Close()` 幂等地取消并释放 handle 持有的引用。 |
| 调度与执行 | SQScheduler 排队、组批、分配槽和发布完成事件。`internal/views/execution` 实现扫描、精算、归并、回读和编码。协调代码在 RPC goroutine 中等待 Future，工作槽只运行可执行步骤。Search 的 native 请求准备、Query 的准备以及 View/MVCC 等待发生在初扫提交前。 |
| Statistics | 共用 Framework 准入、OpenScope 和 Pin，在 RPC goroutine 遍历固定句柄的 RowNum。该路径无需 SQHandle 或扫描槽。Phase 1 获取 growing 统计另行调用计数逻辑。 |

一次普通 Search 按段初扫，按需执行本节点的候选选择（一个任务）和 LocalRefine（每段一个任务），随后执行 SearchReduce（一个任务）。需要 rerank 时先读取输入再打分。需要返回字段时按有命中行的段回读，由最后一个成功任务组装字段，最终编码并把结果分给各成员。FilterOnly 初扫返回各段计数，可直接结束。Query 按段扫描，节点级 Reduce 占一个槽，随后按需回读并组装，或提交一个结果任务。下游阶段与初扫共用执行池，依赖前一阶段的等待由协调者承担。[Framework](../../../../../internal/views/viewquery/framework.go) · [Search 阶段](../../../../../internal/views/sqscheduler/search_stages.go) · [Query 阶段](../../../../../internal/views/sqscheduler/query_stages.go)

| SQHandle 阶段方法 | 输入、输出与完成条件 |
| --- | --- |
| `SubmitSearchSegments` / `SubmitSubSearchSegments` | 输入 prepared Search、固定读集合、计划和 MVCC。单请求入口复用批量入口；后者一次接纳全部输入，按输入顺序返回各自的候选 Future。成功提交转移 prepared Search 的所有权，失败时由调用者释放。 |
| `SubmitRefineSelection` / `SubmitLocalRefine` | 前者从本节点各段候选中选出精算范围，后者按段执行精算。两个阶段均完成后，候选才可进入归并。 |
| `SubmitSearchReduce` | 将本节点各段候选归并成 SearchHits，记录每个成员的行顺序及来源段偏移。 |
| `SubmitRerankInputs` / `SubmitRerank` | 为需要 L1 重排的命中读取输入，然后运行一次重排并返回更新后的 SearchHits。 |
| `SubmitQuerySegments` / `SubmitQueryReduce` | 从固定读集合生成各段的 QueryCandidates，归并后得到 QueryRows，并确定是否需要字段回读。 |
| `SubmitFetchFields` | SearchHits 和 QueryRows 均可提供字段选择。按涉及的段读取最终行，由最后一个成功的任务组装结果。 |
| `SubmitSearchResult` / `SubmitQueryResult` | 编码成员的 Search 结果，或完成无需字段回读的 Query。需要回读的 Query 在回读阶段组装最终结果。 |

结果必须保留请求的字段、类型、行顺序和 NQ 边界。已扫描段且零命中时，归并阶段根据固定计划中的输出字段构造零行类型化列，无需提交段回读任务。合批时按成员判断，其他成员的命中行仍按来源段回读。[动态 JSON 回归场景](../../../../../tests/integration/hellomilvus/json_expr_test.go)

## 准入、队列与执行并发

| 控制范围 | 配置和默认值 | 何时生效 |
| --- | --- | --- |
| 每个 worker 的在途 RPC | `queryNode.scheduler.unsolvedQueueSize = 1024` | 五个 Phase 2 入口共享计数，到限立即返回 TooManyRequests。非正值放开限制。Hybrid 算一次，调低限额时已准入 RPC 继续。 |
| Pending 元素 | 每段初扫一个逻辑任务，单次提交原子入队 | 已准入 RPC 可一次提交任意宽度的批次，队列没有独立长度上限。Unary Hybrid 先准备全部可执行子查询，再以同一时间戳一起提交。 |
| 执行槽 | `queryNode.scheduler.maxReadConcurrentRatio = 1` | 节点 CPU 数乘比例后截断，限制在 1 到 CPU 数的 100 倍之间。每个已派发的物理任务占一个槽，执行返回后归还。 |
| GPU 槽 | `queryNode.scheduler.maxGpuReadConcurrency = 6` | 带 GPU 标记的工作同时占总槽和 GPU 槽，GPU 槽至少一个。 |

例如只有两个槽时，五段 Search A 先占两槽，其余三项等待。此时一个单段 Query B 也能入队。按 FIFO，先前 A 的三个就绪项依次取得释放的槽，随后才轮到 B。该设计限制单请求扇出和多请求的总并发；一个宽请求仍可能延迟其后的小请求，也可能在队列中持有大量读引用。

调度器常驻一个 dispatch 循环和一个取消监听循环。dispatch 在同一把锁内选主任务、冻结合批成员、摘除逻辑项和预留物理槽，然后在锁外运行算子。槽位不足时等待状态变化。取消监听由 context 回调或排队计时器唤醒，池满时也能移除待执行项。池检查针对队列选出的第一个就绪主任务；若它需要已满的 GPU 槽，后续 CPU 项也可能等待。[调度循环](../../../../../internal/views/sqscheduler/segment_scheduler.go) · [执行槽计数](../../../../../internal/views/sqscheduler/segment_execution_pool.go)

### 队列策略与 NQ 合批

`pendingQueue` 的 `push` 追加一批逻辑任务，`peek` 选下一个就绪主任务，`remove` 摘除一个任务，`candidates` 提供查找合批成员的候选，`len` 统计等待项。生产构造器固定选择 FIFO，字段回读、Reduce 与其他就绪任务共用 FIFO。legacy 的 `scheduleReadPolicy.name=user-task-polling`、每用户限额及提前清理时间作用于 legacy 路径。可替换队列的测试验证改动派发次序时仍复用同一套取消、限流及完成逻辑。[队列接口与实现](../../../../../internal/views/sqscheduler/pending_queue.go)

FIFO 维护全局链表和按固定读身份分桶的索引，逻辑任务保存两个链表位置，取消或派发时同步移除。dispatch 以主任务为起点，从同一桶中检查已排队的后继 Search，直接组批，无主动凑批延迟。兼容成员可以随主任务提前出队。合批代表请求在第一个槽内准备合并向量，其余同批段在准备完成前留在队列，其他就绪任务可继续派发。

- 只对受支持的普通单 placeholder FloatVector ANN 建立合批签名。目标、计划、执行选项、TopK、MVCC 以及按段 ID 排序后的**完整固定读集合**必须兼容。FilterOnly、Group By、iterator、带函数链或 scorer 的计划等独立执行。
- QN 读身份包含准备好的 sealed 读状态与 collection 绑定，SN 读身份包含 growing CSegment、CCollection 和 DataVersion。任何一个段缺少可比较的身份，或同名段对应的读状态不同，均独立执行。
- `queryNode.grouping.maxNQ` 默认 64，`nqMergeRatio` 默认 16，限制合并总 NQ 与最小成员 NQ 的比值。`maxDeadlineMergeGap` 默认 50 ms，要求各成员都有 deadline 或都无 deadline；负值关闭该项检查。合并成员按各自 NQ 边界取得独立结果，Query 不参与 NQ 合批。[兼容性检查](../../../../../internal/views/sqscheduler/scheduled_execution.go)

## 时间预算、取消与释放

`queryNode.scheduler.maxQueueWaitRatio` 默认 0.15，非正值关闭额外排队预算。`maxQueueWait` 默认 1s，只有开启比例后才生效。初扫整批提交时读取一次当前时间，对以下适用的时限取最早值。两项均不适用时只遵循 context。

- RPC 有 deadline 时，取剩余时间乘以 `min(maxQueueWaitRatio, 1)`。
- `maxQueueWait > 0` 时，另设这个绝对等待时长。

例如剩余 800 ms、比例 0.25、绝对上限 1 s，本批的初扫预算为 200 ms。到期时只要还有一个逻辑项未派发，该初扫即失败并向整个 handle 传播 TooManyRequests。若全部已派发，最后一个段可以继续执行。后续阶段仍参与排队，但沿用逻辑 RPC 的取消及 deadline，不再设置初扫预算。

调用方取消、deadline 到期、预算耗尽、节点关闭及执行错误分别保留原因。任何子查询或阶段出错都会唤醒同一 handle 的等待者。合批中的单个 RPC 取消时，其排队项和订阅可以先结束；仍有有效成员时，共享物理工作继续。物理失败传播给依赖该工作的成员。节点关闭时停止准入、取消 handle，并等待已启动工作退出。View 失效和 Milvus 业务错误沿现有 RPC 映射返回，客户端按既有重试策略处理可重试 View 错误，重规划时丢弃失败 shard attempt 的部分结果。[Handle 和 Future](../../../../../internal/views/sqscheduler/sq_handle.go) · [订阅与错误传播](../../../../../internal/views/sqscheduler/stage.go) · [客户端重试边界](query_client.md)

拓扑租约只跨本地优化与 Pin。提交成功后阶段保有独立的固定读引用，合批由物理批次接管代表成员的 prepared plan 和读集合。成员取消可以先唤醒 RPC，正在运行的 native 调用仍保有输入，直到最后一个物理使用者退出才释放。这样 View 切换或代表 RPC 提前返回均不会改写在途扫描的读状态。[固定读集合](../../../../../internal/views/sqscheduler/read_set.go)

## 观测与验证

`SQInput[T].Payload` 与 `SQOutput[T].Payload` 承载阶段数据，输出另带 `Observation`。`QueueDuration` 和 `ExecutionDuration` 分别累计本订阅观察到的各项排队和执行区间。并发段的耗时可重叠，两者之和不能直接解释为 RPC 墙钟耗时。

| 指标后缀 | 读法 |
| --- | --- |
| `view_pending_segments` / `view_active_segments` | 等待的逻辑项数 / 占用的物理槽数。合批后多个排队项可共用一个槽。 |
| `view_resident_requests` | 已 BeginSQ 且尚未 Close 的 handle 数。Framework 入口计数还覆盖获取 View、流式收发及 Statistics。 |
| `view_segment_queue_wait_ms` / `view_request_queue_wait_ms` | 前者按逻辑项和出队原因采样，可用 histogram 的 count 区分 dispatched、budget_exhausted、deadline、canceled 等。后者记录一次阶段请求中最久的段等待。Framework 入口直接拒绝的 RPC 不进入这两个分布。 |
| `view_segment_execution_ms` / `search_group_size` / `search_group_nq` | 分别观察物理任务耗时、合批成员数和合计 NQ。QN 与 SN 分角色注册。 |

核验控制策略时，固定槽数比较单宽请求与宽窄混合请求；占满池后让排队项取消、过期或部分派发；替换策略检查结果与资源归属；对相同及不同读状态分别验证 NQ 合批、成员取消和按原请求拆分输出。零命中回读还须验证列数和类型。相关入口见 [Framework 准入测试](../../../../../internal/views/viewquery/server_test.go)、[并发、取消和策略测试](../../../../../internal/views/sqscheduler/segment_scheduler_test.go)、[合批判定测试](../../../../../internal/views/sqscheduler/scheduled_execution_test.go) 与 [QN 原生阶段测试](../../../../../internal/querynodev2/viewquery/scheduled_execution_test.go)。
