# QueryNode 查询预取设计

通过 `common.enableDriverPrefetch`（默认关闭）启用。sealed segment 的 Search 和 Query 可以在计算当前批时预取下一批，前台单独 Pin 当前需要的 cell。

1. **按请求轮转。** 同一原生 Search 或 Query plan 的 segment 和算子共用一条预取队列。worker 每次从轮到的请求取一批 cell，仍有待办就把该请求移到队尾。

2. **算子双缓冲。** 有 I/O 的算子维护两个 buffer，`current` 供计算消费，`next` 准备下一批。buffer 记录 cell 范围和加载状态，数据由 `CacheSlot` 持有。一个预取任务对应一批 cell，reader 可合并同一文件内相邻的读取范围。

3. **前台 Pin 与节点准入。** 命中直接取 pin。同一 cell 的预取仍在调度队列时，前台直接 Pin。后台未获准入的 cell 可以按 demand 重新申请加载。已发出的读按 `(CacheSlot, cid)` 复用。请求取消只撤销自己的提示和等待。

   Storage V2/V3 每个物理读窗口向 QueryNode 的统一控制器申请一个 slot 和临时字节额度。后台拿不到额度时，已派发的窗口收尾，其余由前台按需重试。前台与后台共享 `LoadAdmissionController` 的全部 load slot 和临时内存预算。底层容量已满时，需要发起新加载的前台 Pin 也要等资源释放。

4. **逐 cell 发布。** `Translator` 每构造好一个 cell 就交给 `CacheSlot` 发布。切换 buffer 后，算子可以消费其中已就绪的所需 cell。显式的 `PinCells([A, B])` 仍等 A、B 都就绪。

## 何时触发预取

读取路径已确定、有下一批有效候选、`next` 空闲且查询仍需数据时，提交一次预取。

| 事件 | 动作 |
|---|---|
| 首次确定输入 | 若上游计算期间就知道首批 A，可提前预取 A。若首次取数才知道 A，前台直接 Pin A。开始处理 A 时就提交已知的 B，让读取 B 与计算 A 重叠。 |
| 消费进入下一批 | 从 A 进入 B 时交换两个 buffer，用空出的 buffer 提交 C。同一批内反复取 cell 复用已有任务。I/O 完成只发布数据、归还额度。 |
| 短路、Seek 或候选集变化 | 撤销过期范围，复用重叠的 cell。短路调用 `MoveCursor` 只推进位置。后续有效候选一旦明确，就按新位置补充预取，稀疏读取按已知 offsets 组批。 |

## 何时增大 buffer

按预计字节把完整 cell 组批。对有机会提前预取的批次，前台 Pin 所需 cell 时若确实等了加载，该批只记一次，**下一个尚未提交的 buffer** 增大一档，直到固定上限。没有等待就维持大小。首次取数才获知范围的冷读跳过这次调节。

初始目标复用 `queryNode.segcore.storageV2.cellTargetSizeBytes`（默认 4 MiB），档位为 1、2、4 倍。单个超大 cell 可以独占一批，每批最多检查 256 个候选位置。P99、读放大和峰值内存需用真实对象存储压测。

首版接入 Raw Scan、按 offsets 的 Take、ARRAY 元素过滤、JSON 投影扫描和普通裸向量搜索。单 cell 索引使用请求调度器。显式批量 Pin 及需要同时保留多个数据指针的向量迭代器等待所需的整批 cell。Vortex 使用自身的 reader。滚动窗口销毁前会等已开始的共享读取完成并归还查询 I/O 统计。

## 上游接入

调度层接在 [#56190](https://github.com/milvus-io/milvus/pull/56190) 的按需等待、取消和扫描计量 API 上。显式启用预取且没有 request group 的 Scan 仍执行同步批量预取。

构建时由 FetchContent 在当前固定版本的 milvus-common 上应用 CacheSlot 补丁。已有 translator 继续通过原接口加载。支持逐 cell 发布的 translator 使用独立接口，前台遇到未完成的预取 cell 时按需重试。
