# Node-local scheduling for QueryView Phase 2

A single Search RPC can touch thousands of segments. Limiting the number of RPCs still lets one wide request flood the underlying thread pools. It also makes it hard to tell how much time a request spent waiting for capacity. Each QueryNode (QN) and StreamingNode (SN) runs an `SQScheduler`. All Phase 2 Search and Query requests on that worker share its execution slots. Proxy handles cross-worker reduction and retries. [Requirements and acceptance scenarios](https://github.com/milvus-io/milvus/issues/56134) · [Worker execution](query_execution.md)

## RPC lifecycle

```text
SearchOnView / QueryOnView (unary or streaming)
  |
  +-- Framework admits the RPC
  +-- BeginSQ registers the Search or Query coordinator
  +-- OpenScope waits for the View and MVCC to be readable
  +-- LocalOptimizer selects segments, then Pin retains them
  +-- Release the topology lease
  |
  +-- Use the SQHandle
  |     |
  |     +-- Submit all initial scans together
  |     +-- Dispatch an operator when a slot is available
  |     +-- On completion, enqueue each ready successor under the dispatcher lock
  |     +-- Wake the RPC on final success or the first failure
  |
  +-- Close the handle, return the result and release RPC admission
```

| Component | Responsibility |
| --- | --- |
| RPC service and Framework | The service checks whether the node can serve the request. The shared Framework validates, admits and coordinates Search, Query, their streaming variants, and Statistics. A stream holds its admission slot from before the first `Recv` through the last send until the RPC returns. Streaming Search supports ordinary ANN and Group By. Unary Hybrid Search can include multiple subqueries. |
| Read scope | `SegmentHandleProvider.OpenScope(ctx, ReadScope)` binds the shard, View version, MVCC and segment selection scope. It returns a scope with `Local`, `Pin` and `Release`. Under the topology lease, the RPC goroutine runs the lightweight `LocalOptimizer` and calls `Pin` to acquire independent `PinnedSegments` references. QN can prune sealed segments using primary-key statistics. SN obtains handles from the growing-segment runtime. The provider also validates the scope when the selection is empty. |
| Logical request | `BeginSQ(ctx, SQInput[SQMeta])` registers a Search or Query before its first View wait. Empty selections submit no execution stage. Its subqueries share the handle. The RPC submits its prepared execution once. Its typed future returns the final result or the first error. `Fail(cause)` propagates the first failure to associated work. `Close()` cancels the handle and releases its references, and is safe to call more than once. |
| Scheduler and operators | The scheduler queues work, forms batches, reserves slots and reports completion. Operators in `internal/views/execution` scan, refine, reduce, fetch fields and encode results. The scheduler advances each chain as its dependencies finish. A slot runs a stage only once its inputs are ready. Native Search request preparation, Query preparation and View/MVCC waits precede initial scan submission. |
| Statistics | Statistics shares Framework admission, `OpenScope` and `Pin`. The RPC goroutine reads `RowNum` from the pinned handles without acquiring an SQ handle or scan slot. Phase 1 obtains growing-segment statistics through a separate counting path. |

A Hybrid Search has one independent chain per executable subquery. The last successful visitor of a stage prepares its successor outside the scheduler lock. Once every physical visitor has reported completion, the scheduler enqueues that successor under the lock before returning the slot. A slow scan in one chain leaves siblings eligible for reduction and field retrieval. The final future joins the chains in submission order. The RPC restores skipped and pruned positions and assembles its response.

An ordinary Search scans each segment. For a refine-enabled Search with one pinned segment, the scan worker selects candidates, computes exact distances when the index supports refinement, fills primary keys and exports the result before releasing its slot. With several pinned segments, one worker-local task selects candidates across them and one task per segment finishes refinement and export. When requests share a segment scan, each member follows its own path after the NQ split. One SearchReduce task then merges the hits. Reranking first fetches its inputs and then scores them. When the caller requests output fields, the worker fetches rows from segments with hits. The last successful fetch assembles the fields and encodes the response in its occupied slot. When reduction yields the final hits, the reduce worker encodes the response and collects its storage metadata in the same slot. Reranking followed by zero field reads uses a separate encoding task. A FilterOnly scan can finish as soon as it has the per-segment counts.

Query scans per segment and uses one slot for worker-local reduction. Reduction finishes the response when all fields are available. If field reads are required, the last successful fetch finishes the response in its slot. [Framework](../../../../../internal/views/viewquery/framework.go) · [Search stages](../../../../../internal/views/sqscheduler/search_stages.go) · [Query stages](../../../../../internal/views/sqscheduler/query_stages.go)

`SubmitSearches` accepts prepared plans and pinned reads for ordinary or Hybrid Search. A successful submission transfers the plans and retains a reference to each read set. The caller releases its prepared plans if admission fails. `SubmitQuerySegments` prepares a Query over its pinned reads and returns the final Retrieve result. Execution stages retain their inputs through physical completion, including native drain after cancellation.

Results preserve the requested fields, types, row order and boundaries between query vectors (NQ). If a scan returns zero hits, reduction uses the pinned plan's output fields to construct typed, zero-row columns. That member needs no field fetch. Other members of the same batch still fetch their hits from the corresponding segments. [Dynamic JSON regression tests](../../../../../tests/integration/hellomilvus/json_expr_test.go)

## Admission and execution capacity

| Resource | Configuration and default | Behavior |
| --- | --- | --- |
| In-flight RPCs per worker | `queryNode.scheduler.unsolvedQueueSize = 1024` | All five Phase 2 entry points share the counter. At the limit, admission immediately returns `TooManyRequests`. A nonpositive value disables this limit. A Hybrid Search counts once. Lowering the limit lets admitted RPCs finish. |
| Pending work | One logical task per segment in an initial scan | An admitted RPC can enqueue a batch of any width atomically. The queue has no separate length limit. Unary Hybrid Search prepares all executable subqueries before submitting them with one enqueue timestamp. |
| Execution slots | `queryNode.segcore.cgoPoolSizeRatio = 2.0` | The search execution pool capacity sets the upper bound for SQScheduler. |
| Shared slot cap | `queryView.scheduler.maxExecutionSlots = 0` | A positive integer further limits concurrent CPU and GPU tasks per SQScheduler. Invalid or nonpositive values use the pool capacity. Increasing effective capacity wakes the dispatcher immediately. Lowering it lets running tasks finish. |
| GPU slots | `queryNode.scheduler.maxGpuReadConcurrency = 6` | Vector scans and index-based refinement on GPU-indexed collections occupy one execution slot and one GPU slot. Count-only scans, reduction, reranking and field reads use the shared execution slots. The effective GPU limit is at least one. |

Each QN and SN scheduler applies its own slot limit. In standalone mode the two roles share the process's native query pool. A pure Go reduction occupies only an SQ slot on its own worker.

The scheduler runs a dispatch loop and a cancellation loop. Under one lock, the dispatcher selects the primary task, freezes batch membership, removes the corresponding logical entries and reserves a physical slot. It runs the operator outside the lock and waits for a state change when no eligible slot is available. Context callbacks and queue timers wake the cancellation loop even when the pool is full. When GPU capacity is exhausted, ready CPU work can still use free execution slots. [Dispatch loop](../../../../../internal/views/sqscheduler/scheduler.go) · [Slot accounting](../../../../../internal/views/sqscheduler/execution_slots.go)

### Dispatch order across stages

Each worker assigns an admission rank when a handle's first batch enters the queue. Subqueries and successors keep that rank. The first physical dispatch starts a handle, including participation as an NQ follower. Started handles remain registered across intervals with no runnable work. Logical success, failure or close removes this membership. The independent RPC ownership registry keeps each handle until Close so shutdown still cancels and drains RPCs assembling their outputs.

Under contention, `queryView.scheduler.startedBurst` sets the number of bypasses that make a waiting resource class due for service. Lower values favor earlier first service. Higher values favor finishing started requests. The default is 4. Invalid or nonpositive values fall back to 4. Changes apply to existing queues on the next dispatch decision.

CPU and GPU waiting work have separate bypass counts. Each physical reservation, including an NQ batch, increments each waiting class it bypasses once. First service as a primary or an empty waiting heap resets that class's count. With no eligible started work, the oldest eligible waiting handle runs immediately. Otherwise, only eligible classes that have reached the threshold compete for priority, ordered by their oldest waiting handle's rank.

While a class has ready started work, at most one waiting primary can run between started reservations in that class. If another waiter reaches the threshold before the next such reservation, the class uses its next priority turn for started work and the waiter keeps its bypass count. Emptying the started heap clears this protection. For example, CPU work can keep running while the GPU is full and make a GPU waiter due. After that waiter runs, CPU reservations alone cannot let another GPU waiter take the next GPU slot.

For a protected turn the dispatcher compares started handles within the winning class. For ordinary started turns it compares all eligible started handles. It prefers fewer occupied primary slots, then the least recent service turn, then admission and stage order. First dispatch as a follower establishes the handle's turn, and subsequent follower participation leaves its turn and slot charge alone. With two wide requests this lets the one holding fewer slots catch up as slots return. With one slot, ties rotate between ready handles. An uncontended handle may fill the pool. Each reservation charges the primary until physical completion, even if its RPC has already returned.

### Queue representation and NQ batching

Each resource class has two indexed heaps, one for waiting handles and one for started handles. Each handle has at most one entry per resource class. Its entry points to a FIFO of runnable stages, with a cursor into the pending segments of each stage. A stage of 3,000 segments adds 3,000 logical tasks to queue depth and one stage to the FIFO. Idle handles contribute no heap entries. The NQ index spans both waiting and started work. It suggests compatible members. Only the dispatcher detaches entries and commits one physical reservation for the batch. [Pending queue](../../../../../internal/views/sqscheduler/pending_queue.go)

A search group represents one Search or hybrid subquery. SQScheduler compares FilterOnly, expression caching, the execution MVCC timestamp, effective TTL cutoffs and serialized plan bytes. The collection cutoff comes from the execution request (zero disables it). The entity TTL clock contributes only when the pinned read schema defines a TTL field. A zero clock resolves to the physical part of execution MVCC in microseconds, matching segcore. This applies to both ANN and FilterOnly scans. The pinned segment identity already identifies the collection binding and physical segment. Both workers execute the serialized plan directly. A 64-bit hash finds candidate buckets and an exact comparison resolves collisions. QN and SN apply each request’s partition scope before pinning segments. At dispatch, requests with different partition scopes can share a scan on a common pinned segment. Partition-key predicates in the serialized plan still participate in exact comparison. [QueryView scan signature](../../../../../internal/views/sqscheduler/nq_signature.go)

For each primary scan the dispatcher visits groups in bucket admission order, up to the current maxNQ probe budget. It tries the primary's ordinal in the already sorted pinned read set and, on a miss, binary-searches only groups whose ID range contains the segment. A group can contribute only a pending entry for the same pinned read. For example, searches of {S1,S2}, {S1,S3} and {S2,S3} can share all three scans with different member pairs. The slot executes each scan with private merged placeholders and the primary's borrowed plan. It splits the raw native candidates by member NQ before refinement, Arrow export or reduction. Each slice retains its read snapshot and the features observed on that physical scan. Each worker response aggregates the features of its own segments. Each logical request reduces across its own segments and fetches its own winners. [Segment execution](../../../../../internal/views/execution/view_search.go)

- Iterator V2 vector scans execute separately because segcore requires physical NQ=1. A single-vector strict Group By with group size greater than one also executes separately to preserve its candidate selection and refinement behavior. Other eligible Group By searches share scans and split the candidate rows and group keys at the per-query offsets.
- Searches that run QueryNode function chains execute separately. FilterOnly can share its count because it skips vector search and reranking. When request TopK differs, the same `topKMergeRatio` rule applies to the accumulated group and the incoming member.
- On QN the read identity includes the prepared sealed read state and collection binding. On SN it includes the growing CSegment, CCollection and DataVersion. A missing or different identity excludes the specific segment from the batch.
- `queryNode.grouping.maxNQ` defaults to 64 and caps the total query vectors in a batch. `nqMergeRatio` defaults to 16 and limits total NQ divided by the smallest member NQ. `maxDeadlineMergeGap` defaults to 50 ms. A candidate must agree with the group's primary on deadline presence and fall within the allowed deadline gap. A negative value disables the deadline check. Each member receives its own slice of the results according to its NQ. This batching applies only to Search. [Compatibility checks](../../../../../internal/views/sqscheduler/scheduled_execution.go)

## Queue time budgets, cancellation and cleanup

`queryNode.scheduler.maxQueueWaitRatio` defaults to 0.15. A nonpositive ratio disables the additional queue time budget. `maxQueueWait` defaults to 1 s and applies only when the ratio is enabled. The handle's first initial scan submission starts one budget shared by all its segments and Hybrid subqueries. View and MVCC waits and plan preparation precede submission. The scheduler uses the earliest applicable limit.

- If the RPC has a deadline, multiply its remaining time by `min(maxQueueWaitRatio, 1)`.
- If `maxQueueWait > 0`, also cap the wait at that duration.

If neither limit applies, the request context governs cancellation. For example, with 800 ms remaining, a ratio of 0.25 and a cap of 1 s, the initial scan has a 200 ms queue budget. The first dispatch as a primary ends the budget for the whole handle. Remaining segments, subqueries and later stages may wait for slots under the RPC deadline and caller cancellation. A handle that participates only as an NQ-batched follower keeps its budget until all its initial segments have dispatched. If the budget expires with initial segments still queued, the handle fails with `TooManyRequests`. A shared scan continues for its surviving members.

Caller cancellation, deadline expiry, budget exhaustion, worker shutdown and execution errors preserve their causes. The first subquery or stage failure wakes the final waiter on the handle. A canceled batch member can release its pending entries and finish its subscriptions while physical work continues for surviving members. A failure in the shared scan or split reaches every participating member. After the split, each member prepares and exports its slice under its own context. An export failure reaches only the owning handle. On shutdown the scheduler stops admission and cancels handles. Each RPC coordinator releases its own handle after its last use of stage outputs. Shutdown waits for coordinators and physical workers before tearing down native resources. QN keeps scheduling while Ready views migrate. If migration expires, QN cancels scheduler work before joining the remaining View references. On SN, WAL handoff wakes pending View and segment acquisition and preserves the retriable shutdown cause. View invalidation and Milvus errors use the existing RPC mappings. The client retries retriable View errors under its existing policy and discards partial results from the failed shard attempt when replanning. [Handle and future](../../../../../internal/views/sqscheduler/sq_handle.go) · [Subscriptions and error propagation](../../../../../internal/views/sqscheduler/stage.go) · [Client retries](query_client.md)

The topology lease covers local optimization and pinning. After successful submission the stage owns independent read references. Each scan holds every member's prepared plan and read references until it exits. A physical scan is canceled when its last interested member leaves. Canceling a member can wake its RPC immediately, while native calls retain their inputs until the last physical user exits. In-flight scans therefore keep their original read state across View changes and early returns by the representative RPC. [Pinned read sets](../../../../../internal/views/sqscheduler/read_set.go)

## Observability and verification

`SQInput[T].Payload` and `SQOutput[T].Payload` carry typed data. The output also includes an `Observation`. On success its `QueueDuration` and `ExecutionDuration` sum the observed intervals across every completed stage and subquery. Intervals from parallel segments can overlap, so the sum can exceed the RPC's wall-clock duration.

| Metric suffix | Interpretation |
| --- | --- |
| `view_pending_segments` / `view_active_segments` | Logical tasks waiting and physical slots occupied, respectively. A batch can dispatch several logical tasks into one slot. |
| `view_resident_requests` | Handles between `BeginSQ` and `Close`. Framework admission also covers View acquisition, stream I/O and Statistics. |
| `view_segment_queue_wait_ms` / `view_request_queue_wait_ms` | The first samples each logical task's wait by exit reason, including `dispatched`, `budget_exhausted`, `deadline`, `canceled`, `shutdown` and `failed`. Histogram counts distinguish these outcomes. The second records the longest segment wait in a stage. RPCs rejected at Framework admission never enter either histogram. |
| `view_search_group_probes` | Candidate groups examined per physical Search scan, including misses. Compare with the number of accepted followers (group size minus one). |
| `view_segment_execution_ms` / `search_group_size` / `search_group_nq` | Physical task duration, number of batch members and total NQ, respectively. Fused encoding time belongs to `search_reduce` or the last `fetch_fields` task. A standalone `search_encode` samples encoding after reranking with zero field reads. Each role has its own series. The QN group histograms sample once per legacy request group and once per physical QueryView segment scan. |

### Handle and scheduling metrics

Use the `milvus_querynode_` or `milvus_streamingnode_` prefix and group by `node_id`. The scheduler measures handle time at state transitions under its lock. View acquisition, MVCC waits and preparation precede the first enqueue.

| Metric suffix | Interpretation |
| --- | --- |
| `view_handle_first_dispatch_ms` | Histogram from first enqueue to first dispatch, sampled once per queued handle. Both primaries and NQ followers have `outcome=dispatched`. Earlier exits use `budget_exhausted`, `deadline`, `canceled`, `shutdown` or `failed`. Empty selections contribute no sample. |
| `view_handle_stall_ms` | Histogram of cumulative time after first dispatch with ready work and zero members in flight. Each started handle contributes one sample, including zero, at logical success or failure. A late physical completion during drain adds no sample. |
| `view_ready_handles` | Gauge of each heap's length by `resource=cpu\|gpu` and `state=waiting\|started`. A handle with both kinds of work appears in both heaps and may still have running members. |
| `view_oldest_stall_seconds` | Gauge of the longest ongoing stall among handles ready for each `resource`, or zero. Each scrape measures elapsed time even if dispatch has stopped. |
| `view_scheduler_slots` | Gauges for `state=limit` with `pool=total\|gpu` and for `pool=gpu,state=active`. Use `view_active_segments` for total occupancy. Limits reflect the current pool capacity and configured caps. The total limit also caps GPU concurrency. Occupancy can temporarily exceed a reduced limit. |
| `view_scheduler_dispatch_total` | One count per physical reservation by primary `resource` and `reason`. A started primary uses `started`. A waiting primary uses `waiting_only` when no started work is eligible and `waiting_forced` when the burst threshold gives it priority over eligible started work. |
| `view_request_rejections_total` | One count per request refused by Framework admission (`reason=admission_limit`, including Statistics) or by the extra queue budget (`reason=queue_budget`). A follower with pending scans can exhaust its budget after first dispatch. |

All Hybrid branches and all NQ memberships contribute to the in-flight count. Completing a predecessor and publishing its successor form one transition. For example, a ready reduce stage starts a stall only when the last in-flight member leaves the handle. A dispatch in either resource class ends the stall. First-dispatch and stall histograms describe different populations, so their percentiles cannot be added to obtain a request latency percentile.

To verify dispatch, hold slot counts fixed and compare a single wide request with a mix of wide and narrow requests. With the pool full, exercise cancellation and expiry both before dispatch and after partial dispatch. Substituting the queue policy should preserve results and resource ownership. Check NQ batching with equal and different read states, cancel a member, and verify that each caller receives its own results. For zero hits, verify the column count and types. [Framework admission tests](../../../../../internal/views/viewquery/server_test.go) · [Concurrency, cancellation and policy tests](../../../../../internal/views/sqscheduler/scheduler_test.go) · [Batch compatibility tests](../../../../../internal/views/sqscheduler/scheduled_execution_test.go) · [QN native stage tests](../../../../../internal/querynodev2/viewquery/scheduled_execution_test.go)
