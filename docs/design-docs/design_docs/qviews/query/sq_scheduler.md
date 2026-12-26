# Node-local scheduling for QueryView Phase 2

A single Search RPC can touch thousands of segments. Limiting the number of RPCs still lets one wide request flood the underlying thread pools. It also makes it hard to tell how much time a request spent waiting for capacity. Each QueryNode (QN) and StreamingNode (SN) runs an `SQScheduler`. All Phase 2 Search and Query requests on that worker share its execution slots. Proxy handles cross-worker reduction and retries. [Requirements and acceptance scenarios](https://github.com/milvus-io/milvus/issues/56134) · [Worker execution](query_execution.md)

## RPC lifecycle

```text
SearchOnView / QueryOnView (unary or streaming)
  |
  +-- Framework admits the RPC
  +-- BeginSQ registers the Search or Query handle
  +-- OpenScope waits for the View and MVCC to be readable
  +-- LocalOptimizer selects segments, then Pin retains them
  +-- Release the topology lease
  |
  +-- Use the SQHandle
  |     |
  |     +-- Submit all initial scans together
  |     +-- Dispatch an operator when a slot is available
  |     +-- Poll the claimed work and continue locally when possible
  |     +-- Wake the RPC on final success or the first failure
  |
  +-- Close the handle, return the result and release RPC admission
```

| Component | Responsibility |
| --- | --- |
| RPC service and Framework | The service checks whether the node can serve the request. The shared Framework validates, admits and coordinates Search, Query, their streaming variants, and Statistics. A stream holds its admission slot from before the first `Recv` through the last send until the RPC returns. Streaming Search supports ordinary ANN and Group By. Unary Hybrid Search can include multiple subqueries. |
| Read scope | `SegmentHandleProvider.OpenScope(ctx, ReadScope)` binds the shard, View version, MVCC and segment selection scope. It returns a scope with `Local`, `Pin` and `Release`. Under the topology lease, the RPC goroutine runs the lightweight `LocalOptimizer` and calls `Pin` to acquire independent `PinnedSegments` references. QN can prune sealed segments using primary-key statistics. SN obtains handles from the growing-segment runtime. The provider also validates the scope when the selection is empty. |
| Logical request | `BeginSQ(ctx, SQInput[SQMeta])` registers a Search or Query before its first View wait. Empty selections submit no execution stage. Its subqueries share the handle. The RPC submits its prepared execution once. Its typed future returns the final result or the first error. `Fail(cause)` propagates the first failure to associated work. `Close()` cancels the handle and releases its references, and is safe to call more than once. |
| Scheduler and operators | The scheduler queues work, forms batches, reserves slots and reports completion. Operators in `internal/views/execution` scan, refine, reduce, fetch fields and encode results. The handle advances each chain as its dependencies finish. A slot runs a stage only once its inputs are ready. Native Search request preparation, Query preparation and View/MVCC waits precede initial scan submission. |
| Statistics | Statistics shares Framework admission, `OpenScope` and `Pin`. The RPC goroutine reads `RowNum` from the pinned handles without acquiring an SQ handle or scan slot. Phase 1 obtains growing-segment statistics through a separate counting path. |

A Hybrid Search has one independent chain per executable subquery. The last successful visitor of a stage prepares its successor outside the scheduler lock. Once every physical visitor has reported completion, the handle transfers the chain to the successor. A slow scan in one chain leaves siblings eligible for reduction and field retrieval. The final future joins the chains in submission order. The RPC restores skipped and pruned positions and assembles its response.

`SubmitSearches` accepts prepared plans and pinned reads for ordinary or Hybrid Search. A successful submission transfers the plans and retains a reference to each read set. The caller releases its prepared plans if admission fails. `SubmitQuerySegments` prepares a Query over its pinned reads and returns the final Retrieve result. Execution stages retain their inputs through physical completion, including native drain after cancellation.

Results preserve the requested fields, types, row order and boundaries between query vectors (NQ). If a scan returns zero hits, reduction uses the pinned plan's output fields to construct typed, zero-row columns. That member needs no field fetch. Other members of the same batch still fetch their hits from the corresponding segments. [Dynamic JSON regression tests](../../../../../tests/integration/hellomilvus/json_expr_test.go)

### Execution stages

Each Search subquery or Query runs a chain of stages. The dispatcher reserves one SQ slot per physical task, including Go-only work. Native threads are accounted for separately. After an NQ split, each member advances independently.

| Path | Stage | Logical tasks | Work |
| --- | --- | --- | --- |
| Search | `search` | One per pinned segment | Scan and export candidates unless multi-segment refinement defers export. Single-segment refinement runs here. FilterOnly ends with counts. |
| Search | `refine_selection` | One | Select candidates across segments for multi-segment refinement. |
| Search | `local_refine` | One per pinned segment | Compute exact distances where supported, fill primary keys and export results. |
| Search | `search_reduce` | One | Merge segment hits into worker-local TopK. |
| Search | `rerank_inputs` | One per segment with input rows | Read fields needed by the L1 reranker. |
| Search | `rerank` | One | Apply the L1 function chain to reduced hits. |
| Query | `query` | One per pinned segment | Retrieve matching rows or offsets. |
| Query | `query_reduce` | One | Merge segment results and select output rows. |
| Both | `fetch_fields` | One per segment with output rows to read | Read selected fields. The last successful fetch assembles and finishes the response. |

Both paths skip optional stages when their work is unnecessary. The worker that produces the final result finishes the response in its slot. Search encodes the result and collects storage metadata during reduction, reranking or the last field fetch. [Framework](../../../../../internal/views/viewquery/framework.go) · [Search stages](../../../../../internal/views/sqscheduler/search_stages.go) · [Query stages](../../../../../internal/views/sqscheduler/query_stages.go)

### Worker loop and ownership

Each worker calls [SQHandle.Poll](../../../../../internal/views/sqscheduler/poll.go) with an exclusive claim on a task. Several workers can poll distinct tasks of one handle concurrently. A poll executes one operator and returns a scheduling decision. The handle publishes the logical result or first error once through its future.

| Decision | Worker action |
| --- | --- |
| `PollStop` | Return the slot. Sibling tasks may still be running, or the next task may need unavailable capacity. |
| `PollContinue` | Run the next claimed task on this worker. It may be another segment, another branch or a successor such as `search_reduce`. |
| `PollRequestSchedule` | Keep one claim and wake the dispatcher for newly published parallel work. |

A worker first tries to claim one ready successor inline under the scheduler lock. The primary member has first choice. A follower may inherit the slot only if the primary has no eligible pending work. A GPU scan releases its GPU slot before CPU reduction. A CPU stage that needs a busy GPU queues its successor.

Without an inline successor, the worker picks the global eligible queue head, even if another handle owns it. It uses the dispatcher's NQ matching and expiry checks and retries if cancellation invalidates the selection. The worker retires the old claims after the handoff so uninterrupted service incurs no handle wait. It yields when no eligible work remains, capacity has shrunk below the required level or the scheduler has closed.

Only the last return from a stage publishes its successor. Any tasks left after the local claim remain available to other workers. A handle enters a resource heap only when its list of ready stages for that class changes from empty to nonempty. Concurrent polls remove claims from that same list under the lock, so they cannot dispatch a task twice or insert duplicate heap entries.

### Progress and shutdown

- With one execution slot, a worker can keep polling across handles. A lone handle can drain all its runnable segments and branches without waking a second worker. Workers never wait for siblings or capacity while holding a slot.
- The dispatcher checks eligibility under the same lock used for publication and slot accounting. Submission, extra ready tasks, slot release, GPU-to-CPU handoff and capacity changes wake it to check again.
- Only the RPC waits on the future. On shutdown, the scheduler stops admission, cancels handles and wakes the dispatcher before unlocking and joining workers. Each RPC must close its handle. Close releases finished branches outside the lock. If a physical task outlives its handle, shutdown also joins its deferred provider cleanup. A slow cleanup cannot hold a slot needed by a surviving NQ member.

[Progress and handoff tests](../../../../../internal/views/sqscheduler/poll_test.go) · [Merged scans and cleanup](../../../../../internal/views/sqscheduler/nq_merge_index_test.go)

## Admission and execution capacity

| Resource | Configuration and default | Behavior |
| --- | --- | --- |
| In-flight RPCs per worker | `queryNode.scheduler.unsolvedQueueSize = 1024` | All five Phase 2 entry points share the counter. At the limit, admission immediately returns `TooManyRequests`. A nonpositive value disables this limit. A Hybrid Search counts once. Lowering the limit lets admitted RPCs finish. |
| Pending work | One logical task per segment in an initial scan | An admitted RPC can enqueue a batch of any width atomically. The queue has no separate length limit. Unary Hybrid Search prepares all executable subqueries before submitting them with one enqueue timestamp. |
| Execution slots | `queryNode.search.poolSizeFactor = auto` | The scheduler, Go SQPool and C++ search executor share the same size. A numeric factor sets workers per CPU, rounded up. Invalid factors and sizes over 1,024 use the default, capped at 1,024. Increasing capacity wakes the dispatcher. Decreasing it allows in-flight work to finish. |
| GPU slots | `queryNode.scheduler.maxGpuReadConcurrency = 6` | Vector scans and index-based refinement on GPU-indexed collections occupy one execution slot and one GPU slot. Count-only scans, reduction, reranking and field reads use the shared execution slots. The effective GPU limit is at least one. |

The shared CGO call limit takes the search pool size once when the CGO
future wrapper initializes. Resizing search workers leaves this limit
unchanged, including for load submissions and future cleanup.

The C++ search fanout and driver prefetch pools have their own factors,
`queryNode.segcore.search.fanoutPoolSizeFactor` and
`queryNode.segcore.search.prefetchPoolSizeFactor`. Both default to 2 workers
per CPU. Resizing either pool leaves execution slots unchanged.

With `auto`, search and prefetch independently use the old settings. Milvus
truncates `CPU × queryNode.scheduler.maxReadConcurrentRatio` (default 1),
clamps it to the range 1 through `100 × CPU`, then multiplies by
`queryNode.segcore.cgoPoolSizeRatio` (default 2) and rounds up. Fanout in
`auto` mode uses `queryNode.segcore.searchFanoutPoolSizeRatio` and rounds
to the nearest worker. Setting a numeric factor overrides the old settings
for that pool alone. Switching back to `auto` restores the old settings.

Each QN and SN scheduler applies its own slot limit. In standalone mode the two roles share the process's native query pool. A pure Go reduction occupies only an SQ slot on its own worker.

Consider a worker with two slots and only CPU work. A five-segment Search A occupies both slots and leaves three CPU scans pending. A single-segment CPU Query B arrives. The most recent wide CPU dispatch allows B to take the next available slot ahead of A's remaining scans. If another single-segment CPU Query arrives behind B, A gets the next queued claim before that Query. Tasks already running keep their slots. If both run longer than B's queue budget, B can still expire before its first claim.

The scheduler runs a dispatch loop and a cancellation loop. Under one lock, the dispatcher selects the primary task, freezes batch membership, removes the corresponding logical entries and reserves a physical slot. It runs the operator outside the lock and waits for a state change when no eligible slot is available. Context callbacks and queue timers wake the cancellation loop even when the pool is full. When GPU capacity is exhausted, ready CPU work can still use free execution slots. [Dispatch loop](../../../../../internal/views/sqscheduler/scheduler.go) · [Slot accounting](../../../../../internal/views/sqscheduler/execution_slots.go)

### Dispatch order and NQ batching

At submission the scheduler counts the initial logical tasks across all branches, including both CPU and GPU scans. A handle is **narrow** if this count fits within the worker's total execution capacity at that moment. Otherwise it is **wide**. Capacity is at least one and uses the same rounded-up pool size as slot reservation. The number of free slots and the GPU limit affect eligibility only. The handle keeps its class and submission rank through later stages and capacity changes.

The [pending queue](../../../../../internal/views/sqscheduler/pending_queue.go) has four indexed heaps, one CPU and one GPU heap for each class. A handle has at most one entry per resource type. Ready stages within a lane run in FIFO order, and a cursor tracks the next unclaimed task. A stage with 3,000 pending scans therefore adds one heap entry. Each heap orders handles by submission rank.

The dispatcher and workers continuing from the queue use separate narrow-yield allowances for CPU and GPU work. The resource of the queued primary task determines which allowance applies, even when a handle has both CPU and GPU stages.

1. Choose the resource first. Compare the oldest CPU submission rank across both CPU heaps with the oldest GPU rank across both GPU heaps. Ignore GPU work when no GPU slot is available. The lower rank wins, with CPU first when the same handle heads both resources.
2. Apply the 1:1 yield only within the winning resource. Its oldest handle runs unless it is a started wide handle with an available yield and a later narrow handle waiting on that same resource. In that case the oldest narrow handle on the resource runs instead. A CPU request can yield only to CPU work, and a GPU request only to GPU work.
3. A queued wide primary sets its resource's allowance to one. A narrow primary spends it only when it actually passes an older, started wide head on that resource. Ordinary FIFO claims by narrow handles and inline successors leave both allowances unchanged.

For example, suppose a started wide GPU handle has rank 1, a CPU handle has rank 2 and a narrow GPU handle has rank 3. With a GPU slot and a GPU yield available, rank 1 wins the resource comparison and rank 3 takes the GPU turn. If rank 1 remains eligible, it takes the next queued claim before rank 2. The scheduler never compares the replacement's rank against the other resource again for that turn.

For each resource, a continuously eligible wide head competing with later narrow requests gets at least every other queued primary claim on that resource. CPU field reads cannot replenish or consume a GPU yield between two GPU scans. On a single slot, a narrow scan can inherit the slot for reduction and fetch before the wide request takes another queued turn. Wide handles retain FIFO order within each resource, and waiting handles keep their first-claim budgets until they receive service.

Multiple slots can overlap visits, and completion order can differ from dispatch order. The 1:1 bound counts queued primary claims within a resource. Competition for shared slots, inline stages, unavailable GPU capacity and non-preemptible visits can extend wall-clock wait.

Under the scheduler lock, `nqMergeIndex` finds compatible pending scans across classes. A merged dispatch marks every member as started. Only the primary determines the yield allowance. A follower with initial scans still pending can retain its queue timer after starting. Poll executes the shared scan and split outside the lock. Each member advances its own branch.

A search group represents one Search or hybrid subquery. SQScheduler compares FilterOnly, expression caching, the consistency level, the execution MVCC timestamp, effective TTL cutoffs and serialized plan bytes. The consistency level decides whether the text index of a growing segment may lag behind the rows that the scan sees. The collection cutoff comes from the execution request (zero disables it). The entity TTL clock contributes only when the pinned read schema defines a TTL field. A zero clock resolves to the physical part of execution MVCC in microseconds, matching segcore. This applies to both ANN and FilterOnly scans. The pinned segment identity already identifies the collection binding and physical segment. Both workers execute the serialized plan directly. A 64-bit hash finds candidate buckets and an exact comparison resolves collisions. QN and SN apply each request’s partition scope before pinning segments. At dispatch, requests with different partition scopes can share a scan on a common pinned segment. Partition-key predicates in the serialized plan still participate in exact comparison. [QueryView scan signature](../../../../../internal/views/sqscheduler/nq_signature.go)

For each primary scan the dispatcher visits groups in bucket admission order, up to the current maxNQ probe budget. It tries the primary's ordinal in the already sorted pinned read set and, on a miss, binary-searches only groups whose ID range contains the segment. A group can contribute only a pending entry for the same pinned read. For example, searches of {S1,S2}, {S1,S3} and {S2,S3} can share all three scans with different member pairs. The slot executes each scan with private merged placeholders and the primary's borrowed plan. It splits the raw native candidates by member NQ before refinement, Arrow export or reduction. Each slice retains its read snapshot and the features observed on that physical scan. Each worker response aggregates the features of its own segments. Each logical request reduces across its own segments and fetches its own winners. [Segment execution](../../../../../internal/views/execution/view_search.go)

- Iterator V2 vector scans execute separately because segcore requires physical NQ=1. A single-vector strict Group By with group size greater than one also executes separately to preserve its candidate selection and refinement behavior. Other eligible Group By searches share scans and split the candidate rows and group keys at the per-query offsets.
- Searches that run QueryNode function chains execute separately. FilterOnly can share its count because it skips vector search and reranking. When request TopK differs, the same `topKMergeRatio` rule applies to the accumulated group and the incoming member.
- On QN the read identity includes the prepared sealed read state and collection binding. On SN it includes the growing CSegment, CCollection and DataVersion. A missing or different identity excludes the specific segment from the batch.
- `queryNode.grouping.maxNQ` defaults to 64 and caps the total query vectors in a batch. `nqMergeRatio` defaults to 16 and limits total NQ divided by the smallest member NQ. `maxDeadlineMergeGap` defaults to 50 ms. A candidate must agree with the group's primary on deadline presence and fall within the allowed deadline gap. A negative value disables the deadline check. Each member receives its own slice of the results according to its NQ. This batching applies only to Search. [Compatibility checks](../../../../../internal/views/sqscheduler/scheduled_execution.go)

## Queue time budgets, cancellation and cleanup

When Phase 2 RPC admission is full, the Framework asks the scheduler to clean up handles still waiting for their first claim. It removes canceled and expired handles and returns `DeadlineExceeded` to those within `queryNode.scheduler.scheduleReadPolicy.taskDeadlineAdvance` of their RPC deadline (default 50 ms). A zero advance preserves the actual deadline. Cleanup scans are spaced by `taskCleanupInterval` (default 1 ms, zero allows every attempt). Requests preparing reads, already running or sending results retain their RPC slots. Admission rechecks capacity after cleanup and refuses the incoming RPC if the limit still holds.

`queryNode.scheduler.maxQueueWaitRatio` defaults to 0.15. A nonpositive ratio disables the additional queue time budget. `maxQueueWait` defaults to 1 s and applies only when the ratio is enabled. The handle's first initial scan submission starts one budget shared by all its segments and Hybrid subqueries. View and MVCC waits and plan preparation precede submission. The scheduler uses the earliest applicable limit.

- If the RPC has a deadline, multiply its remaining time by `min(maxQueueWaitRatio, 1)`.
- If `maxQueueWait > 0`, also cap the wait at that duration.

While two Views race, each mirror fanout, including filter and ANN calls,
stores the foreground deadline as a local context value. Local workers read
it directly. For unary SearchOnView and QueryOnView on QN and SN, the gRPC
picker converts it to remaining time on each successful connection pick.
This deducts request preparation, connection waits and retry backoff. The
relative `milvus-query-queue-timeout-ns` avoids cross-node clock skew and
is zero when expired. Transit time after the pick is unaccounted for. `BeginSQ`
records the earlier of that deadline and the RPC deadline before View waits.
The scheduler applies the ratio at first submission. The hint affects only
queue admission. It leaves cancellation, execution and NQ batching deadlines
unchanged. After the source wins, subsequent background fanouts omit the hint
and Proxy bounds warmup using the timeout supplied by SN.

Before publishing the initial scans, the scheduler refuses a submission with `TooManyRequests` if sustained wait exceeds half of its budget. Four admission queues match the dispatch classes. Narrow CPU, narrow GPU, wide CPU and wide GPU each track their own first-claim waiters in submission order and keep separate wait samples. A handle with any nonempty CPU branch uses its width class's CPU queue, even if it also has GPU work. Only handles with exclusively GPU work use a GPU queue.

Within each queue, the estimate is the minimum of the current head's wait and the shortest wait to first claim observed over `queryNode.scheduler.queueWaitSustainWindow` (default 100 ms). A monotonic deque maintains this minimum in amortized constant time. An empty queue contributes zero at the start of a burst. With no recent observations or a zero window, only that queue's head counts. Fast narrow claims cannot mask a wide backlog, and a stalled wide head cannot trigger early refusal of a narrow request.

Each handle contributes one dispatch sample, including a first claim in a merged scan. Extra segments of running handles and later stage waits do not enter this estimate. Disabling the queue budget also disables early refusal. RPC capacity and cancellation still apply.

If neither limit applies, the request context governs cancellation. For example, with 800 ms remaining, a ratio of 0.25 and a cap of 1 s, the initial scan has a 200 ms queue budget. The first primary claim ends the budget for the whole handle. This includes a merged follower taking over the worker for its own successor. The worker checks expiry before installing that successor and clears the budget when it claims the slot. Remaining segments, subqueries and later stages may wait for slots under the RPC deadline and caller cancellation. A handle that participates only as an NQ-batched follower keeps its budget until all its initial segments have dispatched. If the budget expires with initial segments still queued, the handle fails with `TooManyRequests`. A shared scan continues for its surviving members.

Caller cancellation, deadline expiry, budget exhaustion, worker shutdown and execution errors preserve their causes. Failure of a subquery or stage wakes waiters on the same handle. A canceled batch member can release its pending entries and complete its future while physical work continues for surviving members. A failure in the shared scan or split reaches every participating member. After the split, each member prepares and exports its slice under its own context. An export failure reaches only the owning handle. On shutdown the scheduler stops admission and cancels handles. Each RPC coordinator releases its own handle after its last use of stage outputs. Shutdown waits for coordinators and physical workers before tearing down native resources. QN keeps scheduling while Ready views migrate. If migration expires, QN cancels scheduler work before joining the remaining View references. On SN, WAL handoff wakes pending View and segment acquisition and preserves the retriable shutdown cause. View invalidation and Milvus errors use the existing RPC mappings. The client retries retriable View errors under its existing policy and discards partial results from the failed shard attempt when replanning. [Handle and future](../../../../../internal/views/sqscheduler/sq_handle.go) · [Stage transitions](../../../../../internal/views/sqscheduler/stage.go) · [Client retries](query_client.md)

The topology lease covers local optimization and pinning. After successful submission the stage owns independent read references. Each scan holds every member's prepared plan and read references until it exits. A physical scan is canceled when its last interested member leaves. Canceling a member can wake its RPC immediately, while native calls retain their inputs until the last physical user exits. In-flight scans therefore keep their original read state across View changes and early returns by the representative RPC. [Pinned read sets](../../../../../internal/views/sqscheduler/read_set.go)

## Observability and verification

`SQInput[T].Payload` and `SQOutput[T].Payload` carry request and result data. The output also includes an `Observation`. Its `HandleQueueDuration` counts wall time from submission to logical completion or cancellation during which no task of the handle held an SQ slot. A shared scan counts for every member. Inline handoffs keep the clock paused. If all workers leave and work remains, the clock resumes until the next claim. View preparation precedes this interval. This measurement leaves the initial queue budget unchanged.

`QueueDuration` and `ExecutionDuration` sum the queue and execution intervals across individual tasks. Intervals from parallel segments can overlap, so the sum can exceed the RPC's wall-clock duration.

| Metric suffix | Interpretation |
| --- | --- |
| `view_pending_segments` / `view_active_segments` | Logical tasks waiting and physical slots occupied, respectively. A batch can dispatch several logical tasks into one slot. |
| `view_resident_requests` | Handles between `BeginSQ` and `Close`. Framework admission also covers View acquisition, stream I/O and Statistics. |
| `view_segment_queue_wait_ms` / `view_request_queue_wait_ms` | Inline tasks contribute zero wait. The first histogram samples each logical task's wait by exit reason, including `dispatched`, `budget_exhausted`, `deadline`, `canceled`, `shutdown` and `failed`. Histogram counts distinguish these outcomes. The second records the longest segment wait in a stage. RPCs rejected at Framework admission never enter either histogram. |
| `view_search_group_probes` | Candidate groups examined per physical Search scan, including misses. Compare with the number of accepted followers (group size minus one). |
| `view_segment_execution_ms` / `search_group_size` / `search_group_nq` | Physical task duration, number of batch members and total NQ, respectively. Each role has its own series. The QN group histograms sample once per physical QueryView segment scan. |

To verify dispatch, hold slot counts fixed and compare a single wide request with a mix of wide and narrow requests. With the pool full, exercise cancellation and expiry both before dispatch and after partial dispatch. Substituting the queue policy should preserve results and resource ownership. Check NQ batching with equal and different read states, cancel a member, and verify that each caller receives its own results. For zero hits, verify the column count and types. [Framework admission tests](../../../../../internal/views/viewquery/server_test.go) · [Concurrency, cancellation and policy tests](../../../../../internal/views/sqscheduler/scheduler_test.go) · [Batch compatibility tests](../../../../../internal/views/sqscheduler/scheduled_execution_test.go) · [QN native stage tests](../../../../../internal/querynodev2/qnview/scheduled_execution_test.go)
