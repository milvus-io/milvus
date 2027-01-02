# Physical load scheduling at QueryNode

## Scope

QueryNode separates physical segment preparation from execution so NodeScheduler
workers can return after preparing a load plan. A node owns one
PhysicalLoadScheduler. It orders prepared work and performs resource admission.
The shared LoadPool executes admitted work. This change does not establish a
measured throughput or latency improvement.

The QV loader combines native and companion costs in one estimate. The pacer
owns each reservation independently of the native plan lifetime.

| Control | Role in scheduling |
| --- | --- |
| `queryNode.load.scheduler.maxPendingPlans` | Plans being prepared or waiting to start execution. Unlimited by default. |
| `queryNode.load.poolSizeFactor` | Concurrent admissions and executions sharing Go LoadPool slots. It also sizes the C++ LoadCPUExecutor. |
| `queryNode.load.pacer.maxInflightRatio` | Static ceiling for estimated added bytes of provisional and admitted loads. Defaults to `0` (no byte limit). |
| `queryNode.load.pacer.initialInflightRatio` | Starting target for dynamic control as a fraction of QueryNode memory. Defaults to `0.4` (40%). |
| `queryNode.load.pacer.dynamicInflightMode` | [Dynamic inflight limit](#dynamic-inflight-limit) under sustained native queue pressure. Defaults to `disabled`. |
| Pacer's `reserved` | Memory and disk demand of admitted loads, including capped shared overhead. The pacer combines this with measured usage for resource checks. |

## Execution and ownership

```text
QV demand update
  -> SegmentResourceManager updates bindings of the shared segmentResource
  -> NodeScheduler queues a segment reconcile
     NodeScheduler worker:
       -> reuse/publish compatible reads, or select one binding needing preparation
       -> TryPrepare: check the current limit and acquire a preparation permit
          no permit: retain demand and wait for a release notification
       -> fetch LoadInfo metadata if needed while holding the permit
       -> open manifest, retain collection/base/read references
       -> create the segment/private read and prepare its C++ LoadPlan
       -> release the temporary source read reference, if any
       -> submit the prepared object; return from reconcile

PhysicalLoadScheduler dispatch goroutine:
  -> select an eligible prepared task
  -> try to reserve execution capacity on the shared LoadPool
     full: leave the task queued and wait for notification
  -> call Admit (skip the pacer for a zero estimate)
     retryable refusal: return the slot and retry the same plan within policy
     failure/cancellation without admission: return the slot and queue cleanup
     cancellation after admission: finish independently before releasing the slot
  -> transfer task and execution slot to LoadPool

LoadPool worker:
  -> execute the same prepared plan
  -> join companion work if started
  -> close prepared plan and unpublished failure objects
  -> complete: publish result or destroy an obsolete result; release manager refs
  -> release resource admission if held
  -> finish task and return execution capacity
```

SegmentResourceManager permits only one outstanding physical preparation per
segmentResource incarnation. Compatible bindings may share its result and raise
or lower its queued priority. An incompatible demand remains pending until that
attempt finishes. While a replacement view prepares its dependencies, it can
retain work if the schema, load version and nonzero manifest match and the
load covers its delete frontier. It cannot publish the read or inherit a load failure until its own
dependencies are ready. A closing incarnation cannot publish into its replacement.

Each preparation permit covers at most one metadata request. Bindings without
a manifest version may share a fresh snapshot if they were waiting when the
request started. A later unversioned binding needs its own request and returns
to NodeScheduler for another turn. If no remaining binding can use a pending
response, the manager cancels its wait and discards the result. If the segment
is missing or the response identifies the wrong segment, only original
consumers that still need the response fail. This excludes later arrivals,
bindings in backoff and reads that caught up during the RPC.
On a transient fetch or physical load failure, the
consumers of that operation retry together at the latest of their backoff
deadlines. The manager rejects older manifests and earlier replay cursors
within a manifest. Otherwise a response can serve some bindings immediately
while others wait for a newer revision or a later cursor.
Once a binding needs fresh metadata, another attempt using the old snapshot
can still satisfy it but cannot push its refresh deadline back on failure.

A new base and its initial ReadState share one task and one admission decision.
When the plan skips PK preparation, the worker calls native execution directly.

| Task | Execution order on the LoadPool worker |
| --- | --- |
| New sealed base (non-L0) | Initialize lazy and virtual PK candidates inline. Read eager or source-table PK stats in parallel while the worker executes the sealed plan, validates fields and replays deltas. Join any stats read before finalizing the base and pinning its initial read. |
| New L0 base | Prepare PK synchronously, replay deltas, then execute and validate the private read plan. Finalize the base and transfer the read. |
| Existing base | Reuse PK and delete state. Execute and validate the incremental plan and transfer the private read. |

### Who owns a load

QueryNode wires the shared loader and LoadPool into the QV services.
`qnview` selects a binding and retains the base, collection and manifest
through cleanup. It releases its temporary reference to the source read
when `PrepareLoad` returns.
`qvresource` translates the QV request into a call to
`segmentload.Loader.PrepareBase` or `PrepareRead`. It owns any new segment
until it can return the base and read together.

Each task holds one `*segmentload.Plan`. The scheduler in `segmentload/scheduler`
can retry `Admit` on that plan before dispatching it once. `Execute` coordinates
PK work, delta replay and native loading. The plan keeps the C++ load plan and
its segment pin or private read together in `segments.NativeLoad`.

After loading and any required finalization, `qvresource` calls `TakeReadState`
once to pin the first sealed read or take the validated private read.
`Close` releases the native plan before releasing its pin or any untaken read.
On failure, `qvresource` can then release the unpublished segment. On success,
`qnview` reports readiness after the read is available and transform catchup
has completed.

`NewSegment` calls CGo directly during preparation. The LoadPool worker
issues native calls and replays deltas on its locked OS thread without
waiting for a second pool slot. For asynchronous calls, C++ dispatches work
to its executors and the Go worker waits for the native future.

## Scheduling and backpressure

QueryNode reads `queryNode.load.scheduler.maxPendingPlans` on each `TryPrepare` call.
The default `-1` allows unlimited pending plans. Operators can set a limit of
1 to 65536 at runtime to control the number of plans retaining metadata,
manifests and segment references while waiting for execution. Invalid settings
fall back to `-1`.

Each permit counts from before the metadata fetch until the worker enters
the execution closure, including time in the pool preHandler. If execution
never starts, the permit counts through cleanup. Lowering the limit preserves
existing work and blocks new permits until the pending count falls below it.
When a returned permit opens capacity, the scheduler wakes one waiting
segmentResource to retry through NodeScheduler. It uses the selected binding's
priority, breaking ties by arrival order. Reconciliation updates a queued
waiter's priority in place, preserving its age. Every ninth notification goes to
the oldest waiter. A notification grants no permit. If the resource closes
or no longer needs preparation, the scheduler
passes the notification on while capacity remains. A one-second check also
detects increases to the configured limit.
Waiting for capacity does not advance a binding's failure backoff.

PhysicalLoadScheduler counts tasks in admission and execution against one
node-wide Go LoadPool limit. The scheduler owns the only submission path.
The underlying ants pool has no separate limit, so dispatch can start the
next task while ants recycles the previous worker. A worker returns capacity
after cleanup. If the worker never starts, the scheduler observes the failed
Future and returns capacity itself.

| Pool | Thread name or prefix | Sizing parameter |
| --- | --- | --- |
| Go LoadPool | `CGO_LOAD` | `queryNode.load.poolSizeFactor` |
| C++ LoadCPUExecutor | `SEGC_LOAD_` | `queryNode.load.poolSizeFactor` |
| C++ storage AsyncLoadExecutor | `SEGC_ALOAD_` | `queryNode.segcore.load.executorPoolSizeFactor` |

Go LoadPool and C++ LoadCPUExecutor share `queryNode.load.poolSizeFactor`.
The default `auto` follows `common.threadCoreCoefficient.middlePriority`,
which defaults to 5 workers per CPU. A numeric load factor overrides that
setting for both load pools. Each pool uses `ceil(CPU count × factor)`.
Switching back to `auto` restores the current MIDDLE factor.

All three pools accept fractional factors. Invalid or non-positive values
and requests above 1,024 workers fall back to the pool's default factor,
capped at 1,024 workers. On 128 CPUs, `poolSizeFactor=100` makes Go LoadPool
and C++ LoadCPUExecutor fall back to 640 workers each. AsyncLoadExecutor
keeps its separate default of 256 workers. There is no combined thread
budget. Go LoadPool workers lock their OS threads, so leave room for other QueryNode pools.

Native preparation and execution share LoadCPUExecutor. Running executions
can occupy all workers and delay preparation. A continuous backlog of HIGH
preparations can also delay NORMAL executions that already hold Go slots and
resource reservations. Go queue fairness applies only before dispatch.

The storage AsyncLoadExecutor independently uses
`ceil(CPU count × queryNode.segcore.load.executorPoolSizeFactor)` and defaults
to 2 workers per CPU. To keep 4 workers on a 64-CPU node, replace the old
`queryNode.segcore.load.executorThreads=4` with
`queryNode.segcore.load.executorPoolSizeFactor=0.0625`. With only the old
setting, QueryNode warns at startup and requests 128 workers on that node.

The loader estimates private buffers once during preparation and samples
the shared read limit when it checks capacity. Configuration changes do
not invalidate prepared plans or existing reservations. Changing worker
counts or writer buffer sizes while a plan waits or runs can make its
estimate too low or too high. For example, with the local I/O pool disabled,
increasing the async executor size can let more mmap writers run concurrently.

Resizing the Go LoadPool or releasing a slot wakes the dispatcher. Shrinking
the pool preserves admitted and admitting tasks and blocks new reservations
until capacity is available. A plan with zero estimated added bytes, peak
costs, shared overhead and GPU demand still needs an execution slot.
`Plan.Admit` succeeds without calling the pacer or creating a reservation.

Larger `preparation_priority` values run first. Equal priorities preserve enqueue
order. After eight priority attempts, the oldest eligible task gets a turn.
The ready queue indexes each task by priority and by sequence so both choices
can read the first task without scanning the queue.
Refused attempts count toward this rotation. Each delayed retry takes a new position
behind waiting peers while queue timing retains the original submission time.
Priority changes during admission apply to the next retry.
The dispatcher moves expired retries into the ready queue in batches of
128, releasing the lock between batches. It finishes moving all due retries
before choosing the next task.
Running loads are not preempted.

The dispatcher tries to reserve cache quota once per admission. The cache can
evict entries synchronously during that call. If quota is still unavailable,
the dispatcher releases the execution slot and schedules a retry without
joining the cache's wait queue. Cancellation and priority changes use short
locks. One cleanup worker drains tasks without reservations. A task canceled
after admission but before worker startup runs cleanup independently while
holding its execution slot. This bounds concurrency and keeps unrelated queued
cancellations from delaying its release. Running tasks finish on LoadPool workers.

NodeScheduler's existing negative-priority 50%/75% worker capacity bands now
constrain preparation, not the asynchronous physical executions. A burst of
low-priority admitted loads can occupy all execution slots and delay a later
high-priority load. The scheduler does not currently provide a separate low-
priority execution quota; monitor high-priority waiting before adding one.

## Cancellation and shutdown

The NodeScheduler task context cancels preparation I/O only until handoff. Its
cancellation bridge is stopped before successful submission so ordinary
NodeScheduler completion does not cancel an asynchronous load. Resource demand
and PhysicalLoadScheduler cancellation remain active after handoff.

`qnview.segmentPreparation` owns the manifest and closes it during cleanup.
The prepared plan borrows it for Execute and companion reads.
The manager retains the base and source ReadState under its lock. PrepareLoad pins
a private read, so the manager releases the source reference before queueing.
The base stays pinned through cleanup. If the original view leaves before
dispatch and a compatible successor still needs the load, the task takes
its own pin on the original collection runtime. A new base retains replay from
its certified cursor until registration. When a view drops, the task can
switch to a narrower range that still covers that cursor.

Even with the same manifest, a successor can require a later delete frontier.
For a new base the snapshot must cover that frontier. For an existing base,
either its initial cursor must cover the frontier or its registration must
have caught up and applied transforms through it. Otherwise the manager
looks for a compatible base or prepares a new one.
This lets the old view drop without waiting for the queue. Already dispatched
loads and queries keep their view references through cleanup. The last view still waits for
destruction of any unshared segment.
A successful result survives Prepared.Close until completion either adopts
or destroys it.

Cleanup order is:

```text
Execute (if started)
  -> Prepared.Close
  -> completion callback (including manager reference release)
  -> admission.Release (if held)
  -> scheduler drain completion
```

A task canceled in `waiting` or `delayed` skips Execute and holds no reservation.
After admission, cleanup releases the reservation even if the task is canceled
before the worker starts. The scheduler observes pool startup failures through
the Future so they cannot strand a plan or reservation.
Completion callbacks must defer their own manager-reference
release: recovering a callback panic cannot reconstruct arbitrary business state.
Native cancellation is cooperative; Close waits for actual execution and cleanup,
not just the cancellation signal. Preparing owners must finish cleanup and return
their permits. Manager Close also joins resource release and transform catchup.
The shared NodeScheduler and LoadPool remain alive during manager draining.

## Observability

LoadPool reports the configured task limit and the live ants worker count,
including idle workers. Worker count can exceed the limit while the pool
recycles threads. Use `physical_load_scheduler / worker` inflight for active
tasks. Pool queue depth covers only callers waiting inside ants. Prepared
loads wait in the scheduler, so use the `queued` stage for backlog and
`pool_blocked` for time spent waiting for execution capacity.

All stages use existing `milvus_qv_stage_duration_seconds` and
`milvus_qv_stage_inflight`, with `component="queryNode"`. Labels are fixed;
segment IDs, raw priority integers, paths and error strings are not metric labels.

| Operation / stage | Population and boundary |
| --- | --- |
| `physical_load / total` | One physical attempt from preparation through cleanup and admission release. Failed preparations end after local cleanup. Includes queue retries and excludes metadata fetch and QV catchup. |
| `physical_load_prepare / total` | One manager physical preparation: manifest resolution and native plan preparation through handoff or preparation failure. Metadata fetch remains separately measured by `load_info / fetch`. |
| `physical_load_scheduler / total` | One accepted prepared task, Submit through cleanup and admission release. Does not include metadata fetch or preparation. |
| `physical_load_scheduler / queued` | Submit until actual execution closure entry, or cleanup starts for a task that never executes. Includes priority waiting, admission, retry delay and startup delay. |
| `physical_load_scheduler / queue_high`, `queue_low` | Same queue interval, classified at its end by effective priority (`>= 0` high, `< 0` low). Observe-only: no inflight gauge. Promotion preserves age, so a high sample can contain earlier low-priority waiting. |
| `physical_load_scheduler / admission` | Each actual Admit call. Retriable capacity refusals use `not_ready`; cancellation and other failures retain their existing outcome categories. |
| `physical_load_scheduler / worker` | Actual execution closure entry through cleanup and reservation release; absent for preHandler failures and queued cancellations. |
| `physical_load_scheduler / cleanup` | Prepared.Close through completion callback and admission release, including tasks that never execute. |
| `physical_load_scheduler / pool_blocked` | Scheduler interval beginning when the shared LoadPool has no available slot, ending when a slot is acquired, no eligible task remains, or the scheduler closes. This is not per-task pool waiting. |

A successful physical load means the task and its cleanup succeeded. If the
last consumer leaves after execution, the manager can discard the result.
Use `view_load / prepare` to measure QV readiness.

Queue retries do not restart queue or total timers. Active timers cover unfinished
work, while completed histograms alone cannot show a permanently blocked task.
Worker contains cleanup; queued contains admission and retry delays. Do not sum
these overlapping stages. Pool-blocked samples have a different population from
task samples.
The old synchronous combined `segment_load_attempt` measurements are not equivalent
to the new asynchronous scheduler total. Never add their P99s to claim end-to-end
latency or compare histogram means without checking populations and outcomes.

To inspect high-priority waiting, use the queue_high duration histogram and its
count alongside queued inflight, pool_blocked, admission/not_ready and worker
duration. Priority-band histograms report completed waiting intervals, not the
current number of high-priority queued tasks. Existing QV readiness and catchup
measurements remain necessary to explain user-visible readiness.

### In-flight bytes

The pacer reports in-flight usage and [dynamic limit](#dynamic-inflight-limit)
events per QueryNode, labeled by `node_id`.

* `milvus_querynode_load_inflight_bytes` samples charged bytes (`kind="used"`)
  even with no byte cap. The applied limit (`limit`) is zero without a cap,
  the static ceiling in `disabled` and `observe`, and the dynamic target in
  `enforce`. The proposed limit (`target`) is zero when dynamic control is
  inactive. All three gauges return to zero when idle.
* `milvus_querynode_load_inflight_events_total` counts adjustments
  (`event="increase"` or `decrease`), unavailable or slow samples (`missed`)
  and additional byte refusals predicted in `observe` (`would_block`).
  Only successful admissions that would have exceeded the dynamic target
  count, once per admission even if tiered eviction requires two checks.
  Attempts already refused by other resource checks do not count.

## Shared added-byte admission

`queryNode.load.pacer.maxInflightRatio` defaults to `0`, which disables
byte limiting and dynamic adjustment. The shared pacer still tracks added
bytes and checks memory, disk, cache and GPU capacity. A positive ratio
enables a static limit even when dynamic control is disabled.

Size the limit with mmap files in mind. For example, on a 16 GiB node
a ratio of `0.6` allows 9.6 GiB in flight. A load with 10 GiB of added mmap
data must run alone, so several such loads run sequentially.

Deployments using the earlier development build must move
`queryNode.load.scheduler.maxInflightRatio` to `queryNode.load.pacer.maxInflightRatio`.
The old key is ignored. The pending plan limit stays under `scheduler`.

The static ceiling is the ratio times the smaller of host memory and the container
memory limit. On a 40 GiB node, `0.2` allows 8 GiB of added loading volume
and `2.0` allows 80 GiB. Negative, non-finite or invalid values fall back
to `0`. Changing the ratio does not cancel already admitted work.

Each immutable admission record holds its added-byte estimate separately from
its resource peak. Added bytes include native memory and mmap disk volume,
timestamp/interim work estimates and applicable single-copy companion costs.
They do not include temporary buffers or multiply interim bytes by a transient
build factor. These are loading-volume estimates, not a promise that every byte
remains resident in RAM. The immutable summaries are prepared by each loading
path. Reopening a compatible base charges neither PK work nor historical deletes.
Interim indexes use raw input bytes as a scheduling proxy, not an exact resident
size. New bases account for all explicit delta files, even when L0 execution
can skip older files. For mixed overlays the estimate keeps
the known parent costs. Child manifest paths carry no separate sizes, and
external tables with a real PK can replay deletes missing from explicit logs.
When only the delete count is known, the 24-byte VarChar row estimate covers
the timestamp and string header but omits the key contents. These cases can
underestimate both peak memory and in-flight bytes.

### Dynamic inflight limit

The static ceiling **M** can still admit many loads while the native cache
layer has a queue. The pacer can reduce the byte limit for new admissions
until the queue clears. Worker counts, task priorities and existing
reservations stay unchanged.

The following settings under `queryNode.load.pacer` are refreshable.
Invalid values fall back to their defaults. Both active modes require a
positive `maxInflightRatio`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `dynamicInflightMode` | `disabled` | Selects how the target affects admission. |
| `minInflightRatio` | `0` | Minimum fraction of QueryNode memory. The floor is at least 32 MiB, capped at M. Raising it applies on the next valid sample. |
| `initialInflightRatio` | `0.4` | Positive starting fraction of QueryNode memory. |
| `maxInflightRatio` | `0` | Static ceiling M as a fraction of QueryNode memory. Zero disables byte limiting. |
| `decreaseRatio` | `0.25` | Fraction removed from the smaller of the target and the recent peak. |
| `increaseRatio` | `0.02` | Fraction of M added per recovery step, with a 16 MiB minimum step. |
| `pressureWaitMs` | `150` | Minimum age of the oldest pending native request in whole milliseconds. Must be positive. |

Capacity ratios can exceed one to account for mmap bytes. Both adjustment
ratios must be in `(0, 1]`. The target **W** starts at
`initialInflightRatio × QueryNode memory capacity` clamped to the floor and M.
For example, on a 40 GiB QueryNode
with `maxInflightRatio=5`, the default starting target is 16 GiB and the
ceiling is 200 GiB. With `maxInflightRatio=0.2`, both are 8 GiB.

The controller reads `initialInflightRatio` when entering an active mode
or resuming after more than two seconds without a sample and no loads in
flight. Changing the setting preserves the current target until the next
start. Invalid or non-positive values use `0.4`.

| Mode | Byte limit | Native sampling |
| --- | --- | --- |
| `disabled` (default, also used for invalid values) | M | Off |
| `observe` | M | Compute W and count additional byte refusals |
| `enforce` | W | Apply W to new admissions and retries |

For example, with M = 128 MiB, two loads of 40 and 24 MiB can run together.
Three busy samples reduce W to 48 MiB. Both loads continue. When the 24 MiB
load finishes, a replacement would bring the total back to 64 MiB. In
`observe` it passes the byte check. In `enforce` it waits. If the 40 MiB
load stays active and the native queue stays healthy, W rises to 64 MiB
after about five seconds and the scheduler can retry the waiting load.

#### Measuring native queue pressure

One sampling goroutine runs every 250 ms for the lifetime of the QueryNode
scheduler. It skips native calls when disabled or idle. The pacer tracks peak
added bytes and overlapping positive charges within each interval, including
provisional reservations and loads that start and finish between ticks.

The sampler calls the native load admission controller outside the scheduler
and pacer locks. Utilization is the larger of the reserved fractions of the
native byte and slot budgets. A zero capacity contributes zero. Queue age is
the oldest pending wait across urgent, high and low priorities. Other users
of the same controller can contribute to both measurements.

The C++ bridge refreshes the admission gauges as one snapshot. If a metrics
scrape holds the lock, the sampler skips that sample. Refreshing queue ages
walks pending requests under the native controller lock, so the cost grows
with queue length.

#### Adjusting the limit

The controller waits at least five seconds between adjustments. Both ways
of increasing W require unmet byte demand. An actual byte refusal or an
`observe` byte check exceeding W signals demand, even when a later resource
check rejects the attempt. While dispatch pauses
for an oversized load, its size check keeps demand visible if the load fits
M but exceeds W. This check does not increment the refusal counter.

* **Decrease** after three consecutive samples with utilization at least 85%,
  queue age at least `pressureWaitMs` and at least two positive charges overlapping
  in each interval. Let P be the largest of the three interval peaks.
  Set W to `min(W, P)` less `decreaseRatio` of that amount (the deduction
  rounds down to whole bytes), respecting the configured floor. Using P lets a small workload respond even when M is large.
* **Increase** after at least 20 consecutive samples with utilization below
  70% and queue age below 5 ms, if demand went unmet and usage peaked
  at 80% of W or higher. Add `max(16 MiB, M × increaseRatio)`, capped at M.
* **Probe** when two loads cannot fit together and usage stays below 80%.
  Six non-overlapping healthy windows with unmet byte demand allow the
  same increase after about 30 seconds of healthy samples. A single missed
  tick discards the partial window but preserves completed windows if the
  next sample is healthy. Longer gaps, renewed pressure or a complete window
  without demand reset the probe count.

A failed snapshot, unavailable capacity or sample taking over 250 ms resets
the consecutive sample counts. A gap over 375 ms also discards the interval.
The first admission uses the static capacity estimate. If a later container
lookup fails, admission and sampling apply the current ratio to the last
known capacity and cap the result at the previous M. A lower ceiling applies
immediately. Growth waits for a confirmed capacity. This rule also applies
when switching between `observe` and `enforce`. While
loads are in flight, more than two seconds without a valid sample restores
M at the next limit check, even if the first sample never arrived.
Confirming a larger M also resets W to M.
Lowering M clamps W. Static admission in `observe` and `disabled` retains
the existing host-memory fallback.

First measure the effect of the chosen static ceiling with dynamic control
disabled. Keep that ceiling and the request rate fixed when switching to
`observe`. Compare the [in-flight metrics](#in-flight-bytes) with queue wait,
load duration and search latency. Repeat in `enforce` to measure the
additional effect of dynamic adjustment.

### Resource checks

The pacer counts added bytes for admitted loads and provisional cache requests.
Each byte check uses the current limit, including the check after synchronous
cache eviction. A smaller limit never cancels a running load.
Plans in `waiting` or `delayed` retain metadata but do not count against
either pacer limit.
Only admitted loads contribute to `reserved`. For each of memory and disk, the
ledger computes the peak as the sum of fixed costs plus shared demand capped
at the largest allowance observed by users of that resource since its shared
demand was last zero. Fixed costs do not keep an old cap alive.

```text
Tiered eviction only
  under lock: check and provisionally charge in-flight bytes
  outside lock: try to reserve cache quota with eviction and zero queue timeout
Both modes, under lock
  check the byte limit and current usage + existing reservations
  tiered: require a successful cache reservation
  non-tiered: check measured usage + projected reservations against thresholds
  check GPU placement if required
  success -> commit the reservation and byte count, return a handle
On failure, release any acquired cache quota and roll back provisional bytes
```

If another load finishes during a provisional cache reservation that later
rolls back, the scheduler rechecks waiters using the remaining in-flight bytes.
Rolling back a provisional charge alone does not trigger another retry.

On Linux the pacer measures process memory as `RSS - Shared`. It reads the
latest periodic disk sample, which reports zero until the first scan finishes.
In both modes it rejects an admission when
measured usage plus existing reservations reaches memory or disk capacity.
The accounting lock prevents a release between sampling memory and committing
the new reservation.

With tiered eviction enabled, the cache gets a chance to evict data before
this check. A single task's non-evictable peak must fit both node memory
and disk capacity. Only the non-tiered path applies the configured memory
and disk percentage thresholds to the projected peak including the new load.

Knowhere chooses a GPU when it loads an index. Two admitted tasks could see
the same free memory before either allocates it. The pacer therefore allows
one GPU load per QueryNode, from provisional reservation through release,
even with the byte limit disabled. Plans with no estimated GPU demand can
run concurrently. CAGRA checks use the plan's captured CPU override. Until
the native estimate identifies changed indexes, a CPU-only index update
that retains a GPU index can also take the GPU slot.
This trades multi-GPU loading throughput for protection against stale samples.
While a GPU load holds the slot, a waiting plan can reuse its slot refusal.
The static retry policy applies in both `disabled` and `observe`. Switching
to or from `enforce` invalidates that refusal. In `enforce`, reuse requires
a fresh sample and an unchanged ratio and effective limit.
Any GPU load must pass the GPU placement check before it can pause
other dispatches.

### Admission retries

The scheduler returns the execution slot on every refusal. A retained plan
keeps its preparation permit. The refusal reason determines how long it waits.

| Refusal | Scheduler action |
| --- | --- |
| Temporary physical resource pressure, including cache refusal | Retry after 100, 200, 400 and 800 ms. The fifth physical refusal ends this attempt. |
| Added bytes would exceed the limit alongside other loads, but the task fits alone | Retry after 1 second or earlier if a release or dynamic limit increase makes room. After two consecutive byte refusals, pause new dispatches until the task has room. There is no five-refusal cutoff. |
| Another GPU load holds the GPU slot | Retry after 1 second or earlier when the slot and sufficient bytes are available. This wait does not count as a physical refusal. |
| The task alone exceeds the byte limit and another reservation exists | Retry after 100 ms. On the second consecutive oversized refusal, pause new dispatches to let existing reservations drain. A GPU task that passes the placement check counts toward this rule even while the GPU slot is busy. |
| Non-retryable for the current prepared plan, such as a non-tiered standalone peak above a threshold | Clean up immediately and return the error to the manager. |

Timed retries add 0–24 ms of jitter. Cache exceptions are errors. A cache
refusal can also mean an oversized request or cache shutdown. Once the
scheduler ends an attempt, cleanup releases the plan and its preparation
permit. For persistent resource pressure, the manager prepares a fresh plan after a
separate exponential backoff starting at 200 ms with 20% jitter, capped at
5 seconds. It still requests fresh metadata for unversioned bindings and
ordinary minimum-version bindings. Under sustained pressure this can cause
repeated metadata requests even when the worker never started.

For example, with a limit of 100, a task that needs 90 can keep losing space
to smaller loads. After its second byte refusal, the scheduler gives it the
next admission attempt as soon as other loads use at most 10. It holds no
execution slot while waiting and still retries every second to pick up limit
changes. Cancellation or a different refusal ends this preference.

A request larger than the byte limit may proceed only when no other reservation
exists, including zero-byte and provisional records. It still must satisfy all
applicable memory, disk, cache and GPU checks. During the pause, the scheduler
waits for the pacer to report no pending or active admissions. It holds no
execution slot. It rechecks whether the request can run alongside other loads
every second and when the enforced dynamic limit increases. Cancellation
clears the preference. The selected request gets one attempt ahead of
other work, including higher priorities.
A refusal resumes ordinary scheduling.

Release subtracts immutable demand and added bytes in constant time. A tiered
load returns its cache quota outside the pacer lock. It stays in flight until
that call returns, so the idle notification waits for the cache. When a
physical worker releases bytes or the GPU slot, the pacer reports the remaining
inflight total at that instant. If dispatch is paused for a task that fits
alone, the scheduler checks that task directly. Otherwise it examines the
first 128 positions of the retry heap's backing array to bound lock time.
Heap order can leave earlier deadlines outside this window. The eligible
plan with the highest priority rejoins early, with retry order breaking ties.
After each successful in-flight retry, the scheduler uses the
updated byte total and GPU availability to wake one more eligible plan.
Several small plans can use the space freed by one large load. If an early retry is
canceled or fails a physical check without taking a reservation, another
waiter can use its turn. A new in-flight refusal discards the stale hint.
An unclaimed release during admission can also wake the plan being refused.
If a second byte refusal blocks other dispatches, the plan can retry immediately
when a release during admission freed enough space, even if that release
already woke another waiter. The other waiter stays ready behind it.
Each plan still competes for a slot and repeats all checks, so a wakeup grants
no byte allowance.
Plans outside the scan keep their timer. The scheduler sees other releases
and configuration changes on a subsequent retry. They do not interrupt
synchronous eviction or free a slot in a full execution pool. Dispatch has
no strict time bound under CPU starvation, slow eviction or pool saturation.
