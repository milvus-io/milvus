# Physical load scheduling at QueryNode

## Scope

QueryNode separates physical segment preparation from execution so NodeScheduler
workers can return after preparing a load plan. A node owns one
PhysicalLoadScheduler. It orders prepared work and performs resource admission;
the shared LoadPool executes admitted work. This change does not establish a
measured throughput or latency improvement.

The QV loader combines native and companion costs in a single admission.
The pacer owns the reservation independently of the native plan lifetime.
It limits added loading bytes separately from RSS and disk peaks.

## Execution and ownership

```text
QV demand update
  -> SegmentResourceManager updates bindings of the shared segmentResource
  -> NodeScheduler queues a segment reconcile
     NodeScheduler worker:
       -> reuse/publish compatible reads, or select one binding needing preparation
       -> TryPrepare: check the current limit and acquire a preparation permit
          no permit: retain demand and retry with backoff
       -> fetch LoadInfo metadata while holding the permit
       -> open manifest, retain collection/base/read references
       -> create the segment/private read and prepare its C++ LoadPlan
       -> submit the prepared object; return from reconcile

PhysicalLoadScheduler dispatch goroutine:
  -> select an eligible prepared task
  -> TryAcquireSlot on the shared LoadPool
     full: leave the task queued and wait for notification
  -> resource admission through the shared pacer
     capacity refusal: keep the same prepared task and retry after backoff
     failure/cancellation: queue task for the cleanup worker
  -> transfer task and execution slot to LoadPool

LoadPool worker:
  -> execute the same prepared plan
  -> join companion work
  -> close prepared plan and unpublished failure objects
  -> complete: publish result or destroy an obsolete result; release manager refs
  -> release resource admission
  -> finish task and return execution capacity
```

SegmentResourceManager permits only one outstanding physical preparation per
segmentResource incarnation. Compatible bindings may share its result and raise
or lower its queued priority. An incompatible demand remains pending until that
attempt finishes. A closing incarnation cannot publish into its replacement.

A new base and its initial ReadState share one task and one admission.
After loading a sealed data segment, the worker finalizes it and pins its
initial ReadState. L0 skips sealed data loading and uses a private read plan
that also accounts for PK preparation. For an existing base the worker runs
only the incremental read plan, without loading PK statistics again.
Each task holds one `segments.LoadResources` value. Its copies share the same
native plan and must be used serially. After loading and any required
finalization, `TakeReadState` pins the first sealed read or transfers the
validated private read exactly once. If finalization fails, `Close` releases
the native plan and the untaken read before QV destroys the new segment.
The manager publishes readiness once the read is available and transform
catchup has completed.

NewSegment construction uses its direct CGo preparation path. Physical execution
runs on the LoadPool worker's locked/named OS thread; PK companion work uses a
separate Go goroutine. Native plan execution and delta loading use direct helpers
instead of submitting to the same LoadPool and awaiting a nested task. C++ async
entry points still dispatch native work to their C++ executors; the Go worker
waits for that native future. A Go goroutine pool is not a C++ coroutine executor.

## Scheduling and backpressure

QueryNode reads `queryNode.load.maxPendingPlans` on each `TryPrepare` call.
The default `-1` allows unlimited pending plans. Operators can set a limit of
1 to 65536 at runtime to control the number of plans retaining metadata,
manifests and segment references while waiting for execution. Invalid settings
fall back to `-1`.

Each permit counts from before the metadata fetch until the worker enters
the execution closure, including time in the pool preHandler. If execution
never starts, the permit counts through cleanup. Lowering the limit preserves
existing work and blocks new permits until the pending count falls below it.
Raising or removing the limit takes effect on the next attempt. A binding
already waiting for its retry timer keeps its deadline.

Physical loads compete with legacy callers for all slots in the shared Go
LoadPool. Its capacity is the CPU count times `common.threadCoreCoefficient.middlePriority`.
Resizing the pool or releasing a slot wakes the dispatcher. Shrinking the pool
leaves running tasks in place and blocks new reservations until capacity is
available. Each load still passes the byte limit and resource checks.

Larger preparation_priority values run first; equal priorities preserve enqueue
order. After eight priority attempts, the oldest eligible task gets a turn.
Refused attempts count toward this rotation. Each retry takes a new position
behind waiting peers while queue timing retains the original submission time.
Priority changes during admission apply to the next retry.
Running loads are not preempted.

The dispatch goroutine can synchronously wait up to the existing 1-second cache
reservation timeout. It does not occupy a LoadPool worker during that wait, but
holds an execution slot. Cancellation and priority updates use short locks;
one worker drains the growable cleanup queue, and running-task completion
executes on the worker. Those operations do not wait for the dispatch goroutine
to finish cache admission. Notifications and retry timers resume dispatch.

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

The prepared task owns its manifest through Execute and companion reads. Under
the manager lock it retains a reused base's operation reference and a reused
ReadState before asynchronous work can outlive reconcile. The selected view's
operation reference remains held until completion cleanup. A successful result
survives Prepared.Close until completion either adopts or destroys it.

Cleanup order is:

```text
Execute (if started)
  -> Prepared.Close
  -> completion callback (including manager reference release)
  -> admission.Release
  -> scheduler drain completion
```

A task canceled while queued follows the same order without Execute. Pool
startup failure is observed through its Future so it cannot strand a plan or
reservation. Completion callbacks must defer their own manager-reference
release: recovering a callback panic cannot reconstruct arbitrary business state.
Native cancellation is cooperative; Close waits for actual execution and cleanup,
not just the cancellation signal. Preparing owners must finish cleanup and return
their permits. Manager Close also joins resource release and transform catchup.
The shared NodeScheduler and LoadPool remain alive during manager draining.

## Observability

All stages use existing `milvus_qv_stage_duration_seconds` and
`milvus_qv_stage_inflight`, with `component="queryNode"`. Labels are fixed;
segment IDs, raw priority integers, paths and error strings are not metric labels.

| Operation / stage | Population and boundary |
| --- | --- |
| `physical_load_prepare / total` | One manager physical preparation: manifest resolution and native plan preparation through handoff or preparation failure. Metadata fetch remains separately measured by `load_info / fetch`. |
| `physical_load_scheduler / total` | One accepted prepared task, Submit through cleanup and admission release. Does not include metadata fetch or preparation. |
| `physical_load_scheduler / queued` | Submit until actual execution closure entry, or cleanup starts for a task that never executes. Includes priority waiting, admission, retry delay and startup delay. |
| `physical_load_scheduler / queue_high`, `queue_low` | Same queue interval, classified at its end by effective priority (`>= 0` high, `< 0` low). Observe-only: no inflight gauge. Promotion preserves age, so a high sample can contain earlier low-priority waiting. |
| `physical_load_scheduler / admission` | Each actual Admit call. Retriable capacity refusals use `not_ready`; cancellation and other failures retain their existing outcome categories. |
| `physical_load_scheduler / worker` | Actual execution closure entry through cleanup and reservation release; absent for preHandler failures and queued cancellations. |
| `physical_load_scheduler / cleanup` | Prepared.Close through completion callback and admission release, including tasks that never execute. |
| `physical_load_scheduler / pool_blocked` | Scheduler interval beginning when the shared LoadPool has no available slot, ending when a slot is acquired, no eligible task remains, or the scheduler closes. This is not per-task pool waiting. |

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

## Shared added-byte admission

`queryNode.load.maxInflightRatio` limits estimated added loading volume across
all callers of the shared pacer. The default ratio of `0.2` allows 20% of QueryNode memory
capacity, using the smaller of host memory and the container memory limit.
For example, a 40 GiB container allows 8 GiB of added loading volume.
Ratios above 1 are allowed. For example, `2.0` allows 80 GiB on the same node.
Zero disables throttling while preserving accounting. Negative, non-finite or
invalid values fall back to `0.2`.
The value is refreshable. Reducing it never cancels already admitted work.

Each immutable admission record holds its added-byte estimate separately from
its resource peak. Added bytes include native memory and mmap disk volume,
timestamp/interim work estimates and applicable single-copy companion costs.
They do not include temporary buffers or multiply interim bytes by a transient
build factor. These are loading-volume estimates, not a promise that every byte
remains resident in RAM. The immutable summaries are prepared by each loading
path; ReadState preparation does not charge PK work that it does not execute.
Interim indexes use raw input bytes as a scheduling proxy, not an exact resident
size. Explicit delta logs use the replay watermark captured during planning.
Manifest aggregates have no per-file timestamps and retain their full allowance.

The pacer tracks the number and added bytes of pending and admitted loads.
Only admitted loads contribute to the RSS and disk ledger. The physical
resource check and ledger update run under the same lock.

```text
  Tiered eviction only
    lock: check and provisionally charge in-flight bytes
    unlock: request cache quota with a bounded wait
  Both modes
    lock: sample node usage and check the byte limit and projected peak
          success -> commit both counters and return the admission handle
          failure -> undo any provisional charge
    unlock: release any cache quota acquired for a failed admission
```

Resource sampling stays under the accounting lock so a completed load cannot
disappear from the ledger between an older RSS sample and admission. The cache
wait remains outside that lock. Tiered prechecks do not reject high RSS before
the caching layer can evict data.
Cache exceptions remain errors; normal refusals keep the existing capacity retry
policy, which is not a claim that all refusals are temporary. Cache refusal also
covers oversized requests and shutdown in the underlying implementation.

A request larger than the byte limit may proceed only when no other reservation
exists, including zero-byte and provisional records. It still must satisfy all
RSS, disk, cache and GPU checks. This exception guarantees that the byte throttle
itself does not permanently reject one indivisible request; it cannot guarantee
physical capacity. After two consecutive refusals because the request itself
exceeds the byte limit, the scheduler pauses new dispatches until the pacer
reports no pending or active admissions. It holds no execution slot while
waiting. Each second it rechecks whether a limit change now allows the request
to run alongside other loads. Cancellation clears the preference. The selected request gets one
attempt ahead of other work, including higher priorities. All physical
checks still apply, and a refusal resumes ordinary scheduling.

Release subtracts immutable demand and added bytes in constant time.
The ledger retains uncapped shared demand and applies the pool limit only
when computing the peak. It resets the observed limits when the last
admitted load releases its resources.

No new notification goroutine or configuration watcher is installed. The scheduler
retries temporary refusals after 100, 200, 400 and 800 ms plus up to 24 ms of jitter.
After the fifth refusal the manager can retry with a fresh plan. A non-tiered
request whose standalone peak including capped shared overhead exceeds its memory or disk threshold returns
to the manager immediately. Both paths release the preparation permit after cleanup.
When a physical worker releases bytes, the pacer reports the remaining inflight
total at that instant. Among the first 128 retry heap entries, one byte-limited
plan that fits against that total can rejoin early, in priority and then retry
order. Overlapping releases never accumulate credits. Plans outside the scan
or still in admission retain their timer. The snapshot is only a hint.
It still competes for a slot and repeats all checks. Other releases and configuration changes are detected
on a subsequent retry; they do not synchronously interrupt an ongoing cache wait
or a full execution pool. This avoids rollback notifications causing immediate
retry loops. There is no strict wall-clock bound on dispatch under CPU starvation,
cache waits or execution-pool saturation.
