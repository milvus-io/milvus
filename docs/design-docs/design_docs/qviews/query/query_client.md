# QueryView query client

## Component and integration boundary

The Proxy builds a client with `queryclient.New(cfg, sn, qn, shards)`. Its
`Legacy()` facade accepts internal requests and returns per-shard reduced
results and retained `ShardPlan`s. The Proxy pipeline owns API rendering.
`NewViewQueryClient` supplies the staged API and shares one shard executor
and cancellation scope with its own Legacy facade.

The root package owns request-local retries and worker dispatch. Its
`routing` package parses immutable plans, selects QueryView candidates and
stores shared exclusions. The `wal` package owns SN routing. Both depend on
`ha` for selection settings, statistics, retry budgets and hedge coordination.

Proxy Search, Query, Delete, Upsert and Iterator use the legacy QueryView
client. Coordinator publication and the SN/QN resources are wired in this
branch. The generic staged client API is not the production entry.

Both handlers expose discovery
and a single fail-fast RPC to an explicit destination. Each call selects the
server ID and disables wait-for-ready and buffered retries. Neither transport
chooses a replica, retries, hedges, samples latency or reads Proxy policy.
The SN handler retains the shared assignment watcher, availability snapshot,
rebalance trigger and connection. Query clients do not close these resources.

`wal.Router` implements planning and WAL execution. It receives
`wal.PlanOptions` directly and returns the winning assignment alongside the plan.
Each WAL worker receives its own `wal.Target` with the plan source and records
the actual executor for pinned reads. No `contextutil` switch selects a replica,
changes retry policy or publishes the winner. The QN picker revision and
availability snapshot let a racing connectivity update wake a shard.

The SN and QN paths share `ha` sharding, eviction, inverse-cost draws and
`RaceHedge` coordination. They maintain independent latency, P99, hedge outcome
and retry-token state. SN observations use PChannel and SN ID, while QN
observations use collection and QN ID. A planning hedge, batch execution hedge
and first-chunk stream hedge follow the same delay, admission, cancellation
and outcome rules. Concurrent losing calls to the same QN count once.

Both client constructors also require `queryclient.Config.LoadInfoClient`
to be supplied by the Coordinator client. This is a separate dependency from
the streaming transport; parent Proxy wiring must inject its MixCoord client.

## Layered retries and hedging

QueryView uses three recovery layers. `proxy.hedging.enabled` independently
controls speculative planning and execution for batch and streaming Search,
HybridSearch and Query. Handoff mirroring has its own rules. Server-side
`SQScheduler` admission applies to every branch.

Each layer owns exactly one failure domain and executes the smallest recovery
scope capable of resolving that failure, eliminating multiplicative retries:

1. **Layer 1-A — Equivalent WAL replica-group executor (`wal.Router`)**:
   Owns `[RW, RO1..ROk]` physical WAL rotation and zero-backoff in-group failover
   for:
   - Phase 1 non-Strong `GetQueryPlan`;
   - Phase 2 `StreamingWorkNode` (`SearchOnView`, `QueryOnView`, and worker-stream
     open + initial `Send` + first `Recv` before delivering any worker chunk) for
     **both Strong and non-Strong** requests;
   - Retained-plan requery `StreamingWorkNode`.
   For Phase 2, `wal.Router` orders eligible RW and RO replicas
   according to `proxy.replicaSelectionPolicy`. If the first choice is an RO and reports `NotPrimary` / `ViewNotFound`
   (local lag or missing View), it jumps **directly to `sourceWAL`** (at most one
   RO readiness wait before source fallback). Only if
   `sourceWAL` itself is unavailable, removed, or overloaded does it try remaining
   healthy WAL replicas under a shared fallback deadline. Because RO lag,
   shutdown, or overload fails over inside the SN branch alone, sibling QueryNode
   work (and already completed `FilterOnly` statistics in two-stage ANN) is never
   canceled or wasted. Phase 2 never triggers writer assignment error reports.
2. **Layer 1-B — Targeted QueryNode execution**:
   Sends Phase 2 and retained-plan requery RPCs to the exact planned QueryNode
   with `WithDisableRetry()`, `waitForReady=false`, and `WithFailFastPick`. Zero
   same-node retries; preserves `workNodeFailure{NodeID, ShardID, ReplicaID, Version, Err}`
   and surfaces `NodeSessionUnavailable`, remote `ON_SHUTDOWN` (distinct from
   local client closing), in-flight `codes.Unavailable` (excluding normal `io.EOF`),
   `ErrSubConnNotReady`, and Q4 retryable system errors to Layer 2.
3. **Layer 2 — Shard logical orchestration (`executeShard` / `streamShard`)**:
   Owns Phase 1 → Phase 2 coordination, two-tier `routing.CircuitBreaker` updates,
   bounded `ALL_CANDIDATES_EXCLUDED` waits, single-replica QN overload switch,
   deterministic multi-worker/mirror error arbitration, and pre-output shard-local
   streaming restarts for ordinary streams (HybridSearch streaming stays
   setup-only group retry so concurrent sub-searches never mix MVCC snapshots).
   Only the failing shard restarts; healthy shards retain their results.
4. **Layer 3 — Collection / whole-request orchestration**:
   Consolidates Proxy outer retries (replacing overlapping loops across
   `search_auto_load.go`, `task_search.go`, and `task_query.go`) under one shared
   request-scoped `QueryRetryContext`. Because each Layer 3 call site already
   knows which stage failed (batch Search/Query, retained requery, or stream
   `Recv`), Layer 3 retries the full collection **only** for failures Layer 2
   structurally cannot recover locally — and only after checking that all required
   logical shards still have remaining budget:
   - `ErrQueryViewSchemaMismatch` (refresh Proxy MetaCache and rebuild request;
     Iterator preserves its existing exception and returns immediately);
   - `ErrCollectionNotLoaded` (run AutoLoad `EnsureCollectionReady` when enabled);
   - `queryRetainedPlans` (carrying parent op type: Search/HybridSearch refill
     restarts from Phase 1 Search; percentile candidate scan restarts from original
     Query) on QN/View unavailability or retained SN WAL-group exhaustion
     (`ErrQueryViewNotReady` / `ErrServiceUnavailable` with worker attribution);
   - Streaming Reduce failure during `Recv` (after setup / post-output, as long as
     no output has been flushed to the external client) — applies jittered backoff
     (50–150 ms) and restarts carrying `failedNodes`.
   Layer 3 **never** retries batch Search/Query `ErrServiceUnavailable` /
   `ErrQueryViewNotReady` whose Layer 2 shard budget is already exhausted,
   retries overload only for an eligible Hybrid receive failure, rejects Q1 terminal errors, and
   **never** mutates an Iterator's first-chosen logical `BarrierMVCC` (`B`) or
   TTL baseline. `ErrInconsistentRequery` and recall ground truth consume
   ordinary whole attempts. The unoptimized TopK correctness pass has a
   separate, single-use allowance.

### Unified `QueryRetryBudget` and error normalization boundary

The outermost Proxy entry creates one request-scoped `QueryRetryContext`
attached to `context.Context` and shared across Layer 3, Layer 2, and Layer 1
(for Upsert DML reads, `NewQueryTask` inherits this context; write-side CAS
conflict rereads allocate a fresh per-CAS-attempt read budget and never replay
committed mutations):
- `deadline`: inherited from caller `ctx`;
- `maxWholeAttempts` (default 3): caps Layer 3 whole-request attempts (including
  the initial run);
- `maxShardAttempts` (default 4): keyed by logical `(collectionID, vchannel)`
  (not physical `ShardID`, which changes with `ReplicaID`), capping cumulative
  execution attempts per logical shard across both Layer 2 and Layer 3 retries
  (including QN overload switches) to prevent `3 × 3` multiplicative storms;
- `overloadSwitched`: keyed by the same logical `(collectionID, vchannel)` so
  each logical shard performs at most one QN overload replica switch across all
  rounds;
- `routingWaitBudget` (default 5s): caps total `ALL_CANDIDATES_EXCLUDED`
  event-driven wait across the entire request (tracked as a shared monotonic
  budget) so Layer 3 cannot multiply waits;
- `failedNodes`: synchronized request-scoped Tier 2 exclusion set with a
  monotonic version counter (so Tier 2 additions trigger `stale()` plan rechecks
  across concurrent shards) shared across Layer 2 and Layer 3 retries;
- Lightweight stage-attribution flags (`routingWaitExhausted`,
  `workerAttributedFailure`) plus `CanRetryWhole(vchannels)` pre-check so Layer 3
  never retries an exhausted `ALL_CANDIDATES_EXCLUDED` wait, a local
  resolver/reducer error, or a collection where any required shard has zero
  remaining budget.

On first entry the shard client binds its configured attempt and routing-wait
limits to the request, including contexts created earlier by Proxy. Later
entries preserve the remaining budget. When TopK reduction returns fewer hits
than requested and result-limit checking is enabled, Search and HybridSearch
run once with the optimization disabled. This correctness fallback permits
one dispatch per logical shard even after whole attempts, shard attempts or
routing wait have run out. It preserves the deadline, exclusions and overload
switch state. It grants no ordinary retries, additional waits or hedges.
AutoLoad handles a recoverable `ErrCollectionNotLoaded` before rejecting other
input errors, subject to ordinary retry admission.

Inside Layer 1 and Layer 2, raw `ViewError`, `workNodeFailure`, and transport
errors remain intact for accurate four-quadrant classification. Collection-level
`Legacy().Search/Query/Statistics` **and** streaming `Recv` exits normalize
returned errors once through `toMilvusError` so protocol wrappers never escape
the public API; Layer 3 drives whole-request retries solely from stage context,
public `merr` sentinels, and `QueryRetryContext` state, removing all dead
`viewerror.AsViewError` checks in Proxy.

## Planning, dispatch and retries

For each resolved VChannel, the client sends `GetQueryPlan` with
`vchannel` and a fresh `QueryRoutingConstraints` snapshot. The WAL owner chooses a replica and an eligible locally Up
View matching the request's exact schema. The returned plan supplies the actual
ShardID and full View version; these are the identities used for execution and
reduction. There is no client-side replica directory or per-VChannel subscription.
See [server-side replica selection](replica_discovery.md).

An unbound Phase 1 ViewNotFound triggers `GetQueryViewLoadInfo(CollectionID, version=0)`
to check current Coordinator load intent. Confirmed CollectionNotLoaded is
returned to the caller, including Proxy's AutoLoad retry when enabled. A loaded
collection may still be preparing; keep retrying planning under the caller's
deadline. Coordinator errors retain their original identity; transport failure
is not treated as an unloaded collection.

If only a newer schema can serve and no replica is recovering the requested schema,
SN returns ViewError with VIEW_CODE_STALE_QUERY_SCHEMA (6) as a FailedPrecondition
gRPC status detail. QueryViewClient ends the shard attempt immediately and maps
the ViewError to merr.ErrQueryViewSchemaMismatch (2203) at the collection boundary. Proxy refreshes the published schema and rebuilds the
whole request up to `maxWholeAttempts`. Iterators return the error with their binding intact.

Concurrent requests share one load-info probe per collection. Successful checks
are reused for one second while requests remain active; negative results are
not cached. Each probe uses its initiating query's context. If that query is
canceled, other live waiters retry independently. The helper owns no background
goroutines and releases its entry after the last active waiter exits. Normal
queries with usable plans do not acquire it. With AutoLoad enabled, a confirmed CollectionNotLoaded
marks the request cold. Proxy calls EnsureCollectionReady before its next attempt
and rebuilds the plan. Hot requests go directly to planning.
`Client.Close` cancels outstanding shard planning, execution and retry waits.

For Strong planning and `GetMVCCTimestamp`, Proxy resolves the primary writer
from StreamingNode sessions and includes its positive term (Phase 1 Strong never
routes to RO). For Bounded, Session, Eventually, Customized, fixed barriers and
explicit MVCC pairs, Layer 1-A orders healthy WAL replicas per PChannel.
The default `latency_weighted` policy samples the first choice using inverse
cost derived from decayed latency, penalties and in-flight work, with a
minimum share for exploration. Other policies fall back to round robin. Local picker readiness filters unavailable SNs when any
are ready. During cold startup the SN planner can retry the full set. Assignment
and picker revisions captured before dispatch can both interrupt the retry backoff.

In Layer 1-A Phase 1 planning, an unavailable connection, shutdown, overload
(`ErrServiceTooManyRequests`), or lost ownership moves planning with zero backoff
to the next physical WAL in the snapshot. Only permanent writer failures can
trigger an assignment error report. An RO that exceeds its bounded wait for
View recovery, WAL coverage or runtime visibility returns `NotPrimary`, and
`wal.Router` immediately tries the next available route. An RO
can lag the writer and have fewer serving Views. If it reports
`ViewNotFound`, `ViewInvalidated` or `ALL_CANDIDATES_EXCLUDED`,
`wal.Router` continues through the remaining
routes, including the RW, with the same exclusions. The writer returns any of these
errors immediately. If an RO reported `ALL_CANDIDATES_EXCLUDED` and no candidate
succeeded or overloaded, the planner returns that exclusion as soon as the
round ends, even when another route requested a wait. The shard client can
refresh QN constraints before trying the next snapshot.
If a snapshot exhausts its routes with both overload and transient View or MVCC
lag, Layer 1-A returns the lag error immediately so Layer 2 can replan without
waiting for an assignment change. If every reachable, serving WAL replica is
overloaded, Layer 1-A returns the tagged overload immediately. All QueryView
replicas of the VChannel share the same PChannel WAL group.
Each WAL selects its own eligible QueryView with the same handoff policy and
request exclusions, independently of the physical WAL rotation.

Phase 2 sends `SearchOnView` or `QueryOnView` concurrently to every worker in the
plan. The client records the planning WAL replica (`sourceWAL`) with the shard
plan, and executes every `StreamingWorkNode` (for **both Strong and non-Strong**
plans, including batch, worker-stream pre-first-chunk, and retained-plan requery)
through Layer 1-A `wal.Router`:
- `wal.Router` applies the same WAL selection policy to picker-ready
  replicas, with separate Phase 2 rotation state.
  If the first-choice candidate is not `sourceWAL` and reports `NotPrimary` or
  `ViewNotFound` (local lag or missing View), `wal.Router` jumps
  **directly to `sourceWAL`** after at most one RO readiness wait.
  Only if `sourceWAL` itself is absent, unavailable, or overloaded does it try
  remaining healthy WAL replicas under a shared fallback deadline.
- Both roles bound the Phase 1 Ready-to-Up wait by
  [the RPC readiness budget](query_plan.md#ro-readiness-budget) of
  `queryView.readWaitTimeTickMultiplier × proxy.timeTickInterval` (default
  `4 × 200 ms`), capped at half the remaining caller time. RW uses this
  deadline for `planWait.ready` and the caller context for `planWait.progress`
  under the WAL lifetime. Ready timeout returns `ViewNotFound` on RW.
  RO uses one deadline for both contexts, including View recovery,
  logical or physical WAL coverage and runtime visibility. Local timeout
  returns `NotPrimary` on RO. A zero budget still admits immediate reads.
- RO Phase 2 `OpenScope` computes a fresh deadline for physical
  `WaitThrough(max(G,T))`, View recovery and `WaitMVCCVisible(G,T)`.
  RW delegation, `Pin` and native execution use the caller context.
  The exact View may be Ready (call reference only) or Up (renewable lease).
  A missing or unusable View or an expired wait with a live caller returns
  `VIEW_CODE_NOT_PRIMARY` — never `VIEW_CODE_VIEW_INVALIDATED` — so
  `wal.Router` switches with zero backoff without canceling sibling
  QueryNode workers.
- Replica-mode execution validates physical membership by PChannel, ServerID,
  and WALReplicaID and omits the writer term even after Strong planning. Role
  change on the same instance preserves the lease and runtime. Phase 2 client
  route lookup and server `QueryTarget` distinguish non-source instance absence
  (`NotPrimary` / failover) from `sourceWAL` View invalidation, and Phase 2 never
  triggers writer assignment error reports.
- If a non-`sourceWAL` replica returns `NOT_PRIMARY`, `ON_SHUTDOWN`,
  `codes.Unavailable`, `ErrSubConnNotExist`, `ErrSubConnNotReady`,
  `VIEW_NOT_FOUND`, `VIEW_INVALIDATED`, `ALL_CANDIDATES_EXCLUDED`, or
  `ErrServiceTooManyRequests`, Layer 1-A fails over with
  zero backoff (jumping straight to `sourceWAL` first when `sourceWAL` is live
  and untried). Contract errors (`VIEW_CODE_STALE_QUERY_SCHEMA`, input errors,
  caller cancellation) never rotate across WAL replicas. If `sourceWAL` itself
  returns `VIEW_INVALIDATED`, Layer 1-A propagates it immediately. On exhaustion,
  removal of `sourceWAL` takes precedence and invalidates the plan. Otherwise,
  when overload and lag coexist, Layer 1-A returns the lag error to Layer 2
  even if `sourceWAL` was overloaded.
- SN failures stay outside the cross-request QN circuit breaker.
Requests retain the plan's View version and `QueryPlanMVCC`. The legacy
request timestamp is GrowingTimetick on SN and TransformingTimetick on QN.
The request is cloned for each worker. Empty successful retrieve responses do
not enter reduction, but the successful shard plan is retained even for an empty
worker set or an empty result. CAS consumers use the retained Strong snapshot too.

With `queryView.handoffPolicy.type=mirroringLinear`, the SN starts the
mirror phase at the local Ready-to-Up transition. For `mirrorDuration`
(default 30s) it plans on the source View. SN selects target plans by
weighted round robin per shard and target View. With a positive `mirrorRatio`,
the first eligible plan always selects the target too. For subsequent
zero-based ordinals `n`, SN selects the target when `floor(n * mirrorRatio)`
increases. The default 0.01 selects plans 1, 101, 201 and so on.
The shard lock orders per-window decisions after final route admission.
`primary_only` suppresses mirror marking and ordinal advancement while
preserving linear weights. The plan shares MVCC across groups. Each group
owns an independently restorable request and each route owns its topology.
Proxy [restores payloads](query_plan.md#payload-ownership-and-wire-compatibility)
before filtering. Proxy chooses an eligible ReplicaID using QN latency and
load by default, or uniformly when latency weighting is disabled. Within
the selected replica it chooses a route by
normalized route weight. Missing dispatch means unit weight. All-zero surviving
weights fall back to uniform choice. Only a marked sibling on the same replica
can race as a handoff mirror. Each attempt and each branch clones its request before tuning.

Batch Search and Query race both plans with separate response buffers and
two-stage Search state. Worker callbacks use the branch plan, channel count
and read-usage flag. Completion carries the branch's responses and retained
plan without callbacks or planning parameters. Only the foreground caller
commits the first successful branch to the shared reducer and retains its
plan for requery. A background target can therefore finish without holding
the shard request, the reducer or results from other shards.
A target win cancels the source. A source win clears the target's buffered
responses and discards later results. The target can finish in the
background for the `dispatch.warmup_timeout_ms` supplied by
SN from `mirroringLinear.timeout` (default 5s, measured from the win). A non-positive timeout cancels the target at once.
Client shutdown also cancels detached warmup. Caller cancellation during the race cancels both. A failed branch waits for
its sibling, and existing shard retry rules apply when both fail. Retries prefer the newest surviving local route and disable mirroring.

After dual failure both branches contribute worker health observations.
The common failure arbiter chooses the error. Mixed failures cannot authorize
an overload switch.

Streaming Search and Query set `primary_only` on every planning attempt.
Proxy can select either surviving handoff route. A streaming execution hedge
requires a different ReplicaID and never launches a handoff mirror.
Statistics always uses the handoff target.

After mirroring, Proxy samples a route using the weights supplied by SN. The probability
of choosing the target rises linearly from `mirroringLinear.linearInitialRatio`
to 1 over `mirroringLinear.linearDuration`. A zero mirror ratio or
non-positive mirror duration starts the linear phase immediately.
A non-positive linear duration ends the transition at the end of mirroring.
A compatible replacement target inherits the original start time while the
source remains eligible. Its rotation starts fresh if mirror time remains.
Switching to immediate ends the window. Switching
to linear drops mirroring and evaluates the linear duration from the original
start. An existing linear window continues through a switch to mirroringLinear.

A retryable View error restarts the shard from Phase 1. The client first cancels
and joins all workers in that attempt, then clears the shard's partial results.
A response completing after cancellation therefore cannot leak into the next
attempt. Other shards retain their results. The caller context bounds foreground
attempts; non-retryable errors are returned to the caller.

The SN planner in `queryclient` can wait on WAL revisions and picker changes.
Phase 2 uses a single ready snapshot. SN services retain local WAL readiness
checks. Ordinary WAL RPCs keep their existing picker behavior.
`UpRecovering` waits inside SN candidate discovery for local state notifications, under
the same caller deadline, rather than repeatedly generating plans.

QN lifecycle/transport errors (Q2) and single-QN transient system errors (Q4)
trigger shard replanning under the shared `QueryRetryBudget`. Without a client
replica directory the client cannot guarantee visiting every replica; server-side
selection is shared by concurrent requests. Exhausting the budget preserves the
last failure. Waiting for a loaded collection with no usable plan or waiting on
`ALL_CANDIDATES_EXCLUDED` does not consume execution attempts. Q2 replans after
recording a newly failed QN/View execute with zero backoff; Q4 single-QN system
errors use zero backoff when another replica survives and short jittered
backoff (30–80 ms) when no alternative replica exists. A picker update can wake
any backoff wait. Request cancellation bounds all waits.

A replacement QN can reuse the address of an old session. The handler
maps NOT_PRIMARY to the same local session-unavailable signal as a missing
picker target. Only confirmed session removal creates a shared Tier 1 exclusion;
`ON_SHUTDOWN`, in-flight `codes.Unavailable` and `ErrSubConnNotReady` enter
request-scoped Tier 2. Q4 uses only the next-hop `transientRetry` record.

On shard retries and from the first attempt of a whole-Proxy retry,
local `RouteFilter.BypassHandoff` prefers the target and allows the active
source if the target is excluded, preserving exact schema, greatest already-Up
LoadInfoVersion and MVCC constraints. Statistics and sealed-only requests
require the target even on retry. This includes hybrid searches with a
non-skipped sealed-only subrequest. During recovery a serving View may still
be selected while a newer one recovers if it meets the generation’s handoff
lower bound. The handoff window remains active for other queries. Proxy and SN use the same GetQueryPlan protocol version.

### Four-quadrant error handling and overload policy

Every RPC failure is classified into four non-overlapping quadrants:

| Quadrant | Representative errors | Layer 1-A (WAL group) | Layer 1-B (QN) | Layer 2 (Shard) | Layer 3 (Whole request) | Circuit breaker |
| --- | --- | --- | --- | --- | --- | --- |
| **Q1 Terminal** | `InvalidArgument`, `Canceled`, `DeadlineExceeded`, expression/dimension errors | Propagate | Propagate | Propagate | Return immediately | Never |
| **Q2 Node / View lifecycle** | `NodeSessionUnavailable` (`Gone`/`!Gone`), `ON_SHUTDOWN`, `codes.Unavailable`, `ErrSubConnNotReady`, `VIEW_NOT_FOUND`, `VIEW_INVALIDATED`, `NOT_PRIMARY` | 0-backoff switch within WAL group (`sourceWAL` `VIEW_INVALIDATED` propagates) | No retry; wrap `workNodeFailure` | Update Tier 1/Tier 2 → 0-backoff replan; bounded wait on `ALL_CANDIDATES_EXCLUDED` | Requery or post-output stream only: retry carrying `failedNodes` | `Gone` / exact View → **Tier 1**; others → **Tier 2** |
| **Q3 Overload / backpressure** | `ErrServiceTooManyRequests` (`SQScheduler` admission / queue-wait timeout) | 0-backoff switch within WAL group, tag only if all reachable, serving WAL replicas are overloaded | No retry; propagate | QN overload only: if `SelectionResult.HasDifferentReplica && !overloadSwitched`, 0-backoff switch **once** to a different cached replica; else return immediately. SN/WAL-group overload: return immediately (no replan) | Hybrid receive only, with attributed QN overload and a distinct alternative for every affected shard. WAL overload vetoes the whole retry | **Never** |
| **Q4 Single-node transient system error** | Worker-attributed retryable system errors excluding rate limits and bare unknown status | Propagate through the existing WAL error classifier. Q4 alone does not trigger WAL rotation | Wrap `workNodeFailure` | Avoid the worker for one hop via `transientRetry`. Use 30–80 ms jitter without a distinct alternative | Eligible requery or stream failure may restart the parent with the one-shot record | Never add Q4 to `failedNodes` |

Key overload, arbitration, and streaming invariants:

- **Autonomous server load shedding**: `SQScheduler` backpressure is never bypassed
  by client hints. Overload errors never enter Tier 1 or Tier 2 circuit-breaker
  tables. `ErrServiceTooManyRequests` leaves SN and QN load-balancing latency
  means, penalties and consecutive failure counts unchanged. Only RO WAL lag
  or `ALL_CANDIDATES_EXCLUDED` on an RO applies a separate decaying 2 s
  penalty to the affected (PChannel, SN) pair.
- **WAL-group overload** requires at least one `ErrServiceTooManyRequests` and
  no response indicating transient View or MVCC lag (`NOT_PRIMARY`,
  `VIEW_NOT_FOUND`, or `VIEW_INVALIDATED`). Shutdown, unavailable connections,
  and `ALL_CANDIDATES_EXCLUDED` provide no evidence of lag.
- **At most one QN overload switch per logical shard**: Across all retry rounds,
  each logical `(collectionID, vchannel)` may perform at most one
  local switch to another ReplicaID for a QN
  `ErrServiceTooManyRequests` (consuming one shard attempt from `maxShardAttempts`),
  and only when `SelectionResult.HasDifferentReplica` is true. If the
  alternative replica also reports overload, or if the overload came from an
  exhausted WAL group (shared across all QueryView replicas), Proxy returns the
  original `ErrServiceTooManyRequests` immediately.
- **Deterministic multi-worker and mirror failure arbitration**: Concurrent worker
  failures (or dual mirror failures) are never decided by `errgroup.Wait()` arrival
  order. A pure arbiter selects the authoritative error by fixed precedence:
  `caller cancel/deadline > Q1 terminal > SN/WAL-group overload > schema/load control flow > QN overload > Q2/Q4`,
  ignoring derived sibling cancellations while still recording independent health
  evidence. Under `mirroringLinear`, dual overload unlocks a single replica switch
  **only** when both branches failed on QN overload (never when either branch
  observed SN/WAL-group exhaustion).
- **Phase 1 planning hedge**: eligible batch and streaming requests may race
  two physical WAL replicas. Strong sampling stays on the writer. Fail-fast
  planning, Statistics and retained reads never send a planning hedge.
  Only the winning response publishes its MVCC and WAL binding.
- **Phase 2 execution hedge**: a delayed second dispatch uses a distinct
  cached ReplicaID without another planning RPC. The timer starts before
  FilterOnly. A fast primary skips backup selection, cloning and dispatch.
  Batch branches keep separate responses and tuning state. A batch handoff
  mirror takes precedence over an execution hedge. Statistics, pinned reads
  and the final overload switch skip execution hedging.
- **Admission**: each phase allows at most one actual hedge per logical shard
  across all rounds. Delay is the larger of `proxy.hedging.minDelay` and
  recent P99 (planning per PChannel, execution per collection). Deadline
  headroom, recent win rate and separate SN and Proxy token budgets bound
  additional load. An unused planning slot remains available on a whole retry.
- **Streaming first output**: when an execution race is eligible, setup
  includes the first reduced chunk or clean EOF of every sub-search. This can
  delay setup for full aggregation or ORDER BY. Metadata alone commits a
  stream. The foreground publishes one plan, cancellation scope and set of
  buffered first outputs. It cancels and asynchronously closes losing streams
  without waiting for them. Only independent worker failures observed before
  publication contribute loser health evidence. A blocked primary QN incurs
  at most one overtaking penalty per race, excluding time waiting for peers
  to open. A successful shard contributes one latency sample from the start
  of its attempt to first output. For Hybrid this is the last active first
  output, or setup completion when all sub-searches are skipped.
- **Streaming Reduce boundaries**:
  - **Worker stream commit boundary (Layer 1-A)**: `wal.Router` wraps the
    SN worker stream (open + initial `Send` + first `Recv`) and may switch WAL
    replicas only before delivering any chunk from that worker; normal `io.EOF`
    completes cleanly and never trips Tier 2.
  - **Ordinary Search/Query shard boundary (Layer 2)**: Before the first reduced
    output chunk (including metadata) is delivered to the caller, an ordinary
    shard stream may restart locally in Layer 2. Once any output chunk has been
    emitted, a mid-stream failure terminates the stream and delegates recovery
    (with 50–150 ms jittered backoff, only while Proxy has not flushed output to
    the external client) to Layer 3.
  - **HybridSearch**: sub-searches share the winning plan and MVCC. Only
    setup can restart the shard group locally. Each vchannel records its
    independent receive failures before cross-channel reduction. After
    closing all streams and joining receivers, Proxy checks the complete
    round even when the public error is Unavailable or QueryViewNotReady.
    WAL overload, input errors, all candidates excluded or failure on a
    final overload switch veto recovery. Each overloaded shard requires
    a real QN failure, a distinct alternative, an unused switch and no
    execution hedge sent on that attempt. An unattributed TooManyRequests
    cannot authorize a retry. Ordinary Search and Query retain their
    worker-attributed Unavailable or QueryViewNotReady condition.
  - **Overload accounting**: a fast failure before a backup is sent may
    still switch once. A dual dispatch ending in QN overload or a later
    overload on its winning stream cannot authorize a third replica.
    After whole-round admission Proxy records all eligible switches and
    charges together. A new plan must exclude the overloaded ReplicaID
    across version changes and RO to writer fallback. Each shard spends
    its token and commits its switch at dispatch. No token or eligible
    route returns the original overload. There is no advance reservation
    across vchannels, so healthy shards may already have started.
- **Mirroring handoff compatibility**: Under `handoffPolicy.type=mirroringLinear`,
  primary and mirror branches still run concurrently for batch Search/Query, with
  each branch's `StreamingWorkNode` using Layer 1-A. Once the source branch wins
  and detaches the mirror warmup via `context.WithoutCancel`, the detached warmup
  exits the foreground `QueryRetryContext` state domain so late failures cannot
  pollute retained requery or subsequent retry rounds.
- **Filter-first ANN & Statistics cost minimization**: In two-stage Search, an SN
  Layer 1-A failover during the ANN round reuses the already completed
  `FilterOnly` results and plan; only a Layer 2 replan (View/Schema/MVCC change)
  recomputes `FilterOnly`. Statistics retains Phase 1 inline growing count +
  Phase 2 QN fanout (no SN Phase 2), discarding the inline count on shard retry.

### Dispatch cost and retry limits

For one logical shard, let `W` be the number of healthy WAL replicas,
`Q` the number of QN workers, `F` the total FilterOnly RPCs and `H` the
number of active sub-searches (one for ordinary requests). In one stable
routing snapshot a worker fanout costs up to `Q + W` calls including WAL
fallback. With a healthy source, one lagging RO and direct source fallback
cost at most two WAL calls. Batch execution costs up to `F + Q + W` per
branch and streaming costs up to `F + H × (Q + W)`. Use each branch's
actual worker set and active sub-search count when adding their costs.
Statistics uses inline growing counts and only QN execution.

A paired dispatch consumes one of four default shard attempts. At most one
execution hedge adds a second branch across all attempts. Batch handoff
mirroring can add a separate branch on the initial dispatch. A planning
hedge can add one speculative RPC across all rounds. Strong sampling uses
one writer per planning call. WAL watch refresh, routing waits and planning
retries can span multiple snapshots, so the per-snapshot figures do not
bound the entire request. The default three whole attempts share the shard
limits and routing wait budget. Caller deadlines still apply.

### Routing exclusions

The dispatcher observes raw worker RPC results before reduction and updates
`routing.CircuitBreaker` for qualifying QN failures.
The QN balancer supplies the unready server IDs and wakes routing when its picker changes. Confirmed session deletion and exact ViewNotFound/ViewInvalidated failures
are Tier 1 TTL exclusions, without probes. Local picker absence alone does not confirm
session deletion. Tier 2 tracks request-scoped transport failures in
`failedNodes`. Q4 avoids the worker only on the next hop via `transientRetry`.
The first RPC carries only confirmed Gone QN IDs when present. Each local
attempt refreshes the full exclusion snapshot. If all routes from an RO are
filtered, Proxy requests one bounded RW-first replacement with the prior WAL
identity, full constraints and `primary_only`. It replaces the entire plan and
WAL source before considering a routing wait. Each logical dispatch, including
a paired race, uses one shard attempt. Retained requery may restart its parent
when eligible and cannot replace the plan for a refill alone.
ALL_CANDIDATES_EXCLUDED does not trigger load-info/AutoLoad. Ordinary admission retries
poll at most once per second, wake on picker changes or relevant TTL expiry, and share
the request's five-second `routingWaitBudget` in addition to the caller deadline.
See [circuit breaker](query_view_circuit_breaker.md).

Retries clear partial results only after canceled workers have joined. Statistics
also clears its inline SN count. Explicit paired MVCC and BarrierMVCC remain
unchanged across replicas. Ordinary consistency may resample on another eligible
WAL. Other successful shards are retained.

For [segment pruning](segment_pruning.md), each worker receives its own selection
and hybrid subqueries retain separate selections. Requery uses the original
selection union. Successful empty shards still contribute an empty result and
MVCC; fieldless aggregation results use the schema-aware identity (for example,
count=0). Only the successful attempt's ExecutionSummary contributes feature usage.

## Public error boundary

Collection-level `ViewQueryClient.Search/Query` and `Legacy.Search/Query/Statistics`
normalize every error return through `toMilvusError`, including resolver failures,
retained requery and reduce/render failures. Internal shard retries continue to use
ViewError, StreamingError and transport status; those protocol wrappers must not
escape the collection-level API.

Structured `commonpb.Status` in RPC details takes precedence over generic protocol
codes, preserving the original business code (including segcore 2042), input/system
classification and retryability. Existing business errors are preserved. LocalWAL
protocol errors and remote protocol errors use the same mapping:

- ViewNotFound/ViewInvalidated become retriable `merr.ErrQueryViewNotReady`.
  Phase 1 checks load intent on ViewNotFound before returning a collection-level
  error. Proxy refreshes the read schema on ErrQueryViewSchemaMismatch.
- Shutdown, ownership changes and unavailable transports become retriable
  `merr.ErrServiceUnavailable`. These do not establish that a collection is unloaded.
- Cancellation/deadline keep the existing business codes and are marked with
  `merr.Mark` so `cockroachdb/errors.Is` and `merr.IsCanceledOrTimeout` recognize them.
- Rate limiting and unimplemented RPCs use their corresponding business errors;
  unclassified protocol failures become system internal errors. Internal RPC
  InvalidArgument is not assumed to be invalid user input.

Expression deletes, partial upserts and full AutoID upserts use
`QueryRunner.RetryRead` for their read stage. A primary-key delete or a plain
upsert can proceed without loading the collection.

The read finishes before the first write. On retry, Delete fetches the schema
for the original collection ID, rebuilds its plan and reads at a new BarrierMVCC.
If the name resolves to a replacement collection, the request fails before writing.
Upsert keeps its write schema and rebuilds the query task, read schema and
channel snapshots. Partial upsert uses the successful read's snapshots for CAS.

DML reads use the same optimistic planning and confirmed-release retry as DQL.
Delete waits on the request goroutine.
Upsert releases its DML execution slot during readiness checks and retry backoff,
then reacquires a slot for each read and before continuing the mutation. The same
task retains its collection identity, allocated IDs and CAS state, including when
a view is invalidated after admission or a CAS retry needs another read. Pending
readiness waits therefore do not consume the slots needed by unrelated DML.

The shared client error interceptors attach an independent `RPCRequestContext`
protobuf in gRPC status details. It describes the request, not an error category;
`ViewError` and `StreamingError` remain unchanged. It records the generated full
RPC method name and a `target` oneof: `QueryNodeRequestContext` or
`StreamingNodeRequestContext`, each containing only NodeID. PChannel and Term
are not universal Streaming RPC context and are omitted. Existing routing
metadata and request-body channel fields remain unchanged.

Routing callers create `WithPickServerID` state immediately before each RPC or
stream attempt. The shared interceptor reuses it when present, including an
existing unspecified route; only callers without state get a new instance. The
same state contains the immutable requested NodeID and an atomic actual NodeID;
no separate recorder, resolver address or connection metadata is retained. Zero means unspecified: the picker
selects a ready server and fills the actual ID, which `GetPickServerID` exposes
when no explicit route was supplied. At the start of each pick the actual ID is
cleared, so an automatic retry can select a different server and failed attempts
cannot retain stale attribution. An explicit route stays fixed across retries.
Diagnostics use only the actual ID, never a request that has not selected a
connection. Concurrent RPCs may share a parent context, but each explicit route
is created at dispatch rather than shared between those calls. No additional
worker or global address lookup is needed.

The shared `streamingutil/service/interceptor` package provides paired
`NewServiceUnaryClientInterceptor` / `NewServiceUnaryServerInterceptor` and
`NewServiceStreamClientInterceptor` / `NewServiceStreamServerInterceptor`.
SN and QN both register the server pair outside cluster/node validation and use
the client pair on their outbound service connections. Each pair dispatches by
the proto-package method prefix: Streaming services use StreamingError, View
services use ViewError, and unrelated services retain their existing errors.

View handlers return domain errors; only the server interceptor encodes them.
WAL ownership/term/fencing failures become ViewError.NotPrimary, shutdown becomes
ViewError.OnShutdown, and other WAL protocol failures become ViewError.Unknown.
Rate limits and business errors retain their merr status details alongside the
ViewError. Native transport statuses and cancellation retain their gRPC behavior.
Query-plan logic still maps released load configurations to ViewInvalidated before
wire conversion, since that is a domain-level replan decision.

The View client always uses ConvertViewError, including SyncQueryView. It does
not inspect Any types or call Status.Proto to classify errors. The SN assignment
retry path recognizes ViewError.NotPrimary and reports stale ownership, preserving
assignment refresh after WAL migration without leaking StreamingError onto a
View service.
The interceptors preserve protocol details and error chains for
readiness, session discovery and retries. It also handles stream creation,
Header, SendMsg, RecvMsg and CloseSend failures; EOF remains unchanged. Context
protos are created only for errors with a known selected node. Local failures
before gRPC invocation carry no remote attribution.

`toMilvusError` restores the business error first, then formats the context with
`merr.Wrapf`, for example `fail to search on QueryNode 123: <business cause>`.
Both SN and QN use the actual selected NodeID. This applies to ordinary queries,
retained requery, filter-only search and statistics below orchestration. Local
planning/reduction errors are not attributed to a remote worker.
Proxy's QueryView Search/Query entry points propagate the result directly without
adding `failed to search/query`. The legacy delegator path retains its own error
handling. Context details are not retained in the normalized public error, so a
second normalization cannot duplicate the prefix.

Proxy's load-state error translation consumes the business sentinels and still
checks the Coordinator's authoritative configuration before reporting
CollectionNotLoaded/PartitionNotLoaded. Handoff alone never establishes release.

## Reduction and retained requery

Legacy collectors partition responses by shard. Search reduction preserves
plain/hybrid sub-results, scan costs and recall flags. Retrieve reduction reuses
`segments.RunDelegatorQueryPipeline` with the request's immutable read schema.
These are additional callers of existing helpers; the old delegator is unchanged.

A non-nil `LegacyQueryRequest.Plans` (including an empty slice) selects retained
requery (serving both Search/HybridSearch PK refill and percentile second-round
candidate scans). It does not resolve a new shard, schema, View or MVCC. It
sends the new PK/candidate retrieve expression through `QueryOnView` to the
original QN workers (Layer 1-B, carrying `workNodeFailure` and request routing
observation) and routes its `StreamingWorkNode` through Layer 1-A
`wal.Router` (with direct fallback to `sourceWAL`), retaining the
original schema identity. A retained QN/View availability failure updates the applicable shared
or request-local exclusions. An exhausted SN WAL group preserves worker
attribution without excluding a QN or View. Both failures abort the refill.
Layer 3 can retry the parent operation from Phase 1 (Search for Search/HybridSearch refill; Query
for percentile) under `QueryRetryBudget`; replanning only the refill would mix
snapshots with the original reduced results. There is no separate requery RPC.

Requery may select additional output/render/rerank fields without declaring them
in Phase 1 or adding them to the initial search projection. The new request is
executed against the retained View and MVCC; field errors abort that operation
without replanning. See [plan and MVCC contracts](query_plan.md) and
[node-side execution](query_execution.md).

## Key packages and tests

- `internal/views/queryclient/{shard_executor,dispatcher,legacy_client,legacy_reduce,requery}.go`
- `internal/views/queryclient/wal/{router,execute,stats}.go`
- `internal/views/queryclient/routing/{plan,selector,qn_stats,circuit_breaker}.go`
- `internal/views/queryclient/ha/{store,weight,hedge}.go`
- `internal/streamingnode/client/handler/query_view_client.go`
- `internal/views/qviews/query_payload.go`
- `legacy_reduce_test.go`: reduction, fixed MVCC/barrier retries, late-response
  cleanup and empty-shard proof retention.
- `client_legacy_test.go`: retained requery without replanning.
- Handler `query_view_ready_test.go`: migration, readiness and cancellation.

## Runtime row statistics

The experimental Proxy `GetStatistics` uses `Legacy().Statistics` for loaded
partitions. Unloaded partitions retain the DataCoord metadata-count path;
`GetCollectionStatistics` and `GetPartitionStatistics` are unchanged.

For each shard the client sends a `statistics_request` through `GetQueryPlan`.
The caller supplies its normalized timestamp as the separate `barrierMVCC`
argument to `Legacy().Statistics`; the client reuses the outer `barrier_mvcc`
field and preserves it across retries. A zero argument uses the shared ordinary
Strong sampling path. `StatisticsRequest` contains only the partition scope.
SN selects the latest serving Up View (physical statistics do not select a
logical read schema), waits for the requested consumption lower bound, resolves
the View's partition scope, and counts its retained growing resources in the
same call. `GetQueryPlanResponse.primary.growing_inline_response.statistics_response`
contains the growing row count, including an explicit response for zero rows.
The separate `plan` contains the selected View/version, MVCC frontiers, resolved
partitions and QN workers only. There is no follow-up SN execution RPC and no
expression/index optimizer work for statistics. The inline-response oneof can
later carry other SN result types without adding result fields to QueryPlan.

The client then calls `StatisticsOnView` on those QNs and sums their row counts
with the SN result. The QN provider contract requires waiting for Transform
application on the exact acquired physical registrations and counting the
View's pinned ReadStates. SN uses the same DataVersion-based growing exclusion
as queries; QN uses the selected View's sealed membership. One replica per shard contributes, including during handoff.

These are runtime `RowNum` statistics with applied deletes, not a historical
MVCC snapshot, a TTL-filtered `count(*)`, or a globally atomic row count. The
barrier ensures that changes through B are applied; its execution wait targets
may be lower where the complete prefix proves no intervening changes. Later
applied writes/deletes can still be reflected by RowNum. This reuses the existing scoped barrier path,
including Transform advancement, without a statistics-specific freshness policy. No new periodic row-count reporting or Coordinator aggregation
is introduced. Growing reuses its existing native `GetRealCount`; sealed reads
use the existing physical deletion-cardinality counter.

A retryable QN View failure cancels and joins that shard's workers, discards
both the SN sample and all partial QN counts, and restarts at SN. Other shards
retain successful results. Empty and growing-only shards still retain the SN
result even when there are no QN workers. Errors use existing View RPC status
handling; the new response carries only a successful row count.

## StreamingNode replica selection

[Server-side replica selection](replica_discovery.md) describes the local
VChannel index and selection ownership. The former SubscribeReplicas protocol,
local/RPC watches and resumable subscription manager have been removed.

## Filter-first ANN search

QueryViewClient tunes each executable ANN request after restoring Phase 1
payloads. The primary and mirror each use the hints from their own
`QueryPlanGroup.client_optimize_info` and keep separate filter results.
For HybridSearch it expands the plan into independent regular
requests and skips disabled positions. Each request uses its own field, TopK,
partition scope and worker selections. The [plan metadata](query_plan.md)
provides vector dimension, index type, selected sealed count and, when complete,
the physical row counts of the selected sealed segments.

With complete row counts the client calls `CalculateEffectiveSegmentNum` using
the hosting process's QueryHook and the request TopK. Otherwise it uses the
raw selected count. Missing optimization metadata defaults to zero counts,
zero dimension and an empty index type. Only filtered pure ANN
with selected sealed segments can enter `autoIndex.twoStageSearch`. The client
checks the configured TopK and effective segment thresholds independently
for each subrequest.

Single-stage ANN and incomplete FilterOnly rounds call
`OptimizeSearchParams(..., false, ...)` with the original effective count.
This applies hook tuning, Knowhere search defaults, strict group settings and
TopK reduction / recall evaluation flags even when two-stage search is disabled.
Missing serialized plans and skipped subrequests bypass tuning.

Within one shard attempt, eligible subrequests run their filter rounds
concurrently. Each sends a regular SearchOnView with FilterOnly and
expression caching to QNs with a nonempty selection. It retains the same
View version, Schema,
MVCC and per-worker segment selection for the subsequent ANN round. The existing
native search executor extracts the pre-filter subtree, evaluates it and returns
per-segment valid counts. It can reuse a cached predicate bitmap in the ANN round;
cache retention is an optimization, never a correctness precondition.

The client checks count/SegmentID correspondence, duplicate IDs, nonnegative
counts and completeness against the planned sealed count. Missing statistics
fall back to ordinary ANN. Invalid statistics fail the attempt. Complete counts
feed CalculateEffectiveSegmentNum and OptimizeSearchParams with second-stage
semantics (`OptimizeSearchParams(..., true, ...)`). Proxy initializes the
QueryHook, owns its configuration watchers and supplies it through
`queryclient.Config.QueryHook`. QN passes execution options to its native
search adapter. Knowhere defaults and strict group settings apply even
without a hook.

Batch and adaptive dispatch write the optimized plans back in subrequest order
and OR the active TopK reduction and recall flags on the parent. If any round
completed, positional `SubExecutionOptions` enable expression caching only for
those subrequests. Each worker's result includes its own filter read usage,
scan bytes, service time and feature bits, including successful filter work
before a single-stage fallback. Streaming dispatch keeps individual plans and
flags, passes each child's options as `ExecutionOptions` and merges filter
metadata once on that worker and child's first chunk.

ANN fans out to every planned QN and SN after tuning. Filter results never enter
the search reducer. The client adds the `two_stage_search` bit only after
complete statistics and tuning. A retriable failure in either round cancels
and joins that round, resets partial ANN results and starts a fresh shard
attempt with its own statistics. Retained requery still uses the successful attempt's View and MVCC.
