# QueryView State Machine Per-Node Analysis

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

> This document provides a detailed per-node, per-state analysis of the QueryView state machine.
> For each state, it covers: entry conditions, automatic behavior, valid transitions, and possible peer states with how the current node reacts to each.
> Reference: [Distributed Query View Design](README.md), [view.proto](../../../../pkg/proto/view.proto)

## 1. Coord State Machine

Coord is the leader of the global state machine. It generates QueryViews, drives state transitions, and persists state to ETCD for crash recovery.

Persisted states: **Preparing**, **Up**, **Down**, **Unrecoverable** (write-ahead), **Dropped** (deletion).

The Coord state machine exposes pending persistence and node-sync effects as one
atomic `ConsumeFlush` result. Persist and sync values are independently
latest-wins until consumed, so the manager cannot drain only one half of a
transition and leave an inconsistent externalization boundary.

Each state-machine instance is derived from one Collection-scoped DataVersion.
The QueryView manager must own the corresponding `DataViewRef` from Preparing
through Ready, Up, Down, Unrecoverable, and Dropping, and release it only after
Dropped destroys the instance. On recovery, persisted QueryViews must reacquire
their DataVersions before DataView snapshot GC is enabled.

L0 compaction advances DataView compact_version (a Manifest-version change
with no dedicated counter). It invalidates the current
QueryView: the state machine generates a new QueryView at the latest
DataVersion so the old Manifest revision can be released. The TransformLog
start frontier is generated from the version-bound W/A inputs described in
[Transform Start-After TimeTick](transform_start_after_timetick.md). It
calculates `min(W, A)` for QueryView; the shard persists W/A instead of F.
Each partition also retains the selected bases' per-Segment cursors.
Checkpoint reports cannot generate a DataView. A Manifest update need not advance
the frontier. The production Balancer consumes DataView publications and prepares
a replacement when DataVersion advances, even if membership is unchanged.

The [protected Mix compaction proposal](../20261223-nonexclusive-compaction.md#coverage-and-watermarks)
extends the producer calculation to `min(W, A, R)` using the reservation
bound frozen with that DataVersion. The state machine consumes the same
exclusive replay start, including when only a reservation release advances it.

### 1.1 Preparing

**Entry Conditions:**
- Balancer generates a new view (hard triggers: StreamingVersion or
  CompactVersion change - including L0 Manifest advances - balance request,
  QN online/offline, previous view becomes Unrecoverable, or load config
  changes such as LoadPartition/ReleasePartition).
- Recovery: loaded from ETCD in Preparing state.

**Automatic Behavior:**
1. Persist Preparing to ETCD (write-ahead to prevent state loss on crash).
2. Push Preparing to target SN and all QNs via SyncQueryView.
3. Wait for all nodes to report Ready.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Ready | All SN and QNs report Ready | None |
| Unrecoverable | Any node reports Unrecoverable, Down or Dropped | Persist Unrecoverable to ETCD |

**Possible Peer States (and Coord's reaction):**
- **SN**: Preparing / Ready / Unrecoverable / Up / Down / Dropped
  - Preparing (async preparation in progress) → Coord waits.
  - Ready → Coord marks SN as ready; checks if all nodes are ready.
  - Unrecoverable → Coord transitions to Unrecoverable.
  - Up (recovery scenario: SN restored an old Up view from persistence) → Coord fast-forwards to Up.
  - Down / Dropped (the SN gave up its local instance) → Coord transitions to Unrecoverable. That instance never becomes Ready. A WAL writer that still releases an instance from before a role change reports Unrecoverable instead.
- **QN**: Preparing / Ready / Unrecoverable / Dropped
  - Preparing → Coord waits.
  - Ready → Coord marks this QN as ready; checks if all nodes are ready.
  - Unrecoverable / Dropped → Coord transitions to Unrecoverable.

### 1.2 Ready

**Entry Conditions:**
- All SN and QNs have reported Ready (automatic transition from Preparing).

**Automatic Behavior:**
1. Emit an in-memory Up command for SN. The manager may briefly defer only
   this command in the [cohort barrier](shard_view_management.md#bounded-replica-promotion).
   SN already Up during recovery goes directly to durable Up.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Up | SN confirms Up | Persist Up to ETCD |
| Unrecoverable | Any node reports Unrecoverable, Down or Dropped | Persist Unrecoverable to ETCD |

**Possible Peer States (and Coord's reaction):**
- **SN**: Preparing / Ready / Up / Unrecoverable / Down / Dropped
  - Preparing (a new WAL writer builds the view again) / Ready → Coord re-pushes Up or coalesces it within the original deadline.
  - Up → Coord transitions to Up.
  - Unrecoverable / Down / Dropped → Coord transitions to Unrecoverable. It replaces the view instead of waiting for SN to rebuild it.
- **QN**: Ready / Unrecoverable / Dropped
  - Ready → Coord does nothing; normal.
  - Unrecoverable / Dropped → Coord transitions to Unrecoverable.

> Note: Ready is NOT persisted. On Coord crash recovery, ETCD still shows Preparing; Coord re-pushes and catches up from node responses.

### 1.3 Up

**Entry Conditions:**
- SN confirmed Up (automatic transition from Ready).
- Recovery: loaded from ETCD in Up state.

**Automatic Behavior:**
1. Persist Up to ETCD (if transitioning from Ready).
2. View is now actively serving queries.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Down | Higher-version view of the same schema confirms Up / published read schema supersedes this generation / ReleaseCollection | Persist Down to ETCD; push Down to SN |
| Unrecoverable | Any node reports Unrecoverable | Persist Unrecoverable to ETCD |

**Possible Peer States (and Coord's reaction):**
- **SN**: Up / Unrecoverable
  - Up → Coord does nothing; normal.
  - Unrecoverable → Coord transitions to Unrecoverable when the state is
    explicitly reported. An SN-local failure during UpRecovering does not
    report directly; the query path detects the unavailable view and triggers
    replacement.
- **QN**: Ready / Unrecoverable
  - Ready → Coord does nothing; normal.
  - Unrecoverable → Coord transitions to Unrecoverable.

### 1.4 Down

**Entry Conditions:**
- Higher-version view confirms Up; Coord immediately transitions the old Up
  view to Down.
- ReleaseCollection.
- Recovery: loaded from ETCD in Down state.

**Automatic Behavior:**
1. Persist Down to ETCD (if transitioning from Up).
2. Push Down to SN.

> Query lease ownership: Coord can enter Down immediately, but SN defers its
> local Up → Down transition while its renewable serving lease or active query
> references remain. QNs stay Ready until SN confirms Down and Coord advances
> to Dropping. See [Serving Lease](query_view_lease.md).

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Dropping | SN confirms Down or reports Dropped | None (no additional persistence) |
| Unrecoverable | Any node reports Unrecoverable | Persist Unrecoverable to ETCD |

**Possible Peer States (and Coord's reaction):**
- **SN**: Up / Down / Dropped / Unrecoverable
  - Up (Down push not yet delivered) → Coord re-pushes Down.
  - Down → Coord transitions to Dropping.
  - Dropped → Coord transitions to Dropping. This fast-forwards recovery when
    Coord regresses from the unpersisted Dropping state to persisted Down while
    SN has already completed Dropped.
  - If a recovered Down view is no longer present on SN, SN reports Dropped
    immediately. Coord then follows the same fast-forward path and pushes
    Dropped to all nodes, allowing QueryNode resources and the persisted Coord
    record to be cleaned up.
  - Unrecoverable → Coord transitions to Unrecoverable.
- **QN**: Ready / Unrecoverable
  - Ready → Coord does nothing.
  - Unrecoverable → Coord transitions to Unrecoverable.

### 1.5 Unrecoverable

**Entry Conditions:**
- Any node reports Unrecoverable while Coord is in Preparing, Ready, Up, or
  Down (automatic transition).
- Any node reports Down or Dropped while Coord is in Preparing or Ready
  (automatic transition).
- Manager calls `EnterUnrecoverable` from Preparing, Ready, or Up, for example
  when preempting an in-flight view or handling RequestRelease.

> QueryNode loss reaches active syncs via `OnQueryNodeLost`. Preparing fails
> and Dropping counts the node as cleaned up. Balancer node publications also
> invalidate held Ready targets after their QN syncs complete. A lost target
> enters Unrecoverable through the manager. Channel assignment handles SN
> unavailability independently of the per-view state machine.

**Automatic Behavior:**
1. Persist Unrecoverable to ETCD (if not already persisted).
2. If the shard has already received RequestRelease, the Manager immediately advances to Dropping, including when a node reports a failure after the release started. Otherwise, wait for the Manager to generate a replacement view before releasing protected resources.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Dropping | Manager calls EnterDropping (may be pushed atomically with a new view's Preparing) | Push Dropped to all nodes |

**Possible Peer States (and Coord's reaction):**
- **SN**: Preparing / Ready / Up / Down / Unrecoverable / Dropped
  - Coord ignores node reports while in Unrecoverable; waits for Manager to call EnterDropping.
- **QN**: Preparing / Ready / Unrecoverable / Dropped
  - Same as SN above.

> Note: Unrecoverable is a stable state. The Manager decides when to advance to Dropping, typically after generating a replacement view so both the old view's Dropping and the new view's Preparing can be pushed atomically.

### 1.6 Dropping

**Entry Conditions:**
- SN confirmed Down in the Down phase (automatic transition from Down).
- Manager calls EnterDropping from Unrecoverable (which itself can be reached
  from Preparing, Ready, Up, or Down).

**Automatic Behavior:**
1. Push Dropped to all nodes (SN + all QNs). When Coord enters from
   Unrecoverable, it forgets earlier node reports. A Dropped report that failed
   the activation does not count as the answer to this push.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Dropped | All nodes confirm Dropped | Delete the view from ETCD |

**Possible Peer States (and Coord's reaction):**
- **SN**: Preparing / Ready / Up / Down / Unrecoverable / Dropped
  - Preparing / Ready / Up / Down / Unrecoverable (Dropped push not yet delivered) → Coord re-pushes Dropped.
  - Dropped → Coord marks SN as cleaned up.
- **QN**: Preparing / Ready / Unrecoverable / Dropped
  - Preparing / Ready / Unrecoverable (Dropped push not yet delivered) → Coord re-pushes Dropped.
  - Dropped → Coord marks this QN as cleaned up; checks if all nodes are cleaned up.
  - QueryNode lost while Dropped is pending → Coord treats that QN cleanup as complete; checks if all nodes are cleaned up.

> Note: Dropping is NOT independently persisted. On Coord crash recovery, it recovers from Down or Unrecoverable and re-executes the Dropping flow.

### 1.7 Dropped

**Entry Conditions:**
- All nodes confirmed Dropped (automatic transition from Dropping).

**Automatic Behavior:**
1. Delete the view from ETCD.
2. After the ETCD deletion succeeds, destroy the state machine instance.

**Transitions:** None (terminal state).

**Possible Peer States (and Coord's reaction):** None (view has been removed from all nodes).

---

## 2. StreamingNode State Machine

StreamingNode persists Up recovery records for crash recovery. Each record is the
complete `QueryViewOfShard` received from Coord, including both
`QueryViewOfStreamingNode` and `QueryViewOfQueryNode`, so recovery retains the
complete shard topology without depending on a separate metadata source.

Each Up version has its own recovery record. With WAL replicas, Coord sends
ViewSync commands to the RW, which replicates the target to the ROs. All use
the same local state machine. The RW owns the recovery records and the
acknowledgements to Coord. Each RO reports its local transitions to the RW.
[WAL replica protocol](../wal/wal-replica-protocol.md#4-confirming-up-and-down)

StreamingNode resource acquisition exposes both successful and unrecoverable
callbacks. The handler wires them to `OnReady` and `OnUnrecoverable`, including
the crash-recovery path.

### 2.1 Preparing

**Entry Conditions:**
- Received Preparing sync signal from Coord via SyncQueryView.

**Automatic Behavior:**
1. Check replica information.
2. Transition growing segments to queryable state.
3. Check whether retained growing data can satisfy the QueryView's composite
   DataVersion, using the per-Segment Flush `streaming_version` handoff metadata.
4. Before reporting Ready, require no pending segment final commits and wait
   until the query runtime has applied the completed sealed notifications. This
   check also applies when reusing a runtime. Then prepare the shared BM25
   aggregate for this view's DataVersion before reporting Ready. An already
   materialized Oracle must complete this preparation; an unmaterialized lazy
   Oracle only advances its target until the first BM25 query. See
   [WAL input view readiness](../wal/streamingnode_vchannel_wal_view.md#9-queryview-readiness-and-version-ordering)
   and [IDF refresh](snview/idf_oracle_runtime.md#refresh-and-handoff).

A writer retries locally recoverable failures. If it cannot prepare this version
with the assigned resources, it reports its local Unrecoverable state to Coord.
With WAL replicas, each RO stays Preparing and retries the current version after
a local loading failure. The RW waits for every participating RO before reporting
Ready. An older Up version can continue serving throughout preparation.
[Preparation failure ownership](../wal/streamingnode_vchannel_wal_view.md#preparation-failure-ownership)

New acquisitions at or above the VChannel resource manager's highest accepted
DataVersion are eligible. An older acquisition requires a retained read base.
If a participating RO lacks that base, the first Up must wait for the base to
become available, a new target, or a change in membership. Existing Up leases
retain their resources.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Ready | Local resource preparation succeeded | An RO reports Ready to the RW. The RW reports Ready to Coord once all participants are ready. |
| Unrecoverable | Writer's local preparation classified as unrecoverable | The writer reports Unrecoverable to Coord. |
| Down | Received Down before preparation finished | Enter Down immediately. Ignore late preparation callbacks for this version. |
| Dropped | Received Dropped push from Coord (Coord aborted this view) | Release any prepared resources |

**Possible Coord States (and this node's reaction):**
- Coord in Preparing → SN continues preparing; normal scenario.
- Coord pushes Down → SN enters Down with no serving lease to drain.
- Coord pushes Dropped → SN transitions to Dropped (Coord has abandoned this view).
- Other signals → SN ignores (invalid transition).

### 2.2 Ready

**Entry Conditions:**
- Preparing resource preparation succeeded (internal automatic transition).

The SN waits for Up before planning. An existing Phase 2 plan
can use this exact version with a call reference and no timed lease. Dropping
waits for these references before releasing resources.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Up | Received Up after preparation | Activate the view once its recovery record is durable. |
| Down | Received Down before local activation | Enter Down immediately and retain prepared resources until Dropped. |
| Dropped | Received Dropped push from Coord | Release resources |

**Possible Coord States (and this node's reaction):**
- Coord in Preparing / Ready → SN waits for Up push.
- Coord pushes Up → SN transitions to Up.
- Coord pushes Dropped → SN transitions to Dropped.

### 2.3 Up

**Entry Conditions:**
- Received Up push from Coord.

**Automatic Behavior:**
1. The writer persists this view's recovery info under its full QueryView
   version. Recovery records for other Up versions are retained independently.
2. Activate the view for query plan generation.
3. Report Up to Coord.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Down | Received Down push and serving lease expired with no active query references | Stop accepting new queries. Tasks that already acquired segment handles may finish. |

**Possible Coord States (and this node's reaction):**
- Coord in Up / Down → SN does nothing; normal.
- Coord pushes Down → SN records the intent and waits for the serving lease and active query references before transitioning to Down.
- Other signals → SN ignores.

### 2.4 UpRecovering (StreamingNode-Only Proto State)

UpRecovering is defined in the proto enum (`QueryViewStateUpRecovering = 8`) but is only used by StreamingNode.
Coord and QueryNode never enter this state. For Coord-visible reporting, UpRecovering maps to Up
(Coord is unaware of UpRecovering and considers the view to be in Up state).

**Entry Conditions:**
- SN crash recovery: every persisted Up view is rebuilt into its own
  UpRecovering state-machine instance.
- WAL consumption has not yet caught up; growing segment data ([A2] portion) is incomplete.

**Automatic Behavior:**
1. Replay WAL from the checkpoint position to recover growing segments.
2. Do NOT serve queries (data is incomplete). SN query acquisition waits on
   local state notifications when a matching UpRecovering view is the only
   eligible candidate, then acquires an Up lease after recovery. Cancellation,
   recovery failure, teardown and shutdown terminate or wake the wait.
3. Multiple UpRecovering versions may coexist. After recovery, query planning
   selects the highest available Up version.
4. Resource preparation uses the same final-commit and applied-sealed-event
   readiness check before completing UpRecovering.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Up | WAL consumption catches up to current position | Begin serving queries |
| Down | Received Down during recovery | Enter Down immediately. A late recovery callback cannot activate this view. |
| Unrecoverable | local resource failure during WAL recovery (e.g., OOM) | Mark the view locally unavailable without reporting to Coord; retain persisted Up recovery info, and let the query path trigger replacement |

**Possible Coord States (and this node's reaction):**
- Coord considers this view to be in Up state (Coord is unaware of UpRecovering).
- Coord pushes Down → SN transitions to Down directly.
- Coord pushes Preparing (recovery scenario) → SN waits until WAL catches up and transitions to Up, then reports Up to allow Coord to fast-forward.
- Local recovery failure → SN remains locally Unrecoverable without reporting;
  Coord continues to consider the view Up until the query path triggers a
  replacement.

### 2.5 Down

**Entry Conditions:**
- Received Down while Preparing, Ready, UpRecovering or Unrecoverable. These states hold no timed serving lease. A Ready scope may still hold a call reference.
- Received Down while Up and completed local lease and query-reference drain.

**Automatic Behavior:**
1. Close query admission for this version. A Phase 2 request arriving after the transition must replan. Retain resources until Dropped.
2. Each RO reports its local Down to the RW. Once the RW has drained its own view and confirmed the participating replicas, it deletes any persisted Up record and reports Down to Coord. This includes a record retained after UpRecovering failed. A writer without WAL replicas removes any such record after local drain.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Dropped | Received Dropped push from Coord | Release all view-related resources |

**Possible Coord States (and this node's reaction):**
- Coord in Down / Dropping → SN does nothing; normal.
- Coord pushes Dropped → SN transitions to Dropped.

### 2.6 Unrecoverable

**Entry Conditions:**
- data_version check failed during Preparing (growing segments already
  flushed to sealed and released).
- local resource failure during UpRecovering (e.g., OOM while
  replaying WAL to recover growing segments).

**Automatic Behavior:**
1. When entered from Preparing, report Unrecoverable to Coord.
2. When entered from UpRecovering, do not report directly. Retain the persisted
   Up recovery information for a later restart retry and let the query path
   trigger replacement.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Down | Received Down after the view failed | Enter Down immediately and retain resources until Dropped. |
| Dropped | Received Dropped push from Coord | Release any prepared resources |

**Possible Coord States (and this node's reaction):**
- Entered from Preparing: SN waits for a retirement command after reporting the failure.
- Entered from UpRecovering: Coord still considers the view Up until the query
  path triggers replacement.
- Coord pushes Dropped → SN transitions to Dropped.

### 2.7 Dropped

**Entry Conditions:**
- Received Dropped and completed resource release in the local Dropping state.

**Automatic Behavior:**
Report Dropped to confirm resource release.

**Transitions:** None (terminal state; state machine instance destroyed).

---

## 3. QueryNode State Machine

The qv branch wires remote TransformLog consumption through a shared VChannel
buffer. Segment readiness waits for ordered catch-up application; queries still
wait for their own Transform MVCC boundary.

QueryNode is fully stateless with no persistence and no recovery process. It does NOT follow Coord Up/Down states — it can serve queries as soon as it reaches Ready. A local Dropping state waits for asynchronous segment release before reporting Dropped.

QN stores the complete pending report proto at the moment a state/progress
event occurs. `ConsumeReport` returns that immutable snapshot and clears it;
later local progress does not retroactively mutate an already-pending report.

### 3.1 Preparing

**Entry Conditions:**
- Received Preparing sync signal from Coord via SyncQueryView.

**Automatic Behavior:**
1. Resolve unmet Segment loading requirements through the unary batch
   `GetQueryViewSegmentLoadInfo` RPC (StorageV3, with indexes in the Manifest).
   QN batches pending IDs by Collection and receives a complete current snapshot
   or an independent error for each Segment. It validates the Manifest against
   the View's requirement, together with the matching statistics and certified
   Transform replay cursor. Compatible prepared ReadStates remain reusable;
   Ready Views do not poll metadata. See [resource preparation §7](qnview/querynode_queryview_resource_preparation.md#7-on-demand-loading-metadata).
2. Asynchronously load segments from object storage.
3. Subscribe to the pure delete stream from SN, apply its ordered Entries and
   establish catch-up using SyncUp and the required Transform MVCC boundary.
   SyncUp also advances intervals without Deletes. Receipt while preceding
   Deletes remain queued does not establish readiness; see
   [SyncUp semantics](../wal/transform_log.md#3-entry-and-syncup-semantics).
4. Mark segments ready only after base loading and the required Transform
   catch-up/application are complete; report the latest accumulated
   ready subset to Coord via `ready_segment_ids` in responses.

This catch-up gate prevents a newly serving view from exposing its historical
replay backlog to queries. It is a point-in-time condition, not a guarantee of
zero query waiting after later writes; per-query MVCC checks remain required.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Ready | All segments loaded and required Transform catch-up applied | Report Ready to Coord |
| Unrecoverable | Resource preparation failed (OOM, disk full, etc.) | Report Unrecoverable to Coord |
| Dropped | Received Dropped push from Coord (Coord aborted this view) | Release loaded resources; disconnect delete stream |

**Possible Coord States (and this node's reaction):**
- Coord in Preparing → QN continues preparing; normal.
- Coord pushes Dropped → QN enters local Dropping, then reports Dropped after segment release completes.
- Other signals → QN ignores (invalid transition).

### 3.2 Ready

**Entry Conditions:**
- All segments loaded successfully (internal automatic transition from Preparing).

**Automatic Behavior:** None; can serve query requests. QN serves queries in Ready state — query plans are generated by SN, and QN only needs data to be ready.

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Dropped | Received Dropped push from Coord | Release segments; disconnect delete stream |

**Possible Coord States (and this node's reaction):**
- Coord may be in any state (Preparing / Ready / Up / Down / Dropping).
- QN is unaware of Up/Down; QN continues to serve as long as it is Ready.
- Coord pushes Dropped → QN transitions to Dropped.
- Other signals → QN ignores.

### 3.3 Unrecoverable

**Entry Conditions:**
- Resource preparation failed during Preparing (OOM, disk full, etc.).

**Automatic Behavior:**
1. Report Unrecoverable to Coord.
2. Retain already-loaded resources without rollback (waiting for Coord to orchestrate unified cleanup).

**Transitions:**

| Target State | Trigger | Transition Behavior |
|---|---|---|
| Dropped | Received Dropped push from Coord | Release all resources |

**Possible Coord States (and this node's reaction):**
- Coord in Preparing / Unrecoverable / Dropping → QN does nothing; normal.
- Coord pushes Dropped → QN transitions to Dropped.

### 3.4 Dropped

**Entry Conditions:**
- Received Dropped push from Coord and completed the local segment release.

**Before reporting Dropped:**
1. Withdraw query admission and wait for this View's segment queries and
   preparation operations to finish.
2. Release its references and wait for unshared or already-closing segment
   owners to finish physical destruction. Segments still shared by other Views
   may remain; synchronous field/index/ReadState pruning is not required.
3. Release its buffer/runtime references and report Dropped to Coord.

**Transitions:** None (terminal state; state machine instance destroyed).

## Collection teardown control

State identifies the lifecycle stage; QueryViewMeta.control supplies monotonic
transition policy. After explicit release/drop withdraws collection load intent, the DDL callback requests
teardown directly on resident shard managers with preempt_serving_lease. Replica removal or
suspension with collection intent still present retains default control.
Up still enters Down. An existing Down persists and resends the new control.
SN withdraws admission immediately and skips only the time-based lease gate;
active call references and execution/resource completion remain mandatory.
Dropping/Dropped never regress. Ordinary handoff retains default control.
