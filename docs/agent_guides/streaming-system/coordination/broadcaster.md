# Broadcaster

Executes cross-PChannel atomic broadcast for DDL/DCL messages with resource locking, ACK tracking, and callback execution. Singleton running inside StreamingCoord.

## Broadcast API

The agreed [schema-handoff refactor](../../../design-docs/design_docs/qviews/schema_evolution.md)
uses the durable ALTER message and ordered ACK callback as the target-schema
source for DataCoord and QueryView planning. Its in-process target projection
is new work, not an existing historical-schema API. Completed task cleanup is
not a permanent schema store; all new GC coordination is deferred in that design.

Callers use `broadcast.StartBroadcastWithResourceKeys(ctx, resourceKeys...)` to obtain a `BroadcastAPI`, which acquires resource key locks and returns after WAL-based DDL is ready. The caller then constructs a `BroadcastMutableMessage` with its data VChannels (`WithBroadcast`), or with none (`WithControlChannelBroadcast`) for a CChannel-only broadcast, and calls `Broadcast()`. The broadcaster adds the CChannel to the header of every broadcast, so callers never pass it. `Close()` releases locks if no broadcast was issued.

The ordinary broadcast entrance rejects non-primary clusters with `ErrNotPrimary`. For local operations, `broadcast.StartUnreplicableBroadcastWithResourceKeys`: it is accepted on any replicate role, and its message must carry the `Unreplicable` (`_ur`) property, so it is written to the local WAL and never replicated (used for resource group DDL and local Flush/FlushAll). ForcePromote has a separate secondary-only entrance. See [Local Flush Control](../wal/local-flush.md) for abort-and-replay semantics.

## Broadcast Flow

1. **Lock**: Acquire ResourceKey locks in sorted order (Domain, then Key). An exclusive request wins over a shared request for the same resource. SharedCluster is added unless a cluster key is already present.
2. **Persist**: Stamp BroadcastID, ResourceKeys and the CChannel into the broadcast header, create task in PENDING state, persist to catalog. Once persisted, the broadcast is guaranteed to eventually complete even across crashes.
3. **Append**: `broadcastScheduler` dispatches the task to a worker that calls `AppendMessages()` to write to all target PChannels. Local Flush aborts incomplete receiving transactions instead of waiting for their source Commit, so ForcePromote uses the existing worker pool.
4. **FastAck**: With `AckMode == BroadcastAckModeNone`, the broadcaster self-acks all VChannels using the append results. With SYNC_UP or BARRIER, it waits for the StreamingNode consumer ACK on each VChannel.
   An ack can carry a consumer result in `BroadcastAckRequest.extra` (`google.protobuf.Any`). The task stores it in the `AckedCheckpoint.extra` of the VChannel and persists it with the task. The first ack of a VChannel decides the extra, and a repeated ack does not change it. The ack callback reads it from `message.AppendResult.Extra`, also after a StreamingCoord restart. FastAck and legacy acks carry no extra. Today only the StreamingNode ack of a `KV` (primary key) CreateIndex on a data VChannel carries one (`CreateIndexAckResult`).
5. **AckCallback**: CChannel ACK enqueues the task into `ackCallbackScheduler`; a broadcast without CChannel is enqueued when all target VChannels have ACKed. The callback executes only after all VChannels are ACKed. For tasks with conflicting ResourceKeys, callbacks execute in CChannel TimeTick order. Callbacks retry with exponential backoff until success.
6. **Tombstone & GC**: After AckAll succeeds, the scheduler retries TOMBSTONE persistence independently. Only a successful save releases DDL admission locks and wakes callers. `tombstoneScheduler` removes checkpoint-eligible tasks when their TTL expires or their count exceeds `maxCount`, evicting smaller BroadcastIDs first for count pressure (see below).

Both `ackCallbackScheduler` and `tombstoneScheduler` use unbounded
`typeutil.MultipartQueue` inboxes. A short mutex protects enqueue and queue
exchange; task inspection, resource locking, callbacks, and GC run outside that
mutex. ACK enqueue and callback completion send coalesced, nonblocking wakeups.
The ACK loop drains its inbox before each scheduling pass, appending new tasks
after existing blocked tasks to preserve FIFO scheduling for conflicting keys.
Each pass retries every blocked task: a task that cannot acquire
all its keys keeps its place on every conflicting key for this pass. For
example, if (A,B) waits on A, (B,C) waits behind it and a writer on C also
waits. Compatible shared readers and disjoint tasks can proceed. The pass
logs one rate-limited summary of blocked tasks.
Tombstone GC remains timer-driven.

## Idempotent Broadcast

A broadcast message carrying the `_ik` idempotency key property is additionally indexed by that key. A later broadcast presenting the same key short-circuits: it creates no task, **waits for the original broadcast's ack callback to complete**, and returns the ORIGINAL broadcast's result, with the original message in `BroadcastAppendResult.Duplicated`. The lookup and the registration are one critical section on the manager's lock, so two concurrent same-key requests cannot both miss regardless of which resource keys they hold. The wait is what makes the duplicate answer equivalent to a fresh one: the original is not always serialized in front of the retry by a resource lock — a retry that raced a rename holds the stale name's lock, and a replicated task bypasses DDL admission locks — and without the wait such a retry would be answered with a broadcastID whose effects (for import, the job created in the ack callback) do not exist yet. After the wait, `AppendResults` is rebuilt from the original's persisted per-vchannel checkpoints and is never nil, so a caller that only reads append results cannot tell a duplicate from a fresh broadcast. The wait is bounded by the request context; a caller whose context expires gets its own timeout, not an unbacked ID.

**The scope is an identity chosen by the caller, not the broadcast's lock keys.** It is `(messageType, the scope the caller bound the key to)`, where the scope is built by one of `message.New{Cluster,Database,Collection}ScopedIdempotencyKey` and carries an object **ID**. `messageType` is added by the broadcaster, because CreateIndex and DropIndex on one collection would otherwise share a scope and the second would be silently swallowed. The scope itself comes from the caller, because only the caller knows what its operation acts on.

Both halves of the name-vs-identity problem an earlier design had are closed by this:

- **Rename.** `RenameCollection` keeps the collectionID and changes the name (and can move the collection to another DB). The scope is the ID, so the key stays bound to that collection and a retry naming the renamed collection still resolves to its original broadcast. This is a statement about the scope, not about stale names: an entry point that resolves a name to an id — `importTask.PreExecute` does, through the proxy meta cache — rejects a retry still carrying the old name before it reaches the broadcaster at all. That request fails; it does not import twice.
- **Drop and recreate under the same name.** The recreated collection has a new ID, so the scope differs and the lookup MISSES: a fresh task is created, which is the correct outcome — the two requests target different collections. Import still compares the decoded `collectionID` on a hit, but as an invariant check against an encoding or scoping bug, not as a semantic guard.

There is no unscoped key: `WithIdempotencyKey` takes an `IdempotencyKey`, which only the scoped constructors produce, so a caller cannot ship a key that silently deduplicates cluster-wide by omission. Choosing `NewClusterScopedIdempotencyKey` is a decision that reads as one.

**What the caller now owes, in exchange:** the scope axis and the lock axis are no longer the same thing. The serialization guarantee above holds only if the exclusive lock the broadcast takes actually covers the object the key is scoped to. Import satisfies this (collection scope, `ExclusiveCollectionName` on that collection); an adopter that scopes to one object while locking another gets no serialization, and two concurrent same-key requests can both miss. This is a documented obligation, not an enforced one.

When a caller relies only on the WAL `_ik` index, **its validation runs before that lookup**. Identified Proxy writes also use the earlier MixCoord lookup described below. A caller enforcing a limit that its own original request is still counted against will therefore reject that request's retry, and the retry cannot recover the original `broadcastID` -- import's `dataCoord.import.maxImportJobNum` is exactly such a limit. The contract for a client is to retry the same key once the limit frees up; minting a fresh key on the rejection is what duplicates the work.

**The one case that rule does not cover is a failed original.** The duplicate branch resolves a key to the original ID without consulting that job's state, so if the original ended `Failed`, every retry under the same key returns that same failed ID for the rest of the window and the client never makes progress. That is ordinary idempotency semantics -- the key names an attempt that did happen -- but it is the one situation where a fresh key is the correct move rather than the duplicating one. A client that generalizes the rule above will spin instead. `ImportV2` logs the original job's state on a handler-level dedup hit so an operator can tell a key stuck this way from one waiting on a healthy job.

The index lives and dies with the task entry. Tombstones are eligible for deletion
only after every participating WAL checkpoint has passed the broadcast.
`streaming.walBroadcaster.tombstone.maxLifetime` (24h by default) is the age
threshold for deleting eligible tombstones. `maxCount` (8192 by default) bounds
the remaining eligible tombstones and can shorten their retention by evicting
smaller BroadcastIDs. Recovery resets the in-memory age clock, while checkpoint
lag can extend retention indefinitely. Subsystems returning retained IDs
(currently BulkImport) must account for this extension in their own metadata
retention; `maxLifetime` is neither a minimum nor an upper bound on the
idempotency window.

Replicated tasks are indexed too: the query path is unreachable on a secondary (`WithResourceKeys` rejects non-primary clusters), and indexing there lets a promoted secondary honor pre-failover keys.

### Retrying a Proxy write across MixCoord failover

Proxy assigns an identity after authentication, before request mutation.
Without a caller key it lasts for one incoming request. A caller key also
binds the authenticated principal, effective database, operation and input.
An explicit database takes precedence over the connection default.
Cluster-wide gRPC operations ignore the connection default. The Proxy client
derives one identity per write RPC and step, including each collection
in Flush and each index in REST CreateCollection. A multi-collection Flush
binds the ordered list of resolved collection IDs before the first write,
including aliases. A different input for a bound key fails.

Resolve REST defaults before fingerprinting the input. In particular,
RestoreSnapshot defaults the source and destination databases independently.
For REST CreateCollection, the first write returns the original collection ID
from the broadcast or the matching existing collection. Proxy checks this ID
before each CreateIndex and LoadCollection so an unfinished step cannot
follow a name reused by another collection.

Import follows its collection ID across renames. Its existing WAL key scopes
the raw caller key to the collection, even across users. Choose distinct
keys across users on the same collection. A broadcast already bound to
another principal's DDL identity rejects that key while the binding is live.

MixCoord advertises support in its session. Old clients and old servers
keep their existing contracts. A logical RPC cannot switch between peers
with different capabilities during a retry. A lookup answered locally for
a legacy peer does not start the retry window or bind the first write to
that peer. Complete the rollout before
relying on replay across requests, and drain pending writes before downgrade.

For a caller-supplied key, Proxy can query a final status after authorization
and before checking mutable state such as a field name, collection load
state or the old password on a credential update. When the write binds a
collection ID, resolve it before the lookup as well. Only an explicit
miss continues to normal validation. A field-based DropIndex that finds no
index records its successful no-op before replying. Both modes run under
the same per-key lock as the write and bypass the write handler. Proxy sends
no writable payload and never sends either mode to legacy peers.

MixCoord checks the active owner, broadcast index and any relevant receipt
before re-entering a handler. The pending task carries the binding and prepared
result fields on a detached catalog copy. WAL and replication continue to use
the original message. A retry waits for the callback and durable TOMBSTONE.
It recovers IDs and positions from the original message and checkpoints, and
evaluates the original primary-key index ACKs. File distribution and partial
partition release must finish their post-ACK work before returning success.

A successful no-op also needs a durable answer, or a repeated drop could
delete a replacement. These answers and post-ACK results use conditional
MetaKV receipts. Pin changes and export job creation commit the receipt in
the same transaction as the business record. An export reservation identifies
a source pin only. A retry extends the original pin if necessary to cover
the new job deadline and still needs the final job ID. A failed Flush part
write leaves the manifest unpublished. A transient storage error resumes
from the broadcast before retrying the result write. For in-cluster
restore, the broadcast supplies the job ID and snapshot generation. The ACK
callback pins that generation locally on each cluster using the job ID.
Request bindings and receipts stay local to the cluster that accepted the
request. They do not deduplicate a resubmission after a CDC switchover.

Register each new write RPC's response constructor, post-ACK requirement
and supported preflight modes together in `internal/util/ddlrequest/methods.go`.
Check `TestDDLRegistry`, caller fan-out, validation before the RPC, any
pre-broadcast side effects, business failures after ACK, and the response
reconstruction in `internal/coordinator/ddl_request.go`. Exercise retries
through the public entry point, including changed inputs and replacement
objects. See `TestDDLRetry` for live failover.

## Tombstone GC: TTL, eligible count, and persisted WAL checkpoints

Issue [#54425](https://github.com/milvus-io/milvus/issues/54425) exposes a gap
between task completion and WAL recovery. A callback may finish while an earlier
unfinished message or Summary publication holds the durable WAL checkpoint back.
Deleting the tombstone by age or count alone then allows replayed replicated ACKs
to recreate the task, rebuild a partial ACK bitmap, or schedule its callback again.

Apply the same GC rule to **all** tombstones: primary broadcasts, replicated
broadcasts on a secondary, and local unreplicable broadcasts. For tombstone `T`:

```text
checkpointEligible(T) = for every VChannel v in T's broadcast header:
    persistedCheckpoint[ToPhysicalChannel(v)].TimeTick
        > T.AckedCheckpoints[v].TimeTick

0. Exclude locally bound DDL tasks younger than ddlrequest.Retention.
1. Delete checkpoint-eligible tombstones whose age >= maxLifetime.
2. If the remaining checkpoint-eligible count exceeds maxCount,
   delete the smallest BroadcastIDs until that count is at most maxCount.
```

Automatic retries stop after five minutes per logical RPC. Local DDL
tombstones and receipts have an eleven-minute retention floor covering a
caller resubmission within five minutes, its transport retries and clock skew.
The exception is an input rejection before registration under a Proxy-generated
key. It protects only one transport retry window plus clock skew (six minutes).
Absent or ambiguous transport metadata keeps the full retention period.
A new submission beyond the window has no deduplication guarantee.
Count pressure can temporarily exceed maxCount during this protection period.

TimeTick is the PChannel's LSN. Use each receiving channel's local broadcast
TimeTick, including CChannel; neither the source replication TimeTick nor
MessageID ordering participates in this comparison. When several VChannels
share a PChannel, its checkpoint must pass every corresponding broadcast copy.
Equality is insufficient. Missing checkpoints and missing/zero legacy ACK
positions retain the tombstone because they cannot prove eligibility.
Legacy tombstones without ACK positions remain permanently retained; advancing
WAL checkpoints cannot make their missing positions known. They continue to
participate in periodic GC checks, with the associated catalog-read cost.

GC runs on `checkInternal` ticks, rather than on each newly enqueued tombstone.
The ACK scheduler releases its resource keys after persisting TOMBSTONE and
before acquiring the tombstone queue mutex.
Completed callbacks enqueue into an unbounded `typeutil.MultipartQueue` protected
by a short mutex. Enqueue records the age timestamp while holding that mutex,
preserving FIFO age order across concurrent callbacks. At each GC tick, the
scheduler swaps out the pending queue under the mutex, then merges and processes
it outside the mutex. New arrivals stay in the new queue until the next tick.
Neither checkpoint reads nor tombstone deletion hold the queue mutex, so slow GC
cannot make callbacks retain their resource-key locks while waiting to enqueue.
The queue has no capacity backpressure; it can grow when GC falls behind.
Shutdown does not wait for it to drain: tasks were already persisted as TOMBSTONE
before enqueue and are reconstructed during coordinator recovery.

Before catalog access, the scheduler checks its in-memory queue: an empty queue,
or a queue whose total count is at most `maxCount` and whose oldest enqueue time
has not reached the TTL, needs no GC. Either TTL expiry or total count pressure
triggers checkpoint collection; total count is only a cheap precheck, not the
eligible quota. Retained entries preserve enqueue order for this age check.
Each triggered GC pass first lists all PChannels from the
StreamingCoord catalog, then reads each persisted `WALCheckpoint` through
`StreamingNodeCataLog.GetConsumeCheckpoint`. StreamingCoord constructs that
catalog with the same cluster MetaKV root used by StreamingNode. This requires
no StreamingNode RPC, new metadata key, protobuf field, or catalog interface.
The pass collects the checkpoint map before deleting any task and discards it
afterward. A read failure aborts the pass without deleting tombstones. A channel
missing from the collected map blocks only tombstones involving that channel.
No manager/task lock is held during catalog reads. Under monotonic WAL checkpoint
publication, advancing checkpoints during the pass only makes this map conservative;
a cross-channel atomic snapshot is unnecessary.

The checkpoint gate applies to both age and count eviction. Blocked tombstones
do not count toward `maxCount`, so the total retained count can exceed that limit.
Expired eligible tombstones leave the quota before count eviction is selected,
avoiding unnecessary eviction of younger tombstones. Count eviction orders by
BroadcastID, not callback completion or enqueue time. A blocked tombstone
does not prevent eligible, unrelated tombstones from being collected.
A pass marks the selected tasks DONE and deletes their keys with one catalog
call, which commits them in transactions of at most `metastore.maxEtcdTxnNum`
keys instead of one etcd write per tombstone. A save racing the deletion writes
DONE, which the catalog turns into a removal. The catalog retries until its
context ends, so deletion fails only on shutdown; the entries are then retained
and recovery collects the keys that remain. Task and idempotency-index removal
follow a successful deletion.

The existing retention clock starts when the scheduler receives the persisted
TOMBSTONE. It is not stored in the task proto: coordinator recovery starts a new
TTL clock. Count eviction still applies immediately after recovery. This avoids
a format change while allowing age-based retention to extend across restarts.
StreamingNode restart/handoff before checkpoint advancement therefore still sees
the retained tombstone when it replays partial or complete sets of ACKs. Existing
ACK lookup suppresses those messages.

The physical LastConfirmedMessageID in a WAL checkpoint can precede broadcasts
already covered by its TimeTick. During startup, `runBoundedRecovery` therefore
observes only scanner output whose local TimeTick is strictly greater than the
recovered checkpoint's TimeTick. The filter runs after ordering and transaction
assembly, preserving old transaction fragments needed by later commits. This
prevents the overlapping completed prefix from generating new broadcast ACKs
after tombstone GC. RecoveryBarrier recognition and the retained live scanner
remain unchanged; ordinary readers are unaffected.

GC uses only published V2 checkpoints. A V1 checkpoint can still rewind to
an earlier inclusive DataCoord seek, even before migration saves its replay
anchor. GC retains every tombstone involving that PChannel throughout migration.
The first V2 checkpoint has a zero TimeTick. The tombstone becomes eligible
when replay publishes a completed TimeTick past its ACK on every channel.

The checkpoint proves completion of the consuming ACK needed to advance that
prefix. It does not drain all historical RPC attempts. Retaining eligible
tombstones additionally protects against delayed duplicate requests, including
server-side ACK handlers that survive client cancellation. This protection lasts
until TTL expiry or eligible-count eviction; TTL is not a guaranteed minimum.
This is a bounded operational protection,
not an exactly-once guarantee against arbitrarily delayed requests. Epoch fencing,
append deduplication, and changes to checkpoint ownership
publication are outside this fix. The rule assumes recovery uses the published
checkpoint and that its logical position does not regress across ownership changes.

Regression coverage must check TTL expiry and count pressure independently,
smallest-ID eviction with out-of-order enqueue, exclusion of blocked tombstones
from the quota, TTL deletion before count eviction, zero-limit behavior,
skipped catalog access when neither age nor count triggers GC,
concurrent enqueue during queue exchange, callback resource-lock release while GC
catalog I/O is stalled, enqueue-time TTL preservation, shutdown with pending entries,
checkpoint behind/equal/ahead, per-channel local timestamps, missing/legacy
positions, catalog read/delete failures, partial/all-channel ACK replay,
coordinator recovery and checkpoint term changes during handoff. New replicated
broadcasts must still be recoverable through the existing ACK path. Startup
replay must suppress ACKs at or before the recovered checkpoint while preserving
broadcasts and committed transactions beyond it and the transition to live replay.

## Import Completion

Import, CommitImport, and RollbackImport include CChannel alongside the business
VChannels so replicated callbacks share an ordered copy. Coordinator-owned
CommitImport uses SYNC_UP so query MVCC publication precedes consuming ACK.
An ACK can arrive on a replica before the ImportJob exists. The broadcaster
publishes each business VChannel's TimeTick to its pending index only after
`SaveBroadcastTask` succeeds. Recovery rebuilds the index from durable
`BroadcastTask.AckedCheckpoints`. `PendingCommitImportAckTimeTick` reads only
this index and returns the earliest nonzero position for the collection, job
and channel across overlapping broadcasts. A missing position yields zero.

DataCoord AckAll persists Committing and `ImportJob.TransformCommitTimeticks`
in one write before staging, publication or the legacy consumer-owned return.
Retries preserve the earliest nonzero fence per channel. Until the broadcast
reaches durable TOMBSTONE, Transform projection takes the earlier nonzero
fence from the index and the job. Coordinator-owned AckAll then updates
segment visibility with each business VChannel's own
commit TimeTick, synchronously publishes the resulting DataView, then persists
Completed. QueryView readiness is waited by Load/Refresh, not this callback.
Failures keep the broadcast task
retryable. New Import jobs persist `commit_by_coordinator=true`; no StreamingNode
per-channel RPC or L0 materialization is required for these jobs. Absent/false
flags retain legacy FastAck so the callback can enter Committing.
BroadcastAckModule calls HandleCommitVchannel
before Ack on each business VChannel, and the checker completes the job after
all channel commits. The RPC is a no-op for new jobs when sent by old nodes.
Both the RPC and the callback treat a job that importMeta no longer holds as
already committed and garbage collected, except on a CDC secondary, where the
replicated CommitImport can precede the local job and the caller keeps waiting.
A secondary that already garbage collected the job waits forever. A GC tombstone
(#54425) is the follow-up that closes this case.
See [Import commit ownership](../../../design-docs/design_docs/wal/broadcast_ack_module.md#8-import-commit-ownership).

## Resource Key Locking

Each ResourceKey has: **Domain** (resource type), **Key** (entity identifier), **Shared** (read vs exclusive). Local broadcasts acquire SharedCluster unless they already specify a cluster key.

Domains: `Cluster`, `DBName`, `CollectionName`, `Privilege`, `SnapshotName`.

Shutdown cancels admission, including channel and resource-key waits.
An exclusive cluster guard waits briefly for admitted broadcasts while ACK,
observation and callbacks remain active. The drain reserves time for gRPC
and component shutdown. An interrupted identified RPC returns Unavailable
so Proxy can rediscover MixCoord and retry with the same key. A registered
task retains ownership of its resources even if the RPC stops waiting.

ForcePromote retains ExclusiveCluster in the same resource-lock domain as other
broadcasts. Local Flush does not wait for source transactions, so promotion needs
no separate admission lock or worker. See [Local Flush Control](../wal/local-flush.md).

Reuse these keys for local API concurrency: the collection key serializes local
Flushes on the same collection, and ExclusiveCluster excludes FlushAll/ForcePromote
from other local broadcasts. No extra FIFO order is promised between independent
collections. Replicated DDL bypasses these entrance locks, so cross-cluster races
still require WAL lifecycle ordering and consuming ACKs; adding another local
admission lock cannot substitute for that protocol.

See [Message Semantic Docs](../message/message.md) for per-message ResourceKey usage.

## BroadcastTask State Machine

```
PENDING → TOMBSTONE → DONE (removed from catalog)
REPLICATED → TOMBSTONE → DONE (removed from catalog)
```

- **PENDING**: Created, awaiting WAL append and ACK. After append, FastAck self-acks all VChannels immediately in NONE mode. SYNC_UP and BARRIER wait for consuming-side ACK.
- **REPLICATED**: Task created on secondary cluster from replicated ImmutableMessage without DDL admission locks. Execution order guaranteed by CChannel TimeTick ordering in `ackCallbackScheduler`.
- **TOMBSTONE**: All ACK callbacks complete, resource locks released. Awaiting GC.
- **DONE**: Removed from catalog.

## Key Packages

- `internal/streamingcoord/server/broadcaster/` — `Broadcaster`, task scheduling, resource locking, ACK callbacks, singleton accessor

## Collection Flush Completion

DataCoord Flush uses the unreplicable broadcast entrance and broadcasts ManualFlush with `_ur` and AckSyncUp to the collection's business
VChannels under shared DB and exclusive collection-name locks. The broadcaster
automatically includes CChannel; its copy has no data to flush. The business-channel Ack
waits for both L1 and L0 completion, without waiting for global recovery checkpoint
publication. Flush returns an empty pending segment list and preserves the existing
flushed-segment listing. See [Flush API completion](../../../design-docs/design_docs/wal/broadcast_ack_module.md#flush-api-completion).

## Consuming ACK order

StreamingNode preserves FIFO order within each business VChannel and the
CChannel. Ordinary PChannel-level copies wait for earlier consuming ACKs
and gate later ordinary copies until their own ACK. BARRIER fences later
L1/L0 output in scope until its local ACK succeeds. Ordinary control copies have no
data fence. Coordinator resource keys continue to order callbacks.
See [Broadcast ACK ordering modes](../../../design-docs/design_docs/wal/broadcast_ack_mode.md).

### ForcePromote repair

A standby may have only one shard of a collection creation or restore.
A later BARRIER on that shard cannot pin a DataView until the collection is
Created. Waiting for this ACK before promotion would prevent the coordinator
from repairing the missing shard. The BARRIER can also hold back a flush
needed by another replicated broadcast that has never sent an ACK.

Before acknowledging ForcePromote, each StreamingNode calls the dedicated
`Observe` RPC with **every unfinished earlier replicated copy** on its
PChannel in WAL order, including copies still waiting for exclusive ownership.
The node normally sends one batch and splits large backlogs at an estimated
4 MiB per batch. The coordinator validates the whole request, groups copies
by BroadcastID in first-seen order and saves each task's newly observed
VChannels in one catalog write per batch. The first observation or consuming
ACK registers the task on the standby. The coordinator stores the local WAL
position in `BroadcastTask.observed_checkpoints` (field 5)
in the existing `streamingcoord-meta/broadcast-task/<broadcastID>` row.
Each slot corresponds to one entry in `BroadcastHeader.VChannels`.
A missing slot or zero TimeTick means there is no observation.

The node clones each pending owner under the queue lock and releases the
lock before the RPC. It retains every clone until the RPC returns.
This keeps the replay checkpoint behind each copy and prevents tombstone
GC even if its consuming ACK completes concurrently.
A retry resumes at the failed batch and skips completed copies. A retry of
the promotion ACK alone never resends successful batches. Only ForcePromote
may overtake ordinary ACKs. A replayed FlushAll continues to gate later
ordinary copies, including repair appends.

| VChannel state | Durable evidence | Repair action |
| --- | --- | --- |
| Missing | No ACK or observation | Append the missing copy |
| Observed | Observation checkpoint only | Wait for the original copy to finish consuming |
| Acked | ACK bitmap or checkpoint | Skip the copy |

An observation never downgrades an ACK, runs AckOnce, pins a DataView or
schedules AckAll. The consuming ACK clears the observation and records the
ACK checkpoint, including the pinned DataVersion for a BARRIER business copy.

After all promotion ACKs, the coordinator snapshots incomplete PENDING and
REPLICATED tasks excluding active promotions and sorts them in ascending
BroadcastID order:

1. Persist `Ignore=true` via `MarkIgnore` for every superseded
   AlterReplicateConfig before any supplement can unblock it.
2. Process tasks serially in ascending BroadcastID order. Strip replication
   headers only from missing copies and submit them to the broadcast
   scheduler; when all copies were already observed or ACKed, wait directly
   for durable TOMBSTONE. Every pre-promotion task reaches durable TOMBSTONE
   before the final ForcePromote callback publishes the new configuration.

After repair, the final ForcePromote callback acquires `ExclusiveCluster`
with non-blocking `FastLock` attempts. It waits for a key release or a short
retry interval and stops on cancellation. This lets unrelated `SharedCluster`
callbacks run while an earlier reader still holds the cluster key. Each
AckAll retry reads the current broadcast message so an older configuration
sees a concurrent `MarkIgnore` update.

**Rolling upgrades fail closed.** An older coordinator returns
`Unimplemented` for `Observe`. No copy is acknowledged by that request,
and ForcePromote waits until each pending copy is observed or consumed.
Upgrade coordinators first, including failover targets, to keep promotion
available during the rollout. Older StreamingNodes retain their ACK ordering.
Coordinator downgrade is unsafe while unfinished etcd tasks carry
`observed_checkpoints` or a superseded ForcePromote carries `Ignore=true`.
Wait for those tasks to reach durable TOMBSTONE before downgrading.
See [WAL observation order](../../../design-docs/design_docs/wal/broadcast_ack_module.md#3-wal-observation-order).

## Coordinator ACK lifecycle

No production DDL registers a business AckOnce callback, including
TruncateCollection and CommitImport. The generic hook remains available for
framework tests. BARRIER preparation serializes duplicate attempts on the
same task and VChannel. Pinning runs outside the task mutex, so other
VChannels and the CChannel can advance. Retries reuse the channel's original
position and any pinned version even if the catalog response was lost.

A durable CChannel ACK establishes the task's place in AckAll scheduling.
The callback waits for all durable positions and any recovered references.
AckAll may retry using the same pins. On success the task retries only the
TOMBSTONE write and releases the pins once it is durable. A restart before that write
can replay AckAll, so callback effects must remain idempotent. Shutdown waits
for running callbacks before releasing outstanding references.

TruncateCollection V2 and DropPartition V1 use SYNC_UP. Each business ACK
records its local WAL cut after prefix flush. Neither has an AckOnce callback.
Both retire segments in CChannel-ordered AckAll after earlier
CommitImport publication and the restore check. Truncate applies each
persisted shard TimeTick, skips uncommitted imports (including pre-staged
groups awaiting a commit fence with `CommitTS == 0`) and waits for QueryView
handoff. DropPartition retires all segments in the target partition on
each acknowledged business shard, including uncommitted imports.
See [retirement and replay](../../../design-docs/design_docs/wal/broadcast_ack_module.md#truncate-and-partition-drop).

Compaction uses `broadcast.HasPendingBroadcast(collectionID, message.MessageTypeTruncateCollection)`
to skip manual and automatic merges during a truncate. The `pendingBroadcastIndex`
starts tracking a BroadcastID at primary registration or, on a standby, at
the first observation or consuming ACK. Tracking ends when TOMBSTONE
persistence succeeds. Recovery rebuilds the index before scheduling
tasks. A failed save keeps the entry, and completing one of two overlapping
truncates leaves the other in place. Tombstone GC can run later. During rolling
upgrades auto compaction still honors `CollectionOnTruncatingKey` and AckAll
clears that legacy property.

BARRIER business copies pin the DataView before saving the ACK. Recovery must
reacquire every recorded version for unfinished tasks, regardless of message
type. Legacy checkpoints with no version retain only the original cut.
See the [DataView pin and recovery contract](../../../design-docs/design_docs/wal/broadcast_ack_module.md#coordinator-dataview-pins).
