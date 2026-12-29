# MEP: Create and drop the primary key index

- **Created:** 2026-10-28
- **Author(s):** @bigsheeper
- **Status:** Under Review
- **Component:** Proxy, DataCoord, StreamingCoord, StreamingNode
- **Related Issues:** #52305

## Summary

A user enables the primary key index of a collection with
`create_index(field=<pk>, index_type="KV", params={"unique": True})` (wire:
`index_type="KV"`, `unique="true"`) and removes it with `drop_index` (by
`index_name`, or drop-all). This document describes how the create reaches every
vchannel, where each vchannel decides whether it can enable the index, how the
decisions come back to DataCoord, and how DataCoord removes an index that
failed.

The first phase has no backfill. So the index can start on a vchannel only at a
position where the vchannel holds no row. The CreateIndex goes to every
vchannel of the collection. Each streaming node decides "empty" at the WAL
position of the CreateIndex, from a one-way write history in the vchannel meta.
It sends the decision back with the broadcast ack. The ack callback in
DataCoord writes the index state once: Finished when every vchannel enabled the
index, Failed otherwise. The index inspector broadcasts a DropIndex for a
Failed index. The create RPC returns the reason of the failure.

The lifecycle after the create (truncate, import and restore rejection, the
removal of the objects of a dropped index) is in [lifecycle.md](lifecycle.md).

## Motivation

The index of a vchannel must hold the primary key of every live row of the
vchannel. A key that the index does not hold gives no companion delete, and the
duplicate row stays (see [write path](write-path.md)). Without a backfill, the
only safe start is an empty vchannel.

Three facts make the create hard:

1. A check in DataCoord before the broadcast is a check-then-act. An insert can
   reach the WAL after the check and before the CreateIndex. Only the vchannel
   itself can decide at the exact position of the CreateIndex.
2. A broadcast that is persisted can not be rejected. Each vchannel handles
   it at a different time, so the vchannels can come to different decisions.
3. The user sees one index state. It must be "all vchannels" or "none".

## Correctness

The proxy routes an insert, an upsert and a delete by primary key with
`typeutil.HashPK2Channels` (`proxy/dml/util_dml.go`,
`task_upsert_streaming.go`, `task_delete.go`). So one primary key always goes
to the same vchannel. "No duplicate primary key in the collection" is the same
as "no duplicate primary key in each vchannel".

So an index that starts on an empty vchannel is correct for that vchannel,
whatever the other vchannels decide. The "all or none" rule is a product
requirement, not a correctness requirement. This is why the design needs no
two-phase commit.

**Constraint.** The mapping from a primary key to its vchannel must not
change. A future resharding, or any other change of this mapping, must handle
the primary key index first.

## Product semantics

- API: `create_index(field=<pk>, index_type="KV", params={"unique": True})`
  (wire KV: `index_type="KV"`, `unique="true"` — flat KV or nested JSON
  `params='{"unique": true}'`, expanded by Proxy).
  - `unique=true` is explicitly required for `KV` index in phase 1 (missing,
    `false`, or non-bool values are rejected with `ParameterInvalid`),
    preserving forward compatibility for future non-unique `KV` indexes. Valid
    truthy bool spellings (e.g. `"true"`, `"TRUE"`) are canonicalized to
    `"true"` in persisted `IndexParams`.
  - Passing `unique` on any non-`KV` index type (including omitted
    `index_type`, `AUTOINDEX`, scalar, or vector indexes) is rejected with
    `ParameterInvalid`.
  - `index_name` is optional, following Milvus Multi-Index default naming
    (`PlanCreateIndex`): defaults to the field name, and a name collision with a
    different index requires an explicit `index_name`. Idempotent re-create
    matches an existing `KV` (`unique=true`) index on the primary key field when
    `index_name` is empty or matches.
- Limits:
  - The field must be the primary key, of type Int64 or VarChar, without
    autoID.
  - No index param other than `index_type` (`KV`) and `unique` (`true`). Any
    extra param (including `mmap.enabled` true/false, `visible` true/false,
    `warmup`, etc.) is rejected (`ParameterInvalid`).
  - A field has at most one index that is not deleted. So the primary key index
    blocks every other index on the primary key field, and an index on that
    field (for example STL_SORT) blocks the primary key index.
  - An external collection is rejected: its rows come from a refresh job, not
    from the WAL.
  - Collections with TTL enabled (`collection.ttl.seconds > 0` or a `TIMESTAMPTZ`
    `ttl_field`) are supported: the primary key index encodes per-row expirations
    natively and filters expired keys on the write path and during compaction.
    However, while a live `KV(unique=true)` index exists on the collection
    (including a `Failed` index awaiting compensation), the collection's
    effective TTL configuration (`collection.ttl.seconds` and `ttl_field`) is
    immutable: `alter_collection_properties` requests that change, enable,
    disable, or delete effective TTL are rejected with `ParameterInvalid`, and
    `drop_field` on the active `ttl_field` is rejected with `ParameterInvalid`.
    No-op alters that leave the effective TTL unchanged remain allowed, and
    changing TTL is allowed again once the `KV(unique=true)` index is dropped.
  - `streaming.pkindex.enabled` must be true on the proxy and on DataCoord.
  - Every streaming node must have a session version in the supported range.
- The collection must be empty. A truncate makes a collection empty again.
- The result is one of two:
  - Success: every vchannel deduplicates.
  - Failure: the RPC returns the reason. The system removes the index without
    user action, and at the end no vchannel deduplicates. The user can create
    the index again later.
- Transition window. It occurs only in a race: the precheck passes, and a
  concurrent write reaches a vchannel before the CreateIndex. Between the
  create and the end of the cleanup (usually seconds), some empty vchannels may
  briefly enforce the unique primary key index (rejecting duplicate inserts
  with `ErrDuplicatePrimaryKey` and pruning upsert delete effects) until
  compensation drops the failed index. Any write already rejected or pruned in
  that window is not replayed.
- A user can drop the primary key index via `drop_index` by `index_name` (or
  drop-all), as with all other Milvus indexes. `alter_index` on a `KV` index is
  rejected (`ParameterInvalid`), and `unique` is not a configurable index
  property.

## Flow

```
proxy:      check the params (indexparamcheck kvChecker + ValidateUniqueIndexParams)
               │
DataCoord:  under the collection lock of the broadcast
              switch, field, external collection      → Input error
              a streaming node outside the version range → ServiceNotReady
              precheck: a segment that is not dropped,
                        or a running snapshot restore  → Input error, no broadcast
            broadcast CreateIndex(header.index_type=KV)
              to every vchannel (the broadcaster adds the CChannel)
              ExclusiveRequired, AckSyncUp
               │
               ▼ on each data vchannel
StreamingNode append (`wal/interceptors/shard` + `wal/adaptor`):
              mark the vchannel pending (`OnCreateIndexPending`); concurrent writes wait outside the WAL lock via `*redo.WaitRequiredError` (`WaitObserved`) until observe decides
StreamingNode observe (WAL recovery, at the time tick X of the CreateIndex):
              vchannel module: ever_written == NEVER → pk_index = {index_id, field_id, X}
              primary key index: pk_index names this index at X → open the Index and mark ready
              broadcast ack: CreateIndexAckResult{ENABLED | NOT_EMPTY}
               │
               ▼ after every vchannel acked
DataCoord ack callback (the only writer of the index meta):
              all ENABLED → state Finished
              otherwise   → state Failed, fail_reason names the vchannels
                            notify the index inspector
               │
               ▼ Broadcast returns
DataCoord:  state Failed → the RPC returns fail_reason as an Input error
               │
               ▼ only for Failed, only on the primary cluster
index inspector: broadcast DropIndex(header.index_type=KV) to every vchannel
              interceptor: forget the target after the append
              observe: clear pk_index, close the Index, remove its local directory
              ack callback: MarkIndexAsDeleted
              GC: remove the objects by index ID (lifecycle.md)
```

### Why the compensation is not in the ack callback

The broadcaster releases the resource keys of a broadcast only at
`MarkAckCallbackDone` (`broadcast_task.go`). The ack callback scheduler holds
its lock while the callback runs (`ack_callback_scheduler.go`). The CreateIndex
holds the exclusive key of the collection. A callback that broadcasts a
DropIndex with the same key and waits for it would deadlock.

The existing cascade drops in a callback (`ddl_callbacks_drop_collection.go`,
`ddl_callbacks_alter_collection_properties.go`) call the DropIndex callback
directly and change only the meta. They write no WAL message. The primary key
index needs a message at a WAL position on each vchannel, so this pattern does
not apply.

## Messages and meta

### Messages

- `CreateIndexMessageHeader` and `DropIndexMessageHeader` get `index_type`
  (`pkg/proto/messages.proto`), carrying `"KV"` (`common.KVIndexType`) for the
  primary key index. A streaming node finds a primary key index message from the
  header and does not read the body. The CreateIndex header carries the type for
  every index type.
- The DropIndex header carries `KV` when `index_ids` holds the primary key
  index, or when `index_ids` is empty (drop all) and the collection has a
  primary key index. The streaming node acts only on the ID of its own index.
- `MessageTypeCreateIndex` and `MessageTypeDropIndex` are `ExclusiveRequired`
  (`message_type.go`). The copy on the control channel keeps the shared lock.
  So only the copies on the data vchannels take the exclusive vchannel lock,
  and only a primary key index message goes to the data vchannels. Another
  index type still goes to the control channel only.
- A primary key index CreateIndex uses
  `WithBroadcast(vchannels, OptBuildBroadcastAckSyncUp())`. A DropIndex of the
  primary key index uses `WithBroadcast(vchannels)`. The broadcaster adds the
  CChannel to both.
- No new message type. A message stands for a DDL operation, and the header
  tells the index type. The index meta and the callbacks of DataCoord are
  shared by all index types.

### The ack result

The broadcast ack can carry a result to the ack callback. This is a generic
feature of the streaming layer:

- `BroadcastAckRequest.extra` and `AckedCheckpoint.extra` are
  `google.protobuf.Any` (`pkg/proto/streaming.proto`).
- `streaming.WAL().Broadcast().Ack`, the coordinator client and the
  broadcaster take the extra. The broadcast task stores it in the acked
  checkpoint of the vchannel and persists it with the task. The first ack of a
  vchannel decides its extra. A repeated ack does not change it.
- `message.AppendResult.Extra` gives it to the ack callback, also after a
  coordinator restart.
- FastAck and LegacyAck attach no extra.

The streaming node attaches `pkindexpb.CreateIndexAckResult` only to a
primary key index CreateIndex on a data vchannel
(`broadcastAckExtraLocked`, `wal/recovery/broadcast_ack_extra.go`). It runs
right after the recovery modules observed the message, under the lock of the
recovery storage. The broadcast ack module keeps the extra with the ack task,
so a retry of the ack sends the same extra.

| Outcome | Condition on the streaming node |
|---|---|
| `ENABLED` | `pk_index` of the vchannel names this index ID with the time tick of this message |
| `NOT_EMPTY` | Otherwise: rows were written before the CreateIndex, the write history is UNKNOWN, or no vchannel state exists |

The callback (`pkIndexStateOf`, `internal/datacoord/pkindex_ddl.go`) skips the
control channel. A data vchannel with no extra, an extra of another type, or an
unknown outcome counts as "streaming node gave no result". Every result other
than `ENABLED` makes the index Failed.

### The vchannel meta

`CollectionInfoOfVChannel` (`pkg/proto/streaming.proto`) gets two fields:

```proto
enum VChannelWriteHistory {
  VCHANNEL_WRITE_HISTORY_UNKNOWN = 0; // vchannel created before this field existed; treated as written.
  VCHANNEL_WRITE_HISTORY_NEVER = 1;
  VCHANNEL_WRITE_HISTORY_WRITTEN = 2; // stays WRITTEN even if all rows are deleted later.
}
message PKIndexOfVChannel {
  int64 index_id = 1;
  int64 field_id = 2;
  uint64 checkpoint_time_tick = 3;
}
// CollectionInfoOfVChannel
VChannelWriteHistory ever_written = 4;
PKIndexOfVChannel pk_index = 5; // unset means not enabled
```

| Observed message | `ever_written` | `pk_index` | Checkpoint of the meta |
|---|---|---|---|
| CreateCollection | NEVER | unset | moves |
| Insert, Upsert, Txn, Import, CommitImport, RestoreSnapshot | WRITTEN (one way) | no change | no change |
| TruncateCollection at T | NEVER | no change, the Index resets in place ([lifecycle.md](lifecycle.md)) | moves |
| CreateIndex(KV) at X | no change | `{index_id, field_id, X}` when NEVER, else no change | moves |
| DropIndex(KV) that names the index or names no index | no change | unset | moves |

- An enum and not a bool: a proto3 bool reads as false when the field is
  absent. A vchannel meta from before the field would read as "never written".
  That is the unsafe direction.
- A write marks the meta dirty only when the history changes. It does not move
  the checkpoint, because the replay of a write is idempotent.
- A CreateIndex or a DropIndex moves the checkpoint, so its replay does not
  decide again.
- The name follows the "has or once had" one-way flags of PostgreSQL
  (`pg_class.relhassubclass`).

Why not derive "empty" from the state that exists:

- `SegmentAssignmentMeta` goes away after a segment becomes TOMBSTONED and the
  state is persisted (`segment/view.go`).
- `segment_data_version_summary` is the oldest version that can be rebuilt
  after cleanup. A growing segment does not move it.
- DataCoord makes the segments of an import. The streaming node has no segment
  meta for them, so a derived check would say "empty" after an import.

### The index meta

The index reuses `FieldIndex` (`index_coord.proto`). Persisted `IndexParams`
stores `index_type="KV"` (`common.KVIndexType`) and `unique="true"`
(`common.IndexUniqueKey`), while `UserIndexParams` preserves the user's extra
params (returned by `DescribeIndex`). `datacoord/index.IsPKIndex` identifies a
primary key index by checking both `index_type == "KV"` and `unique == true`
via `common.IsIndexUnique`. Before this change, the
state of an index was not persisted: `completeIndexInfo` computed it from the
segments at each describe. The primary key index has no build per segment, so
`model.Index` gets `State` and `FailReason`, persisted in the existing
`IndexInfo.state` and `index_state_fail_reason` fields.

| Case | state | deleted |
|---|---|---|
| Every vchannel enabled the index | Finished | false |
| A vchannel did not enable it, the drop did not run yet | Failed, with the reason | false |
| The DropIndex completed (a user drop or the compensation) | no change | true |

The ack callback writes the index once, as for every other index type. Between
the broadcast and the callback, the meta has no index. The create RPC blocks
until the callback is done (`BlockUntilDone`), and the exclusive collection key
blocks another create of the same collection.

## Streaming node

### Append side

The write path (`wal/interceptors/shard/pkindex.go` and
`wal/adaptor/pkindex_adapter.go`) handles a CreateIndex of type `KV` on
a data vchannel (both native and replicated):

1. The CreateIndex holds the exclusive lock of the vchannel, so no write of the
   vchannel is appended until `handleCreateIndex` returns.
2. After `appendOp(ctx, msg)` succeeds, the adapter marks the vchannel pending
   at the message's `TimeTick` (`OnCreateIndexPending(vchannel, indexID, tt)`).
   It never speculatively opens the `Index` on the append path; WAL observe is
   the single creator of the `Index`.

While the enable is pending, `PKIndexGuard.Acquire` converts the adapter's
pending-enable wait error into `*redo.WaitRequiredError` calling
`PChannelIndexManager.WaitObserved(ctx, vchannel, tt)`. The redo interceptor
waits outside the WAL lock and retries automatically. The pending state ends in
one of two ways:

- The observe opens the Index (with matching `IndexID` or `EnableTimeTick >= tt`).
  The next write adopts it.
- The observe advances `observedTT` past `tt` without opening an Index (e.g.
  `ever_written != NEVER`). The write passes through.

A DropIndex that names the open index, or names no index, and a DropCollection
record the dropped index in the adapter after the append (`OnDropIndexAppended`)
so writes stop using it immediately, and lazily prune the drop barrier once
`observedTT > dropTT`. The Index stays open in `PChannelIndexManager` until the
observe reaches the drop, because a write before the drop in WAL order reaches
the observe after the append of the drop. No write adopts that Index again.

### Observe side

The vchannel module (`wal/vchannel`) keeps `ever_written` and `pk_index` as the
table above says. The primary key index observe
(`internal/streamingnode/server/pkindex/observe.go`) runs after it on the same
message, so it reads the state at that message:

- CreateIndex of the primary key index: if `pk_index` names this index at this
  time tick, it opens the Index (or keeps it if already open from recovery) and
  marks it ready at once: an index enabled after the checkpoint of the pchannel
  has no manifest. Otherwise it does nothing.
- A CreateIndex or DropIndex at or before the enable time tick of the open
  Index is the replay of an earlier index. It does nothing.
- DropIndex that names the index, or names no index: it drops the Index.
- DropCollection: it drops the Index with index ID 0, which matches any Index
  and removes the local directory of the vchannel.

A drop detaches the Index from the open set at once, so a later CreateIndex of
the vchannel can open a new Index. The observe returns the close and the
removal of the local directory to the WAL recovery storage, which runs them
after it releases its lock, because the close waits for a running handover.
The local directory of an Index is `<root>/<vchannel>/<indexID>`, so the close
of an old index never touches the files of a new index.

### Recovery

At the WAL open, the recovery opens an Index only for a vchannel whose meta has
`pk_index`, on the primary key field that `pk_index` names. It does not derive
the index from the schema. See [recovery](recovery.md).

## Coordinator and proxy

- **Proxy.** `indexparamcheck.ValidateUniqueIndexParams` requires `unique=true`
  for `KV` (`common.KVIndexType`, `common.IndexUniqueKey`, canonicalized to
  `"true"` in `IndexParams`) and rejects `unique` on any non-`KV` index type.
  `kvChecker` (`internal/util/indexparamcheck/kv_checker.go`) accepts only the
  primary key field without autoID, of type Int64 or VarChar, and allows only
  `index_type` and `unique` (rejecting any other param, including
  `mmap.enabled`, `visible`, `warmup`, etc.). The proxy rejects `KV` when
  `streaming.pkindex.enabled` is off, and keeps it out of the scalar AUTOINDEX
  rewrite (`IsScalarIndexType(IndexKV)` is `false`).
- **DataCoord checks** (`checkPKIndexCreate`), under the collection lock of the
  broadcast:
  - the switch, the field, and the external collection: Input errors.
    Collections with `collection.ttl.seconds > 0` or a `TIMESTAMPTZ` `ttl_field`
    are allowed (TTL immutability is enforced after index creation).
  - the version gate: every streaming node session must be in
    `pkIndexStreamingNodeVersions` (now `>=3.0.0-beta`). Otherwise the create
    returns a retriable ServiceNotReady error.
  - the precheck: no segment that is not dropped (growing and importing
    segments count, row counts do not), and no snapshot restore job that still
    copies segments into the collection. Otherwise an Input error.
- **RootCoord and Proxy TTL immutability.** Under the same exclusive
  collection broadcast lock (`ExclusiveCollectionName`), RootCoord rejects
  `AlterCollection` requests that change the effective TTL configuration
  (`common.EffectiveCollectionTTL` differs between old and new properties) and
  rejects `DropField` on the active `ttl_field` when `DescribeIndex` reports
  any live `KV(unique=true)` index (`common.IsUniqueKVIndexParams`). Proxy
  enforces a matching fast-fail check on `AlterCollection`.
- **Create on a Failed index.** A create on the field or the name of a Failed
  primary key index that is not deleted returns a retriable ServiceNotReady
  error. The compensation ends without user action.
- **Callback and result.** See the flow. The RPC reads the state that the
  callback wrote and returns `fail_reason` as an Input error. The decision
  point is the CreateIndex position, so a "not empty" result is not a race: the
  user wrote rows before the create, and a retry fails the same way.
- **Compensation.** The index inspector checks every Failed primary key index
  that is not deleted, on each tick and when the callback notifies it. It
  broadcasts the DropIndex under the collection lock and reads the index again
  under the lock, so a repeated drop does nothing. Only the primary cluster
  drops.
- **Segment-level vs channel-level indexes.** The primary key index is a
  channel-level index: it has no build task and no index files per segment. The
  shared predicate `indexparamcheck.IsSegmentLevelIndex` (and DataCoord's
  `index.IsSegmentLevelIndex`) returns `false` for `IndexKV` (`"KV"`), while
  `datacoord/index.IsPKIndex` checks `index_type == "KV"` with `unique == true`
  (`common.IsIndexUnique`). The segment index code uses `IsSegmentLevelIndex`
  and does not test for `KV` in each place: the index inspector creates no
  segment index, the unindexed and indexed segment queries, `HasIndex`, the
  segment readiness, the clustering compaction wait, the copied segment targets
  and the metrics skip it, Proxy's `fieldIndexIDByField` omits it from load
  requests, and QueryCoord's `prepareAutoLoadRequest` and index checker skip
  it. `DescribeIndex`, `GetIndexState` and `GetSegmentIndexState` return the
  persisted state and report every row as indexed. `AlterIndex` on a `KV` index
  is rejected with `ParameterInvalid`.

### Error classes

| Where | Condition | Error | Class |
|---|---|---|---|
| Proxy, DataCoord | missing, `false`, or non-bool `unique` on `KV`, or `unique` on a non-`KV` index | `ParameterInvalid` | Input |
| Proxy, DataCoord | not the primary key, autoID, unsupported type, extra param (e.g. `mmap.enabled`, `visible`, `warmup`), external collection | `ParameterInvalid` | Input |
| Proxy, DataCoord | `streaming.pkindex.enabled` is false | `ParameterInvalid` | Input |
| Proxy, RootCoord | changing, enabling, disabling, or deleting effective TTL via `AlterCollection`, or dropping the active `ttl_field` via `DropField`, while a live `KV(unique=true)` index exists | `ParameterInvalid` | Input |
| DataCoord `AlterIndex` | target index is `KV` | `ParameterInvalid` | Input |
| DataCoord | a streaming node outside the version range | `ServiceNotReady` | System, retriable |
| DataCoord precheck | a segment that is not dropped, or a running restore | `ParameterInvalid` | Input |
| DataCoord after the callback | a vchannel did not enable the index | `ParameterInvalid` with `fail_reason` | Input |
| DataCoord `CanCreateIndex` | a Failed primary key index is not deleted yet | `ServiceNotReady` | System, retriable |
| StreamingNode write path | a write while the enable is pending | `*redo.WaitRequiredError` (`WaitObserved`) | internal redo wait outside WAL lock |
| StreamingNode write path | the open fails after a successful append | `OnFatal` | the WAL becomes unavailable |

## CDC

The design replicates the create and the drop through their WAL messages:

- The secondary cluster has the same WAL. Its streaming nodes decide at the
  same positions, and its ack callback writes the state from its own acks.
- DataCoord of the primary allocates the index ID. The ID goes to the secondary
  in the `FieldIndex` of the body.
- Only the primary compensates. A secondary does not broadcast
  (`broadcast_manager.go`). Its index inspector logs each Failed index once and
  waits for the replicated DropIndex.

The secondary computes `ever_written` from its own vchannel meta. If the two
clusters have different write histories for a vchannel, they can reach
different states. See [Not done](#not-done).

## Rejected alternatives

| Alternative | Why it was rejected |
|---|---|
| Declare the index in the schema at collection creation | A schema declaration and a later `create_index` would be two permanent entries. A "create collection with the index" path does not exist: every client sends CreateCollection and CreateIndex as two RPCs. It needs new proto fields, a pre-allocated ID, a callback that writes the index meta, and an SDK change. Too large. |
| Two phases: a pending state, writes wait, then a commit or abort message after the callback | This is 2PC. Success takes two messages, plus a pending state and a write wait. Correctness does not need it. |
| Partial success: report a failure and keep the dedup on the empty vchannels | The partial dedup would stay until a backfill exists, and it depends on the hash of each key. A user can not reason about it. |
| Ask the user to drop the failed index | The system made the failure, so the system removes it. |
| Enable the index only in the callback | The writes between the CreateIndex and the callback are not deduplicated. A duplicate from that window stays in the data. A later delete by primary key removes every version of the key before the delete, so it can not repair the duplicate alone. |
| Return the decision in a property of the ack message and keep a per-vchannel state in DataCoord | A property that never goes into the WAL misuses the message. DataCoord would store a second copy of each vchannel decision. |

## Not done

- **End-to-end coverage is partial.** The integration suite
  `tests/integration/pkindex` creates the `KV` (`unique=true`) index on an empty
  collection, deduplicates inserts, commits a handover at flush, and keeps the
  deduplication across a graceful restart of the streaming node. It does not
  cover a kill -9, a measured recovery time, or a real S3 throttle.
- **CDC divergence.** The secondary computes `ever_written` from its own
  vchannel meta. For example, if the streaming nodes of the secondary were
  older when the collection was created there (UNKNOWN), and the primary has
  NEVER, the primary enables the index and the secondary fails it. Only the
  primary compensates, so the secondary keeps a Failed index until the primary
  drops its own index. The version gate checks only the local cluster. Not
  decided: the secondary takes the decision of the primary from the replicated
  message, or the risk is accepted.
- **The version gate value.** `pkIndexStreamingNodeVersions` is
  `>=3.0.0-beta`. It rejects only the 2.x streaming nodes. A 3.0 streaming node
  without the feature passes the gate, acks with no result, and the create
  fails and is compensated. The lower bound must go up to the first release
  that has the primary key index, when that release gets a version.
- **Backfill on a non-empty collection.** The create fails with "collection is
  not empty". A later phase adds a backfill. Then "not empty" stops being a
  failure reason.

## Test plan

Unit tests cover these behaviors.

Proxy and the checker (`indexparamcheck`, `proxy/ddl`):

- `ValidateUniqueIndexParams` and `kvChecker` accept `index_type="KV"` with
  `unique=true` (canonicalizing truthy bool spellings to `"true"`) on an Int64
  or VarChar primary key without autoID, and reject missing `unique`,
  `unique=false`, non-bool `unique`, `unique` on any non-`KV` index type, a
  non-primary-key field, an autoID primary key, unsupported types, and any
  extra param (including `mmap.enabled`, `visible`, `warmup`). The proxy
  rejects `KV` when the switch is off and keeps it out of the scalar AUTOINDEX
  rewrite.

Messages and the broadcaster (`pkg/streaming/util/message`,
`streamingcoord`, `distributed/streaming`):

- CreateIndex and DropIndex are exclusive, and their headers carry the index
  type.
- Each vchannel keeps its own extra. The extra survives a coordinator recovery
  and reaches the ack callback. FastAck carries no extra. The client and the
  service pass the extra.

Streaming node (`wal/vchannel`, `wal/recovery`, `wal/interceptors/shard`,
`wal/adaptor`, `streamingnode/server/pkindex`):

- The vchannel state follows the table of the vchannel meta. An UNKNOWN history
  never enables the index. A persisted CreateIndex is not decided again at a
  replay, and a write before a persisted truncate is skipped. The state getter
  returns a copy.
- The ack result is ENABLED on an empty vchannel, NOT_EMPTY after a write or
  when another CreateIndex enabled the index, and absent for other messages.
  The broadcast ack module sends the same extra on a retry.
- The interceptor marks `CreateIndex(KV)` pending on append (`OnCreateIndexPending`)
  so concurrent writes wait outside the WAL lock (`WaitObserved`), adopting the
  Index once observe opens it or passing through once observe passes `tt`. Other
  index types and the control channel pass through. A DropIndex records a drop
  barrier (`OnDropIndexAppended`) so writes stop using the dropped index
  immediately. A CreateIndex after a DropIndex builds a new Index.
- The observe opens an Index only when the vchannel state names it, closes only
  the named index at a DropIndex, and keeps a later index at the replay of an
  earlier one. The close of a dropped index does not close the Index of a later
  CreateIndex. The recovery opens only the vchannels with `pk_index`.
- Two indexes of one vchannel use separate directories. `Apply` skips the
  writes before the enable time tick. An open of another index ID fails.

DataCoord (`internal/datacoord`):

- Each rejection of the create: the switch, an old streaming node, another
  field, an external collection, a collection that is not empty, a running
  restore.
- An empty collection gives a Finished index and a broadcast to every
  vchannel. A vchannel that is not empty gives a Failed index, the reason in
  the RPC, and a notice to the compensation. A retry while the index is Failed
  returns ServiceNotReady. A node in the version range that acks with no result
  gives a Failed index and a notice to the compensation.
- Another index type goes to the control channel only.
- The compensation drops a Failed index on the primary, waits on a secondary,
  and keeps a Finished index. A user drop of the primary key index, by name or
  by a drop of all indexes, goes to every vchannel.
- The segment index code skips the primary key index, and `DescribeIndex`
  reports its persisted state. The QueryCoord index checker skips it.

The integration suite `tests/integration/pkindex` runs the CreateIndex on an
empty collection end to end. Not run: a CreateIndex on a non-empty
collection, a DropIndex, and a truncate on a cluster.
