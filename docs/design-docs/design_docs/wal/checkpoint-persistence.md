# Checkpoint And Snapshot Persistence

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

This document defines the single global checkpoint and the catalog publication
protocol. Message lifetime is defined in
[WAL Message Ack Design](message_ack.md).

**Current runtime:** [WAL L0 Materializer](l0_materializer.md) retains Delete
handles for legacy query recovery. The [Summary consumer](summary_l0_materializer.md)
is retained for future QueryView wiring; the two implementations are not run together.

## 1. Global Checkpoint Model

```go
type WALCheckpoint struct {
    MessageID message.MessageID
    TimeTick  uint64
    Magic     int64  // recovery format marker (hint)
    Term      int64  // term of the writer that published this position
}
```

The checkpoint is the largest published continuous prefix. Internally, the
Tracker also has a completed point that may be newer than the published point:

```text
candidate = Tracker.CheckpointThrough(WALSummary.LastAcked())
published checkpoint <= candidate <= observed WAL tail
```

Only the published point survives a crash and only it may be used for replay or
truncation.

## 2. Component Snapshot Model

Every independently persisted recovery component includes:

```text
checkpoint_time_tick
Payload
Tombstone or cleanup state, when applicable
```

`checkpoint_time_tick` means that the snapshot contains the complete durable
effect of every message relevant to that component through the value. A
component may additionally keep later completed work in memory, but it cannot
publish a component checkpoint with a gap.

The following state is represented as component snapshots:

- VChannel collection, partition, schema, and lifecycle state;
- Segment assignment, object references, row statistics, and lifecycle state;
- the VChannel [L0Materializer](l0_materializer.md) frontier, using the existing
  `VChannelMeta.transform_materialized_time_tick` field;
- salvage and cleanup metadata that must precede checkpoint publication.

The PChannel replication and AlterWAL control state is logically a component
snapshot, but is physically embedded in `WALCheckpoint` rather than stored under
a separate catalog key. Its latest recoverable state may be ahead of the global
replay position, just like a Segment snapshot (see [§7](#7-pchannel-control-state)).

Transform records themselves are not a component snapshot: their durability is
owned by the pchannel-scoped WALSummary (chunk + manifest on object storage,
term-scoped object keys). The summary copies records without retaining message handles. RecoveryStorage
selects a complete tracked WAL position at or below the logical
`WALSummary.LastAcked()` TimeTick before publishing, so the global checkpoint cannot pass the recoverable summary prefix. See
[WALSummary Design](summary.md).

The persisted component fields use one uniform name:

| Snapshot | Component checkpoint field |
|---|---|
| `VChannelMeta` | `checkpoint_time_tick` (+ `transform_materialized_time_tick` for the L0 frontier) |
| `SegmentAssignmentMeta` | `checkpoint_time_tick` |

There is no `applied_through_time_tick`, `data_checkpoint_time_tick`, persisted
`sync_up_time_tick`, or persisted last-Delete frontier. Metadata and Segment components use the
same replay rule:

```text
message.TimeTick <= component.checkpoint_time_tick -> no-op
message.TimeTick >  component.checkpoint_time_tick -> apply complete effect
```

L0Materializer's materialized cursor is independent of VChannel metadata's
`checkpoint_time_tick`. Its pending Delete/Flush handles are runtime-only and reconstructed
through replay. After either a full or base-only VChannel snapshot is durable,
its captured materialized cursor may be reported to Summary for retention;
in-memory completion alone does not release stored Delete history. Delete and explicit
Flush/lifecycle requests retain their WAL handles until L0 completion and dirty
M installation, so unfinished requests remain replayable without a persisted
request field. The publisher must save M before publishing past the request.

Before QueryView integration, DataCoord still receives full Segment data
positions. These are published before the corresponding SN stable state; they
are not additional RecoveryStorage cursors. L1's first data pack publishes its
StartPosition once and every data pack publishes its end position. Final L1
commit preserves those positions. The WAL L0 consumer reconstructs output
positions from retained Delete/Txn and batch-end handles. No additional physical
position fields are persisted in SN Segment metadata or WALSummary.


## 3. Why Component Checkpoints Are Required

Suppose M1 affects Segment A and is blocked, while M2 affects Segment B and
finishes:

```text
global completed prefix: before M1
Segment A checkpoint: before M1
Segment B checkpoint: M2
```

A persist batch may publish Segment B's snapshot while the global checkpoint
remains before M1. After a crash, replay starts before M1:

- Segment A applies M1;
- Segment B skips M2 because its snapshot already covers it.

Without Segment B's checkpoint, the system would either apply M2 twice or need
a global versioned snapshot history. The component checkpoint is the smaller
mechanism; it does not create another recovery cursor.

## 4. Freeze And Publish Protocol

The publisher executes:

```text
candidate = Tracker.CheckpointThrough(WALSummary.LastAcked())
freeze candidate
  -> consume stable dirty component snapshots
  -> save all component deltas
  -> save candidate as the global checkpoint last
  -> MarkPersisted on the exact consumed snapshots
  -> truncate WAL through candidate.MessageID
```

An asynchronous component must perform operations in this order:

```text
required object/lifecycle work succeeds
  -> install resulting recovery metadata
  -> advance the continuous component checkpoint when possible
  -> mark component dirty
  -> release retained message handle
```

This ordering guarantees that every message included in `candidate` has a dirty
snapshot available when the publisher freezes the batch.

## 5. Catalog Transaction Boundary

When all operations fit in one etcd transaction, component deltas and the
checkpoint are committed atomically.

When the operation count exceeds the transaction limit, catalog may write
component deltas in chunks, but it must write the checkpoint only after all
component chunks succeed. Within those chunks, persist Schema keys before
VChannel base metadata, then dependent Segment metadata. The base's
`checkpoint_time_tick` is the visibility boundary for its Schema keys: recovery
loads only Schema versions at or below that checkpoint and ignores Schema keys
without a base. A base without any visible Schema remains a data-integrity
error.

If a crash occurs after writing Schema keys but before updating the base,
recovery uses the old base and its visible Schemas, then replays the Schema
change from WAL. If the base landed before the global checkpoint, all Schemas
it needs are already durable and its component checkpoint suppresses duplicate
effects during replay. Schema GC continues to use the already published global
replay floor and retained Segment dependencies, not the candidate checkpoint.

Crash behavior:

| Crash point | Recovery behavior |
|---|---|
| Before object write | Old checkpoint replays the message. |
| After object write, before component snapshot | Replay may leave an orphan object, but does not skip data. |
| After component snapshot, before checkpoint | Replay starts old; component checkpoint makes covered work a no-op. |
| After checkpoint commit | All required component state is already visible. |
| During chunked catalog fallback | Published component checkpoints make partial progress replay-safe. |

The protocol provides logical exactly-once recovery state, not physical
exactly-once object creation. Orphan object collection belongs to GC/Defrag.

### 5.1 Checkpoint publication is fenced by term

Each PChannel has a durable `streamingnode-meta/wal/<pchannel>/recovery-writer-term`.
The granted writer creates this key by absence CAS during initialization or
format-1 migration. A successor replaces the observed lower term by CAS before
reading its recovery baseline. Repeating a claim for the current term is
idempotent. Closing the writer leaves this key in place.

Every catalog transaction checks the claimed term, including each chunk of a
split snapshot, migration writes, QueryView publication and tombstone cleanup.
QueryView and GC retain their topology predicates. An ownership conflict stops
catalog persistence for that handle. WAL and S3 retain their own admission and
fencing rules. Component-only writes leave the checkpoint in place. A change
in position or embedded control publishes the checkpoint last. Its term identifies
the writer that published it.

An uncertain write retains its frozen batch for idempotent retry. After a
takeover, previously committed batches are visible to the new writer and late
batches from the old grant fail their predicate. WAL replay from the last
published checkpoint covers partial progress. Confirmed persistence permits
MarkPersisted callbacks and WAL truncation.

## 6. Dirty Snapshot Stability

`ConsumeDirtySnapshots` returns immutable clones plus exact `MarkPersisted`
callbacks. A component may continue observing later messages after consumption.
Calling `MarkPersisted` must advance only to the checkpoint captured in that
snapshot and must not clear newer dirty state.

A snapshot may be ahead of the frozen global candidate. This is safe because
its `checkpoint_time_tick` will suppress duplicate component effects during
replay.

## 7. PChannel Control State

Replication configuration, replication progress, and AlterWAL state are
embedded directly in `WALCheckpoint` (fields `replicate_config`,
`replicate_checkpoint`, `alter_wal_state`). They are **stored atomically with the
checkpoint**, but need not represent the same logical TimeTick. Control keeps
its latest state; it does not retain historical versions to match the global
replay position. A control-only change rewrites the checkpoint (the dirty check
compares the control fields). There is no separate catalog key for control.

```proto
message WALCheckpoint {
    common.MessageID message_id = 1;
    uint64 time_tick = 2;
    int64 recovery_magic = 3;
    common.ReplicateConfiguration replicate_config = 4;
    common.ReplicateCheckpoint replicate_checkpoint = 5;
    AlterWALState alter_wal_state = 6 [deprecated = true];
    int64 term = 7;
    uint64 control_checkpoint_time_tick = 8;
}
```

For example, an unfinished Insert can hold the global checkpoint at 100 while
Control already contains configuration B from 120. Persisting `100 + B` is
valid: restart restores B, replays the missing data effects, and must converge
to the latest Control through the recovery barrier. The write-path replication
manager is initialized from the snapshot after bounded replay finishes.

The required property is replay idempotency of the complete Control state and
its side effects, not equality with the global checkpoint's TimeTick. Segment
snapshots establish this using their own applied frontier. A Control-local
applied frontier is likewise component metadata, not a second global scanner
or truncation checkpoint. The latest state and its frontier are stored together
in `WALCheckpoint.control_checkpoint_time_tick`, allowing old control effects
to be skipped while data components still replay.
The legacy AlterWAL stage machine is deprecated and no longer runs. Finish old
switches before upgrade; the retained proto field does not participate in current
checkpoint publication. The [hot-switch protocol](alter-wal.md) uses the durable
log chain to recover the writer and never resets a checkpoint to the target's
earliest ID.
Its old-prefix flush is asynchronous and remains gated by this document's
continuous-prefix publication rules.

`ApplyControl`, proto conversion and cloning preserve the Control frontier.
Recovery initializes its applied boundary to the maximum of the saved Control
frontier and the global TimeTick: the global prefix is already covered even if
the last control event was older. Older checkpoints without the new field use
the global position as before; their missing historical Control frontier cannot
be inferred. A Control-only frontier advance beyond the global floor makes the
checkpoint dirty even when the control payload is unchanged.

The regression test covers a failure that occurred when this frontier was lost:

1. At local TT 100, this node is secondary with source progress 500.
2. At 110, topology changes while retaining the same source; progress stays 500.
3. At 120, force-promote makes it primary and captures salvage progress 500.
4. Persist latest Control with global position 100, then restart and replay.
5. Replaying 110 from the saved primary state creates secondary progress 0;
   replaying 120 captures salvage progress 0. Configuration B is correct, but
   the pending salvage write differs and can overwrite the saved boundary.

With the saved Control frontier at 120, replay skips both old control effects
and leaves the saved salvage boundary intact. A crash before metadata publication
instead restores the old secondary state and replays the transitions, producing
the same salvage boundary 500. New control events after 120 still apply.

This is not exactly-once external API execution. An API may succeed just before
a crash that loses the local metadata update, in which case recovery invokes it
again. Such APIs must tolerate retries or deduplicate a stable operation ID.
Control's applied frontier may be published only after its required effects are
recoverable. Derived salvage metadata is saved before or with the checkpoint;
marking an effect covered before its required work succeeds would lose that work.

## 8. Close

If snapshot persistence exits with a fatal error while the WAL is still open,
the owner marks the WAL unavailable. It must not leave a writable WAL whose
checkpoint publisher has stopped. The frozen failed batch remains pending and
the published checkpoint is unchanged; normal Close cancellation is excluded.

Correctness does not require a final persist during `Close`. The last published
checkpoint is always a valid recovery start and the remaining tail is replayed
on restart.

An optional bounded best-effort publish may reduce the next recovery time, but
it must not:

- fabricate completion;
- release unfinished handles;
- wait for work whose persistence condition is not yet satisfied;
- loop until mutable state appears stable.

## 9. Removed Design Elements

The implementation removes, rather than deprecates:

- Meta checkpoint and Data checkpoint fields;
- `GetDataCheckpoint` and branch-local aliases;
- checkpoint migration code added only for this feature branch;
- Meta/Data fields in dirty-snapshot coordination;
- any persist path that selects one of two recovery cursors.

## Runtime Closing And Tombstone Publication

Drop/Flush observation first sets a runtime-only closing boundary. Existing
asynchronous work continues; completion callbacks must not be suppressed merely
because the object is closing. Stable tombstones become dirty only after all
boundary dependencies finish, before the corresponding retained handles release.
VChannel Drop joins both Segment final commits and L0 completion. Metadata
publication cannot cross an unfinished Partition Drop. See
[VChannel lifecycle](vchannel_view_module.md#runtime-close-and-stable-tombstones)
and [Segment Flush](segment_view_module.md#34-flush).

Global checkpoint progress and Summary retirement gate final metadata GC, not
local task completion or tombstone installation. Shutdown does not complete
pending closes; WAL replay reconstructs them.
