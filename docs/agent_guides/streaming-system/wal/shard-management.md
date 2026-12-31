# Shard Management

The Shard interceptor manages per-PChannel collection/partition/segment in-memory metadata and assigns incoming row writes to growing segments. All state is purely in-memory, should always keep consistent with underlying-WAL; on WAL open, it is recovered from the [RecoveryStorage](recovery-storage.md) snapshot.

See [Collection Messages](../message/message-semantic-collection.md) for per-message semantics and the messages handled by this interceptor.

Every schema-relevant AlterCollection mask updates the current schema snapshot,
including collection/database names, description, properties and external
source/spec. Only the `schema` mask flushes/fences segment allocation; ordinary
metadata updates keep SchemaVersion unchanged. RecoveryStorage applies the same
mask semantics. `collection.on.truncating` remains coordinator/DataCoord state.

The CreateSegment append interceptor sets the encoding SchemaVersion and applies
the schema's storage format requirements while holding the VChannel lock.
An asynchronous allocation started before a schema DDL therefore uses the
schema in effect when its CreateSegment enters the WAL. During writer handoff,
Seal wakes inserts waiting for a growing segment. The writer drains appends
already in the physical WAL before withdrawing its advertisement.

## Upsert assignment

Insert V2 and Upsert carry a partition table for one collection/VChannel and
share nested InsertRows. Legacy Insert v0/V1 keeps its existing path. Schema mismatch is checked
before schema-dependent content checks. Shard admission checks ownership,
namespace support, compound body shape, and CAS proof shape; producers validate
ordinary column values. Function preparation retains its existing append path.

Single-target and batch assignment use the same selection and accounting path.
All target partitions must be ready before any rows or bytes are charged.
Ack references precede batch accounting and capacity-triggered sealing; accounting
failure releases them. A later target requiring redo leaves no charged prefix.
Per-partition binary size covers only that partition's inserted rows, PKs, and
RowIDs. The receiver supplies local segment IDs, including for CDC writes.

Producers construct ordinary, persisted, replicable business-VChannel messages.
There is no separate Upsert flags validator. Ordinary CChannel messages skip
shard effects; the existing PChannel-level exception remains.
See [Unified Insert and Upsert WAL format](../../../design-docs/design_docs/wal/upsert_message.md).

The shard interceptor writes assigned segment IDs into the header after successful batch assignment. Flush and schema operations write the complete local segment list, including an empty list. The WAL adaptor chunks oversized headers together with the body.

## Primary key index write path

When `InterceptorBuildParam.PKIndexLookup` is non-nil, the shard builder
installs `InterceptorBuildParam.PKIndexGuard` to resolve per-vchannel
`dedup.Decider` instances on the write path.

- Transactional `Insert`/`Upsert`/`Delete`, legacy `Insert V1`,
  `SerializedExprPlan` `Delete`, and `Upsert V2` messages carrying delete
  effects outside `rows.PrimaryKeys` (or with unrecognized scopes) are rejected
  as unrecoverable on pkindex-enabled vchannels. Intra-batch duplicate primary
  keys are rejected with `PrimaryKeyDuplicate` on `Insert V2` and
  `InvalidArgument` on `Upsert V2`.
- `Insert V2` runs with `RejectOnConflict=true`: any existing primary key
  rejects the vchannel batch atomically in `PKIndexGuard.Acquire` with
  `PrimaryKeyDuplicate` before `RowLock`, `TimeTick`, `shard`, or physical WAL
  append runs; collision-free `Insert V2` passes through zero-copy.
- In `handleInsertOrUpsert`, after sizing and before `AssignSegments`,
  `buildUpsertWithCompanionDeletes` rewrites `Upsert V2` delete effects via
  `message.WithUpsertDeleteEffects` without mutating the original `msg`:
  existing delete effects are replaced with ONLY a single `AllPartitions`
  delete effect for `companionDeletePKs` (or empty `DeleteEffects` with
  `DeleteRows = 0` when none exist), pruning redundant deletes for absent PKs
  and partition-scoped duplicates while keeping field-1 `InsertRows` and
  field-3 `PartialUpdateCas` untouched (passing through zero-copy when existing
  effects already match). `WithUpsertDeleteEffects` also returns the normalized
  delete-effect byte size directly, avoiding redundant projection scans.
- In `handleDeleteMessage`, `filterDeleteMessage` applies the `KindDelete`
  decision from `PKIndexGuard.Acquire` for both single-partition and
  `AllPartitions` autocommit deletes: 0-match deletes return `IgnoreOperation`
  without writing to the WAL, full-match deletes without intra-batch duplicates
  pass through zero-copy, and partial-match or deduplicated deletes derive a
  filtered immutable message via `message.WithFilteredDeleteBody`.
- Because the original `msg` is never mutated, any error or `ErrRedo` simply
  discards the derived message. On dispatch, `shard` records the derived
  message via `utility.SetAppendResultMessage(ctx, outMsg)` so `timetick`
  consumes it (`utility.TakeAppendResultMessage`) for `IntoImmutableMessage`
  (WAB / `QueryMVCC.Publish`), `MVCCManager.UpdateMVCC`, and append metrics.
  See [Primary Key Index Write Path](../../../design-docs/design_docs/primary-key-index/write-path.md).

## Seal Policies

Growing segments are sealed when any registered policy triggers. See `internal/streamingnode/server/wal/interceptors/shard/policy/seal_policy.go` for the full list of policies.

StreamingNode does not seal by binlog file count. Segment capacity, lifetime,
idle time, memory pressure, blocking L0 and explicit WAL operations trigger
sealing. DataCoord does not seal growing segments: it only registers the
segments that StreamingNode allocates (`AllocSegment`) and records their flush
(`SaveBinlogPaths`).

Recovery restores only NORMAL partitions as writable. Dropped/tombstoned
partitions remain in recovery metadata until Summary retirement, without
re-entering the allocation path.

## Key Packages

- `internal/streamingnode/server/wal/interceptors/shard/` — Shard interceptor, `ShardManager`, seal policies, segment stats

DropPartition retires its target partition with the `partition_removed` seal
policy before fencing the surviving partitions. Flush metrics are recorded only
when a growing segment first becomes flushed; a later fence/drop also removes
segments with pending async Flush messages without recording them again.

Proxy packs row identities, partition routing and row counts without computing
per-partition logical sizes. Insert V2/Upsert admission supplies authoritative
`BinarySize` values before segment allocation: unchanged single-partition
writes use projection column framing plus logical PK/RowID sizes; sparse-vector and nullable-mask
normalization, multi-partition writes and changed function outputs retain exact
decoded sizing. When decoding is needed, admission reuses one body within each
attempt for function materialization, writeback and partition sizing. This is
local ownership, not a mutable body cache: redo starts a fresh attempt. Header-only segment assignment
does not change the rows. Function outputs are encoded only when changed.

Segment sealing and allocation fences are selected by the message-specific append handler. Selecting BARRIER alone does not seal a segment or request an L1/L0 flush. It delays subsequent persistence in scope until the consuming ACK succeeds. See [Broadcast ACK ordering modes](../../../design-docs/design_docs/wal/broadcast_ack_mode.md).
