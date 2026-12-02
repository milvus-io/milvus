# Shard Management

The Shard interceptor manages per-PChannel collection/partition/segment in-memory metadata and assigns each incoming DML message to a growing segment. All state is purely in-memory, should always keep consistent with underlying-WAL; on WAL open, it is recovered from the [RecoveryStorage](recovery-storage.md) snapshot.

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
