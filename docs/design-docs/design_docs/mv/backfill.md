# Historical rows for a materialized view

A source shard has one cut, the TimeTick **B** of its original CreateMaterializedView record. A row belongs to the historical input when its effective timestamp is strictly less than B. The online binding consumes subsequent writes. Each shard has its own B. The ControlChannel timestamp orders catalog changes and cannot select data across shards.

## Implemented boundary and batch computation

Create requests SyncUp acknowledgements from the source channels. Transaction ordering places a committed transaction on one side of the cut using its final commit timestamp. The source seals earlier growing segments, flushes L1 and pending L0 deletes, and waits for their dependencies before acknowledging the record. Replay applies the same flush rules. IDF observes the same segment boundary. Later writes can enter new growing segments while the prefix completes. There is no second WAL cut or barrier waiting for a historical job. Drop retains its existing SyncUp semantics.

The WAL materialized view package exposes two operations for offline workers.

1. `NewHistoryProjector` binds the definition to the source schema, selects B by source VChannel and resolves a source partition ID to its inherited target partition ID. The caller supplies complete decoded delete batches for that channel and partition, including applicable all-partition deletes. The projector keeps the latest delete strictly before B for each primary key.
2. `ProjectRecord` takes a borrowed `storage.Record`, a segment commit timestamp and an allocated target segment ID. It decodes system columns and the bound field IDs, including predicate-only columns. An import's nonzero commit timestamp overrides its stored row timestamps. For each effective row time t, a delete at d hides the row exactly when t < d < B. Equal-time replacements survive. The online predicate and projection select target columns, preserving row IDs, primary keys and effective timestamps even after source field renames. A batch may produce zero rows.

The output is a column batch for a target segment writer. Computing it appends no WAL messages. Create currently establishes online maintenance and a durable source prefix. It does not schedule a historical scan, retain a snapshot, publish historical segments, or wait for historical coverage. Existing views retain their online-only semantics.

## Planned DataCoord workflow

### Protect and capture the source

Before issuing Create, persist a DataCoord intent keyed by the new target ID and source identity. Record the bound definition and partition ID pairs. Protect the relevant source versions against compaction and GC before taking the cut, accounting for work already in flight. Persist the original per-channel ACK positions and creation ticks with that intent as they become available. Retries recover those positions. A snapshot taken later by itself cannot recover a version that a subsequent delete and compaction have already removed.

Use the candidate enumeration and revalidation patterns in `SnapshotCandidateSegments` and `GenSnapshot`. Select by channel, partition ID and effective timestamps. Include eligible insert segments, L0, attached deltalogs and import commit metadata. Pin the exact segment versions, storage manifests and referenced objects, including delete files. Revalidate candidate changes under protection and retry on conflict. A missing delta, unreadable manifest or incomplete channel must prevent publication. Release temporary source protection only after the complete snapshot references are durable. Retain those references until no worker or retry needs them.

### Build without exposing partial history

Keep online ingestion independent. Retain target L0 tombstones across the build until compaction can consider all historical target segments. For example, a row with key 7 and score 90 at tick 40 qualifies for `score >= 80` at B = 50. An upsert at tick 60 replaces it with score 10. The online path emits a delete for 7 and no matching insert. If the target retires that tombstone before the historical segment arrives, publishing the tick-40 version resurrects key 7.

Allocate target segment IDs and stage files outside the serving set. Track each task by target ID, shard cut, partition ID and pinned input range. Persist the chosen output IDs or explicit empty completion so a retry can reuse completed work and discard abandoned attempts. Validate the live target generation and partition IDs before publishing. Atomically expose all completed outputs and the coverage marker together with the online delete coverage. Gate reads until QueryViews can serve that complete version, including the all-empty case.

### Recover and retire

Recover forward from the durable intent and original ACKs. An equivalent duplicate Create reattaches to the same target ID and job. Release DDL locks before any synchronous wait for completion. A client timeout leaves the job recoverable. Drop cancels outstanding work, fences stale publishers by ID and reclaims staging and snapshot references once readers and workers release them. Recreating a name allocates a new identity. A dropped and recreated partition also has a new ID. A legacy online-only view lacks the protected creation snapshot and requires explicit recreation or migration to gain historical coverage.
