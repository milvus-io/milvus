# CAS autocommit Upsert

Issue: [#56306](https://github.com/milvus-io/milvus/issues/56306)

## Scope

A single local Upsert carrying `PartialUpdateCAS` contains its complete insert
and delete effects. Produce it as one logical WAL append without BeginTxn or
CommitTxn. Multi-message groups and messages with an existing transaction
context retain their transaction protocol; StreamingNode also retains legacy
CAS Insert transaction admission for 3.0 upgrade compatibility. There is no atomicity
across VChannels. This builds on [the Upsert format](upsert_message.md) and
supersedes the single-Upsert transaction wrapper in the
[partial-update design](../20260601-partial-update-optimistic-lock-design.md).

## Admission and visibility

With `streaming.partialUpdate.enableCAS` enabled, local CAS autocommit follows
this order inside the existing WAL scope lock:

1. Decode the projection and proof. Derive the union of inserted PKs and all
   explicit delete-effect PKs, including delete-only keys and cross-partition
   deletes. Acquire exclusive row locks for that union **before** TimeTick
   allocation. Ordinary writes use the same row-lock manager.
2. Allocate a TimeTick and verify collection/schema version match.
3. Validate the observed PChannel term, WAL history floor, incomplete replicated
   transaction fence, PK versions (including forgotten-write bounds) and
   collection fence against the read snapshot before function materialization,
   PK-index rewrite, segment assignment, or delete accounting. Reuse transaction
   Commit's validator, but create no pending transaction or lease.
4. Run function materialization, shard segment/delete accounting, and append the
   complete Upsert. On success publish every affected PK version at
   the message TimeTick. Finish the existing TimeTick ACK/MVCC path before
   releasing row locks. A failed append does not publish versions.

The extracted write set and proof are cached in the append attempt's context. Redo unwinds the inner
chain, releases locks and reacquires them before allocating a new TimeTick and
revalidating the original snapshot. Function preparation may wait outside the
locks; it cannot carry a stale admission decision into a later attempt.
Lifecycle DDL remains serialized by the outer WAL scope lock.

The one logical message owns one MessageID and visibility TimeTick. Physical
chunking remains below admission; chunks are not transaction bodies. Consumers
already apply standalone Upsert rows and deletes at this final TimeTick. Native
execution still has its existing failure behavior, without an added rollback.
This removes transaction control records and session allocation; throughput and
latency gains require measurement, especially because locks span shard work.

The existing disabled-CAS switch retains its pass-through behavior. This change
does not add a second feature flag or change that switch's consistency contract.

## Retry and uncertain outcomes

An autocommit CAS has no Commit tombstone to recover a lost response. If the
first append persisted and a resend returns CAS conflict against that write,
treating the conflict as proof of an abort would be incorrect. Proxy's current
Upsert path also supplies no idempotency key. Even a supplied key cannot make
a miss in a bounded deduplication window establish an earlier outcome.

After submitting local autocommit CAS to a producer, only known pre-persistence
responses retain the existing rejection/retry behavior: CAS conflict, terminal
admission errors, rate limit rejection, wrong-node/term rejection and explicitly
ignored operations. Transport errors, cancellation, shutdown, fencing and
unclassified failures after submission stop producer resend. They carry a client-side typed
unknown-outcome marker preserving the cause; no new wire code is introduced.
Failures obtaining a producer, failing in the client handler before enqueue, or
failing in the WAL adaptor before interceptor execution retain the existing
behavior. A remote StreamingNode reports the last case by setting
`StreamingError.append_not_submitted` in the produce response. This is a flag
on the existing error, not a new code. Older StreamingNodes leave it unset, so
their rejections remain ambiguous to the client.
Backend retries within the same logical append remain unchanged.

Proxy projects this marker to the existing `ErrServiceWriteOutcomeUnknown`.
Unknown outcome takes precedence over any other VChannel's rejection, and cannot
authorize a replacement-update CAS retry. Only definitely rejected VChannel rows
can follow the existing snapshot-rebuild retry. Conditional updates retain their
existing public execution-error projection. Transactional messages continue to
use the transaction retry/outcome protocol.

## Recovery, CDC and rollout

After WAL reopen, the existing history floor rejects snapshots predating the
new writer's recovered boundary, even when the PChannel term did not change.
Standalone Upsert recovery and consumer replay preserve its decided effects;
there is no new unfinished transaction to reconstruct.

CDC forwards the complete primary-decided Upsert, including its CAS proof. The
secondary skips local term/history/CAS admission and local row-lock admission,
uses the existing replication admission and local segment assignment, and
publishes PK versions at the receiving message's local TimeTick after append.
It does not rerun the primary's read or update decision. Historical replicated
transactions retain their existing prefix recovery and local Flush behavior.

Deploy StreamingNodes that accept CAS autocommit before enabling producers that
emit it. An older server rejects a CAS message without transaction context;
there is no automatic fallback to another write protocol after submission.

## Verification

Unit tests cover admission boundaries, insert and delete-only PK conflicts,
same-snapshot contention, exclusion before TimeTick, disjoint progress, failed
append publication, redo, malformed proof, secondary proof bypass, one-message
production, ambiguous response handling and public error priority. Existing
transaction tests cover the retained path. Integration coverage exercises public
partial update across WAL reopen and adds partial update to the real CDC suite.
Execution results and environment limitations belong in the change's validation
report; test definitions alone do not establish rollout or performance results.
