# TimeTick & Transaction

## TimeTick

PChannel-level monotonically increasing log sequence number assigned to every WAL message. Defines total order within a PChannel and serves as the MVCC visibility boundary. **Only comparable within the same PChannel.**

See [TimeTick Message Semantic](../message/message-semantic-time-tick.md) for the TimeTick message itself.

### Allocation

Every message receives a unique TimeTick from the TSO via `AckManager.AllocateForAppend()`. Transaction sub-messages each get their own TimeTick; the assembled transaction uses CommitTxn's TimeTick as its overall TimeTick.

This append-specific entry retries both timestamp allocation and barrier advancement
without an attempt or elapsed-time limit, until success or cancellation of its caller's
context. For a WAL append, that context follows the WAL lifecycle, not the client RPC.
The shared allocator's per-RPC 10-second timeout (or another transient coordinator error)
must not escape as a failed append on a live WAL after an earlier interceptor changed
in-memory state. Only successful allocation publishes an acker and advances the allocated
watermark.

Retries occur outside both the shared allocator's mutex and the AckManager mutex.
Barrier waits also remain outside the AckManager mutex: the allocator's slow barrier
path may need other allocations to advance it. Background TimeTick sync uses the
single-attempt `Allocate()` entry and retries on the inspector's next sync; it has no
preceding append mutation to preserve, and its context belongs to the process-wide
inspector rather than the individual WAL. Making that path retry forever while holding
the AckManager mutex could prevent a WAL from shutting down during a TSO outage.

### Confirm and Sync

Every TimeTick transitions: **Allocated** → **Confirmed** → **Synced**.

- **Confirmed**: Append completed and `Acker.Ack()` called. The confirmed watermark (`lastConfirmedTimeTick`) advances only when all TimeTicks ≤ it are acknowledged — any in-flight message blocks advancement.
- **Synced**: A background `TimeTickSyncInspector` periodically drains confirmed entries, constructs a TimeTick message with `Timestamp` = confirmed watermark, and appends it to the WAL. When no real messages exist in the batch, a non-persisted TimeTick is generated (skips WAL backend write).

### Consumer-Side Reordering

`ReOrderByTimeTickBuffer` collects messages in a min-heap. On TimeTick message arrival, drains all messages with TimeTick ≤ T in order — restoring total order regardless of physical WAL write order.

## Transaction

The TxnManager coordinates multi-message transactions within a single VChannel. Each sub-message gets its own TimeTick during allocation; at the consumer side, the assembled transaction uses CommitTxn's TimeTick as its overall TimeTick, making it one logical WAL entry.

See [Transaction Messages](../message/message-semantic-txn.md) for message types and invariants.

### Transaction Lifecycle

1. **Begin**: Allocate a TxnID and a TimeTick. Create a `TxnSession` tracking in-flight and successful logical body counts.
2. **Append**: Each message in the transaction increments the in-flight counter and refreshes the session TTL.
3. **Commit**: Close body admission and wait for in-flight appends. Check a nonzero Commit `body_cnt` against successful appends; zero skips validation for legacy transactions. A mismatch rolls back the session and releases references, causing a whole-transaction retry. After successful Commit append, mark the transaction as committed. The transaction's messages become visible to consumers as a single atomic group at the assigned TimeTick.
4. **Rollback**: Mark the transaction as rolled back. All messages in the transaction are discarded.
5. **Expire**: Expiration TimeTick = `lastTimetick + keepalive`. Each successful body append refreshes `lastTimetick` (lease renewal). An InFlight transaction whose current TimeTick ≥ expiration rejects further appends with `STREAMING_CODE_TRANSACTION_EXPIRED`. An admitted or committed transaction does not become a retryable expiration when its lease elapses.
6. **Force-fail**: The [Lock](lock.md) interceptor aborts all active transactions in the affected scope after an exclusive operation is successfully appended. Failed, deduplicated and explicitly ignored operations do not abort.

A Commit of either origin interrupted by WAL cancellation/fencing stays unresolved until
recovery; it is neither marked committed nor reset for retry on the old writer.
Ordinary backend errors retry below the interceptor. See
[Append retry and writer lifetime](../walbackend/walbackend.md#append-retry-and-writer-lifetime).

All exclusive operations, including Flush and ForcePromote, use one scope-based
terminal-session cleanup: mark unfinished sessions rolled back, release references,
remove them from active and recovered maps, and notify recovery/shutdown waiters.
Committed sessions keep their outcome. There is no transaction-origin selector.
Terminal state releases confirmation barriers without waiting for lease expiry.
The replication helper clears the corresponding prefix under the same WAL lock;
CDC can then replay the full source transaction. See [Local Flush Control](local-flush.md).

### Scope and duplicate handling

A transaction belongs to one VChannel even if it writes multiple segments. Local
ManualFlush therefore resolves only that business VChannel's transactions; FlushAll
resolves the whole PChannel. Incomplete replicated transactions need not finish
before a local Flush: its durable abort boundary allows the complete transaction
to be replayed with new local segment assignments.

At consumption, every exclusive operation immediately discards unfinished
transactions in the same scope, regardless of `_ur` or replication origin.
An AlterReplicateConfig record marked Ignore does not abort.
ManualFlush on CChannel does not abort business transactions.

Distinguish three kinds of duplicate when reasoning about `body_cnt`:

| Duplicate | Existing protection |
| --- | --- |
| A backend retries one logical append | Same local TimeTick; scanner physical deduplication removes retry copies before transaction assembly. |
| CDC replays a source body | Same immutable source MessageID; the receiver deduplicates before append and does not increase the accepted-body count. |
| A primary producer retries a body as another logical append | A new TimeTick can reach the WAL; the producer's expected body count detects excess successful appends at Commit. |

Count equality proves completeness only with the producer contract: all intended
bodies have succeeded before Commit, or, on a replica, accepted distinct source IDs
are a subset of one immutable source transaction. A count alone cannot establish
message identity. Zero deliberately skips validation for compatibility. These
preconditions do not remove the local transaction's mutex or in-flight wait: primary
body appends can be concurrent even though replicated appends are serialized.

### Successful Commit result retention

Native Commit retries consult a bounded tombstone cache before allocating another
TimeTick or looking up the active session. A hit returns the cached MessageID,
TimeTick, LCMID and transaction context without appending or advancing MVCC. Commits
of the same TxnID are serialized through result publication. Only successful appends
publish results; session cleanup and scoped abort do not remove committed results.

`streaming.txn.tombstoneMaxCount` (default 1024 per WAL) and
`streaming.txn.tombstoneMaxLifetime` (default 1m of WAL TimeTick) bound retention.
Either limit at zero disables retention. Duplicate requests do not renew the age.
Tombstones retain neither transaction bodies nor active-session references and do
not pin LCMID. Startup recovery reconstructs native Commit results from complete
transactions in its replay range, preserving their original age. Records before
the replay floor are not restored: this is best-effort retention, not a durable
exactly-once window. CDC keeps its source-checkpoint deduplication.

The live cache retains the MessageID returned by the successful backend append.
If a backend attempt persisted a Commit but lost its acknowledgment, retries can
leave multiple physical records for the same logical Commit. Recovery retains the
MessageID of the Commit used by the scanner to assemble the transaction; it need
not equal the live cache's MessageID. The TxnID, TimeTick and LCMID remain the same.
LCMID defines the safe replay start and TimeTick defines visibility, so physical
MessageID equality across recovery is not required. Later copies of that Commit
do not assemble another transaction after its builder has been removed.

### Definite pre-commit outcome retention

Expiration immediately rejects new requests, but already admitted bodies retain
their session, cleanup references and LCMID pin until they finish. Their delayed
keepalive cannot revive an expired transaction. Once no body is in flight,
TxnManager releases callbacks and active/recovered registry entries and retains
a lightweight terminal record. Exclusive operations already hold the WAL scope
lock, so their abort can release references immediately.
A later body, Commit or Rollback lookup
returns TransactionExpired while that record is retained. Cleanup captures the
outcome and marks expiration under the session mutex, so a request holding an old
session pointer cannot subsequently admit a Commit. Completed rollbacks and explicit
Commit rejections return TransactionExpired even before manager cleanup; the
result does not depend on whether the retry precedes the next TimeTick.
Admitted but unresolved Commits and successful Commits never become retryable solely because of cleanup.

This separate cache uses the same tombstoneMaxCount and tombstoneMaxLifetime limits:
each WAL retains at most the configured number of successful results **and** that
number of definite failure records. Failure retention starts at the cleanup or
exclusive-operation TimeTick. The existing TimeTick path ages it; no new timer or
LCMID pin is introduced. Repeated lookups do not renew retention. A replicated Begin
with a reused source TxnID clears the old failed-attempt record before registering
the new session.

Startup replay reconstructs definite failures for unfinished transactions dropped by
keepalive expiry or a scoped exclusive operation. A durable Rollback also proves
failure when its Begin precedes the replay floor. The recovery scanner records the
drop TimeTick and applies the same count and lifetime bounds through the startup
TimeTick. A later Begin with a reused CDC TxnID or a durable Commit clears the
old failure. TxnManager imports retained records in FIFO order with their original
timestamps, skipping active sessions. Commit returns `TRANSACTION_NOT_FOUND`
when the evidence precedes the replay floor or has been evicted and no successful
result is retained. TimeTick handles missing sessions according to request type.

- For a body or Rollback, it returns `TRANSACTION_EXPIRED` when the session is
  missing and there is no committed tombstone for the same TxnID and VChannel.
  Older Proxies recognize this code during a rolling upgrade. If a matching
  tombstone survives session cleanup, TimeTick preserves `TRANSACTION_NOT_FOUND`.
  A live session applies its own state checks.
- For Commit, a retained successful result or definite expiration record answers
  the retry. When the outcome history is missing, `TRANSACTION_NOT_FOUND` ends
  the current producer's retry loop.

On transport failure, the producer retries the same message, preserving any
assigned TxnID. Only a server response of `TRANSACTION_EXPIRED` permits a fresh
transaction. The producer replays ordinary messages on the affected VChannel
with a new TxnID. If the batch contains a partial-update CAS message, it
returns `PartialUpdateRetryable` so Proxy can re-read and rebuild the write.

Proxy maps Commit-stage `TRANSACTION_NOT_FOUND` to the non-retriable
system error `ErrServiceWriteOutcomeUnknown` (public code 13), telling the caller
that the write result is unknown, the write may have succeeded, and retrying may
result in duplicate data. The error includes the VChannel of the corresponding
failed append response, using the original message order preserved by AppendMessages.
For conditional Upsert with a WriteCondition, this unknown-outcome error after a
write attempt is wrapped as `ErrCollectionConditionalUpsertExecution` (public code 112), with the
message `conditional upsert may have partially committed; automatic replay is unsafe`.
The response remains non-retriable and preserves the inner unknown-outcome message
and its VChannel. Thus clients may receive code 112 rather than code 13 on this path.
An unknown outcome takes precedence over another shard's rejection, including a
CAS conflict; it cannot authorize whole-request replay. Plain UNRECOVERABLE,
transport errors and explicit expiration are not reclassified based on text or
connection history.

`TxnSession` rejects another Commit on an admitted or committed session with
`InvalidTransactionState` even after its lease elapses. For a native Commit retry
on such a transaction, the TimeTick interceptor returns the retained result when
available. If the tombstone is unavailable, it returns `TRANSACTION_NOT_FOUND`
both before and after `CleanupTxnUntil`. Older producers that predate this code
can retry the same Commit with its original TxnID until cancellation or timeout.
Older servers still conflate missing sessions with expiration. Both sides need
the corrected semantics for the new behavior.

## LastConfirmedMessageID

A property attached to every ImmutableMessage. **Guarantee**: reading from this MessageID ensures all subsequent messages have TimeTick strictly greater than this message's TimeTick (including assembled transaction messages).

`lastConfirmedManager` maintains a min-heap of in-flight messages ordered by MessageID. A message can be popped from the heap (advancing `lastConfirmedMessageID`) only when **both** conditions are met:

1. **No concurrent write in-flight**: `EndTimestamp` (= `lastAllocatedTimeTick` at ack time, recording which TimeTicks were already allocated when this message finished writing) < current confirmed TimeTick — all messages allocated up to that point have been confirmed, so no smaller MessageID can still enter the heap.
2. **Txn resolved** (if transactional): the transaction is committed, rolled back, or expired — no more body messages can appear under this transaction.

When both hold, no future message can have a MessageID smaller than this entry, so it is safe to advance.

Recovery rebuilds this same heap from every unfinished transaction's Begin and
body messages, referencing the actual recovered `TxnSession`. The startup TimeTick
is their conservative EndTimestamp because it fences all old-writer appends. The
initial LCMID remains the minimum of the startup TimeTick MessageID and unfinished Begin
LCMIDs; subsequent ordinary ACKs remain constrained by the reconstructed heap.
Commit, rollback, expiration and scoped abort release the recovered entries through
the normal session lifecycle. Historical entries are not republished into the
write-ahead buffer as new acknowledgements.

## Key Packages

- `internal/streamingnode/server/wal/interceptors/timetick/` — TimeTick interceptor, `AckManager`, `lastConfirmedManager`, sync inspector
- `internal/streamingnode/server/wal/interceptors/txn/` — `TxnManager`, `TxnSession`
- `internal/streamingnode/server/wal/utility/` — `ReOrderByTimeTickBuffer`
