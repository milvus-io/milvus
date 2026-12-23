# Idempotent Write

- Feature DRI: @tinswzy
- Primary Approver: @chyezh
- Independent Approver: @czs007
- Design Review: 2026-06-04

- **Created:** 2026-06-04
- **Status:** Under review
- **Component:** Proxy | StreamingNode | Metastore | Storage | Client
- **Related Issues:** milvus-io/milvus#50007
- **Released:** TBD

## Summary

A client that loses the response to an `Insert` has no safe recovery: retrying may
double-write the rows, not retrying may lose them. Idempotent write makes an insert
retry a no-op on the server and return the original result.

The mechanism has two halves. An **idempotency key** rides on the write, and a
per-vchannel **dedup window** in the streaming node answers a repeated key from the
first attempt's result instead of appending again. Behind the window, a **summary
store** durably records what the pchannel wrote, so the window can be rebuilt after a
restart or a WAL failover rather than only covering in-process retries.

This document owns the client contract and dedup-window behavior.
[WALSummary Design](wal/summary.md) owns the shared storage format, persistence,
recovery, retention and GC protocols. RecoveryStorage restores interceptor
windows by streaming unexpired history at the startup barrier. See
[WALSummary integration](wal/summary.md#7-implementation-and-integration-status).

Idempotency is always available for `Insert`: a non-empty client-supplied key
opts that request into deduplication. A request without a key is an ordinary
write; the proxy never generates a key from its payload. There is no global or
collection-level enable switch. WALSummary is always on, independently of
whether any request carries a key.

## Motivation

### The gap

The write path between a client and the WAL has several points where a request can
succeed while its response is lost: client timeout, proxy crash after append,
streaming node failover, network partition. The client sees an error and cannot tell
"not written" from "written, response lost".

Both recoveries are wrong:

- **Retry** — if the first attempt landed, the rows are written twice. With autoID
  the duplicates are not even detectable by primary key, because the retry allocates
  fresh IDs.
- **Do not retry** — if the first attempt did not land, the rows are silently lost.

Every production ingestion pipeline has to solve this above Milvus, usually with its
own dedup table keyed by a business ID. That work is repeated by every user, and it
cannot be done correctly for autoID collections at all.

### Why the existing mechanisms do not cover it

- **Primary key uniqueness** is not dedup: Milvus insert semantics allow duplicate
  primary keys, and autoID assigns a new key per attempt.
- **The WAL's own delivery guarantees** cover the streaming node's internal replay,
  not a client-initiated retry that produces a *new* message.
- **Upsert** is not a substitute: it requires a client-owned primary key, and it
  changes the write semantics (delete + insert) and cost.

### Goals

- An `Insert` retried with the same idempotency key is applied at most once.
- A duplicate retry returns the original attempt's primary keys, so the client's view
  of assigned IDs is stable across retries.
- Retained records survive streaming node restart and WAL failover within the
  configured lifetime measured from the original WAL commit TimeTick.
- No data loss in the summary store under any crash point.
- Keyless inserts bypass request-level deduplication and create no idempotency records.

### Non-goals

- **Encrypted collections.** An insert into a collection with an encryption zone is
  refused when a non-empty idempotency key is supplied. The duplicate
  answer is the first attempt's primary keys and it rides in the message HEADER, which the
  builder serializes into a plaintext property — the cipher covers the body only — and the
  client key sits beside it in another plaintext property. The summary store then writes
  both again to object storage. Supporting this means giving the header, the key property
  and the durable record a cipher-protected representation of their own; until then the
  combination is rejected rather than quietly weakened.
- `Delete` and `Upsert`. Only `Insert` reads the key: the proxy takes it from the
  incoming metadata in `Proxy.Insert` and nowhere else, so a key sent on either of the
  others is **ignored, not refused**. The Go client refuses one on `Upsert` before it is
  sent (`client/milvusclient`), but REST, pymilvus and raw gRPC callers reach the server,
  where it is dropped silently. Deleting the same rows twice is already effectively a
  no-op; `Upsert` needs its delete leg deduped as well, which is a separate design.
- Cross-cluster dedup of replicated writes. A replicated write is never deduplicated
  against the local window; it is only recorded there, so that a client retry after a
  planned switchover can reuse the result while the secondary retains the key (see
  [Replication and CDC](#replication-and-cdc)). Keys that replication had not delivered
  before a force promote are not recovered.
- Unbounded retention. Duplicate visibility is a bounded window (see
  [Retention](#retention)).

## Public Interfaces

### Request opt-in

A non-empty `idempotency-key` on an Insert is the only opt-in. No collection
property or deployment switch is required. An absent or empty key means every
request is a new write, even when its payload is identical to an earlier one.
Legacy global or collection enable settings have no effect.

### Configuration

| Key | Default | Meaning |
| --- | --- | --- |
| `streaming.idempotency.ttlPerPChannel` | `1m` | Retry lifetime from the original commit TimeTick, including after recovery. |
| `streaming.idempotency.maxSizePerPChannel` | `64MB` | Estimated hot-record bytes shared across all VChannels in one PChannel. Unexpired records spill under either the byte cap or the 64-record hot limit per VChannel. |
| `streaming.idempotency.bestEffortMinCountPerVChannel` | `16` | Soft per-VChannel count preference under capacity pressure; TTL and PChannel capacity override it. Recovery reserves no minimum. |
| `streaming.summary.maxRetentionBytes` | `4GB` | Per-PChannel retained-object byte floor for WALSummary GC. Regular prefix GC runs only above this size and preserves at least this many bytes after whole-chunk deletion. `0` removes only the byte floor; age, DataView and idempotency recovery protections still apply. |
| `streaming.idempotency.maxKeyLength` | `256` | Maximum accepted explicit key length in bytes. |

The previous default TTL was one hour. Explicit overrides continue to apply.
A shorter TTL takes effect on lookup. Increasing it can extend the life of
records still retained. Collected history can only be guaranteed for new writes
going forward. The hot-byte cap and soft count are captured at WAL open.

The shared retained-object budget remains independent of the idempotency cache;
see [Retention](#retention) and
[WALSummary configuration](wal/summary.md#34-configuration-and-checkpoint-integration).

### Client API

```go
client.Insert(ctx, milvusclient.NewColumnBasedInsertOption("coll").
    WithIdempotencyKey("order-4711"))
```

Also available on the row-based option. The key travels in the gRPC metadata header
`idempotency-key`.

Supplying a key to `Upsert` returns an error before the RPC is issued. The client
short-circuits that error rather than routing it into the schema-mismatch retry,
because no schema refresh can fix a caller mistake.

**Contract:** an explicit key must not be reused for a different payload. Reuse within
the retention window returns the first payload's result and does not write the new
rows.

If no explicit key is supplied, the request is not deduplicated. A client must
reuse its explicit key for retries and choose a new key for each new logical
write, including intentional writes with identical payloads.

### Wire protocol

- Message property `_ik` carries the key. A property rather than a header field, so
  one accessor serves every message type and both the mutable (interceptor) and
  immutable (recovery) sides. An empty key materializes no property at all.
- `InsertMessageHeader.idempotent_result` carries `{row_offsets, ids}` — the primary
  keys this write unit produced and where each row came from in the original request.
  See [Why the result is on the wire](#why-the-result-is-on-the-wire).

### Metrics

| Metric | Meaning |
| --- | --- |
| `idempotency_window_entries` | Retained entries per vchannel window. |
| `idempotency_window_inflight` | Keys currently being appended. |
| `idempotency_duplicate_total` | Duplicate hits served. |
| `idempotency_eviction_total` | Entries evicted from a window. |
| `idempotency_reader_physical_dedup_drop_total` | Scanner-side physical duplicate drops (see [Reader-side physical dedup](#reader-side-physical-dedup)). |

### Storage layout

The durable history is held by [WALSummary](wal/summary.md), shared with other
consumers. See its [object layout](wal/summary.md#22-objects-object-storage),
[section format](wal/summary.md#25-chunk-format-and-read-validation), and
[idempotency reader contract](wal/summary.md#51-idempotency).

## Design Details

### Architecture

```
client ── idempotency-key header ──► proxy
                                       │  validate explicit key, stamp `_ik`
                                       │  stamp per-write-unit insert result
                                       ▼
                            fan out by vchannel (+ split by size)
                                       │
                                       ▼
                          streamingnode: idempotency interceptor
                             ├── key seen?  ──► answer from window, do NOT append
                             └── new key    ──► append, record result in window
                                       │
                                       ▼
                                      WAL
                                       │
                                       ▼
                              summary store (durable)
                              manifest ── chunk objects
                                       │
                          restart ─────┴──► rebuild windows at WAL open
```

Two layers, deliberately separated:

- **The summary store** is a record of what a pchannel durably wrote. It stores
  committed write facts and nothing about why anyone wants them.
- **The dedup window** builds meaning on top. It decides what to keep and for how
  long; the store neither knows nor records that decision.

### Key identity

The explicit client key is used as-is after length validation. The dedup window
is scoped by vchannel, which identifies a collection shard. Clients must not
reuse a key for different logical writes within that scope, including writes
to different partitions or namespaces. The proxy does not hash the payload or
destination to invent a request identity.

### autoID and stable shard routing

Rows are routed to shards by `hash(primaryKey) % numChannels`. With autoID the proxy
allocates the keys, so a naive retry allocates different keys, routes rows to different
shards, and the per-shard dedup no longer lines up with the first attempt.

`reassignAutoIDForStableIdempotency` fixes the routing rather than the keys: it
allocates candidate IDs in rounds and keeps only those that hash into the bucket
matching the row's own offset (`offset % numChannels`), so row *i* always lands on the
same shard on every attempt.

**Accepted cost:** a candidate that hashes into an already-satisfied bucket is
discarded, and each top-up round deliberately over-allocates (`missing * numChannels`)
so that one round almost always suffices. ID amplification therefore grows with shard
count and shrinks with batch size: measured at ~1.01x for 100k rows over 4 shards,
~1.25x for 10k over 16, and ~21x for a 100-row insert over 64 shards, where the
over-allocation dominates — the last case is still only about 2k IDs in absolute terms,
and the ID space is `int64`. The loop is bounded at 256 rounds so a pathological hash
distribution fails loudly instead of burning the ID space forever; the common case is
one round. The cost applies only to autoID inserts carrying an explicit idempotency key.

The alternatives do not work: deriving the shard from the row offset directly breaks
`Delete`/`Upsert`, whose index-based routing hashes the primary key against the same
channel list, so the insert's row→shard assignment MUST equal `hash(assignedPK) % n`;
and deterministic PRNG-generated IDs cannot guarantee global uniqueness.

The channel list must not be permuted while doing this — `HashPK2Channels` is
index-based, and `Delete` hashes against the same unpermuted list.

### The dedup window

One window per vchannel, keyed by idempotency key. `Begin(key)` returns one of:

- **Owner** — first sighting. The append proceeds; on success the result is recorded.
- **Wait** — another request owns the key and is still appending. The waiter blocks on
  the owner's outcome, so concurrent duplicates converge on one append.
- **Duplicate** — the key has a completed entry. The stored result is returned and
  **no append happens**.

### Retention

The first successful append records the original WAL positions, commit TimeTick,
PKs and row offsets. Concurrent requests for the same key continue to share a
pending owner. The commit TimeTick determines expiry in memory, on disk and
during recovery. A duplicate hit changes only its hot LRU position.

The WAL assigns the TimeTick before the physical append and keeps it across
backend retries. Time spent retrying consumes the TTL. If the append takes
longer than the TTL, callers already waiting on the owner still receive its
result. A retry arriving after completion can append again immediately.

Each VChannel keeps at most 64 committed records hot. All VChannels share the
PChannel hot-byte budget and the existing soft-count preference. Under either
limit, an unexpired victim is written to local Pebble before releasing its hot
copy. A result larger than the byte cap spills directly. The byte estimate
covers record data. Pebble, WAL buffers, Summary chunks and pending requests
have separate memory costs.

The hot window and the local spill value share the same first response. On
admission the StreamingNode uses Snappy when it reduces the serialized size of
the insert result (PKs and request offsets). Results over 64 MiB stay in their
original protobuf representation to bound codec allocations. A retry expands
the block after releasing the PChannel mutex. WAL and WALSummary store the
original data.

One local Pebble database serves the node's writable PChannels. Each WAL open
allocates a private range identified by PChannel, term and open generation.
One batch writes an eight-byte commit TimeTick under the metadata key and the
serialized response under the result key. The record type precedes the VChannel
in the key, so TTL scans read the metadata range. On a hot miss, channels with
no spills skip disk. Otherwise a short snapshot probes metadata and reads the
payload only for a valid retry. Idle cleanup deletes expired pairs in bounded
batches, serialized with key reuse. A failed spill leaves the committed result
hot. A background storage failure wakes all WALs sharing the database and
makes them unavailable. One database writer owns submitted batches so a WAL
can stop waiting if a failed flush blocks a commit. The writer closes Pebble
and releases its directory lock only after the outstanding commit returns.
The last store waits for this cleanup unless a failure coincides with an
active write stall.

Only SSTs use the local disk inside the database directory. Pebble keeps
MANIFEST, CURRENT and OPTIONS in memory because the spill database is rebuilt
on every open and a MANIFEST I/O failure can terminate the process. Manifest
rotation targets 1 MiB. A missing live SST invalidates the shared database
and stops new admissions. The node's ownership marker and exclusive lock
remain on disk outside the database directory.

At startup, WAL replay brings Summary to the recovery barrier. Recovery then
streams unexpired keyed facts from durable chunks, sealed chunks and pending
records into the same two tiers before admitting writes. GC protects the full
unexpired keyed range regardless of the hot-byte budget. Local shutdown retires
only that WAL's range while other WALs are active. The last close removes
the database files. A fresh open clears abandoned database files under an
exclusive node directory lock and reconstructs the window from Summary and WAL.

### DDL that empties a collection

An idempotency record describes an executed request, not whether its rows still
exist. `DropCollection`, `TruncateCollection` and `DropPartition` do not clear the
interceptor's window or filter retained WALSummary records. Within the retained
window and the same vchannel scope, a delayed retry returns the original result
without executing the insert again, even if another operation removed its data.
Otherwise, a timeout followed by truncate and a late retry would reinsert data
that the truncate had removed.

A new logical write needs a new client key, or no key when retry deduplication
is not requested. DDL does not discard request history. Drop and recreation
under a new collection ID creates new vchannels and hence a different deduplication scope. Normal
resource validation still applies; this does not promise that a request against
a removed collection bypasses validation or always returns a cached response.

History is bounded by the existing retention policy. Closing an interceptor
releases its in-memory state; summary retention GC releases durable chunks.
The summary contains no DDL invalidation markers.

This follows the request-identity contract described by
[Stripe's idempotent requests](https://docs.stripe.com/api/idempotent_requests)
and the deleted-resource, late-retry example in
[AWS Builders' Library](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/).

### Transactions

One insert fans out to one message per vchannel, and a vchannel's rows are further
split into several messages when they exceed `pulsar.maxMessageSize`. The producer
groups all messages of one vchannel into a **transaction** whenever there is more than
one, and stamps the idempotency key on the synthesized `CommitTxn` message only.

The interceptor therefore never dedups a txn body — bodies are appended normally and
their insert results are buffered per `(vchannel, txnID)`. Dedup happens once, on the
commit. A duplicate commit is short-circuited, the transaction is never committed, and
the scanner discards the uncommitted bodies. A partial write unit can never land.

Three consequences worth stating:

- A duplicate commit **synthesizes a rollback** for the retried transaction, whose
  `BeginTxn` and bodies were already appended under a new txnID. Without it the session
  lingers until keepalive expiry, stalling checkpoint advancement and accumulating WAL
  garbage per retry. The rollback is only synthesized for a transaction positively
  known to be still open.
- If the txn buffer expired before the commit arrives, completing with a nil result
  would permanently store an entry whose duplicates return the retry's own unpersisted
  IDs. The commit fails with `TransactionExpired` instead — deliberately an
  *unrecoverable* code, so the resumable producer rebuilds the whole transaction
  (re-appending the bodies repopulates the buffer) rather than hot-retrying a commit
  that can never succeed.
- The buffer is reclaimed only when the **owner** resolved the entry. A waiter that
  exited on its own context must not reclaim it: the owner may still sit between
  `Begin` and `Build`, and dropping the buffer would leave a committed entry with no
  result.

### Why the result is on the wire

`InsertMessageHeader.idempotent_result` carries `{row_offsets, ids}` per write unit.
Both halves are needed and neither is derivable at the streaming node:

- `ids` — for autoID collections the primary keys are server-allocated and a retry
  allocates different ones, so the duplicate answer must carry the originals. They do
  exist in the message body, but the streaming node never decodes an insert body on the
  append path (segment assignment and size estimation all read the header), and
  decoding would materialize every column including vectors to extract an 8-byte key
  per row, on the write hot path, without even having the collection schema to locate
  the primary column.
- `row_offsets` — the mapping back to the original request's row order exists only in
  the proxy; it is not in the body at all. It could in principle be recomputed on retry
  since routing is deterministic, but the size-driven message split boundaries would
  also have to match between attempts. A `maxMessageSize` change or a schema change
  moves them, and a recomputed mapping would then scatter primary keys to the wrong
  rows silently.

The `ids` payload is redundant for client-supplied primary keys, since the retry
already has them. The first version stamps it unconditionally to keep the write path
uniform; making the stamp conditional on autoID is tracked as follow-up work.

The interceptor enforces the pairing invariant: an insert carrying a result but no key
is rejected, because it would be appended outside the window and its result could never
be served.

## The summary store

[WALSummary Design](wal/summary.md) is the authoritative storage design. In
particular, it defines [manifest coverage](wal/summary.md#24-manifest-and-sections),
[chunk encoding and validation](wal/summary.md#25-chunk-format-and-read-validation),
and the [paired sections consumed by idempotency](wal/summary.md#51-idempotency).

## Normal operation

### Write path

```text
append(msg with `_ik`)
   -> window.Begin(key)
        Duplicate -> return stored result, no WAL append
        Wait      -> wait for the owner's outcome
        Owner     -> append to WAL, then window.Complete(key, result)
```

The append interceptor updates its in-memory window. RecoveryStorage's ordered
WAL consumer separately calls `WALSummary.ObserveMessage`;
summary staging is not a synchronous step of the interceptor's append path.
See [WALSummary lifecycle](wal/summary.md#3-lifecycle-and-persistence).

### Persist path

Use the [WALSummary persistence and checkpoint contract](wal/summary.md#34-configuration-and-checkpoint-integration).
The summary owns asynchronous persistence; the recovery integration must honor
its confirmation frontier before allowing WAL truncation.

## Startup and recovery

The idempotency consumer rebuilds each window from its retained summary
sections and WAL replay, preserving the original result and dedup scope.
The shared recovery algorithm, failure handling and physical replay position
are defined in [WALSummary recovery](wal/summary.md#6-recovery-and-term-takeover).
See [integration status](wal/summary.md#7-implementation-and-integration-status)
for what is wired on this branch.

## Chunk GC

See [WALSummary retention GC](wal/summary.md#4-retention-gc) and the separate
[cross-owner GC TODO](wal/summary.md#9-gc-design-cross-owner-coordination-todo).
The idempotency consumer accepts bounded history expiry. Keyless traffic does
not clear retained history or authorize deleting data needed by other summary consumers.

## Split-brain fencing

See [WALSummary term arbitration](wal/summary.md#23-term-arbitration) and
[checkpoint ownership](wal/summary.md#62-checkpoint-ownership-and-truncation).
These guarantees belong to the shared recovery integration, not the interceptor.

## Interaction with WAL truncation

See the [confirmation and truncation contract](wal/summary.md#62-checkpoint-ownership-and-truncation).
A checkpoint must not discard WAL containing request history that cannot yet
be recovered from WALSummary.

## Replication and CDC

Replicated messages are **recorded in the window but never checked against it**.

The window is never read for a replicated message. The replicate stream has its own
exactly-once delivery via source-timetick checkpoints, and the idempotency key inside a
replicated message belongs to the *source* cluster's window history. Deduplicating
against the local window would silently drop replicated writes whenever the key happens
to sit in this cluster's window — after a demotion, or after the source released the key
and a client legally re-issued it. So a replicated message is appended unconditionally.

The window is written after the append. A replicated Insert carries the source's key and
its `idempotent_result` header; a replicated transaction carries them on its bodies and
its commit, and the interceptor merges the body results on the commit exactly as it does
for a native transaction. The recorded entry replaces an entry already held for the key:
when the source evicted the key and a client legally reused it, the newer write is the one
a retry must see. The recovery observer applies the same rule, so a window rebuilt from
Summary carries the replicated keys too, and restore already keeps the newest record per
key.

During a **planned switchover**, each PChannel appends `AlterReplicateConfig`
after its preceding replicated writes have updated the window. A client retry on the
promoted cluster returns the original primary keys if its window still holds the entry.
Each cluster applies its configured TTL to the WAL commit time, including spilled records.
Routing lines up because row *i* goes to shard `i % n` on every attempt and a secondary
names its VChannels by PChannel index.

A native request releases the role lock while waiting for function resources, segment
readiness, or another owner of the same key. If the topology changed during the wait,
the request checks the current role and window again before it can append.

After a **force promote**, replication may also have missed writes. A retry appends
again when the promoted cluster has no entry for the key.

Recording is best effort. A replicated write must land even when its key cannot be
remembered. A replicated transaction is recorded only when the buffer holds a result for
every body, that is, when the buffered count equals the commit's `BodyCnt`. On a restart the
replicate side recovers an open replicated transaction from the WAL and ignores the resent
bodies it already holds; the interceptor restores the buffered results of those bodies from
the same `TxnBuffer`, so the commit still finds every body. The buffer is released only
after the commit lands, so a rejected commit that the source replays also finds the earlier
bodies.

A replicated body is buffered with an infinite keepalive, no matter what keepalive the
source stamped on it. The source owns a replicated transaction's lifecycle, so the buffer
is reclaimed only once the txn session leaves the txn manager — never by a timetick-based
expiry. That matters on a restart: the reopened WAL places the vchannel MVCC at the
recovery timetick, which can sit far beyond a body's timetick plus the source keepalive,
and would otherwise delete the very results the restore just filled, leaving the commit
unrecordable and the key forgotten.

When a replicated write lands but cannot be recorded (a malformed result header, an
incomplete transaction, or a commit without `BodyCnt`), the entry held for its key is
dropped. That entry describes an older write, for example one the source has since evicted
before a client legally reused the key, and serving it would answer a retry with another
write's primary keys. Without the entry the retry appends again, as it did before replicated
keys were recorded. The interceptor also removes the key from such a write before the
append, so the WAL holds it as a keyless write. Otherwise Summary would record the key
with the untrusted result, and a window rebuilt after a restart would serve it again.

During WAL replay, Summary also checks records written by older secondaries. A
replicated transaction can supply a duplicate result only if its nonzero commit
body count matches the complete set of insert results. A replicated single insert
with a malformed result retains its write position as a keyless record.

A known limitation remains. A keyless write does not invalidate older Summary records of
the same key. If Summary still holds a record of an older write under that key, a window
rebuilt after a restart serves that record again. This occurs only when the source sends
a malformed result header, an incomplete transaction, or a legacy commit without
`BodyCnt`, after eviction and reuse of the key on the source.

## Reader-side physical dedup

Switching between the write-ahead buffer stream and the WAL scanner stream can deliver
the same logical message twice with *different* message IDs, which the existing
message-ID dedup cannot catch. The reorder buffer additionally drops a non-TimeTick
message whose timetick was already seen.

**Invariant:** the timetick interceptor assigns a unique timetick to every appended
message, so two genuinely distinct non-TimeTick messages never share a timetick while
both are retained. A repeated timetick can therefore only be a physical replay. If a
future code path ever lets two genuinely distinct messages reach this buffer with the
same timetick, the second is silently dropped — **this invariant must be preserved.**
Drops are surfaced by a warn log and `idempotency_reader_physical_dedup_drop_total`.

Physical deduplication is always active and does not depend on a request key.
Legacy VersionOld messages are exempt from TimeTick deduplication because
several messages split from one old insert can share a TimeTick.

## Design Decisions

Trade-offs that were argued and settled, with what was rejected and why.

### PChannel TTL and budget with soft VChannel protection

Hot LRU and the existing soft VChannel floor govern memory placement. A local
spill preserves an unexpired original response under pressure. Paired Pebble
keys keep large results out of expiry scans and negative lookups. See
[Retention](#retention) and the [layout measurements](https://github.com/milvus-io/milvus/issues/56600).

The shared object budget and consumer-frontier decisions remain documented in
[WALSummary retention](wal/summary.md#4-retention-gc).

### DDL preserves request history

**Chosen:** retain executed requests across DDL until ordinary retention removes
them. A retry must not repeat its side effects after a different request deletes
the data. New intent is expressed with a new key.

**Rejected — clearing the window or filtering summary records at the DDL timetick.**
Both turn a delayed retry into a new insert. Clearing only the in-memory window
also makes behavior differ before and after recovery. Request identity is
explicitly supplied by the client and is not changed when data is deleted.

### Shared storage decisions

Manifest content, section separation, immutable chunk identity, asynchronous
publication and takeover ordering are defined in
[WALSummary Design](wal/summary.md). They are shared by all summary consumers
and are not separately specified by the idempotency feature.

## Compatibility, Deprecation, and Migration Plan

**Compatibility.** Keyless inserts remain ordinary writes and carry no `_ik`
property or idempotent result. Inserts with a non-empty explicit key are
idempotent without configuring a global or collection switch. Requests written
without a key do not acquire an idempotency identity retroactively.

`InsertMessageHeader.idempotent_result` remains an optional field; older readers
ignore it. Reader-side physical deduplication and WALSummary are always active.
RecoveryStorage reads Summary for transform recovery and bounded idempotency
restoration, and runs shared retention GC. Existing Summary data remains readable;
no access timestamp or per-key eviction cursor is added to the durable format.

**No data migration.** The feature is unreleased; there is no earlier on-disk format.

## Test Coverage

**Unit** — proxy explicit-key opt-in, keyless pass-through, ignored legacy
switches, key length validation, autoID routing stability and result merging; window
owner/wait/duplicate decisions, cross-VChannel LRU eviction, idle TTL cleanup,
soft-count preference, original-age restoration, restore-from-snapshot,
transaction commit dedup with rollback synthesis, expired transaction buffers,
replicated writes recorded without being checked, and DDL preservation of request
history.

Shared codec, persistence, recovery and GC tests are described in
[WALSummary validation](wal/summary.md#10-validation-and-source-map).

**StreamingNode integration** — `TestWALIdempotencyAppend` in
`wal_idempotency_test.go` checks duplicate responses within one open WAL,
including the original message ID, TimeTick and last-confirmed position.
`TestRecoveryStartsWALSummary` reopens the WAL and verifies the
original append result. Bounded recovery tests assert actual chunk-read counts,
TTL boundaries, duplicate-key selection, keyless skipping, cancellation, and
snapshot consistency across concurrent seal/upload/append transitions.

**Known gaps:** an automated SDK restart harness, failover during an in-flight
append, and long-running memory tests under skewed shard load.

## Future Work

- **Stamp `idempotent_result` only for autoID collections.** For client-supplied primary
  keys the retry already has them.
- **`Upsert` support**, which requires deduping the delete leg as well.
- **Lazy window restoration.** Use the existing
  [section indexes](wal/summary.md#25-chunk-format-and-read-validation) to load
  keys and offsets first and fetch primary keys only when a duplicate is served.
  This requires a consumer read path that does not eagerly rebuild full results.

## Known Limitations

- **Ambiguous append errors.** Releasing the key on append failure assumes an error means
  nothing was written, but some WAL implementations may land the write despite returning
  an error (the pulsar walimpls documents exactly this). In that window a same-key retry
  re-owns the key and appends again, producing duplicate rows — the same outcome a retry
  without idempotency would produce. WAL open reconstructs retained landed keys
  from Summary and replay within the configured TTL. Closing the
  live-process gap requires reconciliation against the recovery-side observer.
- **Retry lifetime.** A key can be reused once the original commit expires.
- **The byte budget is not RSS.** Expiry removes cached records, while window
  metadata, in-flight requests, Summary objects and decoding have separate costs.
- **Shared-store limitations.** Assignment identity, checkpoint fencing and
  unresolved cross-owner GC constraints are described in
  [WALSummary](wal/summary.md#63-storage-lifetime-and-failure-boundaries).
- **Partial fan-out retries.** A retry after an attempt that reached only some shards is
  deduplicated on the landed shards and appended fresh on the missing ones — the intended
  outcome. The proxy cannot distinguish it from the pathological case where one shard's
  window released a key its siblings still hold, so the mix is logged rather than
  rejected: failing would break the legitimate case.

## References

- Implementation: milvus-io/milvus#50007
- Shared storage design: [WALSummary](wal/summary.md)
- Streaming system guide: `docs/agent_guides/streaming-system/streaming-system.md`
