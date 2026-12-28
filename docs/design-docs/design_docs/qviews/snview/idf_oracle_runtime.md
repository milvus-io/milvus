# StreamingNode IDF Oracle Runtime

## Contract

Each QueryView owns references to its required BM25 fields. Within a vchannel,
fields with the same partition scope, output field ID and function signature share
one oracle, including growing statistics, sealed descriptors and lazy loading.
SchemaVersion and LoadInfoVersion identify the View binding, not the shared data.
Adding an unrelated field reuses existing BM25 fields; adding a BM25 field loads
only that field. Views share current aggregates across request DataVersions. Statistics are the
newest DataView baseline successfully prepared for that oracle, plus applied
live growing events. "Newest" is local to SN;
it does not mean the coordinator's globally latest DataVersion. They are not historical
MVCC snapshots. Segment selection, MVCC visibility and Up serving leases remain
versioned independently. A query plan fixes its IDF vectors and average document
length for SN/QN execution; all BM25 subqueries in one plan read fields at a common DataVersion under
one event-application read lock and all participating oracle read locks.

DataView lifecycle protects referenced objects until the view is fully Dropped.
An old view's release acknowledgement must follow the required IDF transition,
or complete Oracle shutdown. This design relies on that protection and does not
implement a missing-object/GC full-rebuild fallback.

## Retained state

- Per shared field, one aggregate: document frequencies, row and token counts.
- One mutable BM25Stats per contributing growing segment, with flush/seal metadata.
- Sealed resource descriptors (segment, partition, exact stats paths/manifest),
  without per-segment sealed statistics, memory cache or local disk cache.
- Current DataVersion, serialized preparation and at most one shared lazy materialization.
- Growing contribution membership (segment IDs only), without duplicate statistics.

There is no DataVersion-to-statistics map within an oracle. Different partition scopes or function semantics retain separate growing statistics
and aggregates. A View guard retains its fields while preparing or serving. The
last guard releases the field, cancels/drains its reads and removes it from the pool.
Same-ID resource changes replace the old descriptor and contribution. Zero
frequency keys are removed; map capacity can be compacted after substantial
shrinkage.

## Initialization

QueryRuntime initialization installs the WAL capture and ordering context. Every
View, including the first, prepares its own resource bindings from an exact-schema
WALView snapshot. IDF loads sealed resources concurrently under one process-wide limit and merges
each completed result immediately, discarding parsed segment statistics afterward.
A worker holds its permit through both decoding and merging, preventing an
unbounded queue of decoded segment statistics. Growing
statistics come from persisted stats and snapshot inserts and remain in memory.
RecoveryStorage may capture WAL inserts before its asynchronous pack writer has
materialized BM25 outputs. `Body`/`MustBody` return a shared read-only decode
result under the [Immutable Message Body Cache](../../wal/message_body_cache.md)
contract. Both the growing search segment and IDF recovery use
`MaterializeInsertRequest` and `storage.CopyInsertRequestMetadata` to own the
request metadata and field wrappers before filling missing function outputs.
Large column values remain borrowed read-only; existing outputs are preserved,
and neither consumer modifies the cached Body. IDF fills missing outputs through
the shared FunctionRunnerManager using an oracle-owned registration of its exact,
immutable collection schema. The oracle borrows that schema without deep copying
or projecting it: other owners of the same schema version must observe the same
complete definition. IDF explicitly prepares and executes only its required BM25
outputs. Preparation acquires their file resources and constructs their runners before
snapshot replay or live publication, including for an empty shard. Snapshot and
live inserts reuse those prepared runners. Initialization failure releases the
registration; normal retirement releases it after the oracle's consumers drain.
Independent owner keys let other oracles and Views retain shared runners and file
resources. This schema-dependent materialization remains outside the Body cache
and is not deduplicated by it.
Only required BM25 output fields contribute. Required fields come from the internal `required_fields` scope, independently of user preload hints. Live events buffered during build are
applied before readiness. Partial initialization is never published.

The default eager mode materializes the aggregate during initialization. With
`queryView.idfOracle.lazyLoadSealedStats=true`, initialization prepares growing
stats only. The first BM25 query discovers sealed resources for the runtime's
recorded target DataVersion and materializes the shared aggregate. Concurrent
queries share one load. Canceling a query releases its waiter. A newer target
cancels the shared load, which remains registered until its reads exit. Queries
with live request contexts then retry against the new target. Runtime close
cancels and drains outstanding reads.
The same applied-event barrier and final-commit checks protect first publication.
During Phase 1, typed retryable IDF resource failures and resource RPC Unavailable
or DeadlineExceeded errors become VIEW_INVALIDATED, allowing the caller to retry
planning (possibly on the same view). This classification is confined to the IDF
resource call; tokenization, plan validation and other execution errors retain
their original classification. A canceled or expired query context takes priority
and is never turned into a view retry. A failed materialization is not cached.
Changing the lazy setting affects subsequently created field oracles.

An independent `PrewarmOnView` request can borrow a serving View and start this
materialization for its exact DataVersion. The attempt ends if the oracle
advances to a newer target. A prewarm-initiated load at the current target is
canceled when its last waiter leaves. Pure prewarm reads share at most half the
process-wide read limit, rounded down. At a limit of one, a cold background
attempt is skipped. A query joining a queued prewarm can use the full limit.
If a resize prevents the remaining reads, the oracle drains admitted work,
discards the partial aggregate and lets any waiting query retry. See
[the warmup hint design](../../20260907-load-collection-warmup-hint.md#6-streamingnode-lazy-bm25).

`queryView.idfOracle.sealedStatsLoadConcurrencyRatio` defaults to 4 times CPU cores
and dynamically resizes the shared limit. Both new configuration keys are version
3.1.0. Reads reuse `queryNode.idfOracle.readBufferSize` and the existing storage
open/read retry configuration.

## Refresh and handoff

A received QueryView prepares its explicit DataVersion before reporting Ready.
Preparation first passes the owner final-commit check and applied-event barrier,
then advances that View's shared fields to a common baseline. The old aggregate remains usable
while I/O proceeds. An unmaterialized lazy runtime only updates its target; it
performs no sealed I/O until the first BM25 query. Once materialized, all later
preparation is synchronous. There is no independent background advancement task
or per-version prepared-resource map.

Initialization and refresh use the exact-version resource RPC and validate its
response. The RPC expands compressed BM25 LogIDs into object paths on owned
copies of the log descriptors; shared DataCoord metadata remains unchanged.
StorageV3 continues resolving statistics from the selected manifest version.
Equal or older targets reuse the aggregate without a fetch. Coordinator
progress alone does not select a different version; seal notifications supply
handoff metadata only. Failures classified as locally retryable remain Preparing
and retry through NodeScheduler; failures requiring Coordinator intervention
invoke OnUnrecoverable. The intended ownership and current classification gaps
are recorded in [Preparation failure ownership](../../wal/streamingnode_vchannel_wal_view.md#preparation-failure-ownership).
An in-progress
preparation returns the scheduler delay sentinel to another preparation instead
of blocking a scheduler worker behind it.

Compare resource descriptors, not only segment IDs. Read removed sealed resources
from their recorded old S3 locations into the negative delta; read added resources
into the positive delta. Unchanged resources require no stats reads. Growing
contributions leaving the aggregate are subtracted from their in-memory stats.
Reads occur outside the Oracle mutex and use bounded streaming buffers.

After initialization, the Oracle mutex also owns all growing-statistics access,
including segment membership, mutable segment statistics, flush/seal metadata,
and cleanup. Cleanup runs in the same critical section as aggregate publication
or target advancement, rather than using an independent store mutex after
releasing the Oracle lock. Live events, version preparation and lazy
materialization can run on different goroutines; each observes consistent
membership and statistics under this one lock.

Insert materialization, column conversion and private BM25 delta computation run
outside the Oracle lock using immutable schema metadata. Under the write lock,
the Oracle rechecks the segment's flushed/sealed state and merges the delta into
both retained growing statistics and the current aggregate. Queries can read the
previous complete aggregate during conversion. Event application remains ordered
by QueryRuntime, so its barrier cannot overtake this publication.
Version selection borrows growing statistics within that critical section (or
exclusive initialization). Merging copies their counts into the aggregate or
delta; no borrowed statistics escape the lock, so per-segment snapshots are unnecessary.

One refresh executes at a time, keeping the sealed membership base stable. A WAL
event barrier is enqueued under the vchannel owner lock after object reads and
drained by the query dispatcher before commit. Commit reconciles
growing handoff, then applies the complete delta and publishes membership/version
under one lock. Readers never observe a partial subtraction. Ordinary unrelated
inserts update growing stats and the aggregate and do not invalidate S3 work.
A failed or cancelled read discards its unpublished delta and retries; the last
complete aggregate remains available.

A replica snapshot covers its shard's `RequiredStreamingVersion`. Each successful
assignment sync queues `SealedVersionCovered` after all first-seal events through
that version and before the readiness barrier. Eager refresh and lazy materialization
wait for applied coverage of the target, including when compaction has replaced
a growing segment with a different sealed ID. A directly listed growing segment
still needs its own seal. Other flushed segments without a seal remain growing
until a later handoff, so another shard can advance independently. Release carries
the remaining minimum DataVersion and its shard requirement into field preparation.
Without assignment sync, every unresolved flush still delays publication.

Empty growing segments retire on flush without waiting for a sealed DataVersion,
which the coordinator does not assign to empty segments. Growing BM25 stats
can then be freed even if old QueryViews retain the physical search segment.

The oldest QueryView watermark still controls GrowingRuntime resource GC. It no
longer controls IDF freshness. Before completing a view release, IDF must reach
the remaining view watermark; closing the last runtime instead cancels/drains
refresh work and releases all statistics. No scheduled worker waits for another
queued task on the same scheduler.

## Read-schema preparation

A View binding captures an exact read-schema WAL snapshot and buffers the concurrent
live tail with a bounded queue. Missing fields are prepared privately, then published
together after the buffered tail drains. Each field remembers its snapshot cutoff,
so even late dispatcher events covered by the snapshot cannot count twice. A final
applied-event barrier brings reused fields through that snapshot prefix before Ready.
Each WAL event updates each shared field once, regardless of its View reference count.

The existing QueryView Acquire/Release lifecycle owns resource guards. Withdrawal
cancels preparation/planning, but cleanup waits for borrowed operations to exit.
The last owner removes its field and drains lazy materialization before release is
acknowledged. Surviving fields advance through the remaining DataVersion floor before
old DataView files may Drop. No historical schema/load identity map survives solely
because the shared QueryRuntime remains alive.

TODO: Make View resource release retryable. IDF binding Release currently waits
for the preparation mutex, so another View's slow resource preparation can hold
up a shared scheduler worker. Retrying must preserve the binding and its references
until release actually completes; replacing Lock with a skipped TryLock is unsafe.

Read-only CCollections are shared by `(CollectionID, SchemaVersion)` with separate
View load scopes. Function registrations have distinct owner keys while the existing
function manager shares unchanged function signatures. Native execution handles pin
the exact read schema independently, so View retirement does not destroy a borrowed
native collection. PartitionStats retains its existing View reference ownership.

## Query behavior

A bound BuildIDFBatch accepts a query context for lazy initialization and do not
select statistics by request DataVersion. Query text is tokenized
before reading the aggregate; a batch of field/token requests aligns shared field baselines and reads them under
the event lock and oracle read locks without copying the global vocabulary. Phase 2 uses the resulting
plan parameters, without another Oracle read.

An empty latest aggregate cannot prove that an older view has no rows. It must
not set SearchOptimization.Skip. For an empty corpus, document-frequency lookup
uses zero counts and average document length uses the positive fallback 1. Missing
required fields are errors, not empty corpora. This keeps scoring finite without
incorrectly suppressing old-view candidates.

## Cost and validation

For one shared field, with vocabulary U, growing statistics G and sealed
metadata M, steady memory is O(U + G + M), independent of concurrent DataVersion
count. Total memory sums over the field identities owned by live or draining Views;
retired schema/load versions alone retain no field state. Refresh
adds positive/negative delta memory plus at most C decoded segment statistics and
C read buffers, where C is the process-wide concurrency limit. Large compactions
may approach corpus size. The read limit bounds task count, not bytes; a very large
single segment can still require substantial decoding memory.
Metadata comparison remains O(M); stats I/O follows changed resources. After first materialization, query IDF
work is O(query nonzeros) with no object-store requests. There is no local IDF
file cache. Eviction trades an additional old-stats S3 read for lower memory.

Validate flush/compaction and same-ID replacement, concurrent inserts, delayed
seal notification, failure/retry/cancellation atomicity, release ordering, multiple
old/new views sharing unchanged fields, prompt last-owner reclamation, hybrid-query consistency, empty latest corpus
with nonempty old-view candidates, and stable memory/read counts across many
versions. Use real BM25 RPC validation as well as deterministic tests.

Key packages: wal/vchannel/idf, wal/vchannel/queryresource,
wal/adaptor/query_plan.go, datacoord/services_sn_query.go, storage/stats.go.

## Merge decisions for BM25 loading optimization

The disk-backed cache from 6f0e1991 is intentionally excluded. Its benefit is fewer
S3 reads when removing sealed contributions; its cost is disk occupancy proportional
to retained resources, local-file references/cleanup, and additional preparation
state. DataView lifetime already protects the source objects. This implementation
keeps the established no-cache resource contract and adopts lazy loading, bounded
parallel reads, immediate aggregation, retryable streaming reads, and chunked
decoding independently. It also preserves loaded partition/field scope, StorageV3
manifest recovery, batched hybrid-search scoring and atomic delta validation.
