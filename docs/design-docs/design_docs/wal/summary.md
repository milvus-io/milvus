# WALSummary Design

- Feature DRI: @tinszwy
- Primary Approver: @chyezh
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

**Status:** The asynchronous write, recovery and local GC workflow is implemented
and wired into RecoveryStorage, including independent backlog checks and
checkpoint gating and startup idempotency-window restoration (§7).
The existing object-key encoding is retained; §8 describes forward
generation-prefix discovery and its recovery cost.
The cross-owner GC protocol is not yet designed; see the TODO in §9.
The shared bounded-read contract (§5.4) is used by local SN TransformLog
bootstrap subscriptions (§5.5). The [L0 consumer](summary_l0_materializer.md) uses bounded
reads, range statistics and Summary backlog requests.
The qv branch wires remote/QN subscriptions through the same Summary reader.

The protocol added by this feature is still under development. Intermediate
branch versions are not compatibility targets: removed draft messages and
fields are deleted without reservations, and Transform indexes must provide
the current section boundaries and statistics.

## 1. Core Purpose

WALSummary is the WAL consumer-side summary of a physical WAL channel: it
centrally stores the brief fields of the WAL that downstream features need
(for example primary keys, idempotency, TimeTick, and Delete transform records).
It exists for two reasons:

1. **Log compression.** Keeping only these brief fields instead of the whole
   raw WAL history shrinks the log size and lets the WAL checkpoint advance;
   features no longer need to replay a large amount of WAL, which would make
   fault recovery slow.
2. **VChannel-level lazy loading.** The summary is stored centrally at
   VChannel granularity, so any VChannel-level component can be recovered
   lazily from the retained window on demand, instead of from the raw WAL.

## 2. Organization

### 2.1 Scope And Dependencies

```text
RecoveryStorage             -> walsummary (sole record observation/storage)
RecoveryStorage             -> vchannel (owns SegmentViews and L0Materializer)
vchannel/l0materializer     -> walsummary read interface
SN TransformLog adaptor     -> walsummary read interface (implemented)
walsummary                  -> no dependency on its consumers
```

The summary is organized per pchannel and internally groups its records by
vchannel:

```text
walsummary.Manager (one per pchannel)
  +-- pending: ordered records not yet sealed
  +-- upload state: sealed chunks and their independent upload completions
  +-- continuous durable frontier: the prefix with no missing chunk
  +-- manifest: retained chunk/section index and data coverage boundaries
  +-- manifest dirty state: changes awaiting normal publication
  +-- readable coverage / change version: complete readable prefix (§5.4)
  +-- durableFrontiers: per-vchannel replay filtering positions
  +-- gcFrontiers: consumer progress used to decide retention
  +-- lastAcked: the continuous, recoverable summary confirmation position
```

Upload completion, dirty bookkeeping and GC work belong to runtime state.
They are not serialized into the manifest.

### 2.2 Objects (object storage)

There are two object types, under a root scoped by pchannel:

- immutable chunks, identified by writer term and sequence;
- one complete manifest per term, overwritten by subsequent publications
  within that term.

A new term's manifest contains the complete inherited index plus its adopted
and newly published data. It references previous-term chunks directly; neither
copying chunk objects nor traversing a manifest chain is required.

The design retains the current paths and fixed-width, zero-padded 20-digit
decimal numbers:

```text
<root>/walsummary/<pchannel>/chunks/<generation>_<term>
<root>/walsummary/<pchannel>/manifest/<term>
```

Recovery lists a small manifest directory and probes successive generation
prefixes after the manifest's published boundary. No reverse encoding, new
directory layout or StartAfter support is required; see §8.

### 2.3 Term arbitration

WALSummary owns no catalog (etcd) key. The integration obtains the current
assignment term and fences recovery-checkpoint advancement before restoring
summary state. If discovery finds a manifest from a newer assignment than the
caller's, the caller must not proceed as the writer.

Chunk keys include their writer term. Assignment handoff must also prevent a
superseded owner's GC from deleting objects still needed by the successor;
the unresolved protocol is tracked separately in §9. A same-term reopen must not
reuse an object key for different content, including objects beyond a recovered
sequence gap. A new writer term or an explicit immutable-key reuse protocol is
required. The implementation permits same-term recovery for reading, but
refuses to seal new chunks after such a reopen. Writers must receive a fresh
assignment term on every reopen, including attempts that left no manifest.

### 2.4 Manifest And Sections

The manifest describes the retained data organization and accelerates access:

- chunk identities, sizes and TimeTick ranges;
- per-vchannel section locations and record counts;
- the monotonically advancing published sequence boundary and corresponding
  covered WAL TimeTick interval, retained even when the chunk set becomes empty.

The manifest's `coverage: SummaryCoverage` stores the last continuously covered
`generation` and `term` together with `[start_time_tick, end_time_tick]` of the
complete summarized WAL interval. It is progress metadata, not an object
reference. Removing even every retained chunk leaves coverage intact. An empty
manifest is authoritative; it must never resurrect an older retained set.

All persisted Summary ranges use inclusive endpoints. Chunk footer and chunk
index `start_time_tick/end_timetick` describe complete WAL coverage `[start,end]`,
including keyless inserts and payload-free barriers. A new chunk starts at the
previous covered end plus one, so consecutive chunks satisfy
`next.start == previous.end + 1`. The initial start is the recovery checkpoint
TimeTick plus one, or 1 when starting from the beginning. TimeTick zero is not a
valid coverage start; a range containing one TimeTick has `start == end`.
No successor exists after the maximum TimeTick.

Per-VChannel and Transform indexes also use closed ranges, but their endpoints
are the actual first and last stored record TimeTicks. Coverage starts must not
be narrowed to the first stored record: messages without Summary payload still
belong to the covered WAL interval. Read APIs retain the exclusive cursor
contract `(after, through]`, allowing the next page to start after the previous
`CoveredThrough` without arithmetic on the cursor.

There is no additional covered position or physical message ID in Summary.
`LastAcked()` returns only a TimeTick; RecoveryStorage's
Tracker selects a completed WAL checkpoint at or below it. Only WALCheckpoint
persists the physical replay position.

`transform_fast_forward_time_tick[vchannel]` records the last retired Delete
boundary. GC advances it with each removed Transform index's end TimeTick and
publishes it atomically with reference removal, before physical deletion.
Materialization alone does not advance it. Readers explicitly report a
fast-forward when a cursor precedes the boundary; skipped history is never
reported as a proven empty interval. L0 must reject a fast-forward beyond its
durable materialized position as inconsistent recovery state.

Each VChannel index has paired idempotency/inserts sections and a separate
`VChannelSummaryTransformIndex { ref, start_time_tick, end_time_tick, total_size, total_rows }`.
The endpoints are actual Delete times. The totals count serialized
TransformLogEntry bytes and primary keys across Delete blocks, and both must be
positive for any non-empty Transform section.
DDL does not invalidate executed-request history.

### 2.5 Chunk Format And Read Validation

The format is shared by all consumers; the idempotency API contract remains in
[Idempotent Write](../20260604-idempotent_write.md). A chunk has this layout:

```text
16-byte header: "PSCCH001" | version | header size
per-vchannel payload sections:
  idempotency: {key, row_offsets}[]                    (optional)
  inserts:    {message_id, timetick, last_confirmed, ids}[]
  transform:  {timetick, delete blocks}[]              (optional)
protobuf footer: pchannel, generation, term, complete WAL TimeTick span,
  per-vchannel section indexes
SHA-256 of the exact footer bytes
4-byte footer length | "PSCFT001"
```

Each section reference records its offset, length and record count. The manifest
copies the stored footer's indexes and object size, so readers can select a
vchannel and section without a separate index lookup. Idempotency annotations
and insert facts are paired by position and sorted together; when an idempotency
section exists, its record count must match the insert section. Transform records
have their own ordering and do not participate in that pairing. Separating the
sections avoids storing primary keys twice and permits an insert-only consumer
to ignore idempotency annotations.

Payload sections have no self-describing boundaries or separate checksums.
Readers validate the header/version, footer framing and checksum, section
bounds, protobuf decoding and record counts. The checksum covers the stored
footer bytes, never a re-marshaled proto. Manifest objects use a separate
`PSMF0001` frame with version, payload length, protobuf payload and SHA-256 of
that payload. Corruption is reported rather than converted into an empty view.

The layout supports ranged reads, but the current store reads a whole chunk
and decodes the requested sections. Manager reads share the resident chunk
cache (§5.4.1); the uncached `ReadIdempotencySectionsOfChunk` Store API also
shares one read across requested vchannels. True section-only object reads
remain an optimization; an index entry alone does not make transfer cost constant.

Retries of an immutable chunk key accept identical bytes or equivalent decoded
records and coverage. If encodings differ but content is equivalent, the store
returns the existing object's footer and size: new offsets must never be paired
with old object bytes. Different content at the same key is corruption. This
retry check is not an atomic create-if-absent protocol and does not permit two
writers to share an assignment term; the fresh-term rule in §2.3 still applies.

## 3. Lifecycle And Persistence

```text
ObserveForRecovery(ctx, immutable), in WAL TimeTick order
  -> copy all committed insert facts and delete transform records
  -> seal ordered spans and assign chunk sequences before upload
  -> upload chunks concurrently; completion may be out of order
  -> extend the continuous durable prefix only across completed uploads
  -> mark eligible manifest changes dirty and submit to NodeScheduler
NodeScheduler manifest publication task
  -> overwrite this term's manifest with a complete index snapshot
  -> maintain LastAcked within the prefix that recovery can reconstruct
```

### 3.1 Ordered Publication After Concurrent Uploads

`FlushMaxBytes` triggers sealing when staged bytes reach the threshold.
`Manager.Run` independently checks the `streaming.walRecovery.flush` tail
thresholds once per second. Under pressure it targets AckTracker's continuously
completed TimeTick. If Summary has already acknowledged that point, the worker
has no work. If a sealed chunk covers it, the worker prioritizes the queued
upload or manifest publication. Otherwise it seals the entire staged batch.
The thresholds are independent of append rate limiting and default to 6 GiB,
6144 messages, or more than 512 MiB idle for 10 minutes. This works even when
AckTracker has no incomplete entries or no new messages arrive.
While append pressure is active, the same periodic check keeps requesting
persistence below the 6 GiB trigger until the controller can enter Recovery at
the byte low watermark. Independent flush triggers never start append limiting.
AckTracker stall requests target only VChannel consumers and never seal Summary.
Neither `dataNode.segment.syncPeriod` nor the checkpoint persistence interval
is a Summary sealing trigger. Small low-traffic batches may remain in memory,
backed by WAL, and pin the global checkpoint until size or tail pressure requires
persistence. This does not weaken the Summary confirmation bound.

AlterWAL observation explicitly calls `RequestFlushThrough` after updating the
observed frontier. The old WAL is fenced during a backend switch, so reaching a
size or pressure threshold cannot depend on later traffic. This asynchronous
request seals pending records with coverage through the payload-free AlterWAL
barrier, including during startup replay. It does not wait for object writes
or change confirmation, catalog publication, or the switch's checkpoint wait.
Ordinary TimeTick messages do not force sealing.

FlushAll also requests a flush through the marker's TimeTick on each PChannel.
Once preceding work is durable, periodic catalog publication can cover that
channel's receipt even if application writes stop. If the last record was
already sealed, its contiguous upload and the term's first manifest publication
release the marker even when newer records are still pending. The RPC still completes
on the existing L1/L0 broadcast acknowledgements.

Sealed chunks and dirty manifests continue on their own scheduler retry paths;
periodic persistence checks do not manufacture completion or bypass the first-manifest
requirement. Empty backlog produces no new chunk.
Observation retains no source WAL handle and performs no object-storage I/O.
In the target read integration, Summary installs records and their complete
readable coverage before VChannel observation can advance L0Materializer's
requested window. This ordering does not wait for upload or publication.
The caller owns the scheduler lifetime. The existing convention that a zero
`FlushMaxBytes` disables size-triggered sealing is unchanged.

Summary also governs **materialization backlog**: Deletes not yet consumed into L0, whether pending, sealed or already
persisted. An upload does not discharge this work. Backlog governance may issue
a coalesced, bounded progress request to the VChannel owner even with an empty
pending buffer and no new WAL traffic. It must account for recovered retained
history and distinguish work needing L0 output from output awaiting durable
VChannel metadata. The latter needs metadata publication, not duplicate output.
An ordinary Summary seal/upload is not automatically an L0 flush request.
RecoveryStorage wires the backlog callback and passes
`SummaryMaxRetentionDuration` to `Manager.Run`. The worker compares the
earliest outstanding Delete's original WAL physical time with that age
budget. For a partial durable section it caches the first remaining Delete
by VChannel and cursor. Materialization, durable progress and channel
removal invalidate that proof. Retention pressure targets only the oldest
blocking chunk.

The same one-second loop calls the VChannel policy evaluator outside the
Summary lock for every channel with outstanding Deletes. This rechecks live
capacity and idle limits even without new traffic. Idle uses the most recent
observed Delete and a minimum safe row count, independently of retention age.
`ReportMaterialized` suppresses redundant consumption before metadata is saved;
only `AdvanceGCTimeTick` from durable metadata authorizes release.
See [L0Materializer §5](summary_l0_materializer.md#5-read-and-materialize).

Chunk sequence order follows the ordered input stream, not upload completion
order. An upload completing at sequence N makes N eligible for the manifest
only when every predecessor after the published boundary has completed too.
Every successful chunk upload checks whether it extends that prefix. For
example, if 101, 103 and 104 have reached S3 but 102 has not, a manifest
previously ending at 100 may advance only to 101. When 102 completes, the
continuous frontier can advance through 104 and one manifest update can
include all three newly eligible chunks. An out-of-order completion that does
not extend the continuous prefix creates no manifest change by itself.

Each eligible chunk is immutable and fully accessible before its reference is
published. Same-term manifest publications must be serialized, or protected by
conditional writes, so an older snapshot cannot overwrite a newer one.
Transient failures retry the same immutable chunk content. A failed predecessor
pins the continuous frontier; later completed uploads cannot bypass it.

A terminal Summary error pins confirmation and stops further observation and
readable-coverage advancement. All terminal transitions, including sealing
invariant failures, notify the owning RecoveryStorage once outside Summary
locks. The owner marks the WAL unavailable through its existing fatal handler;
it does not synchronously close the WAL from the failing task. Ordinary storage
outages remain retryable and normal shutdown does not report a fatal failure.
`ReadIdempotencyRecovery` checks the terminal error before planning and after
reading chunks, including when the idempotency cache is disabled. WAL open
therefore fails instead of accepting a partial recovery result from a terminal
Summary.

### 3.2 Confirmation And The First Publication Of A Term

`LastAcked` exposes a continuous TimeTick that the specified recovery algorithm
can reconstruct. A copied/released source message or an isolated completed
upload does not establish this property. Non-record messages can extend the
confirmed span once preceding record-bearing messages are safely covered.

Restore does not perform a manifest PUT inline or wait for publication. Once
its in-memory state is initialized, a dirty manifest is submitted directly to
NodeScheduler as described in §3.3. The first publication under the current
term must contain the full inherited and adopted index, together with any
eligible new chunks.

Until this first publication succeeds, external checkpoint advancement must
not depend on new chunks written under this term: recovery discovers the term
through its manifest and probes only that manifest's term. Chunks under a term
with no manifest are left out by that recovery algorithm and must remain
replayable from WAL. Restore does not wait for this scheduled write.

After a term has a discoverable manifest, any confirmation beyond its published
boundary must still be reconstructible as a continuous tail under §6. Neither
a sequence gap nor work under an undiscoverable term can advance confirmation.

DDL does not erase idempotency records or create manifest persistence work.
A delayed retry with the same key must not execute again merely because
truncate or drop removed the original data. New logical writes use new keys.

### 3.3 Dirty Manifest Scheduling And Coalescing

Marking the manifest dirty directly ensures that a manifest publication task
is submitted to NodeScheduler. This applies after recovery has installed its
state, when a chunk upload extends the continuous frontier, and when retention
changes the retained index. It does not depend on a new chunk arriving, another
flush request, or a periodic external check. Restore enqueues the task without
performing or waiting for its object-storage write; task execution may proceed
asynchronously once the restored state is ready.

Only one manifest publisher per manager may execute at a time. Further dirty
updates join an already queued or running task instead of creating concurrent
PUTs. The publisher captures the latest eligible complete index and its runtime
revision; several chunk completions may therefore share one manifest PUT.
Snapshot capture and same-term publication ordering must also serialize GC
edits so a stale snapshot cannot reintroduce a deleted reference.

A successful PUT acknowledges only the captured revision. If another update
arrived during I/O, the task publishes the remaining dirty state before it
finishes. Task completion and the decision to submit a successor are coordinated
with dirty-state updates so no wakeup is lost. A transient failure preserves
dirty state and retries through NodeScheduler even if no more chunks arrive.
Pending-work reporting includes dirty manifests and their tasks. Runtime task
and revision bookkeeping is never serialized into the manifest.

Recovery applies the same continuous-prefix rule as upload completion. Finding
later chunks, even the final generation of a scanned prefix, does not authorize
skipping a missing predecessor. Only the validated continuous tail is included
in the restored dirty manifest submitted to the scheduler.

### 3.4 Configuration And Checkpoint Integration

`ManagerConfig` supplies flush/cache limits, Summary retention bytes/duration,
regular/orphan GC intervals, and the idempotency recovery retention configuration.
WALSummary and Delete recording are always active. A zero flush threshold disables
size-triggered sealing; `RequestFlushThrough` still requests progress independently.
RecoveryStorage supplies a live `FlushL0MaxSize` getter for the staging threshold.
An observation reads the current limit before deciding to seal. Retention uses:

- `streaming.summary.maxRetentionBytes`: 4GB, a lower bound after whole-chunk GC;
- `streaming.summary.maxRetentionDuration`: 24h, minimum retained history age;
- `streaming.summary.gcIntervalDuration`: 10m, regular prefix collection;
- `streaming.summary.orphanGCIntervalDuration`: 24h, unreferenced file collection.

The old `streaming.summary.maxBytesPerPChannel` key and internal chunk-count policy
are removed, with no compatibility fallback. Retention configuration is captured at WAL open.
Nonpositive GC intervals disable the respective loop; zero bytes/duration remove
that retention floor, never the DataView, idempotency or publication protections.
Byte capacity accepts a nonnegative integer with an optional binary K/KB, M/MB
or G/GB suffix; invalid or overflowing values prevent WAL opening instead of
silently becoming zero. Production wiring clamps negative duration values to zero. GC runs in a
separate cancellable worker, independently of persistence and incoming traffic.

Publication is scheduled independently of the RecoveryStorage checkpoint tick.
The integration must combine its own completed frontier with `LastAcked()`;
it must not publish or truncate beyond the summary's recoverable TimeTick.
Different TimeTicks can have the same safe LastConfirmedMessageID, so comparing
only message IDs does not establish this bound. A physical replay position and
logical coverage TimeTick serve different purposes.

An object-storage failure pins confirmation until retry succeeds; it does not
require synchronous object writes inside a checkpoint transaction. WAL-level
backpressure handles accumulation (§8.3). Persistence and GC observability must
track this asynchronous progress. The old `idempotency_persist_total` and
`idempotency_pending_gc_chunks` descriptions from the synchronous design are
not implemented metrics of the standalone manager and do not define its API.

## 4. Retention GC

This section states the agreed retention and deletion-ordering contracts.
Cross-owner GC coordination remains TODO in §9.

Regular GC first requires both retained object bytes above the configured floor
and the oldest retained chunk's physical start time older than the duration.
Equality skips the round. The historical manifest coverage start is not the oldest
retained time: coverage remains stable after retirement.

Scan only the continuous prefix. Each candidate must satisfy all of:

1. Removing the whole chunk leaves at least `maxRetentionBytes` retained bytes.
2. Its physical end TimeTick is strictly older than `maxRetentionDuration`.
3. Every Transform section is released by its VChannel's DataView retention.
4. It lies before the suffix required for idempotency recovery.

Stop on the first failed condition; never skip a pinned chunk. The entire scan
produces one retirement list and one manifest revision, followed by asynchronous
physical deletion of that list. Whole-chunk granularity can keep bytes above the
configured floor indefinitely. No object-store orphan listing occurs in this path.

Only one prefix deletion batch is pending at a time. Each batch records its
retirement manifest version and the reader epoch active before truncation.
Deletion requires that version (or a later one) to have been published and those
readers to have exited. Later appends need not be published, and later suffix
readers do not delay the batch. Transform and idempotency readers share this pin;
all asynchronous loads finish before releasing it. Missing objects count as
successful deletes, including object stores returning `ErrIoKeyNotFound`.

Coord may omit a collection whose lock is held by a concurrent catalog update.
The caller retains its previous DataView frontier or collection-origin pin for
omitted entries. A blocked head chunk still blocks the entire suffix.

Orphan scanning retains its independent periodic schedule and conservative
global reader/publication checks. There is no startup sweep; repeated owner
lifetimes shorter than its interval may starve orphan collection by design.

Idempotency protection shares recovery's durable selection: walk newest chunks
within `streaming.idempotency.ttlPerPChannel`, charging encoded Insert/Idempotency
sections against `streaming.idempotency.maxSizePerPChannel`, including the whole
budget-crossing chunk. If TTL-valid history does not fill the budget, protect all
valid history without padding with expired records. Pending/sealed records cannot
reduce the durable protection requirement. Default 24h Summary retention already
covers the default 1h idempotency TTL; independent protection also handles longer
idempotency TTL settings. Serialized capacity is not live cache memory usage.
Transform records required by retained DataViews cannot be discarded to meet a
budget. Transform records beyond the durable L0 cursor are protected too.
New VChannel tombstones are published only after L0 completes through Drop.
A cleaned-up VChannel retains its tombstone until the authoritative Summary
manifest no longer retains its Delete history. `CanCleanupVChannel` also requires
confirmed observation through the cleanup boundary and completed manifest
publication; in-memory retirement is insufficient. Physical object deletion
can finish after the tombstone is removed.

GC has no persistent work queue inside the manifest:

1. compute a retained index without the objects to release;
2. publish that manifest successfully before deleting any released object;
3. protect readers still using a previous manifest snapshot;
4. asynchronously delete objects that are no longer needed.

A crash after step 2 leaves garbage, not a missing referenced object. A later
background sweep may rediscover garbage from the object set and authoritative
retained index. The sweep must distinguish obsolete objects from in-flight or
recoverable unpublished tails, respect reader lifetimes, and obey term
ownership. It must not delete every unreferenced object indiscriminately.
Orphan GC runs on its own interval. Both unreferenced chunks and superseded
manifests must have a known object modification time strictly older than the
configured retention duration. This is the storage provider's last successful
write time, conservatively delaying cleanup of rewritten files; log TimeTicks do
not establish file age. Keep the current manifest even when empty, higher-term
objects, and the current term's unpublished recoverable tail. Failed ordinary
DELETEs are retried from the same list; restart rediscovers leftovers by orphan GC.
Its scan cost is outside the Restore path. The local implementation pins reader
snapshots with `readMu` and captures a fully published retained index and coverage
under `publishMu`. Acquiring the exclusive reader lock proves that readers of
older snapshots have finished. Scheduler tasks yield for retry rather than wait
for either lock. GC releases both locks before object listing and deletion,
using the frozen index and coverage throughout the sweep: retired references
cannot reappear in this manager, previous-term references are inherited only
during Restore, and new current-term generations beyond the captured coverage
are excluded even if uploaded or published during the sweep. New readers
therefore cannot reference candidates, while new publication proceeds during
slow deletion. Garbage is rediscovered in bounded deletion rounds. These rules
protect only one manager; cross-owner deletion safety remains the TODO in §9.

The manifest's published coverage boundary never moves backward when retention
removes chunks, including the last chunk. Recovery only adopts objects after
that boundary, so an old object awaiting deletion cannot re-enter the index.
An existing empty manifest is authoritative and must not cause fallback to an
older manifest that still references retired objects.

Each Transform section must end at or before the minimum of its VChannel's
`dataViewRetention` and `gcFrontiers`. Zero or missing progress pins the
section. Only a successful catalog write or restored metadata supplies durable
M. `ReportMaterialized` suppresses redundant backlog requests without releasing
this pin. Final catalog deletion clears both frontiers, runtime progress and
query barriers for that VChannel lifetime.

WALSummary is a continuous PChannel log summary. Retention is evaluated per
VChannel, but GC only removes a continuous prefix of whole PChannel chunks.
RecoveryStorage initializes `dataViewRetention[vchannel]` from each recovered
`VChannelMeta.create_collection_time_tick`; missing legacy metadata uses zero.
Initial CreateCollection installs its origin too. Replayed creation and Segment
lifecycle changes must not reset a frontier already refreshed from Coord.

Each GC round pulls `GetDataViewRetention` with the PChannel name. Coord selects
each Collection's oldest retained DataVersion, including temporary tombstones
until durable deletion, and returns `VChannel -> F` for matching shards.
Coord must not aggregate unrelated channels into a single PChannel minimum.
The baseline uses `F = min(W, A)`. The
[non-exclusive compaction proposal](../20261223-nonexclusive-compaction.md#l0-retirement-and-replay-retention)
uses `F = min(W, A, R)` from that same oldest retained version, including
its frozen rewrite constraint. The latest Delta watermark G controls L0
retirement separately and must never replace this retention result.

The response encodes this mapping as three packed parallel arrays:
`collection_ids`, `vchannel_indices`, and `transform_start_after_timeticks`.
Entry i uses the request's PChannel to reconstruct its VChannel; the arrays must
have equal lengths. A malformed response fails the round before any frontier is
updated. The encoding changes neither the selected versions nor omission semantics.
Unpublished/missing snapshots produce no entry for those channels. The reply is
merged under the retirement lock only into registered, unreleased VChannels;
omitted channels keep their existing pins, and completely unknown channels
conservatively have zero retention. An RPC
failure skips the round. There is no whole-response VChannel coverage check.

When both retained bytes and the oldest coverage age exceed their configured
thresholds, scan chunks from oldest to newest. Every Transform section must end
at or before its own VChannel's retention. The chunk must also satisfy the age,
remaining-byte and durable idempotency recovery constraints described below.
Stop at the first ineligible chunk; never skip it to delete later chunks, and
never delete a VChannel slice independently. Idempotency-only chunks remain
subject to those retention constraints. A low frontier for a VChannel absent
from the head chunk cannot block that chunk.

An empty reply does not release pins. Once a VChannel's durable tombstone is
cleanup-ready, all Segment metadata is deleted and query references are gone,
the VChannel module sets its retention to `DroppedVChannelTimeTick`. This releases
its Summary dependency before waiting for `CanCleanupVChannel`; waiting for
tombstone deletion first would create a cleanup cycle. Other VChannels and the
time, byte and idempotency retention still constrain continuous-prefix retirement.

After Summary retirement is published and VChannelMeta deletion is persisted,
`removeModule` removes the retention entry through the final cleanup notification.
Coord responses cannot register entries or overwrite a Drop release, so an
in-flight reply cannot resurrect a deleted lifetime or pin a released one again.
Recovery reconstructs origin pins from surviving VChannelMeta records, then
re-evaluates the same durable Drop cleanup conditions. No new persistent field
or RPC change is needed. Manifest fast-forward records are separate history
boundaries and are not removed with the volatile retention entry.

Subscription delivery cursors do not authorize GC. The RPC has a bounded timeout
and runs outside Summary locks.

The read contract also requires a durable fast-forward boundary (§5.4).
Reference removal and that boundary must be published consistently, so restart
cannot report removed history as a successfully read empty interval. Local read
pins protect in-progress I/O; view-level requirements protect future reads.

After term T's complete manifest is successfully published, manifests with
terms strictly less than T can be deleted asynchronously. Keep T's manifest:
it is the recovery root, including when its retained chunk set is empty. This
cleanup does not require copying or deleting older-term chunks that T still
references. It runs after normal publication and through background retries,
never during Restore, and does not wait for those chunks to expire. The manifest
directory should normally contain only a handful of objects, ideally one after
cleanup. Failed cleanup or repeated interrupted handoffs can temporarily leave
more objects; discovery must still consider all of them.

## 5. Consumers

### 5.1 Idempotency

[Idempotent Write](../20260604-idempotent_write.md) owns key derivation, duplicate
responses and PChannel cache retention with soft per-VChannel preferences.
WALSummary stores the committed facts needed to reconstruct those responses: the key and original row offsets
from the annotation, plus primary keys and original WAL positions from the
paired insert record. A committed transaction contributes its committed write
unit, not independent dedup entries for its uncommitted bodies.

`ReadIdempotencyEntries` and `ReadIdempotencyEntriesOfVChannels` select entries
by vchannel and TimeTick across retained chunks and in-memory records. The
general APIs return the full requested range. Startup uses
`ReadIdempotencySnapshots`: it captures pending, sealed and durable records at
one boundary and plans a newest chunk suffix before I/O. Manifest TimeTicks
apply `streaming.idempotency.ttlPerPChannel`; the sum of Insert and Idempotency
section lengths charges `maxSizePerPChannel`, including one whole boundary
chunk. Pending keyed facts consume their encoded bytes; keyless pending facts
are skipped. Sealed sections consume the equivalent complete section lengths.
Only wholly keyless sections are skipped: a mixed section charges both keyed
and keyless insert facts and their aligned annotations, although only keyed
facts enter the recovered window. This can shorten the recovered keyed history
relative to the live window or an unsealed tail, even within the TTL; a retry
outside that suffix may append again. Repeated keys do not reduce planned encoded
cost, and no `bestEffortMinCountPerVChannel` reservation expands the suffix.

Selected chunks are read oldest first in bounded batches of four through the
shared cache. Ordered post-load admission promotes newer chunks even when reads
finish out of order, without downloading their acquired payloads again. Each
section is decoded once by this reader and each VChannel/key retains its newest
result. `ReadIdempotencyRecovery` preserves chunk boundaries and per-section
TimeTick order through the handoff. Replaced key slots are removed rather than
updated in place, then compacted without sorting. The per-VChannel compatibility
view shares the same Record/result objects; `ReadIdempotencySnapshots` remains
its map-based wrapper. Startup consumes the ordered view by a chunk-local merge,
not by collecting and sorting all records again. The live window still enforces
its own record-byte budget. WALSummary
does not persist access refreshes, window membership or a per-key eviction
cursor. It does keep runtime consumer frontiers where retention safety requires
them, as for L0Materializer. DDL does not invalidate executed-request history;
replicated writes do not contribute foreign keys to the local dedup view.

The observer stages every committed Insert, including keyless and replicated
writes. A transaction contributes one insert fact at its commit TimeTick when
it contains Insert bodies; a Delete-only transaction contributes only Transform
records. Missing client keys are represented by empty strings and never create
local dedup identities. The codec may omit an all-empty idempotency section;
mixed keyed/keyless sections retain positional alignment.

Insert facts contain WAL positions and TimeTicks, plus primary keys and row
offsets when an existing local header result supplies them. Observation does not
decode Insert bodies to extract keys or store vector payloads. Replicated writes
retain local positions with an empty key and no source-cluster result. If a
transaction result cannot be reconstructed, keep the insert fact without a dedup
identity rather than restoring an incomplete duplicate response.

Every staged insert participates in Summary confirmation: the global checkpoint
cannot pass it until its Summary record is recoverable. This prevents an
insert-only workload from indefinitely advancing the checkpoint without creating
Summary coverage. It adds per-write metadata staging/persistence and recovery
work; header results add their existing per-row cost. A full primary-key history
and its retention contract are not introduced by this change.

### 5.2 Summary L0 Consumer

[L0Materializer](l0_materializer.md) consumes the transform section directly.
It observes WAL messages only to merge a requested materialization boundary;
it keeps no copied record window. Work requires a capacity or idle trigger, an explicit
completion request after related L1 flushes, or a Summary backlog request;
the L1 safety bound alone is insufficient. Once admitted, it reads a bounded
range from Summary, writes/registers L0 output, and updates
`VChannelMeta.transform_materialized_time_tick` through the VChannel owner.
Recovery restores that cursor and rebuilds the requested boundary through
ordered replay, including RecoveryBarrier; it does not preload Delete history.

The transform section contains Delete payloads only. Payload-free Barriers
advance readable coverage and the materializer's requested boundary, but are
not staged or written as records. Pure Inserts produce no transform entry;
general Summary coverage may still pass their positions.

Summary owns persistence, manifest publication and LastAcked. The materializer
reports its release position only after the corresponding VChannel snapshot is
durable. Both full and base-only snapshots must participate in that callback.
This release position is only one input to shared-store retention.

### 5.3 Consumer Lifecycle

WALSummary is a permanent PChannel component. It records Delete transforms and
all committed Insert facts regardless of request-level idempotency. There are
no global, collection or transform enable switches. Keyless inserts carry an
empty idempotency annotation and do not clear existing request history.

The standalone `RemoveAllObjects` helper is destructive maintenance, not a
feature-toggle or corruption-recovery workflow. Repair must preserve the
history required by every consumer.

### 5.4 Transform Read Contract

This is the shared storage contract implemented by `TransformReader`, used by
the local SN TransformLog adaptor and available to the retained Summary L0
consumer. The semantic result is:

```text
ReadTransform(vchannel, after, through, row/byte limit)
    -> Entries, CoveredThrough, ReadableThrough, FastForwardTimeTick, Changed
ReadableProgress() -> coverage and change token
WaitForChange(token)
```

The reader merges retained durable chunks, sealed records awaiting publication,
and the pending tail into one ordered VChannel view. Memory-backed records are
already backed by WAL; reading them does not authorize WAL truncation or require
waiting for Summary uploads. `LastAcked` retains its separate durability meaning.

The contract is:

1. Return Delete entries strictly in `(max(after, FastForwardTimeTick), CoveredThrough]`, ordered by
   source WAL TimeTick, with `CoveredThrough <= through`.
2. CoveredThrough proves every Delete in that interval has been included.
   Page limits stop at a complete Entry boundary; a Txn uses its outer TimeTick
   and all its Delete children. One oversized Entry may exceed a soft limit.
3. A proven empty interval may advance CoveredThrough. An empty result without
   coverage progress does not prove catch-up or completion of the requested
   range. Never infer coverage from the last payload or the requested end.
4. Capture disk indexes and in-memory records consistently with readable
   progress. A concurrent pending/sealed/durable transition cannot leave a
   record in neither half or return it twice.
5. A cursor before retained history is explicitly fast-forwarded. Return
   `FastForwardTimeTick` with the last retired Delete boundary, and read only
   after that boundary. `CoveredThrough` remains capped by the requested and
   readable ends; it describes coverage after accounting for this explicit
   skip, not proof that retired history was empty. Persist the per-VChannel
   `transform_fast_forward_time_tick` with reference removal, even when the
   last chunk is removed. L0 rejects any fast-forward beyond its materialized
   cursor. The TransformLog adaptor accepts the lower bound and delivers the
   retained suffix. This does not prove the skipped history was empty; reliable
   query retention remains a TODO in §9.
6. Missing or corrupt referenced objects fail the read; an absent VChannel
   section means an empty interval only within known complete retained coverage.
7. Pin a read's required objects against local deletion. Pins have bounded read
   lifetimes, not the lifetime of an external stream. Cross-owner GC still
   requires the protocol in §9.

Readable coverage advances only after the ordered input prefix has been fully
accounted for in Summary. This includes applicable payload-free PChannel
messages such as RecoveryBarrier: skipping record creation must not skip their
coverage effect. Non-persisted heartbeats do not establish new coverage.
Recovered coverage comes from validated continuous stored coverage plus ordered
WAL replay; client cursors and requested endpoints never create coverage.

A change token is captured consistently with progress. Notifications wake
consumers to recheck state, avoiding a missed update between reading and waiting;
they do not carry record ownership or subscription delivery guarantees. The
revised materializer re-evaluates admission after observation, L1 completion,
Summary backlog requests and periodic policy checks. Notifications alone do not force L0 output.
Local bounded subscriptions use progress notifications to await coverage.
Remote continuous subscriptions replay a captured prefix, then receive the live
suffix directly from this same ordered PChannel observation; they introduce no
additional WAL scanner.

For unbounded TransformLog subscriptions, distinguish **readable coverage** from
**notification scope**. `ReadableThrough` remains the complete PChannel prefix;
`Changed` still notifies ordinary readers and bounded replays of every coverage
advance. An active `WatchTransform(vchannel)` additionally makes each read return
`TransformChanged`, captured under the same lock as that read's coverage and
retention floor. The unbounded adaptor waits on this scoped token. Other
VChannels' ordinary messages can extend readable coverage without waking it.

Scoped notifications follow query Transform MVCC semantics, using the shared
message classification in `messageutil` rather than the presence of a stored
Delete payload. Delete, CreateCollection, commits containing non-Insert bodies,
CommitImport, Flush/ManualFlush, relevant DDL and schema changes notify their
VChannel. Plain Inserts, pure Insert and empty transactions, property-only
AlterCollection and ordinary TimeTick confirmations do not. PChannel-wide
FlushAll/AlterWAL and RecoveryBarrier notify every active scope. GC wakes scopes
whose history is retired; a terminal failure wakes every scope. Cluster broadcast
copies are recognized by `IsPChannelLevel()` even when their VChannel property
contains the physical/control channel name; empty-VChannel barriers remain
supported. This scope test agrees with QueryMVCC and VChannel dispatch.
These signals do not implement the deferred DDL visibility effects.

Each active VChannel owns one reference-counted notifier shared by subscriptions.
The last subscription release removes it. Tokens are allocated only on reads and
cleared on notification, coalescing messages until a reader captures another
token. This adds O(active VChannels) notification metadata and no worker
goroutines. Ordinary scoped notification is an O(1) lookup rather than a scan of
all subscriptions; global barriers retain their necessary fan-out.
The reader-only adaptor retains its subscription goroutines. Production remote
continuous subscriptions instead use DispatchStream: snapshot capture and live
observer registration share this observation lock, and subsequent PChannel
observations forward immutable entries/progress without a waiting goroutine per
subscription. See [TransformLog delivery](transform_log.md#4-catch-up-and-live-delivery).
Consumers without the optional watch capability retain global notifications.

Scope registration precedes the first read. Subsequent reads capture both state
and the replacement token atomically, so a change during I/O or before waiting
cannot be lost. Watchers do not pin objects or acknowledge GC; the existing
QueryView retention contract still protects future reads.

Summary owns the complete resident chunk index and shared object cache described
below. Section indexes do not imply section-only I/O: a cold read still downloads
the whole chunk (§2.5).

### 5.4.1 Resident Index And Chunk Cache

The runtime index mirrors the retained chunks of the in-memory manifest in
generation/TimeTick order. Each leaf contains the immutable chunk metadata,
including VChannel section indexes, and an optional cached object buffer.
Restore creates all index leaves without loading retained payloads. Reads use
binary search to capture only intersecting leaves under the Manager lock.
The manifest remains the persistence representation; cache residency, LRU order
and in-flight loads are never serialized. The on-storage manifest may lag the
in-memory index until the existing publisher completes.

All VChannels, subscriptions and idempotency reads share a leaf's encoded object
buffer. Section decoding produces caller-owned records. Keeping encoded bytes
avoids another permanent decoded representation and provides an explicit buffer
budget; it does not eliminate per-page section decoding.

Decoded transform sections are sorted in their private slice and their selected
records are transferred directly to the delivery batch. Pending/sealed records
are shared with the writer and are cloned only when selected for delivery.
Encoding immutable sealed insert/idempotency records borrows their fields for
synchronous marshaling; it does not create another decoded copy first.
Sections and the footer are encoded into the chunk buffer's available capacity
with `MarshalAppend`, without a separate encoded section buffer. Size is computed
immediately before encoding and reused only while the message remains immutable.
Buffer length is committed only after successful encoding. Growth may still move
the chunk buffer; section offsets, lengths and the checksum over the actual footer
bytes retain the same storage format.

There are two cache admission paths:

- **Read:** a cache miss loads and validates the object against the captured
  manifest index, then admits its bytes. Concurrent readers of the same leaf
  share the load and its result, including when the object is too large to retain.
- **Write:** a successful upload admits the actual stored bytes, including the
  pre-existing encoding accepted by an equivalent-content retry. Out-of-order
  upload completions have cache leaves owned by their pending chunks; only the
  continuous completed prefix joins the readable durable index. These buffers
  already participate in the same cache budget, so blocked publication does not
  accumulate an additional unbounded encoded backlog.

`streaming.summary.cacheBytesPerPChannel` (version 3.1.0, default 64 MiB, applied
when a WAL opens) limits resident encoded-buffer capacity per PChannel. Zero
disables residency. LRU access ordering is shared by read and write admissions;
eviction drops only the payload, retaining the complete index for future loads.
An object larger than the budget bypasses residency without evicting the whole
working set. No subscriber cursor pins cache residency. Each cold chunk load
owns a temporary goroutine, shared by all its waiters; there is no persistent
cache worker or per-VChannel cache goroutine. Slow consumers fall back to object
reads.

This is a cache-buffer budget, not a total-process memory limit. Metadata,
pending/sealed source records, delivery batches, section decoding and buffers
still referenced by active reads require additional memory. Cold downloads are
limited to four concurrent loads per PChannel; waiting callers can cancel.
An evicted buffer stays valid for readers that already acquired it. Total node
residency scales with its number of PChannels; node-wide budgeting and scan-
resistant admission remain future tuning work.

Each cold load owns a context independent of every caller's cancellation and
deadline. The first caller and subsequent callers are equal waiters on its
result. Canceling a waiter removes only that reference; only the final waiter
cancels the underlying load. The final waiter joins storage cleanup before
returning, preserving its snapshot's local GC pin until object I/O has stopped.
A new caller arriving during abandoned-load cleanup waits for that cleanup before
starting a replacement. The old task cannot overwrite a new task's result.

Temporary failures retry within that same shared load, retaining one exponential
backoff sequence even when waiters join or cancel. All remaining waiters receive
the same successful payload, including when residency is disabled or the object
is oversized. Known permanent storage failures and malformed objects terminate
the load and return the error to all remaining waiters; errors are not cached.
Generic I/O, unclassified failures and operation-local timeouts retain the
existing retry policy. Download slots are released between attempts during
backoff; the read snapshot remains pinned while the shared load is needed.

I/O and backoff never hold the Manager state mutex or cache mutex. Cache insertion
and membership changes preserve the existing pending/sealed/durable snapshot
boundary.

GC removes the leaf with its manifest reference and discards its resident buffer.
An in-flight old snapshot can finish under the existing read pin, but cannot
reinsert a retired leaf into the cache. Every new read still checks terminal
errors and FastForwardTimeTick; cache contents never resurrect retired history
or participate in LastAcked, checkpoint, or retention authorization.

Before loading a leaf, Transform reads additionally filter its VChannel's actual
Delete interval against `(after,target]`. A section ending at/before the cursor
or starting after the target requires no payload read; complete Summary coverage
still proves empty intervals. Batch limits count Delete primary keys and logical
serialized Entry bytes (currently 4096 keys / 4 MiB in Stream), not object I/O.
Whole Entries/transactions remain indivisible, including a first oversized Entry.
Once a batch has exhausted either budget, do not load another object merely to
discover that its first Entry cannot fit. Multi-page reads reuse resident chunks.

Validation must count actual chunk reads for empty ranges, page boundaries,
same/cross-VChannel sharing and write admission; also cover eviction, disabled
and oversized caches, concurrent cancellation/failure, out-of-order upload,
equivalent write retries, GC during loading and restart without payload preload.

Each retained immutable chunk index also keeps its successful footer-validation
fingerprint independently of resident payload bytes. Eviction or disabled
payload caching preserves that fingerprint; retirement discards both. Every
reload still validates framing and hashes the footer. Only an unchanged digest
and object size can reuse semantic validation against the same manifest index.
Changed footer encodings undergo full decoding and index comparison. In-flight
reads cannot repopulate retired cache state. Canceling one waiter does not
cancel the shared load or discard its validation result while other waiters
remain. A terminal object error is returned to every remaining waiter.

### 5.5 TransformLog Adaptor

[TransformLog](transform_log.md) wraps §5.4 without ObserveMessage, independent
storage, or L0 execution. The local `walsummary.Stream` is wired into SN growing
resource preparation. It reads bounded batches, waits for coverage through the
captured end TimeTick after clamping an older start to Summary's lower bound.
It reports SyncUp after delivering the retained interval; an interval wholly
before that bound completes without entries and without exceeding its requested
end. GrowingRuntime applies the returned Delete entries before readiness. Later events use the VChannel
live event path.

SyncUp has two consumer-facing roles: extending Transform MVCC through intervals
without Delete payloads, and supplying catch-up evidence for view preparation.
For unbounded subscriptions it is emitted after delivering through the current
read's sampled ReadableThrough, not an arbitrary frozen target from an earlier
page. Ordered Delete application can continue advancing MVCC while a subscriber
is still catching up. Consumers must finish applying the delivered prefix before
using SyncUp for MVCC or readiness, and compare against their required boundary
if the write-side MVCC is ahead of Summary. See
[SyncUp semantics](transform_log.md#3-entry-and-syncup-semantics) for the full
contract and [delivery conditions](transform_log.md#4-catch-up-and-live-delivery).

The qv branch wires remote transport and QN continuous subscriptions through
independently owned Summary streams. The advancing view retention frontier
remains deferred; see [Transform subscriptions](../qviews/pure_transform_subscription.md).
The L0 materializer remains independent of all TransformLog subscriptions. See the [WAL-view handoff](streamingnode_vchannel_wal_view.md)
for local snapshot, live-event and retention ownership.

## 6. Recovery And Term Takeover

`Restore` reconstructs state through reads, without inline manifest PUTs, object
deletions or catalog writes. After installing that state it submits a dirty
manifest to NodeScheduler, without waiting for publication. The caller
establishes assignment ownership and checkpoint fencing beforehand.

1. **Discover the manifest.** Scan the manifest namespace and choose the largest
   term. Read and validate that complete manifest. An existing empty manifest
   is a valid result; a corrupt newest manifest is an error, not permission to
   fall back to an older index.
2. **Discover its unpublished tail.** Starting at the generation after the
   manifest's published coverage boundary, list successive numeric generation
   prefixes as specified in §8. Filter objects to the selected manifest's term
   and generations beyond that boundary. Validate the candidate chunk indexes and
   incorporate only the continuous prefix extending that boundary. Encountering
   a higher-sequence object does not prove its predecessors exist. An absent
   predecessor stops adoption; corrupt chunk data fails recovery.
   Neither allows adopting later objects, and transient I/O errors must not be
   treated as proof of absence.
3. **Build runtime state.** Combine the manifest and recoverable tail into an
   in-memory manifest. Record the continuous summary coverage and per-vchannel
   frontiers. Mark the manifest dirty when adoption changes its content or the
   current writer term needs its first publication; submit the publication task
   directly to NodeScheduler (§3.3). The greatest discovered TimeTick beyond a
   gap is not a safe continuation position.
4. **Resume observation.** Feed WAL messages logically after the reconstructed
   summary TimeTick through `ObserveForRecovery`. The caller must start the physical
   WAL read at a safe MessageID/LastConfirmedMessageID, preserve transaction
   assembly, and filter by TimeTick. Other recovery modules may require earlier
   replay; the summary frontier does not replace their replay positions.

When bootstrapping without manifest coverage, InitLastAcked also seeds the
record-deduplication floor from the published global checkpoint. Physical replay
may start earlier at LastConfirmedMessageID; records at or below this floor
must not enter a chunk whose coverage starts after it. This floor never creates
stored history or a manifest coverage range. Transform reads expose this initial
boundary via FastForwardTimeTick; after publication the coverage start preserves
it across restarts.

If no manifest exists, there is no manifest-based recovery root. Chunks under
unpublished terms do not independently authorize checkpoint advancement; rebuild
from the safe WAL recovery position. If that WAL is unavailable, fail recovery
rather than treating the state as a successfully recovered empty history.

The source manifest's term and the current writer term can differ. Merely
restoring under a newer assignment does not synchronously create a new manifest
object. The first scheduled publication establishes that term's complete index,
as in §3.2.

### 6.1 Crash And Failure Cases

| Failure or interruption | Required behavior |
| --- | --- |
| Chunk uploaded before the term has a manifest | Do not advance confirmation based on it; recover from WAL if the term never becomes discoverable. |
| Chunk uploaded beyond the published boundary | Adopt only the selected term's continuous tail, then schedule the amended manifest. |
| Gap before a later completed upload | Stop at the gap; later generations do not advance the recovered position. |
| Manifest PUT interrupted | Readers must see a complete old or new object; retry dirty publication, never a partial index. |
| Manifest ahead of the external checkpoint | Replay may overlap; restored coverage suppresses staging already summarized records. |
| Transient LIST, GET or PUT failure | Return or retry the error; do not infer absent data or permit checkpoint advancement past undurable records. TransformLog's adaptor retries GET failures outside the single-read snapshot/GC pin, without advancing delivery or SyncUp; see [local read recovery](transform_log.md#local-read-recovery). |
| Corrupt newest manifest or corrupt tail candidate | Fail recovery; do not fall back to an older manifest or silently skip corrupt data. |
| Missing/corrupt retained chunk during consumer loading | Fail the read and consumer recovery; never fabricate an empty history. Restore validates the index without eagerly reading every retained chunk. |
| Reference removal published before physical deletion | Garbage may remain; a later background sweep rediscovers it. |
| GC interrupted after some deletes | Retry with the authoritative index; absent objects need no further work. |
| Manifest from a newer assignment | Reject the stale writer. |

A same-term reopen may read recovered data but cannot seal new chunks (§2.3).
Neither corruption nor missing WAL is repaired by silently discarding summary
history. Operational repair must account for every consumer, not just turn off
idempotency and remove the shared prefix.

### 6.2 Checkpoint Ownership And Truncation

RecoveryStorage claims the PChannel catalog writer term before reading the
published checkpoint and probing summary storage. Each physical catalog write
compares that term in the same transaction. A successor can restore Summary
without its predecessor advancing the checkpoint past the adopted manifest.

Checkpoint publication satisfies the Summary confirmation bound in §3.4. Summary storage
stalls can therefore pin WAL truncation even while the append side still makes
progress. Backend retention behavior and WAL backpressure remain outside
WALSummary; the replay interval must remain available until safely summarized.

### 6.3 Storage Lifetime And Failure Boundaries

- Object identity is scoped by pchannel and assignment term, without a separate
  cluster-incarnation identifier. Resetting etcd while retaining the bucket is
  not a supported reset procedure. A higher-term manifest causes rejection,
  rather than being adopted by a lower-term writer; that check alone cannot
  distinguish every reuse of a previous incarnation's names and terms.
- Component-only batches compare the writer term and leave the checkpoint in
  place. RecoveryStorage publishes changes to the position or embedded control
  after all component writes. It retries uncertain writes with the same frozen
  snapshot. A term mismatch ends persistence for the old handle.
- Background garbage scans and old-manifest cleanup may lag or fail. Their
  cost is not part of the 100-generation discovery stride, and cross-owner GC
  safety remains unresolved (§9). Elapsed time or retention crossing a term is
  not proof that a previous owner has stopped deleting objects.

## 7. Implementation And Integration Status

WALSummary now implements the standalone workflow described above: independent
concurrent chunk tasks, continuous-prefix confirmation, versioned dirty-manifest
publication on NodeScheduler, and recovery through the newest manifest plus
100-generation prefix scans. Coverage metadata survives retention of an empty
chunk set. Restore performs no inline writes; it enqueues publication when the
recovered state is dirty or the new term needs its first manifest.

Manifest protos contain data indexes and coverage, with no `pending_gc` queue.
Local GC waits for reference-removal publication and active reader snapshots,
then deletes asynchronously and rediscovers failed deletions on retry. Older
manifests are collected by the age-gated orphan sweep after current-term publication. The cross-owner GC
protocol remains TODO in §9; local locking is not distributed exclusion.

RecoveryStorage supplies ordered observation and scheduler lifetime, combines
AckTracker completion with `LastAcked`, and runs Summary backlog checks
independently of Tracker stalls and catalog retries.
At the startup RecoveryBarrier, RecoveryStorage populates
`RecoverySnapshot.SummarySnapshots` from a manifest-planned newest suffix within
the PChannel idempotency TTL and encoded-section budget, including one whole
boundary chunk. Pending, sealed and durable state are captured under the
manager lock, with a local read pin held through all downloads and decoding.
Replay-staged facts participate without waiting for uploads. The read is
independent of the WAL checkpoint and does not enumerate every VChannel.

The chunk list is fixed before object I/O, then read oldest to newest in batches
of at most four parallel cache reads. Every batch joins before the next begins;
on failure its remaining readers are cancelled and joined before releasing the
pin. Ordered cache promotion keeps newer selected chunks resident for subsequent
TransformLog reads even if old downloads finish last. Sections are decoded
without building and sorting a full-chunk candidate list. Repeated keys keep
the newest commit, without extending the selected suffix after deduplication.
The startup snapshot carries ordered chunk/section groups as well as its
compatible VChannel map. The interceptor merges only the current chunk's sorted
sections, using reusable cursors and cached comparison keys, and inserts directly
into the live window. Snapshot construction and ordered window restoration do
not perform full-record sorting; the unordered-map fallback remains available
for other callers. Empty/sparse obsolete sections release their old arrays.
Original commit age is retained; process-local refreshes and per-VChannel soft
counts are not recovered. Required read/decode failures fail WAL open instead
of admitting a partial window. The final live cache applies its record-byte
budget before writes begin; serialized selection is not a hard transfer/RSS cap.

`ReadTransform` captures durable indexes, sealed records, pending records and
readable coverage under the same lock. It returns caller-owned whole entries,
`CoveredThrough`, `ReadableThrough`, and a change channel. Row/byte limits are
soft for one oversized Entry; decoding holds one chunk section at a time.
Local read pins protect the captured objects against physical GC.
`ReadTransformEntries` remains an uncapped convenience wrapper; production L0
consumption uses bounded reads exclusively.

RecoveryStorage observes Summary before VChannel modules. The L0 consumer
rebuilds explicit requests from WAL replay and reads ordinary Deletes from
Summary. Both full and base-only VChannel snapshot commits report their
captured cursor. Manifest fast-forward positions survive retirement of the
last chunk. RecoveryStorage routes Summary backlog requests to the owning
VChannel and uses the configured retention duration for age checks.

`TransformStats(vchannel, after, through)` returns row and byte bounds
without object I/O. Each staged Delete message contributes a TimeTick and
cumulative byte and row counts (24 bytes). Two binary searches give exact
range statistics, including the first and last Delete. Sealing transfers
the prefix slices to the sealed chunk. They leave the pending queue with
the uploaded chunk once the durable prefix advances.

Full durable sections supply totals. Partial sections contribute upper
bounds. When a complete below-target L0 probe finishes, the L0 consumer
caches the exact bytes and rows through its captured boundary and adds
only suffix bounds as `safe` advances, clearing the proof when `M`
advances. The staged prefix slices are not persisted. See [L0 admission](summary_l0_materializer.md#51-reasons-to-materialize).

Remote/QN subscription retention and cross-owner GC fencing remain separate
follow-up work.

## 8. Object Listing And Recovery Cost

### 8.1 Manifest Discovery

List the manifest directory and select the largest term. Prompt cleanup after
successful publication (§4) keeps this directory small in normal operation;
reverse term encoding is unnecessary. Follow listing pagination when needed:
cleanup backlog must not make discovery miss the newest manifest.

### 8.2 Forward Generation-Prefix Discovery

Keep `chunks/<generation>_<term>` unchanged. Divide the generation space into
fixed batches of 100 values by dropping the last two decimal digits from
the zero-padded generation string. With the existing 20-digit encoding, the
LIST prefix is the chunk directory plus the first 18 digits, without an
underscore or term suffix.

The stride of 100 controls the generation range of each prefix scan, not the
number of objects returned per request. It reduces the usual metadata volume
per prefix scan compared with a stride of 1,000. Keep the storage client's LIST
page-size setting unchanged; do not set MaxKeys to 100 for this strategy.
Concurrent writes from different terms can create multiple objects at the same
generation. Follow pagination for the whole prefix and retain only chunks whose
term matches the selected latest manifest's term. A larger term suffix on a
chunk does not change the recovery term selected through manifest discovery.

Let G be the manifest's published generation boundary, retained independently
of the live chunk set. Start with the batch containing G + 1, or generation 0
if no generation has been covered yet. For each batch:

1. List that prefix, following all pages needed to establish its candidate set.
2. Parse keys, keep only the selected manifest's term and generations at or
   after the next expected generation, and order them numerically.
3. Read and validate chunks in consecutive generation order. Stop adoption at
   the first missing predecessor and fail on corrupt data; later uploads cannot
   bridge either condition.
   Listing failures are errors, not evidence of a missing generation.
4. Only if the continuous recovered prefix reaches this batch's last generation
   proceed to the next numeric prefix. Seeing the last object alone is
   insufficient when an earlier generation is missing. Stop at the numeric
   type's maximum rather than wrapping around.

For example, with generation 1001 and term 42, the actual encoding is
`%020d_%020d`. All paths below are relative to
`<root>/walsummary/<pchannel>/`:

```text
manifest/00000000000000000042
  published generation: 00000000000000001001
  last covered chunk: chunks/00000000000000001001_00000000000000000042

LIST prefix: chunks/000000000000000010
  generation range: 00000000000000001000 .. 00000000000000001099
  filter term: 00000000000000000042
  first expected chunk: chunks/00000000000000001002_00000000000000000042
  continue only after recovering consecutively through:
    chunks/00000000000000001099_00000000000000000042

next LIST prefix: chunks/000000000000000011
  first expected chunk: chunks/00000000000000001100_00000000000000000042
```

For example, the first prefix may return both
`chunks/00000000000000001002_00000000000000000042` and
`chunks/00000000000000001002_00000000000000000043`. With the selected manifest
at term `00000000000000000042`, only the first object is a recovery candidate.
An object in another term cannot fill a missing generation in the selected term.

If the published generation is already `00000000000000001099`, start directly
at prefix `chunks/000000000000000011`. If generation `00000000000000001003`
is missing in the selected term while `00000000000000001004` and
`00000000000000001099` exist, stop at `00000000000000001002` and rebuild the
rest from the safe WAL replay position. No backward scan or full-history LIST
is needed. The same-term immutable-key rule in §2.3 still applies to later
objects left beyond such a gap.

### 8.3 Cost And Bounds

A prefix spans at most 100 **generation values**, not necessarily 100
objects: the term suffix allows multiple objects at a generation after
interrupted handoffs. Filtering by the selected term is mandatory, and the
listing must support multiple pages. S3's per-request key limit is separate
from this numeric batch size; see the
[S3 ListObjectsV2 API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html).

Normally there are few manifests and a short unpublished tail, so recovery
needs only a small number of prefix scans independent of the total historical
chunk count. If the continuous tail contains U generations, it touches at most
`ceil(U / 100) + 1` batches, including the batch where it stops. Prefix scans
return object metadata; chunk content reads are needed only for tail candidates,
not for already covered generations in the first batch.

WAL owns backpressure, including limiting accumulation when uploads or manifest
publication stall. WALSummary does not introduce a separate backpressure policy
or admission-control interface. Its confirmation frontier constrains checkpoint
publication, and its independent backlog worker observes WAL tail pressure.
Staged records participate even when there are no active uploads or Tracker
entries. Tail accounting currently uses observed logical bytes; it does not
include unobserved scanner lag or directly bound the retained transform window.

Discovery cost still depends on manifest cleanup backlog, old-term objects
sharing a batch, unpublished tail length and loaded index size. Normal
publication, background cleanup and WAL-level backpressure determine those
bounds. The numeric prefix stride alone is not a fixed bound on recovery work.

Chunk footer range reads may reduce tail transfer cost without changing key
encoding. Full manifest loading, consumer-window loading and WAL catch-up still
depend on their data sizes; the prefix discovery strategy alone does not make
all of those operations constant-time.

## 9. GC Design: Cross-Owner Coordination (TODO)

### TODO: Reliable Retention For Query Recovery

The current GC rules protect replay from a retained DataView's start when
that history was available to begin with and discovery can still observe
the continuous chunk tail. TransformLog accepts Summary's lower bound
(§5.4); a successful subscription cannot distinguish an empty initial
interval from skipped Deletes or reconstruct earlier missing history.

The follow-up must preserve coverage evidence across restart, restore
replay requirements before GC starts, and close remote/RO WAL replica
discovery and cross-owner deletion gaps described below. Validate
empty-history restart, upgrades from a version without Summary, old views,
future loads, slow or disconnected subscribers, RO WAL replica capture,
local recovery and crashes or term handoff during GC. Neither delivery
progress nor L0 materialization alone releases a view's history, and
recording all committed Inserts cannot restore earlier gaps.

### Cross-Owner Coordination

**TODO:** A strict distributed cross-owner GC exclusion protocol is not yet
implemented. Under the current architecture, however, strict cross-term
physical deletion fencing can be relaxed for caught-up online QueryViews
and L0 materialization **subject to the retention-margin and reader
preconditions below**, because every chunk eligible for Regular GC is
already constrained by monotonic retention floors and self-healing cleanup:

1. **QueryView lifetime is bounded by `DataViewRef` (`lifetime(QueryView) < lifetime(DataView)`).**
   In the integrated Coord path, `ShardViewManager`
   (`internal/views/coord/coordview/shard_view_manager.go`) acquires the
   exact `DataViewRef` when creating or recovering a
   `CoordQueryViewStateMachine` (`state_machine.go`), and `finalizeRemoval`
   releases that reference only after durable `Dropped` persistence.
   `dataViewManager.GarbageCollect` (`internal/dataview/manager.go`) never
   collects a version while `entry.refs.count > 0`, nor `state.latest` or
   the newest `retainLatest` versions. As long as a QueryView remains alive
   on Coord, its backing DataView cannot be GC'd.
2. **Monotonic `F = min(W, A)` and layered Regular GC protection.**
   Each DataView shard's shared replay start is `F = min(W, A)`, where `W`
   is the WAL Flush certificate and `A` is the minimum segment cursor `C_i`
   across selected bases (`W` for an empty shard). Both
   `advanceTransformFrontiers` and `restoreTransformFrontiers`
   (`internal/dataview/transform_frontier.go`) enforce that `F` never
   regresses across `DataVersion`s. Until L0 compaction or segment push
   publishes coverage for a base, its cursor `C_i` does not advance, which
   bounds `A`, `F`, and `DataViewRetention` (`internal/dataview/retention.go`,
   reading `state.oldest.transformStarts` per VChannel so every retained
   version—including QueryView-pinned versions—is covered). In WALSummary
   Regular GC (`internal/streamingnode/server/wal/walsummary/gc.go`),
   `chunkReleasedLocked` requires a nonzero floor and
   `end <= min(dataViewRetention[vc], gcFrontiers[vc])` for every Transform
   section (where `gcFrontiers` tracks the catalog-confirmed L0 cursor `M`),
   in addition to `SummaryMaxRetentionDuration` (`streaming.summary.maxRetentionDuration`,
   default 24h), `SummaryMaxRetentionBytes` (`streaming.summary.maxRetentionBytes`,
   default 4 GiB), and the durable idempotency recovery suffix
   (`planDurableIdempotencyRecoveryLocked`, §5.1). Under normal defaults
   (24h / 4 GiB), every chunk still needed by caught-up online QueryViews,
   unfinished L0 materialization, or idempotency recovery is protected.

### Race To Resolve

1. During an ungraceful handoff, the successor reads manifest T, which still
   references chunk C at the head of its retained prefix.
2. The old owner publishes its own retention update retiring C, drains its
   local readers, and deletes C.
3. The successor publishes manifest T+1 from its earlier snapshot, retaining
   the reference to C. Its manifest now carries a dangling head reference
   to a missing object.

Concurrent deletion can also race discovery and recovery before the
successor publishes a manifest, or race an RO WAL replica's snapshot reads
against the active same-term writer. Catalog term fencing prevents stale
checkpoint advancement, but does not fence object-store DELETEs or extend a
process-local `pinRead` across nodes.

### Existing Mechanisms And Their Limits

When `SummaryMaxRetentionDuration` and `SummaryMaxRetentionBytes` provide a
sufficient retention margin (such as the default 24h / 4 GiB, well above
handoff, discovery, and the 1h idempotency TTL), a dangling head reference
is tolerated and self-healing for caught-up readers, **with the explicit
limits noted below**:

- **Stale floors only lag behind durable progress (for caught-up cursors).**
  Within a VChannel lifetime, both `DataViewRetention` (oldest retained `F`)
  and durable L0 `gcFrontiers` (`M`) are monotonically nondecreasing. A
  superseded term holding a stale floor can only compute a release boundary
  less than or equal to the true current floor. Any chunk C retired by the
  old owner's Regular GC therefore ends at or before every live QueryView's
  `F` and every unfinished L0's `M`; `ReadTransform` (`reader.go`) skips
  Transform sections whose `EndTimeTick <= after` before fetching payloads.
  - **Open limit — lagging QN catchup cursors (reachable even at 24h / 4 GiB):**
    A QN `resumableSubscription` (`internal/distributed/streaming/internal/transformlog/subscription.go`)
    only advances `nextStartAfter` when an `Entry` or `SyncUp` is delivered.
    If a buffer is still paging initial catchup from an older `F1` while
    cluster retention advances to `F2`, and an ungraceful handoff leaves a
    dangling chunk C in `(cursor, F2]` without raising
    `TransformFastForwardTimeTick` in the successor's manifest, `ReadTransform`
    fetches C, hits non-retryable `ErrIoKeyNotFound`, and `catchupLoop`
    cancels the entire `DispatchStream` (`dispatch_stream.go`). The client
    resubscribes from the same cursor in a retry loop, stalling every VChannel
    on that QN/PChannel stream until the successor's next eligible Regular GC
    retires C.
- **Restore and RO WAL replica tail discovery depend on a retention margin.**
  During `Restore`, `ReadSnapshot` calls `validateManifest` (`recover.go`)
  on manifest metadata alone and only reads unpublished tail chunks beyond
  `Coverage.Generation` via `ProbeChunkForwardOfTerm` (`store.go`).
  - **Open limit — tail-probe truncation across term change:** Because
    `writeChunk` (`manager.go`) advances `lastAcked` before the async
    manifest PUT (`async.go`), `ConsumeCheckpoint` (`recovery_storage_impl.go`)
    can advance past the published manifest's `Coverage.Generation` (e.g., to
    `G+2.End` while `manifest/T` still shows `G`). During replica promotion
    (`recovery_persisted.go`) or ungraceful handoff, if the old owner
    publishes and GCs through `G+1` between the successor's `manifest/T` GET
    and `ProbeChunkForwardOfTerm`, the probe stops at the missing `G+1` with
    no error (`store.go`). WAL replay skips messages `<= checkpoint`
    (`recovery_stream.go`), and the successor's next sealed chunk starts at
    `G.End + 1` (`manager.go`), silently marking `(G.End, G+2.End]` covered
    and permanently losing `G+2`'s Deletes.
  - **Open limit — steady-state RO WAL replica capture (no handoff):** An RO
    WAL replica truncates its buffer to `ConsumeCheckpoint`
    (`ro_wal_adaptor.go`), calls `ReadSnapshot` without a writer-side
    `pinRead` (`replica_capture.go`), and starts `readCaptureTail` Delete
    windows at `>= floor` (`replica_queries.go`) without verifying
    `CoverageEndTimeTick >= floor`. Under small/zero retention, same-term
    writer GC between manifest GET and forward probe triggers the same
    silent Delete loss.
  - Both tail-probe races are unreachable under default 24h / 4 GiB because
    freshly uploaded tail chunks cannot satisfy the age/byte cutoffs during
    discovery, but remain open under small or zero retention settings until
    discovery re-validates the source manifest, enforces recovered coverage
    `>= checkpoint`/`floor`, or isolates physical deletion during discovery.
- **Idempotency recovery requires `maxRetentionDuration >= ttlPerPChannel` plus margin.**
  `ReadIdempotencyRecovery` (`idempotency_recovery.go`) shares
  `planDurableIdempotencyRecoveryLocked` with Regular GC (without crediting
  pending/sealed records), and the default 24h Summary retention far exceeds
  the default 1h idempotency TTL.
  - **Open limit — `maxRetentionDuration < ttlPerPChannel`:** Config
    validation does not enforce `maxRetentionDuration >= ttlPerPChannel`.
    When `maxRetentionDuration < ttlPerPChannel`, node-local `time.Now()`
    skew, process-local `pinRead`, and pending-vs-durable budget differences
    (pending skips keyless inserts whereas durable mixed sections charge them
    in full) can let the successor's recovery plan select a chunk C that the
    old owner already deleted. Because `RestoreSnapshot` queues
    `manifest/(T+1)` before bounded recovery runs (`recover.go`,
    `recovery_persisted.go`), `manifest/(T+1)` can publish with the dangling
    reference to C, causing repeated WAL-open failures (`ErrIoKeyNotFound`)
    until C ages past `ttlPerPChannel`.
- **Orphan GC isolates higher-term writes, not overlapping lower-term adoption.**
  `sweepGarbage` (`store.go`) requires a known object `ModifyTime` older than
  `MaxRetentionDuration` and skips referenced chunks, higher terms
  (`keyTerm > term`), and the current term's unpublished tail
  (`keyTerm == term && (coverage == nil || generation > coverage.Generation)`).
  `DeleteManifestsBelowTerm` (`store.go`) similarly skips `term >= belowTerm`.
  A superseded owner therefore never deletes chunks *written* by a higher
  term or manifests at or above its own term.
  - **Open limit — overlapping multi-term handoffs:** `sweepGarbage` still
    evaluates `keyTerm < term` against only its own manifest, without
    checking `DataViewRetention`, `gcFrontiers`, or idempotency retention.
    Under small/zero `MaxRetentionDuration` and overlapping ungraceful
    handoffs (e.g., terms `7 -> 8 -> 9`), zombie term 8 can delete a term-7
    tail chunk `(G+1, 7)` that term 9 already adopted into `manifest/9`,
    leaving term 9 with a permanent `ErrIoKeyNotFound`. Current safety
    therefore relies on `MaxRetentionDuration` (default 24h) covering
    overlapping handoffs.
- **Self-healing on the successor's next eligible Regular GC.** Once the
  successor's Regular GC next retires the prefix containing a dangling C, it
  publishes the updated manifest and calls `DeleteChunk` (`store.go`), which
  treats `fs.ErrNotExist` and `merr.ErrIoKeyNotFound` as success, cleaning up
  the dangling reference automatically. (The reference persists until prefix
  retention thresholds are next met.)

### Applicability Boundary And Design Work Remaining

The relaxed cross-term assumption above holds **only** when:
1. `SummaryMaxRetentionDuration` and `SummaryMaxRetentionBytes` retain a
   sufficient margin over handoff, discovery, overlapping-term sweeps, and
   `streaming.idempotency.ttlPerPChannel` (satisfied by the default
   24h / 4 GiB vs 1h TTL, not by arbitrary zero/small settings); and
2. Every reader of historical Summary chunks is caught up to or protected by
   `DataViewRef` / `DataViewRetention`, durable L0 `gcFrontiers`, or the
   protected idempotency suffix.

The assumption breaks immediately if:
- Any of the open limits above is hit (small/zero retention during
  `ReadSnapshot` or RO WAL replica tail discovery, overlapping multi-term
  Orphan GC, `maxRetentionDuration < ttlPerPChannel`, or a lagging QN
  catchup cursor behind an advancing `DataViewRetention`); or
- An independent background consumer reads historical WALSummary chunks
  without `DataViewRef` / `DataViewRetention` protection—for example, if a
  future Global Delta design stops L0 writes and has Compaction or Snapshot
  jobs read historical Summary directly, or if any slow reader bypasses
  `DataViewRetention` and attempts to fetch a dangling head chunk C.

Before enabling such readers or relaxing retention margins, close the
remaining gaps:

- **Unify background readers into `DataViewRetention`.** Protect every
  historical consumer before retiring chunks—for example, a future NEC
  frontier `F = min(W, A, R)` where `R` bounds background replay, combined
  with Snapshot holding a `DataViewRef` for the lifetime of the job.
- **Close discovery, catchup, and config-margin gaps.** Require recovered
  coverage `>= checkpoint`/`floor` (or re-validate the source manifest)
  after `ProbeChunkForwardOfTerm` for both `Restore` and RO WAL replicas;
  handle lagging QN catchup cursors hitting missing bodies below current
  retention/fast-forward without livelocking the whole PChannel stream;
  enforce or document `maxRetentionDuration >= ttlPerPChannel` (or align
  pending/durable budget accounting and defer `manifest/(T+1)` publication
  until bounded recovery succeeds); and prevent stale lower-term orphan
  sweeps during overlapping handoffs.
- **Coordinate physical deletion across owners.** Alternatively, introduce a
  single physical cleaner, a deletion grace period covering all reader
  lifetimes, or cross-owner fencing covering in-flight DELETEs.

If strict cross-owner physical coordination is implemented:

- Define when the old owner must stop GC and how outstanding deletions are
  accounted for during handoff.
- Protect the successor's manifest discovery, consumer reads and inherited
  manifest publication from concurrent deletion.
- Specify crash and retry behavior for that protocol. A term check
  immediately before deletion alone leaves a check/delete race.

Any follow-up must preserve the agreed manifest contract: it describes data
organization and coverage, without a persisted GC work queue. This TODO
does not select a new catalog key, locking mechanism or deletion delay.

## 10. Validation And Source Map

The standalone tests cover chunk/manifest framing and checksums, section
alignment and bounds, immutable retry equivalence, concurrent upload ordering,
coalesced manifest publication and retries, restore without inline writes,
continuous tail probing across numeric-prefix boundaries and mixed terms,
empty-manifest coverage, same-term writer rejection, byte/age retention,
transform GC frontiers, reader pins, failed-deletion rediscovery and retention
across restart. Backlog tests cover source Ack followed by silence,
pressure-triggered sealing, absence of age-triggered sealing, and cancellation.
Recovery tests cover retained
idempotency history before the checkpoint, staged/sealed replay at the barrier,
and WAL-open failure on unreadable selected history. Bounded idempotency tests
also check actual payload-read counts, TTL boundary filtering, skipping all-keyless
objects, encoded-byte planning before deduplication, parallel loads finishing in
reverse order, newest-cache retention and TransformLog reuse, failed-batch
cancellation/join, and concurrent seal/upload snapshots;
interceptor-builder tests verify that recovered keys return the original append
result without another append.
These tests do not establish distributed GC safety.

Key source files, relative to the repository root:

- `internal/streamingnode/server/wal/walsummary/{manager,async}.go`: observation,
  sealing, scheduling, confirmation and consumer reads.
- `internal/streamingnode/server/wal/walsummary/idempotency_recovery.go`:
  PChannel-budgeted startup selection; `idempotency_recovery_test.go` covers the
  read boundary and payload fetch behavior.
- `internal/streamingnode/server/wal/walsummary/{store,recover,gc}.go`: object
  format, manifest discovery, recovery and local garbage collection.
- Tests in that package, especially `store_test.go`, `recover_test.go`,
  `async_test.go`, `workflow_test.go` and `transform_test.go`.
- `pkg/proto/streaming.proto`: authoritative manifest, coverage and section fields.
- `internal/metastore/kv/streamingnode/update.go` and `checkpoint_cas_test.go`:
  catalog writer-term predicates and idempotent retries.
- [Idempotent Write](../20260604-idempotent_write.md#test-coverage): consumer/API
  tests and integration gaps.
