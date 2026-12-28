# QueryNode QueryView Resource Preparation

This document defines QueryNode resource ownership, preparation, readiness and
release. Related contracts are [QueryView lifecycle](../query_view_state_machine.md),
[handler](../query_view_handler.md), [schema handoff](../schema_evolution.md),
[transform frontiers](../transform_start_after_timetick.md), and
[TransformLog delivery](../../wal/transform_log.md).

The former schema handoff field-removal/prevalidation rule is superseded by the View-based
[query execution contract](../query/query_execution.md): retained serving Views
define read-schema validity; MVCC defines data visibility.

## 1. Principles

1. A QueryView declares immutable resource requirements. It does not prescribe
   a sequence of physical loading operations.
2. Resource references bind physical resources to their consumers. Resource
   lifetime covers every referencing View, executing query and unfinished
   operation that can access it.
3. Resource scheduling reconciles actual capabilities with the requirements of
   all live bindings. Preparation continues until those requirements are
   satisfied, withdrawn, or explicitly reported as unsatisfiable.

Each physical resource has one lifecycle owner. Loading, metadata transport,
transform application and native execution remain separate modules, but they
operate on references supplied by that owner. They do not independently decide
when the same physical resource can be destroyed.

## 2. Requirements and identity

[Versioned CollectionLoadInfo](../collection_load_info.md) defines persisted,
ordered loading identities containing partition, field and exact index references.
CreateIndex and DropIndex publish new selection versions. AlterIndex does not
hot-update a loaded collection; parameter history is not stored in LoadInfo.

A View requirement contains:

- CollectionID, VChannel and the complete QueryViewKey;
- exact SchemaVersion and immutable LoadInfoVersion;
- assigned partitions and Segments;
- each Segment's required Manifest/base; its exact replay cursor comes from the
  same fetched SegmentLoadInfo snapshot as the base that will actually be loaded;
- the shard's exclusive TransformLog retention start F.

Schema is resolved through `streaming.WAL().SchemaClient()` using the VChannel
and exact SchemaVersion. `GetQueryViewLoadInfo` resolves the exact retained
LoadInfo identity, including fields, partitions and exact IndexIDs. Physical
preparation filters Segment artifacts to this selection; it does not replace the
binding metadata with current collection indexes. See [load requirements](../collection_load_info.md). A
pending dependency is represented explicitly; preparation never substitutes
latest schema or load configuration for an unavailable required identity.

The requirements are copied or borrowed under an immutable ownership contract
when the View is bound. Later metadata resolution fills dependencies, not a new
logical requirement. Another QueryView carries any changed requirement.

Distinguish these identities:

| Identity | Meaning |
| --- | --- |
| QueryViewKey | The View that owns a binding; includes shard/replica and View version |
| CollectionID / SegmentID | Logical resource lookup key |
| Resource and physical-instance identity | The concrete owner and physical incarnation held by operations and handles |
| SchemaVersion / LoadInfoVersion | Exact query schema and load requirements |
| Manifest/base revision | Required stored data and materialization capability |
| Operation identity | A particular load, reopen, subscription or drain attempt |

A logical key is not an incarnation fence. The parent allocates durable LoadInfoVersion identities; their ordering does not
prove physical compatibility. A larger SchemaVersion alone does
not prove compatibility with another View's field, Function or query semantics.

## 3. Ownership model

```text
QueryView
  -> ViewResources
       -> CollectionRuntime reference
       -> VChannel TransformBuffer range reference
       -> SegmentBinding[]
            -> SegmentResource
                 -> on-demand metadata acquisition and retained snapshot
                 -> physical Segment and load/reopen operations
                 -> prepared ReadStates
                 -> transform registration and application progress
                 -> query and operation references
```

| Component | Responsibility |
| --- | --- |
| QueryView handler/state machine | Receives desired Views, binds/unbinds their resources, aggregates reports and implements View lifecycle |
| ViewResources | Owns one View's immutable requirements, resource references and per-binding readiness results |
| SegmentResource | Sole owner of a Segment's physical preparation and lifetime; reconciles all bindings and owns metadata acquisition, operations and transform registration |
| CollectionRuntime | Reference-counted CollectionID + SchemaVersion + LoadInfoVersion metadata binding with a separate immutable View load scope |
| TransformLogBuffer | Shares VChannel history and transport; applies transforms through instance-bound registrations |
| Metadata provider | Returns complete loading snapshots through GetQueryViewSegmentLoadInfo |
| Physical loader | Executes load/reopen/index/delta work using pinned inputs; returns results to the resource owner |
| NodeScheduler | Executes queued work and delayed retries; resource owners decide what work is necessary |

`ViewResources`, `SegmentBinding` and `SegmentResource` name ownership roles;
internal APIs and file organization follow these boundaries. No generic workflow
engine or additional cross-node protocol is required.

### 3.1 SegmentBinding

A binding combines the View's reference and its Segment requirement in one
record. It exists even while collection metadata or a Segment snapshot is
unavailable. It records resolved dependencies, its prepared ReadState, readiness
and failure result. A requirement cannot disappear merely because no physical
load can be submitted yet.

The resource's binding set is the authority for View ownership and required
capabilities. ViewResources holds the corresponding binding handles; it does
not maintain a second independent Segment lifecycle.

### 3.2 SegmentResource

The resource owns:

- the binding set and currently prepared capabilities;
- accepted metadata and its subscription;
- its physical instance and active operation identities;
- transform registration, replay coverage and live application;
- references held by queries and operations;
- reconciliation scheduling and closure state.

All creation, replacement and destruction of these objects belongs to this
owner. A resource failure is reported through its bindings; another manager does
not reset or destroy a Segment by looking up its ID.

A shared resource may satisfy multiple replicas and multiple View versions on
one node. References protect only compatible capabilities; a shared SegmentID
is not sufficient evidence of reuse.

## 4. Binding a View

The handler processes new Preparing bindings before old teardown in the same
batch. Under its normal lifecycle serialization, resource acquisition:

1. captures the immutable requirements;
2. registers collection, buffer-range and Segment bindings;
3. pins compatible existing resources before returning;
4. marks the affected resources for reconciliation.

This synchronous phase performs only bounded in-memory registration. It does
not wait for RPCs, subscriptions, object storage, native loading, catch-up or
resource destruction. All completion callbacks are asynchronous relative to
Acquire/Release and execute outside shard and resource locks.

Resolving schema/load info and establishing subscriptions are scheduled resource
work. The binding already exists while these dependencies prepare. Their
completion updates dependency state and wakes reconciliation of the same
binding; there is no second resource-acquisition phase.

An empty local Segment assignment still prepares its collection/load scope and
required View-level buffer dependencies before reporting an empty ready set.

## 5. Reconciliation and scheduling

`Reconcile` compares live bindings against resolved dependencies and prepared
capabilities, then selects executable work or publishes completed bindings.
Successful Transform catch-up can also publish an already prepared read under
the resource lock after registering its failure callback. The Ready callback
runs asynchronously.

### 5.1 Inputs and wakeups

Every relevant change updates stored state and marks the resource dirty:

| Change | Required reconsideration |
| --- | --- |
| Bind or unbind | Required capabilities, reuse, remaining work and closure |
| Collection runtime becomes available | Requirements waiting for schema/load metadata |
| Get completes | Initial load, materialization, Manifest and index work for unmet bindings |
| Operation succeeds, fails or is canceled | Actual capability, retries and other executable bindings |
| Transform progress or registration changes | Catch-up completion and valid live attachment |
| Metadata request or dependency fails | Retained work and retry/failure decisions |
| Final query/operation reference releases | Deferred destruction or waiting reconstruction |

Notifications are coalesced wakeups, not the work itself. State and dirty work
remain stored until reconciled. An event arriving during a pass is consumed by that pass or schedules an
immediate successor; completing a pass cannot erase a concurrently published change.
Use local scheduling state independently of metadata acquisition.

A resource may be idle only if all required capabilities are satisfied, or if
its unsatisfied bindings have a registered dependency wakeup or scheduled retry.
Dependency observation and wakeup registration must have no missed-update gap.

The resource's `scheduled` flag covers running or immediately queued work only.
Metadata acquisition and successful preparation immediately recheck local
state. Catch-up waits rely on their registered callbacks; metadata retries use
a resource-owned timer rather than the NodeScheduler's `ErrDelay` backoff. Each pass performs at most one
physical preparation, then yields further work to the queue tail. Failed
bindings retain independent exponential retry state, starting at 200 ms. Each
consecutive failed attempt doubles the base interval, with ±20% jitter and a
hard 5 s limit on the actual delay. A resource-owned timer wakes the earliest
pending retry without preventing other bindings or events from running.
Successful physical preparation or reuse of a ready compatible read clears that
binding's retry state. New bindings start fresh; unrelated wakeups do not bypass
or reset an existing failed binding's delay. Compatible reads are published
before checking retry deadlines, so newly satisfied requirements become Ready
immediately.
Release cancels the timer, and stale callbacks cannot wake a replacement owner.
Neither a metadata notification nor a repeated Coordinator push is required
to discover work already implied by local state.

### 5.2 Work selection

Reconciliation first publishes bindings already satisfied by retained resources,
then chooses work for unresolved bindings. It reuses complete compatible
ReadStates and prepares missing capabilities without invalidating older ones.

A binding waiting for unavailable materialization must not prevent another
compatible, executable binding from progressing. Preserve published-schema
availability and provide fair progress for pending bindings. LoadInfo version ordering cannot establish physical compatibility or justify
starving older retained Views.

Only one physical load/reopen mutation runs on a resource at a time. Metadata
acceptance, demand updates and cancellation remain available while I/O runs.
Transform application uses the native synchronization required to preserve its
ordering across physical updates; column preparation does not restart the
VChannel subscription.

### 5.3 Operation completion

Work executes outside resource locks using immutable snapshots and pinned
collection/native dependencies. Each operation holds its concrete owner and
attempt identity. Completion records the result only in that owner, releases
operation references and wakes reconciliation.

Successful work may be reused by another compatible binding even if the View
that first requested it has left. An obsolete result cannot acknowledge another
requirement or replace another incarnation. Unneeded results release their own
resources and accounting exactly once.

Cancellation is a request, not completion. Tasks canceled before execution and
native operations finishing after cancellation both require final accounting.
No scheduler worker may wait for work whose execution requires that same
exhausted worker pool. Close and external callbacks do not run under resource
or shard locks.

### 5.4 Retry and failure

Locally recoverable I/O, metadata and temporary admission failures retain the
requirements and retry with backoff. Collection/TransformBuffer dependency
preparation uses a separate exponential sequence per View, starting at 100 ms
and sharing the same doubling, jitter and hard 5 s limit. It spans the complete
dependency attempt: a successful collection acquisition followed by a failed
buffer preparation must not reset the delay. A new View starts a new sequence.
Neither general retry path has an elapsed-time cutoff while its requirement is live;
Release and context cancellation interrupt waits promptly. Every retry selects work from current
requirements and accepted metadata; it does not indefinitely execute an
obsolete captured target.

Failures requiring different placement, unavailable required history, or corrupt
required data fail the affected preparation bindings through OnUnrecoverable.
Unrelated successfully prepared resources remain referenced for reuse until
Release. Withdrawal and shutdown cancel their own work without reporting a new
preparation failure for a replacement View.

Segment admission distinguishes outstanding loader reservations from sustained
capacity rejection. The loader captures competing memory/disk reservations from
the same `segmentLoadPacer` admission check on the in-process typed error. Only
reservations in the rejected resource dimension extend the five-second quiet
grace window. Continuous capacity rejection is bounded by a thirty-second
admission window even with competing loads; a rejection observed after either
applicable window fails the affected View through `OnUnrecoverable`. The window
observes the complete preparation attempt, including admission inside physical
loading (`PrepareLoad`/`Admit`/`Execute`) and inner checks such as eager
Bloom-filter memory reservation. Inner checks that do not expose a
competing-reservation snapshot use the bounded thirty-second contention window.
Once admission is reached, successful preparation or an unrelated failure resets
both windows. This does not classify capacity errors as Input errors or impose
a timeout on metadata, I/O, or native loading. Fallback loader admission retains
its existing merr code and carries the specific memory or disk reason as an
in-process typed error.

When sustained capacity rejection fails a View, QN reports every unprepared
binding in that View with an active capacity rejection, including bindings
still within their own retry windows. The single `OnUnrecoverable` callback
carries one `SegmentPerparingFailure` per rejected Segment, ordered by Segment
ID, with its latest rejection reason. `QueryViewOfQueryNode.failed_segments`
excludes siblings that are catching up, already Ready, or never rejected.
Memory, disk and caching-layer reservation rejection have separate reasons.
Actual segment preparation returning `ErrSegcoreUnsupported` reports
`UnsupportedCapability` immediately, without the reservation retry window. It
identifies only the failing segment and retains already prepared siblings. The
existing Unrecoverable transition drives Coord replanning; this report adds no
client-visible error status or persistence contract.
Readiness and failure lists are independent positive facts: a Segment absent
from both may still be loading, catching up after releasing its reservation, or
awaiting its Ready callback. Never infer failure from the Ready-list complement.
Failure facts are captured with the state transition and repeated on reconnect.
Empty lists add no protobuf wire bytes; old reports or unknown reasons do not
provide a capacity failure fact.

Coordinator retains explicitly rejected QN requirements separately from successful
resource facts, keyed by node, partition, segment, manifest, schema and
LoadInfoVersion. Only legacy requirements without a manifest use DataVersion as
a conservative fallback identity. Other shards' flushes cannot invalidate a
versioned segment's rejection. New Up clears the successful node's matching
failures; it does not assert that another node recovered capacity. Replacement
prunes retired identities and evidence older than ten minutes.

QN separately reports its loader admission memory/disk watermarks through the
shared SyncView stream. These include physical usage and committed reservations,
normalized to the applicable loader limit and clamped to [0,100]. They do not
represent the native caching-layer ledger. QueryView itself carries only the
segment failure reason. Watermark updates do not trigger balance. The
[capacity-aware candidate policy](../balancer_scoring.md#52-capacity-failure-feedback)
uses them during existing reconciliation, with hysteresis and bounded probing.
Replacement still acquires resources before old references are released, and
serving Up coverage is retired only after replacement reaches Up.

## 6. Physical preparation and sharing

Each operation consumes a complete immutable SegmentLoadInfo snapshot and the
exact collection runtime. Metadata lookup is outside native load execution.

Physical preparation includes:

1. preparing a private load-info copy with QueryNode-local index parameters;
2. resolving index metadata and reserving execution resources;
3. loading or reopening required fields, indexes and materialized Function data;
4. loading historical deltalogs and required PK/Bloom Filter resources once
   per new physical base;
5. validating required capabilities and publishing a pinned ReadState.

Reservations and temporary resources are released on every outcome. `LoadBase`
owns historical deletes. A new non-L0 base loads them after the sealed data
load. A new L0 base supplies a PK callback to `PrepareReadState` so its private
plan admits and loads both PK and delta resources. Reopening an existing base
shares its PK candidate and delete state. The reopen reserves only the work
required by its native plan and skips historical deltalog loading.

For a new ReadState, the resource skips bases with a recorded catch-up or live
application failure. Sharing requires the same Manifest, or an ordinary sealed
Segment with the same row count. External collections require the same Manifest
even when row counts match. A refreshed milvus-table Manifest gets a new base
that loads its source deletes and prepares real-PK filtering when applicable.

Let `C_base` be the physical base's exclusive replay start and `C_new` the
cursor in the fetched snapshot. A base with `C_base > C_new` is ineligible.
For `F <= C_base <= C_new`, preparation can share the base during catch-up
because the incoming View retains the entire replay suffix after `C_base`.
For `C_base < F`, reuse requires completed catch-up and an active registration
with `AppliedTimeTick() >= F`. This ensures that `(C_base, F]` has already
been applied before the older View drops. The incoming View keeps
`(F, C_new]` available in both the QN buffer and WALSummary.
If F is unspecified (zero), use `C_new` as the conservative threshold.
If no base qualifies, `LoadBase` loads the snapshot at `C_new`.

With `queryNode.segcore.tieredStorage.lazyBloomFilterEnabled` (default
`false`), ordinary sealed segments register a PK candidate during preparation
and try to load its optional Bloom filter stats on the first PK check.
For V3, the candidate keeps the file paths and size from the manifest opened
during preparation. The worker can read the stats after that manifest closes.
A dedicated pool runs up to four loads, with at most one load per candidate and
no queued work. During catch-up and live delivery, Delete passes the original
primary keys and timestamps through until the complete filter is ready.
The Transform watermark still advances only after Delete application succeeds.
After the pool rejects a submission, PK checks skip new submissions for that
candidate until the 100 ms cooldown expires.
With tiered eviction enabled, the worker tries once to reserve loading memory
and charges the completed filter while holding the reservation. A failed load
uses a per-candidate backoff of 1 to 30 seconds.
Release cancels the candidate and prevents late publication. A worker waiting
for a V3 manifest I/O slot exits on cancellation. A native open already in
progress can finish.
The legacy delegator loads sealed stats before admitting a segment, keeping
storage reads outside its delete lock.

Readiness is capability-based: ordinary missing nullable/default columns can
use supported projections; BM25/MinHash outputs require their actual derived
values and required statistics/indexes. A schema number is not proof of either.

### 6.1 Schema, LoadScope and physical ReadState

The shared-layout model separates immutable metadata ownership from physical
resources. It covers QueryNode and SealedSegment; shared native entry points
preserve legacy callers through explicit adapters. SN read bindings share the
same native Schema pool while Growing write resources retain their own lifecycle.

The legacy creation adapter must not infer a QueryView scope from a nonempty
load-field list. Legacy preload choices retain schema-evolution default filling
and lazy-column preparation; only an explicit View selection restricts physical
field descriptions. Both initial loading and Reopen use the target operation's
field metadata while preparing columns and interim indexes. A newly added field
need not exist in the previously published ReadState, which remains unchanged
until preparation succeeds and the new state is published.

CCollection bindings share one immutable native Schema per
`(CollectionID, SchemaVersion)`. Each LoadInfoVersion has independent immutable
index metadata. Published schema content cannot change through another mutable
alias. Equivalent derived caches may be initialized with synchronization.

Schema-dependent Segment operations borrow `const Schema*` from their operation
context. Physical operations such as HasRawData and DropFieldData use the retained
layout. A sealed Segment does not deep-copy the collection Schema. Its layout
owns a reference to the immutable Schema needed for physical preparation/reload;
that Schema is not the authority for a query's logical schema.
A query context binds:

```text
borrowed Schema + immutable LoadScope + pinned physical ReadState + MVCC
```

Boost scoring and Arrow field refill borrow the same pinned ReadState as Search
and Retrieve. They never substitute the physical parent's latest segment. The
operation handle covers synchronous scoring, native asynchronous completion and
result conversion; these adapters introduce no separate resource owner. Boost
constructs its native query context with the plan's borrowed Schema and a captured
physical read snapshot, just like Search and Retrieve.

The plan and View must agree on the logical schema. Queries never fall back to a
Segment's latest schema or invoke LazyCheckSchema to mutate shared resources.
Preparation establishes the required capabilities before Ready; execution can
use supported default/NULL projections but cannot replace missing Function
materialization with such projections.

LoadScope is independent of Schema. It distinguishes the logical field set a View
may access, supporting physical dependencies, and eager/lazy loading policy.
Having a cached physical column does not authorize a View to access it. The
internal `required_fields` list is explicit; empty means no user fields. QN
preserves the snapshot without deriving a scope from Schema. Snapshot partition
IDs are authoritative, including an empty list; QN does not reconstruct them
from its local View. Coordinator also materializes the `preload_fields` subset;
empty means no user preloads, not the bound Schema's defaults. Required fields
outside preloads remain queryable through prepared on-demand entries. ALTER
preserves surviving fields' preload choices and applies each new field's own
Schema default. PK/TTL dependencies can be eager within the required scope but
cannot expand it. Neither hints nor cached physical resources grant additional
logical access. BM25 output availability does not imply eagerly loading its raw
column.
Partition selection remains at the View/task layer.
Physical RowNum statistics count inserted rows minus Delete and do not interpret
View TTL. Sealed delete application deduplicates fixed row offsets; statistics
use the deletion container's atomic cardinality in O(1), without allocating a
query bitmap. Public `count(*)` uses the query's bound Schema, MVCC and TTL.
The physical segment keeps stable PK/delete-storage metadata and finalized
resource estimates. It does not retain the entire preparing View. The Go View
retains its Collection through all its operations; shared layouts can retain
that versioned metadata beyond the original View's lifetime.

Segment metrics inspect SegmentResourceManager's actual physical bases, not
View requirements or the legacy SegmentManager registry. Sampling increments
the existing resource/base operation references under the manager lock, then
reads physical metadata outside it and releases the references. A closing
resource cannot acquire a new sample; reconciliation cannot retire a sampled
base. No schema reference or additional collection pin is needed. Resources
retained by old Views or queries remain observable until retirement.

A base shared by several Views is sampled once. Distinct physical bases of one
SegmentID are aggregated into one response entry: memory sums the existing
per-base MemSize measurements, rows use the maximum loaded insert count rather
than multiplying logical rows, and indexed fields are merged by field/build ID.
The existing MemSize and index/raw-data measurements remain physical inspection
values, not an atomic snapshot of all concurrent reopen/index operations.

Physical ReadStates retain immutable resource generations: columns, indexes,
readers and row-domain metadata. PublishedSegmentState owns a shared immutable
SealedFieldLayout. The layout owns a shared Schema reference, an IndexMeta
reference, a LoadScope value and derived field/column lookup data; it does not
copy FieldMeta. Collection caches layouts weakly by schema/index identity and
scope selection. SegmentLoadInfo does not own a duplicate layout.

Creation/reopen acquires the target layout before asynchronous execution. A
reopened private generation retains its target layout; failure leaves the old
state intact. Base adoption shares the adopted PublishedState and its layout.
Thus B reusing A's read remains safe after A releases its View and CCollection:
B and the physical state still retain the required metadata. A physical cache
can extend Schema lifetime beyond all Views of that Schema without retaining
those Views or their other Segment/buffer bindings.

Queries and output conversion use their operation's Plan Schema and pinned
ReadState. Arrow types and names also come from that Plan Schema. Native work,
result conversion and cancellation must finish before releasing their handles.
Background decoding resources own their descriptors or metadata references.
Delete owns stable PK identity/type. Final resource destruction releases the
states/layouts; the last shared metadata owner destroys Schema and IndexMeta.
A narrow layout can keep the full shared Schema alive, so memory savings are
not guaranteed for every field-selection pattern.

For A requiring `{x, y}` and B requiring `{x, z}`, unchanged x can be shared,
A retains y, and B prepares z. B becoming Ready does not wait for y to be removed.
A later or earlier SchemaVersion is not itself evidence of physical compatibility.
Reuse checks content/base revision, field encoding, row domain and projection
semantics. Same SegmentID, equal row count or a greater Manifest number alone
is not a universal compatibility proof. Default projections retain their value
and type semantics; StructArray generation identity must survive name reuse.

ReadState preparation stages missing resources without mutating a published
state. Old queries retain their selected resources while a new View prepares Manifest
or index changes. Only indexes selected by the View may be used; their compatible physical resources
are pinned during execution. Physical mutation remains serialized by the resource owner.
Private column preparation preserves the physical row domain and never resizes
the continuously updated shared delete bitmap.

### 6.2 Borrowing and asynchronous lifetime

CollectionRuntime manages metadata bindings by `(CollectionID, SchemaVersion, LoadInfoVersion)`.
The parsed Schema is shared by `(CollectionID, SchemaVersion)`.
Each View owns a runtime reference; each shared layout owns a reference covering
all its metadata accesses. Merely retaining a Go wrapper or native raw pointer
does not prevent the explicit DeleteCollection call. The implementation must
connect layout ownership to the actual Collection lifetime, rather than invent
per-query manual Pin calls. The native layout owns the Schema and index metadata independently of the CCollection
wrapper. Deleting that wrapper releases its ownership without invalidating live layouts.
Each binding caches layouts weakly, avoiding per-Segment schema copies and ownership cycles.

```text
View -------------------------------> shared layout
ReadState -> native -> PublishedState -> shared layout
base segment -------> PublishedState -> shared layout
                                         -> immutable LoadScope
                                         -> shared immutable Schema + index metadata
```

Arrows denote ownership, not value copies. Native methods may borrow a raw layout
pointer while retaining its exact PublishedState or another layout owner. The
native segment object's survival alone is insufficient: base adopt can replace
its current state. An asynchronous operation using the old layout must retain
the old state/layout until it completes.

Queries and preparation increment the View's active-operation count before
releasing the manager lock. View Release withdraws the binding; it releases the
View's runtime reference only after those operations finish. That does not
destroy a Collection still referenced by another View or retained layout.
CSegment wrappers join their native futures, including actual completion after
cancellation, before dropping operation dependencies and result-conversion refs.

| Scenario | Ownership and release |
| --- | --- |
| Initial load | The preparing operation retains the target layout; success transfers a reference into the published state, failure releases private results after execution ends. |
| B directly reuses A's read | Matching schema/load identity and compatible Manifest allow both bindings to retain the same read/layout. A's release does not revoke B's dependencies. |
| Same Schema, different scope | Distinct layouts/read states share the parsed Schema; neither modifies the shared Schema's load-field selection. |
| New Schema pending after A exits | A retained old read keeps its old layout/Collection alive for fork/reopen; B retains its own target layout/Collection. No old View is required to remain resident. |
| Query outlives View Release | Its handles retain the read and query context through queueing, execution and output conversion. |
| Reopen fails or is canceled | Old state stays published. Old and target metadata stay alive until native work ends; only the failed private generation is discarded. |
| Base adopts another read | Base shares the adopted PublishedState, including layout ownership. Old snapshots remain valid until their own last reference ends. A Go anchor pointer alone is not a lifetime guarantee. |
| Background cache work | It owns descriptors or retains the metadata owner independently of the original View and preparing operation. |
| Final resource release | Stop new work, cancel/drain operations and Transform application, then destroy reads/base and release their states. Layout destruction releases its Schema/index metadata references; the last metadata owner destroys those objects. |

Retaining an old read can extend an old full Schema's lifetime beyond all Views
of that Schema. This is an explicit dependency, not a requirement to retain the
whole old View or its other Segment/buffer bindings. Narrow scopes may retain
more Schema metadata than the previous selected-field copies; memory savings
must not be assumed for every workload. The physical column/index reuse rules
and query Schema semantics are unchanged.

## 7. On-demand loading metadata

StorageV3 uses committed Manifests with published index artifacts. StorageV2
without a Manifest uses the complete binlog/index/delta snapshot returned by
Coordinator. Each zero-Manifest binding obtains fresh metadata before read
reuse; only identical snapshots with compatible schema/load requirements may
reuse a prepared read. Preparation failure invalidates that binding's metadata
check so a retry can discover newly available artifacts. Ready bindings do not
poll. This fallback does not add notifications for physical changes that do not
create a new View. `GetQueryViewSegmentLoadInfo` is a unary batch request for Segment IDs
in one Collection. It returns one result per distinct requested ID, including a
per-Segment status and, on success, the current SegmentLoadInfo. For ordinary
StorageV3 segments, a capable QueryNode can receive summaries
and retained finished tasks and resolve index files from the same manifest it
uses for column groups, deltas and stats. Collection index definitions are
included once for the batch. The response-level status is
reserved for request-wide failures; a missing Segment or an uncertified replay
cursor must not discard successful siblings. An empty ID list succeeds with no
results. It does not promise historical SegmentInfo lookup. Manifest,
resource statistics and the certified Transform replay cursor must describe the
same base; callers cannot combine a Manifest with a separately fetched cursor.

A live SegmentResource shares the accepted snapshot across compatible View
bindings. Even with an unchanged Manifest, a compatible ReadState can be reused
only if its base cursor reaches the incoming View's F or its caught-up
registration has applied transforms through F. For an unmet binding, reconciliation
performs Get outside resource/shard locks if the snapshot is missing, its
Manifest is too old, or its cursor is below F. A response below F triggers
backoff and retry without replacing the shared or binding snapshot. NodeScheduler bounds
concurrent resource tasks, and the RPC has a timeout. The QN metadata adapter
coalesces pending requests for the same Collection for up to 1 ms or 128 callers,
deduplicates Segment IDs, then distributes individual results back to their
resource owners. Different Collections never share a batch. A failed request retries
only while a live unmet requirement needs it. A failed ordinary StorageV3
preparation requires fresh metadata for that binding's retry. A newer committed
revision can retract artifacts referenced by the failed load. Other bindings
can still prepare from compatible accepted metadata. External preparation
retains its exact-revision requirement.

Successful preparation freezes the binding's ReadState. There is no metadata
polling or same-View index-refresh subscription. Manifest publication requests
DataView reconciliation; a new QueryView drives any subsequent resource update.
Old Views and in-flight queries retain their original reads while the new View
prepares. Schema and LoadInfoVersion remain exact; indexes are selected from
compatible available metadata at preparation and are not a new View identity.

Ordinary sealed bases retain their minimum-Manifest rule. External bases require
the exact requested Manifest because their row domain can change. A current
snapshot newer than an unavailable historical external requirement fails that
unprepared binding, rather than substituting the current base or polling forever.
Existing historical reads remain valid. Reconstructing historical external
SegmentInfo is outside this interface's current capability.

Get belongs to the resource owner, not its first View. Releasing one View cannot
cancel another binding's shared acquisition. Final demand removal cancels the
resource waiter; the RPC is canceled when its last waiter leaves (or the node
shuts down). Canceling one resource must not cancel siblings in the same batch.
The closing owner drains its waiter and ignores any late response before a
replacement owner can be installed. One Segment's request failure does not close
a shared transport session or invalidate unrelated ready resources.

Coordinator publication commits catalog and in-memory state before requesting
DataView reconciliation. Removing SegmentMeta Watch must preserve this trigger.
The existing recompute queue is best-effort; queue saturation/recovery behavior
belongs to the DataView producer and is not repaired by periodic QN polling.

## 8. Transform coverage and readiness

### 8.1 Shared range and per-instance application

The View's shard cursor F protects the shared VChannel TransformLog range.
The trim boundary is the minimum retained View F, conservatively extended by
unfinished replay pins. Neither segment catch-up progress nor the set of segments
currently placed on this node authorizes advancing it: future balance reuses this
range. Catch-up completion and registration removal immediately reconsider this
boundary, while preserving all remaining View and replay pins. Trimming clears
removed payload references in the backing-array tail as well as the logical slice.
Each Segment's cursor C belongs to its actual physical base and identifies
its exclusive replay start. It is fetched atomically with Manifest/binlogs in
SegmentLoadInfo, never inferred from DeltaPosition/StartPosition. QueryView does
not duplicate per-Segment cursors. A normal sealed View specifies a minimum
Manifest version; external bases require the exact Manifest. An existing base
keeps its original cursor and transform registration when reused under the
coverage rules in Section 6. The buffer retains history required by live range
references and unfinished replay. Compatible Views reuse one buffer and its
subscription; moving a Segment within that covered range does not create an
independent remote subscription for the Segment.
The buffer owner also owns the shared PChannel stream. Canceling a subscription
attempt, including the last in-flight attempt, does not close that stream:
pending View bindings can still need it. The owner closes the stream after its
last buffer reference is released. A shared subscription attempt belongs to the
buffer references, not to its first caller: canceling one caller ends only that
caller's wait. Final reference release cancels pending subscription work, and any
late successful subscription is closed without affecting a replacement buffer.

QueryView recovery uses TransformLog only, with no L0 loading fallback. Cursor
production and retention obligations follow the
[transform frontier contract](../transform_start_after_timetick.md).

Each registration binds a concrete physical instance. Removing or canceling a
registration affects only that object. Its history and live application form
one ordered stream; the owner keeps the instance alive until application and
cleanup have stopped.

### 8.2 Catch-up completion

Preparation chooses a finite catch-up frontier certified by TransformLog
SyncUp. It applies all required transforms through that frontier and joins the
ordered live stream without a gap. Concurrent arrivals are retained and applied
in order. Progress through empty intervals advances only after preceding
transforms have been applied.

Catch-up success proves both required historical coverage and live attachment
for this physical instance. Cancellation, replacement or absence from a pending
map is not a successful result. Shared transport progress alone cannot certify
a Segment that has not applied its required history.

A registration captures its catch-up frontier once SyncUp is available. Replay
can continue after this finite frontier is completed, using the same ordered
registration until it joins synchronous live application. Each registration
maintains an applied watermark, including certified empty intervals. A terminal
failure remains observable after the catch-up result and invalidates dependent
Views through reconciliation. Apply failure poisons only that concrete physical
registration: it stops applying entries and rejects subsequent query acquisition
at every MVCC, including historical timestamps. Other registrations on the same
VChannel continue applying the shared log. Replay and live application use the
same failure boundary; releasing an instance still drains any in-flight Apply.
A late failure cannot poison a replacement instance with the same SegmentID.
Physical subscription/history failures resume inside the transport, preserving
logical subscriptions and accepted cursors. A terminal logical-stream Done/Error
fails every retained VChannel buffer using that stream, including references
arriving after its termination. Handler events carry only Entry/SyncUp; closing
one subscription does not fail siblings.
This extraction does not preserve historical-query availability on a poisoned
instance or add a Coordinator Poison state or an in-place recovery protocol.

The registration delivers terminal failure through
an owner callback, including failure recorded before installation. The callback
runs outside registration locks and only schedules reconciliation. The temporary
resource catch-up goroutine exits after installing it; no per-Segment failure
waiter remains while the resource serves queries.

Catchup uses bounded pages on a shared worker pool. Its QueryNode-wide worker
count is `max(1, floor(hardware.GetCPUNum() * ratio))`, configured by
`queryNode.queryView.transformLogDrainConcurrencyRatio` (default `0.25`).
Configuration changes resize the existing node-wide pool. Shrinking completes
in-flight pages and preserves queued registrations; growing starts more workers.
Node context cancellation unregisters the watcher and stops the worker pool.
This pool runs Segment catch-up; there is no separate Segment catch-up pool. A registration awaiting
transport coverage parks its state and releases the worker. Arrivals schedule
pending registrations under the same VChannel lock used for the final empty
check and attachment to the live dispatch set. A queued/running bit coalesces
work; parking clears it under that lock so an arrival cannot lose its wakeup.
The live buffer dispatcher applies subsequent entries directly to registered
physical instances. Each registration honors its exclusive cursor in both replay
and live application, including when its base is newer than current coverage.

Ready is a preparation boundary, not a promise of zero lag after future writes.
Queries wait for their own Transform MVCC; that check must prove application
for their selected physical resources, not only remote receipt.

Catch-up applies bounded pages on a shared worker pool, yielding after each
page. A registration awaiting transport coverage parks its state and releases
the worker. Arrivals schedule pending registrations under the same VChannel
lock used for the final empty check and attachment to live dispatch. A
queued/running bit coalesces work; parking clears it under that lock so an
arrival cannot lose its wakeup. Replay and live application both honor the
instance's exclusive cursor, after checking its terminal failure state.

After the finite readiness frontier, the resource installs a terminal-failure
callback and ends its temporary catch-up goroutine. Installation observes an
already recorded failure as well. The callback runs outside the error-state
lock and only schedules reconciliation; it never waits for application or
unregisters the instance inline. Release still joins in-flight application.

### 8.3 View readiness

A SegmentBinding becomes ready only when it owns:

- the exact schema/load runtime;
- a compatible pinned physical ReadState with required fields/indexes/base;
- completed transform coverage and valid live registration for that instance.

Publish this complete binding result before notifying ViewResources. The latter
reports incremental partition-to-Segment readiness and declares the local View
Ready only when every assigned binding and View-level dependency is ready.
An unresolved Segment cannot be omitted from the denominator.

Preparation failures are explicit results. Callbacks carry binding ownership
and cannot mark a removed or replacement binding Ready. Repeated notifications
are idempotent. Prepared resources remain protected until their owning references
are released.

## 9. Queries, release and reconstruction

A query acquires handles from the selected Ready View and waits for the required
transform watermark on those exact registrations before executing. Waiting on
a binding and then looking it up again would permit a concurrent base refresh
to substitute an instance whose application was never checked.

A query acquires handles from the selected Ready View. Each handle owns its
exact CollectionRuntime, ReadState and physical resource instance, together with
any application dependencies still needed by execution. Releasing a handle acts
on those objects; it does not look up the current Segment by ID.

View Release removes that View's bindings and range/runtime references, marks
affected resources dirty, and completes asynchronously. It cannot revoke
another View's ReadState or resources already held by executing queries.
Successful shared resources survive a failed Preparing View until its release,
and survive that release when replacement bindings already protect them.

When the last View binding leaves a resource, the owner immediately enters
Closing under the resource lock. Query handles and metrics sampling are operation
pins, not View ownership: they delay destruction but cannot delay Closing or
permit reuse by a new View. Closing prevents new operations on that physical
incarnation, cancels obsolete preparation, and drains all operations/callbacks
that can access it. Existing queries retain their transform registrations through
MVCC waiting and execution. After those queries finish, it unregisters transform application,
drains metadata acquisition and releases native resources and dependency
pins in an order that preserves every outstanding reference.

Closing is not reversible for that physical incarnation. The registry retains
ownership of the closing resource until its operations and cleanup have finished.
New bindings arriving during closure are recorded for reconciliation after that
closure; destruction and reconstruction for the same logical Segment are
serialized. Detached old work cannot install a metadata snapshot or remove the newly
created instance.

`OnDropped` is invoked exactly once after this View's queries and preparation
operations have finished and its references have been released. For every
SegmentResource owner detached by this release, an unshared or already-closing
owner must finish physical destruction before the callback. Waiting joins that
concrete incarnation, including when a new binding arrived during closure; it
never looks up a replacement by SegmentID. A still-live owner taken over by
another View's binding may remain resident and does not delay this callback.
The final binding establishes Closing under the resource lock before
waiting, so a later binding cannot extend that incarnation's release obligation.

This completion promise is at whole-SegmentResource granularity. It does not
require synchronous pruning of obsolete fields, indexes or cached ReadStates
inside a segment still shared by other Views. Those remain under the existing
reconciliation policy. No native waits or callback waits hold the handler's
shard mutex or occupy a scheduler worker.

QueryNode is stateless. After restart, Coordinator-pushed requirements rebuild
bindings and resources using exact schema/load identities and full metadata
snapshots. No local scheduling flags or revision hashes become durable resource
truth. Existing ViewSync/RPC contracts remain unchanged.

## 10. Correctness and verification

### 10.1 Invariants

1. Every live View requirement has a binding, including unresolved dependencies.
2. Every physical instance has one lifecycle owner and explicit consumer/operation
   references.
3. Every unsatisfied binding has executable work, an effective dependency wakeup,
   a scheduled retry, or an explicit failure result.
4. Demand removal participates in reconciliation just as demand addition does.
5. Work and cleanup affect only their owning resource, registration and attempt.
6. Ready is backed by pinned capabilities and applied transform coverage.
7. Changes arriving during reconciliation remain scheduled afterward.
8. Callbacks, network work and destruction do not block View lifecycle locks.

With stable requirements, eventually available dependencies, sufficient capacity
and fair scheduling, these invariants ensure eventual preparation. Permanent
failures end the affected preparation obligation explicitly; they cannot produce
false Ready or silent indefinite waiting.

### 10.2 Required scenarios

| Scenario | Required assertion |
| --- | --- |
| Metadata precedes runtime resolution, or the reverse | Preparation completes without another metadata update |
| Replacement binds while earlier preparation releases | Compatible resources and complete requirements remain protected |
| Load/reopen completes after cancellation | No replacement state is modified; resources/accounting settle once |
| Subscription installation races closure/reconstruction | Current owner retains a usable metadata source |
| Removing a binding unblocks another requirement | Remaining work is scheduled without another external event |
| Old transform drain exits after a new registration | New registration is unaffected; no false catch-up success |
| Inputs change while a reconcile/task runs | A successor pass uses current requirements and metadata |
| One requirement lacks a Manifest, another is executable | Executable compatible work makes progress |
| Multiple schemas/scopes share a Segment | Correct fields/results per View, shared parsed Schema with versioned index bindings, reuse of unchanged resources |
| Schema owner retires while physical caches remain | Retained layouts own Schema/index metadata; Delete keeps independent PK state |
| Original View exits before preparation completes | Reusable result has no dangling logical-schema borrow |
| Result outlives native execution | Reduce, refill and zero-copy consumption retain all dependencies |
| Same-ID Manifest update | Reopen shares delete state only with compatible cursor coverage. A gap or changed external Manifest requires a fresh base with historical deltas. |
| Query outlives View release and same-ID reconstruction | Its handles retain the exact resources and release their own owner |
| Queued cancellation, running cancellation and shutdown | No leaked operation references or unresolved release completion |
| Empty assignment, partial failure and reconnect | Complete readiness accounting and retained partial success |

Use deterministic interleavings and race tests around ownership and scheduling,
plus integration/E2E tests for returned data, schema isolation and Delete
semantics. Convergence tests stop injecting events once dependencies are available;
they must not rely on node restart or repeated View/metadata delivery. Relevant
acceptance includes non-TEI AlterCollection L0/L1 Python, REST and Go cases.

## 11. Scope and key packages

Runtime reference protection and closure are part of this design. Durable
schema/LoadInfo/Manifest/FileResource history GC remains the unified TODO in
[schema handoff](../schema_evolution.md#82-todo-unified-gc-design-deferred).
No new persistence or distributed GC protocol is introduced here.

The pending [CollectionLoadInfo revision](../collection_load_info.md) now selects
LoadInfo retention and Release cleanup separately from that broader GC TODO.
It does not implement general Schema/Manifest/FileResource GC.

| Package | Responsibility |
| --- | --- |
| `internal/querynodev2/qnview/` | View bindings, Segment resource ownership, reconciliation, query handles and reporting |
| `internal/querynodev2/qvresource/` | Exact collection runtime and physical loader adapters |
| `internal/querynodev2/transformlogbuffer/` | Shared history, registration identity and ordered application |
| `internal/querynodev2/segments/` | Native Segment integration and pinned ReadStates |
| `internal/core/src/segcore/` | Shared column/index resources and staged native publication |
| `internal/distributed/mixcoord/client/` | Versioned collection metadata and unary Segment loading snapshots |
| `pkg/util/nodescheduler/` | Execution and retry scheduling |
| `internal/views/worknode/handler/` | Shared ViewSync transport and state reports |
