# LoadCollection Warmup Hint Design (v8)

- **Scope:** Load admission, one-time prewarm requests, QN segment caches and SN lazy BM25 statistics.
- **Architecture:** Ordinary load is unchanged; ephemeral prewarm uses the Proxy QueryView query route. There is no warmup epoch or View synchronization trigger.

## 1. Contract

`LoadCollection(load_params={"warmup_hint": "true"})` requests one background cache-warming pass on the local cluster. It creates no collection property or persistent policy.

- Proxy performs an ordinary load, then asynchronously submits a separate prewarm request after load admission succeeds. Each shard starts prewarming when its own serving View is Up; it does not wait for whole-collection loading progress. Queries and public loading progress do not wait for prewarming.
- Hinted loads retain ordinary load validation and configuration semantics, including field/index checks. The separate prewarm operation never loads a collection or modifies its load configuration.
- Each explicit hint creates a new request. Existing cache entries or an already materialized BM25 aggregate can make the pass cheap.
- Each request makes one attempt per target on the selected View and node. Another pass requires an explicit hint. QueryNode continues warming borrowed ReadStates across View replacement. StreamingNode cancels a lazy BM25 load when its oracle advances to a newer DataVersion.
- Release, load-config replacement, timeout and Proxy shutdown discard pending work and cancel running requests. A canceled warm must not abort a cache load shared by a live query.

This is best-effort work without a public completion guarantee. SDK load waits, `GetLoadingProgress` and `GetLoadState` describe ordinary loading. Queries may share an in-progress cache read or BM25 materialization and wait for that read; prewarming also consumes CPU, memory and storage bandwidth.

## 2. API and compatibility

The public parameter is `load_params={"warmup_hint": "true"}`; REST uses `warmupHint: true`. Existing proxy validation rejects malformed booleans, refresh combinations and unsupported external collections. `LoadPartitions` is unchanged.

An explicit `warmup_hint=true` requests prewarming directly; no additional configuration switch is required. A worker without `PrewarmOnView` rejects that attempt; there is no compatibility fallback to persisted hints.

Existing collection and field cache warmup settings remain independent. Ordinary loads may perform work required by those settings, but cannot inherit an earlier hint.

## 3. Admission and dispatch

The public hint is consumed by Proxy. Proxy sends the existing `LoadCollectionRequest` without any warmup fields. Its load task retains ordinary validation and dispatch. After success, Proxy asynchronously invokes `queryclient.Prewarm(ctx, client, collectionID, loadVersion)` once; errors are logged and cannot change the successful load result. The version belongs to the original admitted load. QC observes the first successful load-config commit, including an unchanged commit, while that admission owns the collection DDL lock. This capture must happen inside the commit: the broadcast callback releases its lock before `Broadcast` returns, so reading the active config after that return could adopt a later load. An unchanged admission without a broadcast captures the existing version while still holding its entrance lock. QC returns the captured version as internal `load_info_version` success-status metadata; Proxy consumes and removes it before returning the public result. Missing, zero or malformed metadata discards only optional prewarming. WAL content and load completion criteria are unchanged. QC exposes no prewarm RPC and owns no prewarm task.

The query client reads the current load configuration through existing `GetQueryViewLoadInfo`. That metadata response includes the immutable configured replica IDs, including replicas that are still loading. Before dispatch, its active version must equal the original admission version. Release/reload before this first lookup therefore discards the old request, even when the new load has identical requirements and requests no prewarming. It captures that matching set and the collection channels once. Every captured replica/shard gets its own pass; ordinary query load balancing, which chooses one replica per shard, is not used to reduce the prewarm scope. Later additions do not enter this request.

Each target independently waits in the existing replica-discovery subscription for its replica to advertise Up. It selects that advertised View version once and calls the SN `GetPrewarmPlan` method on the query-plan service. The method acquires exactly that View, verifies the captured load-config version, returns its worker topology and renews the existing serving lease. It does not wait for MVCC or execute a query. Missing, retired or mismatched Views end that target's attempt; they do not initiate replanning.

The returned request-local plan captures the SN owner ID and channel term together with the View and QN placements. Proxy dispatches `PrewarmOnView` directly through the query transports. Both phases pin their target and disable configured transport retries; SN execution does not reread the current assignment. Planning and execution concurrency is bounded, while cold Up waits do not occupy dispatch slots. Errors on one target do not cancel other targets.

The request lifetime is owned by Proxy, independent of completion/cancellation of the original load RPC, and bounded by the existing load timeout. A request-owned, read-only load-info probe checks the original config version every second (each probe has a one-second timeout). Release, a new load-config version or a failed probe cancels outstanding waits and worker calls. Query client closure and Proxy shutdown also cancel them. This is cooperative cancellation, not an atomic release barrier. No state, epoch, allocator call, DDL mutation or recovery task is introduced.

## 4. Persistence, recovery and CDC

No epoch or hint is stored in `LoadConfig`, `CollectionLoadConfig`, `QueryViewMeta` or `AlterLoadConfig` messages. Ordinary automatic/manual placement, View synchronization and recovery contain no prewarm producer.

Prewarming is local ephemeral cache work. It is not written to the WAL or replicated by CDC. Ordinary load requirements retain their existing WAL and replication path. Restart or promotion cannot recreate this request; another explicit hint is required.

## 5. QueryNode resource ownership

QueryNode handlers share a process-wide prewarm slot limiter sized by the startup-only parameter `queryNode.prewarm.concurrency` (default `1`, `refreshable:"false"`). Values `<= 0` or invalid values fall back to `1`, and values above available CPU cores are clamped to `max(1, CPU count)`. During `QueryNode` startup (after `InitQueryNode` initializes `CPU_NUM`, so standalone `StreamingNode` processes do not eagerly instantiate the prewarm pool), `QueryNode.Init` configures the dedicated native prewarm executor (`getPrewarmCPUExecutor()`) and installs that exact returned effective count on the Go prewarm slot limiter without re-clamping against `GOMAXPROCS`, so queued Go slots and native worker threads never diverge; Prometheus gauge `internal_cgo_pool_size{pool="prewarm"}` reports the configured native prewarm thread cap. A request waits for a slot before acquiring a View lease or segment handles. Request cancellation and handler shutdown both interrupt this wait without holding View resources. Once admitted, the handler checks the exact requested View is still ready and acquires the same lease as a query. The segment manager borrows that View's sealed segment handles and immutable ReadStates. The slot, lease and handles remain held until the running native future drains. Retiring the View cannot destroy borrowed resources or redirect the pass to another generation.

Concurrency is bounded at the request level: up to `N` `PrewarmOnView` requests may run concurrently per QueryNode process, while a single request still iterates its View's segments serially so each request uses at most one native worker thread and one cancellation callback. Each borrowed ReadState is warmed once on the dedicated native prewarm executor. Foreground native Load and Reopen keep their existing executor. Native prewarm futures use the `pool="prewarm"` metric series. The resource manager calls `ReadState.Prewarm` directly; the generic Segment and physical loader contracts are unchanged. The Go ReadState forwards its own native segment pointer to `segcore.PrewarmSealedReadState`, rather than the physical segment's subsequently adopted state. Segcore warms the pinned state's PK/timestamp resources, field chunks, JSON statistics and index readers using read-only (`const`) snapshots and shared locks, so concurrent prewarm requests may safely touch either distinct segments or the same physical segment/ReadState. A failure ends this request without queuing retries.

The hint passes an empty field list to select the pinned ReadState's loaded fields. Within that pass, proxies sharing a physical column group prefetch its data once. The retained runtime owns the group objects used for identity. Each field still visits its JSON statistics and indexes, with a cancellation check even when the group has already been visited. A new request starts with an empty set. Chunk batch sizes are estimates and do not bound bytes pinned by a file-based reader.

One cancellation callback tracks each request's active ReadState as that request processes segments serially, isolated per request so concurrent requests never clobber one another's callbacks. Each `segmentBase` tracks prewarm-borrowed handles separately from query/metrics handles (`operationRefs - warmHandles`), so another concurrent prewarm request holding a deferred handle for a segment it is not actively warming cannot block cancellation or shutdown. Explicit cancellation reaches native or storage work once no live query or active sibling warm request shares the base; both query release and sibling warm exit recheck canceled work, including the final borrower of a merged search. Handler shutdown cancels all queued and in-flight prewarm requests, rejects new requests, and waits until all admitted concurrent requests release their leases, handles and slots before closing. Slow storage may delay cleanup of a running request. Completion releases the pins and does not guarantee permanent cache residency.

## 6. StreamingNode lazy BM25

The SN handler acquires the exact serving View lease and calls the optional resource-module prewarmer with the request context. Ordinary preparation and Ready notifications never initiate warming.

BM25 prewarming joins or starts materialization for that View's exact DataVersion. Queries and prewarm requests share one load and count their waiters. For the current target, a prewarm-initiated load is canceled when its last waiter leaves.

All providers share a dynamically sized limit of C sealed statistics reads, including decode and merge. Pure prewarm reads can use at most floor(C / 2) slots. Eager preparation, version updates and query reads can use the full limit. A query joining a prewarm immediately makes its queued and running reads foreground work. When the last query leaves, the outstanding reads count against the background budget again. Neither this transition nor a capacity decrease revokes running reads.

At C = 1 a new pure prewarm skips cold materialization. If a resize leaves no background capacity for the remaining segments, the oracle drains admitted reads and discards the partial result. A query that joined during that drain retries as foreground work. Cancellation and target replacement still terminate the old warm.

A newer lazy target cancels the old load, including when queries or prewarm requests are still waiting. The old load stays registered until its reads exit, so View release can wait before the old files become eligible for collection. Prewarm ends at its original target. Live queries retry for the new target after the old read exits. Node shutdown cancels and drains outstanding loads before releasing oracle resources. Storage errors require another explicit request to start new prewarming.

## 7. Verification scope

Regression tests cover per-shard Up dispatch before whole-collection readiness, all-replica routing without load mutation, ordinary hinted-load field/index validation, release/reload before the first metadata lookup, admission identity across callback completion and reload, release/reload/shutdown cancellation, one-attempt planning and worker RPC behavior, including fixed SN ownership across assignment changes, immutable QN ReadState borrowing across View replacement, shared-query cancellation protection, and cancellation of superseded SN BM25 reads with queries retrying at the newer DataVersion.

Source tracing covers proxy admission, ordinary load/WAL replay, load-config recovery, automatic placement, manual placement, native ReadState pinning, and QN/SN request routing. No deployment performance claim is made by this change.

Concurrency regressions exercise configurable QN prewarm concurrency (`default=1`, `<= 0` fallback, CPU upper-bound clamping, parallel `N` execution with `(N+1)`-th queueing), full QueryNode RPC wiring through `Framework -> QNQueryViewHandler -> lazyQNSegmentManager`, slot limiter FIFO ordering/cancel-grant races/live resizes, canceled waiters across QN handlers, isolated cancellation and sibling-warm handoff under concurrency `> 1`, shutdown draining across multiple active prewarm requests (including post-View-drop slot release waits), cancellation during View migration, callback count across a batch, BM25 contention across providers, a single available permit, and target changes during capacity reduction. Native tests cover prewarm executor sizing/bounds (including `CPU_NUM=0`) and `internal_cgo_pool_size{pool="prewarm"}` updates, concurrent same-segment `AsyncSegmentPrewarm` and cancellation, physical group reuse within one request, repeated requests and cancellation between sibling fields.
