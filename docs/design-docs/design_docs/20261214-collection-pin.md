# MEP: Collection cache pins

- **Created:** 2026-12-14
- **Author(s):** @sunby
- **Status:** Under Review
- **Component:** Proxy, Coordinator, QueryNode
- **Related Issues:** [#56899](https://github.com/milvus-io/milvus/issues/56899)
- **Released:** Unreleased

## Summary

A collection pin asks Milvus to load the whole collection and keep the data and indexes of its serving sealed segments available locally on each replica. Clients can request a fixed period or keep protection until they explicitly remove it. The period starts after the first successful warmup. Clients can poll readiness independently of ordinary load progress.

## Motivation

Before a traffic peak, an operator needs to know when every replica can serve the workload from local resources. A loaded collection can still have lazy indexes or cold output columns. A warmup query touches only the segments and fields it visits, and eviction can undo that work while the collection is idle. Counting warmup time against the requested period could leave little protection for the traffic peak.

The load configuration stores the intent. Each QueryNode owns the cache references for its current assignments. These lifetimes differ during a restart, a handoff, a new flush or a failed attempt to acquire space. Milvus can evict unrelated cache entries, and the operating system can still reclaim pages of memory-mapped files. A pin offers no bound on query latency or physical RAM residency.

## Public Interfaces

### REST API

Use the usual database selection and authorization headers. Each operation takes a JSON object with `collectionName` and optional `dbName`. Partition selection is invalid. All three routes use HTTP POST under `/v2/vectordb/collections/`.

| Route | Additional input | Existing privilege check | Effect |
| --- | --- | --- | --- |
| `pin` | `duration` | LoadCollection | Submit or renew a collection pin |
| `unpin` | None | ReleaseCollection | Remove the pin, leaving the load in place |
| `get_pin_state` | None | GetLoadState | Inspect the current intent and serving state |

A duration is `"never"` or a positive Go duration in whole milliseconds, for example `"45m"`, `"24h"` or `"1500ms"`. Invalid durations fail before a change is published.

```sh
curl -X POST "$ENDPOINT/v2/vectordb/collections/pin" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"collectionName":"products","duration":"45m"}'

curl -X POST "$ENDPOINT/v2/vectordb/collections/get_pin_state" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"collectionName":"products"}'

curl -X POST "$ENDPOINT/v2/vectordb/collections/unpin" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"collectionName":"products"}'
```

All three return the same state object on success. Check the top-level `code` for request errors, including load admission failures. For example, pinning an unloaded collection still requires indexes on the vector fields selected for load. A successful pin request acknowledges the intent. Wait for `data.state == "ready"` before starting the workload. A later preparation failure appears in `data.errorCode` even when polling succeeds.

```json
{
  "code": 0,
  "data": {
    "state": "ready",
    "progress": 100,
    "durationMs": 2700000,
    "readyAtUnixMs": 1800000000000,
    "expiresAtUnixMs": 1800002700000,
    "errorCode": 0
  }
}
```

| State | Meaning |
| --- | --- |
| `unpinned` | The collection has no pin. Its ordinary load policy applies. |
| `warming` | Load, index construction, cache acquisition, publication, or recovery is outstanding. |
| `ready` | All replicas have confirmed their current assignments and the first completion time is durable. |
| `failed` | Index preparation, view refresh or cache acquisition failed, or a node returned an invalid acknowledgement. Inspect `errorCode`. The intent remains and a later successful attempt can recover. |
| `expired` | The fixed period has ended. The previous times remain visible until unpin, a new pin, or release. |

Times are Unix milliseconds. Zero means unset. A never-expiring pin has `durationMs = -1` and no deadline. A finite pin starts when the primary first observes a complete warmup. Its absolute deadline is the saved start plus the duration. Access has no effect on the deadline.

Calling `pin` again during an active period replaces the duration and restarts the clock immediately, even during rewarming. A renewal during initial preparation still waits for completion. A request after expiry starts a fresh warmup cycle. If a request times out, check the state before retrying because a retry can renew an active pin. Expiry is visible at the deadline. Reconciliation publishes the removal of protection asynchronously.

### Internal interfaces

The Proxy calls the internal QueryCoord `CollectionPin` RPC with the collection ID, action and duration. The public gRPC service, SDKs, configuration keys and metric definitions stay unchanged. The existing load configuration and QueryView protobufs carry the additional state.

| Message and field | Purpose |
| --- | --- |
| `AlterLoadConfigMessageBody.pin`, `CollectionLoadConfig.pin` | Carry and persist the duration, request time, first completion or renewal time, and expiry flag. |
| `QueryViewMeta.pin` | Require local cache protection for the assigned view. |
| `QueryViewOfQueryNode.pin_ready`, `pin_error_code` | Report acquisition or failure from each QueryNode. |

## Design Details

### Control plane

1. The proxy validates the name, resolves it once, and calls the internal `CollectionPin` RPC with the collection ID. QueryCoord rechecks the original identity after acquiring the collection DDL guard. A stale request cannot apply to a replacement with the same name.
2. For an unloaded collection, QueryCoord uses the automatic load request builder and normal admission checks. For an existing load it expands the partition and required-field scope. It retains the load source, replicas, resource groups and field hints. The original time-to-idle setting stays intact. A pin-only load follows automatic load policy after unpin. A subsequent manual load can take ownership.
3. The existing control-channel `AlterLoadConfig` broadcast carries the requirements and an optional pin in one message. An absent pin preserves the current intent. A zero duration removes it. The callback stores the pin with the versioned load configuration. Adding or removing the cache requirement changes the load version. Adjusting times alone keeps the version and live references.
4. QueryCoord schedules separate activation and expiry scans on one-second timers. Each queue has four workers and dispatches directly from a snapshot of active pins. Both queues share an in-flight set keyed by collection ID. A blocked index probe consumes no expiry worker. Only the primary advances pins. A worker rechecks the configuration under the DDL guard and publishes changes through the same broadcast path. This also covers deadlines that passed during downtime. Shutdown cancels both queues and joins their workers before closing the QueryView runtime.
5. Both idle and memory-pressure selection skip pinned collections. A queued automatic release carries the observed load version. Under the DDL guard it must still match an automatic, unpinned load. This also fences an old candidate across a complete pin and unpin cycle.
6. Unpin is idempotent. Unpin and expiry revoke the cache references on serving and preparing views while the ordinary load version takes over. The expanded load scope remains in place. The normal idle or pressure policy can release an eligible automatic load after protection ends. Explicit collection release and drop use the existing stop-planning, view-drain and metadata-removal sequence. ReleasePartitions requires an unpinned collection.

### Replication and recovery

Pin changes use the ordinary primary-only broadcast path. CDC forwards the control-channel events, including the primary's timestamps. The same acknowledgement callback applies the load configuration on both clusters. Each cluster constructs its own DataViews, QueryView assignments and local cache handles. A secondary can be warming after the primary has activated the pin. Promotion uses the existing absolute deadline. No segment IDs, node IDs or local file names enter the replicated pin intent.

On restart QueryCoord rebuilds its active pin list from persisted load configurations. A recovered view retains protection only if its load version and the current configuration both require a pin and their request timestamps match. This prevents an obsolete view from reacquiring an earlier pin after unpin. Recovery still requires fresh QueryNode reports.

### Data plane

The coordinator sets the pin requirement from the exact load version when it admits a QueryView. A pinned view gets a private physical schema with mmap enabled and uses mmap for indexes that advertise support. The logical schema and index definitions are unchanged. Output columns use local readers.

With `queryNode.segcore.tieredStorage.evictionEnabled` disabled (the default), QueryNode relies on ordinary load resource checks. When enabled, QueryNode also probes the full estimated cache footprint of each new physical segment without an eviction discount. It releases the probe reservation immediately. The native cache reserves resources as it materializes entries and separately reserves disk space for each external TEXT file it copies. Temporary overlap during replacement can require additional space. Formats without mmap support can consume memory.

The physical loader stages an immutable read fork. Before reporting its segments ready, the QueryNode synchronously acquires the underlying columns, system indexes, JSON statistics, and index readers on that fork. This includes cold lazy indexes and shared column groups. Vortex columns retain their file cells. For external TEXT values, the node scans the encoded references in bounded batches, copies the referenced immutable LOB files into an owned local directory and routes reads for those files through a local reader. Readers already in flight can finish after revocation.

The native handle retains cache pins until final read release or an explicit revocation. Failures and cancellation release partial acquisitions. A segment resource owns shared preparation. It borrows the initiating view's collection guard until the operation finishes, even if that view retires while another binding still needs the result. Removing the final binding cancels the resource. Explicit revocation can cancel cache acquisition independently and returns each handle once. Pinning again after a committed unpin gets a new load version. Clock renewal alone does not duplicate the data.

Growing data follows the StreamingNode serving path. A flush, sort, index publication, schema change, transfer or replica change enters the regular view pipeline. Each new sealed read must satisfy the same cache requirement. The previous serving assignment can stay available while the new assignment warms. Missing nodes or changed requirements invalidate readiness.

### Progress and failure handling

Each replica and channel contributes one unit per target sealed segment plus one unit for the serving handoff. Empty shards still require a serving view. The coordinator checks the load version, DataView, schema, current owners and their resource groups. A final QueryNode acknowledgement must cover its assigned segment IDs. QueryNode reports the Milvus code available at the segment preparation boundary. A successful acknowledgement clears it.

An ordinary flush can become queryable before sort and index construction finish. A completed index task can also be visible before its asynchronous DataView notification arrives. The primary checks first completion in the following order.

1. Wait for the serving assignments to report local protection. Check index state for data visible at the pin request time.
2. Once the builds complete, call DataCoord's synchronous `RefreshDataView`. It projects committed SegmentMeta into a DataView and returns the required data version. A new manifest for the same segment advances the compact version. An empty collection or a small segment with a completed build that produced no files may keep its current version.
3. Under the collection DDL guard, recheck the original load configuration, current schema, owners and resource groups. The balance cache must cover the refreshed version. Every serving report must match the current DataView and acknowledge its exact segment IDs and assigned manifest revisions. QueryNode only reports a ready segment after it acquires the cache handles for the accepted read.
4. Sample the clock after these checks and publish the activation. Progress stays below 100 until this transition commits. Progress can decrease during handoff. Subsequent rewarming leaves the fixed deadline unchanged, even when recovery takes longer than the remaining period.

Status polling reads the current local reports and the last activation error. It performs no index probes or catalog refreshes. A probe error belongs to one immutable load configuration and is cleared on successful retry or configuration replacement. A late failure from an old probe cannot affect a renewal. Until first activation, a finite pin has no deadline. If preparation keeps failing, the collection remains exempt from automatic release. Resolve the cause or unpin explicitly to restore the ordinary policy.

## Compatibility, Deprecation, and Migration Plan

- **Existing deployments.** Older load records have no pin. The new fields are additive and default to ordinary loading. Existing collections need no backfill, segment rewrite or index rebuild. No API is deprecated.
- **Upgrade.** Keep pin requests disabled at the client until all proxies, coordinators and QueryNodes support them. In a CDC deployment upgrade the secondary before the primary and avoid switchover during the upgrade. A legacy QueryNode can report ordinary load completion but cannot acknowledge cache acquisition. QueryCoord reports a missing acknowledgement as an unsupported operation. Older coordinators cannot enforce pin intent.
- **Rollback.** Stop submitting pins and renewals. While the upgraded components are still running, unpin affected collections on the primary, including warming, failed and expired pins. Wait for replication, verify `unpinned` on each cluster and let ordinary views take over before downgrading. An `unpinned` response alone does not confirm that every old reader has released its references. If the previous load covered only selected partitions, restore that scope explicitly. Downgrade with outstanding pins or pending pin events has no preservation guarantee.

## Test Plan

### Automated coverage

- REST and Proxy tests check duration parsing, rejection of partition selection, unsupported handlers, name resolution and forwarding by collection ID. QueryCoord tests replace a collection while a pin waits for its DDL guard and check that the replacement has no load.
- `tests/restful_client_v2/testcases/test_collection_pin.py` exercises two flushed batches, a vector index, a scalar index created after activation, search and retrieval, fixed and unlimited periods, expiry, repeated unpin and explicit release.
- `TestCollectionPinLifecycle` projects different manifest revisions of the same segment through the DataView manager. It holds back publication and the new QueryNode report independently and injects a failed refresh.
- `TestCollectionPinFirstPeriodAfterSlowCheck` checks a ten-millisecond pin with a slower projection for an empty collection and a small segment. `TestCollectionPinExpiryIsolatedFromSlowWork` blocks all four activation workers and one expiry lock while another collection expires. The test also checks cancellation and shutdown with a fifth activation waiting.
- `TestCollectionPinFencesQueuedAutoRelease` covers both automatic release reasons while a release waits on the DDL guard. `TestCollectionPinSharedPreparation` checks successor ownership and cancellation on final release.
- Load manager and view tests cover persistence, failed saves, changed assignments, stale or duplicate acknowledgements, cancellation, capacity errors and retries. Registry recovery tests check that repeated revocation sends one unpin update to the owner while the view remains in service.
- `SealedLazyIndexSlot.CollectionPinKeepsDataAndIndexResident` attempts to evict a real field and a sorted index cache cell with and without protection. Both attempts run without an outstanding query reader. `TextColumnCacheReadTest` checks the source read count for all three TEXT APIs after clearing the ordinary reader cache.

### Standalone checks

The following observations come from separate runs on an isolated standalone instance with local storage, background eviction, a two-second cache TTL and all four default field and index warmup policies disabled. The byte counts illustrate a particular data set and index build. Check `internal_cache_loaded_bytes` with `location="disk"` before issuing a search so the search cannot populate the cache.

| Scenario | Observed result |
| --- | --- |
| Pin an empty collection and a flushed three-row collection for 1,200 milliseconds each | Both reached ready and stayed loaded after expiry. The index scheduler completed the three-row vector build without a physical artifact. A query returned all three IDs. |
| Flush two batches of 2,000 rows, then restart with the same metadata and storage | All 4,000 rows were indexed. After recovery, scalar fields, scalar indexes, vector fields and vector indexes occupied 211,436, 70,276, 128,000 and 720,096 disk bytes respectively. Both timestamps were unchanged. |
| Create an inverted scalar index after activation | The scalar index occupied 4,177 disk bytes before the first query. The deadline stayed fixed. |
| Leave the collection idle for seven seconds with a two-second idle timeout, then repeat with a low memory-pressure threshold | The pin retained the load and cached files. After unpin, automatic loads were released for the configured reason and manual loads stayed loaded. |
| Limit the disk budget to 214,748 bytes for an estimated 545,849-byte segment | The pin reported `failed` with code 605 and both timestamps stayed zero. |
| Make a local index file unavailable before pinning, then restore it | The pin reported `failed` with code 2011. Retry succeeded after restoration, started the period and allowed search. |

### Remaining deployment checks

The replica and resource group tests use component fixtures. The standalone observations cover local storage and the listed failures. They do not establish performance under production traffic or error propagation for every storage backend.

- Transfer a shard between QueryNodes and resize a resource group under load. Verify fresh acknowledgements from the new owners, a fixed deadline and the peak disk and memory use while views overlap.
- Exercise mixed-version upgrades and the rollback procedure above. Check ordinary loads from old metadata, rejection of legacy readiness reports and convergence after unpin.
- Delay CDC delivery, then promote a secondary during warmup and again after activation. Compare the replicated timestamps and local readiness, including expiry during downtime.
- With remote storage, measure fetch counts before and after activation and inject throttling, timeouts and cancellation. Check status, retry behavior and cleanup of partial acquisitions.

## Rejected Alternatives

- **Issue warmup searches before the peak.** Searches can skip fields and replicas. Later eviction can invalidate the warmup without changing the reported load state.
- **Extend the idle timeout.** This can delay automatic release but leaves individual cache entries eligible for eviction and provides no acknowledgement from the serving nodes.
- **Start the timer at submission.** A slow index build or capacity failure could consume the entire period before any replica is ready.

## References

- [Collection pin issue #56899](https://github.com/milvus-io/milvus/issues/56899)
- [Collection load information](qviews/collection_load_info.md)
- [QueryView state machine](qviews/query_view_state_machine.md)
- [Broadcast and acknowledgement ordering](../../agent_guides/streaming-system/coordination/broadcaster.md)
- [Replication and CDC](../../agent_guides/streaming-system/replication/replicate.md)
