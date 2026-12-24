# Batch context retrieval around ordered entities

- **Created:** 2026-12-19
- **Author(s):** @Hanaroku152
- **Status:** Draft
- **Component:** Proxy, QueryNode, StreamingNode, Segcore
- **Related Issues:** #57139, #57136
- **Released:** N/A

## Implementation scope

This first change covers Segcore selection, distributed reduction and
internal Proxy orchestration. Tests invoke the reader through a test-only
hook. No public RPC is registered here. The API contract, authorization
and response limits below describe the planned integration with
[milvus-proto #722](https://github.com/milvus-io/milvus-proto/pull/722).
Measurements involving that RPC come from the combined prototype.

## Summary

QueryContext is a bounded read that returns earlier and later entities for each
anchor. The proposed API accepts explicit primary keys and requires Strong consistency. Reusing an earlier Query or Search page's snapshot is outside this change.

## Motivation

A trace viewer finds failed steps across sessions. To explain each failure
it needs surrounding steps, including successful retries. Sequence numbers
can have gaps. A single limit on a union of ranges can let one dense
session consume the entire budget. Independent reads can observe different
versions of the same timeline.

## Public Interfaces

Example request in protobuf text format for a collection with an Int64 primary key named `step_id`. The caller selected failures separately.

```textproto
collection_name: "steps"
anchor_ids { int_id { data: [20, 40, 20, 999] } }
consistency_level: Strong
scope_filter: "tenant_id == 7"
partition_by: "tenant_id"
partition_by: "session_id"
partition_by: "agent_id"
order_by { field: "seq" }
order_by { field: "step_id" }
before: 1
after: 1
output_fields: "step_id"
output_fields: "status"
```

Suppose visible IDs in this logical group sort as `[10, 20, 40, 90]` and 999 is absent. Decoding the offsets against the shared output columns yields the following windows.

| Position | ID | Found | Before | After |
|---:|---:|:---:|---|---|
| 0 | 20 | yes | [10] | [40] |
| 1 | 40 | yes | [20] | [90] |
| 2 | 20 | yes | [10] | [40] |
| 3 | 999 | no | [] | [] |

Check transport success and response `status` first. On success, `anchor_ids` preserves input order. Each `windows[i]` contains `found` and two lists of zero-based row indices into `fields_data`. Decode both lists in order. One projected row may belong to several windows. A visible singleton has `found=true` and two empty lists. Missing and out-of-scope anchors are indistinguishable. An empty typed ID list returns no windows after validation and authorization.

- The ID type must match the Int64 or VarChar primary key. Supply at least one logical grouping field and one non-PK order field. End the order with the ascending primary key to break ties. Group and order keys must be distinct non-null user fields of type Int64 or VarChar. Physical `partition_names` independently restrict every read.
- Specify unique, non-dynamic user output fields. Supply a nonempty `scope_filter` or explicitly set `allow_unfiltered=true`, exclusively. The latter still requires Query authorization. Bindings named `neighborIDs` or beginning with `neighbor_` are reserved. A tenant predicate supplied by an application remains the responsibility of its trusted caller.
- Require explicit Strong. Presence matters because Strong is enum value zero. A previous hit predicate such as `status == "failed"` belongs to anchor selection. Adding it to the scope would also filter neighbors.

## Design Details

```mermaid
flowchart TD
    A[QueryContext] --> B[Authorize and validate collection identity]
    B --> C[Allocate T and resolve distinct visible anchors]
    C -->|No visible anchors| J[Build typed empty columns from schema]
    J --> I
    C -->|Visible anchors| D{Eligible for shared selection?}
    D -->|Yes| E[ContextTopKOnView]
    D -->|No| F[Ordered range reads]
    E -->|Unsupported worker| F
    E -->|Success| G[Assemble windows in input order]
    F --> G
    G --> H[Fetch shared fields at T and verify identities]
    H --> I[Check encoded size and return]
```

1. Resolve the collection and authorize the request. Intersect server
   policy and application scope on every read. Require explicit scope or
   a deliberate unrestricted opt-in where policy permits. Never infer
   which predicates are safe to remove. Apply the same physical partition
   restrictions throughout.
2. Allocate a nonzero timestamp T once before resolving anchors. Require
   explicit Strong consistency without a caller-supplied timestamp in
   phase one. Ensure T covers the schema update floor. Carry T through
   internal retries, TTL evaluation and BarrierMVCC dispatch. Do not set
   the iterator flag. Fail the request if coverage, authorization or
   collection identity cannot be maintained.
3. Resolve distinct visible keys in one scoped lookup, including internal
   order and grouping fields. Fail on ambiguous visible identities.
   Group by equality on the logical partition tuple. Initially require
   non-null scalar grouping keys and non-null integer or string sort
   keys with explicit directions and the primary key last.
   If the lookup finds no visible anchors, keep T and emit one missing
   window per input position, including duplicates. Build empty output
   columns in request order from the validated schema. Skip candidate
   selection and the final field read. Still check the response size.
4. Use shared selection for eligible batches. Each segment selects
   bounded windows for all anchors in one pass over the filter bitmap.
   Merge the candidates across workers before reconstructing each window.
   The range fallback selects the nearest rows strictly before and
   after its full sort tuple. For ascending (seq, step_id), predecessors
   satisfy seq < s OR (seq = s AND step_id < id). Parenthesize the entire
   predicate before combining it with scope and group equality. Reverse
   every sort direction for predecessor retrieval, apply the global
   per-side limit across segments, then reverse the returned list.
   Return both sides in declared order. Other anchors may be neighbors.
5. Bound concurrent child reads, cancel siblings on failure and account
   for all reads. A successful native batch uses three logical reads
   for anchor resolution, candidate selection and final projection.
   Each read can fan out to several workers. With two nonempty sides
   the range fallback alone can require 202 logical reads for 100
   distinct visible anchors. Retain the ordered IDs per anchor and side.
   Fetch the union once. Compare the projected grouping and ordering
   tuple against the one selected for each key before emitting any
   window. Fail on missing, duplicate or conflicting identities.
   This check cannot distinguish two inserts with identical key tuples.
   The range implementation has no group probe or request history.

### Shared selection and worker compatibility

Keep T across stages, but pin a physical query view only for its
execution. Offsets are valid only while the corresponding segment is
pinned. Resolve remote projections by key at T. Retry a failed stage
without appending partial results from the previous attempt.

The internal ContextTopK plan has a dedicated oneof arm. It accepts
one to three non-null Int64 grouping fields, one ascending Int64
sequence field and an ascending Int64 primary key. The Proxy dispatches
eligible candidate reads through the unary ContextTopKOnView method.
The method reuses QueryOnView admission and view pinning on the worker.

Count distinct anchors after visibility checks. Keep a single anchor on
ranges. Start shared selection at two anchors for two-sided windows,
where four or more ordered reads can contend for the same worker.
For one direction, use ranges up to the parallelism cap. This policy
does not sample groups or retain per-tenant history. The crossover
depends on data distribution, so a single large group may still favor
shared selection even for one anchor.

```mermaid
flowchart LR
    A[Visible rows in segment A] --> C[Keep union of local windows]
    B[Visible rows in segment B] --> D[Keep union of local windows]
    C --> E[Worker reduction]
    D --> E
    E --> F[Merge distributed candidates]
    G[Other workers] --> F
    F --> H[Recover per-anchor windows]
```

The initial selector consumes the MVCC exclusion bitmap in blocks of
4096 offsets, reading only key columns for visible rows. It sorts each
block together with the previous bounded candidate union and locates
strict windows by binary search, even when an anchor is absent locally.
This is a correctness baseline. The earlier SortBuffer benchmark used
a different selection algorithm and does not predict this path's latency.

Workers, delegators and Proxy apply the same union reduction. A row
outside a local window already has K nearer rows on its side. This
argument requires a single consistent visible identity per PK. Check
duplicate inserts and conflicting versions independently before rollout.
The reducer charges serialized input bytes, rejects truncated inputs and
retains at most the total requested positions after each run. Incoming
result slices can already be materialized. This limit does not bound
all transport buffers or total scan work.

### Filter pruning and late materialization

The scope predicate can use scalar indexes before Segcore runs
`SelectContextOffsets`. The selector traverses the segment bitmap,
skips empty blocks and reads the key columns at surviving offsets.
The anchor groups in the plan do not automatically become index
predicates. Do not assume segment min/max pruning or an index seek
to the next neighbor. An anchor-only predicate such as failure status
must never restrict the eligible neighbors.

The Proxy requests keys during anchor resolution and candidate selection.
It fetches the output columns at T once for the union of selected IDs,
including anchors for identity checks. Only neighbor rows are returned.
For 100 disjoint windows of six neighbors, the candidate responses
contained no `content` values, but the final read fetched 700 payloads
for 600 output rows. Avoiding the extra anchor payloads would require
preserving identity checks and measuring any additional round trips.

### Resource limits

Trial limits for evaluation are 100 slots, 32 rows per side, 4096 total
requested occurrences and 4 MiB uncompressed serialized response, subject
to stricter transport limits. Reject negative counts. Check the product
of slot count and combined radius before expansion, including duplicates.
Charge actual encoded bytes and bound intermediate memory separately.
Accept exact limits. Fail atomically on excess. Short lists indicate
exhausted visible rows.

### Tenant placement and growing data

As [@yuruiz pointed out](https://github.com/milvus-io/milvus/issues/57139#issuecomment-8024338989), an append-only tenant may outgrow one node, and multiple tenants can share a physical partition. We have no tenant size bound. Even a per-tenant bound would not establish that the whole partition fits on a QueryNode after accounting for indexes and migration headroom.

`partition_by` defines logical windows only. Even if `tenant_id` is the collection's partition key, partition hashing and PK-to-channel routing are separate. Query View selects workers per shard. A node serving several channels can still receive separate requests. Never use a preferred tenant node to skip shards, scope predicates or visibility checks.

Keep StreamingNode scheduling independent. Each channel resolves growing and transforming visibility at T and includes a StreamingNode when the plan requires it. Even with all sealed segments on one QueryNode, merge every required result at that snapshot. During moves, balancing or node loss, follow published views and existing retry rules. Fail the batch if coverage cannot be restored.

**Separate review proposed.** The distributed path preserves window semantics
without a placement guarantee. The experiments below varied sealed placement
manually. They do not implement a scheduler policy. A future opt-in policy
could keep eligible partitions together within each replica and retain
distributed placement for oversized or hot partitions. Strict placement
would require decisions on admission, cross-channel cutover and availability
during failure.

### Follow-up for Query and Search

Select anchors using mandatory scope plus the hit filter. Apply only
mandatory scope, visibility and group equality to neighboring rows.
Pin T before hit selection. Expand after ranking, preserving original
page size, fields, order, scores and per-vector boundaries. Align context
slots by hit position. Defer expansion of detached pages until a
validated snapshot handle is available.

## Compatibility, Deprecation, and Migration Plan

No stored data changes or changes to existing calls. An old Proxy may
ignore an unknown optional field on Query. A version probe can reach a
different Proxy from the subsequent read. A dedicated method allows
unsupported routes to fail explicitly. Never fall back to ordinary Query.

Publish the milvus-proto change first and pin its go-api/v3 revision in
the server, pkg and client modules. A local Go workspace can validate
both source trees together. Release builds must pass with GOWORK=off.
The QueryNode and StreamingNode clients select the method from the
serialized plan on every attempt. This avoids stale capabilities after
reassignment. An old worker rejects the method before plan execution.
On Unimplemented, discard the failed candidate read and issue ordered
ranges for the whole batch at T. Retain the authorized scope, resolved
anchors and collection identity. Never merge partial results from the
two paths. A mixed fleet may pay for a failed fan-out before the ranges.

Workers must already support barrier resolution and ordered reduction.
Verify growing and transforming visibility at T even when physical
frontiers differ. Upgrade each worker together with its native library.
The supported version floor remains open pending release testing.

## Test Plan

- Compare each slot with a fully sorted visible reference at T. Include
  ties, gaps, duplicate and hidden IDs, boundaries, overlapping windows,
  interleaved agents and tenants, and exact and over-limit requests.
- Pause after anchor resolution, insert a closer row and delete an
  existing neighbor. Repeat across flush, TTL expiry and shard retry.
  Require the original visible result or an atomic error.
- Extend the existing TestTransfer fixture with context assertions during
  channel and segment movement. Exercise mixed directions across growing
  and sealed segments using the Python Query ordering fixtures.
- Route calls to old and new Proxies during upgrade and rollback. Verify
  explicit rejection on unsupported paths and zero fallback Query calls.
- Compare 1, 10 and 100 anchors at radius three with independent ordered
  reads at T. Include clustered and disjoint groups and narrow and wide
  projections. Record client and internal RPCs, bytes, rows, p50/p95
  latency, peak memory and errors. Use frozen data for SDK comparisons
  when the client cannot pin T.

## Local evaluation

On two QueryNodes, 100 anchors on separate timelines took 41.43 ms
at P50 with shared selection and 444.55 ms with ranges alone. Both
issued one client RPC. A single anchor used ranges in both builds
and cost more than independent lookups. The benchmark used an ordinary
tenant field and held placement distributed. It did not test affinity.

### Scale and placement

To evaluate [the distributed path](https://github.com/milvus-io/milvus/issues/57139#issuecomment-8025309608),
separate experiments used a tenant partition key, two channels, one
replica and four QueryNodes. The target tenant's sealed segments were
spread across all four nodes or moved to one node. The single host had
22 logical CPUs and about 15 GiB RAM. The following numbers describe
a synthetic hot tenant on that host, not a production capacity limit.

| Sealed rows | Segments | Eligible share of tenant | Distributed P50 (ms) | QN CPU (ms/request) |
|---:|---:|---:|---:|---:|
| 1M | 52 | 100% | 50.61 | 384 |
| 2M | 100 | 100% | 71.61 | 769.5 |
| 2M | 100 | 10% | 48.25 | 310.5 |

These runs used ten anchors, one caller and no session index. A narrower
session predicate retained the same windows. In a separate 1M-row check,
Segcore reported the inverted-index path for an explicit session range
but not for a tenant-only predicate. The narrow predicate took 39.69 ms
without that index and 40.42 ms with it at P50. The measurements support
reducing eligible rows but do not establish an incremental index speedup.

With 100 anchors on different timelines and 2 KiB of content per neighbor,
the distributed path peaked near 25 successful requests/s at 1M rows.
At concurrency 24, all 192 distributed requests succeeded, with a P99
of 1.39 s. The single-node layout rejected 47 of 192 requests. The
first observed rejections in this sweep were at concurrency 28 and 20,
respectively. QueryView rejected requests when queue waits exceeded
admission thresholds. At 2M rows and concurrency four, co-location
reduced P99 from 472 to 366 ms at about 14 successful requests/s in
both layouts. These results favor retaining distributed execution even
if an optional placement policy is added.

### Tiered storage and lazy loading

With scalar field and index warmup disabled, four callers shared each
cold load and immediately repeated the query. Each configuration used
25 eviction cycles on the 1M-row collection. The delay was injected
per successful GET against local MinIO. Parallel reads can overlap.

| Extra delay per GET | Distributed cold P95 / P99 (ms) | Co-located cold P95 / P99 (ms) |
|---:|---:|---:|
| 0 ms | 364 / 395 | 321 / 330 |
| 20 ms | 422 / 426 | 485 / 488 |

Each cold batch issued 68 GETs totaling 3.34 MB in both layouts.
Warm repeats issued none. In a separate column-loading check, reads
of grouping and ordering data covered all 26 target segments, while
the content column group was loaded from just two. Co-location alone
does not remove the need to examine remote candidates. Physical reads
depend on column grouping, cache state and the storage backend.

See the [benchmark notes and limitations](../../../tests/integration/contextneighbors/README.md)
and [reported measurements](https://github.com/milvus-io/milvus/issues/57139#issuecomment-8029730158).

## Rejected Alternatives

- SDK range coalescing can reduce calls for overlapping windows, but
  exact snapshot reuse across arbitrary ordered reads remains unresolved.
  Query currently rejects ORDER BY with iterator mode. Customized
  consistency with a known timestamp merits a separate experiment.
- Extending Query directly would reuse its dispatch path. Reconsider
  this if support can be enforced before execution on every routing
  attempt, including retries.
- A general window executor is unnecessary for the initial bounded read.

## References

- [Batch context retrieval](https://github.com/milvus-io/milvus/issues/57139)
- [Agent Tracing](https://github.com/milvus-io/milvus/issues/57136)
- [Query validation](../../../internal/proxy/dql/task_query.go)
- [Shard plan selection](../../../internal/views/queryclient/shard_client.go)
- [Transfer fixture](../../../tests/integration/rollingupgrade/manual_rolling_upgrade_test.go)
- [Query ordering fixtures](../../../tests/python_client/milvus_client/test_milvus_client_query_order.py)
