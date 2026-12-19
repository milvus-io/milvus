# Batch context retrieval around ordered entities

- **Created:** 2026-12-19
- **Author(s):** @Hanaroku152
- **Status:** Draft
- **Component:** Proxy, SDK
- **Related Issues:** #57139, #57136
- **Released:** N/A

## Summary

Propose a bounded read that returns earlier and later entities for each
anchor. Start with explicit primary keys and Strong consistency. A later
phase would expand a final Query or Search page at the same snapshot.

## Motivation

A trace viewer finds failed steps across sessions. To explain each failure
it needs surrounding steps, including successful retries. Sequence numbers
can have gaps. A single limit on a union of ranges can let one dense
session consume the entire budget. Independent reads can observe different
versions of the same timeline.

## Public Interfaces

Proposed SDK call for a collection with primary key step_id:

```python
client.query_context(
    collection_name="steps",
    anchor_ids=[20, 40],
    scope_filter="tenant_id == {tenant}",
    filter_params={"tenant": tenant},
    consistency_level="Strong",
    context={
        "partition_by": ["tenant_id", "session_id", "agent_id"],
        "order_by": ["seq:asc", "step_id:asc"],
        "before": 1,
        "after": 1,
        "output_fields": ["step_id"],
    },
)
```

For one visible group with step_id equal to seq and values 10, 20, 40, 90:

| Anchor | Before | After |
| --- | --- | --- |
| 20 | 10 | 40 |
| 40 | 20 | 90 |

Each input position gets a result with anchor_id, found, before and after.
The lists contain projected entities. Duplicate IDs repeat slots. A hidden,
deleted or missing anchor returns found=false and two empty lists.
A visible singleton returns found=true. Empty input returns an empty list
after authorization and validation.

Propose a dedicated MilvusService.QueryContext RPC with a typed request
and response. Include database, collection, physical partitions, typed
IDs, scope expression and bindings, consistency, and context options.
Require collection Query privilege. A response can encode a shared
columnar table and ordered row indices per slot. Preserve all occurrences
when decoding. Reject missing or malformed envelopes.

## Design Details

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
4. For each visible anchor, select the nearest rows strictly before and
   after its full sort tuple. For ascending (seq, step_id), predecessors
   satisfy seq < s OR (seq = s AND step_id < id). Parenthesize the entire
   predicate before combining it with scope and group equality. Reverse
   every sort direction for predecessor retrieval, apply the global
   per-side limit across segments, then reverse the returned list.
   Return both sides in declared order. Other anchors may be neighbors.
5. Bound concurrent child reads, cancel siblings on failure and account
   for all reads. Start with at most two ordered lookups per distinct
   visible anchor. Skip zero-sized sides. One RPC can still cause 201
   logical reads for 100 anchors before retries. Measure fan-out before
   introducing a fused executor.

Trial limits for evaluation are 100 slots, 32 rows per side, 4096 total
requested occurrences and 4 MiB uncompressed serialized response, subject
to stricter transport limits. Reject negative counts. Check the product
of slot count and combined radius before expansion, including duplicates.
Charge actual encoded bytes and bound intermediate memory separately.
Accept exact limits. Fail atomically on excess. Short lists indicate
exhausted visible rows.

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

Keep the feature disabled until every eligible serving and failover path
supports barrier resolution and ordered reduction. Verify growing and
transforming visibility at T even when physical frontiers differ.
Disable and drain before rollback. The supported version floor remains
open pending mixed-version validation.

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
