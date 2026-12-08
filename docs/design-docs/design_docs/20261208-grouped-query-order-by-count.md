# MEP: Order grouped Query results by count(*)

- **Created:** 2026-12-08
- **Status:** Draft
- **Component:** Proxy, QueryNode
- **Related issue:** [milvus-io/milvus#50925, goal 2](https://github.com/milvus-io/milvus/issues/50925)

## Summary

Allow a scalar Query to sort groups by their final `count(*)`, ascending or descending. An explicit limit selects a page from this order. Omitting the limit returns all groups allowed by the existing aggregation and response-size limits.

## Motivation

A log explorer can already count matching events by severity or by a pair such as severity and instrumentation scope. To show the twenty most frequent pairs, the client currently has to download every pair and sort the counts. SearchBench Q67 illustrates this workload. Q54, Q55 and Q66 sort every qualifying group without a limit.

## Public interface

Send the following JSON to `POST /v2/vectordb/entities/query` to return the twenty most frequent severity/scope pairs matching either term.

```json
{
  "collectionName": "logs",
  "filter": "TEXT_MATCH(body, 'error') or TEXT_MATCH(body, 'failed')",
  "groupByFields": ["severity", "scope"],
  "outputFields": ["severity", "scope"],
  "orderByFields": ["count(*):desc", "severity:asc"],
  "limit": 20
}
```

This request returns the two group keys. Adding `"count(*)"` to `outputFields` also returns the count. Explicit sort keys take precedence in declaration order. The existing group-key tie breaker appends unused grouping keys in declaration order, ascending with nulls last. At a fixed read timestamp, ties therefore yield stable page boundaries. A group with a null key counts all of its qualifying rows.

To paginate, supply `offset` together with `limit`, following the existing Query API. The Proxy reads `offset` only when it receives a limit. Omitting both requests every group when `proxy.http.queryDefaultLimit` is unset (the default). A deployment that configures a positive HTTP default applies that page size to REST requests that omit `limit`.

## Design details

The Proxy resolves the count-star expression to its aggregate result slot. Reuse a requested count when present. Otherwise add one internal count and carry it through reduction and sorting. Keep its identity distinct from the schema field ID namespace. Different aggregate outputs can share an input field, and the finalized count position can differ from its index in the list of physical partial aggregates. Preserve the existing parsing of directions, schema fields and invalid specifications.

Consider two shards and a request for the largest group:

| Group | Shard 1 | Shard 2 | Final count |
| --- | ---: | ---: | ---: |
| A | 6 | 0 | 6 |
| B | 5 | 5 | 10 |
| C | 0 | 6 | 6 |

Each shard would discard B if it applied a local limit of one. For any ordering that references the count, dispatch the ordinary grouped aggregation with every partial group eligible for merging. Suppress the user page bound and count ordering in the segment, QueryNode and delegator execution plans. A streaming reducer must consume all upstream groups before emitting the first page by count. Existing intermediate group-count and memory limits continue to apply.

At the Proxy, merge partial states by the complete group key and finalize aggregate outputs. Resolve each sort key to its position in these final rows. Compare counts as 64-bit integers, apply all remaining sort keys, and apply offset and limit once. Build the response from the requested projection, removing an internal count after its last use. Without a limit, sort and return every group subject to the normal output-size check. Requests ordering only by grouping keys retain their existing execution path.

The grouped-query parameters already carry sort specifications as strings. The count-specific ordering belongs to the final Proxy stage, so workers need only the existing grouped aggregation request. A scalar Query without a grouping key or a request for another aggregate sort expression continues through its existing validation.

## Test plan

- Distribute the A/B/C example across segments and shards. Verify that descending order with limit one returns B with count 10. Ascending order returns A before C under the default key tie breaker.
- Compare paginated results and the all-groups result against a reference computed from the input rows. Repeat with a projected and an unprojected count and assert identical group order and the exact requested response columns. Cover two grouping keys, null keys, explicit secondary sort direction, tied counts, an empty match, and a projection containing other aggregates.
- Exercise each supported grouped Query reduction path. Verify that a group-count or output-size limit yields an error and that existing key-only ordering and its limit validation retain their behavior.

## References

- [Scalar Query ORDER BY design, section 10](https://github.com/milvus-io/milvus/blob/bf487276bcf4879f3f951c905221d77586e6bee4/docs/design-docs/design_docs/20260203-query-orderby.md#10-group-by--order-by-interaction)
- [REST Query parameter forwarding](https://github.com/milvus-io/milvus/blob/0432522fa493ae74615e3dc771addc1b9a44778d/internal/distributed/proxy/httpserver/handler_v2.go#L1676-L1688)
- [Distributed GROUP BY limit correctness](https://github.com/milvus-io/milvus/pull/54313)
- [SearchBench grouped queries](https://github.com/quickwit-oss/searchbench/blob/1c980fe76da93132c3010d974e5746df7d276b10/runs/hippo-20261105/duckdb-parquet/queries.sql#L116-L143)
