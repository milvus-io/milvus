# MEP: Order grouped Query results by aggregate values

- **Created:** 2026-12-08
- **Status:** Draft
- **Component:** Proxy
- **Related issues:** [Grouped aggregate ordering](https://github.com/milvus-io/milvus/issues/56656) and [ORDER BY enhancements, goal 2](https://github.com/milvus-io/milvus/issues/50925)

## Summary

Allow a scalar Query to order groups by the final value of any supported aggregate, ascending or descending. This includes row counts, non-null field counts, sums, averages, minima, maxima, sample and population variance and standard deviation, and exact and approximate percentiles. An explicit limit selects a page from this order. Omitting the limit returns all groups allowed by the existing aggregation and response-size limits.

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

This request returns the two group keys. Adding `"count(*)"` to `outputFields` also returns the count. When a grouped query orders by an aggregate and omits `outputFields` or supplies an empty list, the response contains the grouping keys in declaration order. An explicit `["*"]` remains invalid.

The Proxy validates every sort specification. When a sort column appears more than once, its first occurrence determines its priority, direction and null ordering. The existing group-key tie breaker appends unused grouping keys in declaration order, ascending with nulls last. At a fixed read timestamp, ties therefore yield stable page boundaries. A group with a null key counts all of its qualifying rows.

A latency dashboard can rank services by average latency and break ties using the number of non-null measurements.

```json
{
  "collectionName": "logs",
  "groupByFields": ["service"],
  "outputFields": ["service", "avg(latency_ms)"],
  "orderByFields": ["avg(latency_ms):desc:nulls_last", "count(latency_ms):desc"],
  "limit": 20
}
```

The response contains `service` and `avg(latency_ms)`. A null latency contributes to `count(*)` and is excluded from `count(latency_ms)`. The sort uses the finalized metric's type and validity, including an undefined sample variance for a group with a single non-null measurement. The supported expressions follow the scalar Query aggregate types and input-field rules.

To paginate, supply `offset` together with `limit`, following the existing Query API. The Proxy reads `offset` only when it receives a limit. Omitting both requests every group when `proxy.http.queryDefaultLimit` is unset (the default). A deployment that configures a positive HTTP default applies that page size to REST requests that omit `limit`. For grouped queries ordered by an aggregate, an explicit `limit` must be positive in both REST and gRPC.

To return the ten services with the highest P95 latency, use the same percentile expression in both lists. Commas within a function call separate its arguments. A comma outside parentheses starts another sort key.

```json
{
  "collectionName": "logs",
  "groupByFields": ["service"],
  "outputFields": ["service", "percentile_cont(latency_ms, 0.95)"],
  "orderByFields": ["percentile_cont(latency_ms, 0.95):desc:nulls_last", "count(*):desc"],
  "limit": 10
}
```

The Go SDK accepts the same grouping and sort keys:

```go
option := milvusclient.NewQueryOption("logs").
    WithGroupByFields("service").
    WithOutputFields("service", "avg(latency_ms)").
    WithOrderByFields("avg(latency_ms):desc:nulls_last").
    WithLimit(20)
```

## Design details

The Proxy binds each grouped sort specification to a grouping key or a logical aggregate output. The planner resolves visible outputs and hidden sort expressions together. `AggregationPlan.OrderedFieldMap` maps the sort keys and the response to separate lists of logical result positions. This allows `sum(latency_ms)`, `count(latency_ms)` and `avg(latency_ms)` to share physical states and still produce distinct sort values.

Consider two shards and a request for the largest group:

| Group | Shard 1 | Shard 2 | Final count |
| --- | ---: | ---: | ---: |
| A | 6 | 0 | 6 |
| B | 5 | 5 | 10 |
| C | 0 | 6 | 6 |

Each shard would discard B if it applied a local limit of one. For any ordering that references an aggregate, dispatch the ordinary grouped aggregation with every partial group eligible for merging. Suppress the user page bound and aggregate ordering in the segment, QueryNode and delegator execution plans. A streaming reducer must consume all upstream groups before emitting the first page by aggregate value. `common.groupBy.maxGroups` still applies at every merge, and percentile summaries are still limited to `quotaAndLimits.limits.maxOutputSize` per segment and per worker result. The Proxy does not count the collected groups against `maxOutputSize`. Only the returned page counts.

At the Proxy, merge partial states by the complete group key and finalize the sort metrics. For example, a service with one 1,000 ms request on shard A and nine zero-latency requests on shard B has a global average of 100 ms. It ranks below a service averaging 200 ms. Comparing shard averages or sorting by an intermediate sum produces a different answer. The existing aggregate finalizers also determine sample/population variance and standard deviation before comparison. Floating-point partial states are merged in no fixed order, and the result of floating-point addition depends on that order. For example, adding the partial sums `1e16`, `1`, and `-1e16` yields 0 or 1 depending on the order. Groups whose floating-point SUM or AVG, or whose variance or standard deviation over any field, is equal or nearly equal therefore have no guaranteed order across requests, and offset pagination over such an order can repeat or skip groups. The same applies to `approx_percentile`, whose estimate depends on how the rows are split into segments and can change after compaction or on another replica. Counts, integer sums and averages, minima, maxima, exact percentiles and group-key ordering are unaffected.

Finalize distinct scalar sort keys across all groups, then select the page by row index. Gather the physical states of those rows and compute the scalar outputs from them. Percentiles that ranked the groups are gathered instead of computed again. Equivalent scalar aggregates such as `avg(val)`, `AVG(val)` and `avg( val )` share physical state and result values. Each output retains its requested spelling after trimming outer whitespace. Input field names remain case-sensitive. The response preserves the requested order and repetitions in both `OutputFields` and `FieldsData`, including on an empty page. Other grouped queries do so when the page has rows.

The final reduce stream returns each group once, so the Proxy joins its chunks without grouping them again. Batch results can repeat a group and are merged first. The output quota uses the visible projection for its early size estimate and checks the serialized response size after timestamp formatting. Percentile queries without an aggregate sort key follow the same steps: the Proxy selects the page first and computes percentiles only for its groups. Other group-key-only requests keep their existing execution path. The existing Query order strings and grouped aggregation protocol suffice for this final Proxy sort.

The Proxy compares TIMESTAMPTZ minima, maxima and percentiles before formatting them for the response. A TIMESTAMPTZ grouping key still cannot be an explicit sort key. It can only break ties.

### Percentile ordering

The Proxy merges QueryView summaries by group. Percentiles on the same input field share one summary and one validated bucket count. The function, field and numeric rank identify a logical value. Equivalent numeric spellings such as `0.5` and `0.50` share that value while retaining their original output names.

1. Compute percentile sort keys across all groups. Write approximate values directly from summaries. Batch unresolved exact sort keys into one candidate scan using the original shard plans.
2. Select the page using the finalized keys. Reuse those values when the result includes a sort key.
3. Compute the remaining percentiles only for the selected groups. If any exact ranks on the page remain unresolved, batch them into one more candidate scan. An empty page needs no scans beyond the initial summaries. When the page contains every group, compute all ranks together to avoid an extra scan.

For example, ordering by approximate P95 and returning exact P50 for ten services requests exact candidates only for those ten services. Ordering by exact P95 and returning exact P50 can require three rounds in total. Each candidate round can still scan the original filtered population. Every round uses the same retained shard plans, and a failed round fails the entire attempt.

### Percentile calculation limit

`common.percentile.maxCells` is a refreshable per-query limit. It defaults to 1,000,000. Invalid or nonpositive values restore the default. Before allocating rank targets or requesting candidates, the Proxy checks the total number of percentile values to compute.

```text
cells = group count × distinct percentile sort keys
      + returned rows × distinct remaining percentiles
```

An empty page computes no percentile, so it is not checked.

With 100,000 groups, one P95 sort key and ten returned rows showing P50, P95 and P99, the query uses 100,020 cells. A hidden sort key also counts. The Proxy rejects requests above the limit with a quota error. This limit is independent of `common.groupBy.maxGroups` and the serialized result size. It bounds the number of computed values. It does not cap the byte size of summaries, candidate sets or RPCs.

The existing [percentile rules](20261029-percentile-aggregation.md) for bucket counts, sampling, nulls and error propagation apply to hidden sort keys as well as returned values.

## Test plan

- Rank groups whose exact medians differ in order from the summary endpoints. Return candidate groups out of order. Verify hidden discrete and approximate keys, and a projection with a percentile before the scalar sort key. Check which groups each candidate scan requests. Verify the exact cell limit, rejection before any rescan, and error propagation when the final page scan fails.
- Distribute the A/B/C example across segments and shards. Verify that descending order with limit one returns B with count 10. Ascending order returns A before C under the default key tie breaker.
- Compare paginated results and the all-groups result against a reference computed from the input rows. Repeat with a projected and an unprojected count and assert identical group order and the exact requested response columns. Cover two grouping keys, null keys, explicit secondary sort direction, tied counts, an empty match, and a projection containing other aggregates.
- Check a nullable input whose field count ranks groups differently from the row count. Check unequal shard weights, null final metrics, and ordering by projected and unprojected metrics.
- Exercise each supported grouped Query reduction path. Verify that a group-count or output-size limit yields an error and that existing key-only ordering and its limit validation retain their behavior.

## References

- [Scalar Query ORDER BY design, section 10](https://github.com/milvus-io/milvus/blob/bf487276bcf4879f3f951c905221d77586e6bee4/docs/design-docs/design_docs/20260203-query-orderby.md#10-group-by--order-by-interaction)
- [REST Query parameter forwarding](https://github.com/milvus-io/milvus/blob/0432522fa493ae74615e3dc771addc1b9a44778d/internal/distributed/proxy/httpserver/handler_v2.go#L1676-L1688)
- [Distributed GROUP BY limit correctness](https://github.com/milvus-io/milvus/pull/54313)
- [SearchBench grouped queries](https://github.com/quickwit-oss/searchbench/blob/1c980fe76da93132c3010d974e5746df7d276b10/runs/hippo-20261105/duckdb-parquet/queries.sql#L116-L143)
