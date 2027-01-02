# MEP: Bucket expressions in Query GROUP BY

- **Created:** 2026-12-31
- **Author(s):** @sijie-ni-0214
- **Status:** Draft
- **Component:** Proxy, QueryNode, segcore
- **Related Issues:** [#56657](https://github.com/milvus-io/milvus/issues/56657)
- **Released:** TBD

## Summary

Add `time_bucket`, `histogram`, and `range_bucket` to `group_by_fields` in
scalar Query. Each call produces one grouping key per row. Callers can
combine these keys with ordinary fields and use their aliases in
`output_fields` and `order_by_fields`.

For example, `histogram(latency_ms, 100) AS bin` groups 100 ms and 120 ms
together. The group has `bin = 100` and `avg(latency_ms) = 110.0`. The
aggregate still reads the original measurements.

## Motivation

An operator investigating checkout failures wants to count errors per
minute, inspect the latency distribution in 100 ms intervals, and count
requests that took at least 500 ms. Grouping by the raw timestamp or
latency splits observations that belong together. Storing a minute or a
latency band at ingestion fixes the boundaries before the operator knows
which question to ask.

[SearchBench Q61–Q65](https://github.com/quickwit-oss/searchbench/blob/1c980fe76da93132c3010d974e5746df7d276b10/runs/hippo-20261105/duckdb-parquet/queries.sql#L130-L139)
count matching log entries per minute. The same data can answer a question
about five-minute intervals by changing the interval in the query. Search
aggregation, sliding windows, and calendar months are outside this proposal.

## Public Interfaces

A grouping item is a field name or a bucket call followed by `AS` and a
unique alias. The first argument is a direct schema field. All other
arguments are constants.

| Expression | Group key returned to the client |
| --- | --- |
| `time_bucket(ts, interval)` | Start of the UTC interval, as a Timestamptz value |
| `histogram(x, width[, origin])` | Lower bound in the units of `x`, as Int64 for integer inputs or Double for floating-point inputs |
| `range_bucket(x, lower_bounds)` | Int64 count of boundaries less than or equal to `x` |

The PyMilvus examples show the expected contents of `list(rows)` for
six requests to the `checkout` service on 2026-12-07. The `logs`
collection has two VarChar fields (`service` and `status`), a Timestamptz
field `event_time`, and an Int64 field `latency_ms`.

| Request | event_time (UTC) | status | latency_ms |
| --- | --- | --- | ---: |
| R1 | 12:00:05 | ERROR | 50 |
| R2 | 12:00:59.999 | ERROR | 99 |
| R3 | 12:01:00 | ERROR | 100 |
| R4 | 12:01:06 | OK | 120 |
| R5 | 12:01:09 | ERROR | 499 |
| R6 | 12:01:15 | ERROR | 500 |

### `time_bucket`

Count errors per service and minute. Each interval includes its start and
excludes its end. R2 falls in the first minute, R3 starts the second, and
the filter excludes R4. The example displays times in UTC.

```python
rows = client.query(
    collection_name="logs",
    filter='status == "ERROR"',
    group_by_fields=["service", "time_bucket(event_time, '1m') AS minute"],
    output_fields=["service", "minute", "count(*)"],
    order_by_fields=["minute:asc"],
    limit=100,
)
```

```python
[
    {"service": "checkout", "minute": "2026-12-07T12:00:00Z", "count(*)": 2},
    {"service": "checkout", "minute": "2026-12-07T12:01:00Z", "count(*)": 3},
]
```

The input must be a Timestamptz field. The interval is a positive integer
followed by `m`, `h`, or `d`. Buckets align to the Unix epoch in UTC. A day
is always 24 hours. The query time zone affects only the display of the
bucket start.

### `histogram`

Group all six requests by latency and compute an average within each group.

```python
rows = client.query(
    collection_name="logs",
    group_by_fields=["histogram(latency_ms, 100, 0) AS bin"],
    output_fields=["bin", "count(*)", "avg(latency_ms)"],
    order_by_fields=["bin:asc"],
    limit=100,
)
```

```python
[
    {"bin": 0, "count(*)": 2, "avg(latency_ms)": 74.5},
    {"bin": 100, "count(*)": 2, "avg(latency_ms)": 110.0},
    {"bin": 400, "count(*)": 1, "avg(latency_ms)": 499.0},
    {"bin": 500, "count(*)": 1, "avg(latency_ms)": 500.0},
]
```

`width` must be positive. `origin` defaults to zero. Buckets extend in
both directions from the origin. For width 100 and origin 10, values in
`[10, 110)` return 10. A value of 9 belongs to `[-90, 10)` and returns -90.

### `range_bucket`

Count requests in the three service-level bands `[0, 100)`, `[100, 500)`,
and `[500, +∞)`.

```python
rows = client.query(
    collection_name="logs",
    filter="latency_ms >= 0",
    group_by_fields=["range_bucket(latency_ms, [0, 100, 500]) AS sla"],
    output_fields=["sla", "count(*)"],
    order_by_fields=["sla:asc"],
    limit=100,
)
```

```python
[
    {"sla": 1, "count(*)": 2},
    {"sla": 2, "count(*)": 3},
    {"sla": 3, "count(*)": 1},
]
```

The lower bounds must form a nonempty, strictly increasing list. Values
below the first bound return 0. The filter above excludes that group.
A value equal to a boundary belongs to the interval starting there, so
499 returns 2 and 500 returns 3.

### Binding and result rules

- The alias is required and cannot shadow a schema field or another group
  key. A query can bucket the same field at several resolutions. Filters
  and aggregate arguments refer to input fields. A sort key can reference
  a bucket alias even when the caller omits it from the output.
- A NULL input produces a NULL key. It forms a group with other NULL keys
  when the remaining group keys match. For a group of one missing latency,
  `count(*)` is 1, `count(latency_ms)` is 0, and `avg(latency_ms)` is NULL.
  Use `latency_ms is not null` to exclude these rows. Empty buckets produce
  no rows. An empty grouped result has zero rows.
- Numeric inputs are Int8, Int16, Int32, Int64, Float, or Double. Integer
  fields take integer parameters. All numeric parameters must be finite.
  Proxy rejects invalid arguments, unknown fields, and alias conflicts
  before dispatch.
- PyMilvus and REST use the existing `group_by_fields` and `groupByFields`
  lists, respectively. The public Query request and response messages stay
  unchanged.
  A query ordered only by group keys still requires an explicit `limit`.
  Ordering by an aggregate follows the existing grouped Query rules.

## Design Details

### Planning and execution

Proxy parses the grouping list as a whole. Commas inside calls and boundary
arrays belong to the current expression. Proxy resolves each source field
and assigns each bucket expression a query-local ID distinct from schema
field IDs and other computed columns. The alias binds to this ID.

Both `QueryPlanNode` and `RetrieveRequest` carry the ordered key IDs in
`group_by_field_ids`. A computed key uses a reserved negative ID. The
serialized plan associates it with its source field ID and typed bucket
parameters. The internal `RetrieveRequest` also pairs each computed ID
with its source ID. This lets reducers determine the key type and
nullability without decoding the full plan. Field access checks and read
accounting use the source field IDs.

After filtering and MVCC visibility checks, the segcore Project operator
reads each required field once for the selected rows. It computes one
nullable Int64 column per bucket expression. Each row retains its original
value for aggregates on the same field. The existing hash table groups on
the complete tuple of ordinary and computed keys. It creates a group on
the first matching row.

| Function | Internal key `k` | Value returned by Proxy |
| --- | --- | --- |
| `time_bucket` | `floor(timestamp_us / interval_us) * interval_us` | Format `k` as the bucket start using the query time zone |
| `histogram` | `floor((x - origin) / width)` | `origin + k * width` |
| `range_bucket` | Binary search for the zero-based index of the first bound greater than `x`, or the list length | `k` |

Use mathematical floor for negative offsets, including timestamps before
1970. Integer arithmetic uses widened intermediates so that subtracting an
origin preserves the full range of Int64 inputs. Reject a key or result
outside its representable range.

For floating-point histograms, evaluate the subtraction and division in
binary64 before taking the floor. Boundary comparisons for `range_bucket`
use the field's precision. Proxy checks that the bounds remain strictly
increasing at that precision. Floating-point rounding can affect inputs
near a boundary. An integer field in the smallest unit of interest gives
exact integer boundaries.

### Merging and ordering groups

Consider just the `[100, 200)` bucket of the histogram query. R3 is in a
sealed segment and R4 is in a growing segment. Each row maps to `k = 1`.

```mermaid
flowchart TD
    Plan["Proxy plans histogram<br/>width = 100 ms, origin = 0"]
    R3["Worker QueryNode<br/>Sealed · R3 = 100 ms"]
    R4["Embedded QueryNode<br/>Growing · R4 = 120 ms"]
    A["k = 1, sum = 100, count = 1"]
    B["k = 1, sum = 120, count = 1"]
    Merge["Merge by k<br/>sum = 220, count = 2"]
    Result["Proxy returns bin = 100<br/>count = 2, average = 110.0"]
    Plan --> R3
    Plan --> R4
    R3 -->|Project and group| A
    R4 -->|Project and group| B
    A --> Merge
    B --> Merge
    Merge --> Result
```

The reducers add the partial sums and non-NULL counts. Proxy divides 220
by 2 to get the average and computes the lower bound as `0 + 1 * 100`.
Using the merged counts gives each measurement equal weight even when
the segments contribute different numbers of rows.

Batch and streaming reducers use the same key positions, types and NULL
flags. The existing merge rules combine the aggregate states. A bucket key
costs eight bytes per selected row plus validity information while its
column is materialized. The existing `common.groupBy.maxGroups` limit
applies to the complete key tuple. With 100 services active every minute,
one UTC day yields 144,000 groups, above the default limit of 100,000.

Sort by the internal key before formatting it for output. For group-key
ordering, every level must use the same complete order, including NULL
placement and the remaining group keys as tie breakers, before applying a
local page bound. For aggregate ordering, merge all contributions before
ranking the groups at Proxy.

Exact percentile candidate scans reuse the original shard plans, bucket
parameters and key order. The candidate lookup must encode the projected
keys in the same order as the first scan. For example, a P99 per minute
uses the minute key for lookup and the original latency for ranking.

## Compatibility, Deprecation, and Migration Plan

Plain field grouping keeps its existing encoding. Bucket expressions use
only query-local state and require no schema, index or stored data changes.
Enable bucket queries after upgrading the proxies and query executors.
An older Proxy cannot resolve a bucket call as a field name. An older
segcore requires positive schema field IDs for grouping and rejects a
computed key. A missing bucket definition must fail the query. Stop issuing
bucket queries before rolling back.

## Test Plan

- Check the three examples through PyMilvus and REST. Cover nested commas,
  repeated use of one source field, reserved or duplicate aliases, invalid
  intervals, nonpositive widths, and unordered or duplicate boundaries.
- Check exact boundaries and their neighbors, negative offsets, timestamps
  before the epoch, nonzero origins, integers above `2^53`, floating-point
  precision, overflow, NULL groups and empty inputs.
- Split groups across shards, growing and sealed segments, and stream chunks.
  Compare counts, averages, ordered pages and exact percentiles with a
  single reference over the visible rows. Force a percentile candidate scan
  for two buckets of the same source field.
- Check mixed-version rejection, group and output limits, and ordinary
  field grouping. Compare latency and peak memory against a precomputed
  bucket column at the same selectivity and group cardinality.

## Rejected Alternatives

- **Store a bucket column at ingestion.** Every new reporting interval or
  set of thresholds requires another column or a backfill.
- **Group by the raw value and combine groups at Proxy.** A timestamp per
  event can exhaust the group limit on a single segment even when the
  final result has only a few minutes.
- **Add a histogram aggregate that returns an array of counts.** A scalar
  group key also works with other grouping fields, averages, percentiles
  and ordering without defining a separate result format for each metric.

## References

- [Grouping by time and numeric ranges in Milvus](https://github.com/milvus-io/milvus/issues/50924)
- [Grouped Query ordering](20261208-grouped-query-order-by-count.md)
- [Percentile aggregation](20261029-percentile-aggregation.md)
