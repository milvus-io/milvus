# Query usage metering

Proxy can expose logical byte counters independently of a distribution-installed request usage reporter. Each successful Query RPC, including a QueryIterator page, contributes separately. The external Query response keeps its existing format.

## Enabling byte metrics

Set the following refreshable option on every Proxy that serves the workload.

```yaml
proxy:
  enableByteUsageMetrics: true
```

| Setting | Request usage reporter | Byte counters | Callback |
| --- | --- | --- | --- |
| `false` (default) | Absent | Off | Ordinary hook |
| `true` | Absent | On | Ordinary hook |
| Either | Installed | On | Dedicated reporter |

Proxy selects the mode once per RPC, including all retries. The ordinary hook keeps its existing arguments, invocation sites and client cost. In particular, a Search fallback can complete multiple tasks and invoke the ordinary hook for each. Proxy adds the final returned bytes once. Installing a reporter still enables metering with either setting and produces a single dedicated report on success. The counters use measured bytes independently of the hook's return value. Setting the option back to `false` disables independent collection for new requests, leaving any installed reporter active.

Read metering requires QueryView, including for mutation lookups. Check worker support and column size coverage before enabling it. Missing worker usage or unknown planned column sizes can fail reads and dependent writes, including on older segments. Metered reads use Streaming Reduce when enabled (falling back once to unary batch reduction if an older worker omits multi-chunk search read usage during rolling upgrade). Measurement also adds column accounting and logical value sizing work. The default keeps these costs and compatibility risks opt-in for deployments without a reporter.

The counters follow successful Proxy calls. Each successful Search child in ExecuteDQL contributes when it finishes, even if the batch later fails or is canceled. Separate client retries that succeed count separately, including idempotent write retries. These process-local counters do not track unique WAL commits or compute prices.

## Query

| Contribution | Measurement |
| --- | --- |
| Predicate | For every segment selected by the plan, count the whole column for each planned predicate reference. A short-circuit or an empty result leaves this amount unchanged. Two separate references may each incur the column size. |
| Grep | Count the whole input column in each selected segment. A predicate on the same column is a separate read. Grep output is included with the other returned values. |
| Grouping and aggregation | Count the whole input columns in each selected segment. Keys and aggregate arguments that share one projection count once in that projection. `COUNT(*)` has no input column. |
| Sorting | Count the whole column for each planned sort key in each selected segment, including keys also used for grouping. |
| Output | Count the logical values in the final result at Proxy. For example, 100 returned INT64 values contribute 800 bytes. Projection alone contributes no predicate bytes. |

Filtering, MVCC and the number of groups do not reduce the planned column sizes.

Read metering applies to QueryView. Query and Search workers count column references on the request's pinned segment handles before submitting segment scans. When requests share a segment scan, each Search still uses its own column sizes and effective NQ.

For a managed sealed Storage V3 segment, QueryNode sums each column's `column_uncompressed_sizes` entries across the files of the loaded manifest. The entries must cover the segment's row count. QueryNode retains these bytes with the read state, so in-flight requests keep the sizes for their revision after a reload. The storage writer measures the physical column's uncompressed Arrow buffers, including offsets and validity buffers. For TEXT columns with external LOB files, QueryNode adds each unique LOB file's `total_bytes` (cumulative uncompressed Arrow buffer bytes recorded by the LOB writer) directly to the main data file's `column_uncompressed_sizes`. Under `REUSE_ALL` compaction, reused LOB files retain their full `total_bytes` (even when `valid_rows < total_rows`) until a `REWRITE_ALL` compaction rewrites them. All-inline TEXT columns without LOB files use the main data file size alone. Older manifests whose non-empty LOB files lack `total_bytes` (`total_rows > 0` and `total_bytes == 0`) fail closed for metered reads of that column. [Storage manifest format](https://github.com/milvus-io/milvus-storage/pull/871), [LOB total_bytes metadata](https://github.com/milvus-io/milvus-storage/pull/886)

DataCoord uses its existing per-field payload counters in segment metadata to estimate task memory, including external TEXT bodies. QueryView load requests omit those counters.

Growing recovery uses the same manifest bytes for the persisted rows. Inserts after that prefix contribute their in-memory logical payload and validity bits as rows become visible. The same rows can have a different measured size after recovery or sealed handoff. If a complete managed manifest proves a schema-evolved column was never stored and the schema can synthesize it, the persisted rows contribute zero bytes. A metered read fails if any planned column still lacks a known size, including when an older manifest has incomplete statistics.

Workers return their usage in the Query or Search response. Proxy combines completed worker contributions and the returned values, then reports once after the outer request succeeds. A failed or canceled request emits no usage. Empty results retain their planned usage. Each successful QueryIterator page is measured independently. Metered requests use Streaming Reduce when enabled, retaining unary batch reduction for retained-plan requery and percentile aggregation.

## Search

Search counts the original vector column and all planned predicate, grouping, aggregation, and sort columns in each selected segment. For each ANN or filter-only stage, the worker multiplies the planned column sizes by that stage's effective NQ. Filter-only stages include their predicates. Index sizes and hit counts do not enter the calculation.

Proxy adds successful read stages, including internal primary-key lookups and requery, to the same Search usage. A requery counts its own planned columns once per execution. Proxy adds the logical values in the final client response once and reports a single `bytes` value for the successful request. Retained requery obtains its own usage from workers using the original view and segment selections, scoped to the requery partitions.

## HybridSearch

Each sub-search follows the Search column rules using its own effective NQ. Proxy sums these contributions. A sub-search skipped during planning contributes zero. Proxy adds successful shared requery reads and the logical values in the final fused response, then reports one `bytes` value for the successful HybridSearch RPC. The legacy advanced Search entry uses the same accounting and retains its Search operation name.

## Delete by filter

The internal lookup counts the planned predicate columns for every selected segment, including when no rows match. A primary-key delete that can build its mutation directly has no query read. Internal lookup rows do not go to the client and contribute no returned-value bytes.

A successful metered Delete contributes lookup reads and the logical write bytes of its delete keys under `msg_type=delete`. A direct delete uses the supplied keys. A filter delete uses the keys from the completed lookup sent for deletion. No matches yield zero write bytes. INT64 keys count as eight bytes each, and VARCHAR keys count their UTF-8 bytes.

## Partial Upsert

The lookup counts the entire primary-key column in each selected segment. Proxy adds the logical bytes of all old fields returned by the internal Query, including any fields the request replaces. Zero matches contribute zero returned bytes. A `WriteCondition` also adds the whole source column used in the version comparison.

Proxy accumulates successful lookup stages across retries. On a successful metered Upsert, it records the lookup bytes under `msg_type=upsert`. Write bytes are the sum of the original request field values and the primary keys committed as deletes. Fields inherited from the lookup and generated values add no write bytes. A partial Upsert counts the original request payload once, and a channel retry adds delete bytes only when it commits.

## Full AutoID Upsert

The existence lookup counts the entire primary-key column in every selected segment, including lookups with zero matches. Proxy adds the lookup bytes to the successful Upsert's report. The delete part of `write_bytes` covers the keys selected for deletion by that lookup.

## Insert

Proxy measures the logical bytes of the client-supplied field values, including vectors and dynamic fields, before materializing the write. Generated IDs, field defaults, and function results add no write bytes. A successful metered Insert adds `write_bytes` to the write counter. The legacy reporter still receives its existing request-size and row-count inputs.

## Prometheus usage counters

Proxy publishes byte counters for successful metered requests. Both metrics carry `node_id`, `db_name`, and `msg_type`.

| Metric | Breakdown | Bytes |
| --- | --- | --- |
| `milvus_proxy_read_usage_bytes_total` | `read_type="query"` | Planned reads for Query, Search, and HybridSearch, including their internal query stages. Metered Delete and Upsert lookups also contribute here under their mutation's `msg_type`. |
| `milvus_proxy_read_usage_bytes_total` | `read_type="return"` | Logical values in the final Query, Search, or HybridSearch response, including returned element offsets. |
| `milvus_proxy_write_usage_bytes_total` | `msg_type="insert"`, `"upsert"`, or `"delete"` | The mutation's `write_bytes`. |

Collectors can aggregate counter increases over each billing interval. When installed, the dedicated reporter receives the combined read `bytes` and, for mutations, `write_bytes`. Its return value is recorded by `milvus_proxy_report_value`.
