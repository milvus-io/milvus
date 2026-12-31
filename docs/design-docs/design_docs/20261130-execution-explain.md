# Execution Explain

## Overview

Execution Explain provides opt-in, runtime execution observability across `Search`, `HybridSearch`, `Query`, and RESTful v2 `get`. Rather than estimating what a query planner might do, it records what actually executed on each segment: the physical operator pipeline, per-predicate row funnels, which scalar indexes ran, normalized reasons when an index was not used, nanosecond-precision latency distributions, and optional per-segment breakdowns (`explain="detail"`).

It pairs closely with [Multiple Scalar Indexes per Field](20261130-multi-scalar-index-per-field.md), where multiple sibling indexes and query hints make runtime visibility essential, and complements [Static Plan Explain](20261015-static-plan-explain.md) by reporting execution facts from QueryNodes and StreamingNodes.

```text
Client Request (Search / HybridSearch / Query / REST v2 get)
        |  explain = "summary" | "detail", explain_format = "text" | "json"
        v
      Proxy
        |  set PlanOption.explain_level; tag user filter leaves with expr_id
        v
  QueryNode / StreamingNode (Segcore, per segment)
        |  ExplainRecorder captures physical operators, leaf index/fallback facts, ns timing
        |  (when ExplainLevelDetail, worker snapshots single-segment payload before folding)
        v
  Associative Merge (Worker -> ReduceStream -> Two-Stage Coordinator -> Proxy)
        |  HybridSearch deduplicates top-level segment union; Two-Stage pairs stage1 ops
        v
      Proxy
        |  resolve index_id -> index name (singleflight), build rows_in-sorted AST funnel
        v
Client Response (gRPC ExplainResult / REST v2 top-level explain)
```

## Motivation

When a filtered search or query runs slower than expected, users need concrete answers to basic questions: did the filter actually use the index, which sibling index won on a multi-index field, did a runtime guard or growing segment trigger a raw scan, was a branch short-circuited or served from cache, and was latency spent in evaluation or waiting on cold-storage prefetch?

Static plan inspection cannot answer these questions because index eligibility, cost guards (such as `FMINDEX` high-hit decline), cache hits, segment state (sealed vs. growing), and cold-storage I/O are only known at execution time on each segment. Execution Explain surfaces these runtime facts directly in the query response with zero overhead when disabled.

## Goals and Non-Goals

Goals:

- Zero overhead when explain is disabled.
- Record fact-based physical operator pipelines, scalar index attribution, normalized non-index reasons, and row/scan counts across `Search`, `HybridSearch`, `Query`, and RESTful v2 `get`.
- Measure per-operator and per-leaf execution and prefetch latencies in nanoseconds, rendering nanosecond stats in JSON and adaptive human-readable units in text.
- Merge per-segment explain payloads associatively across workers, stream reducers, `HybridSearch` sub-requests, and Two-Stage Search, and render a logical filter AST sorted as a pruning funnel.
- Support per-segment breakdowns (`explain="detail"`) with zero Segcore changes.

Non-goals:

- Static plan inspection without executing the query (covered separately by static plan explain).
- Automatic query plan tuning or cost-based rewriting based on explain telemetry.

## Public Interfaces and Usage

### Request and Response Contract

`Search`, `HybridSearch`, and `Query` accept explain options on gRPC and RESTful v2; RESTful v2 `get` also accepts them:

| Feature | gRPC (`SearchParams` / `QueryParams`) | RESTful v2 Top-Level Field | Accepted Values |
| --- | --- | --- | --- |
| Explain level | `explain` | `explain` (`string` or `bool`) | `""` / `"false"` (off), `"true"` / `"default"` / `"summary"`, `"detail"` |
| Explain format | `explain_format` | `explainFormat` (`string`) | `"text"` (default) or `"json"` |

On gRPC, both keys are accepted at top level or inside the `"params"` JSON blob. On RESTful v2, both are top-level fields, and specifying them in both top level and nested `searchParams` is rejected. On `HybridSearch`, `explain` and `explain_format` apply to the outer request only and are rejected on individual sub-requests. (This document specifies the complete Execution Explain design; latency timing and `explain="detail"` are enabled in the subsequent implementation stages.)

Example RESTful v2 search request with detailed text explain:

```json
// POST /v2/vectordb/entities/search
{
  "collectionName": "articles",
  "annsField": "embedding",
  "data": [[0.12, 0.34, 0.56, 0.78]],
  "limit": 10,
  "filter": "price < 100 and title like \"%vector%\"",
  "explain": "detail",
  "explainFormat": "text"
}
```

When explain is enabled, gRPC populates `ExplainResult{format, text}` on `SearchResults.explain` or `QueryResults.explain`, and RESTful v2 returns a top-level `explain` field (a string for `"text"` or a JSON object for `"json"`). In `"detail"` mode, text output includes both the aggregated pipeline summary and a slowest-first per-segment breakdown:

```text
query (segments=2 [sealed=1, growing=1], rows_total=60000)
  [op 0] filter (segments=2, rows: 60000 -> 38, time: avg=41.25ms, max=81ms, min=1.5ms, sum=82.5ms, prefetch_wait: avg=39.5ms, max=79ms, min=0ns, sum=79ms)
    and:
      expr: price in (-inf, 100) (segments=2, rows: 60000 -> 4200, idx_scan=50000, raw_scan=10000, eval: avg=350us, max=500us, min=200us, sum=700us)
        index idx_price_sort (sort): segments=1, rows: 50000 -> 3500, idx_scan=50000, raw_scan=0, eval=200us
        raw (growing): segments=1, rows: 10000 -> 700, idx_scan=0, raw_scan=10000, eval=500us
      expr: title contains "vector" (segments=2, rows: 4200 -> 38, idx_scan=50000, raw_scan=820, eval: avg=1.25ms, max=1.5ms, min=1ms, sum=2.5ms, prefetch: avg=40ms, max=80ms, min=0ns, sum=80ms)
        index idx_title_ngram (ngram): segments=1, rows: 3500 -> 30, idx_scan=50000, raw_scan=120, eval=1.5ms, prefetch=80ms
        raw (growing): segments=1, rows: 700 -> 8, idx_scan=0, raw_scan=700, eval=1ms
  [op 1] vector_search (segments=2, rows: 38 -> 18, time: avg=2.25ms, max=4ms, min=500us, sum=4.5ms)
  segments_detail (count=2):
    [segment 449102] sealed (rows_total=50000)
      [op 0] filter (segments=1, rows: 50000 -> 30, time=81ms, prefetch_wait=79ms)
        ...
      [op 1] vector_search (segments=1, rows: 30 -> 10, time=4ms)
    [segment 449103] growing (rows_total=10000)
      [op 0] filter (segments=1, rows: 10000 -> 8, time=1.5ms)
        ...
      [op 1] vector_search (segments=1, rows: 8 -> 8, time=500us)
```

## Request Control and Overhead

`PlanOption.explain_level` controls explain recording via a single enum: `ExplainLevelNone` (disabled), `ExplainLevelSummary`, and `ExplainLevelDetail`.

When disabled (`ExplainLevelNone`), Milvus assigns no leaf IDs, allocates no recorder, and attaches no explain payload. When enabled, QueryNode disables cross-request search task merging so concurrent callers never mix statistics, and internal Recall Evaluation reruns strip explain before re-executing.

## Fact-Based Recording and Decline Reasons

Proxy tags each user filter leaf in the plan with a request-unique `Expr.expr_id`. On each segment, Segcore records the physical operator pipeline (`filter`, `random_sample`, `mvcc`, `element_filter`, `vector_search`, `group_by`, `rescore`, `project`, `aggregation`, `order_by`, plus `stage1_filter` and `stage1_element_filter` for Two-Stage Search), aligned across segments by `(kind, ordinal)`.

Each filter leaf reports `segments`, `skipped_segments` (completely short-circuited leaves), `rows_in`, `rows_out`, `idx_scan`, `raw_scan`, `element_hits`, per-index usage (`index_name`, `family`, optional `path`), and normalized non-index reasons:

| Reason | Meaning |
| --- | --- |
| `no_index` | Sealed segment has no loaded index on the target |
| `growing` | Growing segment evaluated without an index |
| `unsupported_op` | Loaded index family does not support the operator |
| `unsupported_literal` | Operator is supported, but not for this literal (e.g., shorter than `NGRAM` `min_gram`) |
| `type_mismatch` | Predicate value type or JSON cast shape does not match the index |
| `path_uncovered` | Queried JSON path is not covered by any loaded JSON index on the segment |
| `unusable` | Index declined at runtime (cost guard, cannot refine candidates, or JSON int64 precision limit) |
| `cached` | Satisfied from the segment filter or leaf expression cache |
| `not_nullable` | Null check short-circuited on a non-nullable schema field |
| `constant_folded` | Predicate folded to a constant without touching storage or an index (e.g., empty JSON `IN []`, empty `json_contains`, or non-nullable type overflow) |

All counts come from runtime execution rather than estimates. Fused two-stage expressions (batched `LIKE` and `GIS` coarse-plus-refine) still attribute Phase 1 coarse scans (`idx_scan`) and Phase 2 candidate refinement (`rows_in`, `raw_scan`, `rows_out`) back to each original `expr_id`. Rescore boost sub-expressions are excluded from main filter explain.

### Index Hint Diagnostics (`hints`)

When a request passes `index_hints`, Explain attaches an ordered `hints` diagnostic block at the `query` level (or per `sub_search` for `HybridSearch`, and per `[segment <id>]` in `segments_detail`), omitted completely when no `index_hints` are supplied:

- **Proxy static ignore (`ignored_reason`)**: Hints discarded before plan dispatch report `unknown_index`, `vector_index`, `invisible_index`, `unreferenced`, or `lookup_failed`.
- **Segcore per-segment outcome (`used_segments` + `unused`)**: Dispatched hints are tracked individually in caller priority order across segments, reporting `used_segments` and `unused` counts across `growing`, `not_loaded`, `superseded` (a higher-priority hint on the same target already satisfied the leaf), `unsupported_op`, `unsupported_literal`, `type_mismatch`, `path_uncovered`, `unusable`, `cached`, `constant_folded`, `not_nullable`, and `skipped`. Two-Stage Search pairs Stage 1 filter outcomes with Stage 2 so Stage 2 whole-filter cache hits do not double-count sealed segments.

## Latency Timing

Segcore measures durations in nanoseconds and exports nanosecond accumulators `(count, sum_ns, min_ns, max_ns)`. Proxy renders `{sum_ns, min_ns, avg_ns, max_ns}` in JSON and formats text output with adaptive human-readable units (`ns`, `us`, `ms`, `s`, up to two decimals) under `time`, `prefetch_wait`, `eval`, and `prefetch`.

Operators report net execution `time` (attributing deferred vector work back to the vector operator) alongside `prefetch_wait` (operator wall time spent waiting on prefetch). Filter leaves separate `eval` time (subtracting foreground prefetch wait) from background `prefetch` time so users can tell whether a leaf is compute-bound or waiting on cold storage. If a mixed-version cluster merges segments with incomplete timing samples, Proxy omits timing rather than reporting skewed averages.

## Distributed Merge and AST Funnel Rendering

Per-segment `ExecutionExplain` messages merge associatively and commutatively across QueryNodes, StreamingNodes, reduce streams, Two-Stage Search coordinators, and Proxy.

For `HybridSearch`, temporary per-segment references travel through reduction so Proxy computes the exact deduplicated top-level segment union across sub-requests (even when sub-requests differ on `ignore_growing` or partitions), then strips the references before rendering. For Two-Stage Search, Stage 1 filter operators are renamed to `stage1_filter` and `stage1_element_filter` with zeroed segment totals (preventing double-counting) and paired onto surviving Stage 2 workers.

At final rendering, Proxy resolves `index_id` to index names once per request (reusing any hint lookup snapshot from the same request, otherwise using singleflight lookup, falling back to family/ID on error). It reconstructs the logical filter AST (`and`, `or`, `not`, `match_*`) and sorts commutative `and`/`or` children by `rows_in` descending (sinking fully skipped subtrees to the bottom) so the output reads naturally as a pruning funnel.

## Per-Segment Detail (`explain="detail"`)

`explain="detail"` emits per-segment operator pipelines alongside the aggregated summary across `Search`, `HybridSearch` (per sub-request), `Query`, and RESTful v2 `get`, with zero Segcore changes.

When `PlanOption.explain_level` is `ExplainLevelDetail`, workers snapshot each segment's single-segment `ExecutionExplain` before folding it into the aggregated group. Snapshots propagate and merge associatively across workers, reduce streams, `HybridSearch` sub-requests, and Two-Stage Search (joining Stage 1 and Stage 2 pipelines by `segment_id`). Proxy renders `segments_detail` reusing the same operator and condition schema, resolves all internal IDs to user-visible names, hides `node_id`, and sorts segments slowest-first by total operator execution time (tie-breaking on `rows_total` descending, then `segment_id` ascending).

## Compatibility and Upgrade

Execution Explain is pure read-path observability across Proxy, QueryNode, StreamingNode, and Segcore, introducing no DDL, WAL, metadata, or CDC replication changes.

All new protobuf fields (`PlanOption.explain_level`, `Expr.expr_id`, `ExplainResult`, `ExecutionExplain`) are optional and safely ignored by older nodes during rolling upgrades. When disabled, existing query and search paths carry zero additional work. In mixed-version clusters, incomplete timing accumulators are automatically suppressed so aggregated outputs never show distorted averages.

## Design Trade-Offs and Rejected Alternatives

- Fact-based runtime recording vs. plan-only estimates: plan-only explain cannot surface runtime cost-guard fallbacks, expression cache hits, short-circuited leaves, or cold-storage prefetch stalls, which are precisely what users investigate when a query is slow.
- Associative reduction vs. streaming raw per-segment records to Proxy by default: forwarding every segment's full tree to Proxy on every explain request scales poorly on large collections. Associative merging keeps default `explain="summary"` payloads compact across shards, while `explain="detail"` remains opt-in.
- Worker-side `explain="detail"` snapshotting vs. a Segcore detail mode: snapshotting single-segment payloads in Go workers before folding avoids duplicating aggregation logic in C++, guarantees identical schemas between summary and detail, and reuses the same associative merge and renderer.
