# MEP: Vector field aggregation for search results

- **Created:** 2026-12-18
- **Author(s):** @AyushKashyapII
- **Status:** Draft
- **Component:** Proxy | SDK | milvus-proto
- **Related Issues:** #54559
- **Released:** TBD

## Summary

Adds vector metrics to search aggregation: `sum(vec)`, `avg(vec)` and a weighted `avg(vec, weight)`. The proxy computes them per bucket from the vectors of the final search hits, after the cross-shard reduce. This is phase 1 of #54559. Push-down for query and range search, `spread`, and `cov`/`pca` are later phases with their own design updates.

## Motivation

Milvus can aggregate scalar fields, but not vector fields. To get the centroid of a set of hits, a user has to download `hits × dim` floats and compute it with numpy. Typical uses from #54559:

- RAG: the score-weighted centroid of the top hits, used to search again (query expansion), or a per-topic centroid for routing.
- Voice: the centroid of the voices most similar to a seed, as a stable blended timbre.
- Image generation: the centroid of the reference images of a style or character, as a conditioning embedding.

Computing the result in the proxy returns `buckets × dim` floats instead of `hits × dim`.

## Scope

**In phase 1:**

- `sum(vec)`, `avg(vec)` and weighted `avg(vec, weight=_score | <scalar field>)` as search aggregation metrics.
- Input types FLOAT_VECTOR, FLOAT16_VECTOR, BFLOAT16_VECTOR and INT8_VECTOR. Accumulation in float64, output float32.
- They combine with the existing bucket keys and scalar metrics, such as `count(*)`, and are returned per `nq`.

**Later phases (own design updates):**

2. Query push-down (`avg(vec)` with `group_by_fields`) in segcore, plus `spread(vec)`.
3. Range search.
4. `cov(vec)` / `pca(vec, k)`.

**Out of scope for every phase (follow-ups in #54559):** using an aggregate as the input of the next search, k-means, materialized aggregate collections. BINARY and SPARSE vectors are not supported.

### Why the work is split into phases

The phases differ in where the computation runs, so each one changes a different part of Milvus and carries different risks:

| Phase | Functions | Where it runs | Why it is a separate step |
|---|---|---|---|
| 1 | `sum`, `avg`, weighted `avg` over top-k hits | Proxy (Go), after the reduce | The hits are already at the proxy: at most a few hundred vectors per `nq`. No segcore change and no QueryNode version dependency. |
| 2 | query `group_by` + `spread` | Segments (segcore, C++), merged in the delegator and the proxy | A query can match millions of rows, too many vectors to send to the proxy. Each segment folds its rows into a mergeable partial state (Σv, n, M2), so only `groups × dim` values travel. |
| 3 | range search | Segments, like phase 2 | The result when `limit` truncates a range search is not decided yet (#54559). |
| 4 | `cov` / `pca` | Segments, merged at the proxy | A d×d state per group (32 MB at dim 2048) needs memory caps, SYRK accumulation, a matrix return format and an eigendecomposition at the proxy. |

Phase 1 is useful on its own, and phases 2–4 build on its proto and SDK changes. Each later phase is a separate PR, so a problem in one does not block the others.

## Public Interfaces

### Request

Vector metrics use the existing search aggregation metric spec, so no new request parameter is needed in phase 1:

```python
client.search(
    collection_name="docs", data=[q], anns_field="vec",
    filter="lang == 'en'",
    group_by=GroupBy(
        fields=["topic"], size=10,
        metrics={
            "n":        {"count": "*"},
            "centroid": {"avg": "vec"},
        },
    ),
)
```

`MetricAggSpec` today carries only `op` and `field_name`. Phase 1 adds a weight field to it in milvus-proto (name to be decided, e.g. `weight_field`, accepting `_score` or a numeric scalar field).

### Response

A metric value is a `schemapb.MetricValue`, a oneof of `int_val`, `double_val`, `string_val` and `bool_val`. A vector has no slot. Phase 1 adds a float vector variant in milvus-proto, for example:

```proto
message FloatVectorValue { repeated float data = 1; }
// in MetricValue.value:
FloatVectorValue float_vector_val = 5;
```

Old clients see a `MetricValue` with no value they recognize and do not fail. `serializeAggMetrics` in the proxy maps a `[]float32` result to the new variant; it currently has no case for it. The SDKs need to read it. `cov` (a later phase) can reuse the same variant as a flattened d×d array.

## Design Details

### Where the computation runs

top-k aggregation runs in the proxy after the reduce, in `internal/proxy/search_agg`. Aggregating each segment's local top-k would be wrong: the union of local top-k sets is not the global top-k. The proxy already computes scalar metrics this way, over the reduced `SearchResultData`, so vector metrics reuse the same bucket loop (`computeLevel` → `updateMetrics` → `finalizeMetrics`).

Search aggregation requires at least 1 group-by field per level (`group_by level has no fields`). So phase 1 does not cover "the average of all top-k hits" without grouping. See Open Questions.

### Validation: search only, before the search runs

A vector metric must be accepted for search aggregation only. The type check `agg.ValidateAggFieldType` is shared:

| Caller | Path |
|---|---|
| `search_agg/context_builder.go` (`buildMetricPlan`) | search aggregation |
| `agg.NewAggregate` ← `proxy/dql/util_dql.go` | query aggregation (segcore) |
| `agg/percentile.go` (reuses the `sum` type list) | percentile |

Adding vector types to that shared list would let query and percentile requests through the proxy. Segcore's aggregate factories have no vector case, so those requests would fail late on the QueryNodes with `UnexpectedError` (e.g. `SumAggregate.cpp`, `default:` branch) instead of an early parameter error.

So `type_check.go` stays unchanged. `buildMetricPlan` gets a branch for vector source fields that builds the new vector aggregate. BINARY and SPARSE vectors, and ops other than `sum`/`avg` on a vector field, return `ParameterInvalid` while the request is parsed.

### Fetching the hit vectors

Metric source fields reach the proxy through `ExtraOutputFieldIDs`, which the search task adds to `OutputFieldsId` so the fields come back in `fields_data`. Scalars arrive with the search result.

Vectors are different. The search task gets vectors (and TEXT) by requery: a second fetch by primary key for the final hits (comment in `estimateResultSize`, `task_search.go`). A search with aggregation sets `needRequery = false` (`task_search.go`, `if t.aggCtx != nil`). So a vector metric field would most likely arrive empty or not at all.

Phase 1 therefore enables requery when any metric source field is a vector, and fetches those fields for the reduced hits before the aggregate operator runs. This also matches the issue's plan to "fetch the hit vectors through the existing output-field path". The exact effect of the current `needRequery = false` on vector fields has not been confirmed by a run yet; the first implementation step is a test that shows it.

The vector fields fetched only for a metric are not returned to the user unless they are also in `output_fields`.

### The vector aggregate

The existing `sum` cannot be reused:

- `getData` returns one row of a FLOAT_VECTOR as a `[]float32` slice, and FLOAT16 / BFLOAT16 / INT8 rows as `[]byte`.
- `AccumulateFieldValue` stores the first value as is and returns `unsupported type: []float32` on the second row. A bucket with a single hit would pass by accident.
- Storing the first slice as is would alias the hit's vector in `fields_data`. Adding into it in place would corrupt that vector, and a user who also asked for `output_fields=["vec"]` would get a wrong vector back.

The new aggregate keeps its own state per bucket:

| Metric | State | Final value |
|---|---|---|
| `sum(vec)` | `[]float64` Σv | Σv as float32 |
| `avg(vec)` | `[]float64` Σv, `int64` n | Σv / n as float32 |
| weighted `avg` | `[]float64` Σw·v, `float64` Σw | Σw·v / Σw as float32 |

Each row is converted to float64 when it is added, so the state never shares memory with `fields_data`. FLOAT16 and BFLOAT16 rows are decoded with the existing `typeutil` helpers (`Float16BytesToFloat32Vector`, `BFloat16BytesToFloat32Vector`), INT8 rows are widened. A row whose dimension differs from the state is an internal error.

### NULL and empty buckets

NULL vectors (nullable vector fields) are skipped, as scalar metrics skip NULL. A bucket with no non-NULL vector returns NULL, which `serializeAggMetrics` drops, as for scalar `avg`. It never returns a zero vector: a zero vector is a real point and cannot be told apart from a real sum of 0.

### Weighted avg and the score direction

`weight=_score` should give closer hits more weight. Whether a larger score means closer depends on the metric: true for IP, COSINE and BM25, false for L2. The proxy has this as `LargerIsBetter = rewritten || metric.PositivelyRelated(metricType)` (`newSearchScoreInfo` in `search_pipeline.go`).

Rules:

- `weight=_score` is accepted only when larger scores mean closer. Using L2 distances as weights would pull the centroid towards the farthest hits.
- A negative weight, or Σw = 0 in a bucket, is an error. IP scores can be negative.
- No transform from distance to weight (such as `1/(1+d)`) is invented. Users who need one can store their own weights in a scalar field and use `weight=<field>`.

When the check runs: `rewritten` comes from the request (`QueryNodeChainsWriteScore` on the function chains). The metric type is often not in the request; it appears to be resolved from the index on the QueryNodes and read from the result chunks (`task_search.go`, `chunk.GetMetricType()`). So the proxy checks early when the metric type is known from the request, and the aggregate operator checks again with the final `LargerIsBetter`. Both return `ParameterInvalid`, since the request itself is unsupported, even when it is detected after the search.

### Precision

Inputs convert to float64 before accumulation and the result converts to float32. For `avg` over normalized embeddings the float32 output dominates the error.

## Compatibility, Deprecation, and Migration Plan

- No persisted state.
- Existing aggregates and their wire format are unchanged.
- The new `MetricValue` variant and the `MetricAggSpec` weight field are additive protobuf fields. An old SDK sees a metric value it does not recognize.
- The computation runs in the proxy only, so a rolling upgrade has no QueryNode version dependency in phase 1.

## Test Plan

- **Go unit, vector aggregate:** sum and avg against a reference over buckets of 1, 2 and many rows (a 1-row bucket alone hides the second-row failure); FLOAT, FLOAT16, BFLOAT16 and INT8 input; NULL rows; an all-NULL bucket; a dimension mismatch.
- **Go unit, aliasing:** after aggregation, the hit vectors in `fields_data` are unchanged, and `output_fields=["vec"]` returns the original vectors.
- **Go unit, validation:** a vector metric is accepted for search; query `avg(vec)` and `percentile_cont(vec, p)` still fail in the proxy with the same parameter error as before; BINARY / SPARSE and `min`/`max` on a vector are rejected.
- **Go unit, serialization:** `serializeAggMetrics` writes the new variant and drops NULL.
- **Requery:** a search with only `avg(vec)` (the vector not in `output_fields`) fetches the vectors; also with hybrid search.
- **E2E (Python):** grouped search results compared with numpy (`mean` per group of the returned hits' vectors) for each input type, with `count(*)` in the same request, nq > 1, and a growing plus a sealed segment.
- **Weighted avg:** weights with IP and COSINE against numpy `average(..., weights=)`; L2 with `_score` rejected early when the metric is in the request, and late when it comes from the index; negative weights and Σw = 0.

## Rejected Alternatives

- **Add vector types to the shared `ValidateAggFieldType` list.** Query and percentile would accept vector fields and fail late in segcore with the wrong error class.
- **Reuse `AccumulateFieldValue` / `FieldValue` for vectors.** It handles one scalar per slot and aliases the first value.
- **Aggregate each segment's local top-k and merge.** The union of local top-k sets is not the global top-k.
- **Encode the vector into `string_val`.** It needs a private encoding in every SDK and cannot be told apart from a real string metric.
- **Turn distances into weights with a fixed formula.** Any formula is arbitrary, and the user cannot explain the result.

## Open Questions

1. **Ungrouped top-k.** Search aggregation needs at least 1 group-by field, so "the centroid of my top-k hits" without grouping cannot be expressed. Options: allow a level with no fields as one global bucket, or a separate parameter. Which is preferred?
2. **API form.** The issue sketches `aggregations=[...]` and `aggregation_only`. This draft reuses `GroupBy.metrics` and its bucket response. Is that the preferred direction, or should search get the `aggregations` form?
3. **Which hits.** Search aggregation metrics are computed over the hits in the reduced result (the candidate pool derived from `size` / `search_size`), not over a plain `limit`. Is that the intended population for vector metrics?
4. **Requery cost.** Enabling requery for vector metric fields adds a fetch of `hits × dim` values inside the cluster. Is a cap on `hits × dim` for vector metrics needed in phase 1?
5. **Range search truncated by `limit`.** Fall back to the top-k path or return an error? Deferred to the range search phase.

## References

- Issue #54559: vector field aggregation.
- `docs/design-docs/design_docs/20260413-search_embedded_agg.md`: search embedded aggregation.
- `docs/design-docs/design_docs/20261027-variance-aggregates.md` and #54765: mergeable aggregate state.
