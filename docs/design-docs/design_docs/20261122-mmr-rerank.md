# Maximal Marginal Relevance (MMR) reranking

Created 2026-11-22 by @xiaofan-luan. Draft for the Milvus Proxy.
[Issue #55852](https://github.com/milvus-io/milvus/issues/55852) ·
[Implementation #55854](https://github.com/milvus-io/milvus/pull/55854)

## Goal

A search for ten passages can return ten near-duplicates from different
documents. Maximal Marginal Relevance (MMR) balances relevance to the query
with similarity to results already selected. Running it in Proxy lets
applications diversify after hybrid fusion without transferring every
candidate vector to the client.

For each query, take the best `W = candidate_size` candidates. Start with the
highest-ranked row. For each subsequent position select the remaining row
that maximizes

```text
lambda * relevance(row) - (1 - lambda) * max(similarity(row, selected))
```

For a pair of documents `a` and `b`, each field compares its own vectors.
The fields can have different dimensions, encodings and metrics. Convert
each similarity to [0,1] before combining it with the other fields.

```text
similarity(a, b) = sum_f normalized_weight[f] * similarity_f(a[f], b[f])
redundancy(a)    = max_{b in selected} similarity(a, b)
```

Compute the weighted sum for **each pair** before finding the maximum.
For example, suppose the dense and sparse similarities to two selected
rows are (1, 0) and (0, 1). With equal weights, each row is 0.5 similar to
the candidate. Taking independent maxima would give 1, even though no
single selected row matches the candidate on both fields.

Break ties by higher relevance, then earlier position in the upstream order.
For FunctionScore, decay and model rerankers order equal scores by primary
key before MMR takes the window, just as they do when used alone.
Return rows in selection order with their original search or fusion scores.
The scores can therefore be non-monotonic. Similar rows remain eligible for
later positions. There is no similarity threshold or implicit deduplication
by primary key.

## Request API

### FunctionScore

For ordinary Search, pass a Rerank function with `reranker=mmr`. Omitting
the input field uses the ANN field. To diversify results using several
fields, supply their names in order.

For HybridSearch, place both fusion and MMR in the top-level
`functionScore.functions` list. The following request for
`POST /v2/vectordb/entities/hybrid_search` uses two filtered ANN routes
and combines semantic and lexical similarity in the diversity term.

```json
{
  "collectionName": "mmr_demo",
  "search": [
    {"annsField": "dense", "data": [[1, 0]], "filter": "tenant == 7", "params": {"metric_type": "COSINE"}},
    {"annsField": "sparse", "data": [{"1": 1, "2": 1}], "filter": "tenant == 7", "params": {"metric_type": "IP"}}
  ],
  "functionScore": {
    "functions": [
      {"name": "fuse", "type": "Rerank", "params": {"reranker": "rrf", "k": 60}},
      {
        "name": "diverse",
        "type": "Rerank",
        "inputFieldNames": ["dense", "sparse"],
        "params": {"reranker": "mmr", "weights": [0.3, 0.7], "lambda": 0.2, "candidate_size": 4}
      }
    ]
  },
  "limit": 2,
  "outputFields": ["tenant"],
  "consistencyLevel": "Strong"
}
```

| Parameter | Default | Meaning |
|---|---|---|
| `input_field_names` | ANN field for ordinary Search | One or more distinct stored vector fields, including BM25 function outputs. Required for HybridSearch. |
| `weights` | Equal weights | One finite, non-negative number per vector field with a positive finite sum. Weights are divided by their sum. A zero-weight field is excluded from diversity reads and comparisons. |
| `lambda` | `0.5` | Range `[0,1]`. At 1 preserve relevance order. At 0 maximize diversity after the first pick. |
| `candidate_size` | `min(maxCandidateSize, max(100, 3 * limit))` | Fixed number of candidates to consider per query, at least the requested page size. |
| `similarity` | COSINE for BM25 outputs, otherwise each field's ANN or index metric | Optional shared metric name or an array in input field order, such as `["COSINE", "IP"]`. |

MMR weights refer to fields. Fusion weights refer to ANN routes. For
example, an application may retrieve by dense embedding and BM25, then
diversify using two other stored embeddings. Changing RRF weights changes
the fused ranking. Changing MMR weights changes how selection penalizes
redundant results within the fused window.

In gRPC FunctionScore, the values of array-valued parameters are JSON
strings in the existing key-value pairs. REST takes native JSON arrays.
Apply a mandatory scalar filter to every route, since the fused candidates
can come from any route.

MMR can run alone or follow one Proxy reranker such as RRF, weighted fusion,
decay or model reranking. QueryNode applies boost functions separately.
Proxy plans scalar inputs for the upstream stage and deferred vector reads
for MMR. When `functionScore` is present, the legacy REST
`rerank.strategy` does not add another fusion step.

With one ANN stream and no upstream Proxy reranker, MMR consumes the
reduced search result directly. With multiple streams and no explicit fusion
function, keep the best score for each physical hit. Lower distances win for
L2 and higher scores win for IP or COSINE. Mixed directions follow the merge
operator's direction conversion. An explicit numeric `max` merge retains its
existing meaning. A preceding RRF or weighted operator retains its own
fusion semantics. Rounding runs after page selection.

### Diversifying BM25 results

Suppose a BM25 function takes `text` and writes the sparse field `tf`.
The following request to `POST /v2/vectordb/entities/search` uses BM25
to rank matches for “quartz”. MMR keeps the best match, then selects the
least similar document among the remaining three. The response preserves
each selected row's original BM25 score.

```json
{
  "collectionName": "lexical_demo",
  "annsField": "tf",
  "data": ["quartz"],
  "filter": "id < 5",
  "searchParams": {"metric_type": "BM25"},
  "functionScore": {
    "functions": [
      {"name": "diversify", "type": "Rerank", "params": {"reranker": "mmr", "candidate_size": 4, "lambda": 0}}
    ]
  },
  "limit": 2,
  "consistencyLevel": "Strong"
}
```

Each document's stored term frequencies (TF) cover all its terms,
including words outside the query. MMR compares these counts by COSINE
by default. Explicit `IP` uses the dot product of the counts. BM25 is a
query-to-document relevance metric and is invalid as a `similarity`
override. MMR needs no additional embedding, tokenization or IDF lookup.

For example, consider four documents of equal length ranked `[1,2,3,4]`.
Rows 1 and 2 contain only quartz and ruby, with counts (4,4) and (3,5).
Row 3 contains two occurrences of quartz and six of jade. Row 4 contains
quartz once and seven distinct new terms. The cosine similarities to row 1
are approximately 0.970, 0.224 and 0.250. The first page returns `[1,3]`.
With `offset=2`, the second returns `[4,2]`. Using IP changes the first page
to `[1,4]`.

For RRF followed by MMR over both semantic and lexical content, use
`inputFieldNames: ["dense", "tf"]` in FunctionScore or
`inputs: ["dense", "tf"]` in FunctionChains. The TF column is an internal
input. Explicitly requesting it in `output_fields` remains invalid, and
`*` omits it.

### FunctionChains

The L2 `mmr` operator consumes an ordered list of stored vector fields.
It selects rows and produces no new columns. The equivalent hybrid chain
uses the following `functionChains` array in place of `functionScore`.

```json
[
  {
    "stage": "FunctionChainStageL2Rerank",
    "ops": [
      {"op": "merge", "params": {"strategy": "rrf", "k": 60}},
      {
        "op": "mmr",
        "inputs": ["dense", "sparse"],
        "params": {"weights": [0.3, 0.7], "similarity": ["COSINE", "IP"], "candidate_size": 4, "lambda": 0.2}
      }
    ]
  }
]
```

Hybrid chains begin with one merge. The MMR operator defaults to
`candidate_size=min(100, maxCandidateSize)` and `lambda=0.5`. Proxy resolves
each metric by field name. For gRPC FunctionChains, use typed arrays in
`FunctionParamValue` for `weights` and per-field `similarity`. An optional
`score_descending` overrides the direction inferred from the input metric,
merge or score-producing expression. The optional MMR parameter `limit`
caps the rows available to subsequent operators. A separate `limit`
operator controls paging. When it is absent, Proxy appends the request's
limit and offset after the chain. An explicit limit operator overrides both
request values. For example, a chain with a four-row MMR window and a final
limit of two can run with an SDK's default request limit of ten.

One MMR stage is allowed per request. Search iterators, search aggregation,
grouping and `order_by` cannot be combined with MMR.

## Paging

Each request resolves and validates its window before ANN retrieval. If
`maxCandidateSize` changes while that request runs, the rerank stage still
uses the window approved for retrieval. Each page starts from rank zero.
`offset` only selects a page in the resulting order. The user receives
positions `[offset, offset + limit)` clipped to the available rows. A page
crossing the end is short. A page starting beyond it is empty.

- Ordinary Search sets QueryNode top-k to `W` and reduces with offset zero.
- HybridSearch keeps an explicit top-k on each sub-request. Missing top-k
  defaults to `W` for MMR. The fused window contains at most `W` rows, even
  when individual routes return more. Small explicit route limits may leave
  fewer than `W` distinct hits.
- Both APIs disable automatic top-k reduction for MMR. Other hybrid
  searches retain the existing fallback of `limit + offset`.

For example, with two identical routes, `W=4`, page size 2 and `lambda=0.2`,
the candidate order `[1,2,3,4]` can become `[1,3,4,2]` after RRF and MMR.
If each route retrieved only two hits on page one, ID 3 would be absent
and the first page would return `[1,2]`. Expanding the routes on page two
would then return `[4,2]`. Keeping the routes fixed yields `[1,3]` followed
by `[4,2]`.

Clients should keep query parameters, route limits and the window fixed
between requests. An explicit `candidate_size` avoids relying on the
current default across requests. Paging assumes unchanged data and ANN results. Each
request has its own QueryView snapshot. This API does not pin a snapshot
across independent requests.

## Physical rows and vector reads

1. QueryNode returns the scalar inputs needed by upstream operators and the
   physical hit locations. Proxy carries query boundaries, segment IDs and
   row offsets through reduction, fusion and selection.
2. Once the ranking is known, MMR takes the best `W` positions for each
   query. Proxy binds those positions to the original search sources and
   requests the active vector fields together through `ReadHitsOnView`.
   In a batch with both visible and empty pages, the empty pages can require
   only variable-width fields for cost accounting. Fetch those rows in a
   separate batch to avoid reading unused fixed-width vectors.
   The reader groups physical locations by worker and segment across
   queries. Proxy restores candidate order and matches the returned columns
   by field ID. No additional round trip is needed per vector field.
3. The final projection reads only the requested page, including any static
   or dynamic fields needed for highlighting. A user who requested the
   vector field receives it in the same order as the other output columns.

This preserves the winning physical record across duplicate inserts. Two
routes matching the same physical row can contribute to one score. Two
different physical rows with the same PK may both appear. An expired view
returns a view or load-state error. A fresh lookup by PK could silently
return another version of the record.

The internal vector representation is Arrow Binary with a stored field
schema. Fixed-width vectors borrow read-only bytes. Sparse rows carry their
encoded entries and embedding lists carry contiguous element bytes.
Nullable payloads can be dense or compacted. Empty inputs retain the field
schema, including dimension and element type. Ordinary Retrieve,
PostProcess and computed columns keep their existing type rules.

### Reading stored term frequencies

Growing segments already hold the TF rows. On sealed segments a BM25
posting index can answer searches without reconstructing document vectors.
Under the default loading policy, indexed fields retain enough metadata
to read the stored TF column on demand. Storage V1 builds a cache slot
from binlog row counts with warmup disabled. Storage V2 defers opening the
binlogs. Storage V3 projects the field from its column group. The first
physical hit read loads the required chunks through the chunk cache.
Ordinary indexed BM25 searches continue to use the posting index. Unindexed
segments retain the field data needed for search.

The candidate window bounds the number of rows sent to Proxy. A cold read
can fetch larger chunks or grouped files from storage. Storage V2 can read
a Parquet footer during both chunk planning and data access. Cache residency
and the distribution of hits across segments determine the I/O cost.
QueryNode charges reader metadata at load time. Capacity planning includes the
potential cache footprint of TF rows, even for workloads that only use
BM25 search.

The default policy keeps indexed TF rows cold even with
`warmup.vectorField=sync`. If
`queryNode.segcore.tieredStorage.rejectRemoteVectorOutput` is enabled,
an MMR request that needs uncached TF rows fails. Setting
`queryNode.preferFieldDataWhenIndexHasRawData=true` allows the usual field
warmup policy to apply on load. This setting also retains field data for
other indexed vectors and can increase memory or disk use.

## Score scales

An explicit similarity override takes precedence. Otherwise BM25 outputs
use COSINE and other fields use their matching ANN metric when available.
Only unresolved fields require a shared request-local `ListIndexes` lookup.
The chain validates metric compatibility for each active field even on an
empty result.

| Metric | Candidate similarity in [0,1] |
|---|---|
| COSINE | `(1 + cosine) / 2` |
| IP | `0.5 + atan(dot) / pi` |
| L2 | `1 - 2 * atan(squared_distance) / pi` |
| JACCARD | `1 - distance` |
| HAMMING | `1 - distance / dim` |

Dense float, Float16, BFloat16 and Int8 support COSINE, IP and L2. Binary
supports JACCARD and HAMMING. Sparse supports IP and COSINE. Embedding lists
use symmetric MaxSim. Map each element pair to similarity first, take the
mean of the row maxima and the mean of the column maxima, then average the
two means. Bare `MAX_SIM` uses COSINE. A null vector or empty list contributes
zero for that field. Other fields retain their configured weights so a
single missing value cannot amplify a different similarity signal.

FunctionScore uses metric normalization for an unmodified single-route
score when the searched field has positive weight. For BM25 it uses
`2 * atan(score) / pi` for relevance. For HAMMING the normalization uses
the dimension of the searched field. For boosted,
fused, rewritten or cross-field scores and FunctionChains, normalize inside
the fixed window. A QueryNode boost changes the scale of the scores but
preserves the metric's sort direction. Larger-is-better uses
`(score - min) / (max - min)`, smaller-is-better uses
`(max - score) / (max - min)`. Equal scores receive relevance 1.

## Execution cost

Greedy selection is prefix-stable. When a limit immediately follows MMR,
compute only the prefix it can consume, respecting any smaller MMR emission
limit. A subsequent sort or filter can require the entire window. The
algorithm tracks each candidate's maximum similarity and the number of
selected rows already examined. The maximum can only increase, so the
current marginal score is an upper bound. Pause comparisons when that
bound cannot win, including tie-breaking. Resume from the saved position
in the next round. This preserves the exact greedy order.

For `k` selections and `F` active fields the upper bound is `O(k * W * F)`
field comparisons with `O(W)` greedy selection state per query. Decoded
vectors use storage proportional to the active window payload. A single
active field takes the direct similarity path. Dense COSINE normalizes
each vector once.
Symmetric MaxSim evaluates both directions in one traversal and stores
maxima for the shorter list. Cancellation is checked during window
processing, selection and list traversal.

| Configuration | Default | Scope |
|---|---|---|
| `function.rerank.mmr.maxCandidateSize` | `1024` | Maximum per-query window |
| `function.rerank.mmr.maxSimilarityOps` | `1000000000` | Estimated work across all queries in a request |

At `lambda=1`, MMR validates the fields and ranks by the upstream score,
breaking ties by input order. No page needs a diversity vector read or a
similarity budget charge. Candidate and result limits still apply.

For `lambda<1` and `n` actual candidates let `pairs = n * (n - 1) / 2`.
The work estimate uses the full window on every page and sums the cost
of all positive-weight fields across all queries. A small positive weight
costs the same computation as a large one.

- Fixed-width vectors charge `pairs * dim` before fetching vectors. No
  diversity vector read is needed for a singleton, a one-item prefix
  or a page beyond the window.
- Sparse vectors, including BM25 TF rows, charge
  `pairs + (n - 1) * sum(nnz)`. Lists charge
  `2 * dim * sum(length_i * length_j)` over unordered candidate pairs.
  The reader still fetches these variable-width windows to measure cost,
  even on a one-item first page or a page beyond the window.
  A list field with no element pairs contributes zero. Selection can
  still use the other active fields.

Search top-k limits apply to the actual ANN requests. The hybrid result
window limit applies to `W`. When enabled, `proxy.maxResultEntries` checks
ordinary `nq * W`, each hybrid route and the reachable fused upper bound
`nq * min(W, sum(route_topk))`. With one 2048-dimensional dense query,
`W=988` fits the default work budget and `W=989` exceeds it.

## Compatibility and verification

MMR is an opt-in read operation. The protobuf, storage, WAL and CDC formats
remain unchanged. A server without the operator rejects the unknown reranker.
Existing collections with persisted TF rows need no data rewrite or index
rebuild. Upgrade the serving QueryNodes and Proxy before using BM25 outputs
for MMR so indexed segments have the deferred TF reader.

Regression coverage includes fixed and explicit per-route limits, deep
offsets, empty first and all-empty routes, raw L2 and rewritten scores,
duplicate inserts, element indices, highlighting, mixed vector encodings,
independent fusion and diversity weights, field order, aggregate work
limits, cancellation and exact ordering against a full greedy reference.
`BenchmarkMMR` measures input conversion, selection and column pruning in
memory. RPC and QueryNode costs require separate measurements.

## References

- Carbonell and Goldstein, “The Use of MMR, Diversity-Based Reranking for
  Reordering Documents and Producing Summaries”, SIGIR 1998.
- [Function chain API](20260624-function-chain-api.md)
- [Hybrid search function chain](20260818-hybrid-search-function-chain.md)
- [Row selection](20261010-function-chain-row-selection.md)
- [Search hit materialization](qviews/query/search_hit_materialization.md)
