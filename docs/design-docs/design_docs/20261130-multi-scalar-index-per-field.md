# Multiple Scalar Indexes per Field

## Overview

Milvus previously allowed at most one index on a non-JSON scalar field, while JSON multi-path indexing lived in separate, special-cased code paths. This design allows any scalar field, and any canonical JSON path, to carry multiple distinct scalar indexes under one unified storage, loading, and selection model.

The feature consists of three parts across the control plane and query path:

1. Creation policy and load visibility control (`visible`): allow multiple distinct scalar indexes per target up to a configurable cap, with a hot-reloadable `visible` switch so indexes can stay unloaded (avoiding memory usage on QueryNodes) until needed.
2. Per-index loading and segment lifecycle: manage loaded scalar indexes by `(field_id, index_id)`, align raw-column skipping across Go and Segcore, and keep cold lazy slots unpinned during query planning.
3. Metadata-driven RBO selection, conjunction reordering, and query hints: pick the best index per predicate from static capability metadata alone, walk ranked candidates through lightweight runtime checks before falling back to raw data, and let callers override or verify index choice via `index_hints` and `index_hint_strict`.

Runtime observability for inspecting which index executed and why fallbacks occurred is covered in the companion [Execution Explain](20261130-execution-explain.md) design document.

```text
Control Plane (DDL)
  CreateIndex / AlterIndex(visible) / DropIndex
        |  validate canonical build key, per-target cap, multiScalarIndex.enable
        v
    DataCoord --> builds all indexes (including visible=false)
        |  publishes visible=true indexes to active LoadConfig
        v
  QueryCoord / QueryView --> rolls out per-(field_id, index_id) loads to QueryNodes

Query Path (DQL)
  Search / HybridSearch / Query
        |  parse index_hints & index_hint_strict
        v
      Proxy --> resolves hint names on demand & validates strict targets
        |
        v
   QueryNode / Segcore (per segment)
        |  1. Static capabilities (zero-I/O) --> eligibility gates & RBO ranking (hints first)
        |  2. Ordered candidate walk --> runtime guards --> RawData / JsonStats fallback
        |  3. Strict check on sealed segments carrying a hinted index
```

## Motivation

No single scalar index family accelerates every predicate on the same column. On a `VarChar` field, equality and `IN` favor `BITMAP` or `INVERTED`, ordered ranges favor `STL_SORT`, prefix queries favor `TRIE` or `STL_SORT`, and substring or regex `LIKE` patterns need `NGRAM` or `FMINDEX`. Previously, an application running mixed filters on one column had to optimize for one pattern and accept raw scans for the rest.

JSON fields face the same limit when combining a flat `JSON` index with typed path projections. Operators also need a way to create a replacement index with new build parameters (such as a different `min_gram` or `bitmap_cardinality_limit`) and control when it loads into memory before dropping the old one, instead of dropping first and leaving an unindexed window.

## Goals and Non-Goals

Goals:

- Support multiple distinct scalar indexes per scalar field or per `(field_id, json_path)` target, bounded by a configurable cap.
- Control whether a scalar index is loaded into memory via `visible`, with hot updates on loaded collections without releasing them.
- Select indexes and reorder `AND`/`OR` conjunctions from static capability metadata alone, with zero remote I/O during planning.
- Provide best-effort and strict query-time index hints across gRPC and RESTful v2 APIs.
- Keep existing single-index workflows, rolling upgrades, and CDC replication working safely.

Non-goals:

- Multiple vector indexes per field. Vector fields remain single-index, and `visible` must be `true` or omitted (default `true`).
- A statistics-driven cost-based optimizer across indexes.

## Public Interfaces and Usage

### Creating Scalar Indexes and Controlling Load Visibility

Scalar `CreateIndex` and `AlterIndex` accept `visible` (`"true"` or `"false"`, default `"true"`). An explicit `index_name` is required whenever the derived default name is already taken.

Setting `visible="false"` lets an index build in the background without occupying memory on loaded collections. When ready to load and serve it, flip `visible` to `"true"` without releasing the collection:

```json
// POST /v2/vectordb/indexes/create
{
  "collectionName": "articles",
  "indexParams": [
    {
      "fieldName": "title",
      "indexName": "idx_title_ngram",
      "indexType": "NGRAM",
      "params": { "min_gram": 2, "max_gram": 4, "visible": "false" }
    }
  ]
}

// POST /v2/vectordb/indexes/alter_properties (load into memory on demand)
{
  "collectionName": "articles",
  "indexName": "idx_title_ngram",
  "properties": { "visible": "true" }
}
```

### Query-Time Index Hints

`Search`, `HybridSearch`, and `Query` accept index hint options on both gRPC and RESTful v2:

| Feature | gRPC (`SearchParams` / `QueryParams`) | RESTful v2 Top-Level Field | Accepted Values |
| --- | --- | --- | --- |
| Hint list | `index_hints` (JSON string array) | `indexHints` (`string[]`) | Priority-ordered scalar index names |
| Hint strictness | `index_hint_strict` | `indexHintStrict` (`bool`) | `"false"` (best-effort, default) or `"true"` (strict) |

Index hint options must be passed at the top level of the request (placing them inside nested search/rerank parameter blobs is rejected so misplaced hints are never silently ignored).

Example search request with a strict hint:

```json
// POST /v2/vectordb/entities/search
{
  "collectionName": "articles",
  "annsField": "embedding",
  "data": [[0.12, 0.34, 0.56, 0.78]],
  "limit": 10,
  "filter": "price < 100 and title like \"%vector%\"",
  "indexHints": ["idx_title_ngram"],
  "indexHintStrict": true
}
```

## Creation Policy, Naming, and Visibility

### Target Scope and Cap

Scalar index limits apply per logical target: `field_id` for ordinary scalar fields, and `(field_id, json_path)` (canonicalized as an RFC 6901 JSON Pointer) for JSON fields. Each target can hold up to `dataCoord.index.multiScalarIndex.maxNumPerField` distinct scalar indexes (default `10`). Vector fields remain strictly single-index, and `visible` must be `true` or omitted (default `true`).

### Canonical Build Key and Duplicate Detection

Two definitions represent the same index if they would build the same physical artifact. Before admitting a scalar index, DataCoord normalizes it into a canonical build key covering the canonical index type, normalized build parameters (with type defaults filled in), and JSON path/cast shape, while excluding mutable runtime properties (`visible`, `warmup`, `mmap.enabled`, etc.).

Creating a second index with the same canonical build key under a different name on the same target is rejected. Distinct build parameters on the same target, such as two `NGRAM` indexes with different gram windows or two JSON indexes with different cast shapes, coexist normally. Retrying `CreateIndex` with the same name and build key stays idempotent; omitting `visible` on retry preserves the stored value, while passing the opposite `visible` value is rejected and points to `AlterIndex`.

### Naming and Single-Index Compatibility

Index names are unique across the collection. Existing single-index workflows that omit `index_name` remain supported without auto-numbering:

- `CreateIndex` derives a default name from the field name (plus `json_path` for JSON), rejects on collision asking for an explicit `index_name`, and returns the resolved index name on success (including idempotent replays) so callers can address or wait on the exact index.
- gRPC `DropIndex`, `GetIndexState`, and `GetIndexBuildProgress` resolve by `field_name` (including JSON/dynamic path notation) when a single index matches, and fail with `ErrIndexDuplicate` if multiple indexes match.
- `AlterIndex` and RESTful v2 index APIs that address an existing index (drop, alter, describe) always require an explicit `index_name` (while index creation keeps `indexName` optional).
- `DescribeIndex` returns indexes in deterministic `(field_id, index_id)` order and filters accurately by `field_name` (including exact and descendant JSON paths).

### Hot-Reloadable `visible`

`visible` is hot-reloadable: an `AlterIndex` changing only `visible` is allowed on a loaded collection without releasing it. Modifying any non-hot-reloadable property still requires releasing the collection first.

## Load Path and Segment Lifecycle

### Building vs. Loading Control

`visible=false` is a load control switch on the query side, primarily preventing an index from occupying QueryNode memory resources when it is not needed. DataCoord still builds hidden indexes on flushed and compacted segments so flipping `visible` to `true` loads ready artifacts rather than triggering a full rebuild. The trade-off is that a compacted segment waits for all of its indexes (hidden ones included) before entering the DataView, while its parent segments continue serving queries.

QueryView and active collection load configs include only `visible=true` indexes. Committing `AlterIndex` publishes updated index metadata to active load configs through the same path as `CreateIndex` and `DropIndex`, rolling shard views out asynchronously without `ReleaseCollection` or `LoadCollection`.

### Unified Raw-Column Skipping Policy

Go resource estimation and Segcore share one rule for skipping a field's raw column on sealed segments. A field skips loading its raw column only when it is not the primary key, carries a single visible index that provides raw data, is not configured to keep raw data, and (on StorageV3) is a vector field. Whenever a field carries two or more visible indexes, its raw column is always loaded and kept resident, so raw-data ownership never depends on a single sibling index and fallback scans always have a source.

### Per-Index Identity and Reopen Lifecycle

Segcore keys loaded scalar indexes and in-memory cache slots by `(field_id, index_id)` rather than `field_id`, unifying ordinary scalar and JSON path index management. During segment reopen, scalar indexes are added and dropped individually by `(field_id, index_id)`, while in-place replacement stays vector-only. Reopen applies drops before evaluating field-data reloads, so adding or un-hiding a second visible index, or removing or hiding a raw-data-bearing index, reloads the raw column in the same reopen pass whenever raw-column skipping no longer applies. Field-level scalar index state is cleared only when the last sibling index is removed.

### Cold Lazy Slots and Static Capabilities

User scalar indexes on sorted `INT64` primary keys register as cold lazy slots (zero resident memory and zero remote I/O until explicitly opened), because normal queries use the built-in sorted primary-key fast path. `VARCHAR` primary keys still load scalar indexes such as `NGRAM`, `FMINDEX`, or `BITMAP` for `LIKE` and other filters.

At registration time, Segcore records static capability metadata per slot: index family, supported reader operations, canonical JSON path and cast shape, build parameters used in ranking (such as `NGRAM` gram bounds and `FMINDEX` sampling/block parameters), and raw-data availability. Query planning reads only this static record, leaving cold lazy slots unpinned and skipping unrelated JSON path slots without I/O.

## Index Selection and Conjunction Reordering

Each filter leaf selects its index per segment in two steps: a zero-I/O rule-based (RBO) metadata pass that filters and ranks candidates, followed by an ordered walk through lightweight runtime checks.

### Pre-Pin Eligibility Gates

Selection matches an expression's requirements against each slot's static capabilities without pinning payloads, casting readers, or probing by exception:

1. Path and nested domain: non-JSON predicates require an empty path; JSON predicates require an exact canonical `json_path` match. Element-level predicates on `StructArray` sub-fields require a nested index, whereas document-level null checks reject nested indexes.
2. Operator and reader capability: the index must support the required predicate, pattern, null, JSON-path, spatial, text, or value-lookup operation. Whole-array equality excludes `BITMAP` pre-pin so a sibling `INVERTED` index can win, and reverse value lookup excludes indexes without cheap lookup (such as `BITMAP` without an offset cache). `PatternMatch` evaluates all pattern-capable families in one unified pass.
3. Candidate refinement: two-phase indexes (`NGRAM`, and `FMINDEX` on general `LIKE`/regex) are excluded when the caller cannot refine candidates against raw data (such as growing segments, missing raw data, or offset-input evaluation).
4. Value type, JSON cast shape, and static bounds: value types and scalar-vs-array JSON cast shapes must match, and `NGRAM` indexes with recorded `min_gram` filter out too-short literals before pinning, keeping cold `NGRAM` slots unpinned and picking cleanly among multiple `NGRAM` indexes.

### Deterministic RBO Ranking

Eligible candidates sort descending by `(exact_rank, family_priority, param_rank)` (omitting `exact_rank` for `PatternMatch`), with ties broken by ascending index ID.

Every reader class defines a strict total order across compatible index families:

| Operator / Reader Class | Family Priority (Highest to Lowest) |
| --- | --- |
| Equality, `IN`, `NOT IN`, `contains` | `BITMAP` > `INVERTED` > `STL_SORT` > `TRIE` (`marisa`) |
| Ordered range (`>`, `>=`, `<`, `<=`) | `STL_SORT` > `INVERTED` > `BITMAP` > `TRIE` (`marisa`) |
| `PrefixMatch` | `STL_SORT` > `TRIE` (`marisa`) > `INVERTED` > `FMINDEX` > `BITMAP` > `NGRAM` |
| `InnerMatch` / `PostfixMatch` | `FMINDEX` > `NGRAM` > `STL_SORT` > `BITMAP` > `TRIE` (`marisa`) |
| General `LIKE` / `RegexMatch` (two-phase) | `NGRAM` > `FMINDEX` > `STL_SORT` > `INVERTED` (`LIKE` only) > `BITMAP` > `TRIE` (`marisa`) |
| Cheap reverse value lookup (`ValueLookup`) | `STL_SORT` > `BITMAP` (offset cache) > `TRIE` (`marisa`) |
| Null check (`IS NULL` / `IS NOT NULL`) | `BITMAP` > `STL_SORT` > `INVERTED` > `FMINDEX` > `NGRAM` > `RTREE` > `TRIE` (`marisa`) |
| JSON path existence (`EXISTS`) | `BITMAP` > `STL_SORT` > `TRIE` (`marisa`) > `INVERTED` > `NGRAM` |
| `TextMatch` / `Spatial` | `TEXT` for text match; `RTREE` for spatial |

The family order reflects each structure's access cost: bitmaps and inverted indexes answer equality directly, sorted indexes answer ranges and prefixes via binary search, suffix/n-gram indexes handle substrings without scanning every distinct dictionary term, and lightweight in-memory validity bitmaps answer null and JSON-existence checks faster than heavier disk-backed or trie readers.

When multiple indexes of the same family coexist with different build parameters, `param_rank` breaks ties using static metadata without I/O:

- For `NGRAM`, an index whose `[min_gram, max_gram]` covers an `InnerMatch` literal as a single exact gram (avoiding candidate refinement) ranks first, followed by larger `max_gram` and then larger `min_gram` (fewer false-positive candidates).
- For `FMINDEX`, finer suffix-array sampling (smaller `fm_sa_sample_rate`) ranks first, followed by smaller `fm_block_bytes` (lower lookup decode overhead).

### Ordered Candidate Walk and Fallbacks

Expressions walk their ranked candidates once, pinning each and checking runtime guards that static metadata cannot decide, such as `FMINDEX`'s count-first cost check on high-hit substrings/suffixes, legacy `NGRAM` artifacts without stored `min_gram`, or JSON indexes whose segment path map lacks the queried path. When a candidate declines, execution immediately tries the next ranked sibling (for example, falling from `FMINDEX` to `NGRAM`) before falling back to raw data or `JsonStats`.

### Conjunction Reordering

`AND`/`OR` child reordering shares the same expression-requirement check over zero-I/O static capabilities instead of the old coarse "field has any index" check. Predicates on a field carrying only an incompatible index (such as `==` on an `NGRAM`-only column) are no longer falsely promoted; single-phase exact pattern lookups (`PrefixMatch` on `TRIE`/`STL_SORT`, anchored `FMINDEX`) promote ahead of unindexed `VARCHAR` scans; two-phase `LIKE` predicates stay grouped for batch fusion; and cold lazy slots stay unpinned.

`GetEvalOrder` gives each predicate its place, roughly from fast to slow. Most of the slow ones read only the rows that are left, so they gain from running late. `NOT` and nested groups count as their slowest predicate and follow the others of its kind. Apart from that, predicates of the same kind keep the order they come in.

| Order | Predicates | All rows | 0.1% left |
| --- | --- | --- | --- |
| 1 | `==`, `!=`, `IN`, contains, `exists` and `IS NULL` with an index or on the primary key; `MATCH_*` if its condition is one of these | 0 to 0.4 ms, `TRIE` 1.8 ms | same |
| 2 | numbers, `BOOL`, `TIMESTAMPTZ`, `IS NULL` without an index | 0.2 to 0.7 ms | same |
| 3 | ranges and prefix `LIKE` with an index, geometry with an `RTREE` index (its exact check runs last if an AND can split it) | 0 to 2.3 ms | same |
| 3 | `IN` on numbers without an index | 0.4 to 3.3 ms | 0.1 to 1 ms |
| 4 | `VARCHAR` | 1.5 to 7 ms | 1.7 ms |
| 5 | JSON shredding, except `LIKE`, contains and arithmetic | 0.1 to 6 ms | same |
| 6 | `text_match`, `phrase_match` | 0 to 11 ms | 0 to 0.3 ms |
| 7 | arrays, `MATCH_*`, `bloom_match`, `roaring_match` | 7 to 23 ms, `array_length` 0.3 ms | 0.1 to 5 ms |
| 7 | contains on shredded JSON | 36 to 100 ms | same |
| 8 | JSON without index or shredding, arithmetic on JSON | 50 to 100 ms | 3 ms |
| 9 | `LIKE` and regular expressions | 9 ms for 15 characters, 37 ms for 60, 650 ms for 1000 | 2 ms |
| 9 | `LIKE` on shredded JSON | 10 ms for 14 characters | same |
| 10 | `TIMESTAMPTZ` with an interval | 120 ms on Linux | same |
| 10 | exact geometry checks | 110 to 1900 ms | not measured |

The times are for one million rows in memory on an Apple M4 Pro. The last two rows count only the calendar calls and the geometry library, the calendar calls on x86-64. A comparison of two columns counts like one on a column of their type. Predicates of `element_filter` are placed by the type of the elements; those inside `MATCH_*` or `NOT` keep their order.

## Query-Time Index Hints

Automatic RBO selection is deterministic but does not model per-collection data skew. Hints let callers prioritize specific scalar indexes, and strict mode turns "the hint did not run" into an explicit failure instead of a silent fallback.

### Request Rules and `HybridSearch` Inheritance

`index_hints` lists scalar index names in priority order (deduplicated keeping first-seen order), and `index_hint_strict` defaults to `false`. Two invalid combinations fail up front: `index_hint_strict=true` with empty `index_hints`, and combining `index_hints` with `iterative_filter` or `in_filter` (since both evaluate rows during vector traversal rather than running full-segment scalar index plans; automatic `in_filter` strategies also defer to pre-filtering whenever `index_hints` are present).

On `HybridSearch`, outer `index_hints` and `index_hint_strict` act as defaults for all sub-requests. A sub-request may override either independently; passing `index_hints: []` opts out of outer hints and clears inherited strictness unless that sub-request sets `index_hint_strict` explicitly. Under strict mode, a sub-request's own hints must appear in its own filter, while inherited outer hints are checked against the union of filters across strict-inheriting sub-requests. Outer hint names are always validated even if every sub-request overrides them.

### Proxy Resolution and Best-Effort vs. Strict Semantics

Requests without `index_hints` incur zero index metadata lookup. When hints are present, Proxy resolves names to `(field_id, index_id)` on demand per collection via singleflight:

| Condition | Best-Effort (`index_hint_strict=false`) | Strict (`index_hint_strict=true`) |
| --- | --- | --- |
| Unknown name, vector index, or `visible=false` | Logs warning and skips the hint | Fails at Proxy with `ErrParameterInvalid` |
| Hinted `(field_id, json_path)` target absent from compiled filter AST | Ignored; normal execution proceeds | Fails at Proxy before shard dispatch |
| Target touched only by `TextMatch` or row-scan `ValueLookup` | Normal operator execution | Fails on sealed segments carrying the hinted index |
| Hinted index loaded on sealed segment but declined by gates or runtime guard | Falls back to normal ranking and sibling indexes | Fails on that segment with the most specific decline reason |
| Growing, empty, small unindexed segment, or segment without hinted index loaded | Normal execution | Passes through cleanly without error |

### Segcore Priority, Strict Enforcement, Isolation, and Caching

The compiled plan carries ordered `(field_id, index_id)` hints and `index_hint_strict` on `PlanOption`. Segcore prepends hint priority ahead of automatic RBO ranking so eligible hinted indexes beat unhinted siblings in caller order, while still passing every eligibility and runtime gate.

Built-in sorted primary-key lookups stay active unless a hint targets the PK field; even then, if the hinted index declines, execution falls back to the built-in PK index rather than opening an unhinted sibling scalar index. Conjunction reordering honors hint order (for example, hinting `NGRAM` ahead of `FMINDEX` keeps the leaf in the two-phase `LIKE` tier), and `StructArray` element filters stay out of offset mode when a leaf uses a hinted nested index.

Strict enforcement runs per sealed segment that has loaded a hinted index: if any filter expression targets that `(field_id, json_path)` and none consumed a hinted index for it, the query fails with `ErrParameterInvalid` and the most specific decline reason. Passing unloaded, growing, empty, and small unindexed segments through keeps strict mode usable on collections taking live writes.

System-injected predicates (Entity TTL, `$namespace_id`) and rescore boost filters are isolated from user hints and strict checks. Whole-filter cache keys incorporate `index_hints` and `index_hint_strict`; leaf-level cache keys stay shared across hinted and unhinted queries, isolating by `index_id` only for JSON indexes with a `JSON_CAST_FUNCTION` (such as `STRING_TO_DOUBLE`), where cast semantics change which rows match.

## Configuration, Compatibility, Upgrade, and Replication

### Configuration

| Config | Default | Purpose |
| --- | --- | --- |
| `dataCoord.index.multiScalarIndex.enable` | `false` | Manual switch enabling multi-scalar creation and snapshot restore (`false` by default). |
| `dataCoord.index.multiScalarIndex.maxNumPerField` | `10` | Maximum distinct scalar indexes per `field_id` or `(field_id, json_path)` target. |

### Upgrade, Snapshot Restore, and Replication

Multi-scalar creation and snapshot restore are gated by `dataCoord.index.multiScalarIndex.enable` (`false` by default). All new protobuf fields (`PlanOption` hint fields) are optional and safely ignored by older nodes. Existing single-index workflows keep their query results unchanged, with two intentional read-path changes: reverse value lookups read raw columns instead of a `BITMAP` index without an offset cache, and conjunction reordering checks each field's static index capabilities per segment rather than a coarse "has any index" flag.

Snapshot restore validates restored indexes with the same creation rules and switch locally (unreplicable). Under CDC replication, `CreateIndex`, `AlterIndex`, and `DropIndex` validate on the primary before WAL broadcast, and secondary clusters replay the WAL messages to build and load physical indexes locally so `visible` transitions apply consistently across clusters.

## Design Trade-Offs and Rejected Alternatives

- Building hidden indexes eagerly vs. pausing builds until visible: skipping builds while `visible=false` would decouple hidden indexes from compaction, but flipping `visible` to `true` would trigger a full rebuild. Building eagerly keeps `visible` purely a load/memory control switch, accepting that a stalled hidden build can delay a compacted segment while parent segments continue serving.
- Keeping raw columns for two or more indexes vs. delegating to one sibling: delegating raw data to one sibling ties raw-data availability to that index's lifecycle across drops and visibility flips. Keeping the raw column whenever multiple visible indexes coexist aligns Go estimation with Segcore and matches StorageV3.
- Hints reorder candidates vs. forcing an index: bypassing eligibility gates could produce wrong results. Reordering eligible candidates and using `index_hint_strict=true` to surface misses keeps execution sound.
- Per-segment strict checks vs. collection-wide failure: failing whenever a growing, empty, or small unindexed segment lacks the hinted index would break strict mode under live writes. Checking only sealed segments that have loaded the hinted index catches real issues without false failures.
