# MEP: Query Post-Process Function Chain Integration

- **Created:** 2026-11-24
- **Status:** Implemented on the Query PostProcess branch
- **Component:** Proxy / Function Chain / PyUDF
- **Related Designs:**
  - [Function Chain API](20260624-function-chain-api.md)
  - [PyUDF FunctionChain Worker Pool](20260722-pyudf-function-chain.md)
  - [Hybrid Search Function Chain Integration](20260818-hybrid-search-function-chain.md)
  - [Segcore Grep / QueryScan Integration](20261008-segcore-grep-ripgrep-integration.md)
  - [Function Chain Row Selection](20261010-function-chain-row-selection.md)
  - [Query ORDER BY](20260203-query-orderby.md)
  - [Search Embedded Aggregation](20260413-search_embedded_agg.md)

## Summary

`FunctionChainStagePostProcess` (`post_process`) computes additional columns in Proxy over the final ordinary Query result page, after PK merge/check, pagination, and field metadata completion.

**The first release reads only data already returned by this Query.** It does not fetch hidden schema fields, extend dynamic-key selection, or require advance declarations from computed-column producers. The chain's external inputs are bound after `RetrieveResults` is available, using actual returned fields and the existing user output projection.

An ordinary Query supports the following behavior:

- At most one PostProcess chain per QueryRequest, coexisting with QueryScan.
- `map` and `sort` operate on the final page. Sorting preserves row count and reorders all returned columns together.
- Use `decay`, `num_combine`, `round_decimal`, `py_udf`, and `xgboost` in map expressions.
- Import only required inputs from `Ids`, `FieldsData`, and `ComputedResults`.
- Support dynamic-field aliases: `output_fields = ["id", "views"]` allows the chain to read `"views"`, internally projected from `$meta["views"]` with an explicit type hint.
- Export only `FunctionChain.output_columns`; append new computed columns without changing original Query output data.
- Reuse existing protobuf fields; no new client or component RPC fields.

## Motivation and Scope

Users need to enrich or calculate values from retrieved rows without moving that computation into QueryNode. Proxy-side post-processing reuses the Function Chain runtime and operates only on the final result page.

The input contract is deliberately limited: users request the ordinary fields needed by the chain through normal Query `output_fields`. Additional columns already present in `ComputedResults` can also be consumed, regardless of which upstream component or stage produced them.

For example, a chain reading `price` requires this Query to return `price`. If it does not, a nonempty result fails input binding rather than triggering an extra read. A returned input field remains part of the ordinary response; PostProcess does not hide it.

### Non-Goals

- Implicit schema-field fetching or dynamic-key retention beyond the user's Query projection.
- A registry or producer-specific branch for discovering computed-column schemas before execution.
- A generic output-projection framework or new shared expression validation rules.
- Row-changing operators (`limit`, `filter`, `group_by`, `merge`) or native `grep` within PostProcess.
- Overwriting collection schema fields or original computed response columns.
- PostProcess for count, aggregation, GROUP BY, ORDER BY, Query Iterator, Search, or HybridSearch.
- REST/SDK convenience builders; the existing protobuf remains the request contract.

## Public Contract

The existing protobuf already provides:

```proto
message FunctionChain {
  string name = 1;
  FunctionChainStage stage = 2;
  repeated FunctionChainOp ops = 3;
  repeated string output_columns = 4;
}

message QueryRequest {
  // ...
  repeated schema.FunctionChain function_chains = 17;
}
```

PostProcess uses the existing `FunctionChainStagePostProcess` enum. QueryScan and PostProcess exports appear as named `FieldData` with `FieldId = 0`. The response includes each returned export name in `QueryResults.output_fields` alongside the ordinary Query output names.

### Example: Returned Field and Dynamic Alias

The following logical JSON illustrates the target request, not SDK syntax. Assume `price` is a Float field and `views` is a dynamic key:

```json
{
  "collection_name": "articles",
  "expr": "id >= 0",
  "output_fields": ["id", "price", "views"],
  "limit": 20,
  "function_chains": [
    {
      "name": "post_score",
      "stage": "FunctionChainStagePostProcess",
      "ops": [
        {
          "op": "map",
          "outputs": ["raw_score"],
          "expr": {
            "name": "num_combine",
            "args": [
              {"column": {"name": "price"}},
              {"column": {"name": "views"}}
            ],
            "params": {"mode": "sum"}
          },
          "params": {"$input_data_types": [0, 5]}
        },
        {
          "op": "map",
          "outputs": ["final_score"],
          "expr": {
            "name": "round_decimal",
            "args": [{"column": {"name": "raw_score"}}],
            "params": {"decimal": 2}
          }
        }
      ],
      "output_columns": ["final_score"]
    }
  ]
}
```

A returned row might be represented internally as:

```text
Ids: [1]
FieldsData:
  id:    [1]
  price: [1.234]
  $meta: [{"views":100}]
```

For this nonempty page, the DataFrame contains `$id`, `$source_row`, `price`, and `views`. The internal `$source_row` records the original page position so the Proxy can reorder the response after a sort. The `views` column is projected from `$meta` as Int64, as requested by the type hint. After execution, `raw_score` is an intermediate; only `final_score` is exported. The client-visible row contains the original `id`, `price`, `views`, plus `final_score` (approximately 101.23, subject to Float32 representation).

For this page, `QueryResults.output_fields` contains `id`, `price`, `views` and `final_score`. The dynamic alias `views` stays visible even though its data travels in `$meta`. The intermediate `raw_score` stays private.

If `price` is omitted from the returned fields, the nonempty request fails binding. If `views` was requested but is absent in one row, its projected value is null under the existing JSON projection rules.

## Execution Boundary

```mermaid
flowchart LR
    QN[QueryNode / QueryView] --> RED[PK Merge/Check + Offset/Limit]
    RED --> COMP[complement_fields]
    COMP --> PP[post_process<br/>Bind Required Inputs<br/>Convert -> Execute -> Export]
    PP --> EMPTY[QueryPipeline.Execute<br/>Fill Empty Fields]
    EMPTY --> APPEND[Append ComputedResults to FieldsData]
    APPEND --> FORMAT[Existing Geometry/Struct/Time Formatting]
    FORMAT --> SIZE[QueryTask.PostExecute: Check Final QueryResults Size]
    SIZE --> RESP[QueryResults]
```

One pipeline node executes the entire chain. There is no PostProcess-specific remap or dynamic-key cleanup node.

- PostProcess sees only the final page; streaming chunks are collected through the existing path before this node runs.
- The current Proxy reducer checks cross-shard duplicate PKs and reports an integrity error. Timestamp-based version selection belongs to worker/delegator reduction.
- `complement_fields` supplies names/types/dynamic metadata and removes the internal Timestamp field.
- Timestamptz still uses its internal Int64-microsecond representation. Geometry, Struct, and time formatting run afterward.
- Map preserves alignment with original FieldsData, ComputedResults and ElementIndices. Those response objects remain available outside the execution DataFrame.

## Input Binding Semantics

### Two Phases

**Before Query execution:** validate chain structure, stage permissions, output declarations and existing constructor-level parameters. Preserve the owned Repr, including input names and type hints. Do not require every external input to resolve against collection schema.

**After Query execution:** bind the chain's required external inputs using the actual RetrieveResults and the existing user output projection. The binder does not know or enumerate computed-column producers.

Analyze ops in execution order. An input already produced by an earlier op is an intermediate, not an external read. Multiple uses of one external input share a materialized column; expression argument order and repeated arguments remain unchanged.

### Sources

| Input | Runtime source | Binding |
|---|---|---|
| `$id` | `RetrieveResults.Ids` | Reuse `importIDs`; read-only |
| Ordinary returned column | `FieldsData` | Resolve its returned name, use actual field identity/type and shared conversion |
| Returned computed column | `ComputedResults` | Resolve by name, retain computed origin and logical type; no physical fetch |
| Typed JSON path | A returned JSON root | Reuse JSON projection and explicit target-type hints |
| Bare dynamic alias, e.g. `views` | Dynamic key allowed by the projection | Materialize `$meta["views"]` under the alias `views`, with nulls for missing values |
| Earlier op output | The current chain's DataFrame | Produced during execution; do not import |

Only required columns are imported. Unused FieldsData and ComputedResults remain on the original result for normal response assembly.

A name shared by a returned ordinary column and a returned computed column is ambiguous when referenced. An explicitly projected dynamic alias also conflicts with a returned column of the same name. With full `$meta`, a returned ordinary or computed column takes precedence over a dynamic key of the same name on every page. An explicit path such as `$meta["views"]` selects the dynamic source.

Actual FieldData supplies ordinary/computed column types. The binder checks any supplied type hints against the chosen source and leaves expression-specific execution checks in the existing runtime. Do not infer a column type by sampling JSON values or execute a function during preparation.

### Dynamic Fields and Aliases

Query continues to perform its normal dynamic-field selection. PostProcess neither changes `plan.DynamicFields` nor retrieves additional keys.

```text
output_fields = ["id", "views"]
chain input   = "views", type hint Int64

Query result  = $meta: [{"views":100}, {"views":200}]
DataFrame     = views: [100, 200]
```

The binding reuses a JSON projection descriptor with a different logical name:

```go
ResolvedChainInput{
    LogicalName:   "views",
    SourceFieldID: metaFieldID,
    FieldName:     "$meta",
    DataType:      schemapb.DataType_JSON,
    NestedPath:    []string{"views"},
    DataTypeHint:  schemapb.DataType_Int64,
}
```

This descriptor is built from the returned data and projection context at runtime, not from a pre-query schema fetch plan.

- Explicitly requested dynamic keys establish aliases even when a key is absent in an individual row. Existing `userDynamicFields` and translated output information identify this visibility.
- With full dynamic output (`*` or `$meta`), a bare name without a matching returned column resolves to a dynamic key. This also applies to `["*", "views"]`. A typed alias yields null wherever the key is missing, even across an entire page. A misspelled key therefore yields nulls too. The type hint is required regardless of the page contents.
- `output_fields = ["profile"]` can supply a returned object for `$meta["profile"]["views"]`; the required top-level key must be included in the Query projection.
- A key excluded by the user projection is unavailable. Distinguish that from a requested key absent/null in one row, which follows existing nullable JSON projection semantics.
- JSON-path and dynamic-alias hints remain explicit: Bool, Int64, Double or VarChar. This naming convenience does not introduce automatic type inference or new expression types.
- The original `$meta` is retained in the response exactly as ordinary Query produced it. Only the needed projected columns enter the execution DataFrame.

### Example: Multiple Runtime Sources

```text
RetrieveResults:
  FieldsData:      id, price, $meta (views)
  ComputedResults: query_score, matches

PostProcess reads: views, query_score
DataFrame columns: $id, $source_row, views, query_score
```

`price` and `matches` are not imported but remain in the original response. `query_score` is an illustrative computed column from any upstream producer; no QueryScan-specific branch is needed to consume it. Current grep output `matches` is JSON/Binary: availability does not mean that numeric expressions can consume it directly.

## Operators and Expressions

| Category | Target support | Deferred/rejected |
|---|---|---|
| Operators | `map`, `sort` | `limit`, `filter`, `group_by`, `merge`, `grep` |
| Expressions | `decay`, `num_combine`, `round_decimal`, `py_udf`, `xgboost` | `rerank_model`, `boost_score`, unknown functions |

- `decay` takes one numeric column and returns Float32.
- [`num_combine`](20260624-function-chain-api.md#num_combine) combines numeric columns and finite numeric literals into a Float32 column. It requires at least one column and at least two arguments unless `min_value` or `max_value` is set.
- `round_decimal` takes Float32, returns Float32, and accepts decimal in `[0, 6]`. No automatic Float64 conversion is added.
- PyUDF output remains limited to the existing supported scalar types. PyUDF requires an enabled Proxy worker and a synced wheel. XGBoost requires a synced model resource and numeric features in model order.
- Preserve current static/runtime validation boundaries. Conditions checked only in Execute are not guaranteed to fail before querying or on empty results.

## Output Semantics

1. Keep ordinary Query `FieldsData` and original `ComputedResults`. Reading a column does not remove it from the response.
2. Only names in PostProcess `output_columns` are exported, in declared order. Each must be produced by an op in this chain; importing an upstream column does not automatically export it again.
3. Append new columns to original `ComputedResults`, then let `QueryPipeline.Execute` append the combined list to public `QueryResults.FieldsData` once. New columns use `FieldId = 0` and preserve logical type and validity.
4. Preserve ordinary Query output names, including dynamic projections, aggregate expressions and existing implicit primary key behavior. During Query response assembly, include each computed column present in `fields_data` exactly once in `output_fields`. Apply the same rule with or without a StructArray in the schema, including when the request omits the struct. Reconstruct requested struct subfields under their parent name.
5. Reject writes to system names and collection schema field names. Reject duplicate names within one op; cross-op intermediate overwrite remains allowed.
6. Exported names must not collide with existing returned ordinary/computed names or user-visible dynamic keys. Check statically known conflicts in preparation and actual runtime conflicts before executing expressions. Intermediates may shadow imported computed columns inside the private DataFrame without modifying the original response.
7. Require unique exported names and a nonblank chain name for nonempty exports. Exporting chains in the request must have distinct trimmed names. During planning, Proxy rejects any name declared in both QueryScan and PostProcess `output_columns` with error 1100, regardless of stage order or whether the query matches any rows.
8. A chain with empty `output_columns` binds its inputs and executes on nonempty pages. It exports zero computed columns.

For a Query requesting `id` and `label`, the following examples show the names in the response. The order of names in `output_fields` is unspecified.

| Returned QueryScan exports | Returned PostProcess exports | Response `output_fields` |
|---|---|---|
| None | None | `id`, `label` |
| `matches` | None | `id`, `label`, `matches` |
| None | `total` | `id`, `label`, `total` |
| `matches` | `total` | `id`, `label`, `matches`, `total` |

## Empty Results and Errors

For zero rows, perform the pre-query/static checks but skip runtime binding and expression execution. Preserve original empty Query fields/computed columns through existing response assembly; do not generate new PostProcess columns whose runtime output types are unknown. Include a computed name in `output_fields` only when the corresponding column is present in `fields_data`. A skipped PostProcess stage therefore adds no names on an empty page.

Without returned data or a producer output declaration, the system cannot reliably distinguish every misspelled input name from an unavailable empty computed column. This release does not promise to detect runtime-only missing-column, ambiguity or type errors on zero rows.

Error handling uses the existing merr conventions:

- Malformed request structure, unsupported stages/ops/query modes, static name conflicts, and runtime unavailable/ambiguous input selections are request errors.
- Known internal payload/type/validity contract violations detected by shared converters remain system errors. Malformed stored JSON encountered during projection retains `ErrDataIntegrity`.
- Existing expression constructor and execution error classifications remain unchanged. This integration does not repair shared Map wrapping or add general expression validators.
- Execution failures, cancellation and deadlines propagate with context; no node-level automatic retry or partial-success response is introduced.
- A failure during binding, execution or export fails the Query. Do not return success while silently omitting requested computed outputs.

## Implementation

`QueryTask.prepareQueryFunctionChains` forwards QueryScan to QueryNode and prepares PostProcess locally. Request order does not affect stage order. `PrepareQueryPostProcessChain` validates the request, checks output names against the schema and projection, and compiles the chain once. The resulting `QueryPostProcessPlan` owns the parsed `Repr`, compiled `Chain`, ordered `OutputColumns`, and `Projection`. Query field selection continues to follow the original request.

The optional `post_process` node runs after `complement_fields`. A zero-row page returns immediately, before runtime binding, PyUDF resource resolution, or XGBoost model loading. A nonempty page follows these steps:

1. `FromRetrieveResults(result, alloc, repr, proj)` builds the row identity columns and indexes the returned ordinary and computed fields by name. `bindRetrieveInputs` resolves the dependencies of the chain. When required, `projectRetrieveMeta` inspects dynamic keys and projects typed paths in one pass.
2. The compiled chain executes with column pruning and the requested exports as downstream requirements. An empty export list also permits sort-only chains.
3. `ExtractSourceRowIndices` reads the final row order. `MergeRetrievePostProcessResults` reuses the original row payloads for identity order or selects IDs, fields, earlier computed columns and element indices in the new order. It appends only the newly declared exports.
4. `QueryPipeline.Execute` fills empty fields and appends computed columns to public `FieldsData`. After Geometry, Struct and timestamp formatting, `QueryTask.PostExecute` checks the final response size only for queries with a PostProcess plan and a positive `QuotaConfig.MaxOutputSize`. Search requery skips this check because its result can include fields used only for sorting.

The node creates a `PostProcessOperator` child span and logs the row count and declared output count at debug level.

## Test coverage

- [Preparation tests](../../../internal/util/function/chain/post_process_plan_test.go) cover operator and expression validation, output-name conflicts and resource-backed expressions. [Routing tests](../../../internal/proxy/dql/query_function_chain_test.go) exercise stage combinations and unsupported Query modes.
- [Converter tests](../../../internal/util/function/chain/converter_test.go) cover required-input binding, typed JSON paths, dynamic aliases, computed columns, null handling and source-row tracking. [Row selection tests](../../../internal/util/queryutil/retrieve_row_selection_test.go) cover alignment of the original payload after selection.
- [Proxy pipeline tests](../../../internal/proxy/dql/query_post_process_test.go) cover pagination, sorting, empty exports, dynamic inputs, error precedence and final response size.
- [Python gRPC E2E tests](../../../tests/python_client/milvus_client/test_milvus_client_query_post_process.py) exercise the Query RPC against a running server, including QueryScan followed by PostProcess, dynamic projections, and multi-step scoring with decay, a real PyUDF worker and an XGBoost model. The scoring cases compare returned values with local predictions and check failure and recovery for incorrect UDF row counts and model feature counts.

## Follow-up Work

1. **Hidden input fetching:** If later required, revisit the existing Search dependency/projection and Query remap mechanisms as a separate feature. It is excluded from this release.
2. **Shared expression validation:** Improve static arity/weight-count checks and constructor error classification independently, with regressions for all stages.
3. **Additional Query modes and row-changing ops:** Extend page selection to filtering and grouping, including zero-row outputs.
4. **REST/SDK exposure:** Add supported user-facing builders.
5. **Additional expressions:** Evaluate rerank_model or other expressions without coupling runtime input binding to their producers.
