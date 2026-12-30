# Function chains

`functionchain` mirrors PyMilvus's `pymilvus.function_chain` builders and wire
format. Go builders defer validation to `ProtoMessage()` or the SDK option's
`Request()` / `HybridRequest()` method; these return errors instead of panicking.

```go
import (
    fc "github.com/milvus-io/milvus/client/v3/functionchain"
    "github.com/milvus-io/milvus/client/v3/milvusclient"
)

chain := fc.NewFunctionChain(fc.L2Rerank).
    Map("freshness", fc.Decay(fc.Col("published_at"), "exp", 1700000000, 86400)).
    Map("$score", fc.NumCombine(fc.Col("$score"), fc.Col("freshness")).
        WithParam("mode", "weighted").WithParam("weights", []float64{0.7, 0.3})).
    SortBy(fc.Col("$score"), true, fc.Col("$id")).
    Limit(10)
option := milvusclient.NewSearchOption("docs", 100, vectors).WithFunctionChains(chain)
results, err := client.Search(ctx, option)
```

| PyMilvus | Go |
| --- | --- |
| `FunctionChain(stage, name, output_columns=...)` | `NewFunctionChain(stage).WithName(name).WithOutputColumns(...)` |
| `col(name)` | `Col(name)` |
| `FunctionChainExpr(name, args, params)` | `NewExpr(name, args...).WithParam(key, value)` |
| `FunctionChainOp(...)` | `Op{...}` and `chain.Append(op)` |
| `.map(output, expr)` | `.Map(output, expr)` |
| `.sort(by)` | `.Sort(by)` (descending) |
| `.sort(by, desc, tie_break_col)` | `.SortBy(by, desc, tieBreak)` (`nil` omits tie-break) |
| `.limit(n, offset=0)` | `.Limit(n)` or `.Limit(n, offset)` |
| `.merge(strategy, ...)` | `.Merge(strategy, MergeOptions{...})` |
| `.grep(field, arguments=..., output="matches")` | `.Grep(field, arguments)` or `.Grep(field, arguments, output)` |
| `fn.num_combine`, `fn.decay`, `fn.round_decimal` | `NumCombine`, `Decay`, `RoundDecimal` |
| `FunctionChainExpr("boost_score", params={"weight": 2.0})` | `BoostScore(2.0)` (L0 only) |
| `fn.xgboost`, `fn.rerank_model` | `XGBoost`, `RerankModel` |
| `function_chains=chain` or a list | `.WithFunctionChains(chain, ...)` |
| `client.grep(...)` | `client.Grep(ctx, NewGrepOption(...))` |

`WithParam` supplies helper options such as numeric combination mode/weights,
XGBoost output mode, and rerank provider parameters. `NewExpr` and `Op` allow
custom server functions and operations. Literal arguments and parameters support
booleans, signed integers, unsigned integers within int64 range, floats, strings,
`[]byte`, slices/arrays and string-keyed maps. Strings are literals; use `Col` for
field references. Nil literals and cyclic parameter structures are rejected.

## Combining numeric values

`fc.NumCombine` accepts column references, signed integer literals, and finite
floating-point literals. Include at least one column. A single column is valid
when you set `min_value` or `max_value`. The Go helper defaults to `sum`.

This L2 chain bounds a quality signal, blends it with a freshness signal,
and uses a fallback score when neither signal is available.

```go
chain := fc.NewFunctionChain(fc.L2Rerank).
    Map("quality", fc.NumCombine(fc.Col("raw_quality")).
        WithParam("min_value", 0.0).WithParam("max_value", 1.0)).
    Map("blend", fc.NumCombine(fc.Col("quality"), fc.Col("freshness")).
        WithParam("mode", "weighted_avg").
        WithParam("weights", []float64{3, 1}).
        WithParam("null_policy", "skip").
        WithParam("max_value", 0.9)).
    Map("$score", fc.NumCombine(fc.Col("blend"), 0.5).WithParam("mode", "first")).
    SortBy(fc.Col("$score"), true, fc.Col("$id"))
```

With `skip`, a missing signal drops out along with its weight. If only
`freshness` is available, the blend equals that value capped at 0.9.
If no positive weight remains, `weighted_avg` returns NULL. The final
`first` skips NULLs by default, so it substitutes 0.5 while preserving
a valid score of zero. Other modes default to `propagate`.

See the [`num_combine` reference](../../docs/design-docs/design_docs/20260624-function-chain-api.md#num_combine)
for all modes, weight constraints, and NULL policies.

## Hybrid search

For a top-level chain, use one `L2Rerank` chain with exactly one `Merge`
as its first operation. The SDK can serialize additional stages, but the
server rejects unsupported stages, duplicate stages and misplaced operators.
Use `Merge("rrf")` (default k=60), `Merge("weighted", MergeOptions{Weights: ...})`,
or server-supported max/sum/avg merging. The latter strategies default
`norm_score` to true. `MergeOptions.K` and `NormScore` are pointers so explicit
zero/false overrides remain distinct from omitted options.

Each `AnnRequest` may use `WithFunctionScore` for legacy Boost **or**
`WithFunctionChains` for L0/L1 chains. Each stage can occur once per ANN
request. The following example uses the `entity` package from
`github.com/milvus-io/milvus/client/v3/entity` and a shared `[]entity.Vector`
named `vectors`. The first ANN request uses a template in legacy Boost.
The second uses a literal filter in an L0 chain.

```go
legacyBoost := entity.NewFunctionScore().AddFunction(
    entity.NewFunction().WithName("vip").WithType(entity.FunctionTypeRerank).
        WithParam("reranker", "boost").WithParam("weight", 2).
        WithParam("filter", "category == {tier}"),
)
a := milvusclient.NewAnnRequest("vector", 20, vectors...).
    WithTemplateParam("tier", "vip").WithFunctionScore(legacyBoost)

chain := fc.NewFunctionChain(fc.L0Rerank).
    Map("bonus", fc.BoostScore(3).WithParam("filter", `category == "new"`)).
    Map("$score", fc.NumCombine(fc.Col("$score"), fc.Col("bonus")).
        WithParam("mode", "multiply").WithParam("null_policy", "skip"))
b := milvusclient.NewAnnRequest("vector", 20, vectors...).WithFunctionChains(chain)
merge := fc.NewFunctionChain(fc.L2Rerank).Merge("rrf")
option := milvusclient.NewHybridSearchOption("docs", 10, a, b).WithFunctionChains(merge)
```

A top-level `WithFunctionScore` excludes chains at both levels. A top-level
Boost applies to all ANN requests, so it also excludes per-request Boost.
A top-level merge chain also excludes `WithReranker` on the hybrid request.

## Grep

```go
option := milvusclient.NewGrepOption("docs", "content", "-i -e 'timeout'").
    WithFilter("id > 0").WithOutputFields("id").WithLimit(20).WithOffset(0)
results, err := client.Grep(ctx, option)
// results.GetColumn("matches") is a JSON column of matching-line details.
```

The JSON column contains one result object per selected input:

| Arguments | Result |
|---|---|
| Default | `{"items":[...]}` containing matching and requested context lines |
| `-o` / `--only-matching` | `{"items":[...]}` emitting one item per occurrence (without trailing LF) while keeping requested context lines |
| `-M COUNT` / `--max-columns COUNT` | Omits `text` and `starts`/`ends` for detail items exceeding `COUNT` bytes (`0` disables the cap) |
| `-c` / `--count` | `{"count":N}` for matching lines, or occurrences when combined with `-o` |
| `-l` / `--files-with-matches` | `{}` indicating that the selected input matches |

Each details item contains `type` (`match` or `context`), `text` (original line
including its line terminator, an individual occurrence without trailing LF
under `-o`, or `""` when omitted by `-M`), `line_number`, `absolute_offset`,
and paired `starts`/`ends` arrays of half-open byte spans relative to `text`.
Context and omitted items have empty span arrays. Nonmatching inputs are omitted
in every mode; `{}` is a successful existence result, not a missing value.

Count mode counts each matching line once (or each occurrence when `-o` is also
set) and ignores `-M` and context windows. With a positive `-m M`, matching
stops after processing the Mth matching line (so `-c` is capped at M, while
`-c -o` can exceed M). A capped count does not indicate whether additional
matching lines exist; no completeness flag is returned.
A final `-m 0` selects no inputs. When both
`-c` and `-l` are present, existence mode wins regardless of argument order.
Consumers should tolerate additional JSON keys. For element-level queries,
the payload describes the document text and may repeat across selected elements;
do not sum repeated count objects as independent document counts.

For filter-only grep, use a QueryScan chain without output columns:
`NewQueryOption("docs").WithFunctionChains(fc.NewFunctionChain(fc.QueryScan).Grep("content", "-e timeout"))`.
Exported columns require a named QueryScan chain and unique non-empty names;
`_original_idx` is reserved. Query accepts at most one non-empty QueryScan chain.
Grep arguments are forwarded unchanged. Matching line numbers are one-based;
absolute offsets are measured in bytes from the start of the original field, and
match spans are half-open byte ranges within the line. Query limit/offset paginate
matching documents. In Details mode, invalid UTF-8 in a retained match or context
line fails the query with `DataFormatBroken`. Invalid bytes in other lines do not
trigger this error. Count (`-c`) and existence (`-l`) search without validating
field content for UTF-8.
Current server restrictions include Query aggregation (`count(*)`),
order-by and query iterators.

**Server compatibility:** `Grep` and QueryScan chains passed directly to `Query`
require a server that supports QueryScan grep. Older servers may silently ignore
`function_chains` and execute an ordinary query, returning rows that were not
filtered by the grep pattern, without the requested match-details column and
without an error. This also affects filter-only chains. An empty result cannot
distinguish an unsupported server from a supported server with no matching rows.
The SDK does not perform a server version/capability check or validate returned
grep columns. Before using these APIs, verify QueryScan grep support in the
server deployment; a successful RPC alone does not establish support.

Builders retain argument/parameter references and must not be mutated concurrently.
Each serialization returns an independent protobuf snapshot. Calling
`WithFunctionChains()` with no arguments clears previously assigned chains.

`testdata/*.json` are actual PyMilvus protobuf outputs, compared with Go outputs
using protobuf equality. Regenerate with `testdata/generate.py` in the referenced
PyMilvus environment.

## Boost score

`BoostScore(weight)` runs at L0 and accepts no public column arguments. Configure
an optional `filter` and `random_score` object using `WithParam`:

```go
boost := fc.BoostScore(2.0).WithParam("filter", `category == "vip"`)
chain := fc.NewFunctionChain(fc.L0Rerank).
    Map("boost", boost).
    Map("$score", fc.NumCombine(fc.Col("$score"), fc.Col("boost")).
        WithParam("mode", "multiply").WithParam("null_policy", "skip"))
```

An omitted filter matches all candidates. Rows that do not match produce NULL;
`null_policy="skip"` preserves their original score. Zero weight is valid.
Random scoring uses `WithParam("random_score", map[string]any{"field": "id",
"seed": int64(42)})`; both entries are optional, and the field must be an Int64
field in the collection. The seed defaults to zero. Without a field, scores
depend on the segment ID and row offset and may change after compaction.

Use literal values in L0 `boost_score` filters. They use the search timezone
but do not bind template parameters. For a templated Boost filter, including
`membership_match`, use legacy `function_score`. The main search filter can
still use templates. In [hybrid search](#hybrid-search), put `boost_score` on
the ANN request at L0. The top-level L2 merge chain cannot run it.

To reproduce multiple legacy Boost functions, map each result to a temporary
column. Combine those columns with `NumCombine` using the legacy `function_mode`,
then combine that result with `$score` using `boost_mode`. Both steps accept
`sum` or `multiply` and need `null_policy="skip"` to preserve misses.
