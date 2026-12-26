# Output-Field Projection: Aliases and Built-in Virtual Columns

- **Created:** 2026-11-16
- **Author(s):** @czs007
- **Status:** Draft for discussion. Steps 1–7 of the implementation sequence are implemented in draft PR [#55950](https://github.com/milvus-io/milvus/pull/55950); step 8 (`having`) is not implemented; step 9 (element offsets) is implemented in draft PR [#56698](https://github.com/milvus-io/milvus/pull/56698), stacked on #55950
- **Component:** Parser / Proxy / QueryNode / SDK
- **Related Issues:** [#50923](https://github.com/milvus-io/milvus/issues/50923), [#55091](https://github.com/milvus-io/milvus/issues/55091)
- **Related Design:** [#55119](https://github.com/milvus-io/milvus/pull/55119) (Boost scoring in Query)
- **Source baseline:** Milvus `1a05c97196`
- **Released:** N/A

## Summary

Parse each `output_fields` item with the expression grammar instead of string
matching, and allow two things that are not possible today:

1. `<item> AS <alias>` — rename an output column.
2. Predefined virtual columns as output items: `$score`, `$distance`,
   `$seg_id`, `$seg_offset`, and in hybrid search `$score(x)`,
   `$distance(x)`, `$rank(x)`. Element-level requests also have
   `$element_offset`, the offset of the matched element inside its array (see "Element-level requests: element offsets").

Each virtual column in `output_fields` is a projection item. The proxy assigns
it a request-local ID and records it in the query plan; segcore or the proxy
emits a column under that ID; the column then travels in `fields_data` like a
stored field.

This step supports **identity projections only**: an item is a stored field
or a predefined virtual column, optionally aliased. Arithmetic and function
expressions in `output_fields` are the work of #50923 and are added on the
same grammar rule, alias table, projection list, and segcore output points.

Both Query and Search are covered.

Aggregation queries additionally get a `having` parameter: a predicate over
group-by fields, aggregates, and their aliases that removes groups after the
aggregation is complete (see "HAVING").

This document owns the grammar, the name-resolution scopes, the virtual
column contract, and the `having` contract. #55119 (ranked Query) and #50923 (expression engine) consume
them.

## Terminology

Three terms, split by one property: whether the value comes from storage.

| Term | Meaning | Stored |
|---|---|---|
| Field | A user field declared in the collection schema | Yes |
| System field | RowID and Timestamp | Yes |
| Virtual column | A result column that does not come from storage; its value is produced while the request executes | No |

"Virtual" means only "not stored, produced at read time". A virtual column
is written in `output_fields` in one of two ways. These are two sources of the
same kind of column, not two categories:

| Written as | Examples | Defined by |
|---|---|---|
| A predefined name | `$score`, `$distance`, `$seg_id`, `$seg_offset`, `$rank(x)`, `$element_offset` | The system |
| An expression | `price * 0.8 AS d`; later `$distance * 2 AS d2` | The user, in the request |

Each element of `output_fields` is a projection item: a field, or a virtual
column in either form. This step implements predefined virtual columns only;
expressions are #50923.

## Motivation

- #55091 needs `$score` as an output column of Query. Today
  `translateOutputFields` (`internal/proxy/dql/util_dql.go:174`) matches each
  item against `*`, an aggregate regex, struct-array names, and schema field
  names, then falls back to a dynamic-field key. It has no `AS` and no virtual
  columns. #55091 depends on the virtual column and on grammar-based parsing
  of `output_fields`; it does not depend on aliases, because `post_filter` and
  `order_by` can reference `$score` directly.
- The similarity value of a Search hit has no single name and no single
  definition across clients. All of them read `SearchResultData.scores`:

  | Client | Name of the value | Source |
  |---|---|---|
  | pymilvus | `distance` | `search_result.py:66`, `:343` |
  | REST | `distance` | `httpserver/utils.go:4451` |
  | Java SDK | `score` | `SearchResultsWrapper.java:199` |
  | Node SDK | `score` | example output in the Basic Vector Search guide |
  | Go SDK | `Scores` | `client/milvusclient/results.go:42` |
  | Rust SDK | `score` | `src/v1/collection.rs:1163`; `get_scores()` in v2 |
  | C# SDK | `Scores`; key `"score"` in row form | `Milvus.Client.V2/Response/Dql/SingleResult.cs:37`, `:138` |

  The Basic Vector Search guide states "The similarity score is also termed
  the distance to the query vector". With a rerank or in hybrid search the
  value is the reranked or fused score, not a vector distance, and it is still
  returned under the name `distance` in pymilvus and REST. The raw distance is
  not retrievable in that case. `$score` and `$distance` give the two values
  separate names with fixed definitions.
- #50923 phase 0 requires `output_fields` to go through the parser and a binder
  before any expression in `output_fields` can exist.
- Users debugging data placement, duplicates across segments, or recall issues
  have no way to see which segment a returned row came from. The values exist
  inside QueryNode (`$seg_offset` is a column of every per-segment search
  result; the segment is known for every per-segment result) but are dropped
  before the response is built.

## Scope

In scope:

- Grammar entry rule for one `output_fields` item, with mandatory `AS` for
  aliases.
- Alias table and the name-resolution scopes.
- Four virtual columns, in Query and Search, and three per-sub-request
  columns in hybrid search: `$score(x)`, `$distance(x)`, `$rank(x)`.
- A virtual column for element-level requests, `$element_offset`, which
  replaces the `offset` key that results carry unconditionally today.
- A projection list in the query plan, request-local IDs for virtual
  columns, and their output from segcore to the client.
- `having` on Query with aggregation or GROUP BY: grammar entry rule, name
  resolution, evaluation at the proxy.

Non-goals:

- Arithmetic / function expressions in `output_fields` (#50923).
- A typed-value expression executor in segcore (#50923). The segcore change
  in this step is limited to emitting predefined virtual columns.
- `post_filter`, `ranker` on Query, and exact global ordering by score (#55091 /
  #55119).
- Ordering or filtering by `$seg_id`, `$seg_offset`, `$distance`, or the
  per-sub-request columns.
- Aliases on dynamic-field keys (see "Names and scopes").
- Removing or renaming the existing built-in `distance` / `score` key of a
  Search hit. A request that does not use the new syntax gets these keys as
  today. The one change is in REST: a request that names `$score` or
  `$distance` gets no `distance` key (see "Compatibility").
- SQL statements, a SQL endpoint, or any statement-level grammar.
- Aliases and `$distance` in Boost rule filters and in the inputs of rerank
  functions and function chains. The scoring scope in "Names and scopes"
  states the rule; the implementation is part of #50923.
- Aliases as GROUP BY keys (`group_by_fields` naming an alias). Group keys
  are stored fields.
- Ordering by an aggregate or by its alias. It is rejected today
  (`internal/proxy/dql/task_query.go:333`) and stays rejected in this step.
- `having` or an equivalent bucket filter in Search (`search_aggregation`,
  grouping search).

## Public API

```python
# Query: where did these rows come from?
client.query(
    collection_name="docs",
    filter="category == 'tech'",
    output_fields=["id", "title AS t", "$seg_id", "$seg_offset AS off"],
    limit=10,
)
# -> [{"id": 1, "t": "...", "$seg_id": 4611, "off": 17}, ...]

# Search: raw distance next to the reranked score
client.search(
    collection_name="docs",
    data=[query_vector],
    anns_field="embedding",
    ranker=some_rerank_function,
    output_fields=["title", "$distance", "$score", "$seg_id"],
    limit=10,
)
# -> hit = {"id": 1, "distance": 0.93,
#           "entity": {"title": "...", "$distance": 0.71, "$score": 0.93,
#                      "$seg_id": 4611}}
```

Existing requests are unchanged: a bare field name is the identity projection
and produces the same output as today. The existing `distance` key of a Search
hit is unchanged.

Recommended usage: request virtual columns under their own names, without an
alias. A name starting with `$` cannot equal a stored field, an alias, or a
built-in result key of any client, and `$` is valid in JSON and dictionary
keys. `AS` exists for renaming stored fields now and for naming computed
columns (#50923) later.

One alias form has a defined extra effect in Search: `$distance AS distance`
makes the built-in similarity value of each hit the raw distance instead of
the final score (see "Built-in similarity value"). It is for users who want
the existing `distance` key to hold a vector distance when a rerank is
present.

## Grammar

`Plan.g4` gets a second entry rule. Each `output_fields` element is parsed
separately with it:

```antlr
selectItem
    : '*'
    | aggregateCall (AS alias=Identifier)?
    | expr (AS alias=Identifier)?
    ;
```

- **`AS` is mandatory when an alias is given.** `price discount` is a syntax
  error, not "`price` aliased as `discount`". This differs from the
  `expr (AS? Identifier)?` sketch in #50923. Reasons: (1) a missing operator
  (`price * discount`) would otherwise be accepted silently; (2) unknown names
  resolve to dynamic-field keys, so the second word never triggers "field not
  found"; (3) keywords added later would change the meaning of existing
  requests; (4) `output_fields` has no alias support today, so nothing breaks,
  and relaxing "required" to "optional" later is compatible while the reverse
  is not. PostgreSQL documents the same recommendation
  (<https://www.postgresql.org/docs/current/sql-select.html>, "Omitting the AS
  Key Word").
- **`AS` is a contextual keyword, not a reserved word.** The lexer defines
  keyword tokens before `Identifier`, so a reserved word can no longer be used
  as a field name or dynamic key anywhere. `AS` is added to the `fieldName`
  rule introduced by #53968, the same treatment as `iso`, `interval`, and the
  other contextual keywords. `a AS as` must parse.
- **Virtual columns are new tokens.** `Identifier` is `[a-zA-Z_][a-zA-Z_0-9]*`
  and does not include `$`; only `$meta` exists as a token today. Add one token
  per virtual column. The per-sub-request forms add a parenthesized argument
  after `$score`, `$distance`, or the new `$rank` token: an identifier (field
  name) or a non-negative integer (position). Schema field names cannot start with `$`
  (`internal/proxy/ddl/util_ddl.go:218`), so there is no collision with stored
  fields.
- In this step the visitor accepts only two shapes for `expr` inside
  `selectItem`: a field reference (including the existing dynamic, JSON-path,
  and struct forms) or a virtual column. Any other expression is rejected with
  "expressions in output fields are not supported yet".
- **Aggregate calls move into the grammar in this step.**
  Every `output_fields` item goes through the parser; there is no regex
  pre-match. Today `count`, `sum`, `avg`, `min`, `max` are recognized by
  `aggregationPattern` (`internal/agg/aggregate.go:25`,
  `(?i)^(sum|count|avg|min|max)\s*\(\s*([\w\*]*)\s*\)$`), called from
  `util_dql.go:221`, `task_query.go:333`, and `feature_usage_hooks.go:557`.
  The generic call rule of `Plan.g4` (`Identifier '(' expr, … ')'`) parses
  `sum(price)` as an expression but cannot parse `count(*)`, because `*` is
  not an expression. Add an aggregate-call alternative to `selectItem`, ahead
  of the expression alternative, whose argument is a field name, `*`, or
  empty; the function name is an `Identifier` that the visitor matches
  case-insensitively, so fields named `count`, `sum`, … stay usable. The
  binder takes the parsed form instead of calling the regex. Every
  string the regex accepts today must parse to the same (operator, argument)
  pair and keep the same output column name; this includes the empty argument
  (`count()`), which `[\w\*]*` matches.
- The parser caches the parse tree by expression text
  (`plan_parser_v2.go:99`). The cache key must include the entry-rule name so
  that a filter string and an identical `output_fields` string do not share an
  entry.

## Names and scopes

Four scopes, ordered by when the clause runs. A clause can reference a name
only if the value exists before the clause runs:

| Scope | Clauses | Visible names |
|---|---|---|
| Input | `filter`, the expression inside each `output_fields` item | Stored fields and dynamic-field keys. No aliases. |
| Scoring | Boost rule filters, inputs of rerank functions and function chains | Aliases of items that do not depend on `$score`, then `$distance`, then stored fields and dynamic-field keys. Not `$score`, `$score(x)`, `$rank(x)`, or an alias of them: these clauses produce the score. |
| Output | `order_by`, `post_filter` (#55119) | Aliases first, then virtual columns, then stored fields |
| Group output | `having` | Aliases first, then group-by fields, then aggregate calls. Nothing else; see "HAVING". |

The scoring scope is defined here and is not implemented in this step: Boost
rule filters and function inputs keep resolving names as stored fields and
dynamic-field keys, as today. With identity projections an alias in these
clauses is a second name for a stored field and adds no capability. The
scope is implemented together with expressions (#50923), when
`price * 0.8 AS discounted` gives an alias a value that no stored field has,
and with `$distance` as a function input.

Rules:

- Aliases defined in `output_fields` are not visible to other `output_fields`
  items.
- An alias may not equal the name of any field of the schema, whether or not
  that field is returned; the primary key, vector fields and struct fields
  included. The rule covers aliases of stored fields, aggregates and virtual
  columns: `["title AS price"]`, `["title AS title"]`,
  `["count(*) AS price"]` and `["$score AS price"]` are errors. The input
  scope resolves a name to the stored field while the output scope looks up
  aliases first, so an alias equal to a field name would make the same name
  in `filter` and in `post_filter` (or `order_by`) of one request denote two
  different columns. With the rule, a field name denotes the same column in
  every clause. Two costs follow: when a field is later added under a name
  that a request uses as an alias, that request fails and needs another
  alias (the error is returned before execution, never a result with an
  unclear meaning, and an alias with a prefix of the application, such as
  `out_title`, makes such a clash less likely); and once expressions exist, `price * 0.8 AS price` must be written
  with a new name such as `price * 0.8 AS sale_price`. The rule can be
  relaxed later without affecting any accepted request; tightening it later
  would break accepted requests.
- Final output column names must be unique. `["a AS x", "b AS x"]` is an
  error. A dynamic key written explicitly in
  `output_fields` counts as an output name: with `c` not a schema field,
  `["title AS c", "c"]` is an error. The rule applies to names the request
  chooses, that is, when at least one of the two items is an alias or a
  virtual column. Two plain items can also share a name: a stored field
  `title` and the explicit dynamic key `$meta["title"]`. That request is
  accepted today and returns the stored field, and it stays accepted.
- An alias cannot start with `$`.
- An alias is spelled like a field name. The grammar accepts only
  `[A-Za-z_][A-Za-z0-9_]*`; `a.b`, `a[b]`, non-ASCII letters and quotes fail
  to parse. The length limit and the keywords follow the field-name check of
  collection creation (`validateFieldName`): at most `proxy.maxNameLength`
  characters (255 by default), and names that are keywords when lowercased,
  such as `Like`, `NULL` and `And`, are rejected. Contextual keywords such as
  `as`, `iso` and `interval` are valid field names and valid aliases.
- A dynamic-field key cannot take an alias in this step. Both `color AS c`
  and `$meta["color"] AS c` are errors, including the case where the alias
  equals the key. A dynamic key is not a column of its own today: the server
  returns the `$meta` JSON column restricted to the requested keys
  (`internal/proxy/dql/util_dql.go:262`), and the client picks values out of
  it by key name, so a renamed key has nothing to match.
- A bare dynamic key never takes an alias, in this step or later. A name that
  is not a schema field resolves to a dynamic key, so a misspelled field in
  `colr AS c` would return a column of NULLs instead of an error. The form
  that will accept an alias is the explicit path, `$meta["color"] AS c`.
- The output name of the explicit form `$meta["color"]` is the key, `color`,
  the same as for the bare form. Today the proxy records the raw string
  `$meta["color"]` as the output name (`internal/proxy/dql/util_dql.go:293`)
  while the returned `$meta` JSON holds the key `color`; pymilvus looks the
  listed name up in the JSON and returns no value for it (reproduced, see
  Compatibility).
- When a request returns the whole dynamic field (`*` or `$meta`) and also
  contains an alias or a virtual column, a row's dynamic field can hold a key
  equal to one of those output names. The keys are per-row data, so the
  binder cannot detect this. The explicit output column takes precedence:
  before returning, the proxy removes from each row's `$meta` JSON every
  top-level key equal to an alias or a virtual-column output name of the
  request. Example: `["title AS c", "*"]` on a row whose dynamic field is
  `{"c": 1, "color": "red"}` returns `c` = the value of `title` and
  `color` = `"red"`; the dynamic key `c` is not returned. A request that
  needs both names a different alias. Requests without aliases and virtual
  columns skip this step, so their results are unchanged.
- In Search, the alias names `distance` and `score` are restricted. These are
  the names under which official clients already return the built-in
  similarity value (see Motivation). Allowed forms:

  | Item | Effect |
  |---|---|
  | `$distance AS distance` | Allowed. Selects the raw distance as the built-in similarity value; see "Built-in similarity value". |
  | `$score AS distance`, `$score AS score` | Allowed. Same value as the built-in one; no observable change. |
  | Any other item with alias `distance` or `score` (`title AS distance`, `$distance AS score`, …) | Error at the proxy |

  The check is by name, at the proxy, for every protocol. The restriction
  lasts as long as the built-in keys exist. An alias equal to the primary-key
  name needs no extra rule in Search: the primary key is a schema field, so
  its name cannot be an alias.
- Element-level results have one more built-in key, `offset`. The REST API
  and pymilvus return the offset of the matched element inside its array
  under `offset`, in the same row as the output columns
  (`internal/distributed/proxy/httpserver/utils.go:4754`, pymilvus
  `client/search_result.py:118`): REST overwrites an output column of that
  name, and pymilvus `hit["offset"]` finds the built-in value first. In a
  collection with a struct array field the alias `offset` is therefore
  rejected, in Search and in Query. Only such a collection returns
  element-level results. The rule is decided per collection rather than per
  request: aliases are checked before the plan is built and the query
  vectors are parsed, when it is not yet known whether the request is
  element-level, and a per-collection rule makes an alias either valid or
  invalid in every request of the collection.
  In a collection without a struct array field no `offset` key is returned
  and the alias `offset` is accepted. The `offset` key is unconditional: a
  request cannot control it. "Element-level requests: element offsets"
  defines the same value as the virtual column `$element_offset`; a request
  that names it gets no `offset` key. The
  restriction on the alias `offset` is not relaxed by that, because it
  depends on the collection only.
- Aliases are case-sensitive, like schema field names.
  `validateOrderByFieldsWithGroupBy` (`internal/proxy/dql/task_query.go:296`)
  lowercases names today and must stop doing so for alias lookup.
- `*` expands to declared collection fields only. It never includes a virtual
  column.
- Each alias is evaluated once per row. With identity projections this has no
  observable effect; it becomes a requirement when #50923 adds expressions.

### Why `filter` does not see aliases

The alternative is one request-wide alias table that every clause can use.
It is not adopted. The reasons differ for the two kinds of alias.

**An alias of a virtual column cannot be evaluated in `filter`.** `filter`
runs while segcore scans rows; `$score` and `$distance` do not exist yet. A
request-wide table would make `filter="s > 0"` legal for `$score AS s` and
then unable to execute. Filtering on such a value is the job of
`post_filter`, which runs after the value exists and does see aliases.

**An alias of a stored field could be substituted, but the name becomes
ambiguous with dynamic keys.** For `title AS t`, the proxy could rewrite
`filter="t == 'x'"` to `title == 'x'`. A name in `filter` that is not a schema
field is a dynamic-field key today. With `["title AS c"]`, `filter="c > 1"`
would mean either the alias (the field `title`) or the dynamic key `c`.
Either precedence returns rows the other reading would not, with no error.
Which keys the dynamic field holds is per-row data, so the binder cannot
reject this clash up front the way it rejects an alias equal to a schema
field.

With aliases invisible in `filter`, a name there always refers to stored data
and the case does not arise. An alias equal to a schema field name would be
ambiguous in the same way; the rules above forbid it.

The restriction costs no expressiveness: every filter can be written with the
original field name. An alias is only the name of an output column.

Other systems. PostgreSQL has the same rule: "An output column's name can be
used to refer to the column's value in ORDER BY and GROUP BY clauses, but not
in the WHERE or HAVING clauses; there you must write out the expression
instead"
(<https://www.postgresql.org/docs/current/sql-select.html>). ClickHouse makes
aliases visible in every clause and needs a setting,
`prefer_column_name_to_alias`, to choose between an alias and a column of the
same name.

## Virtual columns

| Name | Type | Meaning |
|---|---|---|
| `$score` | Float | Final score of the row: after rerank / Boost when present |
| `$distance` | Float | Raw distance or similarity returned by vector search, before any rerank |
| `$seg_id` | Int64 | ID of the segment that held the returned row version |
| `$seg_offset` | Int64 | Offset of the row inside that segment (its row number). Not the element offset of an element-level result, for which see "Element-level requests: element offsets" |

Without a rerank, `$distance` equals `$score`.

The two names are separate concepts and are not interchangeable:

- **`$score`** is the value the result is ranked by. It exists for every
  Search. Its source depends on the request: the vector metric value when
  there is no rerank, the BM25 relevance value for full-text search, the
  rerank / fusion / Boost output when one is present.
- **`$distance`** is the value of a vector metric between the query vector and
  the row's vector (`L2`, `IP`, `COSINE`, `HAMMING`, `JACCARD`, and the other
  vector metrics). It exists only when the `anns_field` is searched with a
  vector metric.

Neither name means "exact" or "approximate":

- `$score` is computed, not estimated. With a rerank, Boost, or fusion it is
  the output of that formula.
- `$distance` is the value the vector search returned. It is not recomputed
  from the stored vectors. Its precision is the precision of the index: an
  index that searches quantized codes returns the distance computed on those
  codes, unless the search refines the candidates. Example: `IVF_RABITQ`
  searches the quantized index and applies the refine step only when the
  request sets `refine_k` and the index was built with a refine index
  (knowhere `0184cb42`, `src/index/ivf/ivf.cc:1026`-`:1053`). An exact
  distance for every returned row is a different feature: an expression over
  the stored vector and a query vector (#50923 phase 1).

Before this design the two concepts were one value under two client names
(see Motivation). Two properties of that value are internal and are not
visible in `$distance`: segcore negates the distance of smaller-is-better
metrics so that every metric sorts the same way, and the proxy restores the
sign; a weighted fusion passes each sub-request's value through a
normalization function, after which the vector distance is not recoverable
from the fused score.

Full-text search is a Search on a sparse vector field with metric `BM25`.
BM25 is a relevance score, not a vector metric, so `$distance` is an error
there and the value is available as `$score`. Retrieving the BM25 value when
a rerank has replaced `$score` is not covered by this step.

### Built-in similarity value

Every Search hit carries one built-in similarity value, taken by all clients
from `SearchResultData.scores` and shown as `distance` (pymilvus, REST),
`score` (Java, Node SDKs), or `Scores` (Go SDK).

- **Default.** The built-in value is `$score`. A request that does not contain
  `$distance AS distance` gets exactly today's response.
- **`$distance AS distance`.** The user explicitly selects the raw distance as
  the built-in value. The proxy writes the raw distance into
  `SearchResultData.scores` as the last step of response assembly, and also
  returns the `distance` column in `fields_data`. The result is the same for
  every client and every SDK version, because no client-side change is
  involved:

  | Client | Result |
  |---|---|
  | pymilvus | `hit["distance"]` and `hit["entity"]["distance"]` are both the raw distance |
  | REST | `row["distance"]` is the raw distance |
  | Java, Node, Go SDKs | The built-in `score` / `Scores` and the `distance` column are both the raw distance |

  Rows are still ordered by the final score. With a rerank, the built-in value
  is therefore not monotonic in row order. A user who also needs the final
  score adds `$score` to `output_fields`.
- The replacement changes the content of `scores` only for a non-iterator
  Search with a rerank. Without a rerank the two values are equal; iterator
  with function rerank is rejected (`task_search.go:1113`); in hybrid search
  `$distance` is an error.

Why replace `scores` on the server instead of changing SDKs: pymilvus copies
`scores` to the top-level `distance` key on the client. A client-side
replacement would make `hit["distance"]` depend on the SDK version for the
same request, with no error on old versions, and the server cannot detect the
SDK version.

Client code that depends on the order of `scores` (checked 2026-11-17):

| Client | Checked at | Sorting of results by score | Other dependence on order |
|---|---|---|---|
| pymilvus | `7036e78c` | None (`client/search_result.py`) | V1 search iterator derives range bounds from the first and last hit (`orm/iterator.py:643`, `:731`) |
| Java SDK | `fa1c32d3` | None (`SearchResultsWrapper.java`, `ConvertUtils.java`) | V1 search iterator, same logic (`orm/iterator/SearchIterator.java:298`, `:314`, `:440`); V2 uses the server's `last_bound` |
| Node SDK | `d3fc4c8` | None (`milvus/utils/Search.ts:640`) | Iterator uses the server's `last_bound` (`milvus/grpc/Data.ts:1003`) |
| Go SDK | baseline | None (`client/milvusclient/results.go:90`, `read.go:139`) | Iterator uses the server's `last_bound` (`iterator.go:105`) |
| Rust SDK | `90336e5` | None (`src/v1/query.rs:1552`) | V1 iterator uses the server's `last_bound` (`src/v1/iterator.rs:1493`); V2 iterator filters on the last score of a page (`src/v2/client/iterator.rs:570`, `:1368`) |
| C# SDK | `2c89871` | None (`SearchResp.cs`, `SingleResult.cs`) | Iterator uses the server's `last_bound` (`MilvusClientV2.Dql.cs:1163`) |

The client-side iterators (pymilvus V1, Java V1, Rust V2) are unaffected because `scores` is unchanged in iterator
requests (see above). The proxy computes the iterator `last_bound`
(`task_search.go:1736`) before the replacement step.

Availability. **A virtual column that has no value for the request is an error
at the proxy. It is never returned as 0 or NULL.** This matches #55119, which
requires a ranker for `post_filter`, rejects ranker with count / aggregation,
and leaves unranked Query unchanged (where `$score` in `output_fields` already
fails today). It is a different case from "a ranker is present and no rule
matched the row": there the score exists and is 0.

| | `$seg_id`, `$seg_offset` | `$score` | `$distance` |
|---|---|---|---|
| Query | yes | only with a ranker (#55091); error until then | error |
| Query with aggregation / count / GROUP BY | error | error | error |
| Search (single vector field, vector metric) | yes | yes | yes |
| Search (full-text, metric `BM25`) | yes | yes | error: BM25 is a score, not a distance |
| Hybrid search | yes | yes (fused score) | error without argument; `$distance(x)`, `$score(x)`, `$rank(x)` select a sub-request |
| Search aggregation | error | error | error |

Semantics to document for users:

- `$seg_id` and `$seg_offset` describe physical placement at execution
  time. They change after compaction, are not stable across requests, and are
  not a row identity.
- When several versions of one primary key exist, the reduce keeps one row;
  the virtual columns describe that row.
- In hybrid search a primary key can be returned by several sub-searches; they
  refer to the same row, so placement columns are unambiguous.

### Hybrid search: per-sub-request columns

In hybrid search the final `$score` is the output of the fusion function and
has no fixed relation to any vector distance. A distance belongs to one
(vector field, query vector) pair, and a hybrid search has one pair per
sub-request, so a bare `$distance` has no single meaning.

**How other systems expose per-sub-query values.** Checked 2026-11-17
against the raw documentation source or the source code of each project, not
against rendered-page summaries; links in References.

| System | Mechanism | How a sub-query is identified | Row not returned by that sub-query |
|---|---|---|---|
| Azure AI Search | Request parameter `debug` ("Enables a debugging tool"); response `@search.documentDebugInfo.vectors.subscores`: "The breakdown of subscores of the document prior to the chosen result set fusion/combination method such as RRF". Contains `text.searchScore` and, per vector field, `searchScore` and `vectorSimilarity` ("the canonical definition of similarity metric, not the 'distance' version") | Vector field name (map key) | Entry absent: `"vectors": [{}]` in the reference example |
| MongoDB `$rankFusion` | `scoreDetails: true`; `details[]` with `inputPipelineName`, `rank`, `weight`, `value` | User-given pipeline name | "Rank is `N/A`" |
| Elasticsearch RRF | `explain=true`; per-query line "rrf score: [..], for rank [2] in query at index [0] ... for matching query with score:" | Query index, or `_name` | A no-match detail: "rrf score: [0], result not found in query ..." (`RRFRankDoc.java:85`) |
| OpenSearch | `hybrid_score_explanation` response processor (2.19): "You can use it as a debugging tool"; nested explanation with the original score under "min_max normalization of:" under "arithmetic_mean combination of:" | Position in the explanation | No node: "a leg that did not match contributes nothing rather than a zero node" (`neural-search`, `FusedDocExplanations.java`) |
| Vespa | Rank features `distance(dimension,name)`, `closeness(dimension,name)`, `itemRawScore(label)`, `bm25(field)` | `dimension` is `field` or `label`; a label is set on the query item: "useful when having multiple vector fields" | The page lists a default per feature (`distance`: max double value; `closeness`: 0; `itemRawScore`: 0) and states "closeness() is calculated only based on the vectors matched with nearestNeighbor operator"; it does not spell out the unmatched-hit case |
| LanceDB | Reranker option `return_score="all"` keeps `_distance` and `_score` next to `_relevance_score`; default `"relevance"` drops them. The base, RRF, Cohere, and VoyageAI rerankers on `main` all call the keep-scores merge for `"all"` in hybrid. Source comment: "slower than just keeping relevance score but can be useful for debugging" (`rerankers/base.py`, `_merge_and_keep_scores`) | Fixed columns (one vector query, one full-text query) | NULL: the source appends `pa.array([None] * n)` for the missing column |
| Weaviate | `explainScore` string, one line per result set that contains the object: "Hybrid (Result Set %v) Document %v: original score %v, normalized score: %v" (relative score fusion) or "... contributed %v to the score" (ranked fusion) (`usecases/traverser/hybrid/hybrid_fusion.go`) | Result-set name inside the string | No line for that result set |
| Qdrant | Response carries the final score only; returning per-prefetch scores is an open feature request (qdrant#10282, opened 2026-08-20). Inside a formula query, prefetch scores are addressable by position: "`$score[0]`, `$score[1]`, ... you can reference specific prefetch with the index within the array of prefetches" | Position in the prefetch array | "If a point is missing from a prefetch's results, its score for that prefetch is `0.0`"; overridable with `defaults` |
| pgvector | Distance is an explicit expression over a column and a query vector (`embedding <-> '[3,1,2]' AS distance`), computed for every selected row | The expression itself | Always defined |

Observations:

1. No surveyed system has an unqualified distance in hybrid results. Each
   identifies the sub-query by field name (Azure, Vespa), user label (Vespa,
   MongoDB, Elasticsearch `_name`), or position (Qdrant, Elasticsearch).
2. Systems that carry the value from retrieval leave it absent (Azure,
   Weaviate), NULL (LanceDB), `N/A` (MongoDB), or at a default (Qdrant 0.0,
   Vespa) for rows the sub-query did not return. A default that is a valid
   score needs an override mechanism (Qdrant `defaults`); NULL does not.
   Four of the systems describe the feature as a debugging tool (Azure,
   OpenSearch, LanceDB) or expose it through `explain` (Elasticsearch). Only the expression form (pgvector)
   defines it for every row, by computing it.
3. Azure (`vectorSimilarity` vs `searchScore`), LanceDB (`_distance` vs
   full-text score vs `_relevance_score`), and Vespa (`distance` vs `bm25`)
   keep vector distance and score under separate names.

**Design.**

- **One rule.** Each sub-request of a hybrid search is itself a Search and has
  its own `$score` and `$distance` with the single-search definitions. An
  argument selects the sub-request:

  | Item | Meaning |
  |---|---|
  | `$score` | Final score after fusion (unchanged) |
  | `$score(x)` | The value sub-request `x` ranked its results by: vector metric value, or BM25 value for a full-text sub-request |
  | `$distance(x)` | Vector metric value of sub-request `x`; error if `x` is a full-text (`BM25`) sub-request |
  | `$distance` without argument | Error in hybrid search: "specify the sub-request" |

- **`$rank(x)`** (Int64, nullable): the 1-based position of the row in
  sub-request `x`'s result, NULL when the row is not in it. It is needed to
  reproduce a rank-based fusion on the client. Milvus RRF computes
  `weight / (k + rank)` per sub-request with a 1-based rank and sums over the
  sub-requests that returned the row
  (`internal/util/function/chain/operator_merge.go:708`); it does not read the
  sub-request scores. The rank cannot be derived from the returned rows,
  because rows that rank higher inside a sub-request may be absent from the
  final top-K. With the column: `$score = Σ weight_x / (k + $rank(x))` over
  the sub-requests where `$rank(x)` is not NULL. A weighted (score-based)
  fusion is `Σ weight_x · norm_x($score(x))` over the sub-requests that
  returned the row (`operator_merge.go`, `collectWeightedScores`). With
  `norm_score` enabled, `norm_x` depends on the metric (`getNormalizeFunc`):

  | Metric of sub-request `x` | `norm(s)` |
  |---|---|
  | `COSINE` | `(1 + s) / 2` |
  | `IP` | `0.5 + atan(s) / π` |
  | `BM25` | `2 · atan(s) / π` |
  | Other larger-is-better metrics (`MHJACCARD`, `MaxSim`, …) | `0.5 + atan(s) / π` |
  | Smaller-is-better metrics (`L2`, `HAMMING`, `JACCARD`, …) | `1 − 2 · atan(s) / π` |

  Without `norm_score`, scores are used as returned when all sub-requests
  have the same direction; when directions are mixed, only the
  smaller-is-better ones are converted with `1 − 2 · atan(s) / π`
  (`resolveMergeScoreBehavior`). A sub-request whose scores were rewritten on
  the QueryNode is treated as `IP`.
  Elasticsearch `explain` and MongoDB `scoreDetails` return the per-input
  rank for the same reason.
- **Argument.** `x` is the `anns_field` name of the sub-request, or its
  zero-based position in the request (`$distance(0)`). A field name used by
  more than one sub-request is an error; the position form covers that case.
  Field names cannot start with a digit, so the two forms do not collide. In a
  single-vector Search, `$distance(x)` is accepted when `x` is the request's
  `anns_field` or `0`, and equals `$distance`.
- **Rows not returned by sub-request `x`: NULL.** The columns are nullable
  Float. The value is the one the sub-search produced and the fusion consumed;
  NULL states that the row was not in that sub-request's result. This is
  row-level absence inside an existing column and is separate from the
  request-level rule above (a column with no value for the request kind is an
  error). An exact distance for every returned row is a different feature: an
  expression over the stored vector and a query vector, evaluated per row
  (#50923 phase 1).
- **Output name.** The canonical text, for example `$distance(dense)`. `AS`
  applies as usual. The aliases `distance` and `score` are not allowed on the
  argument forms.
- **Not in this step.** Ordering or filtering by these columns.

**Implementation (proxy only when sub-request scores are not rewritten).**
The hybrid pipelines already hold every sub-request's reduced result next to
the fused result (`collapsed` and `rank_result`, `search_pipeline.go:3416`).
The per-sub-request columns are produced in the **last step of the proxy
pipeline**, in the end operator, after requery and any reordering: for each
requested `(column, x)`, index sub-result `x` by (query index, primary key) —
and element index for element-level hybrid, as `hybridAssembleOperator` does
(`:1688`) — and look up each row of the final result. The key must include
the query index: with `nq > 1` the same primary key can appear under several
queries with different values. The lookup does not depend on row order, so
running it last needs no carry step through requery or `order_by`. The end
operator gets `collapsed` as an additional input.

The source value is the sub-result's `Scores` when
`searchScoreInfo.Rewritten` is false (`:176`); when a sub-request's scores
were rewritten on the QueryNode, `$distance(x)` is taken from the `$distance`
column carried by the worker, the same mechanism as single-vector Search.

These columns get request-local IDs like every other virtual column (see
"Protocol"). They are evaluated at the proxy and are not sent to QueryNodes.

### Element-level requests: element offsets

A row of a struct array field holds several elements. When a request matches
by element (an element-level request), the result has to say which element
of the row matched. That offset is returned today, but not through
`output_fields`: it travels in the `element_indices` field of the response,
and REST and pymilvus write it as an `offset` key in the result (see "Names
and scopes"). This has three problems:

- `offset` is an ordinary name without the `$` prefix, so it collides with a
  user column named `offset`. REST element-level Search overwrites that
  column with the element offset (`utils.go:4754`).
- It is unconditional: a request cannot alias it or leave it out.
- In an element-level Query one row can match several elements, and clients
  return different shapes. REST returns one row whose `offset` is the list
  of offsets (`utils.go:4774`). pymilvus expands the row into one row per
  matched element, each with one `offset` (pymilvus `3d6d312e`,
  `client/grpc_handler.py:2447`).

The element offset therefore becomes a virtual column, `$element_offset`,
named in `output_fields` and aliasable like the others. Its type is Int64 and
its value is the offset of the matched element inside its array, starting at
0. Search and Query use the same name and return the same shape: one result
per matched element.

```python
# Element-level Search: one hit per element
client.search("docs", data=[q], anns_field="chunks[embedding]", limit=3,
              output_fields=["title", "$element_offset AS chunk_no"])
# -> hit = {"id": 37, "distance": 0.0, "entity": {"title": "t0037", "chunk_no": 2}}

# Element-level Query: one result per matched element of a row
client.query("docs", filter='element_filter(chunks, $[page] > 10)',
             output_fields=["title", "$element_offset"])
# -> [{"id": 37, "title": "t0037", "$element_offset": 2},
#     {"id": 37, "title": "t0037", "$element_offset": 5}, ...]
```

An element-level Query returns one result per element for two reasons.
First, its paging parameters `limit` and `offset` already count matched
elements, not rows (`reduceRetrieveResults`, `task_query.go`); with one
result per element, `limit=10` returns 10 results. Second, pymilvus already
expands a row into one row per matched element on the client; with the column
named, the proxy does the expansion instead, so REST and every SDK get the
same result.

The column is not called `$offset`: `offset` is already the paging parameter
and `$seg_offset` is the row's position in its segment.

#### Availability

By the rule of "Built-in similarity value" (a virtual column that has no
value for the request is an error, never 0 or NULL), a request that is not
element-level fails when it names this column:

| Request | Result |
|---|---|
| Element-level Search | `$element_offset` available |
| Hybrid search where every sub-request is an element-level search on the same struct field | `$element_offset` available. Such a request fuses by (primary key, element offset) (`search_pipeline.go:371`), so each hit is one element |
| Any other hybrid search | error. The results of element-level sub-requests are collapsed to one row per primary key before the fusion (`collapseElementLevelResult`, `search_pipeline.go:470`), so the final result is row-level and has no element offset |
| Element-level Query | `$element_offset` available |
| Iterator over an element-level Query | error. An iterator resumes from the `element_indices` of the last row of the previous page, which a response with the column no longer carries |
| Any other Search or Query, including aggregation | error |

All of these errors are raised by the proxy before execution, so they depend
neither on whether there is a hit nor on whether the collection holds data.
The proxy decides whether a request is element-level by the two conditions
segcore uses:

- **Search**: `anns_field` is a vector sub-field of a struct array, and the
  query vector is a single vector rather than an embedding list. The proxy
  decides in `classifyHybridSubSearch` (`struct_hybrid_search.go:189`), which
  hybrid search already uses to tell its sub-requests apart; segcore decides
  when it parses the query vectors (`query/Plan.cpp:151`).
- **Query**: the outermost filter expression is `element_filter`. The proxy
  looks at the plan it built (`plan.query.predicates` is an
  `ElementFilterExpr`); segcore applies the same condition to the same plan
  (`query/PlanProto.cpp:913`).

Hybrid search uses the proxy's existing `hybridElementLevel`
(`task_search.go:929`), which is true only when every sub-request is an
element-level search on the same struct field.

#### Relation to the `offset` key

When a request names `$element_offset`, the offsets are returned only as a
column in `fields_data`, and the `element_indices` field of the response is
left empty. Clients write the `offset` key from `element_indices` and write
nothing when it is empty, so:

- The result has no `offset` key, and a user column named `offset` is no
  longer overwritten.
- The proxy expands an element-level Query in the last result step: a row
  with n matched elements has every column repeated n times, and the
  `$element_offset` column holds the n offsets. The list of offsets of a row
  in the reduced result is already cut by `limit` and `offset`, so the number
  of rows after the expansion is `limit`.
- The expansion makes the response larger: the other columns of a row that
  matches several elements are returned once per element. The expansion
  checks the size against `quotaAndLimits.limits.maxOutputSize` and fails
  the request beyond it, as the reduce does.
- pymilvus receives an empty `element_indices` and does not expand a second
  time; REST returns early when `element_indices` is empty
  (`utils.go:4756`). Neither needs a code change, and both return the same
  rows.

A request that does not name the column gets a byte-identical response, with the
`offset` key as today.

#### Implementation

The offsets need no new producer; the existing `element_indices` already
carries them to the proxy:

- **Search.** Segcore exports `element_indices_` as the `$element_indices`
  column of each per-segment Arrow table (`search_result_export_c.cpp:291`).
  Every reduce path after that carries it (`search_reduce_util.go:260`,
  `:384`, `:562`, `:734` in the proxy; `task_search.go:2086` for group-by)
  up to `SearchResultData.element_indices`, one value per hit.
- **Query.** Segcore writes the list of offsets of each row into
  `RetrieveResults.element_indices` (`segcore.proto:64`), which reaches the
  proxy through `internalpb` (`internal.proto:293`, `query_pipeline.go:208`),
  one list per row.

All changes are in the proxy; segcore and the protocol are unchanged. Besides
the availability check above, one step is added at the end of the proxy's
result handling: convert
the final `element_indices` into a column, put it into `fields_data` under
the projection item's ID and output name, and clear `element_indices`. In
Search there is one offset per hit. In Query there is one list per row, and
the step repeats each row once per offset of its list. Because this is the
last step, requests with a requery, `order_by` or group-by need nothing
extra: the column arrives the way `element_indices` arrives. The conversion
checks that the number of offsets (Search) or of lists (Query) equals the
number of result rows and fails the request otherwise.

## HAVING

`filter` removes rows before the aggregation. An aggregation query has no way
to remove groups after it: a request for "categories with more than 10
products" returns every category, and the client drops the rest. `having` is
the predicate that runs on the aggregated groups.

```python
client.query(
    collection_name="products",
    filter="price > 100",
    group_by_fields=["category"],
    output_fields=["category", "count(*) AS n", "avg(price) AS avg_price"],
    having="n > 10 and avg_price < 500",
    limit=20,
)
# -> [{"category": "kitchen", "n": 37, "avg_price": 212.4}, ...]
```

Order of evaluation: `filter` → GROUP BY and aggregates → `having` →
`order_by` → `offset` / `limit`. `limit` counts the groups that passed
`having`.

### Request

- A new key `having` in the Query `query_params`, next to `group_by_fields`
  and `order_by_fields` (`internal/proxy/dql/keys.go:60`). The value is one
  expression string. REST adds `having` to the Query request body.
- `having` requires an aggregation query: `group_by_fields` is set or
  `output_fields` contains an aggregate. Otherwise the request is an error.
  Without GROUP BY the aggregation has one group, and `having` returns that
  row or no row.

### Names

A name in `having` is resolved in the group output scope, in this order:

1. **An alias** defined in `output_fields`, of an aggregate
   (`count(*) AS n`) or of a group-by field (`category AS c`).
2. **A group-by field**, by its schema name.
3. **An aggregate call** written out: `count(*)`, `sum(price)`, `avg(price)`,
   `min(price)`, `max(price)`, with the same forms that `output_fields`
   accepts. The aggregate does not have to be in `output_fields`:
   `having="sum(price) > 1000"` with `output_fields=["category", "count(*)"]`
   is valid. The binder adds it to the plan as an aggregate that is computed
   and not returned, the same way it adds a `$distance` item for
   `$distance(x)`.

Any other name is an error at the proxy: a stored field that is not a group
key (it has no single value per group), a dynamic-field key, a virtual
column. A name that matches nothing never falls back to a dynamic key.

Why `having` sees aliases while `filter` does not: the three ambiguities
listed in "Why `filter` does not see aliases" all come from the input scope
resolving unknown names to stored data. The group output scope has no such
fallback. A name there is an alias, a group key, or an error, so adding a
field to the collection later cannot change the meaning of an existing
`having`. An alias equal to the name of a group-by field cannot occur: the
group-by field is a schema field, and its name cannot be an alias.

### Expression

The filter expression grammar with a different operand set. `Plan.g4` gets a
third entry rule, `havingExpr : expr EOF`, and one more `expr` alternative
for `Identifier '(' '*' ')'`, because `count(*)` is not an expression today
(see "Grammar"). In the `having` visitor a call whose name is one of the five
aggregate functions (matched case-insensitively) with a field name, `*`, or
no argument is an aggregate reference; every other call is rejected. The
`filter` visitor rejects the new alternative.

Supported in this step:

| Kind | Forms |
|---|---|
| Comparison | `==`, `!=`, `<`, `<=`, `>`, `>=`; range `a < x < b` |
| Logical | `and` / `&&`, `or` / `\|\|`, `not` / `!` |
| Arithmetic on numeric operands | `+`, `-`, `*`, `/`, `%` |
| Membership | `in [...]`, `not in [...]` |
| NULL test | `is null`, `is not null` |
| String on a group key | `like` |

Not supported in `having`: JSON and array functions, text match, geometry
and timestamp functions, expression templates over vectors. They are rejected
with a message naming the construct.

Types are checked when the request is bound. Operand types: `count` is
Int64; `sum` is Int64 or Double; `avg` is Double; `min` / `max` have the type
of the field; a group key has the type of the field
(`getAggregateResultType`, `internal/agg/aggregate_reducer.go:156`). The
expression must be boolean. A comparison between a numeric and a string
operand is an error.

A group is returned when the predicate is true. When an operand is NULL
(`min(price)` of a group whose prices are all NULL, a NULL group key) a
comparison is NULL, `and` / `or` follow three-valued logic, and a group whose
predicate is NULL is not returned. `is null` tests the operand directly. Its
operand is a name in the existing grammar (`Plan.g4:70`), so an aggregate is
tested through its alias: `min(price) AS lo` with `having="lo is null"`.

### Evaluation

`having` is evaluated at the proxy, on the result of the final group merge.
An aggregate value of a group is final only after every segment, QueryNode,
and shard has contributed to it, so the predicate cannot run earlier: a
group with `count(*) = 3` in each of four segments passes `count(*) > 10`
only after the merge.

Today's proxy pipelines (`internal/proxy/dql/query_pipeline.go:60`):

```
aggregation:             reduce_by_groups -> slice
aggregation + order_by:  reduce_by_groups(raw) -> order -> slice -> agg_remap
```

With `having`:

```
reduce_by_groups(raw) -> having -> [order] -> slice -> agg_remap
```

- **The `having` operator.** Input: the reducer's raw layout
  `[group columns..., aggregate columns...]`. It evaluates the bound
  predicate once per group and keeps the groups where it is true. `avg` is
  stored in the raw layout as a sum column and a count column and is
  finalized in the remap step today (`ComputeAvgFromSumAndCount`,
  `query_pipeline.go:307`); the operator finalizes it before evaluating the
  predicate.
- **Evaluator.** The proxy has no evaluator for a parsed expression over
  result columns. The function chain's `FilterOp`
  (`internal/util/function/chain/operator_filter.go`) filters a DataFrame by
  one registered function and is not a general expression evaluator. This
  step adds one in Go for the operator set above, over `schemapb.FieldData`
  columns with NULL support. The bound form is the existing `planpb.Expr`;
  an alias, a group key, and an aggregate reference are each bound to a
  column position in the raw layout. `post_filter` (#55119) does not use it: a
  row's score in a ranked Query is final inside the segment, so #55119
  evaluates `post_filter` in segcore before candidate retention.
- **No group truncation below the proxy.** A component that drops groups
  before the final merge may drop a group that would pass `having`. Two
  places truncate today: segcore keeps the per-segment `limit` of an
  aggregation with ORDER BY when the order covers every group key
  (`internal/core/src/query/PlanProto.cpp:675`), and the group reducer stops
  admitting new groups at `groupLimit`
  (`internal/agg/aggregate_reducer.go:418`). With `having`, the proxy sends
  the plan without a limit and builds its reducer with no group limit;
  `offset` and `limit` are applied by the slice operator after `having`.
- **Hidden aggregates.** An aggregate referenced only in `having` is appended
  to the plan's aggregate list after the user's aggregates. QueryNodes
  compute it like any other; the remap step does not copy it to the output.
- **Cost.** Every group of the filtered data reaches the proxy, as in an
  aggregation query without `limit` today. The predicate adds one pass over
  the groups.

No change to QueryNode Go code, segcore, or `milvus-proto` messages: the key
travels in the existing `query_params`, and the plan uses existing fields.

### Other systems

Checked 2026-11-20 against the raw documentation source of each project.

| System | Group filter | Aliases in it |
|---|---|---|
| PostgreSQL | `HAVING` | Not visible: "An output column's name can be used to refer to the column's value in ORDER BY and GROUP BY clauses, but not in the WHERE or HAVING clauses; there you must write out the expression instead" |
| DuckDB | `HAVING` | Visible; listed among its extensions to SQL: "Column aliases in `WHERE`, `GROUP BY`, and `HAVING`" (`docs/2.0/sql/dialect/friendly_sql.md`) |
| Elasticsearch | `bucket_selector` pipeline aggregation: "executes a script which determines whether the current bucket will be retained in the parent multi-bucket aggregation" | Metrics are referenced by the user-given aggregation name through `buckets_path` |

Elasticsearch documents the same evaluation point as this design: "The
bucket_selector aggregation, like all pipeline aggregations, executes after
all other sibling aggregations. This means that using the bucket_selector
aggregation to filter the returned buckets in the response does not save on
execution time running the aggregations."

This design accepts both forms, the alias (DuckDB, Elasticsearch) and the
written-out aggregate (PostgreSQL).

## Design

One model for every virtual column. Each virtual column in `output_fields` is
a projection item with a request-local ID. The proxy assigns the ID, the query
plan carries it, and whichever component evaluates the item emits a column
under that ID. From there the column is handled like a stored field: it is
part of `fields_data`, it is reduced by position and field ID, and the proxy
selects and names it from the projection list.

### Proxy: binder

`translateOutputFields` becomes a binder:

1. Parse each item with `selectItem`.
2. Resolve the item in the input scope to a stored field (existing logic), a
   dynamic key (existing logic), or a virtual column.
3. Build the alias table: output name → projection item. Check uniqueness and
   the alias rules. The set of output names includes every dynamic key that
   the request names explicitly, bare or as `$meta["key"]`.
4. Check virtual-column availability against the request kind.
5. Assign a request-local ID to every virtual-column item, in the order the
   items appear in `output_fields`.
6. Produce three results:

   | Result | Example for `["$seg_id", "title", "$score"]` in a Search | Consumer |
   |---|---|---|
   | Stored-field IDs | `[101]` | Plan, as today |
   | Projection list | `-1000 → $seg_id` (QueryNode), `-1001 → $score` (proxy) | Plan; proxy end step |
   | Final output IDs and names, in user order | `[-1000, 101, -1001]` | Proxy output selection |

7. Resolve `order_by` names in the output scope. In this step an alias of a
   stored field resolves to that field; ordering by a virtual column is
   rejected unless another design (#55119 for `$score`) enables it.

Today a single list, `OutputFieldsId`, serves both as "what segcore reads" and
as "what the proxy keeps" (`task_query.go:1256`). The binder separates them.

The binder stays in the proxy. The alias table is request-scoped and is passed
to the visitor through `ParserVisitorArgs` when a later clause needs it.

### Protocol

**Projection list.** `planpb.PlanNode` gets a repeated projection item next to
`output_field_ids`. An item holds the output ID, which virtual column it is
(an enum; plus the sub-request index for the argument forms), and the result
type. The plan sent to QueryNodes contains the items evaluated there; items
evaluated at the proxy stay in the proxy. In hybrid search every sub-request
plan carries the same items, so a column has the same ID in every sub-result.

Where each virtual column is evaluated:

| Virtual column | Evaluated by |
|---|---|
| `$seg_id`, `$seg_offset` | segcore |
| `$distance` | segcore (captured before any score rewrite) |
| `$score` in Query with a ranker | segcore (#55119) |
| `$score` in Search | Proxy, last step, from the final `Scores` |
| `$score(x)`, `$distance(x)`, `$rank(x)` | Proxy, last step, from the sub-request results |

**Request-local IDs.** Stored fields keep their schema field ID. Virtual-column
items are numbered from -1000 downward in `output_fields` order: the first is
-1000, the second -1001. The number identifies an output item, not a kind of
virtual column: `["$seg_id AS a", "$seg_id AS b"]` yields two items with two
IDs. Components look an ID up in the projection list; none of them interprets
the numeric value. The IDs are not persisted.

Field ID ranges after this change:

| Range | Use |
|---|---|
| 100 and above | Schema fields |
| 0, 1 | System fields (RowID, Timestamp) |
| -1 | "No field" sentinel in several places (for example `internal/proxy/search_agg/types.go:9`) |
| -100 to -999 | segcore-internal hidden columns; -100 and -101 are in use (`internal/core/src/common/Consts.h:42`) |
| -1000 and below | Request-local IDs of projection items |

Positive IDs are not usable: schema field IDs grow as fields are added, and a
QueryNode may briefly hold a newer schema than the proxy that built the plan.
The start constant exists in one place, the binder; `Consts.h` gets a comment
stating the range split. PostgreSQL identifies SELECT output items the same
way, by a per-statement ordinal stored in the plan ("resno should always be
equal to the item's ordinal position", `src/include/nodes/primnodes.h`).

`common.IsSystemField` (`fieldID < 100`) is true for these IDs. Its three uses
on the request path act on schema fields or on the stored-field ID list
(`task_query.go:454`, `typeutil/schema.go:556`, `:567`), and no code on the
result path branches on the sign or range of `FieldData.FieldId`.

**Names.** Between components a column is identified by its ID; `FieldName` is
filled at the proxy from the projection list and the alias table.

**Messages.** No change to `milvus-proto`. Query uses
`RetrieveResults.fields_data`; Search uses `SearchResultData.fields_data`.

### segcore

segcore reads the projection list from the plan and appends the item IDs to
its output list. A lookup function answers "is this output ID a projection
item, and which virtual column". It is separate from `SystemProperty::IsSystem`,
which has about 45 call sites including load and storage paths and means "a
stored system column".

Every output point already has a branch for system fields that builds an
Int64 column from row offsets instead of reading a schema field. The virtual
column branch sits next to it: `$seg_offset` is the offset array itself,
`$seg_id` is `get_segment_id()` repeated.

| Output point | Location |
|---|---|
| Plan parsing: output IDs are looked up in the schema | `query/PlanProto.cpp:571` |
| Retrieve output assembly | `FillTargetEntry`, `segcore/SegmentInterface.cpp:657`-`:717` |
| Retrieve with ORDER BY | `FillOrderByResult`, `segcore/SegmentInterface.cpp:497` (`PhyProjectNode` already emits the offset column for ID -100, `exec/operator/ProjectNode.cpp:179`) |
| Empty results | `FillEmptyRetrieveFields` (`SegmentInterface.cpp:73`); `BuildEmptyRetrieveBatch` (`retrieve_result_export_c.cpp:108`) |
| Output size estimate | `get_field_avg_size` (`SegmentInterface.cpp:902`; it asserts a non-negative field ID today) |
| Arrow transport of a Retrieve result | `PartitionRetrieveResult` (`segcore/segment_c.cpp:1036`): keep projection-item columns in the protobuf header like system fields; the Arrow conversion looks field metadata up in the schema (`:1113`) |
| Fetch by (segment, offset) for the two-phase Query | `FillRetrieveFieldsOrdered` (`retrieve_result_export_c.cpp:193`): per-segment fetch (`:296`), merge (`:398`), batch schema (`:160`), size estimate (`:271`) |
| Search late materialization | `FillTargetEntry(plan, SearchResult&)` (`SegmentInterface.cpp:160`, called from `search_result_export_c.cpp:1301`) |

`$distance` needs one more change, because the per-segment score is rewritten
before it leaves segcore:

1. `PhyRescoresNode::GetOutput` (`exec/operator/RescoresNode.cpp:133`)
   multiplies or adds the boost score into `SearchResult::distances_` in place
   and then calls `sort_search_result` (`exec/operator/Utils.h:198`), which
   permutes `distances_`, `seg_offsets_`, and `element_indices_`. The raw
   distance is not kept.
2. `AsyncSearch` (`segcore/segment_c.cpp:691`) multiplies every distance by -1
   for metrics where smaller is better, after the plan has run. The exported
   `$score` column (`search_result_export_c.cpp:409`) has that sign.

`SearchResult` gets a second vector holding the distance as returned by the
vector search. `PhyRescoresNode` fills it before applying the boost;
`sort_search_result` permutes it with the other vectors; the sign change in
`AsyncSearch` does not touch it. The Arrow export writes it as a `$distance`
column in the metric's natural direction, only when the plan has a `$distance`
item.

### Query path

No QueryNode Go change for virtual columns. A segcore result contains the
projection-item columns in `fields_data` under their IDs, in all three
sub-paths (protobuf, Arrow transport, two-phase fetch), and the reduce
operators treat them like stored fields. On the Arrow path, Go derives the
Arrow column set as "field order minus the columns present in the header"
(`queryutil/arrow_materialize.go:114`), so columns that segcore keeps in the
header need no handling there.

Proxy changes:

| Place | Today | Change |
|---|---|---|
| Output selection (`queryutil/remap_op.go:96`, list built at `task_query.go:1256`) | Keeps only columns whose ID is in `filterSystemFields(OutputFieldsId)`; an ID missing from the result is skipped silently | Use the binder's final output ID list. A missing projection-item ID is an error; a missing stored-field ID keeps today's behavior |
| `complement_fields` (`query_pipeline.go:243`) | Fills `FieldName` and `Type` from the schema by field ID | For projection-item IDs, fill them from the projection list; apply aliases after this step |
| Dynamic-field key removal | None | Last step, after aliases are applied. Runs only when the request has an alias or a virtual column and returns the whole dynamic field; see below |

**Dynamic-field key removal.** Input: the `$meta` JSON column and the set of
alias and virtual-column output names. For each row, delete the top-level
keys in that set and re-serialize. A row is parsed only if its bytes contain
`"<name>"` for some name in the set or contain a backslash (a key can be
stored with JSON escapes); other rows are passed through unchanged. Search
runs the same function in the end operator.

### Search path

Current flow (QueryNode worker, `internal/querynodev2/tasks/`):

1. Each segment result is exported as an Arrow table with `$id`, `$score`,
   `$seg_offset` (`search_task.go:345`).
2. The L0 function chain, if any, runs on the per-segment tables (`:357`).
3. `heapMergeReduce` merges across segments. The merged table keeps `$id` and
   `$score`; the origin of each row is kept in `Sources` as
   `(InputIdx, SegOffset, OriginalIdx)` (`heap_merge_reduce.go:54`). The L1
   chain runs after the merge (`search_task.go:403`).
4. `marshalReduceResult` writes `Ids` and `Scores` to `SearchResultData`;
   `Sources` is not exported (`marshal_reduce_result.go:35`).
5. `lateMaterializeOutputFields` uses `Sources` to read output fields from
   segcore into `FieldsData` (`search_task_go_reduce.go:444`).

Delegator and proxy reduce copy `FieldsData` column by column without looking
at the schema (`segments/search_reduce.go:42`,
`proxy/dql/search_reduce_util.go`).

Changes:

- **Worker.** `$seg_id` and `$seg_offset` come back from step 5 like stored
  output fields. `$distance` is a column of the per-segment Arrow tables from
  step 1; function chains do not write it; after the merge the worker gathers
  it with `Sources.(InputIdx, OriginalIdx)` and appends it to `FieldsData`
  under its ID. `round_decimal` is applied to it as to `Scores`.
- **Delegator / proxy reduce.** No change; the columns travel with the row.
- **Proxy rerank and hybrid assemble without requery.** No change.
  `PickFieldData` (`search_pipeline.go:1577`) and `hybridAssembleOperator`
  (`:1688`) re-select rows from the reduced `FieldsData` generically.
  `NewFieldDataIdxComputerWithSchema` treats a column whose field ID is not in
  the schema as a plain scalar column (`pkg/util/typeutil/schema.go:1078`).
- **Sign.** The proxy's sign restoration (`search_reduce_util.go:810`) acts on
  `Scores` only. `$distance` leaves segcore in its natural direction and is
  not restored.
- **Proxy requery pipelines.** Requery replaces `FieldsData` with the result of
  a second Query by primary key (`search_pipeline.go:1375`). `$seg_id` and
  `$seg_offset` follow the stored scalar output fields: a request with a
  requery lists them in the output fields of that Query and leaves them out
  of the Search plan, so they are computed for the final rows only and do
  not pass through the three reduces; a request without a requery (the
  default policy requeries only for vector and TEXT output fields) carries
  them with the Search rows. The requery runs on the query view of the
  Search with the same timestamps, so it sees the same segments; a row it
  cannot find fails with the existing inconsistent-requery error, which
  retries the Search. The requery returns one column per virtual column
  under its own request-local IDs; the requery operator re-labels them with
  the IDs of the Search's items before the fields enter the rest of the
  pipeline. A requery with projection items stays off the Materialize path,
  which carries schema fields only.
- **`$distance` without a column.** When nothing between the vector search
  and the result rewrites the scores (no rerank, no Boost scorer in the plan,
  no score-writing function chain, no aggregation), the final `Scores` are
  the distances, and `$distance` is
  copied from them as `$score` is; the Search plan does not ask the worker
  for the column. In the other cases the worker returns the column, and a
  requery would drop it: the proxy keeps the column of the reduced result
  and adds it back at the end of the pipeline, by position when the final
  rows are the reduced rows in the reduced order and by (query, primary key,
  element index) otherwise. The same lookup serves the per-sub-request
  columns of hybrid search. With streaming reduce
  ([#55219](https://github.com/milvus-io/milvus/pull/55219)) the proxy
  pipeline starts after candidate reduction, so the reduced result is
  recorded before the pipeline runs.
- **Search with ORDER BY** (`searchWithOrderByPipe`,
  `search_pipeline.go:3619`). The pipeline always requeries and then reorders
  every `FieldsData` column generically (`reorderResults`, `:2573`), so
  `$seg_id` and `$seg_offset` arrive with the requery fields and are
  reordered with them. The node reorders `Scores` with the rows, and
  `order_by` cannot be combined with a rerank or a function chain, so
  `$distance` is taken from the final `Scores` here as well.
- **Search iterator.** An iterator request is an ordinary Search whose
  `QueryInfo` carries iterator state; the proxy derives the continuation bound
  from the final result (`task_search.go:1736`). It uses the same worker path
  and pipelines. Iterator with function rerank is already rejected
  (`task_search.go:1113`), so `$distance` equals `$score` there.
- **Search aggregation.** The aggregation pipeline does not run the end
  operator and serializes hit fields through a field-ID-to-schema-name map
  (`search_pipeline.go:914`). Virtual columns are rejected for aggregation
  requests, consistent with the availability table.
- **Proxy end operator** (`search_pipeline.go:1862`). Today it names columns
  from the schema by field ID and drops every column not in the output list.
  It becomes the place where the projection list is completed:
  1. Evaluate the proxy-stage items: `$score` from the final `Scores`; the
     per-sub-request columns by lookup in the sub-request results.
  2. Check that every projection-item ID of the final output list is present;
     fail the request otherwise.
  3. Select and order columns by the final output ID list; fill names from
     the schema or the projection list; apply aliases.
  4. If the request has an alias or a virtual column and returns the whole
     dynamic field, remove the same-named keys from each row's `$meta` JSON
     ("Dynamic-field key removal" in "Query path").
  5. If the request contains `$distance AS distance`, overwrite `Scores` with
     that column. This runs after step 1 and after the iterator `last_bound`
     is computed.

  `SearchResultData.output_fields` must list the final output names; pymilvus
  treats any listed name missing from `fields_data` as a dynamic-field key.
- **Hybrid sub-requests with rewritten scores.** `$distance(x)` reads the
  `$distance` column of sub-result `x` when that sub-request's scores were
  rewritten on the QueryNode. The binder adds a `$distance` item to the plan
  for this purpose when the user did not request one; it is numbered after the
  user's items and is not part of the final output list.

`SearchResultData.distances` (field 10) exists and the proxy has readers for
it, but no writer was found in this repository. This design does not use it.

### Compatibility

- **Old requests.** Unchanged. Items without `AS` and without `$` resolve
  exactly as before.
- **Error text for names that do not parse.** An item that does not match
  `selectItem` keeps the message it has today, with the parser's message
  appended: `parse output field name failed: <item>: …` on a collection with
  a dynamic field, `field <item> not exist: …` otherwise. Existing client
  tests match on these texts.
- **Explicit `$meta["key"]` items.** The output name changes from the raw
  string to the key. Measured on 2026-11-17 against a local build of master with
  pymilvus 3.1.0rc100, collection with a dynamic field
  holding `color`:

  | `output_fields` | Server response (Query) | pymilvus row |
  |---|---|---|
  | `["color"]` | `output_fields=["color"]`, `$meta` = `{"color":"c1"}` | `{"id": 1, "color": "c1"}` |
  | `['$meta["color"]']` | `output_fields=['$meta["color"]']`, `$meta` = `{"color":"c1"}` | `{"id": 1}` |

  Search behaves the same (`entity` is `{}` for the second form). After the
  change both forms return `color`. A client that reads the raw `$meta`
  column itself sees the same JSON as before.
- **Mixed versions.** An old QueryNode ignores the projection list and
  returns no virtual columns. Two checks make the request fail instead of
  returning rows with a column missing: the reduce input validation requires
  every input to have the same columns in the same positions
  (`queryutil/helpers.go:118`), which catches a mix of old and new nodes; and
  the proxy's presence check on projection-item IDs catches the case where
  every node is old.
- **Old proxy, new SDK.** `$seg_id` is not a valid identifier for the old
  parser; the request fails with a parse error.
- **`having` on an old proxy.** An old proxy does not read the `having` key
  of `query_params` and returns every group without an error. The server
  cannot detect this case. SDK documentation states the minimum server
  version for `having`.
- **Server-returned output name list.** `QueryResults.output_fields` and
  `SearchResultData.output_fields` must list the final output names (aliases
  applied, virtual columns included). Search sets it from the user's raw list
  today (`internal/proxy/dql/task_search.go:1703`). pymilvus, the Java SDK, and
  the REST gateway all treat a listed name that has no matching column as a
  dynamic-field key.
- **SDKs and REST** (decoding of a column that is not in the collection
  schema):

  | Client | Checked at | Behavior | Change needed |
  |---|---|---|---|
  | pymilvus | `1988124c` (2026-11-11) | Query rows keyed by `FieldData.field_name`, decoded by `FieldData.type` (`grpc_handler.py:2428`); Search entities likewise (`search_result.py:79`). `output_fields` strings passed through. | None expected |
  | Java SDK | `fa1c32d3` (2026-11-06) | Search rows built by iterating the server's `output_fields` and matching `FieldData.fieldName` (`SearchResultsWrapper.java:222`); Query rows by field name. | None expected |
  | REST gateway | baseline | Rows keyed by `FieldData.FieldName`, typed by `FieldData.Type`; schema used only to find the primary-key name (`internal/distributed/proxy/httpserver/utils.go:4451`). | None expected |
  | Go SDK (`client/`) | baseline | Columns are built by name and type, but the *request* strings minus schema field names are treated as dynamic keys, and a returned column removes only an entry equal to its own name (`client/milvusclient/read.go:212`, `:271`). `"$seg_id"` works; `"title AS t"` leaves `title AS t` unresolved and fails with "extra output fields" when the result has no dynamic column. | Yes: resolve against the server's `output_fields` or parse the alias |
  | Node SDK | `d3fc4c8` (2026-11-17) | Rows are flat: built-in `score` first, then one key per name in the server's `results.output_fields` (falling back to the `fields_data` names when that list is empty); a name with no matching column is read from the dynamic column (`milvus/utils/Search.ts:624`, `:655`, `:673`). | None expected |
  | Rust SDK | `90336e5` (2026-11-17) | Columnar: each `FieldData` becomes a `FieldColumn` named by `field_name` and typed by `type`, with no schema lookup (`src/v1/data.rs:68`, `src/v1/query.rs:1537`). | None expected |
  | C# SDK | `2c89871` (2026-11-17) | Columns keyed by `FieldData.FieldName`; row form writes one key per output column, then `"score"` only "when no output field is literally named \"score\"" (`SingleResult.cs:129`-`:138`). | None expected |

- **REST Search rows are flat.** The gateway writes the primary key, `distance`,
  and every output column into one map; the built-in `distance` is written
  last and overwrites a user column of the same name. A stored field named
  `distance` has this collision today and is not changed by this design. For
  aliases the collision is closed by the rules in "Names and scopes": the
  aliases `distance` and `score` are allowed only on items whose value equals
  the built-in value after the `scores` replacement, so an overwrite never
  changes the value; the primary-key name is a schema field name and cannot
  be an alias. Element-level results also carry an `offset` key written
  last; the alias `offset` is rejected in collections with a struct array
  field. A stored field named `offset` is overwritten by that key today; a
  request that names `$element_offset` gets no such key (see "Element-level
  requests: element offsets"), and the column is returned intact. The same
  holds for the two SDK row formats that are flat and
  write the built-in `score` before the output columns: Java V1
  `getRowRecords` (`SearchResultsWrapper.java:114`) and the Node SDK
  (`milvus/utils/Search.ts:655`). The C# row form resolves the same collision
  the other way: an output column named `score` is kept and the built-in
  value is not written (`SingleResult.cs:136`).
- **REST writes no `distance` key when a similarity virtual column is
  named.** The rules above close the collision for aliases, but one case has
  no way out: a dynamic-field key named `distance`. A dynamic key cannot be
  aliased, and REST writes it at the same level as the `distance` key, so its
  value is always overwritten. The rule is the one used for `offset` in
  "Element-level requests: element offsets": in a REST Search or hybrid
  search, when any `output_fields` item is `$score` or `$distance` (with or
  without an argument, with or without an alias), the response carries no
  built-in `distance` key. The similarity value is then in the `$` column the
  user named, and field names, aliases and dynamic keys cannot start with
  `$`, so nothing collides. To document for users: a request that names only
  `$distance` has no `distance` key either; the final score needs `$score`
  in the same request. The change is in the REST gateway. The handler uses
  the entry the proxy parses `output_fields` items with to find these
  projection items, and passes `nil` for `scores` when there is one; the key
  is written only when `scores` is non-nil (`utils.go:4728`). Three call
  sites: `handler_v1.go:1036`, `handler_v2.go:2491`, `:2691`. `scores` in the
  gRPC response is unchanged, so SDKs are unaffected. The Node SDK does not
  need the rule: it writes the built-in `score` first and the output columns
  after it (`milvus/utils/Search.ts:701`, `:720`, `075cc30`), so a user
  column of that name replaces the built-in value, and with `$score` named
  the built-in value is under `$score`; both values are returned.
- **REST Query rows have no `distance` key.** Both Query handlers pass `nil`
  for `scores` (`handler_v2.go:1668`, `:1745`; `handler_v1.go:557`, `:637`),
  and the key is written only when `scores` is non-nil (`utils.go:4728`). The
  restriction on the aliases `distance` and `score` therefore applies to
  Search only.

## Relationship to other work

- **#50923.** This step is the access-layer part of phase 0 (grammar entry
  rule, binder, alias table) plus the structure expressions need: the
  projection list in the plan, request-local output IDs, and a branch for
  projection items at every segcore output point. An expression such as
  `price * 0.8 AS d` becomes one more kind of projection item; the binder
  assigns its ID the same way, and segcore evaluates the expression in the
  branch that today copies offsets. A request-level "evaluation stage" per
  item (segcore or proxy) already exists in this step; an expression takes the
  latest stage among its inputs. `$meta["key"] AS name` is such an expression:
  a path extraction over a stored field, emitted by segcore as a separate
  column of type JSON, NULL where the key is absent. `post_filter` without a ranker is not allowed
  by #55119; when expressions exist, a `post_filter` that depends only on
  stored fields can be rewritten by the binder into the `filter` conjunction.
- **#55091 / #55119.** `$score` as a Query output column and the scope table
  come from here. Boost does not need an alias: `post_filter="$score > 0.5"`
  and `order_by` on `$score` reference the virtual column directly, and
  `$score` is not visible in `filter` because the score does not exist when
  the filter runs. The `$score AS ...` examples in #55119 can be replaced by
  plain `$score`. `ranker`, `post_filter`, and exact global ordering stay in
  #55119. This document adds Search and three virtual columns
  that #55119 does not mention; #55119 excludes Search behavior changes.

## Implementation sequence

1. Grammar: `selectItem`, `AS`, aggregate calls, virtual-column tokens and
   argument forms, cache key. Parser tests including contextual-keyword cases.
2. Proxy binder and alias table; stored-field aliases end to end in Query and
   Search (no QueryNode change).
3. Projection list in the plan and request-local IDs; proxy output selection
   by the final output ID list with the presence check; Search `$score`
   (proxy only).
4. segcore: projection-item branch at the Retrieve output points; Query
   `$seg_id` / `$seg_offset`.
5. segcore: Search late materialization branch; Search `$seg_id` /
   `$seg_offset`, from the requery when the request has one.
6. segcore: raw-distance vector and export; Search `$distance`;
   `$distance AS distance`.
7. Hybrid search `$score(x)`, `$distance(x)`, `$rank(x)`.
8. `having`: entry rule and `count(*)` operand; binder for the group output
   scope with hidden aggregates; proxy expression evaluator; `having`
   operator in the aggregation pipelines; no limit below the proxy when
   `having` is present. SDK and REST parameter.
9. Element offsets: the `$element_offset` token; the proxy rejects it before
   execution in a request that is not element-level, converts
   `element_indices` into a column in the last result step and clears the
   field, and expands the rows of an element-level Query per element. Proxy only: no segcore, protocol, SDK
   or REST change for the element offsets. The
   same step adds one rule to the REST gateway: no `distance` key when a
   Search request names `$score` or `$distance`.

Steps 2–9 are independently shippable.

## Test plan

Steps 1–7 are implemented and were tested on development builds (x86-64 and
arm64) with unit tests and end-to-end cases written from the list below. Not
run: a mixed-version cluster and a deployment with several QueryNodes. The
HAVING cases (step 8) have not been run. The element-offset cases (step 9)
were run on #56698 as unit tests and end-to-end cases.

- **Aggregates in the grammar.** Every form accepted by the current regex:
  each of the five functions, mixed case, spaces inside and around the
  parentheses, `count(*)`, empty argument; identical operator, argument, and
  output column name before and after; a field named `count` or `sum` as a
  plain output field and as a filter operand.
- **Grammar.** `a AS b`; `a b` rejected; field named `as`; `a AS as`; `AS` in
  string literals and JSON keys; each virtual column with and without alias;
  arithmetic in `output_fields` rejected with the dedicated message; filter
  and output item with identical text do not share a cached tree.
- **Scopes.** Alias not visible in `filter`; an alias equal to a schema field
  name rejected (returned or not, the item's own field, two fields swapping
  names, the primary key, a vector field, a struct field; aliases of
  aggregates and virtual columns as well); `order_by` on an alias equal to a
  field name rejected; an alias longer than 255 characters or equal to a
  keyword (any casing the field-name check rejects) rejected, contextual
  keywords accepted; the alias `offset` rejected in Query and element-level
  Search on a collection with a struct array field and accepted without one;
  duplicate output names; alias starting with `$`; alias on a
  dynamic key rejected in both the bare and the `$meta[...]` form, with and
  without the alias equal to the key; `color` without an alias unchanged;
  `$meta["color"]` without an alias returns the key `color` in pymilvus, in
  Query and Search; an alias equal to an explicitly requested dynamic key
  rejected (`["title AS c", "c"]`, `["title AS c", '$meta["c"]']`); whole
  dynamic field with a same-named key (`["title AS c", "*"]`,
  `["title AS c", "$meta"]`, `["$seg_id", "*"]` with a row holding the key
  `$seg_id`): the explicit column is returned, the dynamic key is removed,
  other keys are kept, rows without the key are byte-identical, a key stored
  with JSON escapes is removed, a nested key of the same name is kept; the
  same request without alias and virtual column returns `$meta` unchanged;
  aliases
  `distance` / `score` in Search: the three allowed forms accepted, every
  other form rejected; both accepted in Query; alias equal to the primary-key
  name rejected in Search; case
  sensitivity; `order_by` on an alias of a stored field; `*` excludes virtual
  columns.
- **Projection list.** IDs follow `output_fields` order; the same virtual
  column under two aliases returns two columns; virtual columns before,
  between, and after stored fields keep the user's order; a result that lacks
  a projection-item column fails the request.
- **Query.** Each sub-path (protobuf, Arrow transport, two-phase); ORDER BY;
  pagination; iterator; growing and sealed segments; duplicate primary keys
  across segments; only-virtual-column output; aggregation rejected. Returned
  `$seg_id` / `$seg_offset` verified by reading the row back from that
  segment.
- **Search.** With and without requery; L0 / L1 / L2 rerank; group-by;
  element-level; hybrid (placement columns allowed, bare `$distance` rejected);
  `$distance` equals `distance` without rerank and differs with it; `nq > 1`.
  `$distance` with a segcore boost ranker and with an L0 / L1 function chain;
  positive value for `L2` / `HAMMING` / `JACCARD`; growing and sealed segments.
  `$distance AS distance` with rerank: `scores` holds the raw distance, row
  order is by final score, `$score` in the same request holds the final
  score; without the alias `scores` is byte-identical to today; iterator
  `last_bound` unchanged.
- **Hybrid per-sub-request columns.** Argument by field name and by position;
  field used by two sub-requests rejected by name and accepted by position;
  row returned by one sub-request only (NULL in the other's columns);
  `$distance(x)` on a `BM25` sub-request rejected and `$score(x)` accepted;
  RRF: `$score` equals `Σ weight / (k + $rank(x))` computed from the returned
  columns; `nq > 1` (rank and value per query); group-by; element-level;
  with and without requery; aliases `distance` / `score` rejected on the
  argument forms; single-vector Search with `$distance(anns_field)` and
  `$distance(0)`.
- **Element offsets.** Search: `$element_offset` equals the `offset` key of
  the same request without it; with an alias; `nq > 1`; with requery,
  group-by and iterator; growing and sealed segments; empty result. Query:
  one row per matched element; the set of (primary key, `$element_offset`)
  equals the expanded lists REST returns without the column and the rows
  pymilvus expands without it; `limit` equals the number of returned rows;
  paging with `offset`; every kind of field (scalar, vector, struct
  sub-field, dynamic, nullable) has the same value in the repeated rows;
  empty result; an expansion beyond `maxOutputSize` is an error. With the column
  named, no `offset` key in the result, and a stored field named `offset`
  returned together with `$element_offset`, both correct; a request that
  names neither is byte-identical. Hybrid: available for same-struct
  element-level sub-requests, error for any other combination. Errors:
  Search and Query that are not element-level, including with an empty
  result; aggregation; a Query iterator; a collection without a struct array field. REST `distance` key:
  absent when the request names `$score`, `$distance`, `$score(x)` or
  `$distance(x)`, with and without an alias, and a dynamic key and a stored
  field named `distance` are returned with their values; present as today
  when the request names only `$seg_id` or no virtual column; Search, hybrid
  search and the v1 endpoint; gRPC `scores` unchanged.
- **HAVING.** Alias of an aggregate; alias of a group key; group key by
  name; written-out aggregate that is and is not in `output_fields` (the
  hidden one is absent from the result); each of the five aggregates,
  including `avg`; every operator in the table; type errors at bind time;
  NULL aggregate and NULL group key (group dropped unless `is null`);
  stored non-group field, dynamic key, and virtual column rejected; `having`
  without aggregation rejected; without GROUP BY (one row or none);
  groups spread over several segments, QueryNodes, and shards where no
  single part satisfies the predicate and the merged value does; with
  `order_by` on group keys; `limit` / `offset` count groups after `having`,
  including the case where the first `limit` groups in order all fail the
  predicate; result equal to client-side filtering of the same query without
  `having`; requests without `having` byte-identical and still truncated at
  the segment.
- **Compatibility.** Requests without the new syntax are byte-identical;
  mixed-version cluster fails closed; pymilvus row and hit decoding.

## References

- [#50923 Unified expression engine and projection operator](https://github.com/milvus-io/milvus/issues/50923)
- [#55091 Boost scoring, score filtering, and global ORDER BY in Query](https://github.com/milvus-io/milvus/issues/55091)
- [#55119 Design: Boost scoring and global ordering in Query](https://github.com/milvus-io/milvus/pull/55119)
- [#53968 Contextual keywords as field names](https://github.com/milvus-io/milvus/pull/53968)
- [#54282 Grep / QueryScan and computed-result transport](https://github.com/milvus-io/milvus/pull/54282)
- [Azure AI Search: hybrid search scoring, "Unpack a search score into subscores"](https://learn.microsoft.com/en-us/azure/search/hybrid-search-ranking)
- [Azure AI Search: Documents - Search Post (debug info example)](https://learn.microsoft.com/en-us/rest/api/searchservice/documents/search-post?view=rest-searchservice-2026-10-01)
- [MongoDB `$rankFusion`](https://www.mongodb.com/docs/manual/reference/operator/aggregation/rankFusion/)
- [Elasticsearch reciprocal rank fusion](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/reciprocal-rank-fusion)
- [Vespa rank features](https://docs.vespa.ai/en/reference/rank-features.html)
- [LanceDB reranker base class](https://github.com/lancedb/lancedb/blob/main/python/python/lancedb/rerankers/base.py)
- [OpenSearch hybrid score explanation processor](https://github.com/opensearch-project/documentation-website/blob/main/_search-plugins/search-pipelines/explanation-processor.md)
- [Weaviate hybrid fusion source](https://github.com/weaviate/weaviate/blob/main/usecases/traverser/hybrid/hybrid_fusion.go)
- [Qdrant search relevance (formula variables)](https://qdrant.tech/documentation/search/search-relevance/)
- [Weaviate additional properties](https://docs.weaviate.io/weaviate/api/graphql/additional-properties)
- [Qdrant hybrid queries](https://qdrant.tech/documentation/search/hybrid-queries/), [qdrant#10282](https://github.com/qdrant/qdrant/issues/10282)
- [pgvector README](https://github.com/pgvector/pgvector/blob/master/README.md)
- [PostgreSQL SELECT](https://www.postgresql.org/docs/current/sql-select.html)
- [DuckDB friendly SQL](https://github.com/duckdb/duckdb-web/blob/main/docs/2.0/sql/dialect/friendly_sql.md)
- [Elasticsearch bucket selector aggregation](https://github.com/elastic/elasticsearch/blob/main/docs/reference/aggregations/search-aggregations-pipeline-bucket-selector-aggregation.md)
