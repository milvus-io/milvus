# Scalar NaN semantics in Milvus

[Issue #53971](https://github.com/milvus-io/milvus/issues/53971) · [PR #53972](https://github.com/milvus-io/milvus/pull/53972)

## Decision

Milvus treats NaN as a valid FLOAT or DOUBLE value. All NaNs compare equal
to each other and sort after positive infinity. The same comparison applies
to scalar predicates, index lookups, grouping keys, extrema and ordering.

```text
-Infinity < negative finite values < -0 = +0 < positive finite values < +Infinity < NaN
```

The sign, payload and quiet/signaling representation of a NaN do not affect
its identity. NULL represents a missing value. A validity bit determines
whether a value participates, even when the payload behind a null happens
to contain a NaN. NULL ordering remains controlled by the query's null policy.

Arithmetic uses the existing numeric operations. A floating operation that
produces a NaN gives a valid NaN to subsequent comparisons. Existing errors
such as an invalid integer conversion or a disallowed division by zero
remain errors.

## Filtering

Use `isnan(price)` to find NaNs in a top-level FLOAT or DOUBLE column. The function
name is case insensitive. It accepts one scalar column. A field named
`nan` or `isnan` remains a legal identifier. The planner lowers this call
to equality against a typed NaN, so an index and a scan use the same
predicate. It adds no new wire operator.

For clients that can bind floating values, the following filters use a
DOUBLE parameter `n` bound to a NaN and a floating list `xs` bound to
`[2, NaN]`. In the table, U means unknown. A filter returns only true rows.

| Filter | NULL | 1 | 2 | +Infinity | NaN |
| --- | --- | --- | --- | --- | --- |
| `price is null` | T | F | F | F | F |
| `isnan(price)` or `price == {n}` | U | F | F | F | T |
| `not isnan(price)` or `price != {n}` | U | T | T | T | F |
| `price > 2` | U | F | F | T | T |
| `price < {n}` | U | T | T | T | F |
| `price >= {n}` | U | F | F | F | T |
| `price in {xs}` | U | F | T | F | T |
| `price not in {xs}` | U | T | F | T | F |

For example, the following PyMilvus calls show how to include or drop
NaNs explicitly. A column-to-itself comparison such as `price != price`
cannot detect NaNs under this order.

```python
client.query(collection_name="items", filter="isnan(price)", output_fields=["id"])
client.query(collection_name="items", filter="price > 2 and not isnan(price)",
             output_fields=["id"])
client.query(collection_name="items", filter="price in {xs}",
             filter_params={"xs": [2.0, float("nan")]}, output_fields=["id"])
```

A raw JSON or VARCHAR string `"NaN"` remains text. For REST filters, use
`isnan(price)` directly. Generic string parameters keep their string
type. There is no new bare NaN literal or implicit conversion of strings
in comparisons.

Typed floating ARRAY elements, including scalar members of a StructArray,
use the same equality and order. Membership ignores invalid elements and
keeps the surrounding row's validity. A valid empty array and a null array
are distinct. Duplicate NaN terms match once. `ARRAY_REMOVE` uses this
equality too. The planner validates integer array operands before folding
logical expressions. A non-finite argument is invalid even when a parent
`true or ...` expression could discard the comparison.

The existing executor cannot compare a whole nested array with a nonempty
array or perform array equality on an element-level nested subfield. These
unsupported forms now fail during planning, including with finite inputs.
For a whole nested array, `IN [[]]` still tests for length zero. Use a
row subscript such as `s[0][tags] == [1, 2]` for inner array equality or
`MATCH_ANY(s, array_contains($[tags], 1))` for element-level membership.

An explicit JSON path `STRING_TO_DOUBLE` cast requires a complete numeric
value, allowing leading and trailing whitespace. The cast accepts `"NaN"`,
`"nan(payload)"` and `"Inf"`. Strings such as `"Nancy"`, `"nanoseconds"`,
`"Infantry"` and `"3x"` have no valid numeric value. The original JSON text
and uncast JSON paths are unchanged. When the selected numeric index
uses this conversion, iterative filtering gathers the index's hit and
validity bits at each requested row offset. Re-evaluating the raw text
would lose the conversion.

## Aggregation and ordering

The default rule for field aggregates is to skip NULL and include NaN.
For an empty set of valid samples, `count(field)` is zero and the other
field aggregates below return NULL. Grouping uses the same rules within
each group and when merging partial results from different segments.

| Operation | Rule |
| --- | --- |
| `count(*)` | Count every selected row, including rows with a null field. |
| `count(x)` | Count each valid sample, including every NaN and both infinities. |
| `min(x)` | Return the smallest valid value. With NaNs only, return NaN. |
| `max(x)` | Return NaN if any valid sample is NaN. |
| `sum(x)`, `avg(x)` | A NaN propagates. Combining both signs of infinity also produces NaN. |
| `var_pop(x)`, `stddev_pop(x)` | A non-finite input produces NaN for a nonempty population. |
| `var_samp(x)`, `stddev_samp(x)` | With fewer than two valid samples return NULL. Otherwise any non-finite sample produces NaN. |
| `percentile_disc(x, p)`, `approx_percentile(x, p)` | Rank NaNs above +Infinity, counting duplicates. The approximate function retains its existing rank guarantees. |
| `percentile_cont(x, p)` | An exact rank returns that endpoint. For interpolation with two nonzero weights, either NaN endpoint yields NaN. One infinite and one finite endpoint yields the infinity. Opposite infinities yield NaN. |
| `ORDER BY` | NaN follows +Infinity ascending and precedes +Infinity descending. Existing secondary keys resolve ties. Placement of NULL is independent. |

For `[NULL, 1, 2, NaN]`, `count(*)` is 4, `count(x)` is 3, `min(x)` is 1
and `max(x)`, `sum(x)`, `avg(x)` are NaN. The continuous median is 2.
To compute a mean excluding NaNs, filter with `not isnan(x)` before
aggregating. This filter still accepts both infinities.

For example, this REST request to `POST /v2/vectordb/entities/query`
computes a per-category average after
excluding NaN and NULL, and ranks the categories by that average.

```json
{
  "collectionName": "items",
  "filter": "not isnan(price)",
  "groupByFields": ["category"],
  "outputFields": ["category", "count(price)", "avg(price)"],
  "orderByFields": ["avg(price):desc", "category:asc"],
  "limit": 10
}
```

Where floating group keys are supported, all NaNs share one group and
signed zeros share another. A null group is separate. This change preserves
the public type restrictions for Query GROUP BY, Search aggregation keys
and DISTINCT. Scalar aggregation over floating values works with supported
grouping fields, including an integer or VARCHAR category. A hidden aggregate
used only for sorting follows the same rules as a returned aggregate.
Partial reduction precedes the global ordering, offset and limit.

## Inputs and outputs

- Typed FLOAT and DOUBLE fields, defaults, array elements and supported bulk
  import paths accept NaN and both infinities. Floating point vectors retain
  finite-component validation. Integer inputs reject non-finite values.
- Native floating values travel in the existing protobuf fields. REST uses
  the JSON strings `"NaN"`, `"Infinity"` and `"-Infinity"` for non-finite typed
  scalar values. Finite values stay numeric and NULL stays JSON `null`.
  The same encoding applies to scalar results nested in arrays and to
  aggregate metrics.
- Scalar keys in a function chain use this order. Final search scores must
  still satisfy their existing finite-score checks. ANN distance calculation,
  vector ingestion, score validation, sampling, geometry parameters and
  policy evaluation are separate from the scalar data contract.

## Implementation

Native and Go comparisons use the same value classes. For a sortable key,
collapse either signed zero to positive zero. Map every NaN to the maximum
unsigned key. For the remaining values, invert the bits of negative numbers
and flip the sign bit of nonnegative numbers. FLOAT uses 32 bits and DOUBLE
uses 64 bits. Existing numeric promotion applies to mixed types. Do not
round a 64-bit integer through a floating key to compare integer operands.

The C++ scalar, SIMD and indexed paths implement the same predicates.
The parser and rewriter use this order to intersect ranges, fold constants
and deduplicate query terms. Sorted index entries, block-directory searches
and membership cursors all require a strict weak ordering. In the original
reproduction, the sorted input `[NaN, 1, 2]` let an `IN [2]` lookup visit
all three rows. The only correct hit is the last row. Comparing with the
native floating `<` alone makes a NaN appear equivalent to every number
in an ordered container.

Use STL_SORT, INVERTED or AUTOINDEX for floating columns. Direct BITMAP
creation on a FLOAT or DOUBLE field or an array of those types remains
unsupported. AUTOINDEX can use the internal HYBRID implementation, which
can select a bitmap for low-cardinality data. Both the cardinality check
and the bitmap dictionary treat every NaN as the same key.

STL_SORT keeps NaN postings, including repeated values across block
boundaries. INVERTED canonicalizes floating terms at the Tantivy V5 and V7
binding boundaries. The chosen positive NaN bit pattern maps to the
greatest term. Queries also account for old negative-zero terms. Canonical
keys never require rewriting raw floating columns. Index-derived values
may use a representative payload or zero sign.

A complete in-memory min/max includes NaN as the maximum when present.
Parquet statistics may omit NaNs. Such bounds cannot exclude a chunk for a
predicate that could match NaN. For example, `price > 10` must keep a chunk
containing `[3, NaN]` even when the reported range is `[3, 3]`. If a
Parquet endpoint is itself NaN, or the interval is inverted, the whole
numeric bound is unusable. Ignore it even for finite predicates. Clustering
uses a stable NaN frequency key. A segment with non-finite clustering
bounds omits its optional pruning entry from the JSON snapshot. The
optional `floatBoundsComplete` flag distinguishes complete finite bounds
from historical summaries. Missing or incomplete bounds keep the candidate.

Extrema use the scalar order throughout local accumulation and reduction.
A non-finite variance input produces a pair of valid NaNs in the mean and
M2 columns. The count still includes the input. This keeps the existing
partial-state shape and distinguishes non-finite inputs from positive
overflow on finite data. Percentiles use the existing signed rank words,
with the largest word assigned to NaN.

## Upgrade and alternatives

**Scalar index engine versions and file layouts stay unchanged.** The
default contiguous and optional blocked sorted layouts both implement the
same comparison. There is no new reader gate, automatic rebuild or switch
to a raw scan for existing floating indexes.

1. Upgrade all readers, writers, query processors and reducers before relying
   on the new semantics. Older components can reject non-finite inputs or
   interpret intermediate states differently. For CDC, upgrade the secondary
   cluster first. The existing WAL messages carry the typed values and schema
   by protobuf. Imports can be parsed independently on each cluster. Wait
   until both clusters have upgraded before writing or importing non-finite
   data or setting a non-finite default.
2. Rebuild indexes that may have been built with NaN values. This includes
   historical floating arrays and explicit numeric JSON casts, even if the
   original top-level scalar validator rejected NaNs. Also rebuild
   `STRING_TO_DOUBLE` indexes that may contain values parsed from a prefix
   of a string, including finite prefixes such as the `3` in `"3x"`.
3. Compare a representative indexed query against the source data after
   rebuilding. Old artifacts can omit a posting, merge unrelated keys or
   store different terms for distinct payloads. The file version alone
   cannot identify or reconstruct such rows. Finite-only indexes retain
   their existing order.

Rejecting NaN on write leaves historical values and computed NaNs
unresolved. Treating NaN as NULL changes counts and loses the distinction
between a missing measurement and a recorded non-finite value. A new
index version would identify newly built artifacts at the cost of
changing version negotiation and handling every legacy floating index.
The selected approach preserves the current formats and explicitly
requires rebuilding affected data.

## Verification

- Verify all comparisons, complements, range endpoints, constant folding,
  validity masks, repeated terms, distinct NaN payloads and signed zeros
  against independent expected row IDs.
- Compare growing and sealed scans with persisted, reopened sorted, bitmap,
  inverted and hybrid indexes. Cover arrays, JSON casts, mmap, asynchronous
  loading, partial blocks and incomplete pruning statistics.
- Check aggregate groups containing only NULL, only NaN, both, or a mixture
  of finite and non-finite samples. Vary segment boundaries and merge order.
  Include hidden sort aggregates, pagination and exact percentile boundaries.
- Exercise gRPC and REST requests, default values, imports, scalar results
  and rejection of non-finite vector elements.
