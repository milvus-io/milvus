# MEP: Query ORDER BY on JSON paths and dynamic fields

- **Created:** 2026-12-31
- **Status:** Draft
- **Component:** Proxy, QueryNode, Segcore
- **Related design:** [Query ORDER BY](20260203-query-orderby.md)

## Summary

A scalar Query can sort by a path inside a JSON field or by a key of the dynamic field. Segcore turns the value at the path into an order-preserving string key. The existing ORDER BY pipeline then sorts, merges and paginates by that key as it does for a VARCHAR field.

## Public interface

```json
{
  "collectionName": "products",
  "filter": "id > 0",
  "orderByFields": ["meta[\"price\"]:asc", "meta[\"spec\"][\"weight\"]:desc:nulls_last", "color", "id"],
  "outputFields": ["id"],
  "limit": 20,
  "offset": 40
}
```

- An item is `path[:asc|desc[:nulls_first|nulls_last]]`. Defaults do not change: ascending puts NULLs last, descending puts them first.
- A path means the same as in a filter expression, because the same parser resolves it: `meta["a"]["b"]`, `meta["list"][0]`, `$meta["color"]`, or the bare dynamic key `color`. A declared field wins over a dynamic key of the same name.
- Quoted keys can contain `,`, `:`, `(` and `)`.
- Sort keys that are not in the output fields are not returned.
- As for other fields, rows that tie on every key have no guaranteed order. Add the primary key as the last key for stable pages.

In a collection with a dynamic field, an unknown bare name used to be rejected. It is now a dynamic key, as it is in filters. If no row has the key, all rows tie as NULL.

### Order of values

| Value at the path | Order |
| --- | --- |
| Boolean | `false` < `true`, before all numbers |
| Number | By exact decimal value, before all strings. `1`, `1.0` and `10e-1` tie. `9007199254740992` < `9007199254740993` |
| String | Bytewise on the decoded UTF-8 text, like VARCHAR |
| Missing path, JSON `null`, object, array, NULL document, field added after the segment was written without a default value | NULL |

An object or array sorts as NULL because one such row should not fail a query over schemaless data. Invalid JSON that is met while reading a path fails the query, because skipping it would hide corrupted data. The parser is lazy and does not check the rest of the document.

A sort key holds nonzero numbers with a magnitude in `[1e-2147483649, 1e2147483647)`. If a selected row has a number outside this range at a sort path, the query fails with segcore `InvalidParameter` (2042), which clients see as an input error that names the path. NULL or a tie would silently return a wrong top row. Rows that the filter excludes and paths that are not sort keys are not checked.

### Rejected requests

The Proxy rejects all of these with `ErrParameterInvalid`: a whole JSON field or `$meta`, a subscript on an ARRAY, struct array or scalar field, a malformed path, an unknown name in a collection without a dynamic field, and a path in a query with GROUP BY or aggregates. Iterators with ORDER BY stay unsupported. Search ORDER BY is unchanged.

## Design

### Plan

`planpb.OrderByField` gets one field:

```proto
ColumnInfo json_path = 4;  // the JSON field and a non-empty nested_path
```

When it is set, `field_id` is a reserved negative ID (`common.OrderByPathFieldIDBase - i` for item `i`). It names a hidden nullable VARCHAR column that holds the sort keys. Every item has its own ID, so two paths in one JSON field give two columns. The reducers find sort columns by field ID and need no new code path.

### Execution

```text
FilterBits -> Mvcc -> Project[pk, sort keys, offset] -> OrderBy(limit + offset)   each segment
  -> fetch output fields for the surviving rows
  -> QueryNode reduce -> delegator reduce -> Proxy: deduplicate, sort, slice, drop hidden columns
```

`ProjectNode` reads the JSON field for all matching rows in batches of 1,024, parses each document once for all paths into it, keeps only the keys and checks for cancellation between batches. Growing and sealed segments use the same snapshot read.

The result is the global TopK. A segment sorts all of its matching rows before it cuts to `limit + offset`, and every later reduction compares the same bytes. A row dropped at any level therefore has at least `limit + offset` rows ahead of it or tied with it. As for scalar keys, deduplication by primary key across segments happens after the segment cut.

A segment returns at most `limit + offset` rows with one key per path. JSON documents leave the segment only when the request returns them. The dynamic-field projection of the output is independent of the sort keys: ordering by `$meta["a"]` and returning `$meta["b"]` returns only `b`.

### Sort key encoding

A path can hold a different type in each row, and no scalar type holds both int64 and double without loss. The key is a string whose bytewise order is the sort order.

| Value | Key |
| --- | --- |
| `false`, `true` | `b0`, `b1` |
| Number | `n`, sign (`0` negative, `1` zero, `2` positive), exponent, digits |
| String | `s` and the decoded text |

A nonzero number is written as `0.d1d2d3... * 10^E` with `d1 != 0`. The exponent is `E + 2^31` as eight hex digits, followed by the digits without trailing zeros. For a negative number, exponent and digits are complemented and `~` is appended, so that larger magnitudes sort first. For example, `1.5` becomes `n2` `80000001` `15`. The key is built from the number's text in the document and never passes through a double.

Keys from different nodes are compared with each other, so the encoding is a wire contract. A change needs a new plan field.

## Compatibility

| Proxy | QueryNode | Path query | Other queries |
| --- | --- | --- | --- |
| Old | New | Rejected by the Proxy, as before | Unchanged |
| New | Old | Fails: the reserved ID is not in the schema | Unchanged |
| New | New | Supported | Unchanged |

An old node ignores `json_path` and cannot resolve the reserved ID, so it returns an error and never a wrongly sorted page. During a rolling upgrade, path queries can fail until all QueryNodes are upgraded. Stored data and indexes do not change.

## Limitations

- Sorting reads the JSON field of every matching row and keeps one key per row and path in memory, without using JSON indexes or shredded columns. The cost is that of ORDER BY on a VARCHAR field plus JSON parsing. Use a selective filter on large collections. The [missing sort-row guard](20260203-query-orderby.md#124-known-limitation-missing-segcore-sort-row-guard) applies here too.
- One selected number outside the [supported range](#order-of-values), such as `1e2147483648`, fails the query. The range is far wider than that of a double, and a filter can exclude the row.
- A key that is written with escape sequences in the document, such as `"\u0061"` for `a`, is not found by its path and sorts as NULL.

## Test plan

- **Encoding (C++):** numeric order around 2^53 and 2^64, equal numbers in different notations, exponents at and beyond the bounds, type order, NULL cases, corrupted documents.
- **Segment (C++):** sealed and growing segments with limit below the row count, best rows in the last read batch, two paths in one field with projected dynamic output, a field added after the segment, a number outside the supported range, invalid plans.
- **Reduction (Go):** QueryNode, delegator, stream and Proxy reductions with NULLs, adjacent large integers, offset and hidden keys.
- **Parsing (Go):** separators inside quoted keys, field precedence, every rejected form.
- **End to end (Python, REST):** mixed values over two shards with sealed and growing data, all directions and NULL placements, pages compared with a reference order.

## Rejected alternatives

- **Send JSON documents to the Proxy and sort there.** This transports every matching document, and a limit before the sort gives wrong results.
- **Cast paths to DOUBLE.** Adjacent integers beyond 2^53 become equal, and strings cannot be sorted.
- **Return typed columns per path.** The type differs per row and per segment, so every reducer would need a new variant comparison.
