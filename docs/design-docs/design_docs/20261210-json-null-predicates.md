# JSON NULL and ARRAY subscript predicates

`IS JSON_NULL` matches an explicit JSON null at the document root or at a path.
`IS NULL` on a JSON column checks the column's SQL validity. At a path,
`IS NULL` is `NOT EXISTS`, and `IS NOT NULL` is `EXISTS`.

| Stored JSON column | `doc IS NULL` | `doc IS JSON_NULL` | `EXISTS doc["a"]` | `doc["a"] IS NULL` | `doc["a"] IS JSON_NULL` |
|---|---|---|---|---|---|
| SQL NULL | true | false | false | true | false |
| `null` | false | true | false | true | false |
| `{}` | false | false | false | true | false |
| `{"a":null}` | false | false | true | false | true |
| `{"a":[]}`, `{"a":{}}`, `{"a":""}` | false | false | true | false | false |
| `{"a":1}` | false | false | true | false | false |

These predicates produce valid boolean results. In particular, a SQL NULL
document matches `NOT EXISTS doc["a"]` and `NOT (doc["a"] IS JSON_NULL)`.
The latter also matches missing paths and ordinary values. JSON comparisons
retain their own validity. For example, a number at a path indexed as VARCHAR
is present even when comparison with a string yields `UNKNOWN`. Negating that
comparison still yields `UNKNOWN`. The scalar reader's validity bitmap tracks
comparability. JSON path components use the existing JSON Pointer rules.

For a scalar ARRAY, `arr[i] IS NULL` matches a SQL NULL row, an index outside
the array, or a NULL element. `IS NOT NULL` matches a valid element. The plan
uses distinct opcodes so that an older QueryNode cannot interpret a subscript
test as a test on the whole array.

## JSON path indexes

The persisted `json_index_non_exist_offsets` entry keeps its historical
encoding. New V3 packed indexes add entries for explicit JSON null and for
recursively empty containers. Two metadata flags indicate the presence of
these entries. A false flag records an empty set. Absent flags identify an
older artifact. V1/V2 serialization retains its historical format.

The loader restores exact path presence by setting those positions in the
legacy existence bitmap. The explicit null offsets also produce the result
bitmap for `IS JSON_NULL`. Both bitmaps belong to the cached index storage.
The JSON path reader exposes them independently of the typed child reader.
The loader rejects inconsistent flags, sizes, or offsets before publishing
the storage.

With no exact index on the path, `IS JSON_NULL` reads the original JSON column.
`EXISTS` can use JSON stats to find rows where the path is present. The shared
BSON postings omit explicit JSON nulls, so `EXISTS` checks unresolved rows in
the original JSON column before returning and caching the result.

## Upgrade behavior

Existing filters change results for explicit JSON nulls and recursively
empty containers such as `[null, {}]`. For those values, `EXISTS` and
path `IS NOT NULL` become true, and path `IS NULL` becomes false. To select
both a missing path and an explicit JSON null, use
`doc["a"] IS NULL OR doc["a"] IS JSON_NULL`.

New packed indexes keep the legacy existence entry readable by older
executors. A new executor can use the original JSON column with an older
index. Rebuilding the index in the new packed format enables the exact
bitmaps and avoids that fallback.

During a rolling upgrade the same `EXISTS` plan can select different rows
on different executors. This also affects path `IS NULL` and `IS NOT NULL`.
Avoid relying on these filters for the affected values until all executors
agree, especially for operations that modify the matching rows.

Before sending `IS JSON_NULL` or ARRAY subscript null checks, upgrade the
Proxies and every node executing filters, including QueryNodes serving
sealed segments and StreamingNodes serving growing segments. Older
executors can deserialize the new plan and then fail when they evaluate
it. A query against an empty collection can succeed without evaluating the
predicate. Verify the upgrade using nonempty growing and sealed segments.
Before rolling back, stop submitting the new predicates and let outstanding
requests finish.
