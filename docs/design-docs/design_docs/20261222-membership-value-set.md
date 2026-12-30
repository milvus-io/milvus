# MEP: Value sets for large exact IN lists

- **Created:** 2026-12-22
- **Author(s):** @xiaofan-luan
- **Status:** Under Review
- **Component:** Proxy, QueryNode, StreamingNode (segcore), SDKs
- **Related Issues:** [#57340](https://github.com/milvus-io/milvus/issues/57340),
  [#52064](https://github.com/milvus-io/milvus/issues/52064) (subqueries)
- **Released:** not yet

## Summary

A value set is an exact set of int64 or string values that reaches segcore as one
buffer. It is decoded once per plan and shared by all segments of that plan. It
selects the same rows as `field in [...]` and is meant for lists of a few thousand to
a few million values.

There are two ways to use one:

- **A client** builds the set with its SDK and passes it to `membership_match`, like
  a bloom or roaring filter:

  ```python
  ids = build_value_set(doc_ids)  # list of int or list of str
  client.search("chunks", data=[vector], limit=20,
                filter="membership_match(doc_id, {ids}, type=value_set)",
                filter_params={"ids": ids})
  ```

- **Server code** builds the set and registers it with the parser, which then uses it
  for `field in {name}`. The first user will be subqueries. They are planned as an
  extension of `ExecuteDQL`, which so far runs independent searches only. The keys
  returned by one request will filter the next:

  ```text
  0: Query  docs    filter: status == "published"   -> doc_id
  1: Search chunks  filter: doc_id in {result of 0}
  ```

This document covers the value set only. Subqueries are designed separately, and no
server code builds a set yet.

## Motivation

The existing forms have these costs and gaps. The sizes are for one million values:
the heap of the process that builds the filter, and the bytes sent to each QueryNode.

| Form | 36-byte strings | Random int64 | Problem for a large key list |
| --- | --- | --- | --- |
| `TermExpr` | 137 MB heap, 40 MB sent | 81 MB heap, 12 MB sent | One protobuf message per value, and every segment builds its own hash set. |
| Roaring filter | not supported | 159 MB heap, 22 MB sent | Integers only, and at most 262,144 different upper halves (upper 32 bits) per filter, so this one would be refused. |
| Bloom filter | small | small | False positives. They would admit rows that a permission filter must exclude, and `not in` would drop rows that must be returned. |
| Value set | 40 MB heap and sent | 8 MB heap and sent | |

## Public Interfaces

[`membership_match`](./20260822-membership-match-expression.md) gets a third type:

```text
membership_match(<field>, {<blob>}, type=value_set)
```

As before, `type` is optional, because each format starts with its own four bytes.
`not`, query, search, hybrid search, boost filters and delete work as they do with
roaring. `boost_score` in a function chain takes no template values, so no membership
filter works there. How the forms compare:

| | `in` | `bloom` | `roaring` | `value_set` |
| --- | --- | --- | --- | --- |
| Result | exact | approximate | exact | exact |
| Fields | BOOL, INT8 to INT64, FLOAT, DOUBLE, VARCHAR, TIMESTAMPTZ, JSON paths, array elements | INT8 to INT64, VARCHAR, JSON paths | INT8 to INT64 | INT8 to INT64, VARCHAR |
| In delete | yes | no | yes | yes |
| Size of 1 million values | 12 MB for int64, 40 MB for 36-byte strings | 2 MB at 0.5% false positives | 274 bytes if consecutive, 2 MB if spread over 31 bits, refused if spread over 64 | 8 MB for int64, 40 MB for 36-byte strings |
| Suited to | up to about 1,000 values | large sets where false positives do no harm | more than 100,000 integers close together | all other large sets |

Each SDK gets one builder. It sorts the values and drops duplicates.

| SDK | Builder |
| --- | --- |
| Go | `milvusclient.NewValueSetBlob` |
| Python | `build_value_set` |
| Java | `ValueSetUtils.buildValueSet` |
| Node.js | `buildValueSet` |
| C++ | `ValueSetBuilder` |

No membership filter works over REST, which has no way to send bytes in `exprParams`,
or in iterators that do not pass template values on. So far these are both iterators of
Node.js, the query iterator of Go and the older search iterator of Java. The iterators of
pymilvus ignore `filter_params` and need `expr_params` instead.

**Plan.** `Expr` gets the field `value_set_expr = 25`:

```protobuf
message ValueSetExpr {
  ColumnInfo column_info = 1;
  bytes value_blob = 2;
}
```

- **Parser:** the node comes from `membership_match`, or from `field in {name}` when
  the server registered a set under `name` in `ParserVisitorArgs.ValueSets`. The map is
  separate from the template values of the request. A client that passes a set to `in`
  gets the existing type error.
- **Columns:** INT8, INT16, INT32, INT64 and VARCHAR. JSON paths, dynamic fields
  and array elements are rejected. So is a set of the wrong type, except that an empty
  set fits all five: some SDKs cannot tell the type of an empty list.
- **Plan explain:** the node is reported as `value_set`.
- **Limits:** by default a set from a client may have 64 MiB
  (`proxy.maxMembershipFilterSize`), which is 8.4 million integers or 1.7 million
  36-byte strings. All membership filters of a query, search, hybrid search or delete
  together may have 128 MiB, counting every use (`proxy.maxMembershipFilterPlanSize`).
  In `ExecuteDQL` each of the searches has this budget. The request as a whole may have
  128 MiB as well (`proxy.grpc.serverMaxRecvSize`). gRPC refuses a larger one with
  RESOURCE_EXHAUSTED.
- **Logged plans** show the size of a set, never its values.

## Design Details

### Format

The envelope follows the bloom (`MBF1`) and roaring (`MRB1`) ones. All integers
are little-endian. SDKs write this format, so version 1 must stay readable once it has
been released.

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | magic `MVS1` |
| 4 | 2 | version, 1 |
| 6 | 2 | value type: 1 int64, 2 string |
| 8 | 8 | value count |
| 16 | 8 | body length |
| 24 | 8 | reserved, 0 |
| 32 | | body |

- **int64 body:** `count` 8-byte values.
- **string body:** the values back to back in UTF-8, then `count + 1` uint32 offsets
  into them. The first offset is 0, and offset `i + 1` is the end of value `i`, so the
  last one is the number of value bytes. Offsets come last so that the encoder can
  append values as they arrive. Nothing is padded, so they may be unaligned.

Values are strictly ascending. This guarantees uniqueness and allows binary search
directly in the set. Integers are compared as signed numbers, strings by their
UTF-8 bytes as unsigned numbers, with a prefix before the longer value. Java and
JavaScript compare strings by UTF-16 units, which is a different order, so their
builders bring a comparison of their own.

A builder refuses what it cannot represent exactly: strings that are not valid Unicode,
booleans, floating-point numbers, integers outside int64, and a mix of types. If it
cannot tell the type of an empty list, it writes int64. A reader refuses a blob with
bytes after the body or with a reserved field that is not 0.

The same values always give the same bytes. The SDKs and the server share test data
that pins them (`client/membership/valueset/testdata`).

The body has at most 128 MiB. A builder that needs more returns an error, and values
are never dropped. The proxy reports a set or a plan above its limit as "parameter too
large" (1102).

`pkg/util/valueset` is the server's encoder. It drops a value that equals the one
before it. That is enough when rows with the same key lie next to each other, such as
the chunks of one document. Only if the values came out of order does it sort them and
remove the other duplicates. The size limit applies to the distinct values, so values
out of order are sorted when they take up twice the limit. While it sorts, the encoder
needs four to eight times the limit. Primary keys come in order, because a query returns
its rows in primary key order.

**Validation.** The proxy checks a set from a client completely, down to the order of
its values and their UTF-8, and rejects a malformed one as an invalid parameter (1100).
This takes 4 ms for 1 million 36-byte ASCII strings, up to about 100 ms for text of the
same size that mixes short and long characters, and 0.8 ms for 1 million integers. A
query, search, hybrid search or delete that uses the same set several times under one
template name checks it once, unless another set had that name in between.
Without the UTF-8 check, `not` with a set in another text encoding would match every row
that has a value, which is dangerous in a delete. Error messages name a position, never
a value. segcore checks the layout and the order again while it decodes a set. A failure
there is a server error, because the proxy has built or checked the set.

### Execution

segcore builds one plan object from the received plan per request, shard and node.
The object decodes the set once, and all segments share it. A boost filter is not part
of the plan object, but its set is decoded once as well: the search parses the filter
when it scores the first segment and keeps it for the others.

For strings, the decoder builds one sorted array of views into the blob. When a
scan needs a hash table, `unordered_dense::set::replace` takes ownership of this
array. The decoder has already rejected duplicates, so the table keeps every view
in place. Other segments can keep reading the same array through a read-only span
for binary searches and index lookups while the table is built.

An empty set cannot match any row. This also applies when all its integers
fall outside the column's range. If the column is non-nullable or the consumer
treats UNKNOWN like FALSE, segcore returns an all-false bitmap without opening
the column or a scalar index. Under `NOT` on a nullable column, segcore still
checks validity so that NULL rows remain UNKNOWN.

`ValueSetExpr` is a third kind of `PhyMembershipFilterExpr`, next to bloom and
roaring. Those only test rows. A value set can also look its values up in an index,
which gives it two ways to run:

1. **Test each row** against a hash table. The table is built once per plan object or
   boost filter, when the rows to test add up to a 32nd of the number of values. Until
   then rows are looked up in the sorted values, because a few binary searches cost less
   than building the table. Rows that other conditions have excluded do not count, so
   `tenant == 5 and membership_match(...)` needs no table for a tenant with few rows.
2. **Look the values up in an index**, as `in` does. This happens in three cases:

   | Index | Used when |
   | --- | --- |
   | `STL_SORT` | There are at most a quarter as many values as rows in the segment, or the raw column is not in memory. |
   | Trie (MARISA) | The raw column is not in memory. |
   | INVERTED, BITMAP | The raw column is not in memory and there are at most a 32nd as many values as rows, or the segment has no raw column at all. |

The reasons:

- `STL_SORT` can reuse the sorted keys for batched lookups. Value sets use the
  same index reader as `in` (#57571).
  AUTOINDEX also builds this index, for integer and VARCHAR columns with 100 or more
  distinct values (for VARCHAR since 2.6.18).
- `STL_SORT` and Trie can return the value of every row, so the loader may leave
  the column itself out of memory. A scan would read it back in.
- INVERTED and BITMAP take far longer per value than a sorted index, so a scan soon
  beats them. Next to them the loader keeps the column, so it normally is in memory. If
  it is not, because warmup is off or it was evicted, a small set is looked up in the
  index, as `in` does. For a large one it costs less to read the column in and scan it.

Details:

- Integers that the column type cannot hold match no row. They are dropped when the
  set is decoded, so they do not count in the rules above and take up no space in the
  hash table.
- Growing segments that need a lookup are scanned because they have no index
  that can answer `in`.
- For nonempty sets, segcore scans an INT64 primary key in segments sorted by
  that key or with a primary key index. In these segments the loader registers
  user indexes on the key without loading them.
- When only some rows have to be tested, as in an iterative or boost filter, they are
  tested one by one. If the rules above chose an index, the values of these rows are
  read from it. If the index cannot do that cheaply, the whole set is looked up.
- An index lookup returns the result for every row, including rows that an earlier
  predicate has excluded. That is also what `in` does, and AND and OR ignore those
  rows. A row test leaves them untouched, like bloom and roaring.

### Measurements

These measurements informed the lookup thresholds. They predate the changes
to `STL_SORT` in #57571 and the string hash table optimization described above.

**End to end.** Search with pymilvus for the top 20 of 1 million rows with 8-dimensional
vectors, 10 rows per key. The set holds random keys of the collection, at most half of
them, and is filled up with values that no row has. Median time in milliseconds of a
search with a new set and with the same set again, without the time to build the set.
Standalone Milvus on an M-series Mac:

| Field, index | Values | `in`: new / again | value set: new / again | roaring: new / again |
| --- | ---: | ---: | ---: | ---: |
| 36-byte strings, none | 1,000 | 10 / 3 | 9 / 9 | |
| | 10,000 | 24 / 16 | 12 / 12 | |
| | 100,000 | 158 / 143 | 28 / 25 | |
| | 1,000,000 | 2,188 / 1,984 | 133 / 129 | |
| 36-byte strings, `STL_SORT` | 1,000 | 4 / 4 | 3 / 3 | |
| | 10,000 | 17 / 16 | 5 / 5 | |
| | 100,000 | 159 / 166 | 18 / 16 | |
| | 1,000,000 | 2,054 / 2,014 | 109 / 81 | |
| random int64, none | 1,000 | 8 / 3 | 5 / 5 | 15 / 15 |
| | 10,000 | 17 / 14 | 7 / 6 | 27 / 27 |
| | 100,000 | 107 / 98 | 9 / 9 | 60 / 63 |
| | 1,000,000 | 1,339 / 1,322 | 48 / 43 | refused |
| dense int64, none | 1,000 | 8 / 3 | 5 / 5 | 10 / 10 |
| | 10,000 | 17 / 13 | 6 / 7 | 10 / 10 |
| | 100,000 | 103 / 96 | 9 / 8 | 8 / 8 |
| | 1,000,000 | 1,434 / 1,380 | 43 / 40 | 10 / 9 |

- With `in`, most of the time goes into handling one protobuf message per value: the proxy
  sorts them, and every node on the way packs and unpacks them. A cached result in segcore
  does not avoid that.
- Building a set comes on top, once per set. In Python it takes 0.6 s for 1 million random
  strings, 37 ms for 100,000, and 47 ms for 1 million random integers. So for a list that
  is used only once, 100,000 strings take 65 ms instead of 158.
- For a list that is used once the value set wins from about 1,000 values. If the same list
  arrives again and again and the column has no index, `in` stays ahead up to about 5,000
  values here, with 1 million rows, because segcore caches its result. With `STL_SORT` the
  value set wins from about 1,000 values in both cases.

**In segcore.** One segment of 1 million rows with 36-byte keys, 10 consecutive rows per
key, 1% of the values present, raw column in memory. The whole filter in milliseconds,
single thread, best of three to five, on an M-series Mac. `in` gets sorted values, as
the proxy sends them.

| Values | `in`, scan | value set, scan | `in`, `STL_SORT` | value set, `STL_SORT` |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 6.6 | 5.8 | 0.6 | 0.5 |
| 100,000 | 12.2 | 5.9 | 2.7 | 2.1 |
| 250,000 | 21.6 | 6.2 | 5.7 | 4.2 |
| 1,000,000 | 82.8 | 7.4 | 18.4 | 7.3 (scans) |

- The gain is in the scan, because `in` builds its own hash set in every segment. On
  a sorted index the lookup is the same. The value set only saves copying the values
  in every segment, 20 to 30%.
- With the raw column not in memory, 1 million values take 12.4 ms on `STL_SORT`
  (`in`: 18.4) and 154 ms on Trie (`in`: 161).
- INVERTED is slow for a large list: 151 ms for `in` with 100,000 values. The
  value set scans instead if the raw column is in memory. If it is not, a set of a 32nd
  of the rows takes about 55 ms on INVERTED and 5 ms on BITMAP. Reading the column in
  from local files and scanning it takes 22 to 54 ms, and 7 ms once it is in memory.
- Creating and freeing the plan object takes 13 ms for 100,000 values as `in` and
  0.2 ms as a value set; for 1 million, 127 and 2 ms. The first scan builds the hash
  table: 13 ms for 1 million values here, 62 ms on the Xeon below.
- When only 100 given rows are tested, `in` with 100,000 values takes 4.9 ms per
  segment, because it builds its hash set first. The value set takes 0.04 ms.

**The limit of a quarter** comes from a Xeon Gold 6338 with GCC 12, the compiler of
the release images. The table shows the inner loops only, in milliseconds, for 1 million
rows in random order, 36-byte keys and 1% of the values present:

| Values / rows | index, 10 rows per key | scan, 10 rows per key | index, unique keys | scan, unique keys |
| ---: | ---: | ---: | ---: | ---: |
| 10% | 5.0 | 13.9 | 10.4 | 13.1 |
| 20% | 8.5 | 15.2 | 17.4 | 13.9 |
| 30% | 12.1 | 16.4 | 24.1 | 14.5 |
| 50% | 22.2 | 18.3 | 37.5 | 15.6 |

No fixed limit is right for all data. In the measured cases (strings and integers, 1
or 10 rows per key, few or many values present, 100 thousand to 1 million rows) the
break-even lies between a tenth of the rows, for unique keys, and more values than
rows. With a limit of a quarter the chosen way takes on average 20% longer than the
better one, averaged over sets of 10% to 100% of the rows. Any limit between a fifth
and a half does about as well (15 to 22%). In the worst case the lookup takes 1.8
times as long as the scan, or the scan 3.1 times as long as the lookup.

The limit also fits `STL_SORT` of scalar index engine version 7, which stores the index
in blocks and is not the default yet. A lookup gives each block only the values between
its first and its last key (#57442) and takes about as long as in version 6: 3.3 ms
instead of 3.2 for 250,000 values and 1 million rows, 13 ms instead of 12 for 1 million
values and 4 million rows, on the Mac.

An INVERTED index used to copy all strings of a list in every segment before it looked
them up. They are now passed on as they are, also for `in`. From 10,000 values on
tantivy still makes a copy of its own.

### Cost per request

- **Decoding.** Each plan object and each boost filter decodes its set and builds its own
  hash table if it needs one. There is one plan object per shard on every node that
  serves it, one more for each further sub-request of a hybrid search, and a second one
  per node for a two-stage search (off by default).
- **Network.** The set travels to the StreamingNode for planning and then to every
  node that serves the shard.
- **Memory.** With a hash table, a plan object or boost filter needs the blob plus
  about 32 to 48 bytes per string (16 for the shared view and 16 to 32 for buckets)
  or 24 to 40 bytes per int64 value. Without a hash table, the extra cost is 16 bytes
  per string and nothing for int64. A boost filter tests only the hits, usually too few to
  build the table for, unless it also has a condition such as `text_match` that can only
  run over whole segments.
- **Budget.** Every use of a set embeds a copy, whether in the filter, in a hybrid
  sub-request or in a boost filter. `proxy.maxMembershipFilterPlanSize` limits them
  together. With its default of 128 MiB, one million 36-byte keys fit three times.

### What `in` does and a value set does not

An ordinary list is the better choice when it is short: up to about 1,000 values or, if
the same list is sent again and again, a few thousand per million rows to be scanned. This
holds for users and for server code that builds sets, because only `in`

- **prunes:** partitions by the partition key, segments by the primary key and, if
  `queryNode.enableSegmentPrune` is on, by the clustering key, and chunks by their
  smallest and largest value (only storage v2 segments without a manifest);
- uses the **primary key lookup** inside a segment, which pays off for up to about 2,000
  random keys per million rows;
- **deletes by primary key without a query:** `pk in [...]` alone goes straight to the
  delete, also in a collection that is not loaded. A value set needs a query first;
- is accepted for a single value under **partition key isolation**;
- is **cached:** by default the expression cache stores the result of a filter the
  second time it arrives. A value set would need its content in the cache key for that.
  The table shows the time in segcore from the third request on, in milliseconds, for
  one thread that scans eight segments of 1 million rows without an index. The rest of
  the request costs `in` another 10 ms for 10,000 values, more than 100 ms for 100,000
  and about 2 s for 1 million:

  | Values | `in` | value set |
  | ---: | ---: | ---: |
  | 10,000 | 2 | 46 |
  | 100,000 | 15 | 48 |
  | 1,000,000 | 150 | 73 |

## Compatibility, Deprecation, and Migration Plan

- An older proxy rejects a value set as an invalid parameter.
- A QueryNode or StreamingNode that does not know the plan node fails the request with a
  server error. It never ignores the filter.

So a client must not use the type before the whole cluster has been upgraded, as with
other new filter functions. Server code that builds sets on its own must first check
that every QueryNode and StreamingNode supports the node.

Nothing is persisted, so there is no migration.

## Test Plan

- All SDKs reproduce the same golden bytes. The proxy's check accepts them, and the
  server's encoder writes the same bytes for their values. The proxy's check and
  segcore's decoder are each tested with one malformed blob per check. A fuzz test of
  the proxy's check runs by hand; CI only runs its seeds.
- segcore compares every result, including validity, with a `TermExpr` of the same
  values: growing segments, sealed segments without an index, and with an
  `STL_SORT` (in one piece and in blocks), MARISA, INVERTED or BITMAP index, with the raw
  column in memory, not in memory and absent; in batches, in one go, at given rows,
  negated, and next to another predicate in AND and OR. The result of every index is also
  compared with a scan.
- The choice between index and row test is checked on both sides of the limit, and
  so is that a raw column left out of memory stays out.
- Empty sets leave cold columns and lazy indexes untouched when validity is
  unnecessary. Tests cover prefetch, candidate offsets, batched and single-pass
  evaluation, and NULL rows under `NOT`.
- Parser tests cover both ways in, the supported and the rejected columns, empty sets,
  size limits and delete.
- Many boost computations run at the same time on one parsed score function, and tests
  check that a search parses it only once.
- End-to-end tests with the Go SDK compare `membership_match` with the inserted rows,
  and in queries also with `in`: integers and strings, NULLs, sealed and growing
  segments, without an index and with `STL_SORT`, INVERTED, BITMAP, Trie and AUTOINDEX,
  in query, search, hybrid search, boost filter and delete.

## Rejected Alternatives

- **A denser encoding**, with the difference to the previous integer and the length of
  each string as variable-length integers: 1 million 36-byte strings would take 37 MB
  instead of 40, random int64 values 6.8 MB instead of 8, and small consecutive integers
  1 MB. Every builder and decoder would become more complex, and integers close together
  can use a roaring filter. A later version can still add it.
- **128-bit hashes instead of strings:** 16 bytes per value instead of 40, but not
  strictly exact. It stays an option above a few million keys and would be a new
  value type.
- **A bloom filter and an exact recheck:** a search would have to fetch more than
  `limit` rows, and `not in` cannot be supported.
- **Looking values up in a BITMAP index while the raw column is in memory:** it beats
  the scan while the set has at most a few percent to a tenth as many values as rows,
  by a few milliseconds per million rows. BITMAP is meant for columns with few
  distinct values, which a key column rarely is, so the rule leaves it out.

## Follow-ups

- Segments with far fewer rows than the set has values: read the rows back from the index
  and test them, instead of looking up the whole set.
- Prune segments and chunks by the smallest and the largest value.
- Subqueries that return more than a few million keys: place rows with the same key in
  the same shard in both collections, so that a shard needs only its own keys. A value
  set always goes to every shard.
- Store the result of a value set in the expression cache, with a hash of its content
  in the key.
- Turning large user-written `in` lists into value sets needs its own benchmark.

## References

- [membership_match](./20260822-membership-match-expression.md)
- [ExecuteDQL](./20261112-multisearch.md)
- [vector-anchored join](./20260708-vector-anchored-join.md)
