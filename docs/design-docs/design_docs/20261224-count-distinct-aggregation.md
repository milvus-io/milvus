# MEP: Exact DISTINCT aggregates in Query

- **Created:** 2026-12-24
- **Author:** @MrPresent-Han
- **Status:** Draft
- **Components:** Proxy, QueryNode, Segcore
- **Related issues:** [#53801](https://github.com/milvus-io/milvus/issues/53801), [#53849](https://github.com/milvus-io/milvus/issues/53849)
- **Original proposal:** [Ordered streaming reduction for COUNT(DISTINCT)](https://github.com/milvus-io/milvus/pull/57438)

## Decision

Keep one partial row per group. Each distinct input field contributes one
sorted array of unique, non-null values to that row. Workers and Proxy merge
these arrays by set union. Proxy computes the requested aggregates after
the last union. This lets several expressions share the same deduplication
work while ordinary aggregates still see every qualifying row.

The initial implementation uses complete array cells and the existing
row-based transport. The [ordered streaming proposal](#ordered-streaming-as-a-follow-up)
remains an option for reducing peak memory.

## Query contract

Query accepts DISTINCT as a modifier on a single field in an `output_fields`
expression. The following SQL illustrates a grouped request.

```sql
SELECT category, COUNT(*), SUM(price),
       COUNT(DISTINCT price), SUM(DISTINCT price), AVG(DISTINCT price),
       COUNT(DISTINCT user_id)
FROM orders
WHERE price > 0
GROUP BY category;
```

Visibility, deletes and filters apply before aggregation. Each full group key
defines its own set for each distinct field. Neither `price` nor `user_id`
becomes an additional group key.

| Expression | Input | Result |
| --- | --- | --- |
| `count(distinct f)` | Signed integer, Float, Double or VarChar | Int64 |
| `sum(distinct f)` | Signed integer, Float or Double | Int64 for integers, Double for floating point |
| `avg(distinct f)` | Signed integer, Float or Double | Double |
| `var_pop`, `var_samp`, `stddev_pop`, `stddev_samp` with DISTINCT | Signed integer, Float or Double | Double |
| `min(distinct f)`, `max(distinct f)` | Same as ordinary MIN or MAX | Same as ordinary MIN or MAX |

An all-null field contributes an empty set and preserves its group. COUNT
returns zero for that set. The other functions return NULL. Sample variance
and sample standard deviation also return NULL for a singleton set. Without
GROUP BY, empty input yields one implicit group. Empty grouped input yields
no rows. The scope excludes `count(distinct *)`, multi-field DISTINCT,
result-level `SELECT DISTINCT` and Search aggregation.

## One group, two independent sets

Suppose worker A sees prices 10, 20, 20 and worker B sees 20, 30 for Book.

| Source | Group | COUNT(*) | SUM(price) | Price set | User ID set |
| --- | --- | ---: | ---: | --- | --- |
| Worker A | Book | 3 | 50 | [10, 20] | [a, b] |
| Worker B | Book | 2 | 50 | [20, 30] | [b, c] |
| Merged | Book | 5 | 100 | [10, 20, 30] | [a, b, c] |

The three DISTINCT expressions on price return 3, 60 and 20. The distinct
user count is 3. Adding local counts would give 4 for both sets. Expanding
the sets into separate rows would require extra coordination to preserve
the ordinary count and sum and avoid pairing unrelated values.

## Execution and ownership

1. **Proxy planning.** The [expression parser](../../../internal/agg/aggregate.go)
   separates the modifier from the function. The [logical wrapper](../../../internal/agg/distinct.go)
   declares one `distinct_set` physical aggregate and one unary `SET_UNION`
   rule. The [planner](../../../internal/agg/state_plan.go) shares compatible
   descriptors and assigns one writer per physical slot. MIN and MAX use
   their ordinary plans because duplicate values cannot affect the result.
2. **Segcore.** The [segment operator](../../../internal/core/src/exec/operator/query-agg/DistinctAggregate.cpp)
   lazily allocates a hash set per group, skips NULLs and sorts a snapshot
   for export. This adapts the local accumulation approach from
   [#54340](https://github.com/milvus-io/milvus/pull/54340). A group with no
   values still emits a valid typed empty array. The output column checks
   the array type and takes ownership of the encoded data and offsets.
3. **Worker and Proxy reduction.** The [physical plan](../../../pkg/proto/plan.proto)
   carries field IDs, input types and merge rules. The reducer matches group
   keys and dispatches the bound rule. The set operator keeps one sorted
   run per power-of-two size range in each group. It merges runs in the
   same range, removes duplicates and rechecks the output size. At export
   it combines the remaining runs from smallest to largest. Both global
   and grouped streams retain the same buffer until all children drain.
   Worker, channel and global reductions use the same representation.
4. **Proxy finalization.** Logical outputs keep references to their shared
   set column. COUNT reads cell lengths. Numeric aggregates use typed
   [array visitors](../../../internal/agg/batch_view.go) bound during planning
   to feed the wrapped aggregate's states. The cell index is the group ID,
   so finalization needs no identity selection vector. AVG consumes a sum
   and count here. Floating-point sums use Neumaier compensation per cell.
   Variance uses deviations from a middle value of the sorted cell to
   preserve small differences at large offsets. Arithmetic errors stop
   traversal. These temporary states stay local to Proxy. Ordinary scalar
   input keeps its existing fast path.

The [column executor](../../../internal/agg/core.go) has no DISTINCT-specific
branch. Set union is associative, commutative and idempotent, so worker
arrival order does not affect membership. Mixed requests still require each
ordinary partial to be consumed once. Replaying a partial would double its
ordinary SUM and COUNT contributions.

## Encoding and compatibility

| Input field | ARRAY element type | Protobuf cell payload |
| --- | --- | --- |
| Int8, Int16, Int32, Int64 | Int64 | `long_data` |
| Float, Double | Double | `double_data` |
| VarChar | VarChar | `string_data` |

Widening preserves the input values. Both signs of floating-point zero map
to one value. The set operator requires finite inputs. Segcore reports
`DataFormatBroken` for NaN or infinity, and the Go decoder rejects a
non-finite partial as a data integrity error. MIN and MAX bypass the set
operator and keep their ordinary behavior. Strings compare by bytes.
A cell contains strictly increasing values with no NULL elements.
The decoder checks element type, payload, validity and ordering before
reduction. An empty array and a missing cell have different meanings.

The plan adds `AggregateOp.distinct_set` and
`AggregateMergeRule.SET_UNION`. Deploy compatible workers before enabling
plans with these identifiers. Existing queries keep their current wire
format. The [Query stream](../../../internal/util/queryutil/reduce_stream/query_reduce_stream.go)
splits results at row boundaries. A single group can exceed the chunk target
and remains subject to RPC message limits.

## Resource and correctness limits

- Memory and transfer scale with distinct cardinality and value widths.
  Segcore can hold the hash set, a sorted copy and encoded output at once.
  The segment byte check runs after materialization. Bounding peak memory
  requires accounting across groups, columns and export buffers during
  accumulation ([#48168](https://github.com/milvus-io/milvus/issues/48168)).
- Balanced merging can retain several immutable runs until export. For
  equal-sized disjoint inputs, each value participates in a logarithmic
  number of unions as the number of partials grows.
- A single large cell can delay cancellation during union and export
  ([#57520](https://github.com/milvus-io/milvus/issues/57520)).
- DISTINCT variance and standard deviation report an error if the sum
  of squared deviations (M2) becomes non-finite. This can happen even
  when the normalized result would fit in a double.
- Multiple variance outputs can traverse the same cell repeatedly
  ([#57519](https://github.com/milvus-io/milvus/issues/57519)).
- DISTINCT SUM and AVG report an error if
  an integer running sum exceeds Int64 or a floating-point sum becomes
  non-finite. Later terms could cancel or the average could still fit.
  [#57517](https://github.com/milvus-io/milvus/issues/57517) tracks those
  cases. Large adjacent integers can collapse to the same double during
  variance calculations ([#57518](https://github.com/milvus-io/milvus/issues/57518)).

## Ordered streaming as a follow-up

The original proposal uses two orders. An outer merge orders complete group
keys consistently across children. An inner merge orders the values of each
set within a group. Sorting values alone cannot establish that a group is
complete. The outer merge needs a head or EOF from each child and a common
group-key comparator, including NULL handling.

For each group and set, the inner merge would maintain one cursor per child.

```text
union(inputs, consume):
    heap = first value from each nonempty input
    while heap has entries:
        x = heap.minimum()
        consume(x)
        for each input whose head equals x:
            advance that input, fetching its next block if necessary
            replace its heap entry or remove it at end of set
```

Intermediate consumers would forward unique values. At the final level,
each requested aggregate could consume the same unique values incrementally.
Bounding memory for a single large group would also require a negotiated
transport for a group header and sequenced state blocks with explicit
end-of-set markers. Send ordinary partials once in the header. Validate
continuity, ordering and completion before releasing a group. A chunk
boundary alone cannot signal completion.

With K children and at most B bytes buffered per child, this approach
targets O(K × B) input memory per merge plus cursors and output buffers.
It requires backpressure and can stall on a slow child. Hash repartitioning
offers another way to distribute the work at the cost of an exchange stage.
Neither approach removes the need to transfer overlapping values in general.

## Verification

- Compare grouped and global queries with an independent set per field and
  group. Include overlapping shards, duplicate expressions, ordinary SUM and
  COUNT, multiple sets, NULLs, empty inputs and singleton sample statistics.
- Exercise [Segcore extraction](../../../internal/core/src/exec/operator/query-agg/DistinctAggregateTest.cpp),
  [partial decoding and finalization](../../../internal/agg/distinct_test.go)
  and [two-level stream reduction](../../../internal/util/queryutil/reduce_stream/query_reduce_stream_test.go).
  Check malformed payloads, cancellation and type preservation across chunk
  boundaries.
- Run end-to-end checks with growing and sealed segments, filtered and
  deleted rows, and mixed worker versions. Stress one large group, many
  small groups, different overlap ratios and numeric boundary values.
  Track peak worker and Proxy memory, transferred bytes and merge time.
