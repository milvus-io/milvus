# Exact COUNT(DISTINCT) with ordered streaming reduction

Draft for Query · 2026-12-24 · [Aggregate semantics](https://github.com/milvus-io/milvus/issues/53798) · [Distributed reduction](https://github.com/milvus-io/milvus/issues/53799)

## Decision

Keep one logical partial row per group. Each DISTINCT column holds a sorted
set of non-null values. Workers send large sets in bounded pieces. Proxy merges
the sorted inputs and counts each unique value as it passes, so even a single
large group can be counted without building a global hash set.

This addresses peak memory at Proxy. Exact counting still requires reading
every contributing worker's unique values in the general case. Sorting adds
work at the producer and an ordered merge can wait on a slow child.

## Query contract

The first release accepts `count(distinct field)` in Query `output_fields`
for a single Int64 field per expression. The SQL equivalent illustrates the
semantics.

```sql
SELECT category, COUNT(*), SUM(price),
       COUNT(DISTINCT user_id), COUNT(DISTINCT product_id)
FROM orders
WHERE price > 0
GROUP BY category
ORDER BY category
LIMIT 10;
```

Apply visibility, deletes and filters before aggregation. Ordinary aggregates
see every qualifying row. Each distinct expression counts unique non-null
values independently within the complete group key. Repeated expressions
may share a compatible physical state. Results are non-null Int64.

An all-null input column contributes zero and preserves its group. Without
GROUP BY there is one implicit group, even for empty input. Empty grouped
input returns no rows. Reject unsupported types, DISTINCT on other functions,
multiple arguments and cross-request iterator pagination for this feature.
Search and result-level SELECT DISTINCT are outside this proposal.

## One group, two independent sets

Each worker contributes one logical row for Book. The vertical bar inside a
cell marks a possible transport boundary.

```text
Source     Group   COUNT(*)   SUM(price)   user_id       product_id
Worker A   Book        4          60       [1, 3 | 7]    [8, 9]
Worker B   Book        3          40       [2 | 3, 7]    [9, 10]
Result     Book        7         100           4             3
```

The user streams yield 1, 2, 3, 7. Both copies of 3 count once, even across
a chunk boundary. The product streams yield 8, 9, 10. Neither field becomes a
group key. Expanding values into rows would require extra coordination to
avoid multiplying COUNT(*) and SUM or pairing unrelated sets.

## Execution and ownership

1. **Proxy planner.** Parse DISTINCT as an input modifier. Use the existing
   [planner](../../../internal/agg/state_plan.go) to allocate one physical
   slot per compatible set and one writer per slot. Propose `DISTINCT_SET`
   and a unary `SET_UNION` rule in [plan.proto](../../../pkg/proto/plan.proto).
   The operator registers how to encode its state and merge ordered inputs.
   Keep logical output bindings at Proxy.
2. **Segcore and workers.** Reuse the local Int64 state proposed in
   [#54340](https://github.com/milvus-io/milvus/pull/54340). Export sorted
   non-null values, excluding its separate NULL flag. QueryNode and
   StreamingNode workers merge segment contributions locally and emit groups
   in the same total order. They may materialize local sets and sort them.
   Budget for both the sets and sorting scratch space.
3. **Proxy, per vchannel.** Merge the ordered worker streams. Forward each
   group's unique values in bounded blocks to the final reducer. A value
   can recur in another vchannel, so local cardinalities cannot be added.
4. **Proxy, across vchannels.** Run the same ordered union with a counting
   consumer. The terminal operator returns a checked Int64 cardinality per
   group. Finalize ordinary states through their existing bindings and
   assemble output columns in request order.

### Two levels of ordering

The outer merge follows the requested group-key order, appending remaining
group keys as tie breakers. Without explicit ordering use declaration order,
ascending with NULLs last. Use the same typed comparator and NULL handling at
every level. Wait for a head or EOF from each active child, then select the
least group and all children at that key. Once every contribution to this
group is complete, its state can be released.

The inner merge belongs to the set operator. For each physical set slot,
each participating child supplies a strictly increasing signed Int64 stream
across all its blocks. Keep a cursor per child. A block boundary never proves
that a child has finished the set.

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

After advancing all equal heads, every remaining value exceeds x. This
invariant makes each output unique and lets the next level repeat the same
merge. Implement cursors over typed slices and buffer output in batches.
The pseudocode describes ordering, without requiring per-value framework
dispatch or boxing.

## Changes to the current framework

[ReduceStream](20261106-streaming_reduce.md) already supplies request-scoped
receives, cancellation and two Proxy reduction levels. Today the
[Query stream](../../../internal/util/queryutil/reduce_stream/query_reduce_stream.go)
uses unordered reduction for aggregation. The ordered GROUP BY proposal in
[#55861](https://github.com/milvus-io/milvus/pull/55861) covers the outer
merge. Group ordering alone gives no ordering guarantee inside a set.

The [existing extension test](../../../internal/agg/distinct_state_test.go)
unions complete array cells. Calling that implementation for every block
would still retain the full set. Extend physical operator binding with an
optional ordered merge over input cursors. The stream coordinates group
boundaries, slot order and backpressure. The planner selects this path only
when every streaming slot has an independent merge rule and each remaining
rule can run on complete ordinary columns. The operator owns comparison of
values, union and terminal counting. No reducer switch on aggregate names
is needed.

Keep the existing [column executor](../../../internal/agg/core.go) and
`BatchView` for ordinary states. Merge their columns exactly once per child
group, following the compiled rule order. For a streaming slot, bind the
intermediate output to a block writer and the terminal output to the logical
operator's cardinality column. Bind that column directly into the final
projection. Never pass a terminal count back to `SET_UNION` or rebuild the
array for Finalize. Preserve the ordinary fast path for other queries.

## Bounded transfer

Today's [worker](../../../internal/views/viewquery/server.go) splits a
materialized result at row boundaries. A single large array can exceed the
chunk target. Add a negotiated aggregate payload to
[QueryOnViewStreamResponse](../../../pkg/proto/view.proto) and represent
the same fragments on the in-process streams. The protocol uses two
fragment types.

| Fragment | Contents | Frequency |
| --- | --- | --- |
| Group header | Complete group key and ordinary partial columns | Once per contributing child group |
| State block | Physical slot, sequence number, typed values, end-of-set flag | One or more per streaming slot, in plan order |

A header starts a group. The last block of the last planned slot closes it.
An empty set has one empty final block. Sequence numbers start at zero for
each slot. Pack consecutive fragments into messages up to the encoded byte
budget. Validate slot order, continuity, type, strict ordering and completion.
Reject malformed input, premature EOF or an indivisible oversized header.
Account for request metadata once. Consume blocks as they arrive and allow
the next group header only after the preceding group closes.

Produce and release blocks on demand. Building a slice of all fragments or
concatenating them before merge defeats the memory bound. Limit each child to one buffered chunk.
With K children and a decoded chunk budget B per child, one merge needs
O(K × B) input bytes, O(K) cursors and one output chunk.
Account separately for both Proxy levels,
RPC buffers, group keys, ordinary states and final results. Worker-local
state can still grow with local cardinality. Total transfer scales with the
sum of local distinct counts. Enforce per-request budgets and check
cancellation during collection, sorting, refill and merge.

## Compatibility and failure handling

- Negotiate ordered fragments across every participant before dispatch.
  Reject unsupported execution paths, including mixed versions without the
  capability, disabled streaming and plans requiring a percentile rescan.
  Existing queries keep their current protocols.
- Preserve [shard retries](../../../internal/views/queryclient/shard_client.go).
  Until its first output (including metadata), a failed vchannel may
  discard its attempt and retry. After emission, propagate failure and discard the
  parent attempt before retrying. Replaying a header would double-count ordinary states.
- Apply OFFSET and LIMIT to complete final groups. Allow early termination
  only at a group boundary when the merge order satisfies the request.
  A global count must drain all inputs. Never truncate a set, approximate
  a result or return a partial count on overflow, cancellation or exhaustion.

## Alternatives and validation

The order-preserving merge follows the principle of PostgreSQL
[Gather Merge](https://www.postgresql.org/docs/current/how-parallel-query-works.html).
[Local DISTINCT followed by coordinator aggregation](https://docs.citusdata.com/en/stable/develop/reference_sql.html)
is simpler for small inputs. Gathering complete sets concentrates memory at
Proxy. Hash repartitioning could distribute that work but requires an exchange
stage. Future VarChar support needs an agreed comparator, lossless encoding
and a policy for one oversized value.

Validate against a single-node exact reference using real Segcore output
across growing and sealed segments, workers and vchannels. Cover repeated
values across blocks, multiple independent sets, composite and NULL keys,
empty input, deletes, pagination, late errors, cancellation and retries.
Inject missing and reordered blocks and exercise mixed versions.

Compare with whole-set union for one large group, many tiny groups and
different overlap ratios. Vary fan-in and block size. Measure peak worker
and Proxy memory, wire bytes, first output latency and total time. With fixed
fan-in and block size, increasing distinct cardinality in one group should
leave Proxy merge memory bounded. Check ordinary COUNT and SUM for regressions.
