# MEP: Aggregate scalar children of a StructArray

- **Created:** 2026-12-15
- **Author(s):** @Thor-ChenBiao
- **Status:** Under Review
- **Component:** QueryNode, Proxy
- **Related Issues:** #42148
- **Released:** Unreleased

## Summary

Project matching elements of one StructArray into bounded scalar batches for the existing aggregation operators.

## Motivation

An order contains a list of items. Computing the highest price of a matching item per order currently requires moving values to the client or maintaining a separate collection.

## Public Interfaces

Use a child key such as `items[category]` or a measure such as `max(items[price])`. Parent keys repeat per selected element. A row predicate retains all elements of each matching row. An element predicate selects individual items.

## Design Details

The proxy validates a single array scope and rejects parent measures mixed with child columns. Combining a child measure with `count(*)` requires a child grouping key or an explicit element filter to make the counting unit clear. Ordinary arrays retain their existing semantics.

Projection shares runs of matching elements across siblings, resuming within a parent if needed. A batch holds at most 32,768 elements. Sealed segments use ordered reads from the request snapshot. Growing segments read pinned chunk views. Null and empty parents contribute no rows. Child nulls follow scalar aggregate rules.

Partial states and the distributed reducer retain their existing layouts and group limits.

## Compatibility, Deprecation, and Migration Plan

No storage or protobuf change. Upgrade all query workers and proxies before using child expressions. Stop issuing them before rolling back.

## Test Plan

Compare with a scalar expansion on growing and sealed data. Cover sparse filters, null siblings, empty parents, chunk and batch boundaries, mismatched arrays and ambiguous counts.

## Rejected Alternatives

Expanding every matching element up front makes projection memory proportional to the total match count.

## References

[StructArray support](https://github.com/milvus-io/milvus/issues/42148)
