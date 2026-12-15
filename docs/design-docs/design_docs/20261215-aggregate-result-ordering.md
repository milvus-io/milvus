# MEP: Order grouped StructArray results after reduction

- **Created:** 2026-12-15
- **Author(s):** @Thor-ChenBiao
- **Status:** Under Review
- **Component:** Proxy
- **Related Issues:** #56656
- **Released:** Unreleased

## Summary

Resolve StructArray group keys and projected aggregate expressions against finalized output columns in the proxy.

## Motivation

A group can receive contributions from multiple shards. Selecting a page of shard-local counts or averages can discard a global winner.

## Public Interfaces

An order grouped by `id` can request `max(items[price]):desc` when the output includes `max(items[price])`. Ordering by a child grouping key is also supported. Missing group keys are appended in ascending order to break ties.

## Design Details

Use the final-result path for a child grouping key or a sort expression referencing a child field. Keep ordinary scalar queries on the existing path. Reject incompatible percentile combinations. Resolve expressions against typed results, including explicit null positioning.

Send neither a physical sort on the child array nor a page boundary for partial states. Reduce groups, finalize the requested values, then select the first offset plus limit rows. Strip hidden grouping keys after slicing. An empty page retains the projected scalar types. This path retains the full set of partial groups subject to existing quotas.

## Compatibility, Deprecation, and Migration Plan

No new wire fields or storage changes. The workers must already support element projection. Upgrade the proxy before using this ordering.

## Test Plan

Check counts that win only after merge, differently weighted averages, ties, hidden grouping keys, null order, out-of-range offsets and scalar dispatch.

## Rejected Alternatives

Sorting on a physical array field compares the wrong values. Sorting on partial sums gives incorrect results for averages.

## References

[Aggregate ordering](https://github.com/milvus-io/milvus/issues/56656) and [related work on scalar ordering](https://github.com/milvus-io/milvus/pull/56583).
