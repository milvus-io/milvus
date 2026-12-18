# MEP: Bound per-segment groups for ordered extrema

- **Created:** 2026-12-15
- **Author(s):** @Thor-ChenBiao
- **Status:** Under Review
- **Component:** QueryNode, Proxy
- **Related Issues:** #56656
- **Released:** Unreleased

## Summary

Keep at most K distinct candidates per segment for eligible extrema queries. K is the requested offset plus page size.

## Motivation

A short page ordered by a per-key maximum can require an intermediate group for every matching parent. For this order the segment can discard keys that cannot reach the requested prefix.

## Public Interfaces

The user supplies the original filter, grouping, order and page. The proxy adds an optional internal `Aggregate.extrema_topk` hint for a single `MAX DESC` or `MIN ASC` with one ascending tie key. Workers receive no ordinary row limit.

## Design Details

For any global top-K key, consider a segment where the key attains its maximum. If K distinct keys ranked ahead of it there, all K would still rank ahead globally. Their maxima can only improve, and the tie-breaker is identical. MIN ascending is symmetric. This proof allows a key to appear in several segments.

Segcore checks for an int64 primary key, a non-nullable float or double measure and a positive K within the group quota. Unsupported plans follow the existing grouping path. The operator scans every selected element, combines adjacent duplicates and keeps the best score per retained key in an ordered set. Updates cost O(log K) with O(K) state per segment.

As in grouped MAX and MIN, NaNs never update the accumulator. A group containing only NaNs retains the input type's lowest finite value for MAX or highest finite value for MIN.

The regular reducer merges partial extrema and the proxy applies the offset once. The union of segment candidates can still exceed downstream quotas.

## Compatibility, Deprecation, and Migration Plan

No storage or public API change. Older workers with element projection ignore the hint and return all groups subject to existing limits. Older plans use a zero hint.

## Test Plan

Compare merged candidates with a full group and sort across repeated keys, ties, both directions, and varied page sizes. Test growing and sealed segments with and without an element filter. Check planner exclusions and missing hints.

## Rejected Alternatives

Local truncation for sums, counts or averages can lose groups whose contributions are split across segments. Truncating before grouping also lets duplicate keys displace valid results.

## References

[Grouped query ordering](https://github.com/milvus-io/milvus/issues/56656) and [StructArray support](https://github.com/milvus-io/milvus/issues/42148).
