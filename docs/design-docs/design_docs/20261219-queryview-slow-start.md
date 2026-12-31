# MEP: Slow start for optional QueryView placement

- **Created:** 2026-12-19
- **Author(s):** @Hanaroku152
- **Status:** Draft
- **Component:** Coordinator
- **Related Issues:** #56603

## Summary

Gradually expose the capacity of newly eligible QueryNodes to optional optimization.
Mandatory placement always sees the original load and demand.

## Motivation

An empty node can attract many segments in the first scale-out pass. If a
failure occurs during the ramp, recovery can fill the node before its virtual
load expires. Carrying that offset forward can move recovered segments away again.

## Public Interfaces

Set queryView.balancer.slowStartWindow to a positive duration such as 5m.
The default is 0s (disabled). Negative or malformed durations are rejected.
The window is sampled on existing planning passes. No new timer is introduced.
Use a duration longer than the expected interval between passes.

## Design Details

The serialized policy remembers eligible node IDs and their resource groups.
The first snapshot after startup or a window change establishes a baseline.
A subsequent join starts at group demand for the previous eligible count divided
by that count. Simultaneous joins share this reference. A group with no prior
members starts without offsets. Each offset decays linearly to zero.

For optional allocation, add each offset to its node's projected base and add
the sum of group offsets divided by group size to the mean. Apply the same
translation to the single-move pruning bound. Local concentration, fanout,
migration cost and published target rows remain unchanged. This is a scoring
preference and cannot guarantee a hard cap on transfers.

On membership loss, compute the mean B of stable peers from published targets.
Cap the offset at min(current offset, max(0, B - node load)) and preserve its
original deadline. Drop the offset if no stable peer remains.

Recovery can span bounded batches. Detect displaced nodes from the Up view,
since the target cache already excludes unavailable nodes. Within a batch,
optional scoring can preview caps using preceding mandatory placements.
These predictions never update the stored ramps. Remember the published load
of ramping nodes in affected groups for one planning interval. If the next
snapshot shows an increase, recompute the group's caps using its published
targets. A dropped prepare with unchanged targets leaves the ramps untouched.
The signal measures net load changes, not individual prepare acknowledgments.

State is in memory and scales with node count. There is no per-collection ramp,
second queue, wire change or persistent metadata.

## Compatibility, Deprecation, and Migration Plan

Existing installations retain their scoring configuration. Set the window to
0s to disable the feature. Restarting or rolling back requires no data migration.

## Test Plan

Compare first-pass scale-out placement with an unramped control, then check
expiry. Compare every mandatory destination during simultaneous join and loss.
Check subsequent optional placement, group isolation, decay deadlines, missing
reference peers and configuration refresh. Cluster-level loading latency and
throughput remain to be measured.

## Rejected Alternatives

Keeping the full offset after recovery can encourage reverse moves. Cancelling
all ramps immediately exposes idle capacity in a single pass. Cancelling only
on recovery recipients can concentrate optional work on those nodes.

## References

- [Issue #56603](https://github.com/milvus-io/milvus/issues/56603)
- [Balancer scoring](qviews/balancer_scoring.md)
