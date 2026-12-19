# Sealed segment load actions

Starting point: #57019 (6a0d8b19eb). The estimator constructs a temporary
resource plan. StageLoadDiff independently selects work from LoadDiff.
Adding a batch to just the second path can silently bypass admission.

Prepare one ordered list of batch actions per prepared plan. Estimate and
execute that list with separate contexts. Keep LoadDiff as owned input, with
no pointers into a temporary or moved plan. Estimate options arrive at the
C API after prepare. Resolve accounting descriptors only during estimation.
Reuse ResourceLedger, the storage projections and the stateless QC estimator.
Never open readers or materialize lazy data just to select an action.

Keep existing batch parallelism. Fields must precede offsets and defaults
must precede local text builds. Drops and publication remain transaction
operations. Interim builds run after drops. Reopen uses the same ordering
without requiring a Go admission call.

## Commit checklist

Each row is a separate review unit. Review the commit before starting the
next row. Fix any blocking finding in a separate small commit.

1. Record scope and verification criteria here.
2. Introduce the action contract and ordered selection. Check empty plans,
   stable order and missing estimate implementations.
3. Store the selection on the prepared plan and pass it through both C API
   estimation and execution. Keep direct loads and both reopen paths working.
4. Migrate JSON stats first. Charge add and replace once each, preserve mmap
   and check unknown sizes. Remove both old selection branches.
5. Move struct offsets after field loading. Preserve retained inputs.
6. Move default fields with their prepared policies.
7. Move text index file loads and preserve created flags.
8. Move local text builds and preserve shared payload accounting.
9. Move index batches with separate add and replace handling.
10. Move V1/V2 field batches with existing binlog policies.
11. Move V3 and external column groups. Preserve lazy attachment, reader
    ownership, shared descriptors and PK accounting.
12. Account for LOB path setup separately from deferred body reads.
13. Move interim builds after retirement. Check drop-only plans.
14. Remove migration adapters and document how to add actions. Check every
    registered action has an estimate and an execution path.
15. Run focused estimator and sealed segment tests. Check stale plans,
    cancellation, failed staging, single publication and repeated estimation.
    Record any gaps, including noisy process-level memory measurements.

## Per-action CI contract

Run one representative execution per registered action in a fresh Linux
process. Warm the fixture, reset its RSS high water mark via
`/proc/self/clear_refs` mode 5, then read `VmRSS` before the action and
`VmHWM` after it from `/proc/self/status`. Include worker completion and
installation in the measurement. Fail if the increase exceeds
`max(1 MiB, 2 × estimated peak memory)`, including scratch and shared demand.

Worker and allocator activity can move RSS even for a lazy action with a
zero payload estimate. The floor applies only to this process-level check.
It can hide small omissions, and reused pages can hide larger allocations.
Test each formula and its batch selection separately with exact assertions.
For a change in accounting, reproduce the discrepancy in a failing test
before fixing it. Check disk-backed bytes separately.
