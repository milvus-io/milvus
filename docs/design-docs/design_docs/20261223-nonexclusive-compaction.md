# Non-exclusive L0 and Mix compaction

**Proposed on 2026-12-23** · DataCoord, DataNode, DataView and StreamingNode

This proposal allows ordinary L0 compaction and protected Mix compaction
to run on the same VChannel. It changes how DataCoord accounts for delete coverage.
It preserves the existing WAL delete semantics and QueryView replay interface.
The protocol below requires new metadata and admission checks. Enabling
segment change staging alone does not enable it.

| Decision | Contract |
| --- | --- |
| L0 compaction pushes | Apply deletes to eligible current bases and advance each checked target independently. |
| Mix compaction pulls | Read the missing deletes directly from L0 alongside frozen input data and deltalogs. |
| The Delta watermark governs retirement | Keep L0 available for reuse until every protected base covers the file and readers have released it. |
| Segment Change Group protects coverage | Reserve the rewrite's lower bound before dispatch. Transfer protection to the published outputs without a gap. |

## Motivation and example

The [scheduler](../../../internal/datacoord/compaction/inspector.go) excludes
L0 compaction and Mix compaction on the same channel. [Staging](20260909-datacoord-segment-change-staging-design.md)
also defers ordinary L0 work on channels with unpublished groups. Long-running
rewrites, private sorts and index builds can delay delete materialization.

Removing these exclusions alone would break two assumptions.
[L0 compaction completion](../../../internal/datacoord/compaction/task/l0.go) can retire
its inputs, and [Mix compaction completion](../../../internal/datacoord/meta/meta.go)
can take the minimum cursor from the parents available at completion. Concurrent
L0 compaction can change those parents **after** Mix compaction reads its inputs.

Consider two parents with cursors 100 and 150. A rewrite reads through 200.
While it runs, a delete at 230 arrives and L0 compaction advances both parents to 250.
Assume the WAL publication bound is at least 250 and no other work constrains
the shard.

| Event | Selected bases | Durable L0 coverage M | Rewrite bound R | Shared replay start F | Delta watermark G |
| --- | --- | ---: | ---: | ---: | ---: |
| Reserve the Mix compaction plan and freeze its inputs | S1@100, S2@150 | 200 | 100 | 100 | 100 |
| L0 compaction commits to both parents and DataView reflects the updates | S1@250, S2@250 | 250 | 100 | 100 | 100 |
| Mix compaction stages S3@200 and waits for readiness | S1@250, S2@250 | 250 | 100 | 100 | 100 |
| Publish S3 and release the reservation | S3@200 | 250 | none | 200 | 200 |
| Ordinary L0 compaction covers the suffix on S3 | S3@250 | 250 | none | 250 | 250 |

Stamping S3 with 250 would skip the delete at 230. Publishing S3 at 200 is
safe if QueryView can replay the required TransformLog suffix and the L0
suffix is still available for L0 compaction. QueryNode applies relevant entries after
the loaded base's cursor through the requested read time before serving.
Publication requires no additional catch-up compaction.

### Alternatives considered

* **Keep channel-wide exclusion.** This works with task-owned L0 retirement
  but couples delete progress to the duration of every rewrite.
* **Catch up to the latest parent cursor at publication.** Another L0 compaction
  task can move that target again while the group waits. Freezing a proven prefix
  bounds rewrite work and makes suffix replay explicit.
* **Reserve T instead of B.** A successful pull may eventually justify a
  higher bound. Holding B through publication keeps failure, retry and private
  Sort on one rule, at the cost of retaining more history during long builds.

## Coverage and watermarks

A **DeltaFact** is a delete with collection, VChannel, partition scope,
primary key and effective delete TimeTick. Ordinary immutable L0 files carry
these facts in the first version. Both paths share them by reference. No
second delete store or WAL record is required.

Use the same effective TimeTick domain throughout one VChannel.

| Symbol | Meaning |
| --- | --- |
| C(s, base) | Every relevant transform through C is reflected in this exact data and deltalog revision or proven irrelevant to its rows. |
| W | Existing WAL publication certificate protecting pending L1 publication, including applicable asynchronous publication fences. |
| A | Minimum C over all selected bases in all partitions of this shard. Use W for an empty shard. |
| M | Durable StreamingNode `transform_materialized_time_tick`. Every physical L0 group through M has been registered after the required L1 publication gate. |
| B | Minimum C of the input revisions frozen by one Mix compaction plan. |
| R | Minimum B of all reservations that can still publish, including executing, STAGED and READY rewrites. An explicitly empty set contributes no constraint. |
| F | Exclusive shared TransformLog replay start for one immutable DataView version. |
| G | Inclusive Delta watermark for logical retirement of ordinary L0 on this VChannel. |

```text
F(version) = min(W(version), A(version), R(version))
G          = min(M, F(latest committed version))
```

The first version uses one conservative G per VChannel. A slow partition can
hold back the whole channel. Unknown coverage, an incomplete reservation set,
or a potential future base outside W, A and R blocks advancement. Do not
interpret missing proof as an empty set. Reject a transition that would lower
an established F or G. Clamping it could hide an already discarded suffix.

Persist the reservation records separately from immutable views. On every
publication freeze the applicable R with W and A, including an explicit
representation for no reservations. Derive F identically in DataView creation,
copy, recovery, QueryView projection and retention. A reservation that leaves
F unchanged may be recorded without rewriting the existing view. Every later
publication must observe it. Releasing a constraint may require a new version
even when membership is unchanged. Never recompute historical F from live jobs.

**Why this works.** Admission requires `B >= F_current`. While the group can
publish, `F <= R <= B <= C_out`. At publication the new members contribute
their own cursors to A before the group stops constraining R. Other groups
remain in the minimum. A may fall as in the example, while F stays monotonic.
Protecting only G would let F reach 250, making S3@200 inadmissible or losing
its replay history.

## Planning a complete interval

1. Capture durable M before enumerating SegmentMeta. Require a catalog view
   that includes all registrations certified by M. Freeze each input's
   identity, data revision, manifest or binlog inventory, deltalogs, effective
   commit time, partition and C. Unknown C needs migration.
2. For a pull or push, choose a complete upper bound `T <= M`. For each
   base i, enumerate every ordinary L0 intersecting `(C_i, T]` in its
   partition or `AllPartitions`.
   There is no extra read when `C_i >= T`. Include files reserved by other
   readers. Ignore retained files already covered by this base.
3. Pin the exact input revisions and file references before dispatch. Validate
   file identity, version, scope and liveness against retirement in the same
   conditional metadata decision. A stale selection must replan.
4. Filter a crossing file by effective record time and scope **before** merging
   deletes by primary key. Include all files at the boundary TimeTick. A
   complete inventory can certify an empty interval. A missing file, unknown
   range, partial registration or unverified legacy inventory cannot.

The [existing gap check](../../../internal/datacoord/compaction/task/l0_transform.go)
treats another live L0 as a potential hole. Once applied files stay live,
the check must consider only uncovered intervals for the target. Neither
`task.Pos` nor the largest delete seen certifies continuity. Missing M prevents
new L0 coverage claims. A rewrite using only trusted frozen bases can still
preserve their existing coverage.

### L0 compaction pushes to current bases

Select eligible targets using the existing lifecycle and partition gates.
Published parents remain eligible until their replacement commits. Never
target private group members. For each target, route matching deletes to
deltalogs. A complete negative Bloom-filter result can certify no match.
Missing or incomplete statistics require conservative routing.

At commit, validate the attempt, target identity, membership, revision and
original C. Publish deltalogs, manifest pointer where applicable, and the
new C in one target decision. A no-match result requires the same validation.
Only a fully checked target may advance to `max(C_old, T)`. On conflict,
discard that target's stale result and replan against current membership.
Successful targets keep their progress. Deduplicate retries by attempt,
target revision and output file identity.

No-target, all-skipped, no-match and successful completion paths all leave
ordinary L0 retirement to G. Trigger planning on group publication, M progress,
recovery and periodic scans as well as new L0 arrivals. This lets idle
partitions advance through proven empty intervals.

### Mix compaction pulls deletes from L0

Extend the [compaction plan](../../../pkg/proto/data_coord.proto) with a
versioned frozen input description, T and shared `deltaFactRefs` carrying
file identity, scope and per-input intervals. Keep these references separate
from the segments the rewrite replaces. Two rewrites still cannot own the
same parent.

Both [ordinary Mix compaction](../../../internal/datanode/compactor/mix_compactor.go) and
[merge sort](../../../internal/datanode/compactor/merge_sort.go) combine each
input's complete frozen deltalogs with its filtered extra facts. Retain local
deletes even if they are newer than T. Preserve TTL, transaction commit time
and the [effective timestamp comparison](../../../internal/compaction/entity_filter.go).
An insert survives a delete at the same TimeTick.

```text
Complete pull through T    C_out = min_i(max(C_i, T))
Frozen deltalogs only      C_out = B
```

Use the minimum over all inputs for every output initially. The planner can
reduce T at a complete boundary or omit extra reads before dispatch. The
worker returns the attempt, plan digest and completed input intervals, including
empty ones. DataCoord validates the result and derives C_out from the frozen
plan. Reject a failed or partial read. A smaller promise requires a new plan.
Concurrent additive delta or compatible index changes can leave the frozen
read valid. Reject an unproven change to row data, scope or ownership.

## Change Group lifecycle

The existing [group registration](../../../internal/datacoord/meta/segment_change_compaction.go)
starts when the worker returns. Add a durable reservation keyed by the future
group ID before dispatch. This extends ownership across execution without
making L0 a staged member.

| Transition | Durable decision |
| --- | --- |
| Candidate → reserved | Revalidate the selected parents, current F, file set and ownership. Save group ID, attempt, leader epoch, channel, frozen plan and digest, B and read pins together. Dispatch only after success. |
| Reserved → STAGED | Accept one matching result. Store invisible outputs with C_out and bind the reservation to the group without releasing B. A private Sort transfers the proof to the actual replacement members. |
| STAGED → READY | Keep B through indexing, schema changes and readiness retries. Release file pins only when the corresponding readers have stopped. |
| READY → committed | Recheck current parents, final member set, index/schema readiness, snapshot fences, suffix availability and `C_out >= F_current`. Replace parents on the latest DataView and transfer protection to the selected outputs. An empty result needs proof that all input rows were filtered. |
| Abort or retry | Fence the previous attempt before allowing a replacement. Release B only after proving that the attempt cannot publish and has no visible output. Keep pins for surviving readers. |

### Commit ordering and recovery

Serialize **metadata decisions** against the same channel revision and leader
epoch. Worker I/O runs concurrently. Validate the expected revision inside
the commit, including cursor-only changes. A conflicting commit requires a
fresh decision. In-memory locks alone cannot fence a previous leader.

* Extend [PublishGroup](../../../internal/datacoord/meta/segment_change_group.go)
  protection from new members to the sorted union of parents and final members.
  Follow the [existing lock order](../../../internal/datacoord/meta/segment_locks.go).
  V3 [manifest updates](../../../internal/datacoord/meta/segment_manifest_commit.go)
  need an in-lock precondition for real delta mutations. The existing
  `ExpectedManifest` check for Noop alone is insufficient.
* If L0 compaction commits first, Mix compaction uses its own proven C_out.
  If publication wins, a late L0 compaction task must discard the departed target, including a negative match result.
  Delayed DataView notifications must never resurrect a parent or pair a
  newer cursor with an older manifest.
* Prefer one durable publication decision. For oversized writes, persist an
  intent, prepare deltalogs before pointers and cursors, publish with B held,
  then release B after durable membership transfer. Block conflicting
  publication and retirement until the intent resolves. Hide intermediate
  state from readers. Roll forward any partially visible publication.
* On restart, recover pre-dispatch reservations, attempts, groups, pins and
  intents before allowing new plans, frontier advances or GC. Reconcile
  attempts even when no STAGED group exists. A timeout starts reconciliation.
  It cannot prove that a worker stopped reading.

## L0 retirement and replay retention

In a conditional catalog update, recheck G, file generation, coverage
constraints and the absence of read pins. Mark an ordinary L0 segment Dropped
only if **every** file has a known maximum effective delete time at or below
G. A file straddling G stays intact. Equality is safe because C includes the
boundary. Pin acquisition and retirement race on the same live revision.
The loser waits or replans. Physical [GC](../../../internal/datacoord/gc/garbage_collector.go)
still observes checkpoint, grace-period, snapshot and object-reference rules.

WALSummary uses the **oldest retained** DataView's F per channel and existing
local recovery constraints. G uses the latest committed view. Old views keep
their own TransformLog history even after L0 retirement. QueryView never
uses L0 as a replay fallback. See [Transform coverage](qviews/transform_start_after_timetick.md)
and [WAL materialization](wal/l0_materializer.md).

## Compatibility and rollout

1. Deploy readers and writers that understand versioned reservations, pins,
   plan results and view bounds. Preserve the existing admission guards.
   Legacy views retain their original W/A interpretation. Reject incomplete
   new-format state. Shadow-check coverage and replay against WAL histories.
2. Quiesce old tasks per channel. Verify a trustworthy starting C for every
   base and completeness of all required L0 intervals. Rebuild missing
   history from a trusted source or stay in exclusive mode. An empty catalog
   after legacy retirement proves nothing by itself.
3. Switch ordinary retirement to G before permitting overlap. Update enqueue,
   queued-task cleanup, dispatch and group exclusions together. Only ordinary
   L0 compaction and protected Mix compaction may overlap. Preserve Copy, snapshot, truncate,
   clustering and other structural exclusions. Keep channels with unprotected
   pending bases, including delayed flush/sort or import, in exclusive mode.
4. For rollback, stop new overlapping work, drain or fence attempts, resolve
   groups and pins, and verify legacy replay and retirement assumptions before
   admitting old writers. A configuration change alone cannot discard R.

Restore keeps its dedicated task, source delete timestamps and target restore
cursor. Snapshots must preserve the association between each base, its cursor
and still-required source deletes. Filter already covered intervals in the
source time domain. CDC continues to replicate logical WAL changes. Each
cluster derives its own physical L0 files, reservations and watermarks.

### Deployment modes and idle channels

The initial mode is disabled. An exclusive validation mode uses the new
protocol with the scheduling exclusion in place. Only the enabled mode
allows the two compaction types to overlap. Persist the chosen protocol
on tasks so recovery cannot reinterpret previously dispatched work.
Reverting configuration stops new admissions while existing protections
stay in force.

A channel that only receives deletes can have M ahead of W indefinitely.
Periodic scans alone cannot advance W. Test the final L1 publication
certificate separately from L0 coverage. Never invent a WAL certificate
from a checkpoint to release retained files. A stalled certificate must
keep the affected files until a sufficient proof is available.

## Verification plan

Compare visible primary keys and row versions at each read TimeTick with a
serial WAL replay. Inspect the durable file inventory, actual base revisions,
per-version F and retirement decisions across each restart.

| Injected ordering or fault | Required observation |
| --- | --- |
| L0 compaction advances both frozen parents before Mix compaction completes | The example publishes S3@200. The delete at 230 survives reload and affects the correct row. |
| Publication races L0 compaction, two L0 compaction tasks share a target, or a stale notification arrives | Only the validated target revision advances. No parent reappears and no output inherits a parent's no-match proof. |
| Two groups reserve 100 and 150, then the first publishes at 200 | F stays at or below 150. Repeat with private Sort, READY regression, empty output and cancellation. |
| Partition and wildcard files overlap at T, a file crosses T, or a read fails | Both Mix compaction paths and L0 compaction preserve same-time upserts and reject incomplete prefixes. Test no-hit and missing statistics. |
| Fail V2/V3 writes before or after pointer publication, lose leadership at each transition | Recovery restores pins and bounds first. Retries are idempotent, stale completions are fenced and partially visible changes roll forward. |
| Pin races retirement, old QueryView remains loaded, late Flush arrives | Readers keep their files, historical replay stays available and F never regresses. Check equality at G and whole-file retention across G. |
| Idle shard, mixed versions, legacy gaps or snapshot restore | Proven empty intervals progress without new deletes. Unknown history blocks advancement. Restore preserves source deletes exactly once logically. |

Track the oldest reservation and reader, retained L0 bytes, per-channel
W/A/R/M/F/G, conflict retries and time waiting for readiness.

The design review modeled one Mix compaction task, two competing L0 compaction
tasks, two L0 files and one possible recovery with W and M fixed at 250. With atomic metadata
decisions, the search visited 144 states and 335 transitions without finding
a violation. Dropping each of nine guards independently produced a
counterexample. The model assumes atomicity at the very boundaries where
the implementation must establish it. Storage fault injection and distributed
read verification remain implementation work.
