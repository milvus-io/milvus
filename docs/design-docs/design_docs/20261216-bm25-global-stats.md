# MEP: Versioned BM25 Global Stats for QueryView

- **Feature DRI:** TBD
- **Primary Approver:** TBD
- **Independent Approver:** TBD
- **Design Review:** TBD
- **Created:** 2026-12-16
- **Author(s):** @aoiasd
- **Status:** Draft
- **Component:** Coordinator, StreamingNode, DataNode, Storage
- **Related Issues:** [#56972](https://github.com/milvus-io/milvus/issues/56972)
- **Released:** TBD

## What a Global represents

A **Global** is the aggregate BM25 statistics for the sealed data it covers
in one `(collection, vchannel, BM25 output field)`. A shard can have thousands
of segments. Reusing an aggregate across QueryViews avoids rebuilding the
corpus from every segment file when only a few segments change.

The corpus follows inserted rows. Each row counts as one document. Repeated
terms contribute to the token count, while a term's document frequency counts
each document containing it once. Deletes and expiration affect these statistics
when a rewrite removes the rows. Search visibility follows the existing rules.

For each loaded BM25 field, a StreamingNode (SN) computes inverse document
frequency (IDF) and average document length from three contributions.

```text
query statistics = Global for the loaded partitions
                 + fallback statistics for uncovered sealed segments
                 + growing statistics visible to the View
```

This design covers in-memory maps for sparse outputs of BM25 functions. Search
APIs and function definitions stay unchanged. Fuzzy search, memory mapping and
online format replacement are separate work. External collections keep segment-level
BM25 statistics because refresh replaces segments without publishing Global contributions.

Global metadata and task results identify the default format as `map`.
Segment and Global files in this format have no filename suffix. This preserves
the segment naming convention used by older readers. Future formats will have
their own suffixes.

## Identity, versions and coverage

| Value | Meaning | How it is maintained |
| --- | --- | --- |
| `GlobalID` | One instance within a vchannel and field of a collection. | DataCoord uses the highest retained ID in that scope plus one, starting at 1. A reset adds a replacement map in that scope. |
| `Version` | A revision of that instance's statistics and coverage. | DataCoord advances it when files, partition exclusions, the truncate cutoff or coverage change. A new empty map starts at version 0, including when it inherits the channel's current cutoff. |
| Segment coverage | Whether the current Global includes a segment's contribution to the field. | Before completion, DataCoord stores one `merged:<segmentID>` key with value `true` per covered segment. A missing key means uncovered. |
| `CompleteVersion` | First version with full coverage and confirmed writer support. | DataCoord publishes the `complete` column and advances the version together. Later writes must supply the applicable typed results. |
| `DataVersion` | The DataView snapshot from which a QueryView gets its segment membership and Global descriptors. | Each retained DataView preserves its selected descriptors and fallback segment IDs even as the catalog advances. |

DataCoord stores the current Global as independently updated columns of one
catalog type under the instance prefix. It recovers coverage into memory and
derives the fallback set from uncovered logical segments before index readiness
can substitute ancestor segments.

For example, replacing two uncovered segments A and B with an uncovered segment C
leaves the Global unchanged. An older DataView still needs A and B, while the new
one needs C. The SN therefore resolves each field's `(GlobalID, Version)`
using the QueryView's DataVersion.

## Maintaining coverage

A **diff** is a signed contribution for a partition and field. Its owner identifies
the logical update across retries. Flush and import use the segment ID, and
compaction uses the plan ID. File IDs identify the stored data. Compatible
instances can share the same diff files.

| Operation | How the contribution is determined |
| --- | --- |
| Flush | Final L1 flush contributes the complete segment for each active field. Sync fragments allow recovery to reconstruct the same totals. |
| Import | Only the final published segments contribute. Staged files can be replaced or discarded before publication. |
| Sort and Mix | Subtract discarded rows from covered inputs. Add surviving rows from uncovered inputs. Make this decision independently for each field. |
| Backfill | Add only newly materialized BM25 columns. |

**Zero and missing have different meanings.** A matching result with an empty
file list confirms a zero change and can establish coverage. A missing result
leaves coverage unproven. For a segment replacement, DataCoord compares the
inputs reported as newly covered with the current uncovered set. Without a
matching result, replacement is safe only if all inputs were uncovered and
the outputs remain uncovered.

DataCoord adopts contributions with the segment changes they describe.
Uploading or staging files has no effect on serving statistics. Final flush
publishes the seal and DataView atomically. Statistics share that transaction
when they fit. Otherwise DataCoord persists them first in ordered batches.
Recovery after a partial write can temporarily count both a growing segment
and its diff. Flush replay fills any gaps by owner before consolidation can
consume the diff. For staged changes, publication adopts the group's final contributions
and makes the new DataView visible with the group's committed state.

## Online reset and completion

`ResetBM25Stats(db_name, collection_name)` requires the collection's Compaction
privilege. A successful Status acknowledges registration for all BM25 output
fields. Each shard and field registers and switches independently. An error
can leave some replacements building. Repeating the request starts a fresh
replacement for every field, superseding any unfinished one. Only the serving
map and its latest replacement receive new contributions. Automatic startup
registration fills missing fields without replacing existing maps.

The initial map can serve using segment statistics. A replacement starts
empty and receives new contributions alongside the serving map. For missing
segments, a single-segment compaction reads the stored sparse columns and
adds their full insert contribution. It leaves the segment unchanged. A column
that has yet to be materialized contributes zero until its schema backfill.

Completion requires both a consumed WAL boundary for the format and coverage
of every live sealed segment. The same format reuses the existing boundary.
The highest completed ID serves new Views. Its coverage needs no further
per-segment markers. Consolidation continues on its own schedule.

## Baselines and partition scope

The **channel main** is the sum of the **partition mains** at consolidation.
Each partition main makes it possible to exclude that partition without
rewriting the channel main. A new partition can have diffs before its first main.

- **Drop** permanently excludes a partition. DataCoord queues the exclusion
  until consolidation incorporates it into the baseline.
- **Release** changes which partitions a View loads. The Global remains intact
  so a later View can load the partition again.

Suppose the baseline covers A, B and C. Only A is loaded, B is released and C
is dropped. The Global contribution to this View is

```text
channel main - main(B) - main(C) + active diffs(A)
```

The loaded partitions define the corpus even if a query filters to a subset.
Partial sums can be negative. The SN combines signed contributions in any order
and checks the resulting totals and requested document frequencies before use.

## Truncate and consolidation

The **truncate cutoff** marks the channel's latest effective truncate. A nonzero
cutoff `T` excludes mains and diffs whose DML timestamp is at or below `T`.
Zero means no truncation.

The **DML timestamp** places a contribution relative to that cutoff. Flush and
import use the segment's commit timestamp when set, otherwise its DML position.
Sort and Mix use the maximum effective timestamp of their inputs. Even if Sort
removes the last row, its correction stays on the same side of the cutoff as
the original flush. This relies on Mix keeping inputs from opposite sides of
a truncate separate.

**Consolidation** folds eligible diffs and partition drops into new mains.
Its goal is to reduce file reads while preserving the aggregate.
DataCoord allows one consolidation per instance and keeps active diffs
separate while their owners can retry. The worker uses a fixed input snapshot.
If a flush adds D3 while D1 and D2 are being merged, publication keeps D3.

A pending truncate prevents new consolidation snapshots. An existing task can
finish because the baseline carries the maximum effective DML timestamp of
the merged inputs. The newer cutoff still applies to its result.

## QueryView readiness and lifetime

DataCoord continues to select the serving map while a replacement builds.
Each QueryView selects
at most one Global per required field on the shard.

- **Unregistered field.** The SN uses segment statistics for sealed data.
  This includes Views created before registration.
- **Registered but unavailable field.** QueryCoord defers a new QueryView
  requiring the field. The serving View can continue.
- **Selected Global.** Each physical WAL replica prepares its own resources.
  Required files and fallback contributions must be available before the View
  becomes ready. Failed preparation follows the existing View retry path.

Overlapping Views within a shard replica share immutable files until their
last reference is released. Growing statistics follow the same seal boundary
as search and skip segments already counted through fallback.

**Fallback is approximate during transitions.** To avoid a large map per View,
each field shares one aggregate over the union of fallback segments held by
Views, including those in preparation. This can temporarily overcount rows.
The SN caches each contribution locally so it can remove it when the last
View releases it. The [storage contract](../../agent_guides/storage/path_contract.md)
defines file ownership and reclamation boundaries.

## Activation and compatibility

**Registration** makes a Global durable in DataCoord. **Activation** defines
which growing segments produce diffs for a field and format. A cluster-local
WAL flush establishes the first activation timetick on each vchannel. Segments
created at or after it maintain the format, including after recovery. Earlier
segments can finish with segment statistics. DataCoord retries missing
activations. Coverage of historical data is tracked independently.

Each cluster derives its statistics locally. CDC skips the activation flush.
The intended upgrade order is DataNodes, coordinators, then StreamingNodes
and QueryNodes. Mixed-version upgrades and switchover need separate validation.

| Dynamic setting | Default | Effect |
| --- | --- | --- |
| `dataCoord.globalStats.enabled` | `auto` | Allow new registrations after all online components reach 3.1.0 for one minute. `false` defers registration and `true` bypasses the gate. Existing instances stay active. |
| `dataCoord.globalStats.keepSegmentStats` | `true` | Keep redundant segment statistics on compaction, backfill and import outputs. Growing recovery fragments are always retained. |
| `dataCoord.compaction.globalStats.maxDiffNum` | `16` | Trigger consolidation by eligible diff count across live partitions of one Global. |
| `dataCoord.compaction.globalStats.maxInterval` | `3600` seconds | Trigger by elapsed time when eligible diffs or partition drops are pending. Either trigger suffices with auto-compaction enabled. |
| `queryView.globalStats.loadConcurrencyRatio` | `4` | Limit concurrent file reads and decoding during View loading per process relative to CPU count. Legacy retirement can proceed independently. |

The SN prepares statistics before serving. It no longer uses
`queryView.idfOracle.lazyLoadSealedStats` or
`queryView.idfOracle.sealedStatsLoadConcurrencyRatio`.
The QueryNode delegator keeps its existing settings.

Keeping segment files helps emergency downgrade. Re-enabling retention cannot
recreate omitted files. An older coordinator can change segments without
maintaining Globals, so operators must clear stale Global state before reuse.
Clustering compaction rejects BM25 collections. Snapshot restore of Global
files remains follow-up work.

## Reclamation

An older generation stops receiving writes after cutover. Once retained
DataViews and active consolidation tasks release it, DataCoord removes its
private mains before removing the instance metadata. The same rule applies
when a field or collection disappears.

Shared diffs and abandoned uploads follow the orphan scan and its age
threshold. The scan protects file IDs in retained instances, retained
DataViews, staged segment changes and import receipts. A running consolidation
also protects its generation's mains.

## Consistency limits and verification

An ordinary import refreshes the DataView after committing its segments and
statistics. A concurrent incremental flush can briefly include imported
statistics before the segment list catches up. Large catalog updates can also
span transactions. A crash between batches can leave partial metadata, as
tracked in [#55702](https://github.com/milvus-io/milvus/issues/55702). For
example, if a segment rewrite runs again after more rows expire, the original
diff can outlive the result it describes. In-place column backfill requires
the manifest revision, associated indexes and Global changes to fit in one
transaction. An oversized commit fails before publishing any of them.

- Compare document counts, token totals, IDF and scores with a row-based
  reference across fields, deletes, backfill and partition reloads.
- Restart during activation, flush and staged publication. Check coverage
  after missing, zero and repeated results.
- Interleave consolidation with flush, drop and truncate. Verify surviving
  contributions, including a sort that removes every row.
- Prepare overlapping Views with failed reads, disk exhaustion and cancellation.
  Verify retry and release. Diagnose stalled Views by comparing their pinned
  field references with the retained DataView and checking load errors.

## References

- [Previous SN IDF Oracle design](qviews/snview/idf_oracle_runtime.md)
