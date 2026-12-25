<!--
Copyright (c) KIOXIA Corporation. All rights reserved.
Licensed under the MIT license.
-->
# Global Clustering Compaction Design

## Problem Statement

When scaling from single-shard to multi-shard deployments (e.g., 2+ shards at 20B+ vectors), clustering compaction produces **incoherent segment structures** across shards:

1. Each shard trains centroids independently → different cluster boundaries per shard
2. Each shard's lego grouping is independent → different segment compositions
3. Pruning at each shard delegator is independent → inconsistent pruning decisions
4. The search formula `pf * sqrt(segs_per_shard * k) * num_shards` scales poorly with shard count

As a result, recall degrades significantly at scale (e.g., from search_list=30 at 10B to search_list=55 at 50B for the same 90% recall).

## Goals

1. **Coherent global pruning**: all shards use the same centroid set, enabling unified pruning decisions
2. **No segment duplication**: each segment lives on exactly one shard
3. **Preserve compaction parallelism**: segment creation still runs per-shard in parallel
4. **Backward compatible**: existing per-shard clustering compaction continues to work for single-shard or when global mode is not enabled
5. **Incremental maintenance**: after global restructuring, per-shard tail compaction handles ongoing inserts without cross-shard coordination

## Design Overview

### Three-Level Compaction Model

| Mode | Scope | Trigger | Purpose |
|------|-------|---------|---------|
| **Global Full** (new) | Collection | Manual or threshold | Establish global structure, reshard data |
| **Shard Full** (existing) | Per channel+partition | Auto | Full re-clustering within a shard (when no global structure exists) |
| **Shard Tail** (existing) | Per channel+partition | Auto | Assign new data to existing centroids |

#### Mode Selection Logic

```
if mode == "global":
    shard full compaction → SUPPRESSED
    shard tail compaction → ALLOWED (uses global centroids)
    global full compaction → ALLOWED (auto-triggered using existing thresholds)
else:  # mode == "shard" (default)
    shard full compaction → ALLOWED (existing behavior)
    shard tail compaction → ALLOWED (existing behavior)
    global full compaction → DISABLED
```

### Global Full Compaction Flow

```
┌─────────────────────────────────────────────────────────────────┐
│ Phase 1: Global Train (serial, one analyze task)                │
│   - Sample vectors from ALL shards                              │
│   - Run k-means → produce global centroids                      │
│   - Store centroids at collection level                         │
└─────────────────────────────┬───────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────────┐
│ Phase 2: Global Lego (serial, coordinator)                      │
│   - Assign all vectors to global centroids (count per centroid) │
│   - Run lego grouping → decide segment compositions             │
│   - Assign segment groups to target shards (balanced by size)   │
│   - Produce shard→centroid ownership map                        │
└─────────────────────────────┬───────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────────┐
│ Phase 3: Per-Shard Segment Creation (parallel)                  │
│   - Each shard reads ALL source segments from MinIO             │
│   - Filters: keeps only vectors assigned to its centroids       │
│   - Writes new segments tagged with its own channel             │
│   - Runs in parallel across all shards                          │
└─────────────────────────────┬───────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────────┐
│ Phase 4: Finalize (serial, coordinator)                         │
│   - Build global partition stats (centroid→segment mapping)     │
│   - Mark new segments visible                                   │
│   - Drop old segments from all channels                         │
│   - Update insert routing: centroid→shard mapping               │
└─────────────────────────────────────────────────────────────────┘
```

### Post-Global: Insert Routing

After global compaction establishes the shard→centroid mapping:
- New inserts go through the proxy
- Proxy assigns each vector to its nearest centroid
- Centroid→shard mapping determines which channel the vector is written to
- Per-shard tail compaction handles these new vectors using assign-only mode with global centroids

### Post-Global: Pruning

With global centroids shared across all shards:
- Each delegator computes distances from query to ALL centroids (not just its shard's)
- Ranks all segments globally
- Only searches segments that are in the global top-N AND belong to its shard
- Search cost becomes `pf * sqrt(total_segs * k)` — independent of shard count

## Detailed Design

### New Protobuf Types

```protobuf
// In datapb
message GlobalClusteringCompactionTask {
    int64 plan_id = 1;
    int64 trigger_id = 2;
    int64 collection_id = 3;
    repeated int64 partition_ids = 4;
    repeated string channels = 5;

    // Phase 1 output
    int64 analyze_task_id = 6;
    string global_centroids_path = 7;

    // Phase 2 output
    map<string, CentroidGroupAssignment> shard_assignments = 8; // channel → centroid groups
    
    // Phase 3: per-shard sub-tasks
    repeated int64 shard_compaction_task_ids = 9;
    
    CompactionTaskState state = 10;
    int64 start_time = 11;
    string fail_reason = 12;
}

message CentroidGroupAssignment {
    repeated int32 centroid_ids = 1;  // which centroids this shard owns
    int64 expected_rows = 2;
}

// Shard→centroid routing metadata (stored at collection level)
message GlobalClusteringMeta {
    int64 version = 1;
    string centroids_path = 2;
    int64 num_centroids = 3;
    map<string, CentroidGroupAssignment> shard_ownership = 4; // channel → owned centroids
    int64 commit_time = 5;
}
```

### New Components

#### 1. GlobalClusteringCompactionPolicy

```go
// compaction_policy_global_clustering.go
type globalClusteringCompactionPolicy struct {
    meta      *meta
    allocator allocator.Allocator
    handler   Handler
    inspector CompactionInspector
}

func (p *globalClusteringCompactionPolicy) Enable() bool {
    return Params.DataCoordCfg.GlobalClusteringCompactionEnable.GetAsBool()
}

func (p *globalClusteringCompactionPolicy) Trigger(ctx context.Context) (map[CompactionTriggerType][]CompactionView, error) {
    // Triggers at collection level (not per-shard)
    // Checks:
    //   1. Collection has clustering key
    //   2. Collection has multiple shards
    //   3. Time since last global compaction > threshold (or manual)
    //   4. No existing global compaction running for this collection
}
```

#### 2. GlobalClusteringCompactionTask

State machine:

```
pipelining
    → global_analyzing (train-only, sample from all shards)
        → lego_planning (compute shard assignments)
            → fan_out (create N per-shard compaction sub-tasks)
                → executing (wait for all sub-tasks to complete)
                    → indexing (wait for indexes on new segments)
                        → finalizing (update metadata, drop old segments)
                            → completed
```

```go
// compaction_task_global_clustering.go
type globalClusteringCompactionTask struct {
    taskProto atomic.Value // *datapb.GlobalClusteringCompactionTask
    
    allocator        allocator.Allocator
    meta             CompactionMeta
    handler          Handler
    analyzeScheduler globalTask.GlobalScheduler
    inspector        CompactionInspector
    
    // Sub-tasks for per-shard execution
    shardTasks []*datapb.CompactionTask
}
```

#### 3. Analyze Task: Train-Only Mode

Extend the existing `AnalyzeRequest` protobuf:

```protobuf
message AnalyzeRequest {
    // ... existing fields ...
    bool train_only = 20;           // NEW: only produce centroids, no assignment
    repeated int64 all_segment_ids = 21; // NEW: segments from ALL shards to sample
    repeated string all_insert_files = 22; // NEW: binlog paths from all shards
}
```

In C++ (`KmeansClustering::Run<T>`):
- When `train_only = true`: run k-means, upload centroids, skip id-mapping
- Segments to sample come from ALL channels (not just one shard)

#### 4. Per-Shard Resharding Compaction Sub-Task

A variant of the existing clustering compaction that:
- Reads from ANY channel's segments (not just its own)
- Uses pre-computed global centroids and centroid assignments
- Only writes vectors whose assigned centroid is in this shard's ownership set

```protobuf
message CompactionTask {
    // ... existing fields ...
    bool is_global_shard_task = 40;     // NEW: this is a sub-task of global compaction
    repeated int32 owned_centroids = 41; // NEW: which centroids this shard writes
    string global_centroids_path = 42;   // NEW: path to global centroids
    repeated int64 cross_shard_segments = 43; // NEW: segments from other shards to read
}
```

#### 5. Insert Routing (Proxy)

After global compaction:
```go
// In proxy insert path
func (p *Proxy) routeInsertToShard(vectors [][]float32, globalMeta *GlobalClusteringMeta) []string {
    // For each vector:
    //   1. Compute nearest centroid
    //   2. Look up centroid → shard mapping
    //   3. Route to that shard's channel
}
```

Falls back to hash-based routing when no global clustering meta exists.

#### 6. Global Pruning (Delegator)

```go
// In shard delegator pruning path
func (d *Delegator) pruneSegments(query []float32) []SegmentID {
    if globalMeta := d.getGlobalClusteringMeta(); globalMeta != nil {
        // Compute distance to ALL centroids (all shards)
        // Rank all segments globally
        // Return only segments owned by THIS shard that are in the global top-N
    } else {
        // Existing per-shard pruning
    }
}
```

### Interaction with Existing Compaction

#### Suppression of Shard Full Compaction

When global clustering meta exists for a collection:
```go
func (policy *clusteringCompactionPolicy) triggerOneCollection(...) {
    if policy.meta.HasGlobalClusteringMeta(collectionID) {
        // Only allow tail mode, skip full mode
        // Tail mode uses global centroids from GlobalClusteringMeta.centroids_path
    }
}
```

#### Tail Compaction with Global Centroids

Per-shard tail compaction already supports assign-only mode. After global compaction:
- The `AnalyzeTaskID` references the global centroids path
- Assignment uses `RestoreCentroids` (already implemented in knowhere)
- New vectors are assigned to global centroids and stay on their current shard
- This works because new inserts are already routed to the correct shard (by centroid proximity)

### I/O Considerations

With MinIO at 30GB/s aggregate throughput:

| Phase | I/O Pattern | Estimate (50B, 2 shards) |
|-------|-------------|--------------------------|
| Global Train | Read sample (~1-2% of data) from MinIO | ~2-3 min |
| Per-shard compact (read) | Each shard reads ALL segments | ~110 min (parallel) |
| Per-shard compact (write) | Each shard writes ~50% of data | ~55 min (parallel) |
| **Total** | | **~3-4 hours** |

Compared to today's per-shard full compaction: ~2-3 hours. The overhead is ~1 hour for the global read.

### Configuration

```yaml
dataCoord:
  compaction:
    clustering:
      mode: "shard"  # "shard" (default, existing behavior) or "global" (new)
```

All existing clustering compaction configs (`triggerInterval`, `minInterval`, `maxInterval`, `newDataSizeThreshold`, `newDataSizeRatio`, `timeout`, etc.) are reused as-is — they just apply at collection scope instead of shard scope when mode is "global".

### Metadata Storage

Global clustering metadata stored in etcd (via catalog):

```
{prefix}/global-clustering-meta/{collectionID} → GlobalClusteringMeta protobuf
```

Centroids stored in MinIO:
```
{root}/analyze_stats/global/{collectionID}/{version}/centroids
```

## Migration / Backward Compatibility

1. **No global meta** → existing behavior (shard full + tail), no change
2. **User enables global mode** → first global compaction runs (manual or auto)
3. **After first global run** → shard full suppressed, tail uses global centroids, insert routing active
4. **User disables global mode** → clear global meta, revert to per-shard behavior

## Risks & Mitigations

| Risk | Mitigation |
|------|------------|
| Global train produces poor centroids | Use larger sample, multiple restarts, k-means++ init |
| Cross-shard read doubles I/O | MinIO at 30GB/s handles this; wall-clock overhead is ~50% |
| Insert routing adds latency | Centroid distance computation for 6667 centroids is <1ms; cache routing table |
| Global compaction fails mid-way | Sub-tasks are independent; failed shards can be retried; old segments are only dropped after all succeed |
| Stale global structure after many inserts | Tail compaction maintains correctness; global re-run when new data ratio exceeds threshold |

## Implementation Phases

Each phase produces compilable, testable code. Later phases build on earlier ones.

### Phase 1: Proto & Metadata Foundation

**Goal**: Define the data model for global clustering metadata. No behavioral changes.

**Changes**:
- Add `GlobalClusteringMeta` message to `datapb` proto
- Add `CentroidGroupAssignment` message
- Add `mode` field to `CompactionTask` proto (to distinguish global sub-tasks)
- Add catalog methods: `SaveGlobalClusteringMeta`, `GetGlobalClusteringMeta`, `DropGlobalClusteringMeta`
- Add `globalClusteringMeta` to datacoord `meta` struct
- Unit tests for catalog CRUD and meta operations

**Compiles**: Yes  
**Tests**: Catalog + meta unit tests pass  
**Behavioral change**: None

---

### Phase 2: Train-Only Analyze Mode

**Goal**: The analyze task can run in train-only mode — produces centroids without doing assignment.

**Changes**:
- Add `train_only` field to `AnalyzeRequest` proto (workerpb)
- Add `all_segment_ids` / `all_insert_files` fields to `AnalyzeRequest` (for cross-shard sampling)
- Update `AnalyzeInfo` in `clusteringpb` to carry `train_only` flag
- Update C++ `KmeansClustering::Run<T>` to skip id-mapping when `train_only = true`
- Update Go `analyzeTask` to pass through the new fields
- Unit tests for train-only mode (mock segments, verify centroids produced, no id-mapping)

**Compiles**: Yes  
**Tests**: Analyze task tests pass with train_only=true/false  
**Behavioral change**: None (new code path only triggered by new flag, never set yet)

---

### Phase 3: Global Compaction Task Skeleton

**Goal**: A new task type that orchestrates global clustering compaction with auto-trigger. Initially only runs global train and stores the result.

**Changes**:
- Add `GlobalClusteringCompaction` to `CompactionType` enum in proto
- Add `globalClusteringCompactionTask` struct with state machine: `pipelining → global_analyzing → completed`
- Register in `compactionInspector.createCompactTask`
- Add `globalClusteringCompactionPolicy` with auto-trigger logic:
  - Trigger when: collection has multiple shards, has clustering key, new data ratio exceeds threshold or maxInterval exceeded
  - Reuse existing config: `triggerInterval`, `minInterval`, `maxInterval`, `newDataSizeThreshold`
  - Add to `CompactionTriggerManager` as a new ticker (`GlobalClusteringTicker`)
- On completion: save `GlobalClusteringMeta` to catalog
- Unit tests: policy trigger logic, task state machine, verify meta saved

**Compiles**: Yes  
**Tests**: Policy + task state machine unit tests pass  
**Behavioral change**: Auto-triggers global train for multi-shard collections with clustering key. Stores global centroids.

---

### Phase 4: Global Lego & Shard Assignment

**Goal**: After global train completes, compute centroid→shard assignment.

**Changes**:
- Extend global task state machine: `global_analyzing → lego_planning → completed`
- In `lego_planning` state:
  - Read centroid counts (from full assignment or estimation)
  - Run lego grouping at collection level
  - Assign centroid groups to target shards (balanced by total row count)
  - Store assignment in `GlobalClusteringMeta.shard_ownership`
- Unit tests: lego produces balanced shard assignments, stored in meta

**Compiles**: Yes  
**Tests**: Lego assignment unit tests pass  
**Behavioral change**: Global meta now includes shard ownership map. Still manual-trigger only.

---

### Phase 5: Per-Shard Resharding Sub-Tasks

**Goal**: After lego planning, fan out per-shard compaction tasks that read from all shards and write to their own channel.

**Changes**:
- Extend global task state machine: `lego_planning → fan_out → executing → indexing → finalizing → completed`
- In `fan_out`: create N per-shard `CompactionTask` entries (type=ClusteringCompaction) with:
  - `owned_centroids` from shard assignment
  - `global_centroids_path` from global analyze
  - `cross_shard_segments` (input segments from ALL channels)
- Modify clustering compaction datanode worker:
  - When `global_centroids_path` is set: use it instead of per-shard analyze
  - When `cross_shard_segments` is set: read those segments too (in addition to own channel)
  - Filter assignment: only write vectors whose centroid is in `owned_centroids`
- In `finalizing`: build global partition stats, mark new segments visible, drop old segments
- Unit tests: mock sub-task creation, verify cross-shard input segments, verify filtering logic

**Compiles**: Yes  
**Tests**: Sub-task creation + filtering unit tests pass  
**Behavioral change**: Full global compaction works end-to-end (manual trigger). Segments are resharded.

---

### Phase 6: Global Pruning in Delegator

**Goal**: Delegator prunes using global centroid distances instead of per-shard.

**Changes**:
- Query node loads `GlobalClusteringMeta` (centroids + partition stats for all shards)
- In `segment_pruner.go`:
  - When global meta exists: compute distance to ALL centroids
  - Rank all segments globally
  - Filter to only this shard's segments
  - Return top-N from this shard
- Search cost formula changes from `pf * sqrt(segs_per_shard * k) * num_shards` to `pf * sqrt(total_segs * k)`
- Unit tests: verify global ranking, verify local filtering

**Compiles**: Yes  
**Tests**: Pruning unit tests pass  
**Behavioral change**: Queries achieve better recall at the same search list, or same recall at smaller search list.

---

### Phase 7: Shard Full Compaction Suppression & Tail Integration

**Goal**: When global meta exists, suppress per-shard full compaction. Tail compaction uses global centroids.

**Changes**:
- In `clusteringCompactionPolicy.triggerOneCollection`:
  - If `GlobalClusteringMeta` exists and is not stale: skip full mode, allow tail only
  - Tail mode references `GlobalClusteringMeta.centroids_path` instead of per-shard centroids
- Unit tests: verify suppression when global meta exists, verify tail uses global centroids path

**Compiles**: Yes  
**Tests**: Policy unit tests pass  
**Behavioral change**: After a global compaction run, per-shard full is suppressed. Tail works with global centroids.

---

### Phase 8: Insert & Import Routing

**Goal**: New data goes to the correct shard based on centroid proximity.

**Changes**:
- In proxy insert path:
  - Load `GlobalClusteringMeta` (cached, refreshed periodically)
  - For each vector: compute nearest centroid → look up owning channel
  - Route to that channel instead of hash-based routing
  - Fallback to hash when no global meta exists
- In import path (datacoord `ImportV2`):
  - When assigning channels to import sub-tasks: use centroid→shard mapping
  - Pre-scan imported data (sample) to determine distribution
- Unit tests: verify routing correctness, verify fallback

**Compiles**: Yes  
**Tests**: Routing unit tests pass  
**Behavioral change**: Inserts and imports are routed by centroid proximity. Data lands on the correct shard.

---

### Phase 9: Manual Trigger & Operational Polish

**Goal**: Manual trigger API, monitoring, error handling.

**Changes**:
- Wire `ManualCompaction` API to support global clustering (new flag)
- Add metrics: global compaction duration, shard assignment balance, routing cache hit rate
- Add graceful handling: if global compaction fails mid-way, revert to per-shard mode
- Integration tests: full cycle (load → global compact → insert → tail compact → query recall)

**Compiles**: Yes  
**Tests**: Integration tests pass  
**Behavioral change**: Fully operational global clustering compaction with manual + auto trigger.

---

## Dependency Graph

```
Phase 1 (proto/meta)
    ↓
Phase 2 (train-only)
    ↓
Phase 3 (task skeleton + auto-trigger)
    ↓
Phase 4 (global lego)
    ↓
Phase 5 (resharding sub-tasks) ← global compaction works end-to-end
    ↓
Phase 6 (global pruning) ← the recall improvement
    ↓
Phase 7 (suppression + tail with global centroids)
    ↓
Phase 8 (insert & import routing)
    ↓
Phase 9 (manual trigger + operational polish)
```

**Minimum viable feature**: Phases 1-5 (global compaction works, auto-triggered)  
**Full recall benefit**: + Phase 6  
**Ongoing correctness**: + Phases 7 and 8  
**Production ready**: + Phase 9

## Open Questions

1. **How many restarts for global train?** Currently 12 per-shard; may need more for global.
2. **Centroid selection criterion**: distortion-based (better geometry) vs balance-based (better for lego)?
3. **Tail compaction routing correctness**: if a vector arrives on shard A but its nearest centroid is owned by shard B, tail compaction can't fix this. Only insert routing prevents this.
4. **GPU acceleration for train**: knowhere's KMeans is CPU-only today. Adding GPU support (just swap IndexFlat for GpuIndexFlat) would speed up global train significantly.
