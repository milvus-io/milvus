<!--
Copyright (c) KIOXIA Corporation. All rights reserved.
Licensed under the MIT license.
-->
# Design: Balanced Assignment for IVF Clustering at Scale

## Problem Statement

At 50B vector scale with 6600 clusters (→ 3300 segments via Lego k_per_segment=2), unconstrained k-means produces highly imbalanced cluster sizes (max/min ratio > 3.7x). This causes:
- Uneven segment sizes → uneven query latency
- Hot segments that are disproportionately probed
- Wasted storage/memory on oversized segments

## Solution: Capacity-Limited Balanced Assignment

During the final assignment phase (streaming 50B vectors to centroids), enforce a per-cluster capacity cap. Each vector is assigned to its nearest centroid that hasn't exceeded `max_ratio × avg_cluster_size`. If the nearest is full, try the 2nd nearest, 3rd, etc.

### Experimental Results (20M sample, middle-of-file)

| Configuration | sl=64 | sl=100 | Seg ratio | Streaming? |
|---|---|---|---|---|
| Unconstrained (baseline) | 0.957 | 0.970 | 3.7x | ✓ |
| Balanced assign, max_ratio=2.0 | 0.936 | 0.959 | 1.2x | ✓ |
| Balanced assign, max_ratio=2.8, chunked | 0.958 | 0.965 | 1.6x | ✓ |
| **Balanced assign, max_ratio=3.0** | **0.961** | **0.976** | **1.8x** | **✓** |
| 3300 clusters, max_ratio=2.0, chunked | 0.974 | 0.989 | 1.0x | ✓ |

## Architecture

### Phase 1: Training (unchanged flow, new scoring)

Training remains batched as today. The key change:
- **First batch**: Run multiple k-means restarts. Score each by **total shift** (sum of probe ranks for non-optimally assigned vectors during a balanced assignment trial) instead of `max - min`.
- **Subsequent batches**: Lloyd's update with weighted centroid averaging (unchanged).

### Phase 2: Assignment (new balanced logic)

During the streaming assignment of 50B vectors:
1. For each batch of vectors, GPU-search top-K nearest centroids (K = `balance_probes`)
2. Greedily assign each vector to the first centroid in its top-K list that hasn't exceeded `max_cap = max_ratio × (total_assigned_so_far + batch_size) / num_clusters`
3. If all K choices are full (rare with sufficient probes), assign to nearest anyway (fallback)

**Phase 2 from the old C++ code (steal from oversized to fill undersized) is removed** — at 50B scale, even the smallest clusters naturally reach thousands of vectors.

## Code Changes

### 1. knowhere: `kmeans_config.h`

Add new config fields:

```cpp
class KmeansConfig : public BaseConfig {
 public:
    CFG_INT num_clusters;
    CFG_INT num_iter;
    CFG_INT num_tries;        // NEW: number of restarts for first batch (default 20)
    CFG_FLOAT max_ratio;      // NEW: capacity cap as ratio of avg (default 3.0)
    // balance_probes is computed dynamically: sqrt(num_clusters) * 0.5
    ...
};
```

### 2. knowhere: `faiss_kmeans.cc` — `AssignInternal`

**Current behavior** (`balance=true`):
- Searches all K centroids per vector
- Greedy cap at `avg * 2`
- Phase 2: O(n*k) scan to fill undersized clusters

**New behavior** (`balance=true`):
- Search `balance_probes = min((int)(sqrt(num_clusters) * 0.5), 2048)` centroids per vector (GPU limit is 2048)
- Greedy cap at `max_ratio * avg` (max_ratio passed from config, default 3.0)
- **Remove Phase 2 entirely** — no steal logic
- Score = sum of `location_diff[i]` (total shift) instead of `max - min`

```cpp
// In AssignInternal:
size_t balance_probes = balance ? std::min((size_t)(sqrt(clustering->k) * 0.5), (size_t)2048) : 1;
size_t max_points_per_cluster = (size_t)(max_ratio * avg_points_per_cluster);

// Phase 1: capacity-limited greedy assignment
for (int i = 0; i < num_rows; i++) {
    for (size_t j = 0; j < balance_probes; j++) {
        faiss::idx_t next_best = idx[i * balance_probes + j];
        if (points_per_cluster[next_best] < max_points_per_cluster) {
            p_id.get()[i] = next_best;
            points_per_cluster[next_best]++;
            if (j > 0) {
                location_diff[i] = j;
                num_points_assigned_not_optimally++;
            }
            break;
        }
    }
    // Fallback: if no slot found in top-K, assign to nearest
    if (p_id.get()[i] == UNASSIGNED) {
        p_id.get()[i] = idx[i * balance_probes];
        points_per_cluster[idx[i * balance_probes]]++;
        num_points_assigned_not_optimally++;
    }
}

// Score = total shift (NOT max - min)
score = std::accumulate(location_diff.begin(), location_diff.end(), (size_t)0);

// NO Phase 2 (steal logic removed)
```

### 3. knowhere: `faiss_kmeans.cc` — `Train`

**Current**: `num_iter` restarts for first batch, score = `max - min`.
**New**: `num_tries` restarts for first batch (default 20), score = total shift from balanced assignment.

```cpp
// In Train():
int num_restarts = previous_clustering ? 1 : kmeans_conf.num_tries.value_or(20);
for (int i = 0; i < num_restarts; i++) {
    // ... train k-means ...
    auto res = AssignInternal(dataset, true /* balance */, current_score);
    // current_score is now total_shift (lower = better)
    if (current_score < best_score) {
        best_score = current_score;
        best_clustering = clustering;
        ...
    }
}
```

### 4. Milvus: `KmeansClustering.cpp` — Pass `max_ratio` to knowhere

In the `Run` method, pass `max_ratio` from `AnalyzeInfo` config to the knowhere JSON:

```cpp
auto res = cluster_node.Train(
    *dataset, knowhere::Json{
        {NUM_CLUSTERS, num_clusters},
        {MAX_RATIO, max_cluster_ratio},    // NEW
        {NUM_TRIES, 20}                     // NEW
    });
```

### 5. Milvus: `AnalyzeInfo` proto

`max_cluster_ratio` already exists in the proto and is passed from DataCoord. It's currently used for post-assignment skew detection. We reuse it as the balanced assignment cap ratio.

### 6. When to enable balanced assignment

Balance should only activate for high cluster counts (where natural imbalance is significant):

```cpp
bool use_balance = (num_clusters >= 1000);
auto res = AssignInternal(dataset, use_balance, current_score);
```

For small K (< 1000), standard k-means produces acceptable balance and the cap would be unnecessarily restrictive.

## Parameters

| Parameter | Value | Source |
|---|---|---|
| `max_ratio` | 3.0 (default) | `AnalyzeInfo.max_cluster_ratio` from DataCoord config |
| `balance_probes` | `sqrt(K) * 0.5` | Computed dynamically from num_clusters |
| `num_tries` | 20 | New KmeansConfig field, or hardcoded for first batch |
| Balance threshold | K ≥ 1000 | Hardcoded in AssignInternal |

### Dynamic `balance_probes` formula

```
balance_probes = min(floor(sqrt(num_clusters) * 0.5), 2048)
```

Examples:
- K=3300: `sqrt(3300)*0.5 = 28` probes
- K=6600: `sqrt(6600)*0.5 = 40` probes  
- K=10000: `sqrt(10000)*0.5 = 50` probes

This scales naturally: more clusters → more probes needed to find available capacity.

## Migration / Backwards Compatibility

- Default `max_ratio=3.0` is loose enough that existing deployments see improved balance without recall regression (our experiments show max_ratio=3.0 actually *improves* recall vs unconstrained due to better centroid selection via total-shift scoring).
- Phase 2 removal has no impact — it was dead code path (balance was never set to `true` in production assignment).
- For K < 1000, behavior is completely unchanged.

## Files to Modify

1. `knowhere/src/cluster/kmeans/kmeans_config.h` — Add `num_tries`, `max_ratio` config fields
2. `knowhere/src/cluster/kmeans/faiss_kmeans.cc` — Rewrite `AssignInternal` (balanced path), modify `Train` (scoring + restarts)
3. `milvus/internal/core/src/clustering/KmeansClustering.cpp` — Pass new params to knowhere Train/Assign JSON
4. `milvus/configs/milvus.yaml` (optional) — Expose `num_tries` as config

## Testing

1. Unit test: `KmeansClusteringTest.cpp` — verify balanced assignment produces segments within `max_ratio × avg`
2. Integration test: Run clustering compaction on a 1B dataset, verify segment sizes
3. Recall benchmark: Compare IVF search recall before/after on 50B dataset
