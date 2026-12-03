# Fixed-centroid maintenance for the global vector index

Each collection, partition, channel and vector clustering field (`L2` or `COSINE` on non-nullable `FloatVector`, `Float16Vector`, `BFloat16Vector`) has its own centroid set. The first clustering compaction trains the set, assigns stable cluster IDs and groups those IDs into physical segments. The number of centroids is `max(1, ceil(trainingRows × clusterRatio))`, capped so the serialized centroid set stays well below the protobuf wire limit. The default ratio is `0.01`. Training samples up to 10% of rows rounded up (with at least one sample per centroid and bounded by the DataNode training memory budget). Subsequent rounds preserve the centroid count, stable IDs and group mapping. Scalar clustering continues to use its existing path, and legacy vector L2 segments (`cluster_group_id == 0`) are left on ordinary search rather than automatically migrated.

## One maintenance round

DataCoord pins the current snapshot and its visible segments. Automatic incremental shuffles admit unclustered L1 segments once L1 rows reach `minShuffleL1Ratio` (default `0.10`) of visible scope rows; when L1 rows are below that threshold, degraded L2 groups below `scoreThreshold` (default `0.9`) can still run pure L2 group repair independently. Both share the shuffle row budget (`shuffleBudgetRatio`, default `0.25`, with a floor of one preferred segment; manual triggers allow repairing a single oversized group within segment member limits, while online group splitting and full retraining are deferred to a follow-up phase). Small L2 fragments within the same `cluster_group_id` are merged by ordinary `MixCompaction` while preserving row-level cluster ownership.

One exclusive Shuffle (`ClusteringCompaction` with `AnalyzeMode_AssignOnly`) assigns input rows against the pinned centers. DataNode's clustering compactor filters deletes and expired rows, merges surviving incoming L1 vectors and co-repaired L2 count deltas with the predecessor snapshot's `cluster_count_file` (`MCCC` dense `int64[K]`), builds any updated head index and writes the candidate `ClusterStatsSnapshot` on the worker so DataCoord performs only lightweight digest validation and atomic CAS publication. For each bucket, let `n` be its historical cluster count adjusted by any co-repaired L2 delta, `m` its new surviving L1 rows and `s` the sum of those new vectors. For squared Euclidean distance the new center is `(n × oldCenter + s) / (n + m)` (`COSINE` normalizes in working space). A bucket with no new rows keeps its old center bytes. When a scope is idle and physical L2 group row counts diverge from `cluster_count_file` beyond 25%, DataCoord stages a reserved zero-segment calibration receipt updating `cluster_count_file` while reusing `centroids_file` and `head_index_files`.

## Measuring assignment quality

Each snapshot tracks cumulative relative centroid movement per group. As long as cumulative movement in a group stays within `scoreDriftTolerance` (default `0.1`), the group's effective `group_score_version` remains unchanged so minor incremental drifts do not invalidate cached scores or trigger unnecessary centroid downloads. Segments assigned at or after their group's `group_score_version` resolve to `score = 1.0` with zero RPCs. Older L2 segments are sampled on demand via single-segment `StatsSubJob_ClusterScore` probes on DataNode (`scoreSampleRatio`, default `0.01`), cached in O(1) by segment and `group_score_version`, while retaining known low scores across refreshes so degraded groups are never starved under steady writes.

## Publication and routing

Workers write private outputs under a durable attempt. Private Sort preserves the producer's exact deletion and entity-TTL boundaries before atomic catalog publication binds replacement segments and the chosen snapshot together. Retirement consults view leases, persisted views and running jobs before removing a descriptor or its objects.

On the query path (gated by `queryNode.enableSegmentPrune`), StreamingNode loads active scope heads asynchronously in the background within a memory-bounded cache and probes `max(minProbe, ceil(knowhere.cluster.probeRatio × K))` centroids per query (default `probeRatio = 0.10`), bypassing filtered queries (`Predicates != nil`) and exact `FLAT` indexes. Empty group hints prune non-matching segments across all vector indexes, while leaf indexes that expose internal cluster search layouts additionally narrow intra-segment bucket probes.

## End-to-end evaluation (10M 128d FP32 vectors)

Evaluated on the first 10M 128-dimensional FP32 vectors of BIGANN (`L2`, HNSW `M=16`, `efConstruction=128`, `ef=128`, `topK=100`, `nq=8`, 128 MB target segments, initial 1M `TrainAndAssign` at `K=10,000` followed by 9 × 1M incremental `AssignOnly` appends to 54 committed L2 segments):

| Mode on identical 10M committed view | QPS | Recall@100 | RPC P50 / P95 / P99 (ms) | Queries × Segments skipped |
| --- | ---: | ---: | ---: | ---: |
| Cluster routing disabled | 259.72 | 99.95% | 60.6 / 86.6 / 91.6 | 0 / 110,592 (0.0%) |
| Cluster routing enabled (run 1) | 355.53 (+36.9%) | 99.90% | 44.8 / 52.1 / 61.5 | 46,160 / 110,592 (41.7%) |
| Cluster routing enabled (run 2) | 391.99 (+50.9%) | 99.90% | 40.6 / 45.9 / 47.7 | 46,160 / 110,592 (41.7%) |

Across the 1M → 10M incremental growth (10 exclusive shuffles), bounded centroid drift rewrote **9,299,307** rows in total (9.0M new L1 rows + 299,307 repaired L2 rows) with **0** query errors during concurrent writes, whereas full-scope retraining on every 1M append rewrites `2M + 3M + ... + 10M = 54,000,000` rows (~**5.8×** higher compaction write amplification and repeated full leaf-index rebuilds).
