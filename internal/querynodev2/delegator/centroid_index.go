// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.

package delegator

import (
	"context"
	"math"
	"sort"
	"sync"

	hanncore "github.com/habedi/hann/core"
	hannhnsw "github.com/habedi/hann/hnsw"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
)

// centroidHNSWThreshold is the minimum number of centroids to justify building
// an HNSW index. Below this threshold, brute-force is fast enough and the HNSW
// overhead isn't worthwhile. Benchmarks show HNSW breaks even with single-thread
// brute-force at ~500 centroids (dim=1024) and wins clearly from 1000+.
const centroidHNSWThreshold = 500

// centroidHNSWParams holds the HNSW parameters for a given centroid count range.
type centroidHNSWParams struct {
	M              int
	EfConstruction int
	EfSearch       int
}

// selectHNSWParams returns HNSW parameters tuned for the given number of centroids.
// The intuition:
//   - Small graphs (500–1000): low M and Ef suffice because the graph is small
//     and almost all nodes are reachable within a few hops. Absolute latency is
//     low regardless (<2ms single-thread brute-force), so we optimize for
//     minimal build cost and memory.
//   - Medium graphs (1000–5000): moderate parameters balance build time and recall.
//     HNSW starts delivering 2–3× speedup over single-thread brute-force here.
//   - Large graphs (5000+): higher M gives better connectivity, higher Ef ensures
//     the search explores enough candidates for high recall at 3×+ speedup.
func selectHNSWParams(numCentroids int) centroidHNSWParams {
	switch {
	case numCentroids < 1000:
		return centroidHNSWParams{M: 16, EfConstruction: 100, EfSearch: 50}
	case numCentroids < 5000:
		return centroidHNSWParams{M: 32, EfConstruction: 200, EfSearch: 400}
	case numCentroids < 10000:
		return centroidHNSWParams{M: 48, EfConstruction: 200, EfSearch: 500}
	default: // 10000+
		return centroidHNSWParams{M: 64, EfConstruction: 200, EfSearch: 500}
	}
}

// centroidEntry maps a centroid ID back to its segment metadata.
type centroidEntry struct {
	segmentID UniqueID
	numRows   int
}

// CentroidIndex is an in-memory HNSW index over segment centroids that
// accelerates vector-based segment pruning. Instead of brute-force distance
// computation against all centroids (O(n)), it provides approximate nearest
// centroid lookup in O(log n).
//
// Uses habedi/hann HNSW with SIMD AVX distance computation for high
// performance at dim=1024. Achieves ~99% recall with M=48, EfSearch=400.
type CentroidIndex struct {
	index      *hannhnsw.Index
	entries    map[int]centroidEntry // hann ID -> segment info
	numEntries int
	metricType string
	efSearch   int        // base efSearch configured at build time
	mu         sync.Mutex // guards SetEf/Search/restore when ef must be raised
}

// BuildCentroidIndex constructs an HNSW index from the centroids in the given
// partition stats snapshot. Each centroid vector is inserted with a unique key;
// the returned CentroidIndex maps keys back to segment IDs.
//
// metricType should be the metric type used for clustering (L2, IP, or COSINE).
// Returns nil if fewer than centroidHNSWThreshold centroids are found (brute
// force is sufficient for small centroid counts).
func BuildCentroidIndex(
	partitionStats map[UniqueID]*storage.PartitionStatsSnapshot,
	clusteringFieldID int64,
	metricType string,
) *CentroidIndex {
	// First pass: count centroids and determine dimension.
	totalCentroids := 0
	dim := 0
	for _, partStats := range partitionStats {
		if partStats == nil {
			continue
		}
		for _, segStats := range partStats.SegmentStats {
			for _, fieldStat := range segStats.FieldStats {
				if fieldStat.FieldID == clusteringFieldID {
					totalCentroids += len(fieldStat.Centroids)
					if dim == 0 && len(fieldStat.Centroids) > 0 {
						if vec, ok := fieldStat.Centroids[0].GetValue().([]float32); ok {
							dim = len(vec)
						}
					}
				}
			}
		}
	}

	if totalCentroids < centroidHNSWThreshold {
		mlog.Info(context.TODO(), "Skipping centroid HNSW index build (below threshold)",
			mlog.Int("numCentroids", totalCentroids),
			mlog.Int("threshold", centroidHNSWThreshold),
		)
		return nil
	}

	if dim == 0 {
		mlog.Warn(context.TODO(), "Cannot build centroid index: dimension is 0")
		return nil
	}

	// Select metric for hann. hann supports Euclidean and Cosine natively.
	// For IP, we use Euclidean (L2-nearest centroids are a good proxy for
	// IP-nearest when centroids come from k-means).
	var opts []hannhnsw.Option
	switch metricType {
	case distance.COSINE:
		opts = append(opts, hannhnsw.WithMetric(hanncore.Cosine))
	default: // L2, IP, or unknown → use Euclidean
		opts = append(opts, hannhnsw.WithMetric(hanncore.Euclidean))
	}

	params := selectHNSWParams(totalCentroids)
	opts = append(opts,
		hannhnsw.WithM(params.M),
		hannhnsw.WithEfConstruction(params.EfConstruction),
		hannhnsw.WithEf(params.EfSearch),
	)

	idx, err := hannhnsw.New(dim, opts...)
	if err != nil {
		mlog.Error(context.TODO(), "Failed to create centroid HNSW index", mlog.Err(err))
		return nil
	}

	// Collect vectors for BulkAdd (uses multi-threaded insertion).
	bulkData := make(map[int][]float32, totalCentroids)
	entries := make(map[int]centroidEntry, totalCentroids)

	id := 0
	for _, partStats := range partitionStats {
		if partStats == nil {
			continue
		}
		for segID, segStats := range partStats.SegmentStats {
			for _, fieldStat := range segStats.FieldStats {
				if fieldStat.FieldID != clusteringFieldID {
					continue
				}
				for _, centroid := range fieldStat.Centroids {
					vec, ok := centroid.GetValue().([]float32)
					if !ok || len(vec) == 0 {
						continue
					}
					bulkData[id] = vec
					entries[id] = centroidEntry{
						segmentID: segID,
						numRows:   segStats.NumRows,
					}
					id++
				}
			}
		}
	}

	if id < centroidHNSWThreshold {
		return nil
	}

	if err := idx.BulkAdd(bulkData); err != nil {
		mlog.Error(context.TODO(), "Failed to bulk-add centroids to HNSW index", mlog.Err(err))
		return nil
	}

	mlog.Info(context.TODO(), "Built centroid HNSW index",
		mlog.Int("numCentroids", id),
		mlog.Int("dim", dim),
		mlog.Int("M", params.M),
		mlog.Int("efConstruction", params.EfConstruction),
		mlog.Int("efSearch", params.EfSearch),
	)

	return &CentroidIndex{
		index:      idx,
		entries:    entries,
		numEntries: id,
		metricType: metricType,
		efSearch:   params.EfSearch,
	}
}

// SearchNearest returns the top-k nearest centroids to the query vector,
// mapped back to unique segment IDs with their distances. The returned
// segments are ordered by distance (ascending, closest first).
func (ci *CentroidIndex) SearchNearest(queryVec []float32, k int) []segmentDisStruct {
	if ci == nil || ci.index == nil {
		return nil
	}

	// Search more than k to account for segments with multiple centroids
	// (deduplication may reduce the effective result count).
	efK := k * 2
	if efK > ci.numEntries {
		efK = ci.numEntries
	}

	// If efK exceeds the base efSearch, we need to temporarily raise it.
	// SetEf mutates shared index state, so we serialize with a mutex and
	// restore afterwards to avoid affecting concurrent searches.
	needsEfBoost := efK > ci.efSearch
	if needsEfBoost {
		ci.mu.Lock()
		_ = ci.index.SetEf(efK)
	}

	neighbors, err := ci.index.Search(queryVec, efK)

	if needsEfBoost {
		_ = ci.index.SetEf(ci.efSearch)
		ci.mu.Unlock()
	}
	if err != nil {
		mlog.Warn(context.TODO(), "Centroid HNSW search failed", mlog.Err(err))
		return nil
	}

	// Map centroid results back to unique segments.
	seen := make(map[UniqueID]struct{}, k)
	segments := make([]segmentDisStruct, 0, k)

	for _, n := range neighbors {
		entry, ok := ci.entries[n.ID]
		if !ok {
			continue
		}
		if _, exists := seen[entry.segmentID]; exists {
			continue
		}
		seen[entry.segmentID] = struct{}{}
		segments = append(segments, segmentDisStruct{
			segmentID: entry.segmentID,
			distance:  float32(n.Distance),
			rows:      entry.numRows,
		})
	}

	return segments
}

// FilterSegmentsByVectorHNSW uses the HNSW centroid index to quickly identify
// the nearest segments to each query vector and marks the rest as filtered.
// This replaces the brute-force FilterSegmentsByVector when a CentroidIndex
// is available.
func FilterSegmentsByVectorHNSW(
	centroidIndex *CentroidIndex,
	partitionStats map[UniqueID]*storage.PartitionStatsSnapshot,
	queryVectors [][]float32,
	metricType string,
	filteredSegments map[UniqueID]struct{},
	info PruneInfo,
) {
	if centroidIndex == nil {
		return
	}

	// Count total centroids (same as segments when k_per_segment merging
	// yields 1 centroid per segment).
	totalCentroids := centroidIndex.numEntries
	baseFixed := int(math.Sqrt(float64(totalCentroids)) * info.filterRatio)
	if baseFixed <= 0 {
		baseFixed = 1
	}
	if baseFixed > totalCentroids {
		baseFixed = totalCentroids
	}
	// In fixed mode targetSegNum is constant; in flexible mode it is computed
	// per query from the near-tied centroid count (see flexibleTargetSegNum).
	// candidateK bounds how many nearest centroids we retrieve: in flexible mode
	// the per-query target can be as high as 3*baseFixed (the clip upper bound),
	// so we must fetch at least that many candidates to be able to honor it.
	candidateBase := baseFixed
	if info.flexible {
		candidateBase = baseFixed * 3
		if candidateBase > totalCentroids {
			candidateBase = totalCentroids
		}
	}

	neededSegments := make(map[UniqueID]struct{})

	for _, floatVec := range queryVectors {
		// Search for targetSegNum nearest centroids via HNSW.
		// Request more to handle deduplication and ties.
		searchK := candidateBase * 2
		if searchK > totalCentroids {
			searchK = totalCentroids
		}

		results := centroidIndex.SearchNearest(floatVec, searchK)

		// HNSW returns results ordered by distance (ascending). Lower distance
		// always means "closer" in the metric space.
		sort.SliceStable(results, func(i, j int) bool {
			return results[i].distance < results[j].distance
		})

		// Determine how many unique nearest segments to keep for this query.
		targetSegNum := baseFixed
		if info.flexible && len(results) > 0 {
			// results are sorted ascending (nearest-first). SearchNearest maps
			// hann's Euclidean distance for L2/IP and Cosine for COSINE, so the
			// ordering is nearest-first regardless of metric; feed the helper
			// distance.L2 semantics (smaller = nearer) accordingly.
			tieMetric := metricType
			if tieMetric != distance.COSINE {
				// SearchNearest returns ascending Euclidean distances even for IP,
				// so treat as L2-like (smaller = nearer) for the tie count.
				tieMetric = distance.L2
			}
			dists := make([]float32, len(results))
			for i := range results {
				dists[i] = results[i].distance
			}
			targetSegNum = flexibleTargetSegNum(dists, tieMetric, info.flexScale, info.flexTau, baseFixed)
			if targetSegNum > totalCentroids {
				targetSegNum = totalCentroids
			}
		}

		// Take top targetSegNum unique segments.
		added := 0
		for _, seg := range results {
			if _, ok := neededSegments[seg.segmentID]; ok {
				continue
			}
			neededSegments[seg.segmentID] = struct{}{}
			added++
			if added >= targetSegNum {
				break
			}
		}
	}

	// Mark all segments NOT in neededSegments as filtered.
	for _, partStats := range partitionStats {
		if partStats == nil {
			continue
		}
		for segID := range partStats.SegmentStats {
			if _, ok := neededSegments[segID]; !ok {
				filteredSegments[segID] = struct{}{}
			}
		}
	}

	mlog.Debug(context.TODO(), "FilterSegmentsByVectorHNSW completed",
		mlog.Int("neededSegments", len(neededSegments)),
		mlog.Int("filteredSegments", len(filteredSegments)),
		mlog.Int("baseFixed", baseFixed),
		mlog.Bool("flexible", info.flexible),
	)
}
