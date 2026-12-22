// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.

package delegator

import (
	"context"
	"encoding/binary"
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
	index *hannhnsw.Index
	// hann ID -> the segments carrying that centroid. A centroid is stored once even when several
	// segments carry it (an origin and the tail that extends it have identical centroids).
	entries    map[int][]centroidEntry
	numEntries int
	metricType string
	efSearch   int        // base efSearch configured at build time
	mu         sync.Mutex // guards SetEf/Search/restore when ef must be raised
}

// centroidKey is the exact bit pattern of a centroid, used to store identical centroids once.
func centroidKey(vec []float32) string {
	b := make([]byte, 4*len(vec))
	for i, v := range vec {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(v))
	}
	return string(b)
}

// BuildCentroidIndex constructs an HNSW index from the centroids in the given
// partition stats snapshot. Each distinct centroid vector is inserted once with
// a unique key; the returned CentroidIndex maps keys back to every segment ID
// carrying that centroid.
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

	// Collect vectors for BulkAdd (uses multi-threaded insertion), one per distinct centroid.
	bulkData := make(map[int][]float32, totalCentroids)
	entries := make(map[int][]centroidEntry, totalCentroids)
	idOf := make(map[string]int, totalCentroids)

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
					key := centroidKey(vec)
					cid, seen := idOf[key]
					if !seen {
						cid = id
						idOf[key] = cid
						bulkData[cid] = vec
						id++
					}
					entries[cid] = append(entries[cid], centroidEntry{
						segmentID: segID,
						numRows:   segStats.NumRows,
					})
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

// centroidHit is one distinct centroid found by the index and the segments carrying it.
type centroidHit struct {
	distance float32
	segments []centroidEntry
}

// searchCentroids returns the top-k nearest distinct centroids to the query vector,
// nearest first, each with the segments carrying it.
func (ci *CentroidIndex) searchCentroids(queryVec []float32, k int) []centroidHit {
	if ci == nil || ci.index == nil {
		return nil
	}
	if k > ci.numEntries {
		k = ci.numEntries
	}

	// If k exceeds the base efSearch, we need to temporarily raise it.
	// SetEf mutates shared index state, so we serialize with a mutex and
	// restore afterwards to avoid affecting concurrent searches.
	needsEfBoost := k > ci.efSearch
	if needsEfBoost {
		ci.mu.Lock()
		_ = ci.index.SetEf(k)
	}

	neighbors, err := ci.index.Search(queryVec, k)

	if needsEfBoost {
		_ = ci.index.SetEf(ci.efSearch)
		ci.mu.Unlock()
	}
	if err != nil {
		mlog.Warn(context.TODO(), "Centroid HNSW search failed", mlog.Err(err))
		return nil
	}

	hits := make([]centroidHit, 0, len(neighbors))
	for _, n := range neighbors {
		segs, ok := ci.entries[n.ID]
		if !ok {
			continue
		}
		hits = append(hits, centroidHit{distance: float32(n.Distance), segments: segs})
	}
	sort.SliceStable(hits, func(i, j int) bool {
		return hits[i].distance < hits[j].distance
	})
	return hits
}

// SearchNearest returns the top-k nearest centroids to the query vector,
// mapped back to unique segment IDs with their distances. The returned
// segments are ordered by distance (ascending, closest first).
func (ci *CentroidIndex) SearchNearest(queryVec []float32, k int) []segmentDisStruct {
	// Search more than k to account for segments with multiple centroids
	// (deduplication may reduce the effective result count).
	hits := ci.searchCentroids(queryVec, k*2)
	seen := make(map[UniqueID]struct{}, k)
	segments := make([]segmentDisStruct, 0, k)
	for _, hit := range hits {
		for _, entry := range hit.segments {
			if _, exists := seen[entry.segmentID]; exists {
				continue
			}
			seen[entry.segmentID] = struct{}{}
			segments = append(segments, segmentDisStruct{
				segmentID: entry.segmentID,
				distance:  hit.distance,
				rows:      entry.numRows,
			})
		}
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

	// Count distinct centroids: a tail's centroids are copies of its origin's and are stored once.
	centroidCount := centroidIndex.numEntries
	baseTargetCentroids := int(math.Sqrt(float64(centroidCount)) * info.filterRatio)
	if baseTargetCentroids <= 0 {
		baseTargetCentroids = 1
	}
	if baseTargetCentroids > centroidCount {
		baseTargetCentroids = centroidCount
	}
	// In fixed mode targetCentroids is constant; in flexible mode it is computed
	// per query from the near-tied centroid count (see flexibleTargetSegNum).
	// candidateK bounds how many nearest centroids we retrieve: in flexible mode
	// the per-query target can be as high as 3*baseTargetCentroids (the clip upper bound),
	// so we must fetch at least that many candidates to be able to honor it.
	candidateCentroids := baseTargetCentroids
	if info.flexible {
		candidateCentroids = baseTargetCentroids * 3
		if candidateCentroids > centroidCount {
			candidateCentroids = centroidCount
		}
	}

	neededSegments := make(map[UniqueID]struct{})

	for _, floatVec := range queryVectors {
		// Search the nearest centroids via HNSW.
		// Request more to handle deduplication and ties.
		searchK := candidateCentroids * 2
		if searchK > centroidCount {
			searchK = centroidCount
		}

		// Each hit is one distinct centroid and brings every segment carrying it (an origin and
		// its tails). newCentroidSegments keeps, in nearest-first order, the segments of each hit that brings
		// a segment no nearer hit brought; only those hits count toward targetCentroids. Fetch 2x to cover hits that
		// bring nothing new (a second centroid of an already selected segment).
		hits := centroidIndex.searchCentroids(floatVec, searchK*2)
		newCentroidSegments := make([][]centroidEntry, 0, len(hits))
		newCentroidDists := make([]float32, 0, len(hits))
		seen := make(map[UniqueID]struct{})
		for _, hit := range hits {
			addsNew := false
			for _, seg := range hit.segments {
				if _, ok := seen[seg.segmentID]; !ok {
					seen[seg.segmentID] = struct{}{}
					addsNew = true
				}
			}
			if addsNew {
				newCentroidSegments = append(newCentroidSegments, hit.segments)
				newCentroidDists = append(newCentroidDists, hit.distance)
			}
		}

		// Determine how many of these centroids to select for this query.
		targetCentroids := baseTargetCentroids
		if info.flexible && len(newCentroidSegments) > 0 {
			// newCentroidDists are sorted ascending (nearest-first). searchCentroids maps
			// hann's Euclidean distance for L2/IP and Cosine for COSINE, so the
			// ordering is nearest-first regardless of metric; feed the helper
			// distance.L2 semantics (smaller = nearer) accordingly.
			tieMetric := metricType
			if tieMetric != distance.COSINE {
				// searchCentroids returns ascending Euclidean distances even for IP,
				// so treat as L2-like (smaller = nearer) for the tie count.
				tieMetric = distance.L2
			}
			targetCentroids = flexibleTargetSegNum(newCentroidDists, tieMetric, info.flexScale, info.flexTau, baseTargetCentroids)
			if targetCentroids > centroidCount {
				targetCentroids = centroidCount
			}
		}

		// Take the segments of the first targetCentroids of these centroids.
		for i := 0; i < len(newCentroidSegments) && i < targetCentroids; i++ {
			for _, seg := range newCentroidSegments[i] {
				neededSegments[seg.segmentID] = struct{}{}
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
		mlog.Int("baseFixed", baseTargetCentroids),
		mlog.Bool("flexible", info.flexible),
	)
}
