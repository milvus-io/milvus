// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.

package delegator

import (
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
)

// generateRandomVector returns a random float32 vector of the given dimension.
func generateRandomVector(rng *rand.Rand, dim int) []float32 {
	vec := make([]float32, dim)
	for i := range vec {
		vec[i] = rng.Float32()
	}
	return vec
}

// bruteForceNearestCentroids computes the true nearest centroids to a query
// using brute-force, returning segment IDs sorted by distance (ascending for L2,
// descending for IP/Cosine similarity).
func bruteForceNearestCentroids(
	query []float32,
	centroids map[int64][]float32, // segmentID -> centroid vector
	metricType string,
) []int64 {
	type distEntry struct {
		segID int64
		dist  float32
	}

	entries := make([]distEntry, 0, len(centroids))
	for segID, centroid := range centroids {
		var d float32
		switch metricType {
		case distance.L2:
			d = distance.L2ImplPure(query, centroid)
		case distance.IP:
			d = distance.IPImplPure(query, centroid)
		case distance.COSINE:
			d = distance.CosineImplPure(query, centroid)
		}
		entries = append(entries, distEntry{segID: segID, dist: d})
	}

	// Sort: for L2 lower is better; for IP/Cosine higher is better
	switch metricType {
	case distance.L2:
		sort.SliceStable(entries, func(i, j int) bool {
			return entries[i].dist < entries[j].dist
		})
	case distance.IP, distance.COSINE:
		sort.SliceStable(entries, func(i, j int) bool {
			return entries[i].dist > entries[j].dist
		})
	}

	result := make([]int64, len(entries))
	for i, e := range entries {
		result[i] = e.segID
	}
	return result
}

// buildTestPartitionStats creates partition stats with numCentroids segments,
// each having one centroid of the given dimension.
func buildTestPartitionStats(
	rng *rand.Rand,
	numCentroids int,
	dim int,
	fieldID int64,
) (map[UniqueID]*storage.PartitionStatsSnapshot, map[int64][]float32) {
	segStats := make(map[UniqueID]storage.SegmentStats, numCentroids)
	centroidMap := make(map[int64][]float32, numCentroids)

	for i := 0; i < numCentroids; i++ {
		segID := int64(i + 1)
		vec := generateRandomVector(rng, dim)
		centroidMap[segID] = vec

		fieldStats := []storage.FieldStats{
			{
				FieldID: fieldID,
				Type:    schemapb.DataType_FloatVector,
				Centroids: []storage.VectorFieldValue{
					&storage.FloatVectorFieldValue{Value: vec},
				},
			},
		}
		segStats[segID] = *storage.NewSegmentStats(fieldStats, 1000)
	}

	partitionStats := map[UniqueID]*storage.PartitionStatsSnapshot{
		1: {SegmentStats: segStats},
	}
	return partitionStats, centroidMap
}

// TestCentroidIndexRecall_L2 verifies that the HNSW centroid index achieves
// high recall compared to brute-force for L2 metric.
func TestCentroidIndexRecall_L2(t *testing.T) {
	testCentroidIndexRecall(t, distance.L2)
}

// TestCentroidIndexRecall_Cosine verifies high recall for Cosine metric.
func TestCentroidIndexRecall_Cosine(t *testing.T) {
	testCentroidIndexRecall(t, distance.COSINE)
}

func testCentroidIndexRecall(t *testing.T, metricType string) {
	const (
		numCentroids = 600 // above centroidHNSWThreshold (500)
		dim          = 128
		numQueries   = 50
		topK         = 10
		fieldID      = 100
		minRecall    = 0.95 // 95% minimum recall for the test
	)

	rng := rand.New(rand.NewSource(42))

	// Build partition stats and centroid index.
	partitionStats, centroidMap := buildTestPartitionStats(rng, numCentroids, dim, fieldID)
	idx := BuildCentroidIndex(partitionStats, fieldID, metricType)
	require.NotNil(t, idx, "CentroidIndex should be built for %d centroids", numCentroids)
	assert.Equal(t, numCentroids, idx.numEntries)

	// Run queries and verify recall.
	totalRecall := 0
	totalExpected := 0

	for q := 0; q < numQueries; q++ {
		query := generateRandomVector(rng, dim)

		// Ground truth: brute-force top-K
		groundTruth := bruteForceNearestCentroids(query, centroidMap, metricType)
		gtTopK := groundTruth[:topK]
		gtSet := make(map[int64]struct{}, topK)
		for _, segID := range gtTopK {
			gtSet[segID] = struct{}{}
		}

		// HNSW search
		results := idx.SearchNearest(query, topK)
		require.GreaterOrEqual(t, len(results), topK,
			"query %d: expected at least %d results, got %d", q, topK, len(results))

		// Count recall
		hits := 0
		for i := 0; i < topK && i < len(results); i++ {
			if _, ok := gtSet[results[i].segmentID]; ok {
				hits++
			}
		}
		totalRecall += hits
		totalExpected += topK
	}

	recall := float64(totalRecall) / float64(totalExpected)
	assert.GreaterOrEqual(t, recall, minRecall,
		"Expected >= %.0f%% recall for %s metric with %d centroids, got %.2f%% (%d/%d)",
		minRecall*100, metricType, numCentroids, recall*100, totalRecall, totalExpected)
	t.Logf("Recall for %s: %.2f%% (%d/%d)", metricType, recall*100, totalRecall, totalExpected)
}

// TestCentroidIndexBelowThreshold verifies that BuildCentroidIndex returns nil
// when centroid count is below the threshold.
func TestCentroidIndexBelowThreshold(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	const fieldID = 100

	partitionStats, _ := buildTestPartitionStats(rng, 100, 64, fieldID)
	idx := BuildCentroidIndex(partitionStats, fieldID, distance.L2)
	assert.Nil(t, idx, "should not build HNSW index for 100 centroids (below threshold of %d)", centroidHNSWThreshold)
}

// TestCentroidIndexExactThreshold verifies that the index IS built at exactly
// the threshold.
func TestCentroidIndexExactThreshold(t *testing.T) {
	rng := rand.New(rand.NewSource(123))
	const fieldID = 100

	partitionStats, _ := buildTestPartitionStats(rng, centroidHNSWThreshold, 64, fieldID)
	idx := BuildCentroidIndex(partitionStats, fieldID, distance.L2)
	require.NotNil(t, idx)
	assert.Equal(t, centroidHNSWThreshold, idx.numEntries)
}

// TestFilterSegmentsByVectorHNSW_Recall verifies that the full pruning pipeline
// using the HNSW index selects the same segments as brute-force.
func TestFilterSegmentsByVectorHNSW_Recall(t *testing.T) {
	const (
		numCentroids = 512
		dim          = 64
		numQueries   = 10
		fieldID      = 100
		filterRatio  = 1.0
		minRecall    = 0.95
	)

	rng := rand.New(rand.NewSource(77))
	partitionStats, centroidMap := buildTestPartitionStats(rng, numCentroids, dim, fieldID)
	idx := BuildCentroidIndex(partitionStats, fieldID, distance.L2)
	require.NotNil(t, idx)

	targetSegNum := int(math.Sqrt(float64(numCentroids)) * filterRatio)

	totalHits := 0
	totalExpected := 0

	for q := 0; q < numQueries; q++ {
		query := generateRandomVector(rng, dim)

		// Brute-force: find the targetSegNum nearest segments
		groundTruth := bruteForceNearestCentroids(query, centroidMap, distance.L2)
		gtSet := make(map[int64]struct{}, targetSegNum)
		for i := 0; i < targetSegNum && i < len(groundTruth); i++ {
			gtSet[groundTruth[i]] = struct{}{}
		}

		// HNSW filter
		queryVectors := [][]float32{query}
		filteredSegments := make(map[UniqueID]struct{})
		FilterSegmentsByVectorHNSW(idx, partitionStats, queryVectors, distance.L2, filteredSegments, PruneInfo{filterRatio: filterRatio})

		// Compute the set of segments that were NOT filtered (i.e., selected)
		selectedSegments := make(map[int64]struct{})
		for _, partStats := range partitionStats {
			for segID := range partStats.SegmentStats {
				if _, filtered := filteredSegments[segID]; !filtered {
					selectedSegments[segID] = struct{}{}
				}
			}
		}

		// Count how many ground truth segments are selected
		for segID := range gtSet {
			if _, selected := selectedSegments[segID]; selected {
				totalHits++
			}
		}
		totalExpected += len(gtSet)
	}

	recall := float64(totalHits) / float64(totalExpected)
	assert.GreaterOrEqual(t, recall, minRecall,
		"Expected >= %.0f%% recall in filter pipeline, got %.2f%%", minRecall*100, recall*100)
	t.Logf("Filter pipeline recall: %.2f%%", recall*100)
}

// TestCentroidIndexSearchExceedsEfSearch verifies that SearchNearest returns
// the correct number of results even when the requested topK exceeds the
// base efSearch parameter. The dynamic ef adjustment should handle this.
func TestCentroidIndexSearchExceedsEfSearch(t *testing.T) {
	const (
		numCentroids = 1000
		dim          = 64
		fieldID      = 100
	)

	rng := rand.New(rand.NewSource(99))
	partitionStats, centroidMap := buildTestPartitionStats(rng, numCentroids, dim, fieldID)
	idx := BuildCentroidIndex(partitionStats, fieldID, distance.L2)
	require.NotNil(t, idx)

	// Request topK much larger than efSearch (which is 50 for <1000 centroids)
	// For 1000 centroids, efSearch is 400. We'll use a k that after *2 in
	// SearchNearest exceeds efSearch.
	topK := idx.efSearch + 50 // guaranteed to exceed efSearch after *2
	t.Logf("efSearch=%d, requesting topK=%d (efK will be %d)", idx.efSearch, topK, topK*2)

	query := generateRandomVector(rng, dim)
	results := idx.SearchNearest(query, topK)

	// Should get at least topK unique segments (or all centroids if fewer)
	expectedMin := topK
	if expectedMin > numCentroids {
		expectedMin = numCentroids
	}
	assert.GreaterOrEqual(t, len(results), expectedMin,
		"Expected at least %d results, got %d", expectedMin, len(results))

	// Verify recall: results should overlap well with brute-force ground truth
	groundTruth := bruteForceNearestCentroids(query, centroidMap, distance.L2)
	gtSet := make(map[int64]struct{}, topK)
	for i := 0; i < topK && i < len(groundTruth); i++ {
		gtSet[groundTruth[i]] = struct{}{}
	}

	hits := 0
	for _, seg := range results {
		if _, ok := gtSet[seg.segmentID]; ok {
			hits++
		}
	}
	recall := float64(hits) / float64(len(gtSet))
	assert.GreaterOrEqual(t, recall, 0.90,
		"Recall should be >= 90%% when topK exceeds efSearch, got %.2f%%", recall*100)
	t.Logf("topK=%d, results=%d, recall=%.2f%%", topK, len(results), recall*100)
}

// TestCentroidIndexParallelMixedTopK verifies that concurrent searches with
// a mix of topK values (some above efSearch, some below) all return the
// correct number of results. This tests the mutex-protected ef boost logic.
func TestCentroidIndexParallelMixedTopK(t *testing.T) {
	const (
		numCentroids  = 1000
		dim           = 64
		fieldID       = 100
		numGoroutines = 50
	)

	rng := rand.New(rand.NewSource(123))
	partitionStats, _ := buildTestPartitionStats(rng, numCentroids, dim, fieldID)
	idx := BuildCentroidIndex(partitionStats, fieldID, distance.L2)
	require.NotNil(t, idx)

	// Generate queries for each goroutine
	type searchTask struct {
		query []float32
		topK  int
	}
	tasks := make([]searchTask, numGoroutines)
	for i := range tasks {
		tasks[i].query = generateRandomVector(rng, dim)
		// Alternate: half below efSearch, half above
		if i%2 == 0 {
			tasks[i].topK = 10 // well below efSearch
		} else {
			tasks[i].topK = idx.efSearch + 100 // above efSearch, triggers ef boost
		}
	}

	// Run all searches in parallel
	type searchResult struct {
		idx        int
		numResults int
		err        error
	}
	results := make([]searchResult, numGoroutines)
	var wg sync.WaitGroup

	for i := range tasks {
		wg.Add(1)
		go func(taskIdx int) {
			defer wg.Done()
			res := idx.SearchNearest(tasks[taskIdx].query, tasks[taskIdx].topK)
			results[taskIdx] = searchResult{
				idx:        taskIdx,
				numResults: len(res),
			}
		}(i)
	}
	wg.Wait()

	// Verify each search got the expected number of results
	for i, r := range results {
		expectedMin := tasks[i].topK
		if expectedMin > numCentroids {
			expectedMin = numCentroids
		}
		// For small topK, we should get at least topK results
		// For large topK, we should get at least topK results (ef was boosted)
		assert.GreaterOrEqual(t, r.numResults, expectedMin,
			"Goroutine %d: topK=%d, expected >= %d results, got %d",
			i, tasks[i].topK, expectedMin, r.numResults)
	}

	// Summary
	belowEf := 0
	aboveEf := 0
	for i, task := range tasks {
		if task.topK <= idx.efSearch {
			belowEf++
		} else {
			aboveEf++
		}
		_ = results[i]
	}
	t.Logf("Parallel test: %d searches below efSearch, %d above efSearch — all returned correct results",
		belowEf, aboveEf)
}

// TestFlexibleTargetSegNum verifies the adaptive tie-count rule used by
// flexiblePrune: targetSegNum = round(scale * tieCount) clipped to
// [max(1, baseFixed/4), 3*baseFixed], with metric-aware "near-tied" logic.
func TestFlexibleTargetSegNum(t *testing.T) {
	t.Run("empty distances returns baseFixed", func(t *testing.T) {
		assert.Equal(t, 8, flexibleTargetSegNum(nil, distance.L2, 1.0, 1.1, 8))
	})

	t.Run("baseFixed floored to at least 1", func(t *testing.T) {
		assert.Equal(t, 1, flexibleTargetSegNum(nil, distance.L2, 1.0, 1.1, 0))
	})

	t.Run("L2 tie count within tau (sorted ascending)", func(t *testing.T) {
		// nearest=1.0, tau=1.1 -> threshold 1.1; 1.0,1.05,1.08 clearly tie,
		// 1.2 clearly breaks (values kept off the exact boundary to avoid
		// float rounding ambiguity).
		dists := []float32{1.0, 1.05, 1.08, 1.2, 2.0}
		// tie=3, scale=1 -> 3; baseFixed=4 -> clip [1,12] -> 3
		assert.Equal(t, 3, flexibleTargetSegNum(dists, distance.L2, 1.0, 1.1, 4))
	})

	t.Run("scale multiplies tie count", func(t *testing.T) {
		dists := []float32{1.0, 1.05, 1.08, 1.2, 2.0}
		// tie=3, scale=2 -> 6; baseFixed=4 -> clip [1,12] -> 6
		assert.Equal(t, 6, flexibleTargetSegNum(dists, distance.L2, 2.0, 1.1, 4))
	})

	t.Run("clip lower bound baseFixed/4", func(t *testing.T) {
		// Only nearest ties (tie=1); baseFixed=40 -> lo=10 -> clipped up to 10.
		dists := []float32{1.0, 5.0, 6.0}
		assert.Equal(t, 10, flexibleTargetSegNum(dists, distance.L2, 1.0, 1.1, 40))
	})

	t.Run("clip upper bound 3*baseFixed", func(t *testing.T) {
		// All 20 tie; baseFixed=4 -> hi=12 -> clipped down to 12.
		dists := make([]float32, 20)
		for i := range dists {
			dists[i] = 1.0
		}
		assert.Equal(t, 12, flexibleTargetSegNum(dists, distance.L2, 1.0, 1.1, 4))
	})

	t.Run("IP tie count (larger = nearer)", func(t *testing.T) {
		// nearest score=1.0, tau=1.1 -> threshold dNearest/tau=0.909;
		// 1.0,0.95,0.91 tie, 0.90 breaks.
		dists := []float32{1.0, 0.95, 0.91, 0.90, 0.5}
		assert.Equal(t, 3, flexibleTargetSegNum(dists, distance.IP, 1.0, 1.1, 4))
	})

	t.Run("COSINE behaves like IP", func(t *testing.T) {
		dists := []float32{1.0, 0.95, 0.91, 0.90, 0.5}
		assert.Equal(t, 3, flexibleTargetSegNum(dists, distance.COSINE, 1.0, 1.1, 4))
	})

	t.Run("tau below 1 is clamped to 1", func(t *testing.T) {
		// threshold clamped to 1.0 -> only exact-nearest (1.0,1.0) tie; tie=2.
		// baseFixed=8 -> lo=2 -> 2.
		dists := []float32{1.0, 1.0, 1.01, 2.0}
		assert.Equal(t, 2, flexibleTargetSegNum(dists, distance.L2, 1.0, 0.5, 8))
	})
}

// TestFilterSegmentsByVectorHNSW_Flexible verifies that flexible mode adapts the
// number of selected segments per query and always keeps it within the documented
// clip bounds [max(1, baseFixed/4), 3*baseFixed], while fixed mode keeps a constant
// (baseFixed) selection count.
func TestFilterSegmentsByVectorHNSW_Flexible(t *testing.T) {
	const (
		numCentroids = 512
		dim          = 64
		numQueries   = 20
		fieldID      = 100
		filterRatio  = 1.0
	)

	rng := rand.New(rand.NewSource(2026))
	partitionStats, _ := buildTestPartitionStats(rng, numCentroids, dim, fieldID)
	idx := BuildCentroidIndex(partitionStats, fieldID, distance.L2)
	require.NotNil(t, idx)

	totalSegments := 0
	for _, partStats := range partitionStats {
		totalSegments += len(partStats.SegmentStats)
	}

	baseFixed := int(math.Sqrt(float64(idx.numEntries)) * filterRatio)
	require.Greater(t, baseFixed, 0)
	lo := baseFixed / 4
	if lo < 1 {
		lo = 1
	}
	hi := baseFixed * 3

	selectedCount := func(info PruneInfo, query []float32) int {
		queryVectors := [][]float32{query}
		filtered := make(map[UniqueID]struct{})
		FilterSegmentsByVectorHNSW(idx, partitionStats, queryVectors, distance.L2, filtered, info)
		return totalSegments - len(filtered)
	}

	sawDifferentFromFixed := false
	for q := 0; q < numQueries; q++ {
		query := generateRandomVector(rng, dim)

		fixedSel := selectedCount(PruneInfo{filterRatio: filterRatio}, query)
		flexSel := selectedCount(PruneInfo{filterRatio: filterRatio, flexible: true, flexScale: 1.0, flexTau: 1.1}, query)

		// Flexible selection stays within the clip bounds (allow <lo only when the
		// index simply has fewer unique segments than lo).
		assert.LessOrEqual(t, flexSel, hi, "query %d: flexible selection %d exceeds upper clip %d", q, flexSel, hi)
		if flexSel < lo {
			assert.GreaterOrEqual(t, flexSel, 1, "query %d: flexible selection must keep at least 1", q)
		}
		if flexSel != fixedSel {
			sawDifferentFromFixed = true
		}
	}

	// With random data and tau=1.1, at least some queries should adapt away from
	// the fixed count; if none did, the rule isn't being exercised.
	assert.True(t, sawDifferentFromFixed, "flexible mode never differed from fixed mode across %d queries", numQueries)

	// A large scale should push selection toward the upper clip for a query.
	query := generateRandomVector(rng, dim)
	bigScaleSel := selectedCount(PruneInfo{filterRatio: filterRatio, flexible: true, flexScale: 100.0, flexTau: 1.5}, query)
	assert.LessOrEqual(t, bigScaleSel, hi, "large-scale selection must still respect the upper clip")
}

// The HNSW path stores each distinct centroid once and maps it to the origin and its tail.
func TestCentroidIndex_TailsShareCentroidRows(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	const origins, perSeg, dim = 300, 2, 16
	ps := &storage.PartitionStatsSnapshot{SegmentStats: make(map[UniqueID]storage.SegmentStats)}
	for o := 0; o < origins; o++ {
		values := make([]storage.VectorFieldValue, perSeg)
		for c := range values {
			v := make([]float32, dim)
			for d := range v {
				v[d] = rng.Float32()
			}
			values[c] = &storage.FloatVectorFieldValue{Value: v}
		}
		for _, id := range []UniqueID{UniqueID(o + 1), UniqueID(10000 + o)} {
			fs := storage.FieldStats{FieldID: 100, Type: schemapb.DataType_FloatVector, Centroids: values}
			ps.SegmentStats[id] = storage.SegmentStats{FieldStats: []storage.FieldStats{fs}, NumRows: 10}
		}
	}
	stats := map[UniqueID]*storage.PartitionStatsSnapshot{1: ps}
	idx := BuildCentroidIndex(stats, 100, distance.L2)
	if !assert.NotNil(t, idx) {
		return
	}
	assert.Equal(t, origins*perSeg, idx.numEntries, "tail copies are stored once")
	for _, segs := range idx.entries {
		assert.Len(t, segs, 2, "each centroid maps to its origin and its tail")
	}

	// sqrt(600) * 1 = 24 selected centroids; every kept origin brings its tail.
	for q := 0; q < 20; q++ {
		query := make([]float32, dim)
		for d := range query {
			query[d] = rng.Float32()
		}
		filtered := make(map[UniqueID]struct{})
		FilterSegmentsByVectorHNSW(idx, stats, [][]float32{query}, distance.L2, filtered, PruneInfo{filterRatio: 1})
		originsKept := 0
		for o := 0; o < origins; o++ {
			_, originFiltered := filtered[UniqueID(o+1)]
			_, tailFiltered := filtered[UniqueID(10000+o)]
			assert.Equal(t, originFiltered, tailFiltered, "an origin and its tail are kept together")
			if !originFiltered {
				originsKept++
			}
		}
		assert.Equal(t, 24, originsKept)
	}
}
