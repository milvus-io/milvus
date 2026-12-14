// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.

package delegator

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
	"github.com/milvus-io/milvus/pkg/v3/util/distance/asm"
)

// TestCentroidIndexBenchmark measures latency and recall of the HNSW centroid
// index (with adaptive parameters) against brute-force across various centroid
// counts. This validates that selectHNSWParams picks appropriate parameters
// for each scale.
//
// Run without -gcflags for realistic SIMD performance:
//
//	go test -tags dynamic,test -count=1 -run TestCentroidIndexBenchmark -v -timeout 600s
func TestCentroidIndexBenchmark(t *testing.T) {
	// Force AVX2 SIMD distance functions
	distance.L2Impl = asm.L2
	distance.IPImpl = asm.IP

	const (
		dim        = 1024
		numQueries = 100
		fieldID    = 100
	)

	// Test across different centroid counts to validate adaptive params.
	centroidCounts := []int{500, 1000, 3000, 6600, 10000}
	topK := 40

	rng := rand.New(rand.NewSource(42))

	// Generate queries (shared across all runs)
	queries := make([][]float32, numQueries)
	for i := range queries {
		queries[i] = generateRandomVector(rng, dim)
	}

	t.Logf("%-12s | %-20s | %10s | %10s | %10s | %8s | %8s",
		"Centroids", "Params (M/EfC/EfS)", "BF-1T(µs)", "BF-MT(µs)", "HNSW(µs)", "Recall%", "Build(ms)")
	t.Logf("%-12s-+-%-20s-+-%10s-+-%10s-+-%10s-+-%8s-+-%8s",
		"------------", "--------------------", "----------", "----------", "----------", "--------", "--------")

	for _, numCentroids := range centroidCounts {
		// Generate centroids
		centroidMap := make(map[int64][]float32, numCentroids)
		segStats := make(map[UniqueID]storage.SegmentStats, numCentroids)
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

		// Brute-force single-thread (ground truth)
		bfStart := time.Now()
		groundTruths := make([]map[int64]struct{}, numQueries)
		for q := 0; q < numQueries; q++ {
			ranked := bruteForceNearestCentroids(queries[q], centroidMap, distance.L2)
			gtSet := make(map[int64]struct{}, topK)
			for i := 0; i < topK && i < len(ranked); i++ {
				gtSet[ranked[i]] = struct{}{}
			}
			groundTruths[q] = gtSet
		}
		bfSingleUs := float64(time.Since(bfStart).Microseconds()) / float64(numQueries)

		// Brute-force multi-thread
		mtStart := time.Now()
		for q := 0; q < numQueries; q++ {
			query := queries[q]
			var wg sync.WaitGroup
			var mu sync.Mutex
			type segDist struct {
				segID int64
				dist  float32
			}
			results := make([]segDist, 0, numCentroids)
			for segID, centroid := range centroidMap {
				wg.Add(1)
				go func(sid int64, c []float32) {
					defer wg.Done()
					d := distance.L2Impl(query, c)
					mu.Lock()
					results = append(results, segDist{segID: sid, dist: d})
					mu.Unlock()
				}(segID, centroid)
			}
			wg.Wait()
			_ = results
		}
		bfMultiUs := float64(time.Since(mtStart).Microseconds()) / float64(numQueries)

		// HNSW with adaptive params
		buildStart := time.Now()
		idx := BuildCentroidIndex(partitionStats, fieldID, distance.L2)
		buildMs := float64(time.Since(buildStart).Milliseconds())
		if idx == nil {
			t.Fatalf("BuildCentroidIndex returned nil for %d centroids", numCentroids)
		}

		// Measure HNSW recall and latency
		searchStart := time.Now()
		totalHits := 0
		for q := 0; q < numQueries; q++ {
			results := idx.SearchNearest(queries[q], topK)
			for i := 0; i < topK && i < len(results); i++ {
				if _, ok := groundTruths[q][results[i].segmentID]; ok {
					totalHits++
				}
			}
		}
		hnswUs := float64(time.Since(searchStart).Microseconds()) / float64(numQueries)
		recall := float64(totalHits) / float64(numQueries*topK) * 100.0

		params := selectHNSWParams(numCentroids)
		paramStr := fmt.Sprintf("M=%d EfC=%d EfS=%d", params.M, params.EfConstruction, params.EfSearch)

		t.Logf("%-12d | %-20s | %10.1f | %10.1f | %10.1f | %7.2f%% | %8.0f",
			numCentroids, paramStr, bfSingleUs, bfMultiUs, hnswUs, recall, buildMs)

		// Validate recall is acceptable (>= 95% for all scales)
		if recall < 95.0 {
			t.Errorf("Recall %.2f%% too low for %d centroids with params %s", recall, numCentroids, paramStr)
		}
	}
}
