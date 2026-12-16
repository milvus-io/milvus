// Package compactor Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.

package compactor

import (
	"context"
	"sort"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type CentroidsSplitter struct {
	Centroids [][]float32
	Counts    []int64
}

/*
splitCentroids splits centroids into groups with at most maxCentroidsPerGroup per group.
Allows +-1 centroid per group implicitly via move-based balancing.
*/
func (ci *CentroidsSplitter) splitCentroids(
	maxCentroidsPerGroup int,
	minSegments int,
	useAdditionalCentroidIfImbalance bool,
) ([][]int, map[int]int) {
	n := len(ci.Counts)

	mlog.Debug(context.TODO(), "Initial counts", mlog.Int64s("counts", ci.Counts))

	bestBalance := int64(^uint64(0) >> 1)
	var bestBalanceRatio float64
	var bestGroups [][]int
	var bestAssignment map[int]int
	maxK := maxCentroidsPerGroup
	if useAdditionalCentroidIfImbalance {
		maxK++
	}
	for k := 2; k <= maxK; k++ {
		numGroups := (n + k - 1) / k
		if numGroups < minSegments {
			break
		}
		if k > maxCentroidsPerGroup && bestBalanceRatio <= 0.1 {
			mlog.Debug(context.TODO(), "balance is good enough, dont exceed max centroids", mlog.Float64("bestBalanceRatio", bestBalanceRatio))
			break
		}
		mlog.Debug(context.TODO(), "Evaluating k",
			mlog.Int("k", k),
			mlog.Int("numGroups", numGroups),
		)

		groups, assignment, groupCounts := ci.initialAssign(numGroups)
		if groups == nil {
			continue
		}
		ci.balanceGroups(
			groups,
			assignment,
			groupCounts,
			k,
		)

		maxC, minC := maxMin(groupCounts)
		diff := maxC - minC

		mlog.Debug(context.TODO(), "Balance factor for k",
			mlog.Int("k", k),
			mlog.Int64("maxCount", maxC),
			mlog.Int64("minCount", minC),
			mlog.Int64("diff", diff),
		)

		if diff < bestBalance {
			bestBalance = diff
			bestBalanceRatio = float64(diff) / float64(maxC)
			bestGroups = cloneGroups(groups)
			bestAssignment = cloneAssignment(assignment)
		}
	}

	mlog.Debug(context.TODO(), "Best assignment completed",
		mlog.Float64("bestBalanceRatio", bestBalanceRatio),
		mlog.Any("groups", bestGroups),
		mlog.Any("assignment", bestAssignment),
	)

	return bestGroups, bestAssignment
}

/* ---------------- initial assignment ---------------- */
/**
 * give each group one centroid per iteration, always pick the group with the smallest total count so far,
 * while preventing any group from getting two centroids in the same iteration
 */
func (ci *CentroidsSplitter) initialAssign(
	numGroups int,
) ([][]int, map[int]int, []int64) {
	type ic struct {
		i int
		c int64
	}

	n := len(ci.Counts)
	list := make([]ic, n)
	for i := 0; i < n; i++ {
		list[i] = ic{i: i, c: ci.Counts[i]}
	}

	// Sort by descending count (LPT order)
	sort.Slice(list, func(i, j int) bool {
		return list[i].c > list[j].c
	})

	groups := make([][]int, numGroups)
	groupCounts := make([]int64, numGroups)
	assignment := make(map[int]int, n)

	baseSize := n / numGroups
	extra := n % numGroups

	// Precompute capacity per group
	capacity := make([]int, numGroups)
	for g := 0; g < numGroups; g++ {
		capacity[g] = baseSize
		if g < extra {
			capacity[g]++
		}
	}

	for _, v := range list {
		bestGroup := -1
		var bestCount int64

		for g := 0; g < numGroups; g++ {
			if len(groups[g]) >= capacity[g] {
				continue
			}

			if bestGroup == -1 || groupCounts[g] < bestCount {
				bestGroup = g
				bestCount = groupCounts[g]
			}
		}

		// Safety fallback (should never happen if capacity is correct)
		if bestGroup == -1 {
			mlog.Debug(context.TODO(), "no available group capacity during LPT assignment")
			return nil, nil, nil
		}

		groups[bestGroup] = append(groups[bestGroup], v.i)
		groupCounts[bestGroup] += v.c
		assignment[v.i] = bestGroup
	}

	return groups, assignment, groupCounts
}

/* ---------------- balancing ---------------- */
func (ci *CentroidsSplitter) balanceGroups(
	groups [][]int,
	assignment map[int]int,
	groupCounts []int64,
	k int,
) {
	const maxIters = 1000

	for iter := 0; iter < maxIters; iter++ {
		changed := false

		// always try swaps first
		if ci.trySwaps(groups, assignment, groupCounts) {
			changed = true
		}

		// only try moves if imbalance > 10%
		maxC, minC := maxMin(groupCounts)
		if float64(maxC-minC)/float64(maxC) > 0.1 {
			if ci.tryMoves(groups, assignment, groupCounts, k) {
				changed = true
			}
		}

		if !changed {
			mlog.Debug(context.TODO(), "Balance converged", mlog.Int("iters", iter))
			return
		}
	}
}

// tryMoves attempts to move up to maxWidth centroids from one group to another
// respecting the ±1 centroid rule (k-1 <= group size <= k+1)
func (ci *CentroidsSplitter) tryMoves(
	groups [][]int,
	assignment map[int]int,
	groupCounts []int64,
	k int,
) bool {
	nGroups := len(groups)

	for gFrom := 0; gFrom < nGroups; gFrom++ {
		if len(groups[gFrom]) <= k-1 {
			continue
		}
		for gTo := 0; gTo < nGroups; gTo++ {
			if gFrom == gTo {
				continue
			}
			if len(groups[gTo]) >= k+1 {
				continue
			}

			bestIdx := -1
			bestDiff := abs(groupCounts[gFrom] - groupCounts[gTo])

			for _, idx := range groups[gFrom] {
				c := ci.Counts[idx]
				newFrom := groupCounts[gFrom] - c
				newTo := groupCounts[gTo] + c
				newDiff := abs(newFrom - newTo)
				if newDiff < bestDiff {
					bestDiff = newDiff
					bestIdx = idx
				}
			}

			if bestIdx >= 0 {
				removeAll(&groups[gFrom], bestIdx)
				groups[gTo] = append(groups[gTo], bestIdx)
				groupCounts[gFrom] -= ci.Counts[bestIdx]
				groupCounts[gTo] += ci.Counts[bestIdx]
				assignment[bestIdx] = gTo

				return true
			}
		}
	}

	return false
}

func sumCounts(allCounts []int64, idxs []int) int64 {
	var sum int64
	for _, i := range idxs {
		sum += allCounts[i]
	}
	return sum
}

func (ci *CentroidsSplitter) trySwaps(
	groups [][]int,
	assignment map[int]int,
	groupCounts []int64,
) bool {
	for g1 := 0; g1 < len(groups); g1++ {
		for g2 := g1 + 1; g2 < len(groups); g2++ {
			for _, i1 := range groups[g1] {
				c1 := ci.Counts[i1]
				for _, i2 := range groups[g2] {
					c2 := ci.Counts[i2]

					before := abs(groupCounts[g1] - groupCounts[g2])
					after := abs(
						(groupCounts[g1] - c1 + c2) -
							(groupCounts[g2] - c2 + c1),
					)

					if after < before {
						removeAll(&groups[g1], i1)
						removeAll(&groups[g2], i2)

						groups[g1] = append(groups[g1], i2)
						groups[g2] = append(groups[g2], i1)

						groupCounts[g1] = groupCounts[g1] - c1 + c2
						groupCounts[g2] = groupCounts[g2] - c2 + c1

						assignment[i1] = g2
						assignment[i2] = g1

						return true
					}
				}
			}
		}
	}
	return false
}

/* ---------------- helpers ---------------- */

func removeAll(g *[]int, idx int) {
	out := (*g)[:0]
	for _, v := range *g {
		if v != idx {
			out = append(out, v)
		}
	}
	*g = out
}

func maxMin(v []int64) (max, min int64) {
	min = int64(^uint64(0) >> 1)
	for _, x := range v {
		if x > max {
			max = x
		}
		if x < min {
			min = x
		}
	}
	return
}

func abs(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

func cloneGroups(src [][]int) [][]int {
	out := make([][]int, len(src))
	for i := range src {
		out[i] = append([]int{}, src[i]...)
	}
	return out
}

func cloneAssignment(src map[int]int) map[int]int {
	out := make(map[int]int, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (ci *CentroidsSplitter) createTailGroups(
	partitionStats *storage.PartitionStatsSnapshot,
) ([][]int, map[int]int, bool, error) {
	originSegments := ci.getOriginSegments(partitionStats)
	if len(originSegments) == 0 {
		return nil, nil, false, merr.WrapErrServiceInternalMsg("there are no original segments")
	}

	threshold := ci.computeThreshold(originSegments)
	originCentroidSets := ci.collectOriginCentroidsBySegment(originSegments)
	finalGroups := make([][]int, len(originCentroidSets))
	centroidToGroup := make(map[int]int)
	for i, c := range ci.Centroids {
		matchedGroup := -1
		for segIdx, centroids := range originCentroidSets {
			if ci.isInCentroidSet(c, centroids) {
				matchedGroup = segIdx
				break
			}
		}
		if matchedGroup == -1 {
			return nil, nil, false, merr.WrapErrServiceInternalMsg("centroid not found in origin sets")
		}
		finalGroups[matchedGroup] = append(finalGroups[matchedGroup], i)
		centroidToGroup[i] = matchedGroup
	}

	finalGroups, sinkExists := ci.applyThreshold(finalGroups, threshold)
	if sinkExists {
		// -----------------------------
		// rebuild centroidToGroup AFTER thresholding
		// -----------------------------
		centroidToGroup = make(map[int]int)

		for groupID, group := range finalGroups {
			for _, centroidIdx := range group {
				centroidToGroup[centroidIdx] = groupID
			}
		}
		mlog.Info(context.TODO(), "tail groups has a sink", mlog.Any("finalGroups", finalGroups))
	} else {
		mlog.Info(context.TODO(), "tail groups has no sink", mlog.Any("finalGroups", finalGroups))
	}
	return finalGroups, centroidToGroup, sinkExists, nil
}

// return the original segment stats after previous full clustering compaction
func (ci *CentroidsSplitter) getOriginSegments(
	ps *storage.PartitionStatsSnapshot,
) []storage.SegmentStats {
	var out []storage.SegmentStats
	for _, seg := range ps.SegmentStats {
		if seg.IsOrigin {
			out = append(out, seg)
		}
	}
	return out
}

// computes the threshold for adding to (ore creating new) a tail segment.
// Average origin segment size / number of origin segments
func (ci *CentroidsSplitter) computeThreshold(
	originSegments []storage.SegmentStats,
) float64 {
	numGroups := len(originSegments)
	if numGroups == 0 {
		return 0
	}

	// Compute total new data rows across all centroids
	var totalNewRows int64
	for _, count := range ci.Counts {
		totalNewRows += count
	}

	var totalOriginRows int64
	for _, seg := range originSegments {
		totalOriginRows += int64(seg.NumRows)
	}

	// Use the minimum of two thresholds:
	// 1) Fraction of average new data per group — guarantees at least one tail is created
	//    (by pigeonhole, at least one group must be >= average > threshold)
	// 2) Origin-based threshold — keeps the sink bounded to roughly one origin segment size
	newDataThreshold := 0.25 * float64(totalNewRows) / float64(numGroups)
	originThreshold := float64(totalOriginRows) / float64(numGroups*numGroups)

	if newDataThreshold < originThreshold {
		return newDataThreshold
	}
	return originThreshold
}

// create initial groups of centroids based on original segments stats
func (ci *CentroidsSplitter) collectOriginCentroidsBySegment(
	segments []storage.SegmentStats,
) [][][]float32 {
	groups := make([][][]float32, 0, len(segments))

	for _, seg := range segments {
		var centroids [][]float32

		for _, fs := range seg.FieldStats {
			for _, c := range fs.Centroids {
				centroids = append(centroids, c.GetValue().([]float32))
			}
		}

		groups = append(groups, centroids)
	}

	return groups
}

func (ci *CentroidsSplitter) isInCentroidSet(c []float32, set [][]float32) bool {
	for _, x := range set {
		if equalFloat32Vec(c, x) {
			return true
		}
	}
	return false
}

// move all centroids whose groups didn't receive enough data to the sink group
func (ci *CentroidsSplitter) applyThreshold(
	groups [][]int,
	threshold float64,
) ([][]int, bool) {
	sink := make([]int, 0)

	filtered := make([][]int, 0)
	filtered = append(filtered, nil) // placeholder for group 0 (sink)

	// group 0 is reserved for sink
	for i := 0; i < len(groups); i++ {
		var groupWeight float64 = 0

		for _, centroidIdx := range groups[i] {
			groupWeight += float64(ci.Counts[centroidIdx])
		}

		if groupWeight < threshold {
			sink = append(sink, groups[i]...)
			continue
		}

		filtered = append(filtered, groups[i])
	}

	// finalize sink
	sinkExists := false
	if len(sink) > 0 {
		filtered[0] = sink
		sinkExists = true
	} else {
		filtered = groups
	}

	return filtered, sinkExists
}

// ------------------------------------------------------------

func equalFloat32Vec(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// getIgnoredTails - return non origin segments whose centroids are in the sink group
func (ci *CentroidsSplitter) getTailsInSink(
	ps *storage.PartitionStatsSnapshot,
	sinkGroup []int,
) map[storage.UniqueID]storage.SegmentStats {
	if len(sinkGroup) == 0 {
		return map[storage.UniqueID]storage.SegmentStats{}
	}
	result := make(map[storage.UniqueID]storage.SegmentStats)
	for segID, seg := range ps.SegmentStats {
		if seg.IsOrigin {
			continue
		}
		ignored := false
		for _, fs := range seg.FieldStats {
			for _, v := range fs.Centroids {
				vec := v.GetValue().([]float32)
				for _, cid := range sinkGroup {
					if equalFloat32Vec(ci.Centroids[cid], vec) {
						ignored = true
						result[segID] = seg
						break
					}
				}
				if ignored {
					break
				}
			}
			if ignored {
				break
			}
		}
	}
	return result
}

func (ci *CentroidsSplitter) getSegmentMap(ps *storage.PartitionStatsSnapshot,
	centroidToGroup map[int]int,
) (map[storage.UniqueID]int, error) {
	result := make(map[storage.UniqueID]int)
	for segID, seg := range ps.SegmentStats {
		found := false
		for _, fs := range seg.FieldStats {
			for _, v := range fs.Centroids {
				vec := v.GetValue().([]float32)
				for cid, centroid := range ci.Centroids {
					if equalFloat32Vec(vec, centroid) {
						gid, ok := centroidToGroup[cid]
						if !ok {
							return nil, merr.WrapErrServiceInternalMsg("centroid %d not assigned to group", cid)
						}
						result[segID] = gid
						found = true
						break
					}
				}
				if found {
					break
				}
			}
			if found {
				break
			}
		}
		if !found {
			return nil, merr.WrapErrServiceInternalMsg(
				"segment %d could not be mapped to any group",
				segID,
			)
		}
	}
	return result, nil
}
