package compaction

import "math"

const (
	compactionFillRate               = 0.85
	defaultCompactionMiddleSizeRatio = 0.25
	defaultClusterMiddleSizeRatio    = 0.5
	minClusterCompactionMiddleRatio  = 0.1
	maxClusterCompactionMiddleRatio  = 0.5
)

func normalizeClusterCompactionMiddleRatio(ratio float64) float64 {
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio <= minClusterCompactionMiddleRatio || ratio > maxClusterCompactionMiddleRatio {
		return defaultClusterMiddleSizeRatio
	}
	return ratio
}

func compactionMiddleSize(idealSize int64) int64 {
	return compactionMiddleSizeWithRatio(idealSize, defaultCompactionMiddleSizeRatio)
}

func compactionMiddleSizeWithRatio(idealSize int64, middleRatio float64) int64 {
	if idealSize <= 0 {
		return 0
	}
	if middleRatio == defaultCompactionMiddleSizeRatio {
		return idealSize / 4
	}
	return max(int64(1), int64(float64(idealSize)*middleRatio))
}

func compactionFullThreshold(idealSize int64) int64 {
	return int64(float64(idealSize) * compactionFillRate)
}

func compactionFragmentThreshold(idealSize int64) int64 {
	return compactionFragmentThresholdWithRatio(idealSize, defaultCompactionMiddleSizeRatio)
}

func compactionFragmentThresholdWithRatio(idealSize int64, middleRatio float64) int64 {
	return int64(float64(compactionMiddleSizeWithRatio(idealSize, middleRatio)) * compactionFillRate)
}

func isFullSegment(idealSize, residualSize int64) bool {
	return residualSize >= compactionFullThreshold(idealSize)
}

func isFragmentSegment(idealSize, residualSize int64) bool {
	return isFragmentSegmentWithRatio(idealSize, residualSize, defaultCompactionMiddleSizeRatio)
}

func isFragmentSegmentWithRatio(idealSize, residualSize int64, middleRatio float64) bool {
	return residualSize < compactionFragmentThresholdWithRatio(idealSize, middleRatio)
}
