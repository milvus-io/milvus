// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package index

import (
	"cmp"
	"math"
	"math/rand/v2"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
)

// TODO(cluster-index): Migrate vector normalization, distance, and weighted centroid/k-means
// math kernels in this file into Knowhere C++ SIMD operators.

const (
	refreshKMeansIterations         = 8
	refreshMaxSplitChildren         = 8
	refreshMaxCentroidSplitChildren = 8
	refreshSplitIdealMaxSamples     = 10000
	refreshScoreSampleRows          = 1024
	minCoincidentRelShift           = 1e-5
)

type weightedCentroidItem struct {
	Centroid []float32
	Weight   int64
}

func normalizeUnitFP32(v []float32) ([]float32, bool) {
	var maxAbs float64
	for _, x := range v {
		fx := float64(x)
		if math.IsNaN(fx) || math.IsInf(fx, 0) {
			return nil, false
		}
		if ax := math.Abs(fx); ax > maxAbs {
			maxAbs = ax
		}
	}
	if maxAbs == 0 {
		return nil, false
	}
	invMax := 1.0 / maxAbs
	var scaledSq float64
	for _, x := range v {
		sv := float64(x) * invMax
		scaledSq += sv * sv
	}
	scaledNorm := math.Sqrt(scaledSq)
	if scaledNorm <= 0 || math.IsNaN(scaledNorm) || math.IsInf(scaledNorm, 0) {
		return nil, false
	}
	scale := invMax / scaledNorm
	out := make([]float32, len(v))
	for i, x := range v {
		out[i] = float32(float64(x) * scale)
	}
	return out, true
}

// vectorDistanceFP32 returns a minimization distance under metricType ("L2", "IP", "COSINE").
// Smaller values always mean closer / better affinity.
func vectorDistanceFP32(a, b []float32, metricType string) float64 {
	switch metricType {
	case "IP", "COSINE":
		var dot float64
		for i := range a {
			dot += float64(a[i]) * float64(b[i])
		}
		return -dot
	default: // "L2"
		var sq float64
		for i := range a {
			d := float64(a[i]) - float64(b[i])
			sq += d * d
		}
		return sq
	}
}

func firstUnmaskedSlot(disableBitset []byte, numCentroids int) int {
	for slot := 0; slot < numCentroids; slot++ {
		if !isSlotMasked(disableBitset, slot) {
			return slot
		}
	}
	return -1
}

func isSlotMasked(disableBitset []byte, slot int) bool {
	if len(disableBitset) == 0 || slot < 0 {
		return false
	}
	byteIdx := slot >> 3
	if byteIdx >= len(disableBitset) {
		return false
	}
	return (disableBitset[byteIdx] & (1 << uint(slot&7))) != 0
}

// exactLinearScanWritableSlot performs an exact O(K) scan over unmasked slots (!isSlotMasked)
// when Knowhere HNSW top-1 search returns slot < 0 under high masking ratios.
func exactLinearScanWritableSlot(
	vec []float32,
	centroidsFlat []float32,
	dim int,
	metricType string,
	disableBitset []byte,
	numCentroids int,
) int {
	if dim <= 0 || len(vec) != dim || len(centroidsFlat) < numCentroids*dim {
		return -1
	}
	query := vec
	if metricType == "COSINE" {
		normed, ok := normalizeUnitFP32(vec)
		if !ok {
			return firstUnmaskedSlot(disableBitset, numCentroids)
		}
		query = normed
	}
	bestSlot := -1
	bestDist := math.Inf(1)
	for slot := 0; slot < numCentroids; slot++ {
		if isSlotMasked(disableBitset, slot) {
			continue
		}
		cand := centroidsFlat[slot*dim : (slot+1)*dim]
		d := vectorDistanceFP32(query, cand, metricType)
		if bestSlot < 0 || d < bestDist {
			bestDist = d
			bestSlot = slot
		}
	}
	return bestSlot
}

// adaptiveXMeansSplit attempts to split a sample set into xWay (clamped to [2, 8]) sub-centroids
// using 8-iteration K-Means, stepping down if a higher-way split degenerates.
// Returns (subCenters, subSampleCounts, true) on success, or (nil, nil, false) when even 2-means
// cannot separate the points (unsplittable duplicate/hotkey).
func adaptiveXMeansSplit(
	samples [][]float32,
	dim int,
	xWay int,
	metricType string,
	seed uint64,
) ([][]float32, []int, bool) {
	if dim <= 0 || len(samples) < 2 {
		return nil, nil, false
	}
	xWay = max(2, min(refreshMaxCentroidSplitChildren, xWay))

	clean := make([][]float32, 0, len(samples))
	for _, s := range samples {
		if len(s) != dim {
			continue
		}
		if metricType == "COSINE" {
			if normed, ok := normalizeUnitFP32(s); ok {
				clean = append(clean, normed)
			}
		} else {
			clean = append(clean, s)
		}
	}
	if len(clean) < 2 {
		return nil, nil, false
	}
	maxWay := min(xWay, len(clean)/2)
	if maxWay < 2 {
		maxWay = 2
	}

	for way := maxWay; way >= 2; {
		centers, counts, ok := runKMeansFixedWay(clean, dim, way, metricType, seed^uint64(way))
		if ok {
			return centers, counts, true
		}
		if way > 8 {
			way = max(8, way-max(1, way/4))
		} else {
			way--
		}
	}
	return nil, nil, false
}

func runKMeansFixedWay(
	pts [][]float32,
	dim int,
	k int,
	metricType string,
	seed uint64,
) ([][]float32, []int, bool) {
	if len(pts) < k || k < 2 {
		return nil, nil, false
	}
	// Deterministic farthest-first / K-Means++ seeding.
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	firstIdx := int(rng.Uint64() % uint64(len(pts)))
	centers := make([][]float32, 0, k)
	centers = append(centers, append([]float32(nil), pts[firstIdx]...))

	var maxNormSq float64
	for _, p := range pts {
		var nsq float64
		for d := 0; d < dim; d++ {
			fv := float64(p[d])
			nsq += fv * fv
		}
		if nsq > maxNormSq {
			maxNormSq = nsq
		}
	}
	spreadFloor := maxNormSq * 1e-12

	minSq := make([]float64, len(pts))
	for i := range minSq {
		minSq[i] = math.Inf(1)
	}
	for len(centers) < k {
		last := centers[len(centers)-1]
		bestIdx := -1
		bestSpread := 0.0
		for i, p := range pts {
			// Use Euclidean spread in embedding space (on unit vectors for COSINE) so seeds are distinct.
			var l2sq float64
			for d := 0; d < dim; d++ {
				df := float64(p[d]) - float64(last[d])
				l2sq += df * df
			}
			if l2sq < minSq[i] {
				minSq[i] = l2sq
			}
			if minSq[i] > bestSpread {
				bestSpread = minSq[i]
				bestIdx = i
			}
		}
		if bestIdx < 0 || bestSpread <= 0 || bestSpread <= spreadFloor {
			return nil, nil, false
		}
		centers = append(centers, append([]float32(nil), pts[bestIdx]...))
	}

	assign := make([]int, len(pts))
	counts := make([]int, k)
	sums := make([]float64, k*dim)

	for iter := 0; iter < refreshKMeansIterations; iter++ {
		for c := range counts {
			counts[c] = 0
		}
		for i := range sums {
			sums[i] = 0
		}
		changed := false
		for i, p := range pts {
			bestC := 0
			bestD := vectorDistanceFP32(p, centers[0], metricType)
			for c := 1; c < k; c++ {
				if d := vectorDistanceFP32(p, centers[c], metricType); d < bestD {
					bestD = d
					bestC = c
				}
			}
			if iter == 0 || assign[i] != bestC {
				assign[i] = bestC
				changed = true
			}
			counts[bestC]++
			base := bestC * dim
			for d := 0; d < dim; d++ {
				sums[base+d] += float64(p[d])
			}
		}
		for c := 0; c < k; c++ {
			if counts[c] == 0 {
				return nil, nil, false
			}
			base := c * dim
			if metricType == "COSINE" {
				norm := clusterutil.ScaledL2NormFP64(sums[base : base+dim])
				if norm <= 0 {
					return nil, nil, false
				}
				inv := 1.0 / norm
				for d := 0; d < dim; d++ {
					centers[c][d] = float32(sums[base+d] * inv)
				}
			} else {
				inv := 1.0 / float64(counts[c])
				for d := 0; d < dim; d++ {
					centers[c][d] = float32(sums[base+d] * inv)
				}
			}
		}
		if !changed && iter > 0 {
			break
		}
	}

	// Reject coincident sub-centroids so duplicate-vector hotkeys cleanly trigger fallback.
	for i := 0; i < k; i++ {
		if counts[i] == 0 {
			return nil, nil, false
		}
		for j := i + 1; j < k; j++ {
			if clusterutil.RelativeCentroidShiftL2(centers[i], centers[j]) < minCoincidentRelShift {
				return nil, nil, false
			}
		}
	}
	return centers, counts, true
}

// preSplitHotspotCentroidsRestoreWeights pre-splits any writable centroid with row_count > targetCap
// (or when len(writable) < minPool) on its sampled vectors and restores each child's weight back to
// original physical row scale via w_j = max(1, round(c.row_count * s_j / S_c)).
func preSplitHotspotCentroidsRestoreWeights(
	writable []clusterutil.CentroidRow,
	samplesByCID map[int32][][]float32,
	dim int,
	targetCap int64,
	minPool int,
	metricType string,
	seed uint64,
) []weightedCentroidItem {
	if targetCap < 1 {
		targetCap = 1
	}
	pool := make([]weightedCentroidItem, 0, max(len(writable), minPool))
	for _, c := range writable {
		weight := max(int64(1), c.RowCount)
		needSplit := c.RowCount > targetCap || len(writable) < minPool
		vecs := samplesByCID[c.ClusterLocalID]
		if !needSplit || c.UnsplittableHotkey || len(vecs) < 2 {
			pool = append(pool, weightedCentroidItem{
				Centroid: append([]float32(nil), c.Centroid...),
				Weight:   weight,
			})
			continue
		}
		xWay := int(max(int64(2), min(int64(refreshMaxSplitChildren), (c.RowCount+targetCap-1)/targetCap)))
		subCenters, subCounts, ok := adaptiveXMeansSplit(vecs, dim, xWay, metricType, seed^uint64(c.ClusterLocalID))
		if !ok || len(subCenters) < 2 {
			pool = append(pool, weightedCentroidItem{
				Centroid: append([]float32(nil), c.Centroid...),
				Weight:   weight,
			})
			continue
		}
		var totalSampled int
		for _, sc := range subCounts {
			totalSampled += sc
		}
		if totalSampled <= 0 {
			totalSampled = len(subCenters)
		}
		for j, mu := range subCenters {
			restored := int64(math.Round(float64(weight) * float64(subCounts[j]) / float64(totalSampled)))
			if restored < 1 {
				restored = 1
			}
			pool = append(pool, weightedCentroidItem{
				Centroid: mu,
				Weight:   restored,
			})
		}
	}
	return pool
}

// balancedKMeansPartition partitions weighted centroid items into m buckets (2 <= m <= len(items))
// using 8-iteration capacity-constrained Balanced K-Means with per-bucket cap ceil(1.10 * totalW / m).
// Every returned bucket is guaranteed non-empty.
func balancedKMeansPartition(
	items []weightedCentroidItem,
	dim int,
	m int,
	metricType string,
) ([][]weightedCentroidItem, bool) {
	if dim <= 0 || len(items) < 2 || m < 2 {
		return nil, false
	}
	mEff := min(m, len(items))
	var totalWeight int64
	normalized := make([]weightedCentroidItem, len(items))
	for i, it := range items {
		w := max(int64(1), it.Weight)
		vec := append([]float32(nil), it.Centroid...)
		if metricType == "COSINE" {
			if normed, ok := normalizeUnitFP32(vec); ok {
				vec = normed
			}
		}
		normalized[i] = weightedCentroidItem{Centroid: vec, Weight: w}
		totalWeight += w
	}
	capWeight := max(int64(1), int64(math.Ceil(1.10*float64(totalWeight)/float64(mEff))))

	// Deterministic farthest-first seed initialization starting from the heaviest centroid.
	heaviestIdx := 0
	for i := 1; i < len(normalized); i++ {
		if normalized[i].Weight > normalized[heaviestIdx].Weight {
			heaviestIdx = i
		}
	}
	centers := make([][]float32, 0, mEff)
	chosenSeed := make([]bool, len(normalized))
	chosenSeed[heaviestIdx] = true
	centers = append(centers, append([]float32(nil), normalized[heaviestIdx].Centroid...))

	minSpread := make([]float64, len(normalized))
	for i := range minSpread {
		minSpread[i] = math.Inf(1)
	}
	for len(centers) < mEff {
		last := centers[len(centers)-1]
		bestIdx := -1
		bestVal := -1.0
		for i, it := range normalized {
			if chosenSeed[i] {
				continue
			}
			var l2sq float64
			for d := 0; d < dim; d++ {
				df := float64(it.Centroid[d]) - float64(last[d])
				l2sq += df * df
			}
			if l2sq < minSpread[i] {
				minSpread[i] = l2sq
			}
			weightedSpread := minSpread[i] * float64(it.Weight)
			if weightedSpread > bestVal {
				bestVal = weightedSpread
				bestIdx = i
			}
		}
		if bestIdx < 0 {
			for i := range normalized {
				if !chosenSeed[i] {
					bestIdx = i
					break
				}
			}
		}
		if bestIdx < 0 {
			break
		}
		chosenSeed[bestIdx] = true
		centers = append(centers, append([]float32(nil), normalized[bestIdx].Centroid...))
	}
	mEff = len(centers)
	if mEff < 2 {
		return nil, false
	}

	type orderEntry struct {
		idx    int
		margin float64
	}
	order := make([]orderEntry, len(normalized))
	assign := make([]int, len(normalized))
	loads := make([]int64, mEff)
	counts := make([]int, mEff)

	for iter := 0; iter < refreshKMeansIterations; iter++ {
		for b := 0; b < mEff; b++ {
			loads[b] = 0
			counts[b] = 0
		}
		for i, it := range normalized {
			d1, d2 := math.Inf(1), math.Inf(1)
			for b := 0; b < mEff; b++ {
				d := vectorDistanceFP32(it.Centroid, centers[b], metricType)
				if d < d1 {
					d2 = d1
					d1 = d
				} else if d < d2 {
					d2 = d
				}
			}
			order[i] = orderEntry{idx: i, margin: d2 - d1}
		}
		slices.SortFunc(order, func(a, b orderEntry) int {
			wa, wb := normalized[a.idx].Weight, normalized[b.idx].Weight
			if c := cmp.Compare(wb, wa); c != 0 {
				return c
			}
			if c := cmp.Compare(b.margin, a.margin); c != 0 {
				return c
			}
			return cmp.Compare(a.idx, b.idx)
		})

		emptyBuckets := mEff
		for pos, oe := range order {
			it := normalized[oe.idx]
			remItems := len(order) - pos
			mustFillEmpty := remItems <= emptyBuckets

			bestB := -1
			bestD := math.Inf(1)
			for b := 0; b < mEff; b++ {
				if mustFillEmpty && counts[b] > 0 {
					continue
				}
				// Allow an empty bucket to accept a single oversized item so it never starves.
				if counts[b] > 0 && loads[b]+it.Weight > capWeight {
					continue
				}
				d := vectorDistanceFP32(it.Centroid, centers[b], metricType)
				if bestB < 0 || d < bestD {
					bestD = d
					bestB = b
				}
			}
			if bestB < 0 {
				// All candidate buckets reached capWeight; pick the least-loaded bucket (tie-break by distance).
				for b := 0; b < mEff; b++ {
					if mustFillEmpty && counts[b] > 0 {
						continue
					}
					d := vectorDistanceFP32(it.Centroid, centers[b], metricType)
					if bestB < 0 || loads[b] < loads[bestB] || (loads[b] == loads[bestB] && d < bestD) {
						bestB = b
						bestD = d
					}
				}
			}
			if counts[bestB] == 0 {
				emptyBuckets--
			}
			counts[bestB]++
			loads[bestB] += it.Weight
			assign[oe.idx] = bestB
		}

		// Recompute weighted centers.
		sums := make([]float64, mEff*dim)
		for i, it := range normalized {
			b := assign[i]
			fw := float64(it.Weight)
			base := b * dim
			for d := 0; d < dim; d++ {
				sums[base+d] += fw * float64(it.Centroid[d])
			}
		}
		for b := 0; b < mEff; b++ {
			if loads[b] <= 0 {
				continue
			}
			base := b * dim
			if metricType == "COSINE" {
				norm := clusterutil.ScaledL2NormFP64(sums[base : base+dim])
				if norm > 0 {
					inv := 1.0 / norm
					for d := 0; d < dim; d++ {
						centers[b][d] = float32(sums[base+d] * inv)
					}
				}
			} else {
				inv := 1.0 / float64(loads[b])
				for d := 0; d < dim; d++ {
					centers[b][d] = float32(sums[base+d] * inv)
				}
			}
		}
	}

	buckets := make([][]weightedCentroidItem, 0, mEff)
	tmp := make([][]weightedCentroidItem, mEff)
	for i := range items {
		b := assign[i]
		tmp[b] = append(tmp[b], items[i])
	}
	for _, bkt := range tmp {
		if len(bkt) > 0 {
			buckets = append(buckets, bkt)
		}
	}
	if len(buckets) < 2 {
		return nil, false
	}
	return buckets, true
}
