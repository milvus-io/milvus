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

package sst

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/sstable"

	"github.com/milvus-io/milvus/internal/pkindex"
)

const (
	// AnchorPropertyKey is the Pebble UserProperties key storing serialized
	// Coarse-SST anchor samples for deterministic range partitioning.
	AnchorPropertyKey = "pkindex.anchors.v1"

	anchorFormatVersion byte = 1
	anchorFormatFlags   byte = 0

	defaultAnchorSampleBytes int64 = 1 << 20  // 1 MiB
	defaultAnchorMaxBytes    int64 = 64 << 10 // 64 KiB
	defaultAnchorMaxKeyLen   int   = 128
	defaultAnchorMaxPoints   int   = 512

	// skewRelaxMaxKeyLen bounds expanded anchor keys when a single truncated
	// prefix absorbs >= 25% of table weight, or when long-prefix index-block
	// refinement triggers.
	skewRelaxMaxKeyLen        = 4 << 10
	skewHotPrefixReservoirCap = 16
	skewMaxTrackedHotPrefixes = 4
)

// AnchorPoint represents one sampled key and its cumulative byte weight since
// the previous anchor point. Complete is true when Key is the full logical key
// rather than a truncated prefix.
type AnchorPoint struct {
	Key      []byte
	Complete bool
	Weight   uint64
}

// AnchorTruncator extracts a bounded order-preserving anchor key from an SST
// user key. complete=true indicates that key represents the full logical key
// (not prefix-truncated).
type AnchorTruncator func(userKey []byte, maxLen int) (key []byte, complete bool)

// SplitBoundBuilder converts a selected AnchorPoint into the final range split
// boundary. When nil in ComputeRangeBounds, pt.Key is used verbatim (Backfill).
// PR 3 Dedup supplies a builder that appends 0x00^24 for complete PK keys.
type SplitBoundBuilder func(pt AnchorPoint) []byte

// PrefixRefiner fetches full separator keys within [prefix, upper) from
// overlapping Coarse-SST index blocks when extreme prefix skew concentrates
// weight on a single truncated prefix. upper == nil means +inf.
type PrefixRefiner func(prefix, upper []byte) ([][]byte, error)

// TableAnchors holds the decoded anchor points of one Coarse-SST.
type TableAnchors struct {
	SSTID  int64
	Points []AnchorPoint
}

// AnchorConfig configures the opt-in SST TablePropertyCollector anchor sampler.
type AnchorConfig struct {
	Enabled     bool
	Truncator   AnchorTruncator
	SampleBytes int64
	MaxBytes    int64
	MaxKeyLen   int
	MaxPoints   int
}

// WithAnchorTruncator returns a functional modifier for AnchorConfig that
// installs a custom key truncator (used by PR 3's Dedup composite-key truncator).
func WithAnchorTruncator(fn AnchorTruncator) func(*AnchorConfig) {
	return func(c *AnchorConfig) {
		c.Truncator = fn
	}
}

// DefaultBackfillTruncator returns userKey verbatim (complete=true) when its
// length is at most maxLen, or its first maxLen bytes (complete=false) otherwise.
func DefaultBackfillTruncator(userKey []byte, maxLen int) (key []byte, complete bool) {
	if maxLen <= 0 || len(userKey) <= maxLen {
		return append([]byte{}, userKey...), true
	}
	return append([]byte{}, userKey[:maxLen]...), false
}

// PrefixUpperBound returns the smallest key strictly greater than every key
// starting with prefix, or nil (+inf) when prefix is empty or consists solely
// of 0xFF bytes.
func PrefixUpperBound(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			upper := make([]byte, i+1)
			copy(upper, prefix[:i+1])
			upper[i]++
			return upper
		}
	}
	return nil
}

type collectorPoint struct {
	AnchorPoint
	hotSamples []AnchorPoint
	hotStride  uint64
	hotAcc     uint64
}

type anchorCollector struct {
	truncator AnchorTruncator
	maxBytes  int64
	maxKeyLen int
	maxPoints int

	stride   uint64
	accBytes uint64
	points   []collectorPoint
	lastKey  []byte
	haveLast bool
}

func newAnchorCollector(cfg AnchorConfig) sstable.TablePropertyCollector {
	truncator := cfg.Truncator
	if truncator == nil {
		truncator = DefaultBackfillTruncator
	}
	sampleBytes := cfg.SampleBytes
	if sampleBytes <= 0 {
		sampleBytes = defaultAnchorSampleBytes
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultAnchorMaxBytes
	}
	maxKeyLen := cfg.MaxKeyLen
	if maxKeyLen <= 0 {
		maxKeyLen = defaultAnchorMaxKeyLen
	}
	maxPoints := cfg.MaxPoints
	if maxPoints < 2 {
		maxPoints = defaultAnchorMaxPoints
	}
	return &anchorCollector{
		truncator: truncator,
		maxBytes:  maxBytes,
		maxKeyLen: maxKeyLen,
		maxPoints: maxPoints,
		stride:    uint64(sampleBytes),
	}
}

func (c *anchorCollector) Name() string { return AnchorPropertyKey }

func (c *anchorCollector) Add(key sstable.InternalKey, value []byte) error {
	entryBytes := uint64(len(key.UserKey) + len(value) + 16)
	c.accBytes = satAddUint64(c.accBytes, entryBytes)
	c.lastKey = append(c.lastKey[:0], key.UserKey...)
	c.haveLast = true

	if c.accBytes >= c.stride {
		c.recordSample(key.UserKey, c.accBytes)
		c.accBytes = 0
	}
	return nil
}

func (c *anchorCollector) recordSample(userKey []byte, weight uint64) {
	truncKey, complete := c.truncator(userKey, c.maxKeyLen)
	if n := len(c.points); n > 0 && bytes.Equal(c.points[n-1].Key, truncKey) {
		pt := &c.points[n-1]
		pt.Weight = satAddUint64(pt.Weight, weight)
		pt.Complete = pt.Complete && complete
		if !pt.Complete && skewRelaxMaxKeyLen > c.maxKeyLen {
			c.recordHotSample(pt, userKey, weight)
		}
		return
	}

	cp := collectorPoint{
		AnchorPoint: AnchorPoint{
			Key:      truncKey,
			Complete: complete,
			Weight:   weight,
		},
	}
	if !complete && skewRelaxMaxKeyLen > c.maxKeyLen {
		longKey, longComplete := c.truncator(userKey, skewRelaxMaxKeyLen)
		cp.hotStride = c.stride
		cp.hotSamples = []AnchorPoint{{
			Key:      longKey,
			Complete: longComplete,
			Weight:   weight,
		}}
	}
	c.points = append(c.points, cp)
	c.pruneExcessHotSamples()

	if len(c.points) > c.maxPoints {
		c.collapseCollectorPoints()
		if c.stride <= math.MaxUint64/2 {
			c.stride *= 2
		}
	}
}

func (c *anchorCollector) recordHotSample(pt *collectorPoint, userKey []byte, weight uint64) {
	if pt.hotStride == 0 {
		pt.hotStride = c.stride
	}
	pt.hotAcc = satAddUint64(pt.hotAcc, weight)
	if pt.hotAcc < pt.hotStride {
		return
	}
	sampleWeight := pt.hotAcc
	pt.hotAcc = 0

	longKey, longComplete := c.truncator(userKey, skewRelaxMaxKeyLen)
	if n := len(pt.hotSamples); n > 0 && bytes.Equal(pt.hotSamples[n-1].Key, longKey) {
		pt.hotSamples[n-1].Weight = satAddUint64(pt.hotSamples[n-1].Weight, sampleWeight)
		pt.hotSamples[n-1].Complete = pt.hotSamples[n-1].Complete && longComplete
		return
	}
	pt.hotSamples = append(pt.hotSamples, AnchorPoint{
		Key:      longKey,
		Complete: longComplete,
		Weight:   sampleWeight,
	})
	if len(pt.hotSamples) > skewHotPrefixReservoirCap {
		pt.hotSamples = collapseAnchorPoints(pt.hotSamples)
		if pt.hotStride <= math.MaxUint64/2 {
			pt.hotStride *= 2
		}
	}
}

// pruneExcessHotSamples keeps hot-prefix reservoirs only on the heaviest
// truncated points (at most skewMaxTrackedHotPrefixes = 4, since at most 4
// prefixes can ever hold >= 25% of table weight).
func (c *anchorCollector) pruneExcessHotSamples() {
	var tracked []int
	for i := range c.points {
		if len(c.points[i].hotSamples) > 0 {
			tracked = append(tracked, i)
		}
	}
	if len(tracked) <= skewMaxTrackedHotPrefixes {
		return
	}
	// Always keep the most recent point (it is still actively accumulating).
	activeIdx := len(c.points) - 1
	minIdx := -1
	for _, idx := range tracked {
		if idx == activeIdx {
			continue
		}
		if minIdx == -1 || c.points[idx].Weight < c.points[minIdx].Weight {
			minIdx = idx
		}
	}
	if minIdx >= 0 {
		c.points[minIdx].hotSamples = nil
		c.points[minIdx].hotAcc = 0
	}
}

func (c *anchorCollector) collapseCollectorPoints() {
	dst := c.points[:0]
	for i := 0; i < len(c.points); i += 2 {
		if i+1 < len(c.points) {
			a, b := c.points[i], c.points[i+1]
			dst = append(dst, collectorPoint{
				AnchorPoint: AnchorPoint{
					Key:      b.Key,
					Complete: b.Complete,
					Weight:   satAddUint64(a.Weight, b.Weight),
				},
			})
		} else {
			dst = append(dst, c.points[i])
		}
	}
	c.points = dst
}

func (c *anchorCollector) Finish(userProps map[string]string) error {
	if c.haveLast && c.accBytes > 0 {
		c.recordSample(c.lastKey, c.accBytes)
		c.accBytes = 0
	}
	if len(c.points) == 0 {
		return nil
	}

	var totalWeight uint64
	for i := range c.points {
		totalWeight = satAddUint64(totalWeight, c.points[i].Weight)
	}

	// Skew relaxation: if a single truncated prefix absorbs >= 25% of table
	// weight and collected > 1 expanded (<= 4 KiB) sub-samples, expand it.
	finalPoints := make([]AnchorPoint, 0, len(c.points))
	for i := range c.points {
		pt := &c.points[i]
		if !pt.Complete && len(pt.hotSamples) > 1 && meetsQuarterShare(pt.Weight, totalWeight) {
			if pt.hotAcc > 0 {
				last := &pt.hotSamples[len(pt.hotSamples)-1]
				last.Weight = satAddUint64(last.Weight, pt.hotAcc)
				pt.hotAcc = 0
			}
			// Keep hot samples strictly ordered after the preceding emitted key
			// and strictly before the next point's key (if any).
			var prevKey, nextKey []byte
			if len(finalPoints) > 0 {
				prevKey = finalPoints[len(finalPoints)-1].Key
			}
			if i+1 < len(c.points) {
				nextKey = c.points[i+1].Key
			}
			expanded := make([]AnchorPoint, 0, len(pt.hotSamples))
			for _, hs := range pt.hotSamples {
				if prevKey != nil && Comparer.Compare(hs.Key, prevKey) <= 0 {
					continue
				}
				if nextKey != nil && Comparer.Compare(hs.Key, nextKey) >= 0 {
					continue
				}
				if len(expanded) > 0 && Comparer.Compare(hs.Key, expanded[len(expanded)-1].Key) <= 0 {
					expanded[len(expanded)-1].Weight = satAddUint64(expanded[len(expanded)-1].Weight, hs.Weight)
					expanded[len(expanded)-1].Complete = expanded[len(expanded)-1].Complete && hs.Complete
					continue
				}
				expanded = append(expanded, hs)
			}
			if len(expanded) > 1 {
				// Preserve exact point weight on the expanded cluster.
				var sum uint64
				for _, e := range expanded {
					sum = satAddUint64(sum, e.Weight)
				}
				if sum < pt.Weight {
					expanded[len(expanded)-1].Weight = satAddUint64(expanded[len(expanded)-1].Weight, pt.Weight-sum)
				}
				finalPoints = append(finalPoints, expanded...)
				continue
			}
		}
		finalPoints = append(finalPoints, pt.AnchorPoint)
	}

	// Enforce hard cap: UserProperties[AnchorPropertyKey] MUST be <= c.maxBytes.
	encoded := EncodeAnchors(finalPoints)
	for int64(len(encoded)) > c.maxBytes && len(finalPoints) > 1 {
		finalPoints = collapseAnchorPoints(finalPoints)
		encoded = EncodeAnchors(finalPoints)
	}
	if int64(len(encoded)) > c.maxBytes && len(finalPoints) == 1 {
		// Single point still exceeds maxBytes (e.g. a 4 KiB key under a tight cap):
		// shrink its key until it fits.
		pt := finalPoints[0]
		if len(pt.Key) > c.maxKeyLen {
			pt.Key = append([]byte{}, pt.Key[:c.maxKeyLen]...)
			pt.Complete = false
			encoded = EncodeAnchors([]AnchorPoint{pt})
		}
		for int64(len(encoded)) > c.maxBytes && len(pt.Key) > 0 {
			excess := int64(len(encoded)) - c.maxBytes
			newLen := int64(len(pt.Key)) - excess
			if newLen < 0 {
				newLen = 0
			}
			pt.Key = append([]byte{}, pt.Key[:newLen]...)
			pt.Complete = false
			encoded = EncodeAnchors([]AnchorPoint{pt})
		}
		if int64(len(encoded)) > c.maxBytes {
			return nil
		}
	}

	userProps[AnchorPropertyKey] = string(encoded)
	return nil
}

// EncodeAnchors serializes points into the compact deterministic binary format
// stored in UserProperties["pkindex.anchors.v1"].
func EncodeAnchors(points []AnchorPoint) []byte {
	var varBuf [binary.MaxVarintLen64]byte
	out := make([]byte, 0, 16+len(points)*32)
	out = append(out, anchorFormatVersion, anchorFormatFlags)
	n := binary.PutUvarint(varBuf[:], uint64(len(points)))
	out = append(out, varBuf[:n]...)
	for _, pt := range points {
		n = binary.PutUvarint(varBuf[:], uint64(len(pt.Key)))
		out = append(out, varBuf[:n]...)
		if pt.Complete {
			out = append(out, 1)
		} else {
			out = append(out, 0)
		}
		out = append(out, pt.Key...)
		n = binary.PutUvarint(varBuf[:], pt.Weight)
		out = append(out, varBuf[:n]...)
	}
	return out
}

// DecodeAnchors parses the binary anchor payload from UserProperties. Empty
// input returns (nil, nil). Malformed payloads return an error marked
// pkindex.ErrCorrupted.
func DecodeAnchors(raw string) ([]AnchorPoint, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	data := []byte(raw)
	if len(data) < 3 {
		return nil, errors.Mark(errors.Newf("anchor payload truncated (%d bytes)", len(data)), pkindex.ErrCorrupted)
	}
	if data[0] != anchorFormatVersion {
		return nil, errors.Mark(errors.Newf("unsupported anchor version %d", data[0]), pkindex.ErrCorrupted)
	}
	if data[1] != anchorFormatFlags {
		return nil, errors.Mark(errors.Newf("unsupported anchor flags %d", data[1]), pkindex.ErrCorrupted)
	}
	pos := 2
	count, n := binary.Uvarint(data[pos:])
	if n <= 0 {
		return nil, errors.Mark(errors.Newf("corrupt anchor point count"), pkindex.ErrCorrupted)
	}
	pos += n
	// Each encoded point requires at least 3 bytes (keyLen, completeFlag, weight).
	if count > uint64((len(data)-pos)/3) {
		return nil, errors.Mark(errors.Newf("anchor point count %d exceeds payload capacity (%d remaining bytes)", count, len(data)-pos), pkindex.ErrCorrupted)
	}

	points := make([]AnchorPoint, 0, count)
	for i := uint64(0); i < count; i++ {
		keyLen, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return nil, errors.Mark(errors.Newf("corrupt anchor key length at index %d", i), pkindex.ErrCorrupted)
		}
		pos += n
		if pos >= len(data) {
			return nil, errors.Mark(errors.Newf("truncated anchor complete flag at index %d", i), pkindex.ErrCorrupted)
		}
		flag := data[pos]
		if flag != 0 && flag != 1 {
			return nil, errors.Mark(errors.Newf("invalid anchor complete flag %d at index %d", flag, i), pkindex.ErrCorrupted)
		}
		pos++
		if keyLen > uint64(len(data)-pos) {
			return nil, errors.Mark(errors.Newf("truncated anchor key at index %d: need %d have %d", i, keyLen, len(data)-pos), pkindex.ErrCorrupted)
		}
		key := append([]byte{}, data[pos:pos+int(keyLen)]...)
		pos += int(keyLen)
		weight, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return nil, errors.Mark(errors.Newf("corrupt anchor weight at index %d", i), pkindex.ErrCorrupted)
		}
		pos += n
		if len(points) > 0 && Comparer.Compare(points[len(points)-1].Key, key) >= 0 {
			return nil, errors.Mark(errors.Newf("anchor keys not strictly increasing at index %d", i), pkindex.ErrCorrupted)
		}
		points = append(points, AnchorPoint{
			Key:      key,
			Complete: flag == 1,
			Weight:   weight,
		})
	}
	if pos != len(data) {
		return nil, errors.Mark(errors.Newf("unexpected %d trailing bytes in anchor payload", len(data)-pos), pkindex.ErrCorrupted)
	}
	return points, nil
}

// ComputeRangeBounds merges anchor samples across tables deterministically and
// computes up to targetReducers-1 strictly increasing split keys using exact
// 128-bit integer quantile arithmetic (bits.Mul64 / bits.Div64).
//
// When buildBound is nil, AnchorPoint.Key is emitted verbatim (Backfill). When
// refine is non-nil and a truncated anchor prefix concentrates excessive weight,
// refine is invoked with [prefix, PrefixUpperBound(prefix)) to pull full index
// separator keys from overlapping Coarse-SSTs.
func ComputeRangeBounds(
	tables []TableAnchors,
	targetReducers int,
	buildBound SplitBoundBuilder,
	refine PrefixRefiner,
) (splitKeys [][]byte, effectiveReducers int, err error) {
	if targetReducers <= 1 {
		return nil, 1, nil
	}
	if buildBound == nil {
		buildBound = func(pt AnchorPoint) []byte {
			return append([]byte{}, pt.Key...)
		}
	}

	merged, totalWeight := mergeTableAnchors(tables)
	if totalWeight == 0 || len(merged) == 0 {
		return nil, 1, nil
	}

	if refine != nil {
		var refined bool
		merged, totalWeight, refined, err = refineHeavyPrefixes(merged, totalWeight, targetReducers, refine)
		if err != nil {
			return nil, 0, err
		}
		_ = refined
	}

	if len(merged) <= 1 {
		return nil, 1, nil
	}

	splitKeys = selectQuantileSplits(merged, totalWeight, targetReducers, buildBound)
	return splitKeys, len(splitKeys) + 1, nil
}

func mergeTableAnchors(tables []TableAnchors) ([]AnchorPoint, uint64) {
	var totalPts int
	for _, tbl := range tables {
		totalPts += len(tbl.Points)
	}
	if totalPts == 0 {
		return nil, 0
	}
	all := make([]AnchorPoint, 0, totalPts)
	for _, tbl := range tables {
		for _, pt := range tbl.Points {
			if pt.Weight == 0 {
				continue
			}
			all = append(all, AnchorPoint{
				Key:      append([]byte{}, pt.Key...),
				Complete: pt.Complete,
				Weight:   pt.Weight,
			})
		}
	}
	if len(all) == 0 {
		return nil, 0
	}
	return sortAndMergePoints(all)
}

func sortAndMergePoints(all []AnchorPoint) ([]AnchorPoint, uint64) {
	slices.SortFunc(all, func(a, b AnchorPoint) int {
		if cmp := Comparer.Compare(a.Key, b.Key); cmp != 0 {
			return cmp
		}
		if a.Complete != b.Complete {
			if !a.Complete {
				return -1
			}
			return 1
		}
		return 0
	})

	merged := all[:0]
	var totalWeight uint64
	for _, pt := range all {
		totalWeight = satAddUint64(totalWeight, pt.Weight)
		if n := len(merged); n > 0 && Comparer.Compare(merged[n-1].Key, pt.Key) == 0 {
			merged[n-1].Weight = satAddUint64(merged[n-1].Weight, pt.Weight)
			merged[n-1].Complete = merged[n-1].Complete && pt.Complete
			continue
		}
		merged = append(merged, pt)
	}
	return merged, totalWeight
}

func refineHeavyPrefixes(
	merged []AnchorPoint,
	totalWeight uint64,
	targetReducers int,
	refine PrefixRefiner,
) ([]AnchorPoint, uint64, bool, error) {
	// Trigger refinement on any truncated prefix holding more than 2x the ideal
	// per-reducer share (or > 50% when targetReducers == 2).
	heavyThreshold := mulDiv64(totalWeight, 2, uint64(targetReducers))
	if targetReducers == 2 {
		heavyThreshold = totalWeight / 2
	}

	var (
		out     []AnchorPoint
		refined bool
	)
	for _, pt := range merged {
		if pt.Complete || pt.Weight <= heavyThreshold {
			out = append(out, pt)
			continue
		}
		upper := PrefixUpperBound(pt.Key)
		sepKeys, err := refine(pt.Key, upper)
		if err != nil {
			return nil, 0, false, err
		}
		filtered := filterAndSortRefinedKeys(sepKeys, pt.Key, upper)
		if len(filtered) <= 1 {
			out = append(out, pt)
			continue
		}
		refined = true
		perKey := pt.Weight / uint64(len(filtered))
		rem := pt.Weight % uint64(len(filtered))
		for i, k := range filtered {
			w := perKey
			if i == len(filtered)-1 {
				w = satAddUint64(w, rem)
			}
			if w == 0 {
				w = 1
			}
			out = append(out, AnchorPoint{
				Key:      k,
				Complete: false,
				Weight:   w,
			})
		}
	}
	if !refined {
		return merged, totalWeight, false, nil
	}
	reMerged, newTotal := sortAndMergePoints(out)
	return reMerged, newTotal, true, nil
}

func filterAndSortRefinedKeys(keys [][]byte, prefix, upper []byte) [][]byte {
	if len(keys) == 0 {
		return nil
	}
	valid := make([][]byte, 0, len(keys))
	for _, k := range keys {
		if len(k) == 0 {
			continue
		}
		if len(k) > skewRelaxMaxKeyLen {
			k = k[:skewRelaxMaxKeyLen]
		}
		if Comparer.Compare(k, prefix) < 0 {
			continue
		}
		if upper != nil && Comparer.Compare(k, upper) >= 0 {
			continue
		}
		valid = append(valid, append([]byte{}, k...))
	}
	if len(valid) == 0 {
		return nil
	}
	slices.SortFunc(valid, Comparer.Compare)
	dedup := valid[:0]
	for _, k := range valid {
		if len(dedup) > 0 && Comparer.Compare(dedup[len(dedup)-1], k) == 0 {
			continue
		}
		dedup = append(dedup, k)
	}
	return dedup
}

func selectQuantileSplits(merged []AnchorPoint, totalWeight uint64, targetReducers int, buildBound SplitBoundBuilder) [][]byte {
	splitKeys := make([][]byte, 0, targetReducers-1)
	idx := 0
	cum := merged[0].Weight
	for k := 1; k < targetReducers; k++ {
		target := mulDiv64(totalWeight, uint64(k), uint64(targetReducers))
		for idx+1 < len(merged) && cum < target {
			idx++
			cum = satAddUint64(cum, merged[idx].Weight)
		}
		candidate := buildBound(merged[idx])
		// Empty []byte{} is a sentinel for -inf/+inf in PKRangeMergeRequest
		// (range_start/range_end). Skip empty candidates (e.g. legal empty
		// VarChar PK "") so key "" stays inside Reducer 0 [-inf, splitKeys[0])
		// without causing Reducer 0 and Reducer 1 to overlap.
		if len(candidate) == 0 {
			continue
		}
		if len(splitKeys) > 0 && Comparer.Compare(splitKeys[len(splitKeys)-1], candidate) >= 0 {
			continue
		}
		splitKeys = append(splitKeys, append([]byte{}, candidate...))
	}
	return splitKeys
}

func collapseAnchorPoints(points []AnchorPoint) []AnchorPoint {
	dst := make([]AnchorPoint, 0, (len(points)+1)/2)
	for i := 0; i < len(points); i += 2 {
		if i+1 < len(points) {
			dst = append(dst, AnchorPoint{
				Key:      points[i+1].Key,
				Complete: points[i+1].Complete,
				Weight:   satAddUint64(points[i].Weight, points[i+1].Weight),
			})
		} else {
			dst = append(dst, points[i])
		}
	}
	return dst
}

// mulDiv64 computes floor(a * num / denom) using exact 128-bit intermediate
// arithmetic. Callers must ensure num < denom (or a*num < 2^64*denom) so the
// quotient fits in uint64 without overflow.
func mulDiv64(a, num, denom uint64) uint64 {
	hi, lo := bits.Mul64(a, num)
	if hi >= denom {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, denom)
	return q
}

func satAddUint64(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

// meetsQuarterShare reports whether weight * 4 >= total without overflowing uint64.
func meetsQuarterShare(weight, total uint64) bool {
	if total == 0 {
		return false
	}
	hi, lo := bits.Mul64(weight, 4)
	if hi > 0 {
		return true
	}
	return lo >= total
}
