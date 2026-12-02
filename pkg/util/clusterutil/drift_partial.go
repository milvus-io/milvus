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

package clusterutil

import (
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"maps"
	"math"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	driftPartialTag        = "MCDP"
	driftPartialHeaderSize = 28
)

// DriftPartial carries the surviving L1 centroid sums and any co-repaired L2
// bucket migration deltas produced on DataNode during Shuffle compaction.
type DriftPartial struct {
	Dim           int64
	Offsets       []uint32
	Counts        []uint64
	Sums          []float64
	L2CountDeltas map[uint32]int64
}

func MarshalDriftPartial(p *DriftPartial) ([]byte, error) {
	if p == nil || p.Dim <= 0 || len(p.Offsets) != len(p.Counts) {
		return nil, merr.WrapErrServiceInternalMsg("invalid drift partial shape")
	}
	if uint64(len(p.Offsets)) > math.MaxUint32 || uint64(p.Dim) > uint64(math.MaxInt)/max(uint64(len(p.Offsets)), 1) || len(p.Sums) != len(p.Offsets)*int(p.Dim) {
		return nil, merr.WrapErrServiceInternalMsg("invalid drift partial shape")
	}
	for i, off := range p.Offsets {
		if p.Counts[i] == 0 || p.Counts[i] > math.MaxInt64 || (i > 0 && p.Offsets[i-1] >= off) {
			return nil, merr.WrapErrServiceInternalMsg("unsorted, zero-count, or overflowing drift partial bucket")
		}
	}
	for _, s := range p.Sums {
		if math.IsNaN(s) || math.IsInf(s, 0) {
			return nil, merr.WrapErrServiceInternalMsg("nonfinite drift partial sum")
		}
	}
	deltaKeys := slices.SortedFunc(maps.Keys(p.L2CountDeltas), cmp.Compare)
	nonZeroDeltas := make([]uint32, 0, len(deltaKeys))
	for _, k := range deltaKeys {
		if p.L2CountDeltas[k] != 0 {
			nonZeroDeltas = append(nonZeroDeltas, k)
		}
	}
	if uint64(len(nonZeroDeltas)) > math.MaxUint32 {
		return nil, merr.WrapErrServiceInternalMsg("too many drift partial deltas")
	}
	b := uint64(len(p.Offsets))
	d := uint64(p.Dim)
	deltasU64 := uint64(len(nonZeroDeltas))
	maxPayload := uint64(math.MaxInt - driftPartialHeaderSize)
	if b > maxPayload/12 || (b > 0 && d > (maxPayload-b*12)/(b*8)) || deltasU64 > (maxPayload-b*12-b*d*8)/12 {
		return nil, merr.WrapErrServiceInternalMsg("drift partial payload too large")
	}
	payloadSize := int(b*12 + b*d*8 + deltasU64*12)
	data := make([]byte, driftPartialHeaderSize+payloadSize)
	copy(data[:4], driftPartialTag)
	binary.LittleEndian.PutUint32(data[4:8], 1)
	binary.LittleEndian.PutUint64(data[8:16], uint64(p.Dim))
	binary.LittleEndian.PutUint32(data[16:20], uint32(b))
	binary.LittleEndian.PutUint32(data[20:24], uint32(len(nonZeroDeltas)))
	pos := driftPartialHeaderSize
	for _, off := range p.Offsets {
		binary.LittleEndian.PutUint32(data[pos:], off)
		pos += 4
	}
	for _, cnt := range p.Counts {
		binary.LittleEndian.PutUint64(data[pos:], cnt)
		pos += 8
	}
	for _, sum := range p.Sums {
		binary.LittleEndian.PutUint64(data[pos:], math.Float64bits(sum))
		pos += 8
	}
	for _, off := range nonZeroDeltas {
		binary.LittleEndian.PutUint32(data[pos:], off)
		binary.LittleEndian.PutUint64(data[pos+4:], uint64(p.L2CountDeltas[off]))
		pos += 12
	}
	binary.LittleEndian.PutUint32(data[24:28], crc32.Checksum(data[driftPartialHeaderSize:], crc32c))
	return data, nil
}

func UnmarshalDriftPartial(data []byte, expectedK int, expectedDim int64) (*DriftPartial, error) {
	if expectedK <= 0 || expectedDim <= 0 || len(data) < driftPartialHeaderSize || string(data[:4]) != driftPartialTag || binary.LittleEndian.Uint32(data[4:8]) != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid drift partial header")
	}
	rawDim := binary.LittleEndian.Uint64(data[8:16])
	rawBuckets := uint64(binary.LittleEndian.Uint32(data[16:20]))
	rawDeltas := uint64(binary.LittleEndian.Uint32(data[20:24]))
	if rawDim != uint64(expectedDim) || rawBuckets > uint64(expectedK) || rawDeltas > uint64(expectedK) {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial shape mismatch")
	}
	maxPayload := uint64(math.MaxInt - driftPartialHeaderSize)
	if rawBuckets > maxPayload/12 || (rawBuckets > 0 && rawDim > (maxPayload-rawBuckets*12)/(rawBuckets*8)) || rawDeltas > (maxPayload-rawBuckets*12-rawBuckets*rawDim*8)/12 {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial payload overflow")
	}
	buckets := int(rawBuckets)
	deltas := int(rawDeltas)
	dim := expectedDim
	wantPayload := int(rawBuckets*12 + rawBuckets*rawDim*8 + rawDeltas*12)
	if len(data)-driftPartialHeaderSize != wantPayload {
		return nil, merr.WrapErrDataIntegrityMsg("truncated drift partial payload")
	}
	if crc32.Checksum(data[driftPartialHeaderSize:], crc32c) != binary.LittleEndian.Uint32(data[24:28]) {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial checksum mismatch")
	}
	p := &DriftPartial{
		Dim:           dim,
		Offsets:       make([]uint32, buckets),
		Counts:        make([]uint64, buckets),
		Sums:          make([]float64, int(rawBuckets*rawDim)),
		L2CountDeltas: make(map[uint32]int64, deltas),
	}
	pos := driftPartialHeaderSize
	for i := range buckets {
		off := binary.LittleEndian.Uint32(data[pos:])
		if uint64(off) >= uint64(expectedK) || (i > 0 && p.Offsets[i-1] >= off) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid drift partial bucket offset")
		}
		p.Offsets[i] = off
		pos += 4
	}
	for i := range buckets {
		cnt := binary.LittleEndian.Uint64(data[pos:])
		if cnt == 0 || cnt > math.MaxInt64 {
			return nil, merr.WrapErrDataIntegrityMsg("zero or overflowing count in drift partial bucket")
		}
		p.Counts[i] = cnt
		pos += 8
	}
	for i := range p.Sums {
		v := math.Float64frombits(binary.LittleEndian.Uint64(data[pos:]))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, merr.WrapErrDataIntegrityMsg("nonfinite drift partial sum")
		}
		p.Sums[i] = v
		pos += 8
	}
	prevOff := int64(-1)
	for range deltas {
		off := binary.LittleEndian.Uint32(data[pos:])
		val := int64(binary.LittleEndian.Uint64(data[pos+4:]))
		if int(off) >= expectedK || int64(off) <= prevOff || val == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid L2 count delta entry")
		}
		prevOff = int64(off)
		p.L2CountDeltas[off] = val
		pos += 12
	}
	return p, nil
}
