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
	"encoding/binary"
	"hash/crc32"
	"math"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	driftPartialTag        = "MCDP"
	driftPartialVersion    = uint32(1)
	driftPartialHeaderSize = 44
)

const (
	mcdpDataTypeFP32 uint16 = 1
	mcdpDataTypeFP16 uint16 = 2
	mcdpDataTypeBF16 uint16 = 3

	mcdpMetricL2     uint8 = 1
	mcdpMetricCosine uint8 = 2
)

// BucketSumTable stores a sparse, strictly-ordered table of unsigned row counts
// and float64 coordinate sums for non-empty centroid buckets.
type BucketSumTable struct {
	Offsets []uint32
	Counts  []uint64
	Sums    []float64
}

func (t BucketSumTable) Empty() bool {
	return len(t.Offsets) == 0
}

func (t BucketSumTable) TotalRows() uint64 {
	var total uint64
	for _, c := range t.Counts {
		total += c
	}
	return total
}

// DriftPartial carries separate Positive (L1 inserts / L2 migration targets) and
// Negative (L2 deletes / TTL expirations / L2 migration sources) bucket sums
// produced on DataNode for asynchronous consumption by ClusterMaintenanceCompaction.
type DriftPartial struct {
	TopologyVersion int64
	CentroidCount   uint32
	Dim             uint32
	DataType        schemapb.DataType
	MetricType      string
	Positive        BucketSumTable
	Negative        BucketSumTable
}

func (p *DriftPartial) Empty() bool {
	return p == nil || (p.Positive.Empty() && p.Negative.Empty())
}

func encodeMCDPDataType(dt schemapb.DataType) (uint16, bool) {
	switch dt {
	case schemapb.DataType_FloatVector:
		return mcdpDataTypeFP32, true
	case schemapb.DataType_Float16Vector:
		return mcdpDataTypeFP16, true
	case schemapb.DataType_BFloat16Vector:
		return mcdpDataTypeBF16, true
	default:
		return 0, false
	}
}

func decodeMCDPDataType(code uint16) (schemapb.DataType, bool) {
	switch code {
	case mcdpDataTypeFP32:
		return schemapb.DataType_FloatVector, true
	case mcdpDataTypeFP16:
		return schemapb.DataType_Float16Vector, true
	case mcdpDataTypeBF16:
		return schemapb.DataType_BFloat16Vector, true
	default:
		return schemapb.DataType_None, false
	}
}

func encodeMCDPMetric(metric string) (uint8, bool) {
	switch strings.ToUpper(strings.TrimSpace(metric)) {
	case "L2":
		return mcdpMetricL2, true
	case "COSINE":
		return mcdpMetricCosine, true
	default:
		return 0, false
	}
}

func decodeMCDPMetric(code uint8) (string, bool) {
	switch code {
	case mcdpMetricL2:
		return "L2", true
	case mcdpMetricCosine:
		return "COSINE", true
	default:
		return "", false
	}
}

func validateBucketSumTable(tbl *BucketSumTable, k, dim uint32) error {
	if len(tbl.Offsets) != len(tbl.Counts) {
		return merr.WrapErrServiceInternalMsg("unaligned drift partial bucket offsets and counts")
	}
	b := uint64(len(tbl.Offsets))
	if b > uint64(k) || b > uint64(math.MaxInt)/max(uint64(dim), 1) || uint64(len(tbl.Sums)) != b*uint64(dim) {
		return merr.WrapErrServiceInternalMsg("invalid drift partial bucket sum shape")
	}
	for i, off := range tbl.Offsets {
		if off >= k || tbl.Counts[i] == 0 || tbl.Counts[i] > math.MaxInt64 || (i > 0 && tbl.Offsets[i-1] >= off) {
			return merr.WrapErrServiceInternalMsg("unsorted, out-of-range, zero-count, or overflowing drift partial bucket")
		}
	}
	for _, s := range tbl.Sums {
		if math.IsNaN(s) || math.IsInf(s, 0) {
			return merr.WrapErrServiceInternalMsg("nonfinite drift partial sum")
		}
	}
	return nil
}

func bucketSumSectionBytes(buckets, dim uint64) (uint64, bool) {
	if buckets == 0 {
		return 0, true
	}
	perBucket := uint64(12)
	if dim > (math.MaxUint64-perBucket)/8 {
		return 0, false
	}
	perBucket += dim * 8
	if buckets > math.MaxUint64/perBucket {
		return 0, false
	}
	return buckets * perBucket, true
}

func writeBucketSumSection(dst []byte, pos int, tbl *BucketSumTable) int {
	for _, off := range tbl.Offsets {
		binary.LittleEndian.PutUint32(dst[pos:], off)
		pos += 4
	}
	for _, cnt := range tbl.Counts {
		binary.LittleEndian.PutUint64(dst[pos:], cnt)
		pos += 8
	}
	for _, sum := range tbl.Sums {
		binary.LittleEndian.PutUint64(dst[pos:], math.Float64bits(sum))
		pos += 8
	}
	return pos
}

func readBucketSumSection(src []byte, pos int, buckets, k, dim uint32) (BucketSumTable, int, error) {
	if buckets == 0 {
		return BucketSumTable{}, pos, nil
	}
	tbl := BucketSumTable{
		Offsets: make([]uint32, int(buckets)),
		Counts:  make([]uint64, int(buckets)),
		Sums:    make([]float64, int(uint64(buckets)*uint64(dim))),
	}
	for i := range int(buckets) {
		off := binary.LittleEndian.Uint32(src[pos:])
		if off >= k || (i > 0 && tbl.Offsets[i-1] >= off) {
			return BucketSumTable{}, 0, merr.WrapErrDataIntegrityMsg("invalid drift partial bucket offset")
		}
		tbl.Offsets[i] = off
		pos += 4
	}
	for i := range int(buckets) {
		cnt := binary.LittleEndian.Uint64(src[pos:])
		if cnt == 0 || cnt > math.MaxInt64 {
			return BucketSumTable{}, 0, merr.WrapErrDataIntegrityMsg("zero or overflowing count in drift partial bucket")
		}
		tbl.Counts[i] = cnt
		pos += 8
	}
	for i := range tbl.Sums {
		v := math.Float64frombits(binary.LittleEndian.Uint64(src[pos:]))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return BucketSumTable{}, 0, merr.WrapErrDataIntegrityMsg("nonfinite drift partial sum")
		}
		tbl.Sums[i] = v
		pos += 8
	}
	return tbl, pos, nil
}

func MarshalDriftPartial(p *DriftPartial) ([]byte, error) {
	if p == nil || p.TopologyVersion <= 0 || p.CentroidCount == 0 || p.Dim == 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid drift partial metadata")
	}
	dtCode, ok := encodeMCDPDataType(p.DataType)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("unsupported drift partial data type %s", p.DataType)
	}
	metricCode, ok := encodeMCDPMetric(p.MetricType)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("unsupported drift partial metric type %q", p.MetricType)
	}
	if err := validateBucketSumTable(&p.Positive, p.CentroidCount, p.Dim); err != nil {
		return nil, err
	}
	if err := validateBucketSumTable(&p.Negative, p.CentroidCount, p.Dim); err != nil {
		return nil, err
	}
	posBytes, ok1 := bucketSumSectionBytes(uint64(len(p.Positive.Offsets)), uint64(p.Dim))
	negBytes, ok2 := bucketSumSectionBytes(uint64(len(p.Negative.Offsets)), uint64(p.Dim))
	maxPayload := uint64(math.MaxInt - driftPartialHeaderSize)
	if !ok1 || !ok2 || posBytes > maxPayload || negBytes > maxPayload-posBytes {
		return nil, merr.WrapErrServiceInternalMsg("drift partial payload too large")
	}

	data := make([]byte, driftPartialHeaderSize+int(posBytes+negBytes))
	copy(data[0:4], driftPartialTag)
	binary.LittleEndian.PutUint32(data[4:8], driftPartialVersion)
	binary.LittleEndian.PutUint64(data[8:16], uint64(p.TopologyVersion))
	binary.LittleEndian.PutUint32(data[16:20], p.CentroidCount)
	binary.LittleEndian.PutUint32(data[20:24], p.Dim)
	binary.LittleEndian.PutUint16(data[24:26], dtCode)
	data[26] = metricCode
	data[27] = 0
	binary.LittleEndian.PutUint32(data[28:32], uint32(len(p.Positive.Offsets)))
	binary.LittleEndian.PutUint32(data[32:36], uint32(len(p.Negative.Offsets)))
	binary.LittleEndian.PutUint32(data[36:40], 0)

	pos := driftPartialHeaderSize
	pos = writeBucketSumSection(data, pos, &p.Positive)
	_ = writeBucketSumSection(data, pos, &p.Negative)

	h := crc32.New(crc32c)
	_, _ = h.Write(data[0:40])
	_, _ = h.Write(data[driftPartialHeaderSize:])
	binary.LittleEndian.PutUint32(data[40:44], h.Sum32())
	return data, nil
}

// UnmarshalDriftPartial decodes an MCDP v1 blob and validates its header against
// the expected topology/geometry. Passing expectedTopologyVersion == 0 accepts any positive topology version.
func UnmarshalDriftPartial(
	data []byte,
	expectedTopologyVersion int64,
	expectedK int,
	expectedDim int64,
	expectedDataType schemapb.DataType,
	expectedMetric string,
) (*DriftPartial, error) {
	if expectedK <= 0 || expectedDim <= 0 || expectedDim > math.MaxUint32 || expectedK > math.MaxUint32 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid expected drift partial geometry")
	}
	if len(data) < driftPartialHeaderSize || string(data[0:4]) != driftPartialTag || binary.LittleEndian.Uint32(data[4:8]) != driftPartialVersion {
		return nil, merr.WrapErrDataIntegrityMsg("invalid drift partial header")
	}
	h := crc32.New(crc32c)
	_, _ = h.Write(data[0:40])
	_, _ = h.Write(data[driftPartialHeaderSize:])
	if h.Sum32() != binary.LittleEndian.Uint32(data[40:44]) {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial checksum mismatch")
	}

	topoVer := int64(binary.LittleEndian.Uint64(data[8:16]))
	rawK := binary.LittleEndian.Uint32(data[16:20])
	rawDim := binary.LittleEndian.Uint32(data[20:24])
	dt, okDT := decodeMCDPDataType(binary.LittleEndian.Uint16(data[24:26]))
	metric, okMetric := decodeMCDPMetric(data[26])
	flags := data[27]
	posBuckets := binary.LittleEndian.Uint32(data[28:32])
	negBuckets := binary.LittleEndian.Uint32(data[32:36])
	reserved := binary.LittleEndian.Uint32(data[36:40])

	if topoVer <= 0 || (expectedTopologyVersion > 0 && topoVer != expectedTopologyVersion) {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial topology version %d does not match expected %d", topoVer, expectedTopologyVersion)
	}
	if !okDT || !okMetric || flags != 0 || reserved != 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid drift partial type or flags")
	}
	if rawK != uint32(expectedK) || rawDim != uint32(expectedDim) {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial shape mismatch")
	}
	if expectedDataType != schemapb.DataType_None && dt != expectedDataType {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial data type %s does not match expected %s", dt, expectedDataType)
	}
	if expectedMetric != "" && !strings.EqualFold(metric, expectedMetric) {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial metric %q does not match expected %q", metric, expectedMetric)
	}
	if posBuckets > rawK || negBuckets > rawK {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial bucket count exceeds K")
	}
	posBytes, ok1 := bucketSumSectionBytes(uint64(posBuckets), uint64(rawDim))
	negBytes, ok2 := bucketSumSectionBytes(uint64(negBuckets), uint64(rawDim))
	maxPayload := uint64(math.MaxInt - driftPartialHeaderSize)
	if !ok1 || !ok2 || posBytes > maxPayload || negBytes > maxPayload-posBytes {
		return nil, merr.WrapErrDataIntegrityMsg("drift partial payload overflow")
	}
	if len(data)-driftPartialHeaderSize != int(posBytes+negBytes) {
		return nil, merr.WrapErrDataIntegrityMsg("truncated drift partial payload")
	}

	pos := driftPartialHeaderSize
	posTbl, pos, err := readBucketSumSection(data, pos, posBuckets, rawK, rawDim)
	if err != nil {
		return nil, err
	}
	negTbl, _, err := readBucketSumSection(data, pos, negBuckets, rawK, rawDim)
	if err != nil {
		return nil, err
	}
	return &DriftPartial{
		TopologyVersion: topoVer,
		CentroidCount:   rawK,
		Dim:             rawDim,
		DataType:        dt,
		MetricType:      metric,
		Positive:        posTbl,
		Negative:        negTbl,
	}, nil
}
