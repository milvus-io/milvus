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

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	rowStatsTag        = "MCLV"
	rowStatsHeaderSize = 20
	vectorRowSize      = 12 // stable int64 ID and float32 write distance
)

var crc32c = crc32.MakeTable(crc32.Castagnoli)

// VectorRowStats is in physical row order within one immutable chunk.
type VectorRowStats struct {
	ClusterIDs []int64
	Distances  []float32
}

func (s *VectorRowStats) validate(invalid contractError) error {
	if s == nil || len(s.ClusterIDs) != len(s.Distances) {
		return invalid("unaligned vector cluster stats")
	}
	for i, id := range s.ClusterIDs {
		d := float64(s.Distances[i])
		if id <= 0 || d < 0 || math.IsNaN(d) || math.IsInf(d, 0) {
			return invalid("invalid cluster ID or distance at row %d", i)
		}
	}
	return nil
}

// Select follows a filter or sort permutation, preserving each ID/distance pair.
func (s *VectorRowStats) Select(rows []int) (*VectorRowStats, error) {
	if err := s.validate(merr.WrapErrServiceInternalMsg); err != nil {
		return nil, err
	}
	result := &VectorRowStats{ClusterIDs: make([]int64, len(rows)), Distances: make([]float32, len(rows))}
	for i, row := range rows {
		if row < 0 || row >= len(s.ClusterIDs) {
			return nil, merr.WrapErrServiceInternalMsg("cluster stats row %d out of range", row)
		}
		result.ClusterIDs[i] = s.ClusterIDs[row]
		result.Distances[i] = s.Distances[row]
	}
	return result, nil
}

// Header in little endian: magic, uint32 format version, uint64 row count,
// uint32 CRC32C over the interleaved ID/distance payload.
func (s *VectorRowStats) MarshalBinary() ([]byte, error) {
	if err := s.validate(merr.WrapErrServiceInternalMsg); err != nil {
		return nil, err
	}
	if len(s.ClusterIDs) > (math.MaxInt-rowStatsHeaderSize)/vectorRowSize {
		return nil, merr.WrapErrServiceInternalMsg("cluster row stats too large")
	}
	data := make([]byte, rowStatsHeaderSize+len(s.ClusterIDs)*vectorRowSize)
	copy(data, rowStatsTag)
	binary.LittleEndian.PutUint32(data[4:8], 1)
	binary.LittleEndian.PutUint64(data[8:16], uint64(len(s.ClusterIDs)))
	payload := data[rowStatsHeaderSize:]
	for i, id := range s.ClusterIDs {
		row := payload[i*vectorRowSize:]
		binary.LittleEndian.PutUint64(row[:8], uint64(id))
		binary.LittleEndian.PutUint32(row[8:12], math.Float32bits(s.Distances[i]))
	}
	binary.LittleEndian.PutUint32(data[16:20], crc32.Checksum(payload, crc32c))
	return data, nil
}

func UnmarshalVectorRowStats(data []byte, expectedRows int64) (*VectorRowStats, error) {
	if len(data) < rowStatsHeaderSize || string(data[:4]) != rowStatsTag || binary.LittleEndian.Uint32(data[4:8]) != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster row stats header")
	}
	// Derive the allocation size from the actual payload, before allocating.
	payload := data[rowStatsHeaderSize:]
	rows := len(payload) / vectorRowSize
	if len(payload)%vectorRowSize != 0 || int64(rows) != expectedRows || binary.LittleEndian.Uint64(data[8:16]) != uint64(rows) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster row stats count/length mismatch")
	}
	if binary.LittleEndian.Uint32(data[16:20]) != crc32.Checksum(payload, crc32c) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster row stats checksum mismatch")
	}
	result := &VectorRowStats{ClusterIDs: make([]int64, rows), Distances: make([]float32, rows)}
	for i := range result.ClusterIDs {
		row := payload[i*vectorRowSize:]
		result.ClusterIDs[i] = int64(binary.LittleEndian.Uint64(row[:8]))
		result.Distances[i] = math.Float32frombits(binary.LittleEndian.Uint32(row[8:12]))
	}
	if err := result.validate(merr.WrapErrDataIntegrityMsg); err != nil {
		return nil, err
	}
	return result, nil
}
