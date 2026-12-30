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
	"encoding/base64"
	"encoding/binary"
	"math"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	rowStatsSummaryStride = 8 // cluster_local_id(int32 LE) + row_count(int32 LE)
	// DefaultMCLVTailReadBytes is the initial 1-RTT tail read size (16 KiB) for Parquet MCLV footers.
	DefaultMCLVTailReadBytes = 16384
)

// ClusterSummaryEntry is one sparse (cluster_local_id, row_count) pair in an MCLV Parquet Footer summary.
type ClusterSummaryEntry struct {
	ClusterID int32
	RowCount  int32
}

// VectorRowStats holds physical-row-aligned cluster_local_id (> 0) assignments for a normal Vector L2 segment.
type VectorRowStats struct {
	ClusterIDs []int32
}

func (s *VectorRowStats) Validate() error {
	return s.validate(merr.WrapErrServiceInternalMsg)
}

func (s *VectorRowStats) validate(invalid contractError) error {
	if s == nil {
		return invalid("nil vector cluster row stats")
	}
	for i, id := range s.ClusterIDs {
		if id <= 0 || id == math.MaxInt32 {
			return invalid("invalid cluster_local_id %d at row %d", id, i)
		}
	}
	return nil
}

// Select follows a filter or sort permutation, preserving each row's cluster_local_id.
func (s *VectorRowStats) Select(rows []int) (*VectorRowStats, error) {
	if err := s.validate(merr.WrapErrServiceInternalMsg); err != nil {
		return nil, err
	}
	if rows == nil {
		return &VectorRowStats{ClusterIDs: append([]int32(nil), s.ClusterIDs...)}, nil
	}
	result := &VectorRowStats{ClusterIDs: make([]int32, len(rows))}
	for i, row := range rows {
		if row < 0 || row >= len(s.ClusterIDs) {
			return nil, merr.WrapErrServiceInternalMsg("cluster stats row %d out of range", row)
		}
		result.ClusterIDs[i] = s.ClusterIDs[row]
	}
	return result, nil
}

// Summary aggregates exact per-cluster row counts sorted strictly ascending by cluster_local_id > 0.
func (s *VectorRowStats) Summary() ([]ClusterSummaryEntry, error) {
	if err := s.validate(merr.WrapErrServiceInternalMsg); err != nil {
		return nil, err
	}
	if len(s.ClusterIDs) == 0 {
		return nil, nil
	}
	counts := make(map[int32]int64, min(len(s.ClusterIDs), 1024))
	for _, id := range s.ClusterIDs {
		counts[id]++
	}
	out := make([]ClusterSummaryEntry, 0, len(counts))
	for id, cnt := range counts {
		if cnt <= 0 || cnt > math.MaxInt32 {
			return nil, merr.WrapErrServiceInternalMsg("cluster %d row count %d overflows int32", id, cnt)
		}
		out = append(out, ClusterSummaryEntry{ClusterID: id, RowCount: int32(cnt)})
	}
	slices.SortFunc(out, func(a, b ClusterSummaryEntry) int {
		return cmp.Compare(a.ClusterID, b.ClusterID)
	})
	return out, nil
}

// EncodeMCLVSummaryBase64 encodes sorted ascending (int32 cid, int32 cnt) little-endian pairs as Base64
// for Parquet Footer key_value_metadata ("cluster.mclv.summary").
func EncodeMCLVSummaryBase64(clusterIDs []int32) (string, error) {
	stats := &VectorRowStats{ClusterIDs: clusterIDs}
	entries, err := stats.Summary()
	if err != nil {
		return "", err
	}
	raw := make([]byte, len(entries)*rowStatsSummaryStride)
	for i, e := range entries {
		slot := raw[i*rowStatsSummaryStride:]
		binary.LittleEndian.PutUint32(slot[:4], uint32(e.ClusterID))
		binary.LittleEndian.PutUint32(slot[4:8], uint32(e.RowCount))
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// DecodeMCLVSummaryBase64 decodes and validates Base64 "cluster.mclv.summary" from an MCLV Parquet Footer.
// Enforces cid > 0 strictly ascending, cnt > 0, and sum(cnt) == expectedRows.
func DecodeMCLVSummaryBase64(b64 string, expectedRows int64) ([]ClusterSummaryEntry, error) {
	if expectedRows < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("negative expected MCLV row count %d", expectedRows)
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "decode base64 MCLV summary")
	}
	if len(raw)%rowStatsSummaryStride != 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid MCLV summary byte length %d", len(raw))
	}
	n := len(raw) / rowStatsSummaryStride
	entries := make([]ClusterSummaryEntry, n)
	var prevID int32
	var total int64
	for i := 0; i < n; i++ {
		slot := raw[i*rowStatsSummaryStride:]
		cid := int32(binary.LittleEndian.Uint32(slot[:4]))
		cnt := int32(binary.LittleEndian.Uint32(slot[4:8]))
		if cid <= 0 || cid == math.MaxInt32 || cnt <= 0 || cid <= prevID {
			return nil, merr.WrapErrDataIntegrityMsg("invalid MCLV summary entry %d (cid=%d, cnt=%d)", i, cid, cnt)
		}
		prevID = cid
		total += int64(cnt)
		entries[i] = ClusterSummaryEntry{ClusterID: cid, RowCount: cnt}
	}
	if total != expectedRows {
		return nil, merr.WrapErrDataIntegrityMsg("MCLV summary row sum %d != expected %d", total, expectedRows)
	}
	return entries, nil
}
