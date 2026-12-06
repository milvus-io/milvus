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
	clusterCountsTag        = "MCCC"
	clusterCountsHeaderSize = 20
)

// MarshalVectorClusterCounts encodes dense K int64 counts aligned with ClusterStatsSnapshot.cluster_ids.
func MarshalVectorClusterCounts(counts []int64) ([]byte, error) {
	if len(counts) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("empty cluster count array")
	}
	if len(counts) > (math.MaxInt-clusterCountsHeaderSize)/8 {
		return nil, merr.WrapErrServiceInternalMsg("cluster count array too large")
	}
	for i, n := range counts {
		if n < 0 {
			return nil, merr.WrapErrServiceInternalMsg("negative cluster count at offset %d", i)
		}
	}
	data := make([]byte, clusterCountsHeaderSize+len(counts)*8)
	copy(data[:4], clusterCountsTag)
	binary.LittleEndian.PutUint32(data[4:8], 1)
	binary.LittleEndian.PutUint64(data[8:16], uint64(len(counts)))
	payload := data[clusterCountsHeaderSize:]
	for i, n := range counts {
		binary.LittleEndian.PutUint64(payload[i*8:], uint64(n))
	}
	binary.LittleEndian.PutUint32(data[16:20], crc32.Checksum(payload, crc32c))
	return data, nil
}

func UnmarshalVectorClusterCounts(data []byte, expectedK int) ([]int64, error) {
	if expectedK <= 0 || len(data) < clusterCountsHeaderSize || string(data[:4]) != clusterCountsTag || binary.LittleEndian.Uint32(data[4:8]) != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster count file header")
	}
	payload := data[clusterCountsHeaderSize:]
	if len(payload)%8 != 0 || len(payload)/8 != expectedK || binary.LittleEndian.Uint64(data[8:16]) != uint64(expectedK) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster count length mismatch")
	}
	if crc32.Checksum(payload, crc32c) != binary.LittleEndian.Uint32(data[16:20]) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster count checksum mismatch")
	}
	counts := make([]int64, expectedK)
	for i := range expectedK {
		v := int64(binary.LittleEndian.Uint64(payload[i*8:]))
		if v < 0 {
			return nil, merr.WrapErrDataIntegrityMsg("negative persisted cluster count at offset %d", i)
		}
		counts[i] = v
	}
	return counts, nil
}
