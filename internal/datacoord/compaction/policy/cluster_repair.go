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

package policy

import (
	"math"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// shuffleInputBytes uses the largest available insert-size estimate. V1/V2
// retain uncompressed per-log sizes; manifest-backed segments may retain
// logical column sizes or load resources in the segment stats.
func shuffleInputBytes(s *meta.SegmentInfo) (int64, error) {
	if s == nil {
		return 0, nil
	}
	var payload uint64
	add := func(n uint64) error {
		if n > math.MaxInt64-payload {
			return merr.WrapErrDataIntegrityMsg("Shuffle logical input size overflow")
		}
		payload += n
		return nil
	}
	for _, f := range meta.SegmentFieldLogicalSizes(s.SegmentInfo).GetFields() {
		if err := add(f.GetPayloadBytes()); err != nil {
			return 0, err
		}
		if err := add(f.GetValidityBits() / 8); err != nil {
			return 0, err
		}
	}
	size := int64(payload)
	payload = 0
	for _, f := range s.GetBinlogs() {
		for _, b := range f.GetBinlogs() {
			n := max(b.GetLogSize(), b.GetMemorySize())
			if n < 0 {
				return 0, merr.WrapErrDataIntegrityMsg("negative Shuffle binlog size")
			}
			if err := add(uint64(n)); err != nil {
				return 0, err
			}
		}
	}
	size = max(size, int64(payload))
	payload = 0
	for _, group := range s.EnsureStats().GetLoadResource().GetColumnGroups() {
		n := group.GetMemorySize()
		if n < 0 {
			return 0, merr.WrapErrDataIntegrityMsg("negative Shuffle column size")
		}
		if err := add(uint64(n)); err != nil {
			return 0, err
		}
	}
	return max(size, int64(payload), s.EnsureStats().GetInsertBinlogSize()), nil
}
