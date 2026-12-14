// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.
package task

import (
	"math"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newPreallocSegments(n int, insertBinlogs int64) []*meta.SegmentInfo {
	segs := make([]*meta.SegmentInfo, 0, n)
	for i := 0; i < n; i++ {
		segs = append(segs, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:    int64(i + 1),
			Stats: &datapb.Statistics{InsertBinlogCount: insertBinlogs},
		}})
	}
	return segs
}

// allocRecorder returns a mock allocator that records the requested count.
func allocRecorder(t *testing.T, got *int64) *allocator.MockAllocator {
	a := allocator.NewMockAllocator(t)
	a.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		*got = n
		return 1, 1 + n, nil
	}).Maybe()
	return a
}

func TestEstimateClusteringOutputSegments(t *testing.T) {
	assert.EqualValues(t, 1, estimateClusteringOutputSegments(0, 100))
	assert.EqualValues(t, 1, estimateClusteringOutputSegments(100, 0))
	assert.EqualValues(t, 1, estimateClusteringOutputSegments(50, 100))
	assert.EqualValues(t, 1, estimateClusteringOutputSegments(100, 100))
	assert.EqualValues(t, 2, estimateClusteringOutputSegments(101, 100))
	// 100B rows in 15M-row segments.
	assert.EqualValues(t, 6667, estimateClusteringOutputSegments(100_000_000_000, 15_000_000))
}

func TestPreAllocateClusteringBinlogIDs(t *testing.T) {
	paramtable.Init()

	t.Run("scales input binlogs by output/input segment ratio times cushion", func(t *testing.T) {
		var got int64
		// 10 input segments x 5 binlogs = 50; estOut = 20 -> 50 * 20/10 * 2 = 200.
		_, err := PreAllocateClusteringBinlogIDs(allocRecorder(t, &got), newPreallocSegments(10, 5), nil, 2000, 100)
		assert.NoError(t, err)
		assert.EqualValues(t, 200, got)
	})

	t.Run("large input stays bounded by output size, not expansion factor", func(t *testing.T) {
		var got int64
		// 960M-style regression: many input binlogs would overflow under
		// inputBinlogs * 10000, but stays small when output is small.
		segs := newPreallocSegments(1000, 500) // 500K binlogs
		_, err := PreAllocateClusteringBinlogIDs(allocRecorder(t, &got), segs, nil, 1000, 1000)
		assert.NoError(t, err)
		assert.EqualValues(t, 500_000/1000*2, got) // ratio = 1/1000
		legacy := int64(500_000) * int64(paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt())
		assert.Greater(t, legacy, int64(math.MaxUint32))
	})

	t.Run("overflow is non-retryable", func(t *testing.T) {
		var got int64
		segs := newPreallocSegments(2, 2_000_000_000)
		_, err := PreAllocateClusteringBinlogIDs(allocRecorder(t, &got), segs, nil, 10, 1)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, merr.ErrParameterInvalid))
		assert.False(t, merr.IsRetryableErr(err))
		assert.EqualValues(t, 0, got, "allocator must not be called")
	})

	t.Run("empty input falls back to schema floor times output segments", func(t *testing.T) {
		var got int64
		schema := &schemapb.CollectionSchema{Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25}}}
		_, err := PreAllocateClusteringBinlogIDs(allocRecorder(t, &got), newPreallocSegments(2, 0), schema, 300, 100)
		assert.NoError(t, err)
		assert.EqualValues(t, 2*3, got) // floor(PK + 1 BM25) * 3 output segments
	})

	t.Run("floored at schema minimum", func(t *testing.T) {
		var got int64
		// 1 binlog, ratio tiny -> raw estimate 1 < floor of 3.
		schema := &schemapb.CollectionSchema{Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25}, {Type: schemapb.FunctionType_BM25},
		}}
		_, err := PreAllocateClusteringBinlogIDs(allocRecorder(t, &got), newPreallocSegments(1, 1), schema, 1, 100)
		assert.NoError(t, err)
		assert.EqualValues(t, 3, got)
	})
}

func TestPreAllocateBinlogIDsUnchanged(t *testing.T) {
	paramtable.Init()
	var got int64
	_, err := PreAllocateBinlogIDs(allocRecorder(t, &got), newPreallocSegments(3, 4), nil)
	assert.NoError(t, err)
	factor := int64(paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt())
	assert.EqualValues(t, 12*factor, got)
}
