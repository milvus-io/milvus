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

package segments

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newIndexMetadataTestCollection() *Collection {
	collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{
		Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "bucket", DataType: schemapb.DataType_Int64},
		},
	})
	collection.loadFields = typeutil.NewSet[int64](100, 101, 102)
	return collection
}

func makeTestFieldIndex(fieldID, indexID, buildID, indexSize int64, paths ...string) *querypb.FieldIndexInfo {
	return &querypb.FieldIndexInfo{
		FieldID:        fieldID,
		IndexID:        indexID,
		BuildID:        buildID,
		IndexSize:      indexSize,
		EnableIndex:    true,
		IndexFilePaths: paths,
	}
}

func TestReadStateAdoptSyncsIndexesAndRepeatedUpdates(t *testing.T) {
	paramtable.Init()
	collection := newIndexMetadataTestCollection()
	baseInfo := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10}
	local := newNativeTestSegment(collection.Schema(), baseInfo)
	local.segmentType = SegmentTypeSealed
	native := &readinessNativeSegment{}

	defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()
	defer mockey.Mock(segcore.AdoptSealedReadState).Return(nil).Build().UnPatch()

	// Initial load with columns only.
	initial, err := local.PinInitialReadState(t.Context(), baseInfo, collection)
	require.NoError(t, err)
	defer initial.ReleaseReadState()
	require.Empty(t, initial.Indexes())
	require.NoError(t, local.AdoptReadState(initial))
	require.Empty(t, local.Indexes())

	// Direct PinInitialReadState clones index metadata and filters invalid entries.
	directVec := makeTestFieldIndex(101, 1001, 2001, 512, "vec_idx_1")
	directInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    10,
		IndexInfos: []*querypb.FieldIndexInfo{
			nil,
			makeTestFieldIndex(101, 1000, 2000, 64), // empty file paths: ignored
			makeTestFieldIndex(999, 1099, 2099, 64, "dropped_field_idx"), // field not in schema: ignored
			directVec,
		},
	}
	directRead, err := local.PinInitialReadState(t.Context(), directInfo, collection)
	require.NoError(t, err)
	defer directRead.ReleaseReadState()
	directVec.BuildID = 9999
	directVec.IndexFilePaths[0] = "mutated"
	require.Len(t, directRead.Indexes(), 1)
	require.EqualValues(t, 2001, directRead.GetIndexByID(1001).IndexInfo.GetBuildID())
	require.Equal(t, []string{"vec_idx_1"}, directRead.GetIndexByID(1001).IndexInfo.GetIndexFilePaths())

	// Online vector index load on the reused base.
	onlineInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    10,
		IndexInfos: []*querypb.FieldIndexInfo{
			makeTestFieldIndex(101, 1001, 2001, 512, "vec_idx_1"),
		},
	}
	readVec, err := prepareReadStateForTest(t.Context(), local, initial, onlineInfo, collection)
	require.NoError(t, err)
	defer readVec.ReleaseReadState()

	require.Empty(t, local.Indexes(), "base stays unchanged until AdoptReadState")
	require.Len(t, readVec.Indexes(), 1)
	require.EqualValues(t, 2001, readVec.GetIndexByID(1001).IndexInfo.GetBuildID())
	require.Equal(t, []string{"vec_idx_1"}, readVec.GetIndexByID(1001).IndexInfo.GetIndexFilePaths())
	require.True(t, readVec.ExistIndex(101))
	require.False(t, readVec.IsLazyLoad())

	require.NoError(t, local.AdoptReadState(readVec))
	require.Len(t, local.Indexes(), 1)
	got := local.GetIndexByID(1001)
	require.NotNil(t, got)
	require.EqualValues(t, 101, got.IndexInfo.GetFieldID())
	require.EqualValues(t, 2001, got.IndexInfo.GetBuildID())
	require.EqualValues(t, 512, got.IndexInfo.GetIndexSize())
	require.True(t, got.IsLoaded)
	require.Len(t, local.GetIndex(101), 1)
	require.True(t, local.ExistIndex(101))
	require.False(t, local.IsLazyLoad())

	// ResetIndexesLazyLoad on LocalSegment must not mutate the immutable ReadState.
	local.ResetIndexesLazyLoad(false)
	require.True(t, readVec.GetIndexByID(1001).IsLoaded)
	require.False(t, readVec.IsLazyLoad())
	// ReadState ignores lazy-load mutations.
	readVec.ResetIndexesLazyLoad(false)
	require.True(t, readVec.GetIndexByID(1001).IsLoaded)

	// Repeated update: replace vector index and add a scalar index.
	replacedInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    10,
		IndexInfos: []*querypb.FieldIndexInfo{
			makeTestFieldIndex(101, 1002, 2002, 1024, "vec_idx_2"),
			makeTestFieldIndex(102, 1003, 2003, 256, "scalar_idx_1"),
		},
	}
	readReplaced, err := prepareReadStateForTest(t.Context(), local, readVec, replacedInfo, collection)
	require.NoError(t, err)
	defer readReplaced.ReleaseReadState()
	require.NoError(t, local.AdoptReadState(readReplaced))
	require.Nil(t, local.GetIndexByID(1001), "replaced index must be removed")
	require.NotNil(t, local.GetIndexByID(1002))
	require.NotNil(t, local.GetIndexByID(1003))
	require.Len(t, local.Indexes(), 2)
	// Previous ReadState keeps its own snapshot.
	require.NotNil(t, readVec.GetIndexByID(1001))
	require.Nil(t, readVec.GetIndexByID(1002))

	// A raw unvalidated fork (indexes == nil) leaves base metadata intact.
	rawFork, err := local.pinReadState(readReplaced)
	require.NoError(t, err)
	defer rawFork.ReleaseReadState()
	require.NoError(t, local.AdoptReadState(rawFork))
	require.Len(t, local.Indexes(), 2)

	// Reverting to the initial empty validated ReadState clears base metadata.
	require.NoError(t, local.AdoptReadState(initial))
	require.Empty(t, local.Indexes())
	require.False(t, local.ExistIndex(101))
	require.False(t, local.ExistIndex(102))
}

func TestReadStateAdoptFailurePreservesIndexes(t *testing.T) {
	paramtable.Init()
	collection := newIndexMetadataTestCollection()
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    11,
		IndexInfos: []*querypb.FieldIndexInfo{
			makeTestFieldIndex(101, 1001, 2001, 512, "vec_idx_1"),
		},
	}
	local := newNativeTestSegment(collection.Schema(), info)
	local.segmentType = SegmentTypeSealed
	native := &readinessNativeSegment{}

	defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()
	adoptErr := merr.WrapErrServiceUnavailableMsg("adopt failed")
	defer mockey.Mock(segcore.AdoptSealedReadState).Return(adoptErr).Build().UnPatch()

	read, err := local.PinInitialReadState(t.Context(), info, collection)
	require.NoError(t, err)
	defer read.ReleaseReadState()
	require.ErrorIs(t, local.AdoptReadState(read), adoptErr)
	require.Empty(t, local.Indexes(), "failed native adopt must not update Go index metadata")
}

func TestReadStateAdoptConcurrentReadsAreAtomic(t *testing.T) {
	paramtable.Init()
	collection := newIndexMetadataTestCollection()
	emptyInfo := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 12}
	twoIndexInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    12,
		IndexInfos: []*querypb.FieldIndexInfo{
			makeTestFieldIndex(101, 1001, 2001, 512, "vec_idx"),
			makeTestFieldIndex(102, 1002, 2002, 256, "scalar_idx"),
		},
	}
	local := newNativeTestSegment(collection.Schema(), emptyInfo)
	local.segmentType = SegmentTypeSealed
	native := &readinessNativeSegment{}

	defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()
	defer mockey.Mock(segcore.AdoptSealedReadState).Return(nil).Build().UnPatch()

	emptyRead, err := local.PinInitialReadState(t.Context(), emptyInfo, collection)
	require.NoError(t, err)
	defer emptyRead.ReleaseReadState()
	fullRead, err := prepareReadStateForTest(t.Context(), local, emptyRead, twoIndexInfo, collection)
	require.NoError(t, err)
	defer fullRead.ReleaseReadState()

	var done atomic.Bool
	var partialCount atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for !done.Load() {
				indexes := local.Indexes()
				if len(indexes) != 0 && len(indexes) != 2 {
					partialCount.Add(1)
				}
				_ = local.GetIndex(101)
				_ = local.GetIndexByID(1001)
				_ = local.ExistIndex(101)
			}
		})
	}

	for i := range 200 {
		if i%2 == 0 {
			require.NoError(t, local.AdoptReadState(fullRead))
		} else {
			require.NoError(t, local.AdoptReadState(emptyRead))
		}
	}
	done.Store(true)
	wg.Wait()
	require.Zero(t, partialCount.Load(), "observed partial index snapshot during concurrent AdoptReadState")
}
