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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"golang.org/x/sync/semaphore"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

func jsonFlatTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "j", DataType: schemapb.DataType_JSON},
		{FieldID: 102, Name: "vector", DataType: schemapb.DataType_FloatVector},
	}}
}

func jsonFlatTestIndex() *querypb.FieldIndexInfo {
	return &querypb.FieldIndexInfo{IndexID: 10, FieldID: 101, IndexSize: 1 << 40,
		IndexFilePaths: []string{"unused-flat-index"},
		IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}, {Key: common.JSONCastTypeKey, Value: "JSON"}}}
}

func TestWithoutJSONFlatIndexes(t *testing.T) {
	input := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{
		jsonFlatTestIndex(),
		{IndexID: 11, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "DOUBLE"}}},
		{IndexID: 12, FieldID: 102, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}},
		{IndexID: 13, FieldID: 100, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
		{IndexID: 14, FieldID: 999, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
	}}
	original := proto.Clone(input)
	prepared := withoutJSONFlatIndexes(input, jsonFlatTestSchema())
	require.Len(t, prepared.GetIndexInfos(), 4)
	require.EqualValues(t, 11, prepared.GetIndexInfos()[0].GetIndexID())
	require.EqualValues(t, 14, prepared.GetIndexInfos()[3].GetIndexID())
	prepared.IndexInfos[0].IndexSize = 123
	require.True(t, proto.Equal(original, input), "physical view must not mutate shared metadata")
	require.Same(t, input, withoutJSONFlatIndexes(input, nil), "unknown schema must retain indexes")
	require.Nil(t, withoutJSONFlatIndexes(nil, jsonFlatTestSchema()))
}

type jsonFlatNativeSegment struct {
	segcore.CSegment
	reopenInfo *querypb.SegmentLoadInfo
	reopenErr  error
}

func (s *jsonFlatNativeSegment) Reopen(_ context.Context, req *segcore.ReopenRequest) error {
	s.reopenInfo = req.LoadInfo
	return s.reopenErr
}

func newJSONFlatTestSegment(native segcore.CSegment) *LocalSegment {
	return &LocalSegment{
		baseSegment: baseSegment{collection: NewCollectionWithoutSegcoreForTest(100, jsonFlatTestSchema()),
			loadInfo: atomic.NewPointer(&querypb.SegmentLoadInfo{CollectionID: 100, SegmentID: 1})},
		ptrLock:      state.NewLoadStateLock(state.LoadStateDataLoaded),
		csegment:     native,
		fieldIndexes: typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
		indexDropSem: semaphore.NewWeighted(1),
	}
}

func TestJSONFlatReopenPreservesAcknowledgement(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "failure"}[fail], func(t *testing.T) {
			native := &jsonFlatNativeSegment{}
			if fail {
				native.reopenErr = merr.WrapErrServiceInternal("reopen failed")
			}
			segment := newJSONFlatTestSegment(native)
			oldInfo := segment.LoadInfo()
			input := &querypb.SegmentLoadInfo{CollectionID: 100, SegmentID: 1, IndexInfos: []*querypb.FieldIndexInfo{
				jsonFlatTestIndex(),
				{IndexID: 11, FieldID: 102, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}},
			}}
			original := proto.Clone(input)
			err := segment.Reopen(context.Background(), input)
			require.Len(t, native.reopenInfo.GetIndexInfos(), 1)
			require.EqualValues(t, 11, native.reopenInfo.GetIndexInfos()[0].GetIndexID())
			require.True(t, proto.Equal(original, input))
			if fail {
				require.Error(t, err)
				require.Same(t, oldInfo, segment.LoadInfo())
				require.Empty(t, segment.Indexes())
				return
			}
			require.NoError(t, err)
			require.Same(t, input, segment.LoadInfo())
			require.Len(t, segment.Indexes(), 1, "report retired IDs to the coordinator")
			require.EqualValues(t, 10, segment.Indexes()[0].IndexInfo.GetIndexID())
			require.False(t, segment.ExistIndex(101), "logical acknowledgement is not a physical JSON index")
			require.NoError(t, segment.DropIndex(context.Background(), 10))
			require.Empty(t, segment.Indexes(), "logical drop does not enter native code")
		})
	}
}

func TestJSONFlatLoadIndexSkipsNative(t *testing.T) {
	segment := newJSONFlatTestSegment(nil)
	index := jsonFlatTestIndex()
	index.IndexFilePaths = nil
	require.NoError(t, segment.LoadIndex(context.Background(), index, schemapb.DataType_JSON))
	require.Len(t, segment.Indexes(), 1)
	require.True(t, segment.Indexes()[0].IsLoaded)
	require.False(t, segment.ExistIndex(101))
}

func TestJSONFlatResourceEstimatesUseRawData(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryCoordCfg.AutoscalePrecheckEnabled.Key: "false",
		params.QueryNodeCfg.MmapScalarField.Key:           "false",
		params.QueryNodeCfg.MmapScalarIndex.Key:           "false",
	} {
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { params.Reset(key) })
	}
	input := &querypb.SegmentLoadInfo{CollectionID: 100, SegmentID: 1, NumOfRows: 1,
		IndexInfos:  []*querypb.FieldIndexInfo{jsonFlatTestIndex()},
		BinlogPaths: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
	}
	raw := typeutil.Clone(input)
	raw.IndexInfos = nil
	factor := resourceEstimateFactor{memoryUsageFactor: 1, memoryIndexUsageFactor: 1,
		TieredEvictableMemoryCacheRatio: 1, TieredEvictableDiskCacheRatio: 1}
	for _, estimate := range []func(*schemapb.CollectionSchema, *querypb.SegmentLoadInfo, resourceEstimateFactor) (*ResourceUsage, error){
		estimateLoadingResourceUsageOfSegment, estimateLogicalResourceUsageOfSegment,
	} {
		expected, err := estimate(jsonFlatTestSchema(), raw, factor)
		require.NoError(t, err)
		actual, err := estimate(jsonFlatTestSchema(), input, factor)
		require.NoError(t, err)
		require.Equal(t, expected, actual)
	}
	require.Len(t, input.GetIndexInfos(), 1)
}

func TestJSONFlatInitializationRetainsRawField(t *testing.T) {
	segment := newJSONFlatTestSegment(nil)
	input := &querypb.SegmentLoadInfo{CollectionID: 100, SegmentID: 1, NumOfRows: 1,
		IndexInfos:  []*querypb.FieldIndexInfo{jsonFlatTestIndex()},
		BinlogPaths: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
	}
	segment.loadInfo.Store(input)
	segment.fields = typeutil.NewConcurrentMap[int64, *FieldInfo]()
	segment.insertCount = atomic.NewInt64(0)
	require.NoError(t, segment.initializeSegment())
	require.True(t, segment.fields.Contain(101), "retired index cannot replace raw JSON field data")
	require.Empty(t, segment.GetIndex(101))
	require.Len(t, segment.Indexes(), 1)
	require.True(t, segment.Indexes()[0].IsLoaded)
	segment.ResetIndexesLazyLoad(false)
	require.True(t, segment.Indexes()[0].IsLoaded, "logical completion is independent of lazy physical loading")
	require.Same(t, input, segment.LoadInfo())
}

func TestJSONFlatLoaderAcknowledgesEmptyPhysicalLoad(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
	t.Cleanup(func() { params.Reset(params.QueryNodeCfg.TieredEvictionEnabled.Key) })
	segment := newJSONFlatTestSegment(nil)
	manager := NewMockSegmentManager(t)
	manager.EXPECT().Exist(int64(1), commonpb.SegmentState_SegmentStateNone).Return(false).Once()
	manager.EXPECT().GetWithType(int64(1), commonpb.SegmentState_SegmentStateNone).Return(segment).Once()
	loader := &segmentLoader{
		manager:                   &Manager{Segment: manager},
		loadingSegments:           typeutil.NewConcurrentMap[int64, *loadResult](),
		committedResourceNotifier: syncutil.NewVersionedNotifier(),
	}
	input := &querypb.SegmentLoadInfo{CollectionID: 100, SegmentID: 1,
		IndexInfos: []*querypb.FieldIndexInfo{jsonFlatTestIndex()},
	}
	input.IndexInfos[0].IndexFilePaths = nil
	require.NoError(t, loader.LoadIndex(context.Background(), segment, input, 1))
	require.Len(t, segment.Indexes(), 1)
	require.EqualValues(t, 10, segment.Indexes()[0].IndexInfo.GetIndexID())
	require.False(t, segment.ExistIndex(101))
	require.Zero(t, loader.committedResource)
}
