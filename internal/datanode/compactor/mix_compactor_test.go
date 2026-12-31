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

package compactor

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"path"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/testutil"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMixCompactionTaskSuite(t *testing.T) {
	t.Skip("v1 format shall not be written anymore")
	suite.Run(t, new(MixCompactionTaskStorageV1Suite))
}

func TestMixInitLOBCompactionContextKeepsReuseAllDecisionWithoutLobFiles(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())
	textFieldIDs := []int64{101, 102}
	params := compaction.GenParams()
	collectionID, partitionID := int64(10), int64(20)
	partitionBase := storage.SegmentPartitionBasePath(params.StorageConfig.GetRootPath(), collectionID, partitionID)
	task := &mixCompactionTask{
		collectionID: collectionID,
		partitionID:  partitionID,
		plan: &datapb.CompactionPlan{
			Type: datapb.CompactionType_MixCompaction,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: textFieldIDs[0], Name: "text_1", DataType: schemapb.DataType_Text},
				{FieldID: textFieldIDs[1], Name: "text_2", DataType: schemapb.DataType_Text},
			}},
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
				{SegmentID: 1, Manifest: packed.MarshalManifestPath(partitionBase+"/1", 1)},
				{SegmentID: 2, Manifest: packed.MarshalManifestPath(partitionBase+"/2", 1)},
			},
		},
		compactionParams:            params,
		estimatedOutputSegmentCount: 1,
	}
	collectPatch := mockey.Mock(compaction.CollectLobFilesFromManifests).Return(map[int64][]packed.LobFileInfo{
		1: {},
		2: {},
	}, nil).Build()
	defer collectPatch.UnPatch()

	err := task.initLOBCompactionContext(context.Background())
	assert.NoError(t, err)
	if assert.NotNil(t, task.lobContext) {
		assert.True(t, task.lobContext.HasReuseAllFields())
		assert.False(t, task.lobContext.ShouldRewriteAnyField())
		assert.Len(t, task.lobContext.Decisions, len(textFieldIDs))
		for _, fieldID := range textFieldIDs {
			assert.Equal(t, compaction.LOBStrategyReuseAll, task.lobContext.Decisions[fieldID].Strategy)
		}
	}
}

func TestMixInitLOBCompactionContextRewritesAcrossPartitionBases(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())
	params := compaction.GenParams()
	collectionID, partitionID := int64(10), int64(20)
	task := &mixCompactionTask{
		collectionID: collectionID,
		partitionID:  partitionID,
		plan: &datapb.CompactionPlan{
			Type: datapb.CompactionType_MixCompaction,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text},
			}},
			SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
				SegmentID: 1,
				Manifest: packed.MarshalManifestPath(
					params.StorageConfig.GetRootPath()+"/files/insert_log/10/20/1", 1),
			}},
		},
		compactionParams:            params,
		estimatedOutputSegmentCount: 1,
	}
	collectPatch := mockey.Mock(compaction.CollectLobFilesFromManifests).Return(
		map[int64][]packed.LobFileInfo{1: {{FieldID: 101, TotalRows: 1, ValidRows: 1}}}, nil,
	).Build()
	defer collectPatch.UnPatch()

	err := task.initLOBCompactionContext(context.Background())
	assert.NoError(t, err)
	if assert.NotNil(t, task.lobContext) {
		assert.False(t, task.lobContext.HasReuseAllFields())
		assert.True(t, task.lobContext.ShouldRewriteAnyField())
		assert.Equal(t, compaction.LOBStrategyRewriteAll, task.lobContext.GetStrategy(101))
	}
}

func newMixCompactionStorageV1SuiteForDirectTest(t *testing.T) *MixCompactionTaskStorageV1Suite {
	s := &MixCompactionTaskStorageV1Suite{}
	s.SetT(t)
	s.SetupSuite()
	paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, "local")
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "false")
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, t.TempDir())
	initcore.InitStorageV2FileSystem(paramtable.Get())
	t.Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().CommonCfg.StorageType.Key)
		paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
		paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
		initcore.CleanArrowFileSystem()
		s.TearDownTest()
	})
	s.SetupTest()
	return s
}

func (s *MixCompactionTaskStorageV1Suite) prepareMissingBM25OutputSegments(isSorted bool) {
	s.SetupBM25()
	segments := []int64{5, 6, 7}
	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0, len(segments))
	for _, segID := range segments {
		s.initSegBufferWithBM25(segID)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)
		removeFieldBinlogForTest(kvs, fBinlogs, 102)

		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).RunAndReturn(func(ctx context.Context, keys []string) ([][]byte, error) {
			return downloadValuesForPathsForTest(kvs, keys)
		}).Once()

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    segID,
			FieldBinlogs: lo.Values(fBinlogs),
			IsSorted:     isSorted,
		})
	}
}

func TestMixCompactionDoesNotLogPluginContext(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	s.prepareMissingBM25OutputSegments(false)
	s.task.plan.PluginContext = []*commonpb.KeyValuePair{
		{Key: hookutil.CipherConfigUnsafeEZK, Value: "sentinel-ezk"},
	}
	s.task.plan.JsonParams = `{"storage_config":{"secret_access_key":"sentinel-sk"}}`

	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "debug", DisableTimestamp: true})
	_, err := s.task.Compact()
	s.NoError(err)

	logged := sink.String()
	// segmentNum is emitted only by the rewritten "compact start" line.
	s.Contains(logged, "segmentNum=3")
	s.NotContains(logged, "sentinel-ezk")
	s.NotContains(logged, "sentinel-sk")
}

func TestMixCompactionMaterializesMissingBM25OutputNoDelete(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	s.prepareMissingBM25OutputSegments(false)

	result, err := s.task.Compact()
	s.NoError(err)
	s.NotNil(result)

	segment := result.GetSegments()[0]
	s.EqualValues(3, segment.GetNumOfRows())
	s.EqualValues(3, fieldBinlogEntriesForTest(segment.GetBm25Logs(), 102))
}

func TestMixCompactionPrefillsMissingBM25InputBeforeOutput(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	s.SetupBM25()
	inputField := typeutil.GetField(s.task.plan.GetSchema(), 101)
	inputField.Nullable = true

	segments := []int64{5, 6, 7}
	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0, len(segments))
	for _, segID := range segments {
		s.initSegBufferWithBM25(segID)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)
		removeFieldBinlogForTest(kvs, fBinlogs, 101)
		removeFieldBinlogForTest(kvs, fBinlogs, 102)

		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).RunAndReturn(func(ctx context.Context, keys []string) ([][]byte, error) {
			return downloadValuesForPathsForTest(kvs, keys)
		}).Once()
		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    segID,
			FieldBinlogs: lo.Values(fBinlogs),
		})
	}

	result, err := s.task.Compact()
	s.Require().NoError(err)
	s.Require().NotNil(result)
	segment := result.GetSegments()[0]
	s.EqualValues(3, segment.GetNumOfRows())
	s.EqualValues(3, fieldBinlogEntriesForTest(segment.GetInsertLogs(), 101))
	s.EqualValues(3, fieldBinlogEntriesForTest(segment.GetBm25Logs(), 102))
}

func TestMixCompactionMaterializesMissingFieldWithDeleteFilter(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)

	segmentID := int64(4)
	alloc := allocator.NewLocalAllocator(888888, math.MaxInt64)
	s.initMultiRowsSegBuffer(segmentID, 2, 1)
	kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
	s.Require().NoError(err)
	removeFieldBinlogForTest(kvs, fBinlogs, StringField)

	deleteTs := tsoutil.ComposeTSByTime(getMilvusBirthday().Add(10 * time.Second))
	blob, err := getInt64DeltaBlobs(segmentID, []int64{segmentID}, []uint64{deleteTs})
	s.Require().NoError(err)
	deltaPath := "deltalog/missing-field-delete"
	s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{deltaPath}).
		Return([][]byte{blob.GetValue()}, nil).Once()
	s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
		left, right := lo.Difference(keys, lo.Keys(kvs))
		return len(left) == 0 && len(right) == 0
	})).RunAndReturn(func(ctx context.Context, keys []string) ([][]byte, error) {
		return downloadValuesForPathsForTest(kvs, keys)
	}).Once()
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

	s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{{
		CollectionID: 1,
		SegmentID:    segmentID,
		FieldBinlogs: lo.Values(fBinlogs),
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogPath: deltaPath}},
		}},
	}}

	result, err := s.task.Compact()
	s.NoError(err)
	s.NotNil(result)
	s.Require().Len(result.GetSegments(), 1)
	segment := result.GetSegments()[0]
	s.EqualValues(1, segment.GetNumOfRows())
	s.EqualValues(1, fieldBinlogEntriesForTest(segment.GetInsertLogs(), StringField))
}

const textFieldForAppendErrorTest = int64(130)

func (s *MixCompactionTaskStorageV1Suite) setupTestWithTextField() {
	s.mockBinlogIO = mock_util.NewMockBinlogIO(s.T())
	s.meta = genTestCollectionMeta()
	s.meta.Schema.Fields = append(s.meta.Schema.Fields, &schemapb.FieldSchema{
		FieldID:  textFieldForAppendErrorTest,
		Name:     "text_col",
		DataType: schemapb.DataType_Text,
		Nullable: true,
	})
	params, err := compaction.GenerateJSONParams(s.meta.GetSchema())
	s.Require().NoError(err)
	plan := &datapb.CompactionPlan{
		PlanID:                 999,
		Type:                   datapb.CompactionType_MixCompaction,
		Schema:                 s.meta.GetSchema(),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19531, End: math.MaxInt64},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 9530, End: 19530},
		MaxSize:                64 * 1024 * 1024,
		JsonParams:             params,
	}
	pk, err := typeutil.GetPrimaryFieldSchema(s.meta.GetSchema())
	s.Require().NoError(err)
	s.task = NewMixCompactionTask(context.Background(), s.mockBinlogIO, nil, plan, compaction.GenParams(), []int64{pk.FieldID})
}

// Feed an Int64 column where the plan declares TEXT so rb.Append fails on a
// real type mismatch. UTF8 TEXT is valid input for RecordBuilder. The task must
// propagate the append error instead of silently dropping retained rows.
func TestMixCompactionPropagatesRecordBuilderAppendError(t *testing.T) {
	cases := []struct {
		name           string
		deletePKOffset int64
	}{
		// deleting the first row leaves the retained range open at record end,
		// exercising the tail rb.Append; deleting the second row closes the
		// retained range mid-record, exercising the in-loop rb.Append.
		{name: "filtered_first_row_hits_tail_append", deletePKOffset: 0},
		{name: "filtered_second_row_hits_mid_append", deletePKOffset: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newMixCompactionStorageV1SuiteForDirectTest(t)
			s.setupTestWithTextField()

			segmentID := int64(700)
			alloc := allocator.NewLocalAllocator(888888, math.MaxInt64)
			sourceSchema := proto.Clone(s.meta.GetSchema()).(*schemapb.CollectionSchema)
			typeutil.GetField(sourceSchema, textFieldForAppendErrorTest).DataType = schemapb.DataType_Int64
			segWriter, err := testutil.NewSegmentWriter(sourceSchema, 65535, compactionBatchSize, segmentID, PartitionID, CollectionID, []int64{})
			s.Require().NoError(err)
			for i := int64(0); i < 2; i++ {
				row := getRow(segmentID+i, 0)
				row[textFieldForAppendErrorTest] = int64(42)
				err = segWriter.Write(&storage.Value{
					PK:        storage.NewInt64PrimaryKey(segmentID + i),
					Timestamp: int64(tsoutil.ComposeTSByTime(getMilvusBirthday())),
					Value:     row,
				})
				s.Require().NoError(err)
			}
			s.segWriter = segWriter

			kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
			s.Require().NoError(err)

			deleteTs := tsoutil.ComposeTSByTime(getMilvusBirthday().Add(10 * time.Second))
			blob, err := getInt64DeltaBlobs(segmentID, []int64{segmentID + tc.deletePKOffset}, []uint64{deleteTs})
			s.Require().NoError(err)
			deltaPath := "deltalog/append-error-" + tc.name
			s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{deltaPath}).
				Return([][]byte{blob.GetValue()}, nil).Once()
			s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
				left, right := lo.Difference(keys, lo.Keys(kvs))
				return len(left) == 0 && len(right) == 0
			})).RunAndReturn(func(ctx context.Context, keys []string) ([][]byte, error) {
				return downloadValuesForPathsForTest(kvs, keys)
			}).Once()
			s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

			s.task.plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{{
				CollectionID: 1,
				SegmentID:    segmentID,
				FieldBinlogs: lo.Values(fBinlogs),
				Deltalogs: []*datapb.FieldBinlog{{
					Binlogs: []*datapb.Binlog{{LogPath: deltaPath}},
				}},
			}}

			result, err := s.task.Compact()
			s.Require().Error(err)
			s.Require().ErrorContains(err, "failed to append value")
			s.Require().Nil(result)
		})
	}
}

func TestMixCompactionMergeSortMaterializesMissingBM25Output(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	mergeSortKey := paramtable.Get().DataNodeCfg.UseMergeSort.Key
	paramtable.Get().Save(mergeSortKey, "true")
	t.Cleanup(func() { paramtable.Get().Reset(mergeSortKey) })
	s.prepareMissingBM25OutputSegments(true)
	s.task.compactionParams = compaction.GenParams()

	result, err := s.task.Compact()
	s.NoError(err)
	s.NotNil(result)

	segment := result.GetSegments()[0]
	s.EqualValues(3, segment.GetNumOfRows())
	s.True(segment.GetIsSorted())
	s.EqualValues(3, fieldBinlogEntriesForTest(segment.GetBm25Logs(), 102))
}

func TestMixCompactionMergeSortPrefillsMissingBM25InputBeforeOutput(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	mergeSortKey := paramtable.Get().DataNodeCfg.UseMergeSort.Key
	paramtable.Get().Save(mergeSortKey, "true")
	t.Cleanup(func() { paramtable.Get().Reset(mergeSortKey) })
	s.SetupBM25()
	typeutil.GetField(s.task.plan.GetSchema(), 101).Nullable = true

	segments := []int64{5, 6, 7}
	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0, len(segments))
	for _, segID := range segments {
		s.initSegBufferWithBM25(segID)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)
		removeFieldBinlogForTest(kvs, fBinlogs, 101)
		removeFieldBinlogForTest(kvs, fBinlogs, 102)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).RunAndReturn(func(ctx context.Context, keys []string) ([][]byte, error) {
			return downloadValuesForPathsForTest(kvs, keys)
		}).Once()
		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1, SegmentID: segID, FieldBinlogs: lo.Values(fBinlogs), IsSorted: true,
		})
	}
	s.task.compactionParams = compaction.GenParams()

	result, err := s.task.Compact()
	s.Require().NoError(err)
	segment := result.GetSegments()[0]
	s.EqualValues(3, fieldBinlogEntriesForTest(segment.GetInsertLogs(), 101))
	s.EqualValues(3, fieldBinlogEntriesForTest(segment.GetBm25Logs(), 102))
}

type MixCompactionTaskStorageV1Suite struct {
	suite.Suite

	mockBinlogIO *mock_util.MockBinlogIO

	meta      *etcdpb.CollectionMeta
	segWriter *testutil.SegmentWriter

	task *mixCompactionTask
}

func (s *MixCompactionTaskStorageV1Suite) SetupSuite() {
	paramtable.Get().Init(paramtable.NewBaseTable())
}

func (s *MixCompactionTaskStorageV1Suite) setupTest() {
	s.mockBinlogIO = mock_util.NewMockBinlogIO(s.T())

	s.meta = genTestCollectionMeta()

	params, err := compaction.GenerateJSONParams(s.meta.GetSchema())
	if err != nil {
		panic(err)
	}

	plan := &datapb.CompactionPlan{
		PlanID: 999,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
			CollectionID:        1,
			SegmentID:           100,
			FieldBinlogs:        nil,
			Field2StatslogPaths: nil,
			Deltalogs:           nil,
		}},
		Type:                   datapb.CompactionType_MixCompaction,
		Schema:                 s.meta.GetSchema(),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19531, End: math.MaxInt64},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 9530, End: 19530},
		MaxSize:                64 * 1024 * 1024,
		JsonParams:             params,
	}

	pk, err := typeutil.GetPrimaryFieldSchema(s.meta.GetSchema())
	s.Require().NoError(err)
	s.task = NewMixCompactionTask(context.Background(), s.mockBinlogIO, nil, plan, compaction.GenParams(), []int64{pk.FieldID})
}

func (s *MixCompactionTaskStorageV1Suite) SetupTest() {
	s.setupTest()
}

func (s *MixCompactionTaskStorageV1Suite) SetupBM25() {
	s.mockBinlogIO = mock_util.NewMockBinlogIO(s.T())
	s.meta = genTestCollectionMetaWithBM25()
	params, err := compaction.GenerateJSONParams(s.meta.GetSchema())
	if err != nil {
		panic(err)
	}

	plan := &datapb.CompactionPlan{
		PlanID: 999,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
			CollectionID:        1,
			SegmentID:           100,
			FieldBinlogs:        nil,
			Field2StatslogPaths: nil,
			Deltalogs:           nil,
		}},
		Type:                   datapb.CompactionType_MixCompaction,
		Schema:                 s.meta.GetSchema(),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 19531, End: math.MaxInt64},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 9530, End: 19530},
		MaxSize:                64 * 1024 * 1024,
		JsonParams:             params,
	}

	pk, err := typeutil.GetPrimaryFieldSchema(s.meta.GetSchema())
	s.Require().NoError(err)
	s.task = NewMixCompactionTask(context.Background(), s.mockBinlogIO, nil, plan, compaction.GenParams(), []int64{pk.FieldID})
}

func (s *MixCompactionTaskStorageV1Suite) SetupSubTest() {
	s.SetupTest()
}

func (s *MixCompactionTaskStorageV1Suite) TearDownTest() {
	paramtable.Get().Reset("common.storageType")
	paramtable.Get().Reset("common.storage.enablev2")
}

func getMilvusBirthday() time.Time {
	return time.Date(2019, time.Month(5), 30, 0, 0, 0, 0, time.UTC)
}

func (s *MixCompactionTaskStorageV1Suite) prepareCompactDupPKSegments() {
	segments := []int64{7, 8, 9}
	dblobs, err := getInt64DeltaBlobs(
		1,
		[]int64{100},
		[]uint64{tsoutil.ComposeTSByTime(getMilvusBirthday().Add(time.Second))},
	)
	s.Require().NoError(err)

	s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{"1"}).
		Return([][]byte{dblobs.GetValue()}, nil).Times(len(segments))
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)

	// Clear original segments
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0)
	for _, segID := range segments {
		s.initSegBuffer(1, segID)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).Return(lo.Values(kvs), nil).Once()

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    segID,
			FieldBinlogs: lo.Values(fBinlogs),
			Deltalogs: []*datapb.FieldBinlog{
				{Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "1"}}},
			},
		})
	}
}

func (s *MixCompactionTaskStorageV1Suite) TestCompactDupPK() {
	s.prepareCompactDupPKSegments()
	result, err := s.task.Compact()
	s.NoError(err)
	s.NotNil(result)

	s.Equal(s.task.plan.GetPlanID(), result.GetPlanID())
	s.Equal(1, len(result.GetSegments()))

	segment := result.GetSegments()[0]
	s.EqualValues(19531, segment.GetSegmentID())
	s.EqualValues(3, segment.GetNumOfRows())
	// s.EqualValues(len(s.task.plan.Schema.Fields), len(segment.InsertLogs))
	s.EqualValues(1, len(segment.Field2StatslogPaths))
	s.Empty(segment.Deltalogs)
}

func (s *MixCompactionTaskStorageV1Suite) prepareCompactTwoToOneSegments() {
	segments := []int64{5, 6, 7}
	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0)
	for _, segID := range segments {
		s.initSegBuffer(1, segID)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).Return(lo.Values(kvs), nil).Once()

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    segID,
			FieldBinlogs: lo.Values(fBinlogs),
		})
	}

	// append an empty segment
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		CollectionID: CollectionID,
		PartitionID:  PartitionID,
		ID:           99999,
		NumOfRows:    0,
	}, pkoracle.NewBloomFilterSet(), nil, metacache.NewEmptySegmentStats())

	s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
		CollectionID: 1,
		SegmentID:    seg.SegmentID(),
	})
}

func (s *MixCompactionTaskStorageV1Suite) TestCompactTwoToOne() {
	s.prepareCompactTwoToOneSegments()
	result, err := s.task.Compact()
	s.Require().NoError(err)
	s.NotNil(result)

	s.Equal(s.task.plan.GetPlanID(), result.GetPlanID())
	s.Equal(1, len(result.GetSegments()))

	segment := result.GetSegments()[0]
	s.EqualValues(19531, segment.GetSegmentID())
	s.EqualValues(3, segment.GetNumOfRows())
	// s.EqualValues(len(s.task.plan.Schema.Fields), len(segment.InsertLogs))
	s.EqualValues(1, len(segment.Field2StatslogPaths))
	s.Empty(segment.Deltalogs)
}

func (s *MixCompactionTaskStorageV1Suite) prepareCompactTwoToOneWithBM25Segments() {
	s.SetupBM25()
	segments := []int64{5, 6, 7}
	alloc := allocator.NewLocalAllocator(7777777, math.MaxInt64)
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0)
	for _, segID := range segments {
		s.initSegBufferWithBM25(segID)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).Return(lo.Values(kvs), nil).Once()

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    segID,
			FieldBinlogs: lo.Values(fBinlogs),
		})
	}

	// append an empty segment
	seg := metacache.NewSegmentInfo(&datapb.SegmentInfo{
		CollectionID: CollectionID,
		PartitionID:  PartitionID,
		ID:           99999,
		NumOfRows:    0,
	}, pkoracle.NewBloomFilterSet(), nil, metacache.NewEmptySegmentStats())

	s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
		CollectionID: 1,
		SegmentID:    seg.SegmentID(),
	})
}

func (s *MixCompactionTaskStorageV1Suite) TestCompactTwoToOneWithBM25() {
	s.prepareCompactTwoToOneWithBM25Segments()
	result, err := s.task.Compact()
	s.NoError(err)
	s.NotNil(result)

	s.Equal(s.task.plan.GetPlanID(), result.GetPlanID())
	s.Equal(1, len(result.GetSegments()))

	segment := result.GetSegments()[0]
	s.EqualValues(19531, segment.GetSegmentID())
	s.EqualValues(3, segment.GetNumOfRows())
	// s.EqualValues(len(s.task.plan.Schema.Fields), len(segment.InsertLogs))
	s.EqualValues(1, len(segment.Field2StatslogPaths))
	s.EqualValues(1, len(segment.Bm25Logs))
	s.Empty(segment.Deltalogs)
}

func (s *MixCompactionTaskStorageV1Suite) prepareCompactSortedSegment() {
	segments := []int64{1001, 1002, 1003}
	alloc := allocator.NewLocalAllocator(100, math.MaxInt64)
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0)
	deleteTs := tsoutil.ComposeTSByTime(getMilvusBirthday().Add(10 * time.Second))
	for _, segID := range segments {
		s.initMultiRowsSegBuffer(segID, 100, 3)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).Return(lo.Values(kvs), nil).Once()

		blob, err := getInt64DeltaBlobs(
			segID,
			[]int64{segID, segID + 3, segID + 6},
			[]uint64{deleteTs, deleteTs, deleteTs},
		)
		s.Require().NoError(err)
		deltaPath := fmt.Sprintf("deltalog/%d", segID)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{deltaPath}).
			Return([][]byte{blob.GetValue()}, nil).Once()

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    segID,
			FieldBinlogs: lo.Values(fBinlogs),
			IsSorted:     true,
			Deltalogs: []*datapb.FieldBinlog{
				{Binlogs: []*datapb.Binlog{{LogPath: deltaPath}}},
			},
		})
	}
}

func (s *MixCompactionTaskStorageV1Suite) TestCompactSortedSegment() {
	s.prepareCompactSortedSegment()
	paramtable.Get().Save("dataNode.compaction.useMergeSort", "true")
	defer paramtable.Get().Reset("dataNode.compaction.useMergeSort")
	s.task.compactionParams = compaction.GenParams()

	result, err := s.task.Compact()
	s.NoError(err)
	s.NotNil(result)

	s.Equal(s.task.plan.GetPlanID(), result.GetPlanID())
	s.Equal(1, len(result.GetSegments()))
	s.True(result.GetSegments()[0].GetIsSorted())

	segment := result.GetSegments()[0]
	s.EqualValues(19531, segment.GetSegmentID())
	s.EqualValues(291, segment.GetNumOfRows())
	// s.EqualValues(len(s.task.plan.Schema.Fields), len(segment.InsertLogs))
	s.EqualValues(1, len(segment.Field2StatslogPaths))
	s.Empty(segment.Deltalogs)
}

func (s *MixCompactionTaskStorageV1Suite) prepareCompactSortedSegmentLackBinlog() {
	segments := []int64{1001, 1002, 1003}
	alloc := allocator.NewLocalAllocator(100, math.MaxInt64)
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil)
	s.task.plan.SegmentBinlogs = make([]*datapb.CompactionSegmentBinlogs, 0)
	deleteTs := tsoutil.ComposeTSByTime(getMilvusBirthday().Add(10 * time.Second))
	addedFieldSet := typeutil.NewSet[int64]()
	for _, f := range s.meta.GetSchema().GetFields() {
		if !f.Nullable {
			continue
		}
		addedFieldSet.Insert(f.FieldID)
	}

	for _, segID := range segments {
		s.initMultiRowsSegBuffer(segID, 100, 3)
		kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
		s.Require().NoError(err)

		for fid, binlog := range fBinlogs {
			if addedFieldSet.Contain(fid) {
				if rand.Intn(2) == 0 {
					continue
				}
				for _, k := range binlog.GetBinlogs() {
					delete(kvs, k.LogPath)
				}
				delete(fBinlogs, fid)
			}
		}

		s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(keys []string) bool {
			left, right := lo.Difference(keys, lo.Keys(kvs))
			return len(left) == 0 && len(right) == 0
		})).Return(lo.Values(kvs), nil).Once()

		blob, err := getInt64DeltaBlobs(
			segID,
			[]int64{segID, segID + 3, segID + 6},
			[]uint64{deleteTs, deleteTs, deleteTs},
		)
		s.Require().NoError(err)
		deltaPath := fmt.Sprintf("deltalog/%d", segID)
		s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{deltaPath}).
			Return([][]byte{blob.GetValue()}, nil).Once()

		s.task.plan.SegmentBinlogs = append(s.task.plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			CollectionID: 1,
			SegmentID:    segID,
			FieldBinlogs: lo.Values(fBinlogs),
			IsSorted:     true,
			Deltalogs: []*datapb.FieldBinlog{
				{Binlogs: []*datapb.Binlog{{LogPath: deltaPath}}},
			},
		})
	}
}

func (s *MixCompactionTaskStorageV1Suite) TestCompactSortedSegmentLackBinlog() {
	s.prepareCompactSortedSegmentLackBinlog()
	paramtable.Get().Save("dataNode.compaction.useMergeSort", "true")
	defer paramtable.Get().Reset("dataNode.compaction.useMergeSort")
	s.task.compactionParams = compaction.GenParams()

	result, err := s.task.Compact()
	s.NoError(err)
	s.NotNil(result)

	s.Equal(s.task.plan.GetPlanID(), result.GetPlanID())
	s.Equal(1, len(result.GetSegments()))
	s.True(result.GetSegments()[0].GetIsSorted())

	segment := result.GetSegments()[0]
	s.EqualValues(19531, segment.GetSegmentID())
	s.EqualValues(291, segment.GetNumOfRows())
	// s.EqualValues(len(s.task.plan.Schema.Fields), len(segment.InsertLogs))
	s.EqualValues(1, len(segment.Field2StatslogPaths))
	s.Empty(segment.Deltalogs)
}

func (s *MixCompactionTaskStorageV1Suite) prepareSplitMergeEntityExpired() {
	s.initSegBuffer(1, 3)
	collTTL := 864000 // 10 days
	s.task.currentTime = getMilvusBirthday().Add(time.Second * (time.Duration(collTTL) + 1))
	s.task.plan.CollectionTtl = int64(collTTL)
	alloc := allocator.NewLocalAllocator(888888, math.MaxInt64)

	kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
	s.Require().NoError(err)
	s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(paths []string) bool {
		left, right := lo.Difference(paths, lo.Keys(kvs))
		return len(left) == 0 && len(right) == 0
	})).RunAndReturn(
		func(ctx context.Context, paths []string) ([][]byte, error) {
			res := make([][]byte, 0, len(paths))
			for _, path := range paths {
				res = append(res, kvs[path])
			}
			return res, nil
		})
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

	s.task.collectionID = CollectionID
	s.task.partitionID = PartitionID
	s.task.maxRows = 1000

	s.task.plan.SegmentBinlogs[0].FieldBinlogs = lo.Values(fBinlogs)
}

func (s *MixCompactionTaskStorageV1Suite) TestSplitMergeEntityExpired() {
	s.prepareSplitMergeEntityExpired()

	err := s.task.preCompact()
	s.Require().NoError(err)

	compactionSegments, err := s.task.mergeSplit(s.task.ctx, allocator.NewLocalAllocator(9530, 19530))
	s.NoError(err)
	s.Equal(1, len(compactionSegments))
	s.EqualValues(0, compactionSegments[0].GetNumOfRows())
	s.EqualValues(19531, compactionSegments[0].GetSegmentID())
	s.Empty(compactionSegments[0].GetDeltalogs())
	s.Empty(compactionSegments[0].GetInsertLogs())
	s.Empty(compactionSegments[0].GetField2StatslogPaths())
}

func (s *MixCompactionTaskStorageV1Suite) TestMergeNoExpirationLackBinlog() {
	s.initSegBuffer(1, 4)
	deleteTs := tsoutil.ComposeTSByTime(getMilvusBirthday().Add(10 * time.Second))
	tests := []struct {
		description string
		deletions   map[int64]uint64
		expectedRes int
		leftNumRows int
	}{
		{"no deletion", nil, 1, 1},
		{"mismatch deletion", map[int64]uint64{int64(1): deleteTs}, 1, 1},
		{"deleted pk=4", map[int64]uint64{int64(4): deleteTs}, 1, 0},
	}

	alloc := allocator.NewLocalAllocator(888888, math.MaxInt64)
	addedFieldSet := typeutil.NewSet[int64]()
	for _, f := range s.meta.GetSchema().GetFields() {
		if !f.Nullable {
			continue
		}
		addedFieldSet.Insert(f.FieldID)
	}
	assert.NotEmpty(s.T(), addedFieldSet)

	kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
	for fid, binlog := range fBinlogs {
		if addedFieldSet.Contain(fid) {
			for _, k := range binlog.GetBinlogs() {
				delete(kvs, k.LogPath)
			}
			delete(fBinlogs, fid)
		}
	}
	s.Require().NoError(err)

	for _, test := range tests {
		s.Run(test.description, func() {
			if len(test.deletions) > 0 {
				blob, err := getInt64DeltaBlobs(
					s.segWriter.SegmentID,
					lo.Keys(test.deletions),
					lo.Values(test.deletions),
				)
				s.Require().NoError(err)
				s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{"foo"}).
					Return([][]byte{blob.GetValue()}, nil).Once()
				s.task.plan.SegmentBinlogs[0].Deltalogs = []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "foo",
							},
						},
					},
				}
			}

			s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(paths []string) bool {
				left, right := lo.Difference(paths, lo.Keys(kvs))
				return len(left) == 0 && len(right) == 0
			})).RunAndReturn(
				func(ctx context.Context, paths []string) ([][]byte, error) {
					res := make([][]byte, 0, len(paths))
					for _, path := range paths {
						res = append(res, kvs[path])
					}
					return res, nil
				})
			s.task.plan.SegmentBinlogs[0].FieldBinlogs = lo.Values(fBinlogs)

			s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

			s.task.collectionID = CollectionID
			s.task.partitionID = PartitionID
			s.task.maxRows = 1000

			err := s.task.preCompact()
			s.Require().NoError(err)

			res, err := s.task.mergeSplit(s.task.ctx, allocator.NewLocalAllocator(9530, 19530))
			s.NoError(err)
			s.EqualValues(test.expectedRes, len(res))
			s.EqualValues(test.leftNumRows, res[0].GetNumOfRows())
		})
	}
}

func (s *MixCompactionTaskStorageV1Suite) TestMergeNoExpiration() {
	s.initSegBuffer(1, 4)
	deleteTs := tsoutil.ComposeTSByTime(getMilvusBirthday().Add(10 * time.Second))
	tests := []struct {
		description string
		deletions   map[int64]uint64
		expectedRes int
		leftNumRows int
	}{
		{"no deletion", nil, 1, 1},
		{"mismatch deletion", map[int64]uint64{int64(1): deleteTs}, 1, 1},
		{"deleted pk=4", map[int64]uint64{int64(4): deleteTs}, 1, 0},
	}

	alloc := allocator.NewLocalAllocator(888888, math.MaxInt64)
	kvs, fBinlogs, err := s.segWriter.Serialize(alloc)
	s.Require().NoError(err)

	for _, test := range tests {
		s.Run(test.description, func() {
			if len(test.deletions) > 0 {
				blob, err := getInt64DeltaBlobs(
					s.segWriter.SegmentID,
					lo.Keys(test.deletions),
					lo.Values(test.deletions),
				)
				s.Require().NoError(err)
				s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{"foo"}).
					Return([][]byte{blob.GetValue()}, nil).Once()
				s.task.plan.SegmentBinlogs[0].Deltalogs = []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "foo",
							},
						},
					},
				}
			}

			s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.MatchedBy(func(paths []string) bool {
				left, right := lo.Difference(paths, lo.Keys(kvs))
				return len(left) == 0 && len(right) == 0
			})).RunAndReturn(
				func(ctx context.Context, paths []string) ([][]byte, error) {
					res := make([][]byte, 0, len(paths))
					for _, path := range paths {
						res = append(res, kvs[path])
					}
					return res, nil
				})
			s.task.plan.SegmentBinlogs[0].FieldBinlogs = lo.Values(fBinlogs)

			s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

			s.task.collectionID = CollectionID
			s.task.partitionID = PartitionID
			s.task.maxRows = 1000

			err := s.task.preCompact()
			s.NoError(err)

			res, err := s.task.mergeSplit(s.task.ctx, allocator.NewLocalAllocator(9530, 19530))
			s.NoError(err)
			s.EqualValues(test.expectedRes, len(res))
			s.EqualValues(test.leftNumRows, res[0].GetNumOfRows())
		})
	}
}

func (s *MixCompactionTaskStorageV1Suite) TestGetStorageConfig() {
	// Verify GetStorageConfig returns the storage config from compaction params
	storageConfig := s.task.GetStorageConfig()
	s.NotNil(storageConfig)
	s.Equal(s.task.compactionParams.StorageConfig, storageConfig)
}

func (s *MixCompactionTaskStorageV1Suite) TestGetBM25FieldIDs() {
	fieldIDs := GetBM25FieldIDs(&schemapb.CollectionSchema{
		Functions: []*schemapb.FunctionSchema{{}},
	})
	s.Equal(0, len(fieldIDs))

	fieldIDs = GetBM25FieldIDs(genCollectionSchemaWithBM25())
	s.Equal(1, len(fieldIDs))
}

func (s *MixCompactionTaskStorageV1Suite) TestMergeDeltalogsMultiSegment() {
	tests := []struct {
		segIDA  int64
		dataApk []int64
		dataAts []uint64

		segIDB  int64
		dataBpk []int64
		dataBts []uint64

		segIDC  int64
		dataCpk []int64
		dataCts []uint64

		expectedpk2ts map[int64]uint64
		description   string
	}{
		{
			segIDA: 0, dataApk: nil, dataAts: nil,
			segIDB: 100, dataBpk: []int64{1, 2, 3}, dataBts: []uint64{20000, 30000, 20005},
			segIDC: 200, dataCpk: []int64{4, 5, 6}, dataCts: []uint64{50000, 50001, 50002},
			expectedpk2ts: map[int64]uint64{
				1: 20000,
				2: 30000,
				3: 20005,
				4: 50000,
				5: 50001,
				6: 50002,
			},
			description: "2 segments",
		},
		{
			segIDA: 300, dataApk: []int64{10, 20}, dataAts: []uint64{20001, 40001},
			segIDB: 100, dataBpk: []int64{1, 2, 3}, dataBts: []uint64{20000, 30000, 20005},
			segIDC: 200, dataCpk: []int64{4, 5, 6}, dataCts: []uint64{50000, 50001, 50002},
			expectedpk2ts: map[int64]uint64{
				10: 20001,
				20: 40001,
				1:  20000,
				2:  30000,
				3:  20005,
				4:  50000,
				5:  50001,
				6:  50002,
			},
			description: "3 segments",
		},
	}

	for _, test := range tests {
		s.Run(test.description, func() {
			pks := make([]int64, 0)
			tss := make([]uint64, 0)
			if test.dataApk != nil {
				pks = append(pks, test.dataApk...)
				tss = append(tss, test.dataAts...)
			}
			if test.dataBpk != nil {
				pks = append(pks, test.dataBpk...)
				tss = append(tss, test.dataBts...)
			}
			if test.dataCpk != nil {
				pks = append(pks, test.dataCpk...)
				tss = append(tss, test.dataCts...)
			}
			blob, err := getInt64DeltaBlobs(test.segIDA, pks, tss)
			s.Require().NoError(err)

			mockBinlogIO := mock_util.NewMockBinlogIO(s.T())
			mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).
				Return([][]byte{blob.GetValue()}, nil)

			pkField, err := typeutil.GetPrimaryFieldSchema(s.task.plan.GetSchema())
			s.Require().NoError(err)
			got, err := compaction.ComposeDeleteFromDeltalogsV1(s.task.ctx, pkField.DataType,
				[]*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{LogPath: "random"},
						},
					},
				},
				storage.WithDownloader(mockBinlogIO.Download),
				storage.WithStorageConfig(s.task.compactionParams.StorageConfig))
			s.NoError(err)
			s.Equal(len(got), len(test.expectedpk2ts))

			for gotKT, gotV := range got {
				gotK, ok := gotKT.(int64)
				s.Require().True(ok)

				s.EqualValues(test.expectedpk2ts[gotK], gotV)
			}
		})
	}
}

func (s *MixCompactionTaskStorageV1Suite) TestMergeDeltalogsOneSegment() {
	blob, err := getInt64DeltaBlobs(
		100,
		[]int64{1, 2, 3, 4, 5, 1, 2},
		[]uint64{20000, 20001, 20002, 30000, 50000, 50000, 10000},
	)
	s.Require().NoError(err)

	expectedMap := map[int64]uint64{1: 50000, 2: 20001, 3: 20002, 4: 30000, 5: 50000}

	s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{"a"}).
		Return([][]byte{blob.GetValue()}, nil).Once()
	s.mockBinlogIO.EXPECT().Download(mock.Anything, []string{"mock_error"}).
		Return(nil, errors.New("mock_error")).Once()

	pkField, err := typeutil.GetPrimaryFieldSchema(s.task.plan.GetSchema())
	s.Require().NoError(err)
	got, err := compaction.ComposeDeleteFromDeltalogsV1(s.task.ctx, pkField.DataType,
		[]*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{LogPath: "mock_error"},
				},
			},
		},
		storage.WithDownloader(s.mockBinlogIO.Download),
		storage.WithStorageConfig(s.task.compactionParams.StorageConfig))
	s.Error(err)
	s.Nil(got)

	got, err = compaction.ComposeDeleteFromDeltalogsV1(s.task.ctx, pkField.DataType,
		[]*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{LogPath: "a"},
				},
			},
		},
		storage.WithDownloader(s.mockBinlogIO.Download),
		storage.WithStorageConfig(s.task.compactionParams.StorageConfig))
	s.NoError(err)
	s.NotNil(got)
	s.Equal(len(expectedMap), len(got))

	for gotKT, gotV := range got {
		gotK, ok := gotKT.(int64)
		s.Require().True(ok)

		s.EqualValues(expectedMap[gotK], gotV)
	}
}

func (s *MixCompactionTaskStorageV1Suite) TestCompactFail() {
	s.Run("mock ctx done", func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		s.task.ctx = ctx
		s.task.cancel = cancel
		_, err := s.task.Compact()
		s.Error(err)
		s.ErrorIs(err, context.Canceled)
	})

	s.Run("Test compact invalid empty segment binlogs", func() {
		s.task.plan.SegmentBinlogs = nil

		_, err := s.task.Compact()
		s.Error(err)
	})

	s.Run("Test compact failed maxSize zero", func() {
		s.task.plan.MaxSize = 0
		_, err := s.task.Compact()
		s.Error(err)
	})
}

func getRow(magic int64, ts int64) map[int64]interface{} {
	if ts == 0 {
		ts = int64(tsoutil.ComposeTSByTime(getMilvusBirthday()))
	}
	return map[int64]interface{}{
		common.RowIDField:      magic,
		common.TimeStampField:  ts, // should be int64 here
		BoolField:              true,
		Int8Field:              int8(magic),
		Int16Field:             int16(magic),
		Int32Field:             int32(magic),
		Int64Field:             magic,
		FloatField:             float32(magic),
		DoubleField:            float64(magic),
		StringField:            "str",
		VarCharField:           "varchar",
		BinaryVectorField:      []byte{0},
		FloatVectorField:       []float32{4, 5, 6, 7},
		Float16VectorField:     []byte{0, 0, 0, 0, 255, 255, 255, 255},
		BFloat16VectorField:    []byte{0, 0, 0, 0, 255, 255, 255, 255},
		SparseFloatVectorField: typeutil.CreateSparseFloatRow([]uint32{0, 1, 2}, []float32{4, 5, 6}),
		ArrayField: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_IntData{
				IntData: &schemapb.IntArray{Data: []int32{1, 2, 3}},
			},
		},
		JSONField:                    []byte(`{"batch":ok}`),
		BoolFieldWithDefaultValue:    nil,
		Int8FieldWithDefaultValue:    nil,
		Int16FieldWithDefaultValue:   nil,
		Int32FieldWithDefaultValue:   nil,
		Int64FieldWithDefaultValue:   nil,
		FloatFieldWithDefaultValue:   nil,
		DoubleFieldWithDefaultValue:  nil,
		StringFieldWithDefaultValue:  nil,
		VarCharFieldWithDefaultValue: nil,
	}
}

func (s *MixCompactionTaskStorageV1Suite) initMultiRowsSegBuffer(magic, numRows, step int64) {
	segWriter, err := testutil.NewSegmentWriter(s.meta.GetSchema(), 65535, compactionBatchSize, magic, PartitionID, CollectionID, []int64{})
	s.Require().NoError(err)

	for i := int64(0); i < numRows; i++ {
		v := storage.Value{
			PK:        storage.NewInt64PrimaryKey(magic + i*step),
			Timestamp: int64(tsoutil.ComposeTSByTime(getMilvusBirthday())),
			Value:     getRow(magic+i*step, 0),
		}
		err = segWriter.Write(&v)
		s.Require().NoError(err)
	}

	s.segWriter = segWriter
}

func (s *MixCompactionTaskStorageV1Suite) initSegBufferWithBM25(magic int64) {
	segWriter, err := testutil.NewSegmentWriter(s.meta.GetSchema(), 100, compactionBatchSize, magic, PartitionID, CollectionID, []int64{102})
	s.Require().NoError(err)

	v := storage.Value{
		PK:        storage.NewInt64PrimaryKey(magic),
		Timestamp: int64(tsoutil.ComposeTSByTime(getMilvusBirthday())),
		Value:     genRowWithBM25(magic),
	}
	err = segWriter.Write(&v)
	s.Require().NoError(err)
	s.segWriter = segWriter
}

func (s *MixCompactionTaskStorageV1Suite) initSegBuffer(size int, seed int64) {
	segWriter, err := testutil.NewSegmentWriter(s.meta.GetSchema(), 100, compactionBatchSize, seed, PartitionID, CollectionID, []int64{})
	s.Require().NoError(err)

	for i := 0; i < size; i++ {
		v := storage.Value{
			PK:        storage.NewInt64PrimaryKey(seed),
			Timestamp: int64(tsoutil.ComposeTSByTime(getMilvusBirthday())),
			Value:     getRow(seed, int64(tsoutil.ComposeTSByTime(getMilvusBirthday()))),
		}
		err = segWriter.Write(&v)
		s.Require().NoError(err)
	}
	s.segWriter = segWriter
}

const (
	CollectionID                 = 1
	PartitionID                  = 1
	SegmentID                    = 1
	BoolField                    = 100
	Int8Field                    = 101
	Int16Field                   = 102
	Int32Field                   = 103
	Int64Field                   = 104
	FloatField                   = 105
	DoubleField                  = 106
	StringField                  = 107
	BinaryVectorField            = 108
	FloatVectorField             = 109
	ArrayField                   = 110
	JSONField                    = 111
	Float16VectorField           = 112
	BFloat16VectorField          = 113
	SparseFloatVectorField       = 114
	VarCharField                 = 115
	BoolFieldWithDefaultValue    = 116
	Int8FieldWithDefaultValue    = 117
	Int16FieldWithDefaultValue   = 118
	Int32FieldWithDefaultValue   = 119
	Int64FieldWithDefaultValue   = 120
	FloatFieldWithDefaultValue   = 121
	DoubleFieldWithDefaultValue  = 122
	StringFieldWithDefaultValue  = 123
	VarCharFieldWithDefaultValue = 124
)

func getInt64DeltaBlobs(segID int64, pks []int64, tss []uint64) (*storage.Blob, error) {
	primaryKeys := make([]storage.PrimaryKey, len(pks))
	for index, v := range pks {
		primaryKeys[index] = storage.NewInt64PrimaryKey(v)
	}
	deltaData := storage.NewDeleteData(primaryKeys, tss)

	dCodec := storage.NewDeleteCodec()
	blob, err := dCodec.Serialize(1, 10, segID, deltaData)
	return blob, err
}

func genTestCollectionMetaWithBM25() *etcdpb.CollectionMeta {
	return &etcdpb.CollectionMeta{
		ID:            CollectionID,
		PartitionTags: []string{"partition_0", "partition_1"},
		Schema:        genCollectionSchemaWithBM25(),
	}
}

func genTestCollectionMeta() *etcdpb.CollectionMeta {
	return &etcdpb.CollectionMeta{
		ID:            CollectionID,
		PartitionTags: []string{"partition_0", "partition_1"},
		Schema: &schemapb.CollectionSchema{
			Name:        "schema",
			Description: "schema",
			AutoID:      true,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  common.RowIDField,
					Name:     "row_id",
					DataType: schemapb.DataType_Int64,
				},
				{
					FieldID:  common.TimeStampField,
					Name:     "Timestamp",
					DataType: schemapb.DataType_Int64,
				},
				{
					FieldID:  BoolField,
					Name:     "field_bool",
					DataType: schemapb.DataType_Bool,
				},
				{
					FieldID:  Int8Field,
					Name:     "field_int8",
					DataType: schemapb.DataType_Int8,
				},
				{
					FieldID:  Int16Field,
					Name:     "field_int16",
					DataType: schemapb.DataType_Int16,
				},
				{
					FieldID:  Int32Field,
					Name:     "field_int32",
					DataType: schemapb.DataType_Int32,
				},
				{
					FieldID:      Int64Field,
					Name:         "field_int64",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
				{
					FieldID:  FloatField,
					Name:     "field_float",
					DataType: schemapb.DataType_Float,
				},
				{
					FieldID:  DoubleField,
					Name:     "field_double",
					DataType: schemapb.DataType_Double,
				},
				{
					FieldID:  StringField,
					Name:     "field_string",
					DataType: schemapb.DataType_String,
					Nullable: true,
				},
				{
					FieldID:  VarCharField,
					Name:     "field_varchar",
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.MaxLengthKey,
							Value: "128",
						},
					},
				},
				{
					FieldID:     ArrayField,
					Name:        "field_int32_array",
					Description: "int32 array",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int32,
				},
				{
					FieldID:     JSONField,
					Name:        "field_json",
					Description: "json",
					DataType:    schemapb.DataType_JSON,
				},
				{
					FieldID:  BoolFieldWithDefaultValue,
					Name:     "field_bool_with_default_value",
					DataType: schemapb.DataType_Bool,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_BoolData{
							BoolData: true,
						},
					},
				},
				{
					FieldID:  Int8FieldWithDefaultValue,
					Name:     "field_int8_with_default_value",
					DataType: schemapb.DataType_Int8,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_IntData{
							IntData: 10,
						},
					},
				},
				{
					FieldID:  Int16FieldWithDefaultValue,
					Name:     "field_int16_with_default_value",
					DataType: schemapb.DataType_Int16,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_IntData{
							IntData: 10,
						},
					},
				},
				{
					FieldID:  Int32FieldWithDefaultValue,
					Name:     "field_int32_with_default_value",
					DataType: schemapb.DataType_Int32,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_IntData{
							IntData: 10,
						},
					},
				},
				{
					FieldID:  Int64FieldWithDefaultValue,
					Name:     "field_int64_with_default_value",
					DataType: schemapb.DataType_Int64,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_LongData{
							LongData: 10,
						},
					},
				},
				{
					FieldID:  FloatFieldWithDefaultValue,
					Name:     "field_float_with_default_value",
					DataType: schemapb.DataType_Float,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_FloatData{
							FloatData: 10,
						},
					},
				},
				{
					FieldID:  DoubleFieldWithDefaultValue,
					Name:     "field_double_with_default_value",
					DataType: schemapb.DataType_Double,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_DoubleData{
							DoubleData: 10,
						},
					},
				},
				{
					FieldID:  StringFieldWithDefaultValue,
					Name:     "field_string_with_default_value",
					DataType: schemapb.DataType_String,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_StringData{
							StringData: "a",
						},
					},
				},
				{
					FieldID:  VarCharFieldWithDefaultValue,
					Name:     "field_varchar_with_default_value",
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.MaxLengthKey,
							Value: "128",
						},
					},
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_StringData{
							StringData: "a",
						},
					},
				},
				{
					FieldID:     BinaryVectorField,
					Name:        "field_binary_vector",
					Description: "binary_vector",
					DataType:    schemapb.DataType_BinaryVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "8",
						},
					},
				},
				{
					FieldID:     FloatVectorField,
					Name:        "field_float_vector",
					Description: "float_vector",
					DataType:    schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "4",
						},
					},
				},
				{
					FieldID:     Float16VectorField,
					Name:        "field_float16_vector",
					Description: "float16_vector",
					DataType:    schemapb.DataType_Float16Vector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "4",
						},
					},
				},
				{
					FieldID:     BFloat16VectorField,
					Name:        "field_bfloat16_vector",
					Description: "bfloat16_vector",
					DataType:    schemapb.DataType_BFloat16Vector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "4",
						},
					},
				},
				{
					FieldID:     SparseFloatVectorField,
					Name:        "field_sparse_float_vector",
					Description: "sparse_float_vector",
					DataType:    schemapb.DataType_SparseFloatVector,
					TypeParams:  []*commonpb.KeyValuePair{},
				},
			},
		},
	}
}

func TestMixCompactionDeferredBloomFilterSelection(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
	const key = "dataNode.compaction.enableDeferredBloomFilter"
	defer paramtable.Get().Reset(key)
	for _, tc := range []struct {
		name      string
		enabled   string
		inputSize int64
		outputs   int64
		want      bool
	}{
		{name: "default multi output", inputSize: 1001, outputs: 2, want: true},
		{name: "disabled multi output", enabled: "false", inputSize: 1001, outputs: 2},
		{name: "enabled unknown output", enabled: "true", want: true},
		{name: "below segment boundary", enabled: "true", inputSize: 999, outputs: 1, want: true},
		{name: "at segment boundary", enabled: "true", inputSize: 1000, outputs: 1, want: true},
		{name: "above segment boundary", enabled: "true", inputSize: 1001, outputs: 2, want: true},
		{name: "at second boundary", enabled: "true", inputSize: 2000, outputs: 2, want: true},
		{name: "above second boundary", enabled: "true", inputSize: 2001, outputs: 3, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.enabled == "" {
				paramtable.Get().Reset(key)
			} else {
				assert.NoError(t, paramtable.Get().Save(key, tc.enabled))
			}
			params := compaction.GenParams()
			assert.NoError(t, paramtable.Get().Save(key, fmt.Sprint(!params.EnableDeferredBloomFilter)))
			config := storage.DefaultPkStatsConfig(1000)
			var configReads, optionCalls int
			configPatch := mockey.Mock(storage.DefaultPkStatsConfig).To(func(rows int64) storage.PkStatsConfig {
				configReads++
				assert.EqualValues(t, 1000, rows)
				return config
			}).Build()
			defer configPatch.UnPatch()
			var got storage.PkStatsConfig
			patch := mockey.Mock(storage.WithPkStatsConfig).To(func(config storage.PkStatsConfig) storage.RwOption {
				optionCalls++
				got = config
				return nil
			}).Build()
			defer patch.UnPatch()
			task := &mixCompactionTask{
				ctx:              context.Background(),
				compactionParams: params,
				plan: &datapb.CompactionPlan{
					MaxSize: 1000,
					Schema:  &schemapb.CollectionSchema{},
					SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
						FieldBinlogs: []*datapb.FieldBinlog{{
							Binlogs: []*datapb.Binlog{{MemorySize: tc.inputSize, EntriesNum: 1000}},
						}},
					}},
				},
			}
			assert.NoError(t, task.preCompact())
			assert.Equal(t, tc.outputs, task.estimatedOutputSegmentCount)
			task.buildWriterOptions(context.Background())
			if tc.want {
				assert.Equal(t, 1, configReads)
				assert.Equal(t, 1, optionCalls)
				config.UseDeferredBloomFilter = true
				assert.Equal(t, config, got)
			} else {
				assert.Zero(t, configReads, "eager path must not read PK configuration while building options")
				assert.Zero(t, optionCalls, "eager path must use the writer's default PK configuration")
			}
		})
	}
}

// Build the plan while DataCoord has deferred sizing disabled, then enable it
// locally before DataNode executes the plan.
func setupPlanWithDeferredBloomFilterDisabled(t *testing.T, setup func()) {
	t.Helper()
	pt := paramtable.Get()
	key := pt.DataNodeCfg.EnableDeferredBloomFilter.Key
	require.NoError(t, pt.Save(key, "false"))
	t.Cleanup(func() { pt.Reset(key) })
	setup()
	require.NoError(t, pt.Save(key, "true"))
}

func expectPkStatsCollector(t *testing.T, rows int64, enabled bool) {
	t.Helper()
	var want *storage.PkStatsConfig
	if enabled {
		config := storage.DefaultPkStatsConfig(rows)
		config.UseDeferredBloomFilter = true
		want = &config
	}
	var original func(int64, *schemapb.CollectionSchema, int64, *storage.PkStatsConfig) (*storage.PkStatsCollector, error)
	patch := mockey.Mock(storage.NewPkStatsCollector).To(func(id int64, schema *schemapb.CollectionSchema, capacity int64, config *storage.PkStatsConfig) (*storage.PkStatsCollector, error) {
		assert.Equal(t, want, config)
		return original(id, schema, capacity, config)
	}).Origin(&original).Build()
	t.Cleanup(func() {
		assert.Equal(t, 1, patch.Times())
		patch.UnPatch()
	})
}

func makeTTLFilterTestSchema(includeDroppedField bool) *schemapb.CollectionSchema {
	fields := []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: "row_id", DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, IsClusteringKey: true},
		{FieldID: 101, Name: "expire_at", DataType: schemapb.DataType_Timestamptz},
		{
			FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
		},
	}
	if includeDroppedField {
		fields = append(fields, &schemapb.FieldSchema{FieldID: 103, Name: "dropped", DataType: schemapb.DataType_Int64})
	}
	return &schemapb.CollectionSchema{
		Name:   "ttl_filter_test",
		Fields: fields,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: "expire_at"},
		},
	}
}

// writeTTLFilterTestV3Segment writes a 4-row StorageV3 segment with a real V3
// manifest deltalog covering:
//   - pkBase+0: expired by relative CollectionTtl only
//   - pkBase+1: expired by CollectionTTLFieldKey only
//   - pkBase+2: alive under both TTL checks
//   - pkBase+3: expired by both AND deleted by the manifest deltalog
func writeTTLFilterTestV3Segment(
	t *testing.T,
	compParams compaction.Params,
	segID, pkBase int64,
	now time.Time,
	isSorted bool,
	includeDroppedField bool,
) *datapb.CompactionSegmentBinlogs {
	t.Helper()
	ctx := context.Background()
	schema := makeTTLFilterTestSchema(includeDroppedField)
	segIDAlloc := allocator.NewLocalAllocator(segID, segID+100)
	logIDAlloc := allocator.NewLocalAllocator(segID*100, segID*100+500)
	compAlloc := NewCompactionAllocator(segIDAlloc, logIDAlloc)

	mockIO := mock_util.NewMockBinlogIO(t)
	mockIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

	writer, err := NewMultiSegmentWriter(
		ctx,
		mockIO,
		compAlloc,
		64*1024*1024,
		schema,
		compParams,
		100,
		PartitionID,
		CollectionID,
		"ch-ttl-test",
		compactionBatchSize,
		storage.WithStorageConfig(compParams.StorageConfig),
		storage.WithUseLoonFFI(true),
		storage.WithVersion(storage.StorageV3),
	)
	require.NoError(t, err)

	expiredTS := int64(tsoutil.ComposeTSByTime(now.Add(-2 * time.Hour)))
	freshTS := int64(tsoutil.ComposeTSByTime(now.Add(-5 * time.Minute)))
	expiredField := now.Add(-1 * time.Hour).UnixMicro()
	freshField := now.Add(2 * time.Hour).UnixMicro()

	rows := []struct {
		pk       int64
		ts       int64
		expireAt int64
	}{
		{pk: pkBase + 0, ts: expiredTS, expireAt: freshField},
		{pk: pkBase + 1, ts: freshTS, expireAt: expiredField},
		{pk: pkBase + 2, ts: freshTS, expireAt: freshField},
		{pk: pkBase + 3, ts: expiredTS, expireAt: expiredField},
	}
	for i, row := range rows {
		val := map[int64]interface{}{
			common.RowIDField:     pkBase + int64(i),
			common.TimeStampField: row.ts,
			100:                   row.pk,
			101:                   row.expireAt,
			102:                   []float32{1, 2, 3, 4},
		}
		if includeDroppedField {
			val[103] = int64(i)
		}
		require.NoError(t, writer.WriteValue(&storage.Value{
			PK:        storage.NewInt64PrimaryKey(row.pk),
			Timestamp: row.ts,
			Value:     val,
		}))
	}
	require.NoError(t, writer.Close())
	segs := writer.GetCompactionSegments()
	require.Len(t, segs, 1)

	// Write a real StorageV3 deltalog deleting pkBase+3 and register it in the manifest.
	deltaLogID := segID*100 + 99
	deltaPath := path.Join(compParams.StorageConfig.GetRootPath(), common.SegmentDeltaLogPath,
		fmt.Sprintf("%d/%d/%d/%d", CollectionID, PartitionID, segs[0].GetSegmentID(), deltaLogID))
	deltaArrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "pk", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "ts", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	rb := array.NewRecordBuilder(memory.DefaultAllocator, deltaArrowSchema)
	defer rb.Release()
	rb.Field(0).(*array.Int64Builder).Append(pkBase + 3)
	rb.Field(1).(*array.Int64Builder).Append(int64(tsoutil.ComposeTSByTime(now)))
	deltaRec := storage.NewSimpleArrowRecord(rb.NewRecord(), map[int64]int{0: 0, 1: 1})
	defer deltaRec.Release()

	dw, err := storage.NewDeltalogWriter(ctx, CollectionID, PartitionID, segs[0].GetSegmentID(), deltaLogID, schemapb.DataType_Int64, deltaPath,
		storage.WithVersion(storage.StorageV2),
		storage.WithStorageConfig(compParams.StorageConfig))
	require.NoError(t, err)
	require.NoError(t, dw.Write(deltaRec))
	require.NoError(t, dw.Close())

	manifestWithDelta, err := packed.AddDeltaLogsToManifest(segs[0].GetManifest(), compParams.StorageConfig, []packed.DeltaLogEntry{
		{Path: deltaPath, NumEntries: 1},
	})
	require.NoError(t, err)

	return &datapb.CompactionSegmentBinlogs{
		CollectionID:   CollectionID,
		PartitionID:    PartitionID,
		SegmentID:      segs[0].GetSegmentID(),
		InsertChannel:  "ch-ttl-test",
		FieldBinlogs:   segs[0].GetInsertLogs(),
		StorageVersion: storage.StorageV3,
		Manifest:       manifestWithDelta,
		IsSorted:       isSorted,
	}
}

func TestMixCompaction_DisableTTLFilter(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())
	for _, tc := range []struct {
		name         string
		useMergeSort bool
		numSegments  int
	}{
		{name: "mergeSplit", useMergeSort: false, numSegments: 1},
		{name: "mergeSort", useMergeSort: true, numSegments: 2},
	} {
		for _, disableTTL := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/disableTTL=%t", tc.name, disableTTL), func(t *testing.T) {
				rootDir := t.TempDir()
				paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, "local")
				paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
				paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, rootDir)
				initcore.CleanArrowFileSystem()
				initcore.InitLocalArrowFileSystem(rootDir)
				t.Cleanup(func() {
					initcore.CleanArrowFileSystem()
					paramtable.Get().Reset(paramtable.Get().CommonCfg.StorageType.Key)
					paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
					paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
				})

				now := time.Now()
				schema := makeTTLFilterTestSchema(false)
				paramsJSON, err := compaction.GenerateJSONParams(schema)
				require.NoError(t, err)
				compParams, err := compaction.ParseParamsFromJSON(paramsJSON)
				require.NoError(t, err)
				compParams.StorageVersion = storage.StorageV3
				compParams.UseLoonFFI = true
				compParams.UseMergeSort = tc.useMergeSort

				mockIO := mock_util.NewMockBinlogIO(t)
				mockIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

				segBinlogs := make([]*datapb.CompactionSegmentBinlogs, 0, tc.numSegments)
				for i := 0; i < tc.numSegments; i++ {
					segID := int64(1000 + i)
					pkBase := int64(100 * (i + 1))
					seg := writeTTLFilterTestV3Segment(t, compParams, segID, pkBase, now, tc.useMergeSort, false)
					segBinlogs = append(segBinlogs, seg)
				}

				plan := &datapb.CompactionPlan{
					PlanID:                 901,
					Type:                   datapb.CompactionType_MixCompaction,
					Channel:                "ch-ttl-test",
					CollectionTtl:          int64(time.Hour),
					DisableTtlFilter:       disableTTL,
					Schema:                 schema,
					SegmentBinlogs:         segBinlogs,
					MaxSize:                64 * 1024 * 1024,
					TotalRows:              int64(4 * tc.numSegments),
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 50000, End: 50100},
					PreAllocatedLogIDs:     &datapb.IDRange{Begin: 60000, End: 61000},
					JsonParams:             paramsJSON,
				}
				task := NewMixCompactionTask(context.Background(), mockIO, nil, plan, compParams, []int64{100})
				task.currentTime = now

				res, err := task.Compact()
				require.NoError(t, err)
				require.Len(t, res.GetSegments(), 1)
				if disableTTL {
					assert.EqualValues(t, 3*tc.numSegments, res.GetSegments()[0].GetNumOfRows(),
						"DisableTtlFilter=true must retain both relative-TTL and TTL-field expired rows while filtering deletes")
				} else {
					assert.EqualValues(t, 1*tc.numSegments, res.GetSegments()[0].GetNumOfRows(),
						"DisableTtlFilter=false must filter relative-TTL, TTL-field, and deleted rows")
				}
			})
		}
	}
}
