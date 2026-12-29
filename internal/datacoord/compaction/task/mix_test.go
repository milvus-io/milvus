package task

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMixCompactionTaskSuite(t *testing.T) {
	suite.Run(t, new(MixCompactionTaskSuite))
}

type MixCompactionTaskSuite struct {
	suite.Suite

	mockMeta           *MockCompactionMeta
	mockCatalog        *mocks.GenericCatalog
	compactionTaskMeta *CompactionTaskMeta
}

func (s *MixCompactionTaskSuite) SetupTest() {
	s.mockMeta = newTestCompactionMeta(s.T())
	s.mockCatalog = mocks.NewGenericCatalog(s.T())
	s.compactionTaskMeta = NewCompactionTaskMetaOverCatalog(s.mockCatalog)
}

func (s *MixCompactionTaskSuite) TestProcessRefreshPlan_NormalMix() {
	channel := "Ch-1"
	binLogs := []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 3)}
	s.mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, segID int64) *meta.SegmentInfo {
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            segID,
			Level:         datapb.SegmentLevel_L1,
			InsertChannel: channel,
			State:         commonpb.SegmentState_Flushed,
			Binlogs:       binLogs,
			Stats:         &datapb.Statistics{InsertBinlogSize: 32 << 20},
		}}
	}).Times(2)
	task := NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:         1,
		MaxSize:        1 << 30,
		TriggerID:      19530,
		CollectionID:   1,
		PartitionID:    10,
		Type:           datapb.CompactionType_MixCompaction,
		NodeID:         1,
		State:          datapb.CompactionTaskState_executing,
		InputSegments:  []int64{200, 201},
		ResultSegments: []int64{100, 200},
		Schema:         &schemapb.CollectionSchema{Version: 1},
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())
	alloc := allocator.NewMockAllocator(s.T())
	alloc.EXPECT().AllocN(mock.Anything).Return(100, 200, nil)
	task.Allocator = alloc
	plan, err := task.BuildCompactionRequest()
	s.Require().NoError(err)

	s.EqualValues(1<<30, plan.GetMaxSize())
	s.EqualValues(64<<20, plan.GetReadBasisBytes())
	s.Equal(2, len(plan.GetSegmentBinlogs()))
	segIDs := lo.Map(plan.GetSegmentBinlogs(), func(b *datapb.CompactionSegmentBinlogs, _ int) int64 {
		return b.GetSegmentID()
	})
	s.ElementsMatch([]int64{200, 201}, segIDs)
}

func (s *MixCompactionTaskSuite) TestManifestCompactionInput() {
	logs := []*datapb.FieldBinlog{{FieldID: 101, ChildFields: []int64{101}, Binlogs: []*datapb.Binlog{
		{MemorySize: 64, LogID: 301, TimestampFrom: 90, TimestampTo: 100, EntriesNum: 4},
	}}}
	schema := &schemapb.CollectionSchema{}
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 101, CollectionID: 1, PartitionID: 2, CommitTimestamp: 1234, IsSorted: true,
		StorageVersion: storage.StorageV3, ManifestPath: storagev2.MarshalManifestPath("files/insert_log/1/2/101", 3),
		Binlogs: logs, Deltalogs: logs, Statslogs: logs, Stats: storage.BuildStatsFromFieldBinlogs(logs, logs, nil, logs),
	}}
	input := compactionInput(segment.ID, segment, schema)
	s.Equal(segment.ManifestPath, input.GetManifest())
	s.Equal(segment.CommitTimestamp, input.GetCommitTimestamp())
	s.True(input.GetIsSorted())
	s.Empty(input.GetFieldBinlogs())
	s.Empty(input.GetDeltalogs())
	s.Empty(input.GetField2StatslogPaths())
	s.NotEmpty(segment.GetBinlogs())
	s.EqualValues(192, getCompactedSegmentSize(&datapb.CompactionSegment{
		StorageVersion: storage.StorageV3, Manifest: segment.ManifestPath, Stats: segment.Stats,
	}))

	checkLegacy := func() {
		input := compactionInput(segment.ID, segment, schema)
		s.NotEmpty(input.GetFieldBinlogs())
		s.NotEmpty(input.GetDeltalogs())
		s.NotEmpty(input.GetField2StatslogPaths())
	}
	segment.IsImporting = true
	checkLegacy()
	segment.IsImporting = false
	segment.Stats.DeltaBinlogCount = 0
	checkLegacy()
	segment.Stats.DeltaBinlogCount = 1
	segment.ManifestPath = storagev2.MarshalManifestPath("files/insert_log/1/2/101", 0)
	checkLegacy()
	segment.StorageVersion, segment.ManifestPath = storage.StorageV2, ""
	checkLegacy()
	s.EqualValues(192, getCompactedSegmentSize(&datapb.CompactionSegment{
		StorageVersion: storage.StorageV2, InsertLogs: logs, Field2StatslogPaths: logs, Deltalogs: logs,
	}))
}

func (s *MixCompactionTaskSuite) TestBuildCompactionRequestPKPolicy() {
	cfg := paramtable.Get()
	key := &cfg.DataCoordCfg.SegmentPKReadyPolicy
	previous := key.SwapTempValue("auto")
	s.T().Cleanup(func() { key.SwapTempValue(previous) })
	// Distinct factors make the admission decision observable for one input.
	factor := &cfg.DataCoordCfg.TaskResourceMergeSortMemoryFactor
	oldFactor := factor.SwapTempValue("3")
	s.T().Cleanup(func() { factor.SwapTempValue(oldFactor) })
	for _, tc := range []struct {
		policy           string
		namespace, merge bool
	}{
		{"auto", false, false},
		{"either", false, false},
		{"pk_indexed", false, false},
		{"sorted", false, true},
		{"none", false, true},
		{"pk_indexed", true, true},
	} {
		s.Run(tc.policy+"/namespace="+strconv.FormatBool(tc.namespace), func() {
			key.SwapTempValue(tc.policy)
			mt := NewMockCompactionMeta(s.T())
			mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 200, State: commonpb.SegmentState_Flushed, IsSorted: true, StorageVersion: 2,
				Binlogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 1)},
				Stats:   &datapb.Statistics{InsertBinlogSize: 128 * mib},
			})).Twice()
			alloc := allocator.NewMockAllocator(s.T())
			alloc.EXPECT().AllocN(mock.Anything).Return(int64(100), int64(200), nil).Once()
			task := NewMixCompactionTask(&datapb.CompactionTask{
				PlanID: 1, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{200},
				Schema: &schemapb.CollectionSchema{EnableNamespace: tc.namespace, Fields: []*schemapb.FieldSchema{
					{FieldID: 101, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				}},
			}, alloc, mt, nil, index.NewTestVersionManager())
			resource := task.GetTaskResource()
			wantMemory := 2 * 128 * mib
			if tc.merge {
				wantMemory = 3 * 128 * mib
			}
			s.Equal(wantMemory, resource.Memory)
			// A config change after admission must not increase the priced reader count.
			key.SwapTempValue("sorted")
			plan, err := task.BuildCompactionRequest()
			s.Require().NoError(err)
			params, err := compaction.ParseParamsFromJSON(plan.GetJsonParams())
			s.Require().NoError(err)
			s.Equal(128*mib, plan.GetReadBasisBytes())
			s.True(plan.GetSegmentBinlogs()[0].GetIsSorted())
			s.Equal(tc.merge, compaction.CanMergeSort(plan, params))
		})
	}
}

func (s *MixCompactionTaskSuite) TestBuildCompactionRequest_DeferredBloomFilter() {
	pt := paramtable.Get()
	key := pt.DataNodeCfg.EnableDeferredBloomFilter.Key
	original := pt.DataNodeCfg.EnableDeferredBloomFilter.GetValue()
	s.T().Cleanup(func() { s.Require().NoError(pt.Save(key, original)) })
	for _, enabled := range []bool{false, true} {
		s.Run(strconv.FormatBool(enabled), func() {
			s.Require().NoError(pt.Save(key, strconv.FormatBool(enabled)))
			mt := NewMockCompactionMeta(s.T())
			mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(&meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:      200,
					State:   commonpb.SegmentState_Flushed,
					Binlogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 1)},
				},
			}).Once()
			task := NewMixCompactionTask(&datapb.CompactionTask{
				PlanID:        1,
				Type:          datapb.CompactionType_MixCompaction,
				InputSegments: []int64{200},
				Schema:        &schemapb.CollectionSchema{Version: 1},
			}, nil, mt, nil, index.NewTestVersionManager())
			alloc := allocator.NewMockAllocator(s.T())
			alloc.EXPECT().AllocN(mock.Anything).Return(int64(100), int64(200), nil).Once()
			task.Allocator = alloc

			plan, err := task.BuildCompactionRequest()
			s.Require().NoError(err)
			s.Require().NotEmpty(plan.GetJsonParams())
			// Simulate a DataNode with the opposite local setting. Decode the
			// actual plan using the same parser as the DataNode RPC handler.
			s.Require().NoError(pt.Save(key, strconv.FormatBool(!enabled)))
			params, err := compaction.ParseParamsFromJSON(plan.GetJsonParams())
			s.Require().NoError(err)
			s.Equal(enabled, params.EnableDeferredBloomFilter)
		})
	}
}

func (s *MixCompactionTaskSuite) TestBuildCompactionRequest_MixFileResources() {
	channel := "Ch-1"
	binLogs := []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 3)}
	expectedResources := []*internalpb.FileResourceInfo{
		{Id: 7, Name: "dict", Path: "dict.jieba"},
	}

	for _, testCase := range []struct {
		name              string
		mode              string
		expectResources   bool
		expectResourceGet bool
	}{
		{name: "ref", mode: "ref", expectResources: true, expectResourceGet: true},
		{name: "sync", mode: "sync", expectResources: false, expectResourceGet: false},
	} {
		s.Run(testCase.name, func() {
			paramtable.Get().Save(Params.CommonCfg.DNFileResourceMode.Key, testCase.mode)
			s.T().Cleanup(func() {
				paramtable.Get().Reset(Params.CommonCfg.DNFileResourceMode.Key)
			})

			mockMeta := newTestCompactionMeta(s.T())
			mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, segID int64) *meta.SegmentInfo {
				return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
					ID:            segID,
					Level:         datapb.SegmentLevel_L1,
					InsertChannel: channel,
					State:         commonpb.SegmentState_Flushed,
					Binlogs:       binLogs,
				}}
			}).Once()
			if testCase.expectResourceGet {
				mockMeta.EXPECT().GetFileResources(mock.Anything, mock.Anything).Return(expectedResources, nil).Once()
			}

			task := NewMixCompactionTask(&datapb.CompactionTask{
				PlanID:        1,
				TriggerID:     19530,
				CollectionID:  1,
				PartitionID:   10,
				Type:          datapb.CompactionType_MixCompaction,
				NodeID:        1,
				State:         datapb.CompactionTaskState_executing,
				InputSegments: []int64{200},
				Schema: &schemapb.CollectionSchema{
					FileResourceIds: []int64{7},
				},
			}, nil, mockMeta, nil, index.NewTestVersionManager())
			alloc := allocator.NewMockAllocator(s.T())
			alloc.EXPECT().AllocN(mock.Anything).Return(100, 200, nil)
			task.Allocator = alloc

			plan, err := task.BuildCompactionRequest()
			s.Require().NoError(err)
			if testCase.expectResources {
				s.Equal(expectedResources, plan.GetFileResources())
			} else {
				s.Empty(plan.GetFileResources())
			}
		})
	}
}

func (s *MixCompactionTaskSuite) TestProcessRefreshPlan_MixSegmentNotFound() {
	channel := "Ch-1"
	s.Run("segment_not_found", func() {
		s.mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, segID int64) *meta.SegmentInfo {
			return nil
		}).Once()
		task := NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:         1,
			TriggerID:      19530,
			CollectionID:   1,
			PartitionID:    10,
			Channel:        channel,
			Type:           datapb.CompactionType_MixCompaction,
			State:          datapb.CompactionTaskState_executing,
			NodeID:         1,
			InputSegments:  []int64{200, 201},
			ResultSegments: []int64{100, 200},
			Schema:         &schemapb.CollectionSchema{Version: 1},
		}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())
		_, err := task.BuildCompactionRequest()
		s.Error(err)
		s.ErrorIs(err, merr.ErrSegmentNotFound)
	})
}

func (s *MixCompactionTaskSuite) TestBuildCompactionRequestSchemaVersionGuard() {
	s.Run("nil_schema", func() {
		task := NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:        1,
			Type:          datapb.CompactionType_MixCompaction,
			InputSegments: []int64{200},
		}, nil, newTestCompactionMeta(s.T()), nil, index.NewTestVersionManager())

		_, err := task.BuildCompactionRequest()
		s.Error(err)
		s.ErrorIs(err, merr.ErrIllegalCompactionPlan)
	})

	s.Run("mix_task_schema_older_than_input", func() {
		mt := newTestCompactionMeta(s.T())
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            200,
			State:         commonpb.SegmentState_Flushed,
			SchemaVersion: 3,
		}}).Once()
		task := NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:        1,
			Type:          datapb.CompactionType_MixCompaction,
			InputSegments: []int64{200},
			Schema:        &schemapb.CollectionSchema{Version: 2},
		}, nil, mt, nil, index.NewTestVersionManager())

		_, err := task.BuildCompactionRequest()
		s.Error(err)
		s.ErrorIs(err, merr.ErrIllegalCompactionPlan)
	})

	s.Run("sort_task_schema_older_than_input", func() {
		mt := newTestCompactionMeta(s.T())
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            200,
			State:         commonpb.SegmentState_Flushed,
			SchemaVersion: 3,
		}}).Once()
		task := NewMixCompactionTask(&datapb.CompactionTask{
			PlanID:        1,
			Type:          datapb.CompactionType_SortCompaction,
			InputSegments: []int64{200},
			Schema:        &schemapb.CollectionSchema{Version: 2},
		}, nil, mt, nil, index.NewTestVersionManager())
		task.slotUsage.Store(1)

		_, err := task.BuildCompactionRequest()
		s.Error(err)
		s.ErrorIs(err, merr.ErrIllegalCompactionPlan)
	})

	for _, test := range []struct {
		name           string
		compactionType datapb.CompactionType
		taskSchema     int32
		inputSchema    int32
		storeSlotUsage bool
		expectedSchema int32
	}{
		{
			name:           "mix_task_schema_newer_than_mixed_inputs_allowed",
			compactionType: datapb.CompactionType_MixCompaction,
			taskSchema:     4,
			inputSchema:    3,
			expectedSchema: 4,
		},
		{
			name:           "sort_task_schema_equal_input_allowed",
			compactionType: datapb.CompactionType_SortCompaction,
			taskSchema:     3,
			inputSchema:    3,
			storeSlotUsage: true,
			expectedSchema: 3,
		},
		{
			name:           "sort_task_schema_newer_than_input_allowed",
			compactionType: datapb.CompactionType_SortCompaction,
			taskSchema:     4,
			inputSchema:    3,
			storeSlotUsage: true,
			expectedSchema: 4,
		},
	} {
		s.Run(test.name, func() {
			mt := newTestCompactionMeta(s.T())
			mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:            200,
				State:         commonpb.SegmentState_Flushed,
				SchemaVersion: test.inputSchema,
				Binlogs:       []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 1)},
			}}).Once()
			task := NewMixCompactionTask(&datapb.CompactionTask{
				PlanID:        1,
				Type:          test.compactionType,
				InputSegments: []int64{200},
				Schema:        &schemapb.CollectionSchema{Version: test.taskSchema},
			}, nil, mt, nil, index.NewTestVersionManager())
			if test.storeSlotUsage {
				task.slotUsage.Store(1)
			}
			alloc := allocator.NewMockAllocator(s.T())
			alloc.EXPECT().AllocN(mock.Anything).Return(int64(100), int64(200), nil).Once()
			task.Allocator = alloc

			plan, err := task.BuildCompactionRequest()
			s.NoError(err)
			s.EqualValues(test.expectedSchema, plan.GetSchema().GetVersion())
			s.Len(plan.GetSegmentBinlogs(), 1)
		})
	}
}

func (s *MixCompactionTaskSuite) TestProcess() {
	s.Run("test process states", func() {
		testCases := []struct {
			state         datapb.CompactionTaskState
			processResult bool
		}{
			{state: datapb.CompactionTaskState_unknown, processResult: false},
			{state: datapb.CompactionTaskState_pipelining, processResult: false},
			{state: datapb.CompactionTaskState_executing, processResult: false},
			{state: datapb.CompactionTaskState_failed, processResult: true},
			{state: datapb.CompactionTaskState_timeout, processResult: true},
		}

		for _, tc := range testCases {
			task := NewMixCompactionTask(&datapb.CompactionTask{
				PlanID: 1,
				State:  tc.state,
			}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())
			res := task.Process()
			s.Equal(tc.processResult, res)
		}
	})
}

func (s *MixCompactionTaskSuite) TestQueryTaskOnWorker() {
	cluster := session.NewMockCluster(s.T())

	t1 := NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:    1,
		Type:      datapb.CompactionType_MixCompaction,
		StartTime: time.Now().Unix(),
		Channel:   "ch-1",
		State:     datapb.CompactionTaskState_executing,
		NodeID:    111,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	s.mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil)
	cluster.EXPECT().QueryCompaction(mock.Anything, mock.Anything).Return(
		&datapb.CompactionPlanResult{PlanID: 1, State: datapb.CompactionTaskState_timeout}, nil).Once()

	t1.QueryTaskOnWorker(cluster)

	s.Equal(taskcommon.Retry, t1.GetTaskState())
	s.Equal("DataNode reported compaction timeout", t1.GetTaskProto().GetFailReason())
}
