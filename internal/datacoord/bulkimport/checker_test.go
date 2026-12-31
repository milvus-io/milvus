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

package bulkimport

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	broker2 "github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestImportCheckerSortingCollection(t *testing.T) {
	paramtable.Init()
	type handler struct{ meta.Handler }
	type inspector struct{ compaction.CompactionInspector }
	type alloc struct{ allocator.Allocator }
	created := &meta.CollectionInfo{ID: 1}
	dropping := &meta.CollectionInfo{ID: 1, State: etcdpb.CollectionState_CollectionDropping}
	for _, tc := range []struct {
		name        string
		collection  *meta.CollectionInfo
		addSegments bool
		wantLookups int
		wantState   internalpb.ImportJobState
		wantInputs  []int64
	}{
		{name: "missing", collection: nil, addSegments: true, wantLookups: 0, wantState: internalpb.ImportJobState_Failed},
		{name: "dropping", collection: dropping, addSegments: true, wantLookups: 0, wantState: internalpb.ImportJobState_Failed},
		{name: "all origins dropped and collection missing", collection: nil, addSegments: false, wantLookups: 0, wantState: internalpb.ImportJobState_Failed},
		{name: "healthy", collection: created, addSegments: true, wantLookups: 2, wantState: internalpb.ImportJobState_Sorting, wantInputs: []int64{10, 11}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mt, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			if tc.collection != nil {
				mt.AddCollection(tc.collection)
			}
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 2, CollectionID: 1, State: internalpb.ImportJobState_Sorting}}
			im := NewMetaForTest(mt.Catalog, job)
			for _, id := range []int64{10, 11} {
				task := &Task{}
				task.Task.Store(&datapb.ImportTaskV2{
					JobID: 2, TaskID: id, CollectionID: 1, State: datapb.ImportTaskStateV2_Completed,
					SegmentIDs: []int64{id, id + 100}, SortedSegmentIDs: []int64{id + 10, id + 110},
				})
				require.NoError(t, im.AddTask(ctx, task))
				if tc.addSegments {
					require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
						ID: id, CollectionID: 1, State: commonpb.SegmentState_Flushed, NumOfRows: 100, IsImporting: true,
					}}))
				}
			}
			lookup := mockey.Mock((*handler).GetCollection).Return(tc.collection, nil).Build()
			defer lookup.UnPatch()
			ids := mockey.Mock((*alloc).AllocN).Return(int64(100), int64(102), nil).Build()
			defer ids.UnPatch()
			var inputs []int64
			enqueue := mockey.Mock((*inspector).EnqueueCompaction).To(func(_ *inspector, task *datapb.CompactionTask) error {
				inputs = append(inputs, task.GetInputSegments()...)
				return nil
			}).Build()
			defer enqueue.UnPatch()

			checker := &Checker{Ctx: ctx, Meta: mt, ImportMeta: im, handler: &handler{}, alloc: &alloc{}, Ci: &inspector{}}
			checker.CheckSortingJob(job)
			got := im.GetJob(ctx, job.GetJobID())
			assert.Equal(t, tc.wantLookups, lookup.Times())
			assert.Equal(t, tc.wantState, got.GetState())
			if tc.wantState == internalpb.ImportJobState_Failed {
				assert.Equal(t, "collection 1 dropped", got.GetReason())
			}
			assert.Equal(t, len(tc.wantInputs), enqueue.Times())
			assert.ElementsMatch(t, tc.wantInputs, inputs)
		})
	}
}

func TestImportCheckerCompaction(t *testing.T) {
	paramtable.Init()
	Params.Save(Params.DataCoordCfg.ImportCheckIntervalHigh.Key, "1")
	defer Params.Reset(Params.DataCoordCfg.ImportCheckIntervalHigh.Key)
	Params.Save(Params.DataCoordCfg.ImportCheckIntervalLow.Key, "10000")
	defer Params.Reset(Params.DataCoordCfg.ImportCheckIntervalLow.Key)

	// prepare objects
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType, metastore.GlobalStatsType, metastore.ImportGlobalStatsType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ChannelCheckpointType, mock.Anything, mock.Anything).Return(mocks.ChannelCheckpointsResult(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.IndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.SegmentIndexType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PartitionStatsInfoType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.StatsTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.SnapshotType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.RefreshTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()

	alloc := allocator.NewMockAllocator(t)

	broker := broker2.NewMockBroker(t)

	dm := &index.IndexTestMetas{}
	mt, err := meta.NewMeta(context.TODO(), catalog, nil, metacache.NewMetaStore(catalog), broker, index.LoadIndexTestMetas(catalog, dm))
	assert.NoError(t, err)

	importMeta, err := NewImportMeta(context.TODO(), catalog, alloc, mt)
	assert.NoError(t, err)

	cim := compaction.NewMockCompactionInspector(t)
	handler := meta.NewNMockHandler(t)

	checker := NewImportChecker(context.TODO(), mt, dm.IndexMeta, alloc, importMeta, cim, handler, nil, nil, ImportCheckerHooks{
		GetReplicationRole: func(context.Context) (replicateutil.Role, bool, error) {
			return replicateutil.RolePrimary, false, nil
		},
		AssignImportIDRange: func(ctx context.Context, job ImportJob, fileRows []int64) error {
			// Mirror the production wiring: the primary allocates one exact range per file
			// and applies it to the job, which is what lets the range gate proceed.
			ranges := make([]*commonpb.IDRange, len(fileRows))
			begin := int64(100000)
			for i, rows := range fileRows {
				ranges[i] = &commonpb.IDRange{Begin: begin, End: begin + rows}
				begin += rows
			}
			return importMeta.UpdateJob(ctx, job.GetJobID(), UpdateJobIDRanges(ranges))
		},
	}).(*Checker)

	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          1001,
			CollectionID:   1,
			PartitionIDs:   []int64{2},
			ReadyVchannels: []string{"ch0"},
			Vchannels:      []string{"ch0", "ch1"},
			State:          internalpb.ImportJobState_Pending,
			TimeoutTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			CleanupTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
			Files: []*internalpb.ImportFile{
				{
					Id:    1,
					Paths: []string{"a.json"},
				},
				{
					Id:    2,
					Paths: []string{"b.json"},
				},
				{
					Id:    3,
					Paths: []string{"c.json"},
				},
			},
		},
	}
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Once()
	err = importMeta.AddJob(context.TODO(), job)
	assert.NoError(t, err)
	jobID := job.GetJobID()

	// start check
	go checker.Start()

	// sleep 1.5s and ready the job, go to pending stats
	time.Sleep(1500 * time.Millisecond)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Once()
	job2 := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          1001,
			CollectionID:   1,
			PartitionIDs:   []int64{2},
			ReadyVchannels: []string{"ch1"},
			Vchannels:      []string{"ch0", "ch1"},
			State:          internalpb.ImportJobState_Pending,
			TimeoutTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			CleanupTs:      tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "pk",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
				},
			},
			Files: []*internalpb.ImportFile{
				{
					Id:    1,
					Paths: []string{"a.json"},
				},
				{
					Id:    2,
					Paths: []string{"b.json"},
				},
				{
					Id:    3,
					Paths: []string{"c.json"},
				},
			},
		},
	}
	err = importMeta.AddJob(context.TODO(), job2)
	assert.NoError(t, err)
	mlog.Info(context.TODO(), "job ready")

	// check pending
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		id := rand.Int63()
		return id, id + n, nil
	}).Maybe()
	alloc.EXPECT().AllocID(mock.Anything).Return(rand.Int63(), nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil).Twice()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Once()
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		preimportTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), WithType(PreImportTaskType))
		taskLen := len(preimportTasks)
		mlog.Info(context.TODO(), "job pre-importing", mlog.Any("taskLen", taskLen), mlog.Any("jobState", job.GetState()))
		return taskLen == 2 && job.GetState() == internalpb.ImportJobState_PreImporting
	}, 5*time.Second, 500*time.Millisecond)
	mlog.Info(context.TODO(), "job pre-importing")

	// check pre-importing
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil).Once()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil).Twice()
	// The gate writes the job three times here: the AssigningIDRange transition, the ranges
	// the assign hook applies, and the Importing transition.
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()
	preimportTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), WithType(PreImportTaskType))
	// Complete every preimport task with one exact count per file, carrying the file id like
	// the datanode report does: the range gate needs a row count per job file.
	for _, pt := range preimportTasks {
		stats := make([]*datapb.ImportFileStats, 0, len(pt.GetFileStats()))
		for _, st := range pt.GetFileStats() {
			stats = append(stats, &datapb.ImportFileStats{
				ImportFile: &internalpb.ImportFile{Id: st.GetImportFile().GetId(), Paths: st.GetImportFile().GetPaths()},
				TotalRows:  100,
			})
		}
		err := importMeta.UpdateTask(context.TODO(), pt.GetTaskID(),
			UpdateState(datapb.ImportTaskStateV2_Completed), UpdateFileStats(stats))
		assert.NoError(t, err)
	}
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		importTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), WithType(ImportTaskType))
		return len(importTasks) == 1 && job.GetState() == internalpb.ImportJobState_Importing
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job importing")

	// check importing
	mocks.ExpectSegmentWrites(catalog, nil)
	// AlterSegments was previously driven by unsetSegmentImporting (removed in 2PC);
	// the remaining segment writes in this flow may or may not hit it.
	mocks.ExpectSegmentWrites(catalog, nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ChannelCheckpointType)).Return(nil).Once()
	// Maybe, not Once: the open-ended SaveImportJob expectation set for the pre-importing
	// gate window matches every later call first, so a later Once() would never be consumed.
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil).Once()
	importTasks := importMeta.GetTaskByJob(context.TODO(), job.GetJobID(), WithType(ImportTaskType))
	targetSegmentIDs := make([]int64, 0)
	for _, it := range importTasks {
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            rand.Int63(),
				State:         commonpb.SegmentState_Flushed,
				IsImporting:   true,
				InsertChannel: "ch0",
			},
		}
		err := checker.Meta.AddSegment(context.Background(), segment)
		assert.NoError(t, err)
		targetSegmentID := rand.Int63()
		err = importMeta.UpdateTask(context.TODO(), it.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Completed),
			UpdateSegmentIDs([]int64{segment.GetID()}), UpdateStatsSegmentIDs([]int64{targetSegmentID}))
		assert.NoError(t, err)
		targetSegmentIDs = append(targetSegmentIDs, targetSegmentID)
		err = checker.Meta.UpdateChannelCheckpoint(context.TODO(), segment.GetInsertChannel(), &msgpb.MsgPosition{MsgID: []byte{0}})
		assert.NoError(t, err)
	}
	checker.Meta.AddCollection(&meta.CollectionInfo{ID: job.GetCollectionID()})
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		return job.GetState() == internalpb.ImportJobState_Sorting
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job stats")

	// check stats
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()
	for _, targetSegmentID := range targetSegmentIDs {
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            targetSegmentID,
				State:         commonpb.SegmentState_Flushed,
				IsImporting:   true,
				InsertChannel: "ch0",
				IsSorted:      true,
			},
		}
		err := checker.Meta.AddSegment(context.Background(), segment)
		assert.NoError(t, err)
	}
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		return job.GetState() == internalpb.ImportJobState_IndexBuilding
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job index building")

	// check index building → Uncommitted (2PC: no longer transitions directly to Completed;
	// the test does not wire up a CommitImport broadcaster, so the job stops at Uncommitted).
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()
	assert.Eventually(t, func() bool {
		job := importMeta.GetJob(context.TODO(), jobID)
		return job.GetState() == internalpb.ImportJobState_Uncommitted
	}, 5*time.Second, 100*time.Millisecond)
	mlog.Info(context.TODO(), "job uncommitted (awaiting CommitImport WAL fence)")
}

// ---------------------------------------------------------------------------
// Tests for checkUncommittedJob
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Tests for checkCommittingJob
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Tests for checkPreImportingJob — empty-import fast path
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Helpers (newCapturingImportMeta is shared with ddl_callbacks_import_test.go)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: predicate helpers
// ---------------------------------------------------------------------------

func TestJobIDRangesSet_NilCheckNotEmptyCheck(t *testing.T) {
	job := &Job{ImportJob: &datapb.ImportJob{Files: []*internalpb.ImportFile{
		{Id: 1, IdRange: &commonpb.IDRange{Begin: 5, End: 5}}, // empty range counts as set
		{Id: 2},
	}}}
	assert.False(t, JobIDRangesSet(job))
	job.GetFiles()[1].IdRange = &commonpb.IDRange{Begin: 5, End: 9}
	assert.True(t, JobIDRangesSet(job))
}

// ---------------------------------------------------------------------------
// Gate: primary path (Test Plan item 1)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: secondary path (Test Plan item 2)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: indeterminate role (Test Plan item 3)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: assign hook errors are transient (Test Plan item 4)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: excluded jobs proceed without the hook (Test Plan item 5)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: totalRows == 0 (Test Plan item 6)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: post-gate divergence check (Test Plan item 7)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: missing preimport stat (Test Plan item 8)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: full primary transition PreImporting → AssigningIDRange → Importing
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: restart recovery from the persisted AssigningIDRange state
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Gate: progress bucket for AssigningIDRange
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// UpdateJobIDRanges (Test Plan item 15)
// ---------------------------------------------------------------------------

func TestUpdateJobIDRanges_SetsRangesAndPersists(t *testing.T) {
	ctx := context.Background()
	var saved []*datapb.ImportJob
	importMeta := NewCapturingImportMeta(t, &saved)

	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID: 1,
			State: internalpb.ImportJobState_PreImporting,
			Files: []*internalpb.ImportFile{{Id: 10}, {Id: 11}},
		},
	}
	require.NoError(t, importMeta.AddJob(ctx, job))

	ranges := []*commonpb.IDRange{
		{Begin: 100, End: 110},
		{Begin: 110, End: 110}, // zero-row file keeps its empty range
	}
	require.NoError(t, importMeta.UpdateJob(ctx, 1, UpdateJobIDRanges(ranges)))

	// Survives re-GetJob: ranges by position.
	got := importMeta.GetJob(ctx, 1)
	require.NotNil(t, got)
	assert.EqualValues(t, 100, got.GetFiles()[0].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, got.GetFiles()[0].GetIdRange().GetEnd())
	assert.EqualValues(t, 110, got.GetFiles()[1].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, got.GetFiles()[1].GetIdRange().GetEnd())

	// Persisted: the proto handed to the catalog carries the ranges.
	require.NotEmpty(t, saved)
	last := saved[len(saved)-1]
	assert.EqualValues(t, 100, last.GetFiles()[0].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, last.GetFiles()[0].GetIdRange().GetEnd())
	assert.EqualValues(t, 110, last.GetFiles()[1].GetIdRange().GetBegin())
	assert.EqualValues(t, 110, last.GetFiles()[1].GetIdRange().GetEnd())
}
