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
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func newLogicalWriteTestEnv(t *testing.T) (context.Context, ImportMeta, *meta.Meta, *meta.SegmentsInfo) {
	t.Helper()
	ctx := context.Background()
	catalog := &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}
	importMeta, err := NewImportMeta(ctx, catalog, nil, nil)
	require.NoError(t, err)
	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{ID: 100})
	segments := meta.NewSegmentsInfo(metaStore)
	mt := &meta.Meta{
		Ctx:       ctx,
		Catalog:   catalog,
		Segments:  segments,
		MetaStore: metaStore,
	}
	return ctx, importMeta, mt, segments
}

func newV3SegmentWithLogicalSizes(
	segID int64,
	state commonpb.SegmentState,
	rows int64,
	fields map[int64]*datapb.FieldLogicalSize,
) *meta.SegmentInfo {
	manifest := packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/100/1/%d", segID), 1)
	return &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:                        segID,
			CollectionID:              100,
			PartitionID:               1,
			InsertChannel:             "ch1",
			State:                     state,
			StorageVersion:            storage.StorageV3,
			Level:                     datapb.SegmentLevel_L1,
			NumOfRows:                 rows,
			ManifestPath:              manifest,
			FieldLogicalSizesManifest: packed.ManifestPathKey(manifest),
			Stats: &datapb.Statistics{
				FieldLogicalSizes: &datapb.FieldLogicalSizes{
					Version:  storage.FieldLogicalSizeVersion,
					RowCount: rows,
					Fields:   fields,
				},
			},
		},
	}
}

func testRichSchema(autoID bool, allowInsertAutoID bool) *schemapb.CollectionSchema {
	var props []*commonpb.KeyValuePair
	if allowInsertAutoID {
		props = []*commonpb.KeyValuePair{{Key: common.AllowInsertAutoIDKey, Value: "true"}}
	}
	return &schemapb.CollectionSchema{
		Name:               "rich_coll",
		EnableDynamicField: true,
		Properties:         props,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: autoID},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 103, Name: "bm25_out", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: 104, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 105,
				Name:    "items",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 106, Name: "items[title]", DataType: schemapb.DataType_Array},
					{FieldID: 107, Name: "items[emb]", DataType: schemapb.DataType_ArrayOfVector, IsFunctionOutput: true},
				},
			},
		},
	}
}

func TestComputeJobLogicalWriteBytes_V2FieldFilteringAndPayloadOnly(t *testing.T) {
	ctx, importMeta, mt, segments := newLogicalWriteTestEnv(t)

	// Segment 10: covers system fields (<100), AutoID PK (100), normal vec/text (101, 102),
	// function output (103), dynamic $meta (104), struct parent (105), struct user subfield (106),
	// and struct function-output subfield (107). Every field also carries non-zero ValidityBits
	// which MUST be excluded.
	segments.SetSegment(10, newV3SegmentWithLogicalSizes(10, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		0:   {PayloadBytes: 80, ValidityBits: 10},   // system RowID -> excluded
		1:   {PayloadBytes: 80, ValidityBits: 10},   // system Timestamp -> excluded
		100: {PayloadBytes: 80, ValidityBits: 10},   // AutoID PK -> excluded unless allow_insert_auto_id=true
		101: {PayloadBytes: 1280, ValidityBits: 10}, // vec -> included
		102: {PayloadBytes: 200, ValidityBits: 10},  // text -> included
		103: {PayloadBytes: 640, ValidityBits: 10},  // function output -> excluded
		104: {PayloadBytes: 20, ValidityBits: 10},   // dynamic $meta ("{}") -> included
		105: {PayloadBytes: 0, ValidityBits: 10},    // struct parent -> excluded
		106: {PayloadBytes: 300, ValidityBits: 10},  // struct subfield -> included
		107: {PayloadBytes: 900, ValidityBits: 10},  // struct function output subfield -> excluded
	}))
	// Non-Request source task segment must be ignored.
	segments.SetSegment(11, newV3SegmentWithLogicalSizes(11, commonpb.SegmentState_Flushed, 5, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 9999, ValidityBits: 5},
	}))

	reqTask := &Task{}
	reqTask.Task.Store(&datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       101,
		CollectionID: 100,
		State:        datapb.ImportTaskStateV2_Completed,
		Source:       datapb.ImportTaskSourceV2_Request,
		SegmentIDs:   []int64{10},
	})
	require.NoError(t, importMeta.AddTask(ctx, reqTask))

	l0CompactionTask := &Task{}
	l0CompactionTask.Task.Store(&datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       102,
		CollectionID: 100,
		State:        datapb.ImportTaskStateV2_Completed,
		Source:       datapb.ImportTaskSourceV2_L0Compaction,
		SegmentIDs:   []int64{11},
	})
	require.NoError(t, importMeta.AddTask(ctx, l0CompactionTask))

	t.Run("autoID PK excluded when allow_insert_auto_id is false", func(t *testing.T) {
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 100,
			Schema:       testRichSchema(true, false),
			Version:      internalpb.ImportVersion_ImportVersionV2,
		}}
		// Expected: vec(1280) + text(200) + $meta(20) + items[title](300) = 1800
		require.Equal(t, int64(1800), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})

	t.Run("autoID PK included when allow_insert_auto_id is true", func(t *testing.T) {
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 100,
			Schema:       testRichSchema(true, true),
			Version:      internalpb.ImportVersion_ImportVersionV2,
		}}
		// Expected: pk(80) + 1800 = 1880
		require.Equal(t, int64(1880), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})

	t.Run("non-autoID PK always included", func(t *testing.T) {
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 100,
			Schema:       testRichSchema(false, false),
			Version:      internalpb.ImportVersion_ImportVersionV2,
		}}
		// Expected: pk(80) + 1800 = 1880
		require.Equal(t, int64(1880), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})
}

func TestComputeJobLogicalWriteBytes_V2SortCompactionDedup(t *testing.T) {
	ctx, importMeta, mt, segments := newLogicalWriteTestEnv(t)

	// Original segment 10 was sort-compacted into 20 (10 is Dropped, 20 is Flushed).
	// Original segment 11 had 0 rows and was Dropped; sorted 21 does not exist.
	segments.SetSegment(10, newV3SegmentWithLogicalSizes(10, commonpb.SegmentState_Dropped, 10, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 500},
	}))
	segments.SetSegment(11, newV3SegmentWithLogicalSizes(11, commonpb.SegmentState_Dropped, 0, map[int64]*datapb.FieldLogicalSize{}))
	segments.SetSegment(20, newV3SegmentWithLogicalSizes(20, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 500},
	}))

	// Duplicate segment IDs across tasks (or repeated entries) must also be deduplicated.
	task := &Task{}
	task.Task.Store(&datapb.ImportTaskV2{
		JobID:            2,
		TaskID:           201,
		CollectionID:     100,
		State:            datapb.ImportTaskStateV2_Completed,
		Source:           datapb.ImportTaskSourceV2_Request,
		SegmentIDs:       []int64{10, 11},
		SortedSegmentIDs: []int64{20, 21},
	})
	require.NoError(t, importMeta.AddTask(ctx, task))

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID:        2,
		CollectionID: 100,
		Schema:       testRichSchema(true, false),
		Version:      internalpb.ImportVersion_ImportVersionV2,
	}}
	require.Equal(t, int64(500), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))

	// Defensive check: even if the original segment were still marked Flushed while its
	// 1:1 paired sorted segment is healthy, only the sorted segment is counted.
	segments.SetSegment(10, newV3SegmentWithLogicalSizes(10, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 500},
	}))
	require.Equal(t, int64(500), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
}

func TestComputeJobLogicalWriteBytes_V3AndStagedDedup(t *testing.T) {
	ctx, importMeta, mt, segments := newLogicalWriteTestEnv(t)

	// Seg 30 & 31: normal completed V3 tasks.
	seg30 := newV3SegmentWithLogicalSizes(30, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 400, ValidityBits: 10},
		102: {PayloadBytes: 100, ValidityBits: 10},
	})
	seg30.IsImporting = true
	segments.SetSegment(30, seg30)
	segments.SetSegment(31, newV3SegmentWithLogicalSizes(31, commonpb.SegmentState_Flushed, 5, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 250, ValidityBits: 5},
	}))
	// Seg 32: incomplete V3 task output must not be counted.
	segments.SetSegment(32, newV3SegmentWithLogicalSizes(32, commonpb.SegmentState_Flushed, 5, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 999},
	}))
	// Seg 33: dropped by staged replacement and replaced by Seg 34 in a committed change group.
	segments.SetSegment(33, newV3SegmentWithLogicalSizes(33, commonpb.SegmentState_Dropped, 5, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 300},
	}))
	seg34 := newV3SegmentWithLogicalSizes(34, commonpb.SegmentState_Flushed, 5, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 300},
	})
	seg34.IsImporting = true
	segments.SetSegment(34, seg34)

	require.NoError(t, importMeta.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 3, TaskId: 301, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 30,
	}, importMeta, mt, nil)))
	require.NoError(t, importMeta.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 3, TaskId: 302, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 31,
	}, importMeta, mt, nil)))
	// Duplicate task referencing the same segment 31 must be deduplicated.
	require.NoError(t, importMeta.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 3, TaskId: 303, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 31,
	}, importMeta, mt, nil)))
	require.NoError(t, importMeta.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 3, TaskId: 304, CollectionId: 100, State: datapb.ImportTaskStateV2_InProgress, SegmentId: 32,
	}, importMeta, mt, nil)))
	require.NoError(t, importMeta.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 3, TaskId: 305, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 33,
	}, importMeta, mt, nil)))

	// Register a committed staged change group containing both unchanged Seg 30 (dedup)
	// and replacement Seg 34.
	group, _, err := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID:       30,
		Source:        model.SegmentChangeSourceImportJob,
		SourceJobID:   3,
		CollectionID:  100,
		VChannel:      "ch1",
		NewSegmentIDs: []int64{30, 34},
	}, true)
	require.NoError(t, err)
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, ready))
	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	require.NoError(t, mt.UpdateSegmentsInfoAndChangeGroups(
		ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		meta.UpdateIsImporting(30, false),
		meta.SetSegmentIsInvisible(30, false),
		meta.UpdateIsImporting(34, false),
		meta.SetSegmentIsInvisible(34, false),
	))

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID:        3,
		CollectionID: 100,
		Schema:       testRichSchema(true, false),
		Version:      internalpb.ImportVersion_ImportVersionV3,
	}}
	// Expected: seg30(400+100) + seg31(250) + seg34(300) = 1050
	require.Equal(t, int64(1050), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
}

func TestComputeJobLogicalWriteBytes_ExemptionsFailOpenAndOverflow(t *testing.T) {
	ctx, importMeta, mt, segments := newLogicalWriteTestEnv(t)

	segments.SetSegment(40, newV3SegmentWithLogicalSizes(40, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 1024},
	}))
	task := &Task{}
	task.Task.Store(&datapb.ImportTaskV2{
		JobID: 4, TaskID: 401, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed,
		Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{40},
	})
	require.NoError(t, importMeta.AddTask(ctx, task))

	t.Run("backup import exempt returns 0", func(t *testing.T) {
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        4,
			CollectionID: 100,
			Schema:       testRichSchema(true, false),
			Options:      []*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}},
		}}
		require.Equal(t, int64(0), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})

	t.Run("L0 import exempt returns 0", func(t *testing.T) {
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        4,
			CollectionID: 100,
			Schema:       testRichSchema(true, false),
			Options:      []*commonpb.KeyValuePair{{Key: importutilv2.L0Import, Value: "true"}},
		}}
		require.Equal(t, int64(0), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})

	t.Run("missing FieldLogicalSizes on any non-empty segment fail-opens to 0", func(t *testing.T) {
		// Segment 41 is StorageV2 (useLoonFFI=false) without FieldLogicalSizes.
		segments.SetSegment(41, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             41,
				CollectionID:   100,
				PartitionID:    1,
				InsertChannel:  "ch1",
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV2,
				Level:          datapb.SegmentLevel_L1,
				NumOfRows:      10,
			},
		})
		task2 := &Task{}
		task2.Task.Store(&datapb.ImportTaskV2{
			JobID: 5, TaskID: 501, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed,
			Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{40, 41},
		})
		require.NoError(t, importMeta.AddTask(ctx, task2))

		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        5,
			CollectionID: 100,
			Schema:       testRichSchema(true, false),
		}}
		// Must fail-open to 0 rather than returning partial sum 1024.
		require.Equal(t, int64(0), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})

	t.Run("zero-row segments return 0 cleanly", func(t *testing.T) {
		segments.SetSegment(42, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             42,
				CollectionID:   100,
				PartitionID:    1,
				InsertChannel:  "ch1",
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV2,
				NumOfRows:      0,
			},
		})
		task3 := &Task{}
		task3.Task.Store(&datapb.ImportTaskV2{
			JobID: 6, TaskID: 601, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed,
			Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{42},
		})
		require.NoError(t, importMeta.AddTask(ctx, task3))

		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        6,
			CollectionID: 100,
			Schema:       testRichSchema(true, false),
		}}
		require.Equal(t, int64(0), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})

	t.Run("uint64 to int64 overflow clamps to MaxInt64", func(t *testing.T) {
		segments.SetSegment(43, newV3SegmentWithLogicalSizes(43, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
			101: {PayloadBytes: math.MaxInt64 - 10},
			102: {PayloadBytes: 100},
		}))
		task4 := &Task{}
		task4.Task.Store(&datapb.ImportTaskV2{
			JobID: 7, TaskID: 701, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed,
			Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{43},
		})
		require.NoError(t, importMeta.AddTask(ctx, task4))

		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        7,
			CollectionID: 100,
			Schema:       testRichSchema(true, false),
		}}
		require.Equal(t, int64(math.MaxInt64), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})

	t.Run("overflow plus missing segment still fail-opens to 0", func(t *testing.T) {
		task5 := &Task{}
		task5.Task.Store(&datapb.ImportTaskV2{
			JobID: 8, TaskID: 801, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed,
			Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{43, 41},
		})
		require.NoError(t, importMeta.AddTask(ctx, task5))

		job := &Job{ImportJob: &datapb.ImportJob{
			JobID:        8,
			CollectionID: 100,
			Schema:       testRichSchema(true, false),
		}}
		require.Equal(t, int64(0), ComputeJobLogicalWriteBytes(ctx, job, importMeta, mt))
	})
}

func TestUpdateJobLogicalWriteBytesIdempotentAndLegacyCommitPaths(t *testing.T) {
	ctx, importMeta, mt, segments := newLogicalWriteTestEnv(t)

	// Overwrite semantics: repeated UpdateJobLogicalWriteBytes never doubles.
	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:              10,
			CollectionID:       100,
			Schema:             testRichSchema(true, false),
			Vchannels:          []string{"ch1"},
			CommittedVchannels: []string{"ch1"},
			State:              internalpb.ImportJobState_Committing,
			Version:            internalpb.ImportVersion_ImportVersionV2,
		},
		Tr: timerecord.NewTimeRecorder("v2-legacy-commit"),
	}
	require.NoError(t, importMeta.AddJob(ctx, job))
	require.NoError(t, importMeta.UpdateJob(ctx, 10, UpdateJobLogicalWriteBytes(777)))
	require.NoError(t, importMeta.UpdateJob(ctx, 10, UpdateJobLogicalWriteBytes(777)))
	require.Equal(t, int64(777), importMeta.GetJob(ctx, 10).GetLogicalWriteBytes())

	// Legacy V2 CheckCommittingJob computes and overwrites LogicalWriteBytes on Completed.
	segments.SetSegment(50, newV3SegmentWithLogicalSizes(50, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 600},
		102: {PayloadBytes: 150},
	}))
	v2Task := &Task{}
	v2Task.Task.Store(&datapb.ImportTaskV2{
		JobID: 10, TaskID: 1001, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed,
		Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{50},
	})
	require.NoError(t, importMeta.AddTask(ctx, v2Task))

	checker := &Checker{Ctx: ctx, Meta: mt, ImportMeta: importMeta}
	checker.CheckCommittingJob(importMeta.GetJob(ctx, 10))
	completedV2 := importMeta.GetJob(ctx, 10)
	require.Equal(t, internalpb.ImportJobState_Completed, completedV2.GetState())
	require.Equal(t, int64(750), completedV2.GetLogicalWriteBytes())

	// Legacy V3 committingHandler computes and persists LogicalWriteBytes on Completed.
	v3Job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:              11,
			CollectionID:       100,
			Schema:             testRichSchema(true, false),
			Vchannels:          []string{"ch1"},
			CommittedVchannels: []string{"ch1"},
			State:              internalpb.ImportJobState_Committing,
			Version:            internalpb.ImportVersion_ImportVersionV3,
		},
		Tr: timerecord.NewTimeRecorder("v3-legacy-commit"),
	}
	require.NoError(t, importMeta.AddJob(ctx, v3Job))
	segments.SetSegment(51, newV3SegmentWithLogicalSizes(51, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		101: {PayloadBytes: 820, ValidityBits: 10},
	}))
	require.NoError(t, importMeta.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 11, TaskId: 1101, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 51,
	}, importMeta, mt, nil)))

	v3Checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: importMeta}
	jc := newImportV3JobContext(v3Checker, importMeta.GetJob(ctx, 11))
	require.NoError(t, committingHandler{}.Handle(jc))
	completedV3 := importMeta.GetJob(ctx, 11)
	require.Equal(t, internalpb.ImportJobState_Completed, completedV3.GetState())
	require.Equal(t, int64(820), completedV3.GetLogicalWriteBytes())
}
