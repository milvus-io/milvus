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
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func newV3Segment(segID int64, state commonpb.SegmentState, rows int64) *meta.SegmentInfo {
	manifest := packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/100/1/%d", segID), 1)
	return &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segID,
			CollectionID:   100,
			PartitionID:    1,
			InsertChannel:  "ch1",
			State:          state,
			StorageVersion: storage.StorageV3,
			Level:          datapb.SegmentLevel_L1,
			NumOfRows:      rows,
			ManifestPath:   manifest,
			Stats:          &datapb.Statistics{InsertBinlogSize: 64},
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
			{
				FieldID: 102, Name: "text", DataType: schemapb.DataType_Text,
				DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "twenty-byte-default!"}},
			},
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

func TestSumLogicalWriteBytesFields(t *testing.T) {
	sizes := &datapb.FieldLogicalSizes{
		Version:  storage.FieldLogicalSizeVersion,
		RowCount: 10,
		Fields: map[int64]*datapb.FieldLogicalSize{
			0: {PayloadBytes: 80}, 1: {PayloadBytes: 80}, // system fields
			100: {PayloadBytes: 80}, // PK
			101: {PayloadBytes: 1280, ValidityBits: 10},
			102: {PayloadBytes: 200}, // ten default-filled TEXT values
			103: {PayloadBytes: 640}, // function output
			104: {PayloadBytes: 20},  // empty $meta
			106: {PayloadBytes: 300}, // struct subfield
			107: {PayloadBytes: 900}, // struct function output
		},
	}
	for _, tc := range []struct {
		name                string
		autoID, allowInsert bool
		want                int64
	}{
		{"generated PK", true, false, 1800},
		{"allow_insert_auto_id counts supplied or generated PK", true, true, 1880},
		{"user PK", false, false, 1880},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := testRichSchema(tc.autoID, tc.allowInsert)
			total, ok := storage.SumLogicalWriteBytes(schema, sizes, 10)
			require.True(t, ok)
			require.Equal(t, tc.want, total)
		})
	}

	// Missing required user field returns ok=false.
	delete(sizes.Fields, 101)
	_, ok := storage.SumLogicalWriteBytes(testRichSchema(false, false), sizes, 10)
	require.False(t, ok)
}

func TestLogicalWriteFunctionOutputs(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "input", DataType: schemapb.DataType_VarChar},
			{FieldID: 101, Name: "dense", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: 103, Name: "hash", DataType: schemapb.DataType_BinaryVector, IsFunctionOutput: true},
			{FieldID: 104, Name: "other", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true},
			{FieldID: 105, Name: "second", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true},
			{FieldID: 106, Name: "unmapped", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{102}},
			{Type: schemapb.FunctionType_TextEmbedding, OutputFieldIds: []int64{101, 105}},
			{Type: schemapb.FunctionType_MinHash, OutputFieldIds: []int64{103}},
			{Type: schemapb.FunctionType_TextEmbedding, OutputFieldIds: []int64{104}},
		},
	}
	sizes := &datapb.FieldLogicalSizes{
		Version:  storage.FieldLogicalSizeVersion,
		RowCount: 1,
		Fields: map[int64]*datapb.FieldLogicalSize{
			100: {PayloadBytes: 10}, 101: {PayloadBytes: 1024}, 102: {PayloadBytes: 50},
			103: {PayloadBytes: 100}, 104: {PayloadBytes: 512}, 105: {PayloadBytes: 256},
		},
	}

	total, ok := storage.SumLogicalWriteBytes(schema, sizes, 1)
	require.True(t, ok)
	require.EqualValues(t, 10, total)

	schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionAllowInsertNonBM25FunctionOutputs, Value: "true"}}
	require.Equal(t, []int64{100, 101, 104, 105}, storage.LogicalWriteAllowedFieldIDs(schema))
	total, ok = storage.SumLogicalWriteBytes(schema, sizes, 1)
	require.True(t, ok)
	require.EqualValues(t, 1802, total)

	delete(sizes.Fields, 102)
	delete(sizes.Fields, 103)
	total, ok = storage.SumLogicalWriteBytes(schema, sizes, 1)
	require.True(t, ok)
	require.EqualValues(t, 1802, total)

	delete(sizes.Fields, 105)
	_, ok = storage.SumLogicalWriteBytes(schema, sizes, 1)
	require.False(t, ok)
}

func TestLogicalWriteSaturationOverflow(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
		{FieldID: 101, DataType: schemapb.DataType_Text},
	}}
	// Single uint64 PayloadBytes exceeding math.MaxInt64 saturates cleanly.
	sizes := &datapb.FieldLogicalSizes{
		Version:  storage.FieldLogicalSizeVersion,
		RowCount: 1,
		Fields: map[int64]*datapb.FieldLogicalSize{
			100: {PayloadBytes: 8},
			101: {PayloadBytes: math.MaxUint64},
		},
	}
	total, ok := storage.SumLogicalWriteBytes(schema, sizes, 1)
	require.True(t, ok)
	require.Equal(t, int64(math.MaxInt64), total)

	// Multi-task int64 accumulation saturates at math.MaxInt64 without wrapping negative.
	t1 := &Task{}
	t1.Task.Store(&datapb.ImportTaskV2{TaskID: 1, State: datapb.ImportTaskStateV2_Completed, LogicalWriteBytes: proto.Int64(math.MaxInt64 - 10)})
	t2 := &Task{}
	t2.Task.Store(&datapb.ImportTaskV2{TaskID: 2, State: datapb.ImportTaskStateV2_Completed, LogicalWriteBytes: proto.Int64(100)})
	job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
	require.Equal(t, LogicalWriteSnapshot{Bytes: math.MaxInt64}, ComputeLogicalWriteBytes(job, []ImportTask{t1, t2}))
}

func TestLogicalWriteNilSchema(t *testing.T) {
	require.Empty(t, storage.LogicalWriteAllowedFieldIDs(nil))
	job := &Job{ImportJob: &datapb.ImportJob{}}
	task := &Task{}
	task.Task.Store(&datapb.ImportTaskV2{TaskID: 1, State: datapb.ImportTaskStateV2_Completed})
	require.Equal(t, LogicalWriteSnapshot{}, ComputeLogicalWriteBytes(job, []ImportTask{task}))
}

func TestExtractSegmentAndTaskLogicalWriteBytes(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
	}}
	job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
	manifest := packed.MarshalManifestPath("files/insert_log/100/1/1", 1)

	// Zero-row segment yields explicit 0 even with empty manifest and nil bytes.
	got := extractSegmentLogicalWriteBytes(job, 0, "", nil)
	require.NotNil(t, got)
	require.Zero(t, *got)

	// Explicit 0 bytes on non-empty V3 segment.
	got = extractSegmentLogicalWriteBytes(job, 5, manifest, proto.Int64(0))
	require.NotNil(t, got)
	require.Zero(t, *got)

	// Positive bytes on V3 segment.
	got = extractSegmentLogicalWriteBytes(job, 5, manifest, proto.Int64(40))
	require.NotNil(t, got)
	require.EqualValues(t, 40, *got)

	// Missing manifest, missing bytes, or negative bytes fail open to nil.
	require.Nil(t, extractSegmentLogicalWriteBytes(job, 5, "", proto.Int64(40)))
	require.Nil(t, extractSegmentLogicalWriteBytes(job, 5, manifest, nil))
	require.Nil(t, extractSegmentLogicalWriteBytes(job, 5, manifest, proto.Int64(-1)))

	// V2 and V3 multi-segment aggregation and saturation.
	v2Total := extractImportV2TaskLogicalWriteBytes(job, []*datapb.ImportSegmentInfo{
		{SegmentID: 1, ImportedRows: 0},
		{SegmentID: 2, ImportedRows: 5, ManifestPath: manifest, LogicalWriteBytes: proto.Int64(math.MaxInt64 - 5)},
		{SegmentID: 3, ImportedRows: 5, ManifestPath: manifest, LogicalWriteBytes: proto.Int64(100)},
	})
	require.NotNil(t, v2Total)
	require.Equal(t, int64(math.MaxInt64), *v2Total)
	require.Nil(t, extractImportV2TaskLogicalWriteBytes(job, []*datapb.ImportSegmentInfo{
		{SegmentID: 2, ImportedRows: 5, ManifestPath: manifest, LogicalWriteBytes: proto.Int64(40)},
		{SegmentID: 3, ImportedRows: 5, ManifestPath: manifest, LogicalWriteBytes: nil},
	}))

	v3Total := extractImportV3TaskLogicalWriteBytes(job, []*datapb.ImportTaskV3Result{
		{Rows: 0},
		{Rows: 5, ManifestPath: manifest, LogicalWriteBytes: proto.Int64(64)},
	})
	require.NotNil(t, v3Total)
	require.EqualValues(t, 64, *v3Total)
	require.Nil(t, extractImportV3TaskLogicalWriteBytes(job, []*datapb.ImportTaskV3Result{
		{Rows: 5, ManifestPath: manifest, LogicalWriteBytes: proto.Int64(-5)},
	}))
}

func TestComputeLogicalWriteBytes(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
	}}
	v2Task := func(id int64, bytes *int64) ImportTask {
		task := &Task{}
		task.Task.Store(&datapb.ImportTaskV2{
			TaskID:            id,
			State:             datapb.ImportTaskStateV2_Completed,
			SegmentIDs:        []int64{id * 10, id*10 + 1},
			LogicalWriteBytes: bytes,
		})
		return task
	}
	v3Task := func(id int64, bytes *int64) ImportTask {
		return NewImportTaskV3(&datapb.ImportTaskV3{
			TaskId:            id,
			State:             datapb.ImportTaskStateV2_Completed,
			SegmentId:         id * 10,
			LogicalWriteBytes: bytes,
		}, nil, nil, nil)
	}

	first := v2Task(1, proto.Int64(8))
	second := v3Task(2, proto.Int64(12))
	zero := v2Task(3, proto.Int64(0))
	missing := v2Task(4, nil)

	for _, tc := range []struct {
		name      string
		option    string
		tasks     []ImportTask
		want      int64
		reason    string
		wantSegID int64
	}{
		{"empty", "", nil, 0, "", 0},
		{"known zero total distinguished from unset", "", []ImportTask{zero}, 0, "", 0},
		{"multi-task sum", "", []ImportTask{first, second, zero}, 20, "", 0},
		{"backup exempt", importutilv2.BackupFlag, []ImportTask{first, missing}, 0, "", 0},
		{"L0 exempt", importutilv2.L0Import, []ImportTask{first, missing}, 0, "", 0},
		{"missing task scalar", "", []ImportTask{first, missing}, 0, missingStats, 40},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
			if tc.option != "" {
				job.Options = []*commonpb.KeyValuePair{{Key: tc.option, Value: "true"}}
			}
			snapshot := ComputeLogicalWriteBytes(job, tc.tasks)
			require.Equal(t, tc.want, snapshot.Bytes)
			require.Equal(t, tc.reason, snapshot.Reason)
			require.Equal(t, tc.wantSegID, snapshot.segmentID)
		})
	}
}

func TestTaskRetryClearsLogicalWriteBytes(t *testing.T) {
	v2 := &Task{}
	v2.Task.Store(&datapb.ImportTaskV2{TaskID: 1, State: datapb.ImportTaskStateV2_Completed, LogicalWriteBytes: proto.Int64(128)})
	UpdateState(datapb.ImportTaskStateV2_Pending)(v2)
	UpdateLogicalWriteBytes(nil)(v2)
	_, ok := v2.getLogicalWriteBytes()
	require.False(t, ok)
	require.Nil(t, v2.Task.Load().LogicalWriteBytes)

	v3 := NewImportTaskV3(&datapb.ImportTaskV3{TaskId: 2, State: datapb.ImportTaskStateV2_Completed, LogicalWriteBytes: proto.Int64(256)}, nil, nil, nil)
	UpdateState(datapb.ImportTaskStateV2_Pending)(v3)
	UpdateLogicalWriteBytes(nil)(v3)
	_, ok = v3.getLogicalWriteBytes()
	require.False(t, ok)
	require.Nil(t, v3.task.Load().LogicalWriteBytes)
}

type importMeteringCatalog struct {
	*datacoordkv.Catalog
	jobWrites int
	fail      bool
}

func (c *importMeteringCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	if metastore.Writes(actions, metastore.ImportJobType) {
		c.jobWrites++
		if c.fail {
			return context.DeadlineExceeded
		}
	}
	return c.Catalog.Update(ctx, actions...)
}

func newImportMeteringJob(t *testing.T, version internalpb.ImportVersion, option string) (*Job, *meta.Meta, *importMeteringCatalog, ImportMeta) {
	t.Helper()
	ctx := t.Context()
	schema := &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	catalog := &importMeteringCatalog{Catalog: &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}}
	store := metacache.NewMetaStore(nil)
	store.PutCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
	mt := &meta.Meta{Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store), MetaStore: store}
	imports, err := NewImportMeta(ctx, catalog, nil, mt)
	require.NoError(t, err)
	job := NewJob(&datapb.ImportJob{
		JobID: 1, CollectionID: 100, Schema: schema, Version: version, State: internalpb.ImportJobState_Importing,
	})
	if option != "" {
		job.Options = []*commonpb.KeyValuePair{{Key: option, Value: "true"}}
	}
	require.NoError(t, imports.AddJob(ctx, job))
	return job, mt, catalog, imports
}

func TestImportingPersistsLogicalWriteBytes(t *testing.T) {
	for _, tc := range []struct {
		version internalpb.ImportVersion
		next    internalpb.ImportJobState
	}{
		{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportJobState_Sorting},
		{internalpb.ImportVersion_ImportVersionV3, internalpb.ImportJobState_IndexBuilding},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			ctx := t.Context()
			job, mt, catalog, imports := newImportMeteringJob(t, tc.version, "")
			for _, id := range []int64{10, 20, 30} {
				mt.Segments.SetSegment(id, newV3Segment(id, commonpb.SegmentState_Flushed, id))
			}
			mt.Segments.SetSegment(50, newV3Segment(50, commonpb.SegmentState_Flushed, 0))

			addV2 := func(id, segment int64, source datapb.ImportTaskSourceV2, logicalBytes *int64) {
				task := &Task{}
				task.Task.Store(&datapb.ImportTaskV2{
					JobID: 1, TaskID: id, CollectionID: 100, Source: source,
					State:             datapb.ImportTaskStateV2_Completed,
					SegmentIDs:        []int64{segment},
					SortedSegmentIDs:  []int64{99},
					LogicalWriteBytes: logicalBytes,
				})
				require.NoError(t, imports.AddTask(ctx, task))
			}
			addV3 := func(id, segment int64, logicalBytes *int64) {
				require.NoError(t, imports.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
					JobId: 1, TaskId: id, CollectionId: 100,
					State:             datapb.ImportTaskStateV2_Completed,
					SegmentId:         segment,
					LogicalWriteBytes: logicalBytes,
				}, imports, mt, nil)))
			}
			v3 := tc.version == internalpb.ImportVersion_ImportVersionV3
			// Task 1: 80 B, Task 2: 160 B, Task 3: 0 B (empty segment) -> total 240 B.
			for i, entry := range []struct{ seg, bytes int64 }{{10, 80}, {20, 160}, {50, 0}} {
				if v3 {
					addV3(int64(i+1), entry.seg, proto.Int64(entry.bytes))
				} else {
					addV2(int64(i+1), entry.seg, datapb.ImportTaskSourceV2_Request, proto.Int64(entry.bytes))
				}
			}
			// Unrelated task types / non-request V2 tasks must not contribute.
			if v3 {
				addV2(7, 30, datapb.ImportTaskSourceV2_Request, proto.Int64(240))
			} else {
				addV3(7, 30, proto.Int64(240))
				addV2(8, 30, datapb.ImportTaskSourceV2_L0Compaction, proto.Int64(240))
			}

			// Reload ImportMeta to verify per-task scalar LogicalWriteBytes survives restart.
			imports, err := NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			job = imports.GetJob(ctx, 1).(*Job)

			checker := &Checker{Ctx: ctx, Meta: mt, ImportMeta: imports}
			checkerV3 := &importCheckerV3{ctx: ctx, meta: mt, importMeta: imports}
			tick := func() {
				if v3 {
					require.NoError(t, importingHandler{}.Handle(newImportV3JobContext(checkerV3, job)))
				} else {
					checker.CheckImportingJob(job)
				}
			}
			checkSaved := func(state internalpb.ImportJobState, bytes int64) {
				t.Helper()
				restored, err := NewImportMeta(ctx, catalog, nil, mt)
				require.NoError(t, err)
				got := restored.GetJob(ctx, 1)
				require.Equal(t, state, got.GetState())
				require.Equal(t, bytes, got.GetLogicalWriteBytes())
			}

			require.NoError(t, imports.UpdateTask(ctx, 1, UpdateState(datapb.ImportTaskStateV2_InProgress)))
			catalog.jobWrites = 0
			tick()
			require.Zero(t, catalog.jobWrites)

			require.NoError(t, imports.UpdateTask(ctx, 1, UpdateState(datapb.ImportTaskStateV2_Completed)))
			catalog.fail = true
			tick()
			checkSaved(internalpb.ImportJobState_Importing, 0)
			if v3 {
				require.Equal(t, job.GetSchema().GetVersion(), mt.GetSegment(ctx, 10).GetSchemaVersion())
				require.Equal(t, job.GetSchema().GetVersion(), mt.GetSegment(ctx, 20).GetSchemaVersion())
			}
			require.Equal(t, 1, catalog.jobWrites)

			catalog.fail = false
			tick()
			require.Equal(t, 2, catalog.jobWrites)
			checkSaved(tc.next, 240)

			require.NoError(t, imports.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Failed)))
			checkSaved(internalpb.ImportJobState_Failed, 0)
		})
	}
}

func TestLogicalWriteFallbackAfterPersistence(t *testing.T) {
	for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
		for _, tc := range []struct {
			name   string
			bytes  *int64
			option string
			reason string
			want   int64
		}{
			{"missing stats", nil, "", missingStats, 0},
			{"known zero", proto.Int64(0), "", "", 0},
			{"complete", proto.Int64(8), "", "", 8},
			{"backup", nil, importutilv2.BackupFlag, "", 0},
			{"L0", nil, importutilv2.L0Import, "", 0},
		} {
			t.Run(version.String()+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				job, mt, catalog, imports := newImportMeteringJob(t, version, tc.option)
				mt.Segments.SetSegment(10, newV3Segment(10, commonpb.SegmentState_Flushed, 1))
				tick := func() { (&Checker{Ctx: ctx, Meta: mt, ImportMeta: imports}).CheckImportingJob(job) }
				next := internalpb.ImportJobState_Sorting
				if isV3Job(job) {
					require.NoError(t, imports.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
						JobId: 1, TaskId: 1, CollectionId: 100,
						State:             datapb.ImportTaskStateV2_Completed,
						SegmentId:         10,
						LogicalWriteBytes: tc.bytes,
					}, imports, mt, nil)))
					checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: imports}
					tick = func() { checker.checkJob(job) }
					next = internalpb.ImportJobState_IndexBuilding
				} else {
					task := &Task{}
					task.Task.Store(&datapb.ImportTaskV2{
						JobID: 1, TaskID: 1, CollectionID: 100,
						State:             datapb.ImportTaskStateV2_Completed,
						SegmentIDs:        []int64{10},
						LogicalWriteBytes: tc.bytes,
					})
					require.NoError(t, imports.AddTask(ctx, task))
				}

				sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
				counter := func() float64 {
					return testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
						"reason": missingStats, "job_version": version.String(),
					}))
				}
				before := counter()
				check := func(persisted bool) {
					t.Helper()
					wantCount := before
					if persisted && tc.reason != "" {
						wantCount++
					}
					require.Equal(t, wantCount, counter())
					logs := sink.String()
					const warning = "import logical size unavailable"
					if !persisted || tc.reason == "" {
						require.NotContains(t, logs, warning)
						return
					}
					require.Equal(t, 1, strings.Count(logs, warning))
					require.Contains(t, logs, "reason="+tc.reason)
					require.Contains(t, logs, "segmentID=10")
				}

				catalog.fail = true
				tick()
				require.Equal(t, internalpb.ImportJobState_Importing, imports.GetJob(ctx, 1).GetState())
				check(false)

				catalog.fail = false
				tick()
				require.Equal(t, next, imports.GetJob(ctx, 1).GetState())
				require.Equal(t, tc.want, imports.GetJob(ctx, 1).GetLogicalWriteBytes())
				check(true)

				// Stale repeat tick and terminal transition cannot double-count.
				tick()
				check(true)
				require.NoError(t, imports.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Failed)))
				tick()
				require.Equal(t, internalpb.ImportJobState_Failed, imports.GetJob(ctx, 1).GetState())
				check(true)
			})
		}
	}
}
