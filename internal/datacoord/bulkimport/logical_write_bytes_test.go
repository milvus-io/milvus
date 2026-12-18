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
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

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
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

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

func TestComputeLogicalWriteBytesFields(t *testing.T) {
	segment := newV3SegmentWithLogicalSizes(10, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{
		0: {PayloadBytes: 80}, 1: {PayloadBytes: 80}, // system fields
		100: {PayloadBytes: 80}, // PK
		101: {PayloadBytes: 1280, ValidityBits: 10},
		102: {PayloadBytes: 200}, // ten default-filled TEXT values
		103: {PayloadBytes: 640}, // function output
		104: {PayloadBytes: 20},  // empty $meta
		106: {PayloadBytes: 300}, // struct subfield
		107: {PayloadBytes: 900}, // struct function output
	})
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
			job := &Job{ImportJob: &datapb.ImportJob{Schema: testRichSchema(tc.autoID, tc.allowInsert)}}
			require.Equal(t, LogicalWriteSnapshot{Bytes: tc.want}, ComputeLogicalWriteBytes(job, []*meta.SegmentInfo{segment}))
		})
	}
}

func TestLogicalWriteGeneratedPK(t *testing.T) {
	// An omitted AutoID PK is materialized by DataNode. The same schema
	// rule applies whether or not the file contained the column.
	schema := &schemapb.CollectionSchema{
		Fields:     []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64}},
		Properties: []*commonpb.KeyValuePair{{Key: common.AllowInsertAutoIDKey, Value: "true"}},
	}
	job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
	sizes := map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 8}}
	segments := []*meta.SegmentInfo{newV3SegmentWithLogicalSizes(1, commonpb.SegmentState_Flushed, 1, sizes)}
	require.Equal(t, LogicalWriteSnapshot{Bytes: 8}, ComputeLogicalWriteBytes(job, segments))
	delete(sizes, 100)
	require.Equal(t, "missing_field", ComputeLogicalWriteBytes(job, segments).Reason)
	schema.Properties = nil
	require.Equal(t, LogicalWriteSnapshot{}, ComputeLogicalWriteBytes(job, segments))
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
	sizes := map[int64]*datapb.FieldLogicalSize{
		100: {PayloadBytes: 10}, 101: {PayloadBytes: 1024}, 102: {PayloadBytes: 50},
		103: {PayloadBytes: 100}, 104: {PayloadBytes: 512}, 105: {PayloadBytes: 256},
	}
	segments := []*meta.SegmentInfo{newV3SegmentWithLogicalSizes(1, commonpb.SegmentState_Flushed, 1, sizes)}
	job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
	require.Equal(t, LogicalWriteSnapshot{Bytes: 10}, ComputeLogicalWriteBytes(job, segments))
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionAllowInsertNonBM25FunctionOutputs, Value: "false"}}
	require.Equal(t, LogicalWriteSnapshot{Bytes: 10}, ComputeLogicalWriteBytes(job, segments))
	schema.Properties[0].Value = "true"
	require.Equal(t, []int64{100, 101, 104, 105}, logicalWriteAllowedFieldIDs(schema))
	require.Equal(t, LogicalWriteSnapshot{Bytes: 1802}, ComputeLogicalWriteBytes(job, segments))
	delete(sizes, 102)
	delete(sizes, 103)
	require.Equal(t, LogicalWriteSnapshot{Bytes: 1802}, ComputeLogicalWriteBytes(job, segments))
	delete(sizes, 105)
	require.Equal(t, LogicalWriteSnapshot{
		Reason: "missing_field", segmentID: 1, storageVersion: storage.StorageV3, fieldID: 105,
	}, ComputeLogicalWriteBytes(job, segments))
}

func TestLogicalWriteNilSchema(t *testing.T) {
	require.Empty(t, logicalWriteAllowedFieldIDs(nil))
	job := &Job{ImportJob: &datapb.ImportJob{}}
	segments := []*meta.SegmentInfo{newV3SegmentWithLogicalSizes(1, commonpb.SegmentState_Flushed, 1, nil)}
	require.Equal(t, LogicalWriteSnapshot{}, ComputeLogicalWriteBytes(job, segments))
}

func TestComputeLogicalWriteBytesFallbacks(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
		{FieldID: 101, DataType: schemapb.DataType_Text},
	}}
	segment := func(id int64) *meta.SegmentInfo {
		return newV3SegmentWithLogicalSizes(id, commonpb.SegmentState_Flushed, 1, map[int64]*datapb.FieldLogicalSize{
			100: {PayloadBytes: 8}, 101: {},
		})
	}
	first, zero := segment(1), segment(6)
	zero.Stats.FieldLogicalSizes.Fields[100].PayloadBytes = 0
	v2, missing, partial, stale := segment(2), segment(3), segment(4), segment(5)
	v2.StorageVersion = storage.StorageV2
	missing.Stats = nil
	delete(partial.Stats.FieldLogicalSizes.Fields, 101)
	stale.FieldLogicalSizesManifest = ""
	for _, tc := range []struct {
		name     string
		option   string
		segments []*meta.SegmentInfo
		want     int64
		reason   string
	}{
		{"empty", "", nil, 0, ""},
		{"known zero total", "", []*meta.SegmentInfo{zero}, 0, ""},
		{"known zero TEXT", "", []*meta.SegmentInfo{first}, 8, ""},
		{"backup", importutilv2.BackupFlag, []*meta.SegmentInfo{first, missing}, 0, ""},
		{"L0", importutilv2.L0Import, []*meta.SegmentInfo{first, missing}, 0, ""},
		{"StorageV2 even with stats", "", []*meta.SegmentInfo{first, v2}, 0, "missing_stats"},
		{"missing stats", "", []*meta.SegmentInfo{first, missing}, 0, "missing_stats"},
		{"missing TEXT after known field", "", []*meta.SegmentInfo{first, partial}, 0, "missing_field"},
		{"unbound stats", "", []*meta.SegmentInfo{first, stale}, 0, "missing_stats"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
			if tc.option != "" {
				job.Options = []*commonpb.KeyValuePair{{Key: tc.option, Value: "true"}}
			}
			snapshot := ComputeLogicalWriteBytes(job, tc.segments)
			require.Equal(t, tc.want, snapshot.Bytes)
			require.Equal(t, tc.reason, snapshot.Reason)
		})
	}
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
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 100, Schema: schema, Version: version, State: internalpb.ImportJobState_Importing,
	}, Tr: timerecord.NewTimeRecorder("metering")}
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
				mt.Segments.SetSegment(id, newV3SegmentWithLogicalSizes(id, commonpb.SegmentState_Flushed, id,
					map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: uint64(id * 8)}}))
			}
			mt.Segments.SetSegment(40, newV3SegmentWithLogicalSizes(40, commonpb.SegmentState_Dropped, 10, nil))
			mt.Segments.SetSegment(50, newV3SegmentWithLogicalSizes(50, commonpb.SegmentState_Flushed, 0, nil))
			addV2 := func(id, segment int64, source datapb.ImportTaskSourceV2) {
				task := &Task{}
				task.Task.Store(&datapb.ImportTaskV2{
					JobID: 1, TaskID: id, CollectionID: 100, Source: source, State: datapb.ImportTaskStateV2_Completed,
					SegmentIDs: []int64{segment}, SortedSegmentIDs: []int64{99},
				})
				require.NoError(t, imports.AddTask(ctx, task))
			}
			addV3 := func(id, segment int64) {
				require.NoError(t, imports.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
					JobId: 1, TaskId: id, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: segment,
				}, imports, mt, nil)))
			}
			v3 := tc.version == internalpb.ImportVersion_ImportVersionV3
			for i, segment := range []int64{10, 10, 20, 40, 50, 99} {
				if v3 {
					addV3(int64(i+1), segment)
				} else {
					addV2(int64(i+1), segment, datapb.ImportTaskSourceV2_Request)
				}
			}
			// An unrelated task type and a non-request V2 task must not add segment 30.
			if v3 {
				addV2(7, 30, datapb.ImportTaskSourceV2_Request)
			} else {
				addV3(7, 30)
				addV2(8, 30, datapb.ImportTaskSourceV2_L0Compaction)
			}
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
				// Segment schema updates must precede the job transition and survive its retry.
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
			fields map[int64]*datapb.FieldLogicalSize
			option string
			reason string
			want   int64
		}{
			{"missing stats", nil, "", "missing_stats", 0},
			{"missing field", map[int64]*datapb.FieldLogicalSize{101: {PayloadBytes: 8}}, "", "missing_field", 0},
			{"known zero", map[int64]*datapb.FieldLogicalSize{100: {}}, "", "", 0},
			{"complete", map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 8}}, "", "", 8},
			{"backup", nil, importutilv2.BackupFlag, "", 0},
			{"L0", nil, importutilv2.L0Import, "", 0},
		} {
			t.Run(version.String()+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				job, mt, catalog, imports := newImportMeteringJob(t, version, tc.option)
				segment := newV3SegmentWithLogicalSizes(10, commonpb.SegmentState_Flushed, 1, tc.fields)
				if tc.fields == nil {
					segment.Stats = nil
				}
				mt.Segments.SetSegment(10, segment)
				tick := func() { (&Checker{Ctx: ctx, Meta: mt, ImportMeta: imports}).CheckImportingJob(job) }
				next := internalpb.ImportJobState_Sorting
				if isV3Job(job) {
					require.NoError(t, imports.AddTask(ctx, NewImportTaskV3(&datapb.ImportTaskV3{
						JobId: 1, TaskId: 1, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 10,
					}, imports, mt, nil)))
					checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: imports}
					tick = func() { checker.checkJob(job) }
					next = internalpb.ImportJobState_IndexBuilding
				} else {
					task := &Task{}
					task.Task.Store(&datapb.ImportTaskV2{
						JobID: 1, TaskID: 1, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed, SegmentIDs: []int64{10},
					})
					require.NoError(t, imports.AddTask(ctx, task))
				}

				sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
				counter := func(reason string) float64 {
					return testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
						"reason": reason, "job_version": version.String(),
					}))
				}
				before := map[string]float64{"missing_stats": counter("missing_stats"), "missing_field": counter("missing_field")}
				check := func(persisted bool) {
					t.Helper()
					for reason, value := range before {
						if persisted && reason == tc.reason {
							value++
						}
						require.Equal(t, value, counter(reason), reason)
					}
					logs := sink.String()
					const warning = "import logical size unavailable"
					if !persisted || tc.reason == "" {
						require.NotContains(t, logs, warning)
						return
					}
					require.Equal(t, 1, strings.Count(logs, warning))
					require.Contains(t, logs, "reason="+tc.reason)
					require.Contains(t, logs, "segmentID=10")
					if tc.reason == "missing_field" {
						require.Contains(t, logs, "fieldID=100")
					}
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
				// Even a stale Importing tick cannot re-report the transition.
				tick()
				check(true)
				require.NoError(t, imports.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Failed)))
				tick() // UpdateJob returns nil without applying the actions.
				require.Equal(t, internalpb.ImportJobState_Failed, imports.GetJob(ctx, 1).GetState())
				check(true)
			})
		}
	}
}

func TestLegacyCompletionPreservesLogicalWriteBytes(t *testing.T) {
	ctx := t.Context()
	for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
		t.Run(version.String(), func(t *testing.T) {
			catalog := &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}
			imports, err := NewImportMeta(ctx, catalog, nil, nil)
			require.NoError(t, err)
			for id, bytes := range []int64{0, 1234} {
				// Jobs upgraded after Importing lack a snapshot. Completion must
				// preserve either value without accessing any segment metadata.
				job := &Job{ImportJob: &datapb.ImportJob{
					JobID: int64(id + 1), CollectionID: 100, Version: version,
					State: internalpb.ImportJobState_Committing, LogicalWriteBytes: bytes,
				}, Tr: timerecord.NewTimeRecorder("legacy commit")}
				require.NoError(t, imports.AddJob(ctx, job))
				if isV3Job(job) {
					checker := &importCheckerV3{ctx: ctx, importMeta: imports}
					require.NoError(t, committingHandler{}.Handle(newImportV3JobContext(checker, job)))
				} else {
					checker := &Checker{Ctx: ctx, ImportMeta: imports}
					checker.CheckCommittingJob(job)
				}
				got := imports.GetJob(ctx, job.GetJobID())
				require.Equal(t, internalpb.ImportJobState_Completed, got.GetState())
				require.Equal(t, bytes, got.GetLogicalWriteBytes())
			}
		})
	}
}
