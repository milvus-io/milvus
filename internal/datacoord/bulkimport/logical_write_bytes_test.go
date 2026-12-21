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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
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

func writeRawLegacySegmentToKV(t *testing.T, catalog *datacoordkv.Catalog, seg *datapb.SegmentInfo) {
	t.Helper()
	raw, err := proto.Marshal(seg)
	require.NoError(t, err)
	key := fmt.Sprintf("datacoord-meta/s/%d/%d/%d", seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID())
	require.NoError(t, catalog.MetaKv.Save(t.Context(), key, string(raw)))
}

func newRawLegacyV3Segment(segID int64, state commonpb.SegmentState, rows int64, fields map[int64]*datapb.FieldLogicalSize) *datapb.SegmentInfo {
	manifest := packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/100/1/%d", segID), 1)
	seg := &datapb.SegmentInfo{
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
	}
	if fields != nil {
		seg.FieldLogicalSizesManifest = packed.ManifestPathKey(manifest) //nolint:staticcheck
		seg.Stats.FieldLogicalSizes = &datapb.FieldLogicalSizes{         //nolint:staticcheck
			Version:  storage.FieldLogicalSizeVersion,
			RowCount: rows,
			Fields:   fields,
		}
	}
	return seg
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

func TestExtractLogicalWriteBytesFields(t *testing.T) {
	manifest := packed.MarshalManifestPath("files/insert_log/100/1/10", 1)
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
			// New worker helper path:
			workerTotal, missingID, ok := storage.SumLogicalWriteBytes(schema, sizes, 10)
			require.True(t, ok)
			require.Zero(t, missingID)
			require.Equal(t, tc.want, workerTotal)

			// Legacy worker fallback extraction path:
			job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
			got, fb := extractSegmentLogicalWriteBytes(job, 10, 10, manifest, nil, nil, sizes)
			require.Nil(t, fb)
			require.NotNil(t, got)
			require.Equal(t, tc.want, *got)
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
	manifest := packed.MarshalManifestPath("files/insert_log/100/1/1", 1)
	sizes := &datapb.FieldLogicalSizes{
		Version:  storage.FieldLogicalSizeVersion,
		RowCount: 1,
		Fields:   map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 8}},
	}
	got, fb := extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, fb)
	require.NotNil(t, got)
	require.EqualValues(t, 8, *got)

	delete(sizes.Fields, 100)
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, got)
	require.Equal(t, missingField, fb.GetReason())
	require.EqualValues(t, 1, fb.GetSegmentId())
	require.EqualValues(t, 100, fb.GetFieldId())

	schema.Properties = nil
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, fb)
	require.NotNil(t, got)
	require.Zero(t, *got)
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
	manifest := packed.MarshalManifestPath("files/insert_log/100/1/1", 1)
	job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}

	got, fb := extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, fb)
	require.EqualValues(t, 10, *got)

	schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionAllowInsertNonBM25FunctionOutputs, Value: "false"}}
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, fb)
	require.EqualValues(t, 10, *got)

	schema.Properties[0].Value = "true"
	require.Equal(t, []int64{100, 101, 104, 105}, storage.LogicalWriteAllowedFieldIDs(schema))
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, fb)
	require.EqualValues(t, 1802, *got)

	delete(sizes.Fields, 102)
	delete(sizes.Fields, 103)
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, fb)
	require.EqualValues(t, 1802, *got)

	delete(sizes.Fields, 105)
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 1, manifest, nil, nil, sizes)
	require.Nil(t, got)
	require.Equal(t, missingField, fb.GetReason())
	require.EqualValues(t, 1, fb.GetSegmentId())
	require.EqualValues(t, 105, fb.GetFieldId())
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
	total, missingID, ok := storage.SumLogicalWriteBytes(schema, sizes, 1)
	require.True(t, ok)
	require.Zero(t, missingID)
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

func TestComputeLogicalWriteBytesFallbacks(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
		{FieldID: 101, DataType: schemapb.DataType_Text},
	}}
	v2Task := func(id int64, bytes *int64, fb *datapb.LogicalWriteFallback) ImportTask {
		task := &Task{}
		task.Task.Store(&datapb.ImportTaskV2{
			TaskID:               id,
			State:                datapb.ImportTaskStateV2_Completed,
			SegmentIDs:           []int64{id * 10, id*10 + 1},
			LogicalWriteBytes:    bytes,
			LogicalWriteFallback: fb,
		})
		return task
	}
	v3Task := func(id int64, bytes *int64, fb *datapb.LogicalWriteFallback) ImportTask {
		return NewImportTaskV3(&datapb.ImportTaskV3{
			TaskId:               id,
			State:                datapb.ImportTaskStateV2_Completed,
			SegmentId:            id * 10,
			LogicalWriteBytes:    bytes,
			LogicalWriteFallback: fb,
		}, nil, nil, nil)
	}

	first := v2Task(1, proto.Int64(8), nil)
	second := v3Task(2, proto.Int64(12), nil)
	zero := v2Task(3, proto.Int64(0), nil)
	missing := v2Task(4, nil, nil)
	missingFieldV2 := v2Task(5, nil, storage.LogicalWriteBytesFallback(51, 101))
	missingFieldV3 := v3Task(6, nil, storage.LogicalWriteBytesFallback(60, 101))

	for _, tc := range []struct {
		name      string
		option    string
		tasks     []ImportTask
		want      int64
		reason    string
		wantSegID int64
		wantField int64
	}{
		{"empty", "", nil, 0, "", 0, 0},
		{"known zero total distinguished from unset", "", []ImportTask{zero}, 0, "", 0, 0},
		{"multi-task sum", "", []ImportTask{first, second, zero}, 20, "", 0, 0},
		{"backup exempt", importutilv2.BackupFlag, []ImportTask{first, missing}, 0, "", 0, 0},
		{"L0 exempt", importutilv2.L0Import, []ImportTask{first, missing}, 0, "", 0, 0},
		{"missing V2 task scalar", "", []ImportTask{first, missing}, 0, missingStats, 40, 0},
		{"missing field on V2 2nd segment", "", []ImportTask{first, missingFieldV2}, 0, missingField, 51, 101},
		{"missing field on V3 segment", "", []ImportTask{first, missingFieldV3}, 0, missingField, 60, 101},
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
			require.Equal(t, tc.wantField, snapshot.fieldID)
		})
	}
}

func TestExtractSegmentLogicalWriteBytesEdgeCases(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64},
	}}
	job := &Job{ImportJob: &datapb.ImportJob{Schema: schema}}
	manifest := packed.MarshalManifestPath("files/insert_log/100/1/1", 1)

	// Zero-row segment yields measured 0 even with empty manifest & nil stats.
	got, fb := extractSegmentLogicalWriteBytes(job, 1, 0, "", nil, nil, nil)
	require.Nil(t, fb)
	require.NotNil(t, got)
	require.Zero(t, *got)

	// New worker reporting explicit 0 bytes on non-empty V3 segment.
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 5, manifest, proto.Int64(0), nil, nil)
	require.Nil(t, fb)
	require.NotNil(t, got)
	require.Zero(t, *got)

	// New worker reporting structured missing_field fallback preserves exact field & segment.
	got, fb = extractSegmentLogicalWriteBytes(job, 22, 5, manifest, nil, storage.LogicalWriteBytesFallback(0, 100), nil)
	require.Nil(t, got)
	require.Equal(t, missingField, fb.GetReason())
	require.EqualValues(t, 22, fb.GetSegmentId())
	require.EqualValues(t, 100, fb.GetFieldId())

	// New worker preferred over legacy FieldLogicalSizes if both present.
	legacy := &datapb.FieldLogicalSizes{
		Version:  storage.FieldLogicalSizeVersion,
		RowCount: 5,
		Fields:   map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 999}},
	}
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 5, manifest, proto.Int64(40), nil, legacy)
	require.Nil(t, fb)
	require.NotNil(t, got)
	require.EqualValues(t, 40, *got)

	// StorageV2 (empty manifest) fails open with missing_stats even if stats present.
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 5, "", proto.Int64(40), nil, legacy)
	require.Nil(t, got)
	require.Equal(t, missingStats, fb.GetReason())
	require.EqualValues(t, 1, fb.GetSegmentId())

	// Legacy worker with mismatched row count fails open with missing_stats.
	badLegacy := proto.CloneOf(legacy)
	badLegacy.RowCount = 99
	got, fb = extractSegmentLogicalWriteBytes(job, 1, 5, manifest, nil, nil, badLegacy)
	require.Nil(t, got)
	require.Equal(t, missingStats, fb.GetReason())
}

type importMeteringCatalog struct {
	*datacoordkv.Catalog
	jobWrites  int
	taskWrites int
	fail       bool
	failTask   bool
}

func (c *importMeteringCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	if metastore.Writes(actions, metastore.ImportJobType) {
		c.jobWrites++
		if c.fail {
			return context.DeadlineExceeded
		}
	}
	if metastore.Writes(actions, metastore.ImportTaskType) || metastore.Writes(actions, metastore.ImportTaskV3Type) {
		c.taskWrites++
		if c.failTask {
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
			mt.Segments.SetSegment(40, newV3Segment(40, commonpb.SegmentState_Dropped, 10))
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
			// Task 1: 80 bytes, Task 2: 160 bytes, Task 3: 0 bytes (empty segment) -> total 240.
			entries := []struct {
				seg   int64
				bytes int64
			}{{10, 80}, {20, 160}, {50, 0}}
			for i, entry := range entries {
				if v3 {
					addV3(int64(i+1), entry.seg, proto.Int64(entry.bytes))
				} else {
					addV2(int64(i+1), entry.seg, datapb.ImportTaskSourceV2_Request, proto.Int64(entry.bytes))
				}
			}
			// An unrelated task type and a non-request V2 task must not add segment 30's bytes.
			if v3 {
				addV2(7, 30, datapb.ImportTaskSourceV2_Request, proto.Int64(240))
			} else {
				addV3(7, 30, proto.Int64(240))
				addV2(8, 30, datapb.ImportTaskSourceV2_L0Compaction, proto.Int64(240))
			}

			// Simulate DataCoord restart: reload ImportMeta from catalog and confirm
			// per-task scalar LogicalWriteBytes survived reload.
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
			name     string
			bytes    *int64
			fallback *datapb.LogicalWriteFallback
			option   string
			reason   string
			want     int64
		}{
			{"missing stats", nil, nil, "", missingStats, 0},
			{"missing field", nil, storage.LogicalWriteBytesFallback(10, 100), "", missingField, 0},
			{"known zero", proto.Int64(0), nil, "", "", 0},
			{"complete", proto.Int64(8), nil, "", "", 8},
			{"backup", nil, nil, importutilv2.BackupFlag, "", 0},
			{"L0", nil, nil, importutilv2.L0Import, "", 0},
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
						State:                datapb.ImportTaskStateV2_Completed,
						SegmentId:            10,
						LogicalWriteBytes:    tc.bytes,
						LogicalWriteFallback: tc.fallback,
					}, imports, mt, nil)))
					checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: imports}
					tick = func() { checker.checkJob(job) }
					next = internalpb.ImportJobState_IndexBuilding
				} else {
					task := &Task{}
					task.Task.Store(&datapb.ImportTaskV2{
						JobID: 1, TaskID: 1, CollectionID: 100,
						State:                datapb.ImportTaskStateV2_Completed,
						SegmentIDs:           []int64{10},
						LogicalWriteBytes:    tc.bytes,
						LogicalWriteFallback: tc.fallback,
					})
					require.NoError(t, imports.AddTask(ctx, task))
				}

				sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
				counter := func(reason string) float64 {
					return testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
						"reason": reason, "job_version": version.String(),
					}))
				}
				before := map[string]float64{
					missingStats: counter(missingStats),
					missingField: counter(missingField),
				}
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
					if tc.reason == missingField {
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

// TestStartupMigrationOfLegacyCompletedImportTasks verifies P1: when an older
// DataCoord already persisted Completed V2/V3 tasks (without LogicalWriteBytes)
// for a job still in Importing state, restarting onto the new DataCoord
// migrates those tasks' scalar totals from raw etcd segment records before
// leaving Importing, without retaining FieldLogicalSizes in memory.
func TestStartupMigrationOfLegacyCompletedImportTasks(t *testing.T) {
	for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
		v3 := version == internalpb.ImportVersion_ImportVersionV3
		t.Run(version.String()+"/partial_completed_then_new_task_and_retry_idempotency", func(t *testing.T) {
			ctx := t.Context()
			schema := &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}}
			catalog := &importMeteringCatalog{Catalog: &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}}

			// Seed raw legacy etcd records as written by the pre-B1 DataCoord:
			// seg 10 (Completed legacy task 1: 80 bytes), seg 11 (empty 0-row segment in legacy task 1),
			// seg 20 (InProgress task 2, still running).
			writeRawLegacySegmentToKV(t, catalog.Catalog, newRawLegacyV3Segment(10, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80}}))
			writeRawLegacySegmentToKV(t, catalog.Catalog, newRawLegacyV3Segment(11, commonpb.SegmentState_Flushed, 0, nil))
			seg20 := &datapb.SegmentInfo{
				ID:             20,
				CollectionID:   100,
				PartitionID:    1,
				InsertChannel:  "ch1",
				State:          commonpb.SegmentState_Importing,
				IsImporting:    true,
				StorageVersion: storage.StorageV3,
				Level:          datapb.SegmentLevel_L1,
			}
			writeRawLegacySegmentToKV(t, catalog.Catalog, seg20)
			// Seed an unrelated non-importing Flushed segment to verify it stays stripped in memory.
			writeRawLegacySegmentToKV(t, catalog.Catalog, newRawLegacyV3Segment(99, commonpb.SegmentState_Flushed, 5, map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 40}}))

			require.NoError(t, catalog.Update(ctx, metastore.SaveImportJob(&datapb.ImportJob{
				JobID: 1, CollectionID: 100, Schema: schema, Version: version, State: internalpb.ImportJobState_Importing,
			})))
			if v3 {
				require.NoError(t, catalog.Update(ctx,
					metastore.SaveImportTaskV3(&datapb.ImportTaskV3{
						JobId: 1, TaskId: 1, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 10,
					}),
					metastore.SaveImportTaskV3(&datapb.ImportTaskV3{
						JobId: 1, TaskId: 2, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 11,
					}),
					metastore.SaveImportTaskV3(&datapb.ImportTaskV3{
						JobId: 1, TaskId: 3, CollectionId: 100, State: datapb.ImportTaskStateV2_InProgress, SegmentId: 20, NodeId: 7, RunId: 1,
					}),
				))
			} else {
				require.NoError(t, catalog.Update(ctx,
					metastore.SaveImportTask(&datapb.ImportTaskV2{
						JobID: 1, TaskID: 1, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed,
						Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{10, 11},
					}),
					metastore.SaveImportTask(&datapb.ImportTaskV2{
						JobID: 1, TaskID: 2, CollectionID: 100, State: datapb.ImportTaskStateV2_InProgress,
						Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{20}, NodeID: 7,
					}),
				))
			}

			// Step 1: Boot new Meta — SegmentType.Unmarshal strips FieldLogicalSizes from memory.
			mt := meta.BootMetaWithLoader(t, catalog, 100, func(metastore.GenericCatalog, storage.ChunkManager) meta.DomainMetaLoader {
				return meta.NoDomainMetas
			})
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
			for _, segID := range []int64{10, 11, 20, 99} {
				seg := mt.GetSegment(ctx, segID)
				require.NotNil(t, seg)
				require.Nil(t, seg.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
				require.Empty(t, seg.GetFieldLogicalSizesManifest())  //nolint:staticcheck
			}

			// Step 2: Simulate transient etcd failure while persisting migrated task scalar.
			// Startup must fail cleanly without overwriting legacy segment bytes in etcd.
			catalog.failTask = true
			_, err := NewImportMeta(ctx, catalog, nil, mt)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			rawAfterFail, err := catalog.LoadRawSegmentInfo(ctx, 100, 1, 10)
			require.NoError(t, err)
			require.NotNil(t, rawAfterFail.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck

			// Step 3: Retry startup — migration succeeds and persists scalar on Completed tasks.
			catalog.failTask = false
			catalog.taskWrites = 0
			imports, err := NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			require.Positive(t, catalog.taskWrites)
			gotBytes, fb, ok := taskLogicalWriteMetering(imports.GetTask(ctx, 1))
			require.True(t, ok)
			require.Nil(t, fb)
			require.EqualValues(t, 80, gotBytes)
			if v3 {
				// Task 2 owns 0-row segment 11 -> migrated as explicit 0.
				zeroBytes, zeroFB, zeroOK := taskLogicalWriteMetering(imports.GetTask(ctx, 2))
				require.True(t, zeroOK)
				require.Nil(t, zeroFB)
				require.Zero(t, zeroBytes)
			}

			// Memory must still hold zero FieldLogicalSizes after migration.
			for _, segID := range []int64{10, 11, 20, 99} {
				seg := mt.GetSegment(ctx, segID)
				require.Nil(t, seg.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
				require.Empty(t, seg.GetFieldLogicalSizesManifest())  //nolint:staticcheck
			}

			// Step 4: Repeat restart is 100% idempotent (zero task writes).
			catalog.taskWrites = 0
			imports, err = NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			require.Zero(t, catalog.taskWrites)

			// Step 5: Remaining InProgress task completes on new worker with 160 bytes -> job totals 240.
			manifest20 := packed.MarshalManifestPath("files/insert_log/100/1/20", 1)
			cluster := session.NewMockCluster(t)
			if v3 {
				inProg := imports.GetTask(ctx, 3).(*importTaskV3)
				cluster.EXPECT().QueryImportV3(int64(7), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
					State: datapb.ImportTaskStateV2_Completed,
					Segments: []*datapb.ImportTaskV3Result{{
						Rows:              20,
						ManifestPath:      manifest20,
						LogicalWriteBytes: proto.Int64(160),
						Statistics:        &datapb.Statistics{InsertBinlogSize: 128, TimestampFrom: 1, TimestampTo: 100},
					}},
				}, nil).Once()
				inProg.QueryTaskOnWorker(cluster)
				checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: imports}
				require.NoError(t, importingHandler{}.Handle(newImportV3JobContext(checker, imports.GetJob(ctx, 1))))
				require.Equal(t, internalpb.ImportJobState_IndexBuilding, imports.GetJob(ctx, 1).GetState())
			} else {
				inProg := imports.GetTask(ctx, 2).(*Task)
				cluster.EXPECT().QueryImport(int64(7), mock.Anything).Return(&datapb.QueryImportResponse{
					State: datapb.ImportTaskStateV2_Completed,
					ImportSegmentsInfo: []*datapb.ImportSegmentInfo{{
						SegmentID:         20,
						ImportedRows:      20,
						ManifestPath:      manifest20,
						LogicalWriteBytes: proto.Int64(160),
						Stats:             &datapb.Statistics{InsertBinlogSize: 128, TimestampFrom: 1, TimestampTo: 100},
					}},
				}, nil).Once()
				inProg.QueryTaskOnWorker(cluster)
				(&Checker{Ctx: ctx, Meta: mt, ImportMeta: imports}).CheckImportingJob(imports.GetJob(ctx, 1))
				require.Equal(t, internalpb.ImportJobState_Sorting, imports.GetJob(ctx, 1).GetState())
			}
			require.EqualValues(t, 240, imports.GetJob(ctx, 1).GetLogicalWriteBytes())
		})

		t.Run(version.String()+"/all_tasks_completed_before_job_left_importing", func(t *testing.T) {
			ctx := t.Context()
			schema := &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}}
			catalog := &importMeteringCatalog{Catalog: &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}}
			writeRawLegacySegmentToKV(t, catalog.Catalog, newRawLegacyV3Segment(10, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80}}))
			writeRawLegacySegmentToKV(t, catalog.Catalog, newRawLegacyV3Segment(20, commonpb.SegmentState_Flushed, 20, map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 160}}))
			require.NoError(t, catalog.Update(ctx, metastore.SaveImportJob(&datapb.ImportJob{
				JobID: 1, CollectionID: 100, Schema: schema, Version: version, State: internalpb.ImportJobState_Importing,
			})))
			if v3 {
				require.NoError(t, catalog.Update(ctx,
					metastore.SaveImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 1, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 10}),
					metastore.SaveImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 2, CollectionId: 100, State: datapb.ImportTaskStateV2_Completed, SegmentId: 20}),
				))
			} else {
				require.NoError(t, catalog.Update(ctx,
					metastore.SaveImportTask(&datapb.ImportTaskV2{JobID: 1, TaskID: 1, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed, Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{10}}),
					metastore.SaveImportTask(&datapb.ImportTaskV2{JobID: 1, TaskID: 2, CollectionID: 100, State: datapb.ImportTaskStateV2_Completed, Source: datapb.ImportTaskSourceV2_Request, SegmentIDs: []int64{20}}),
				))
			}

			mt := meta.BootMetaWithLoader(t, catalog, 100, func(metastore.GenericCatalog, storage.ChunkManager) meta.DomainMetaLoader {
				return meta.NoDomainMetas
			})
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
			imports, err := NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			if v3 {
				checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: imports}
				require.NoError(t, importingHandler{}.Handle(newImportV3JobContext(checker, imports.GetJob(ctx, 1))))
				require.Equal(t, internalpb.ImportJobState_IndexBuilding, imports.GetJob(ctx, 1).GetState())
			} else {
				(&Checker{Ctx: ctx, Meta: mt, ImportMeta: imports}).CheckImportingJob(imports.GetJob(ctx, 1))
				require.Equal(t, internalpb.ImportJobState_Sorting, imports.GetJob(ctx, 1).GetState())
			}
			require.EqualValues(t, 240, imports.GetJob(ctx, 1).GetLogicalWriteBytes())
		})
	}
}

// TestStartupMigrationOfLegacyV2PreImportingAndAssigningIDRangeJobs verifies
// that legacy Completed V2 Request tasks created while the job is still in
// PreImporting or AssigningIDRange (before createImportTasks finishes adding
// every task and flips the job state to Importing) are migrated at startup,
// sum accurately with subsequent new-worker tasks, emit zero fallback metrics,
// and remain idempotent across repeated restarts.
func TestStartupMigrationOfLegacyV2PreImportingAndAssigningIDRangeJobs(t *testing.T) {
	states := []internalpb.ImportJobState{
		internalpb.ImportJobState_PreImporting,
		internalpb.ImportJobState_AssigningIDRange,
	}
	for _, initialState := range states {
		t.Run(initialState.String(), func(t *testing.T) {
			ctx := t.Context()
			schema := &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}}
			file1 := &internalpb.ImportFile{Id: 1, Paths: []string{"file1.parquet"}}
			file2 := &internalpb.ImportFile{Id: 2, Paths: []string{"file2.parquet"}}
			if initialState == internalpb.ImportJobState_AssigningIDRange {
				file1.IdRange = &commonpb.IDRange{Begin: 1, End: 11}
				file2.IdRange = &commonpb.IDRange{Begin: 11, End: 31}
			}

			catalog := &importMeteringCatalog{Catalog: &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}}
			// Legacy Completed task 1 already flushed seg 10 (80 B) with old FieldLogicalSizes in etcd.
			// File 2 has not yet been added as an ImportTaskV2 when the old DataCoord shut down.
			writeRawLegacySegmentToKV(t, catalog.Catalog, newRawLegacyV3Segment(10, commonpb.SegmentState_Flushed, 10, map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80}}))

			require.NoError(t, catalog.Update(ctx, metastore.SaveImportJob(&datapb.ImportJob{
				JobID:        1,
				CollectionID: 100,
				Schema:       schema,
				Version:      internalpb.ImportVersion_ImportVersionV2,
				State:        initialState,
				Files:        []*internalpb.ImportFile{file1, file2},
			})))
			require.NoError(t, catalog.Update(ctx,
				metastore.SavePreImportTask(&datapb.PreImportTask{
					JobID:        1,
					TaskID:       100,
					CollectionID: 100,
					State:        datapb.ImportTaskStateV2_Completed,
					FileStats: []*datapb.ImportFileStats{
						{ImportFile: file1, TotalRows: 10, TotalMemorySize: 80},
						{ImportFile: file2, TotalRows: 20, TotalMemorySize: 160},
					},
				}),
				metastore.SaveImportTask(&datapb.ImportTaskV2{
					JobID:        1,
					TaskID:       1,
					CollectionID: 100,
					State:        datapb.ImportTaskStateV2_Completed,
					Source:       datapb.ImportTaskSourceV2_Request,
					SegmentIDs:   []int64{10},
					FileStats:    []*datapb.ImportFileStats{{ImportFile: file1, TotalRows: 10, TotalMemorySize: 80}},
				}),
			))

			counter := func(reason string) float64 {
				return testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.WithLabelValues(
					reason, internalpb.ImportVersion_ImportVersionV2.String()))
			}
			beforeMissingStats := counter(missingStats)
			beforeMissingField := counter(missingField)

			// Cold start #1: NewMeta strips FieldLogicalSizes from memory; NewImportMeta migrates task 1 -> 80 B.
			mt := meta.BootMetaWithLoader(t, catalog, 100, func(metastore.GenericCatalog, storage.ChunkManager) meta.DomainMetaLoader {
				return meta.NoDomainMetas
			})
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
			seg10 := mt.GetSegment(ctx, 10)
			require.NotNil(t, seg10)
			require.Nil(t, seg10.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
			require.Empty(t, seg10.GetFieldLogicalSizesManifest())  //nolint:staticcheck

			catalog.taskWrites = 0
			imports, err := NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			require.Equal(t, 1, catalog.taskWrites)
			gotBytes, fb, ok := taskLogicalWriteMetering(imports.GetTask(ctx, 1))
			require.True(t, ok)
			require.Nil(t, fb)
			require.EqualValues(t, 80, gotBytes)

			// Cold start #2: idempotent — zero additional task writes.
			catalog.taskWrites = 0
			imports, err = NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			require.Zero(t, catalog.taskWrites)

			// Resume: create remaining task 2 for file 2, transition job to Importing, complete task 2 with 160 B.
			seg20 := meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:             20,
				CollectionID:   100,
				PartitionID:    1,
				InsertChannel:  "ch1",
				State:          commonpb.SegmentState_Importing,
				IsImporting:    true,
				StorageVersion: storage.StorageV3,
				Level:          datapb.SegmentLevel_L1,
			})
			require.NoError(t, mt.AddSegment(ctx, seg20))
			task2 := &Task{
				meta:       mt,
				ImportMeta: imports,
				Tr:         timerecord.NewTimeRecorder("import task"),
			}
			task2.Task.Store(&datapb.ImportTaskV2{
				JobID:        1,
				TaskID:       2,
				CollectionID: 100,
				NodeID:       7,
				State:        datapb.ImportTaskStateV2_InProgress,
				Source:       datapb.ImportTaskSourceV2_Request,
				SegmentIDs:   []int64{20},
				FileStats:    []*datapb.ImportFileStats{{ImportFile: file2, TotalRows: 20, TotalMemorySize: 160}},
			})
			require.NoError(t, imports.AddTask(ctx, task2))
			require.NoError(t, imports.UpdateJob(ctx, 1, UpdateJobState(internalpb.ImportJobState_Importing)))

			manifest20 := packed.MarshalManifestPath("files/insert_log/100/1/20", 1)
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryImport(int64(7), mock.Anything).Return(&datapb.QueryImportResponse{
				State: datapb.ImportTaskStateV2_Completed,
				ImportSegmentsInfo: []*datapb.ImportSegmentInfo{{
					SegmentID:         20,
					ImportedRows:      20,
					ManifestPath:      manifest20,
					LogicalWriteBytes: proto.Int64(160),
					Stats:             &datapb.Statistics{InsertBinlogSize: 128, TimestampFrom: 1, TimestampTo: 100},
				}},
			}, nil).Once()
			imports.GetTask(ctx, 2).(*Task).QueryTaskOnWorker(cluster)

			(&Checker{Ctx: ctx, Meta: mt, ImportMeta: imports}).CheckImportingJob(imports.GetJob(ctx, 1))
			require.Equal(t, internalpb.ImportJobState_Sorting, imports.GetJob(ctx, 1).GetState())
			require.EqualValues(t, 240, imports.GetJob(ctx, 1).GetLogicalWriteBytes())
			require.Equal(t, beforeMissingStats, counter(missingStats))
			require.Equal(t, beforeMissingField, counter(missingField))
			for _, segID := range []int64{10, 20} {
				seg := mt.GetSegment(ctx, segID)
				require.Nil(t, seg.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
				require.Empty(t, seg.GetFieldLogicalSizesManifest())  //nolint:staticcheck
			}
		})
	}
}

// TestMissingFieldFallbackPropagationEndToEnd verifies P2: both new workers and
// legacy workers propagate exact missing_field reason, offending segment ID
// (including V2's 2nd segment), and missing field ID through task persistence,
// DataCoord restart, and exact-once metric/log emission on job persistence retry.
func TestMissingFieldFallbackPropagationEndToEnd(t *testing.T) {
	schema := &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text},
	}}

	for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
		for _, workerKind := range []string{"new_worker", "legacy_worker"} {
			t.Run(version.String()+"/"+workerKind, func(t *testing.T) {
				ctx := t.Context()
				catalog := &importMeteringCatalog{Catalog: &datacoordkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}}
				store := metacache.NewMetaStore(nil)
				store.PutCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
				mt := &meta.Meta{Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store), MetaStore: store}
				imports, err := NewImportMeta(ctx, catalog, nil, mt)
				require.NoError(t, err)
				job := NewJob(&datapb.ImportJob{
					JobID: 1, CollectionID: 100, Schema: schema, Version: version, State: internalpb.ImportJobState_Importing,
				})
				require.NoError(t, imports.AddJob(ctx, job))

				var wantSegID int64
				cluster := session.NewMockCluster(t)
				if version == internalpb.ImportVersion_ImportVersionV2 {
					// V2 multi-segment task: segment 10 is valid, segment 11 misses required field 101.
					wantSegID = 11
					_, err = addImportSegment(ctx, mt, 10, 1, 1, 100, 1, "ch1", datapb.SegmentLevel_L1, storage.StorageV3, 0)
					require.NoError(t, err)
					_, err = addImportSegment(ctx, mt, 11, 1, 1, 100, 1, "ch1", datapb.SegmentLevel_L1, storage.StorageV3, 0)
					require.NoError(t, err)
					task := &Task{meta: mt, ImportMeta: imports, Tr: timerecord.NewTimeRecorder("test")}
					task.Task.Store(&datapb.ImportTaskV2{
						JobID: 1, TaskID: 1, CollectionID: 100, NodeID: 7,
						State:      datapb.ImportTaskStateV2_InProgress,
						SegmentIDs: []int64{10, 11},
					})
					require.NoError(t, imports.AddTask(ctx, task))

					m10 := packed.MarshalManifestPath("files/insert_log/100/1/10", 1)
					m11 := packed.MarshalManifestPath("files/insert_log/100/1/11", 1)
					seg10 := &datapb.ImportSegmentInfo{
						SegmentID: 10, ImportedRows: 2, ManifestPath: m10,
						Stats: &datapb.Statistics{InsertBinlogSize: 64, TimestampFrom: 1, TimestampTo: 10},
					}
					seg11 := &datapb.ImportSegmentInfo{
						SegmentID: 11, ImportedRows: 2, ManifestPath: m11,
						Stats: &datapb.Statistics{InsertBinlogSize: 64, TimestampFrom: 1, TimestampTo: 10},
					}
					if workerKind == "new_worker" {
						seg10.LogicalWriteBytes = proto.Int64(24)
						seg11.LogicalWriteFallback = storage.LogicalWriteBytesFallback(11, 101)
					} else {
						seg10.Stats.FieldLogicalSizes = &datapb.FieldLogicalSizes{ //nolint:staticcheck
							Version: 1, RowCount: 2, Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 16}, 101: {PayloadBytes: 8}},
						}
						seg11.Stats.FieldLogicalSizes = &datapb.FieldLogicalSizes{ //nolint:staticcheck
							Version: 1, RowCount: 2, Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 16}}, // missing 101
						}
					}
					cluster.EXPECT().QueryImport(int64(7), mock.Anything).Return(&datapb.QueryImportResponse{
						State:              datapb.ImportTaskStateV2_Completed,
						ImportSegmentsInfo: []*datapb.ImportSegmentInfo{seg10, seg11},
					}, nil).Once()
					task.QueryTaskOnWorker(cluster)
				} else {
					wantSegID = 10
					_, err = addImportSegment(ctx, mt, 10, 1, 1, 100, 1, "ch1", datapb.SegmentLevel_L1, storage.StorageV3, 0)
					require.NoError(t, err)
					task := NewImportTaskV3(&datapb.ImportTaskV3{
						JobId: 1, TaskId: 1, CollectionId: 100, NodeId: 7, RunId: 1,
						State: datapb.ImportTaskStateV2_InProgress, SegmentId: 10,
					}, imports, mt, nil)
					require.NoError(t, imports.AddTask(ctx, task))

					m10 := packed.MarshalManifestPath("files/insert_log/100/1/10", 1)
					res := &datapb.ImportTaskV3Result{
						Rows: 2, ManifestPath: m10,
						Statistics: &datapb.Statistics{InsertBinlogSize: 64, TimestampFrom: 1, TimestampTo: 10},
					}
					if workerKind == "new_worker" {
						res.LogicalWriteFallback = storage.LogicalWriteBytesFallback(10, 101)
					} else {
						res.Statistics.FieldLogicalSizes = &datapb.FieldLogicalSizes{ //nolint:staticcheck
							Version: 1, RowCount: 2, Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 16}}, // missing 101
						}
					}
					cluster.EXPECT().QueryImportV3(int64(7), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
						State:    datapb.ImportTaskStateV2_Completed,
						Segments: []*datapb.ImportTaskV3Result{res},
					}, nil).Once()
					task.QueryTaskOnWorker(cluster)
				}

				// Simulate DataCoord restart and verify fallback survived intact without triggering re-migration.
				catalog.taskWrites = 0
				reloaded, err := NewImportMeta(ctx, catalog, nil, mt)
				require.NoError(t, err)
				require.Zero(t, catalog.taskWrites)
				_, persistedFB, ok := taskLogicalWriteMetering(reloaded.GetTask(ctx, 1))
				require.False(t, ok)
				require.Equal(t, missingField, persistedFB.GetReason())
				require.Equal(t, wantSegID, persistedFB.GetSegmentId())
				require.EqualValues(t, 101, persistedFB.GetFieldId())

				sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
				beforeMissingField := testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
					"reason": missingField, "job_version": version.String(),
				}))
				beforeMissingStats := testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
					"reason": missingStats, "job_version": version.String(),
				}))

				tick := func() {
					if version == internalpb.ImportVersion_ImportVersionV3 {
						checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: reloaded}
						checker.checkJob(reloaded.GetJob(ctx, 1))
					} else {
						(&Checker{Ctx: ctx, Meta: mt, ImportMeta: reloaded}).CheckImportingJob(reloaded.GetJob(ctx, 1))
					}
				}
				// Failed job persistence must NOT emit metrics or warn logs.
				catalog.fail = true
				tick()
				require.Equal(t, beforeMissingField, testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
					"reason": missingField, "job_version": version.String(),
				})))
				require.NotContains(t, sink.String(), "import logical size unavailable")

				// Succeeding job persistence emits missing_field ONCE with exact offending segment & field ID.
				catalog.fail = false
				tick()
				require.Equal(t, beforeMissingField+1, testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
					"reason": missingField, "job_version": version.String(),
				})))
				require.Equal(t, beforeMissingStats, testutil.ToFloat64(metrics.ImportLogicalWriteBytesFallbacks.With(prometheus.Labels{
					"reason": missingStats, "job_version": version.String(),
				})))
				logs := sink.String()
				require.Equal(t, 1, strings.Count(logs, "import logical size unavailable"))
				require.Contains(t, logs, "reason=missing_field")
				require.Contains(t, logs, fmt.Sprintf("segmentID=%d", wantSegID))
				require.Contains(t, logs, "fieldID=101")
				require.Zero(t, reloaded.GetJob(ctx, 1).GetLogicalWriteBytes())
			})
		}
	}
}

func TestRollingUpgradeBulkImportV2ScalarMetering(t *testing.T) {
	manifest := packed.MarshalManifestPath("files/insert_log/100/1/10", 1)
	for _, tc := range []struct {
		name          string
		reportedBytes *int64
		legacySizes   *datapb.FieldLogicalSizes
		wantJobBytes  int64
		wantHasScalar bool
	}{
		{
			name:          "new worker + new datacoord",
			reportedBytes: proto.Int64(160),
			wantJobBytes:  160,
			wantHasScalar: true,
		},
		{
			name: "old worker with FieldLogicalSizes + new datacoord",
			legacySizes: &datapb.FieldLogicalSizes{
				Version:  storage.FieldLogicalSizeVersion,
				RowCount: 10,
				Fields:   map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80}},
			},
			wantJobBytes:  80,
			wantHasScalar: true,
		},
		{
			name:          "new worker explicit zero bytes",
			reportedBytes: proto.Int64(0),
			wantJobBytes:  0,
			wantHasScalar: true,
		},
		{
			name:          "legacy worker missing stats fails open",
			wantJobBytes:  0,
			wantHasScalar: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			job, mt, catalog, imports := newImportMeteringJob(t, internalpb.ImportVersion_ImportVersionV2, "")
			_, err := addImportSegment(ctx, mt, 10, 1, 1, 100, 1, "ch1", datapb.SegmentLevel_L1, storage.StorageV3, 0)
			require.NoError(t, err)

			task := &Task{
				meta:       mt,
				ImportMeta: imports,
				Tr:         timerecord.NewTimeRecorder("test"),
			}
			task.Task.Store(&datapb.ImportTaskV2{
				JobID: 1, TaskID: 1, CollectionID: 100, NodeID: 7,
				State:      datapb.ImportTaskStateV2_InProgress,
				SegmentIDs: []int64{10},
			})
			require.NoError(t, imports.AddTask(ctx, task))

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryImport(int64(7), mock.Anything).Return(&datapb.QueryImportResponse{
				State: datapb.ImportTaskStateV2_Completed,
				ImportSegmentsInfo: []*datapb.ImportSegmentInfo{{
					SegmentID:         10,
					ImportedRows:      10,
					ManifestPath:      manifest,
					LogicalWriteBytes: tc.reportedBytes,
					Stats: &datapb.Statistics{
						InsertBinlogSize:  128,
						TimestampFrom:     1,
						TimestampTo:       100,
						FieldLogicalSizes: tc.legacySizes, //nolint:staticcheck
					},
				}},
			}, nil).Once()

			task.QueryTaskOnWorker(cluster)

			// SegmentInfo must never retain FieldLogicalSizes even when old worker sent them.
			seg := mt.GetSegment(ctx, 10)
			require.Equal(t, commonpb.SegmentState_Flushed, seg.GetState())
			require.Nil(t, seg.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
			require.Empty(t, seg.GetFieldLogicalSizesManifest())  //nolint:staticcheck

			// Reload ImportMeta to simulate DataCoord restart before job transition.
			reloaded, err := NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			savedTask := reloaded.GetTask(ctx, 1)
			gotBytes, _, hasScalar := taskLogicalWriteMetering(savedTask)
			require.Equal(t, tc.wantHasScalar, hasScalar)
			if tc.wantHasScalar {
				require.Equal(t, tc.wantJobBytes, gotBytes)
			}

			(&Checker{Ctx: ctx, Meta: mt, ImportMeta: reloaded}).CheckImportingJob(reloaded.GetJob(ctx, job.GetJobID()))
			gotJob := reloaded.GetJob(ctx, job.GetJobID())
			require.Equal(t, internalpb.ImportJobState_Sorting, gotJob.GetState())
			require.Equal(t, tc.wantJobBytes, gotJob.GetLogicalWriteBytes())
		})
	}
}

func TestRollingUpgradeBulkImportV3ScalarMetering(t *testing.T) {
	manifest := packed.MarshalManifestPath("files/insert_log/100/1/10", 1)
	for _, tc := range []struct {
		name          string
		reportedBytes *int64
		legacySizes   *datapb.FieldLogicalSizes
		wantJobBytes  int64
		wantHasScalar bool
	}{
		{
			name:          "new worker + new datacoord",
			reportedBytes: proto.Int64(240),
			wantJobBytes:  240,
			wantHasScalar: true,
		},
		{
			name: "old worker with FieldLogicalSizes + new datacoord",
			legacySizes: &datapb.FieldLogicalSizes{
				Version:  storage.FieldLogicalSizeVersion,
				RowCount: 10,
				Fields:   map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80}},
			},
			wantJobBytes:  80,
			wantHasScalar: true,
		},
		{
			name:          "new worker explicit zero bytes",
			reportedBytes: proto.Int64(0),
			wantJobBytes:  0,
			wantHasScalar: true,
		},
		{
			name:          "legacy worker missing stats fails open",
			wantJobBytes:  0,
			wantHasScalar: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			job, mt, catalog, imports := newImportMeteringJob(t, internalpb.ImportVersion_ImportVersionV3, "")
			_, err := addImportSegment(ctx, mt, 10, 1, 1, 100, 1, "ch1", datapb.SegmentLevel_L1, storage.StorageV3, 0)
			require.NoError(t, err)

			task := NewImportTaskV3(&datapb.ImportTaskV3{
				JobId: 1, TaskId: 1, CollectionId: 100, NodeId: 7, RunId: 1,
				State:     datapb.ImportTaskStateV2_InProgress,
				SegmentId: 10,
			}, imports, mt, nil)
			require.NoError(t, imports.AddTask(ctx, task))

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryImportV3(int64(7), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
				State: datapb.ImportTaskStateV2_Completed,
				Segments: []*datapb.ImportTaskV3Result{{
					Rows:              10,
					ManifestPath:      manifest,
					LogicalWriteBytes: tc.reportedBytes,
					Statistics: &datapb.Statistics{
						InsertBinlogSize:  128,
						TimestampFrom:     1,
						TimestampTo:       100,
						FieldLogicalSizes: tc.legacySizes, //nolint:staticcheck
					},
				}},
			}, nil).Once()

			task.QueryTaskOnWorker(cluster)

			// SegmentInfo must never retain FieldLogicalSizes even when old worker sent them.
			seg := mt.GetSegment(ctx, 10)
			require.Equal(t, commonpb.SegmentState_Flushed, seg.GetState())
			require.Nil(t, seg.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
			require.Empty(t, seg.GetFieldLogicalSizesManifest())  //nolint:staticcheck

			// Reload ImportMeta to simulate DataCoord restart before job transition.
			reloaded, err := NewImportMeta(ctx, catalog, nil, mt)
			require.NoError(t, err)
			savedTask := reloaded.GetTask(ctx, 1)
			gotBytes, _, hasScalar := taskLogicalWriteMetering(savedTask)
			require.Equal(t, tc.wantHasScalar, hasScalar)
			if tc.wantHasScalar {
				require.Equal(t, tc.wantJobBytes, gotBytes)
			}

			checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: reloaded}
			require.NoError(t, importingHandler{}.Handle(newImportV3JobContext(checker, reloaded.GetJob(ctx, job.GetJobID()))))
			gotJob := reloaded.GetJob(ctx, job.GetJobID())
			require.Equal(t, internalpb.ImportJobState_IndexBuilding, gotJob.GetState())
			require.Equal(t, tc.wantJobBytes, gotJob.GetLogicalWriteBytes())
		})
	}
}

// TestMixedOldAndNewWorkersInSameImportJob verifies a single V2 or V3 job
// executing concurrently on both an old worker (FieldLogicalSizes) and a new
// worker (scalar LogicalWriteBytes) sums both tasks cleanly and strips all segments.
func TestMixedOldAndNewWorkersInSameImportJob(t *testing.T) {
	for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
		t.Run(version.String(), func(t *testing.T) {
			ctx := t.Context()
			job, mt, _, imports := newImportMeteringJob(t, version, "")
			_, err := addImportSegment(ctx, mt, 10, 1, 1, 100, 1, "ch1", datapb.SegmentLevel_L1, storage.StorageV3, 0)
			require.NoError(t, err)
			_, err = addImportSegment(ctx, mt, 20, 1, 2, 100, 1, "ch1", datapb.SegmentLevel_L1, storage.StorageV3, 0)
			require.NoError(t, err)

			m10 := packed.MarshalManifestPath("files/insert_log/100/1/10", 1)
			m20 := packed.MarshalManifestPath("files/insert_log/100/1/20", 1)
			legacySizes := &datapb.FieldLogicalSizes{
				Version: 1, RowCount: 10, Fields: map[int64]*datapb.FieldLogicalSize{100: {PayloadBytes: 80}},
			}
			cluster := session.NewMockCluster(t)
			if version == internalpb.ImportVersion_ImportVersionV2 {
				tOld := &Task{meta: mt, ImportMeta: imports, Tr: timerecord.NewTimeRecorder("old")}
				tOld.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 1, CollectionID: 100, NodeID: 7, State: datapb.ImportTaskStateV2_InProgress, SegmentIDs: []int64{10}})
				tNew := &Task{meta: mt, ImportMeta: imports, Tr: timerecord.NewTimeRecorder("new")}
				tNew.Task.Store(&datapb.ImportTaskV2{JobID: 1, TaskID: 2, CollectionID: 100, NodeID: 8, State: datapb.ImportTaskStateV2_InProgress, SegmentIDs: []int64{20}})
				require.NoError(t, imports.AddTask(ctx, tOld))
				require.NoError(t, imports.AddTask(ctx, tNew))

				cluster.EXPECT().QueryImport(int64(7), mock.Anything).Return(&datapb.QueryImportResponse{
					State: datapb.ImportTaskStateV2_Completed,
					ImportSegmentsInfo: []*datapb.ImportSegmentInfo{{
						SegmentID: 10, ImportedRows: 10, ManifestPath: m10,
						Stats: &datapb.Statistics{InsertBinlogSize: 64, TimestampFrom: 1, TimestampTo: 10, FieldLogicalSizes: legacySizes}, //nolint:staticcheck
					}},
				}, nil).Once()
				cluster.EXPECT().QueryImport(int64(8), mock.Anything).Return(&datapb.QueryImportResponse{
					State: datapb.ImportTaskStateV2_Completed,
					ImportSegmentsInfo: []*datapb.ImportSegmentInfo{{
						SegmentID: 20, ImportedRows: 20, ManifestPath: m20,
						LogicalWriteBytes: proto.Int64(160),
						Stats:             &datapb.Statistics{InsertBinlogSize: 64, TimestampFrom: 1, TimestampTo: 10},
					}},
				}, nil).Once()

				tOld.QueryTaskOnWorker(cluster)
				tNew.QueryTaskOnWorker(cluster)
				(&Checker{Ctx: ctx, Meta: mt, ImportMeta: imports}).CheckImportingJob(imports.GetJob(ctx, job.GetJobID()))
			} else {
				tOld := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 1, CollectionId: 100, NodeId: 7, RunId: 1, State: datapb.ImportTaskStateV2_InProgress, SegmentId: 10}, imports, mt, nil)
				tNew := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 2, CollectionId: 100, NodeId: 8, RunId: 1, State: datapb.ImportTaskStateV2_InProgress, SegmentId: 20}, imports, mt, nil)
				require.NoError(t, imports.AddTask(ctx, tOld))
				require.NoError(t, imports.AddTask(ctx, tNew))

				cluster.EXPECT().QueryImportV3(int64(7), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
					State: datapb.ImportTaskStateV2_Completed,
					Segments: []*datapb.ImportTaskV3Result{{
						Rows: 10, ManifestPath: m10,
						Statistics: &datapb.Statistics{InsertBinlogSize: 64, TimestampFrom: 1, TimestampTo: 10, FieldLogicalSizes: legacySizes}, //nolint:staticcheck
					}},
				}, nil).Once()
				cluster.EXPECT().QueryImportV3(int64(8), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
					State: datapb.ImportTaskStateV2_Completed,
					Segments: []*datapb.ImportTaskV3Result{{
						Rows: 20, ManifestPath: m20, LogicalWriteBytes: proto.Int64(160),
						Statistics: &datapb.Statistics{InsertBinlogSize: 64, TimestampFrom: 1, TimestampTo: 10},
					}},
				}, nil).Once()

				tOld.QueryTaskOnWorker(cluster)
				tNew.QueryTaskOnWorker(cluster)
				checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: imports}
				require.NoError(t, importingHandler{}.Handle(newImportV3JobContext(checker, imports.GetJob(ctx, job.GetJobID()))))
			}

			require.EqualValues(t, 240, imports.GetJob(ctx, job.GetJobID()).GetLogicalWriteBytes())
			for _, segID := range []int64{10, 20} {
				require.Nil(t, mt.GetSegment(ctx, segID).GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
				require.Empty(t, mt.GetSegment(ctx, segID).GetFieldLogicalSizesManifest())  //nolint:staticcheck
			}
		})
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
				job := NewJob(&datapb.ImportJob{
					JobID: int64(id + 1), CollectionID: 100, Version: version,
					State: internalpb.ImportJobState_Committing, LogicalWriteBytes: bytes,
				})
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
