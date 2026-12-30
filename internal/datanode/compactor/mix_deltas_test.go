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
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func replayTestAge(v int64) *messagespb.UpdateAssignment {
	return &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: v}}},
		},
	}
}

func replayTestNull(id int64) *messagespb.UpdateAssignment {
	return &messagespb.UpdateAssignment{FieldId: id, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}
}

func replayTestRow(ts uint64, keys []int64, a ...*messagespb.UpdateAssignment) deltacodec.Row {
	return deltacodec.Row{
		TimeTick:    ts,
		Operation:   deltacodec.Update,
		PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}},
		Assignments: a,
	}
}

func replayTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{Name: "pk", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{Name: "age", FieldID: 101, DataType: schemapb.DataType_Int64, Nullable: true},
		{Name: "name", FieldID: 102, DataType: schemapb.DataType_VarChar, Nullable: true},
		{Name: "ts", FieldID: 1, DataType: schemapb.DataType_Int64},
		{Name: "row_id", FieldID: 0, DataType: schemapb.DataType_Int64},
	}}
}

func replayTestInt(v ...int64) arrow.Array {
	b := array.NewInt64Builder(memory.DefaultAllocator)
	defer b.Release()
	b.AppendValues(v, nil)
	return b.NewArray()
}

func replayTestStr(v ...string) arrow.Array {
	b := array.NewStringBuilder(memory.DefaultAllocator)
	defer b.Release()
	b.AppendValues(v, nil)
	return b.NewArray()
}

func replayTestBase(t *testing.T) *materializerTestRecord {
	r := &materializerTestRecord{len: 6, columns: map[int64]arrow.Array{
		100: replayTestInt(1, 2, 3, 4, 5, 6), 101: replayTestInt(10, 20, 30, 40, 50, 60), 102: replayTestStr("x", "y", "z", "a", "b", "c"), 1: replayTestInt(100, 100, 100, 290, 300, 100), 0: replayTestInt(11, 22, 33, 44, 55, 66),
	}}
	t.Cleanup(func() { releaseArrowArrays(r.columns) })
	return r
}

type replayTestReader struct{ r storage.Record }

func (p *replayTestReader) Next() (storage.Record, error) {
	if p.r == nil {
		return nil, io.EOF
	}
	r := p.r
	p.r = nil
	return r, nil
}

func (p *replayTestReader) Close() error { return nil }

func captureReplayLimits(t *testing.T) func(string, int64) {
	var mu sync.Mutex
	var limits []uint64
	var next func(*updateBatch, *mixDeltas, uint64, bool) (storage.Record, error)
	patch := mockey.Mock((*updateBatch).next).Origin(&next).To(func(b *updateBatch, d *mixDeltas, limit uint64, visibility bool) (storage.Record, error) {
		mu.Lock()
		limits = append(limits, limit)
		mu.Unlock()
		return next(b, d, limit, visibility)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return func(name string, expected int64) {
		mu.Lock()
		defer mu.Unlock()
		require.NotEmpty(t, limits)

		for _, got := range limits {
			if got != uint64(expected) {
				t.Errorf("%s replay limit %d, want %d", name, got, expected)
				break
			}
		}
		limits = nil
	}
}

func TestDeltaMergePaths(t *testing.T) {
	paramtable.Init()
	opens, stopObserving := observeDeltaReaders(t)
	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := replayTestSchema()
	plan := &datapb.CompactionPlan{
		Schema:                 schema,
		Channel:                "p1_1v0",
		MaxSize:                1 << 20,
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 10, End: 20},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 5, End: 9},
	}
	seg := &datapb.CompactionSegmentBinlogs{SegmentID: 1, PartitionID: 1, CollectionID: 1, CommitTimestamp: 200}
	plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{seg}
	upd := filepath.Join(dir, "updates")
	del := filepath.Join(dir, "deletes")
	layout := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     plan.Channel,
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}, {ID: 102, Type: schemapb.DataType_VarChar}},
	}
	_, err := storage.WriteMutationDeltaBinlog(ctx, upd, storage.MutationDelta{Layout: layout, Rows: []deltacodec.Row{
		replayTestRow(290, []int64{1, 3, 4, 5, 999}, replayTestAge(77)), replayTestRow(250, []int64{1}, replayTestNull(102)), replayTestRow(220, []int64{1}, replayTestAge(5)), replayTestRow(150, []int64{2}, replayTestAge(8)), replayTestRow(200, []int64{6}, replayTestAge(999)),
	}}, cfg, nil)
	require.NoError(t, err)
	w, err := storage.NewDeltalogWriter(ctx, 1, 1, 1, 10, schemapb.DataType_Int64, del, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
	require.NoError(t, err)
	rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(3), storage.NewInt64PrimaryKey(2), storage.NewInt64PrimaryKey(3)}, []uint64{310, 150, 120})
	require.NoError(t, err)
	defer rec.Release()
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	opts := []storage.RwOption{storage.WithStorageConfig(cfg)}
	seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: upd, UpdateKeys: 9, EntriesNum: 5}}}}
	d, err := loadMixDeltas(ctx, plan, seg, schema.Fields[0], time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, opts...)
	require.NoError(t, err)
	require.Equal(t, uint64(290), d.updates[int64(1)][101].ts)
	require.Same(t, d.updates[int64(1)][101].literal, d.updates[int64(3)][101].literal)
	require.NotContains(t, d.updates, int64(2))
	require.NotContains(t, d.updates, int64(6))
	dropped := proto.Clone(plan).(*datapb.CompactionPlan)
	dropped.Schema.Fields = append(dropped.Schema.Fields[:2], dropped.Schema.Fields[3:]...)
	_, err = loadMixDeltas(ctx, dropped, seg, schema.Fields[0], time.Now(), newUpdateProjection(dropped.GetSchema()), 4<<20, opts...)
	require.ErrorIs(t, err, merr.ErrCollectionSchemaVersionNotReady)
	dropped.Schema.Properties = []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "102"}}
	d, err = loadMixDeltas(ctx, dropped, seg, schema.Fields[0], time.Now(), newUpdateProjection(dropped.GetSchema()), 4<<20, opts...)
	require.NoError(t, err)
	require.Len(t, d.updates[int64(1)], 1)
	seg.Deltalogs = nil
	seg.Manifest = "fixture"
	mockGet := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: del, EntriesNum: 3}, {LogPath: upd, EntriesNum: 5}}}}, nil).Build()
	defer mockGet.UnPatch()
	projected, err := loadMixDeltas(ctx, dropped, seg, schema.Fields[0], time.Now(), newUpdateProjection(dropped.GetSchema()), 4<<20, opts...)
	require.NoError(t, err)
	require.Len(t, projected.updates[int64(1)], 1)
	allDropped := proto.Clone(dropped).(*datapb.CompactionPlan)
	allDropped.Schema.Fields = allDropped.Schema.Fields[:1]
	projected, err = loadMixDeltas(ctx, allDropped, seg, schema.Fields[0], time.Now(), newUpdateProjection(allDropped.GetSchema()), 4<<20, opts...)
	require.NoError(t, err)
	require.Empty(t, projected.updates)
	src := replayTestBase(t)
	mockRead := mockey.Mock(newTextDecodedCompactionSegmentRecordReader).To(func(context.Context, *datapb.CompactionSegmentBinlogs, *schemapb.CollectionSchema, *indexpb.StorageConfig, []packed.TextColumnConfig, ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
		return &replayTestReader{r: src}, collectionSchemaFields(schema), nil
	}).Build()
	defer mockRead.UnPatch()
	var pks, ages, times []int64
	var nulls []bool
	mockWrite := mockey.Mock((*MultiSegmentWriter).write).To(func(_ *MultiSegmentWriter, r storage.Record, _ onSegmentWrite) error {
		for i := range r.Len() {
			pks = append(pks, r.Column(100).(*array.Int64).Value(i))
			ages = append(ages, r.Column(101).(*array.Int64).Value(i))
			times = append(times, r.Column(1).(*array.Int64).Value(i))
			nulls = append(nulls, r.Column(102).IsNull(i))
		}
		return nil
	}).Build()
	defer mockWrite.UnPatch()
	params := compaction.GenParams()
	params.StorageConfig = cfg
	params.BinLogMaxSize = 64 << 20
	plan.ReadBasisBytes = 64 << 20
	budget := taskcost.NewBudget(plan.ReadBasisBytes)
	checkLimits := captureReplayLimits(t)
	bio := mock_util.NewMockBinlogIO(t)
	task := &mixCompactionTask{
		tr:               timerecord.NewTimeRecorder("replay"),
		sortByFieldIDs:   []int64{100},
		collectionID:     1,
		partitionID:      1,
		maxRows:          100,
		plan:             plan,
		binlogIO:         bio,
		currentTime:      time.Now(),
		compactionParams: params,
	}
	for _, sort := range []bool{false, true} {
		pks = nil
		ages = nil
		times = nil
		nulls = nil
		if sort {
			_, err = task.mergeSortMultipleSegments(ctx, &compactionTextIndexes{})
			require.NoError(t, err)
			checkLimits("MergeSort", budget.ReadBatchBytes(1))
		} else {
			_, err = task.mergeSplit(ctx)
			require.NoError(t, err)
			checkLimits("MergeSplit", budget.ReadBatchBytes(1))
		}
		require.Equal(t, []int64{1, 2, 4, 5, 6}, pks)
		require.Equal(t, []int64{77, 20, 40, 50, 60}, ages)
		require.Equal(t, []int64{200, 200, 200, 200, 200}, times)
		require.Equal(t, []bool{true, false, false, false, false}, nulls)
		require.EqualValues(t, 10, src.Column(101).(*array.Int64).Value(0))
	}
	var opened []string
	for _, open := range *opens {
		require.Nil(t, open.schema)
		opened = append(opened, open.path)
	}
	require.Equal(t, []string{upd, upd, upd, del, upd, del, upd, del, upd, del, upd}, opened)
	stopObserving()
	plan.SegmentBinlogs = nil
	for i := range 4 {
		clone := proto.Clone(seg).(*datapb.CompactionSegmentBinlogs)
		clone.SegmentID = int64(i + 1)
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, clone)
	}
	for _, basis := range []int64{64 << 20, 512 << 20} {
		plan.ReadBasisBytes = basis
		pks = nil
		_, err = task.mergeSortMultipleSegments(ctx, &compactionTextIndexes{})
		require.NoError(t, err)
		checkLimits("MergeSort-4", taskcost.NewBudget(basis).ReadBatchBytes(4))
		require.Len(t, pks, 20)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = loadMixDeltas(cancelCtx, plan, seg, schema.Fields[0], time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, opts...)
	require.ErrorIs(t, err, context.Canceled)
}

func TestDeltaTTLAndConflicts(t *testing.T) {
	s := replayTestSchema()
	replayTestUseTTL(s)
	d := &mixDeltas{
		schema:       s,
		projection:   newUpdateProjection(s),
		pkField:      s.Fields[0],
		EntityFilter: compaction.NewEntityFilter(nil, 0, time.UnixMicro(100), 0),
	}
	require.NoError(t, d.addUpdates(storage.MutationDelta{
		Rows: []deltacodec.Row{replayTestRow(150, []int64{1, 2, 3}, replayTestAge(80)), replayTestRow(150, []int64{1}, replayTestAge(80))},
	}))
	src := replayTestBase(t)
	src.columns[103] = replayTestInt(90, 100, 101, 99, 120, 200)
	reader := d.wrapReader(t.Context(), &replayTestReader{r: src}, 1<<20, getTTLFieldID(d.schema), nil)
	defer reader.Close()
	record, err := reader.Next()
	require.NoError(t, err)
	out := record.(*materializedRecord).computed
	require.Equal(t, []int64{10, 20, 80, 40, 50, 60}, out[101].(*array.Int64).Int64Values())
	require.True(t, d.isFiltered(src, 0))
	require.True(t, d.isFiltered(src, 1))
	require.Equal(t, 2, d.GetExpiredCount())
	require.Error(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(150, []int64{1}, replayTestAge(88))}}))
}

func TestDeltaVarCharArraysAndTime(t *testing.T) {
	paramtable.Init()

	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	s := replayTestSchema()
	s.Fields[0].DataType = schemapb.DataType_VarChar
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "binary", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}, &schemapb.FieldSchema{FieldID: 104, Name: "list", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}, &schemapb.FieldSchema{FieldID: 105, Name: "when", DataType: schemapb.DataType_Timestamptz})
	p := &datapb.CompactionPlan{Schema: s, Channel: "p1_1v0"}
	layout := deltacodec.Layout{CollectionID: 1, PartitionID: 1, VChannel: p.Channel, PKType: schemapb.DataType_VarChar}
	for _, f := range s.Fields[5:] {
		layout.Fields = append(layout.Fields, deltacodec.Field{ID: f.FieldID, Type: f.DataType, Element: f.ElementType, ElementNullable: &f.ElementNullable})
	}
	arr := func(id int64, valid []bool) *messagespb.UpdateAssignment {
		return &messagespb.UpdateAssignment{
			FieldId: id,
			Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ArrayValue{
					ArrayValue: &schemapb.ScalarField{ValidData: valid, Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7, 0, 9}}}},
				},
			},
		}
	}
	plain, native := arr(103, nil), arr(104, []bool{true, false, true})
	stamp := &messagespb.UpdateAssignment{
		FieldId: 105,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: 123456}}},
		},
	}
	row := replayTestRow(100, nil, plain, native, stamp)
	row.PrimaryKeys = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"茶", "other"}}}}
	path := filepath.Join(dir, "array")
	_, err := storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: layout, Rows: []deltacodec.Row{row}}, cfg, nil)
	require.NoError(t, err)
	seg := &datapb.CompactionSegmentBinlogs{
		CollectionID: 1,
		PartitionID:  1,
		SegmentID:    1,
		Deltalogs:    []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 1, UpdateKeys: 2}, {LogPath: "legacy"}}}},
	}
	rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewVarCharPrimaryKey("other")}, []uint64{110})
	require.NoError(t, err)
	defer rec.Release()
	var legacy []byte
	w, err := storage.NewDeltalogWriter(ctx, 1, 1, 1, 2, schemapb.DataType_VarChar, "legacy", storage.WithUploader(func(ctx context.Context, kvs map[string][]byte) error { legacy = kvs["legacy"]; return nil }))
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	require.NotEmpty(t, legacy)
	d, err := loadMixDeltas(ctx, p, seg, s.Fields[0], time.Now(), newUpdateProjection(p.GetSchema()), 4<<20, storage.WithStorageConfig(cfg), storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
		require.Equal(t, []string{"legacy"}, paths)
		return [][]byte{legacy}, nil
	}))
	require.NoError(t, err)
	src := &materializerTestRecord{len: 2, columns: map[int64]arrow.Array{1: replayTestInt(50, 50), 100: replayTestStr("茶", "other"), 105: replayTestInt(0, 1)}}
	defer releaseArrowArrays(src.columns)
	for _, f := range s.Fields[5:7] {
		dt, err := storage.ArrowTypeForField(f)
		require.NoError(t, err)
		b := array.NewBuilder(memory.DefaultAllocator, dt)
		b.AppendNulls(2)
		src.columns[f.FieldID] = b.NewArray()
		b.Release()
	}
	reader := d.wrapReader(t.Context(), &replayTestReader{r: src}, 1<<20, getTTLFieldID(d.schema), nil)
	defer reader.Close()
	record, err := reader.Next()
	require.NoError(t, err)
	out := record.(*materializedRecord).computed
	sf := &schemapb.ScalarField{}
	require.NoError(t, proto.Unmarshal(out[103].(*array.Binary).Value(0), sf))
	require.True(t, proto.Equal(plain.Literal.GetArrayValue(), sf))
	nf, err := storage.DeserializeNativeArrayRow(out[104], 0, s.Fields[6])
	require.NoError(t, err)
	require.True(t, proto.Equal(native.Literal.GetArrayValue(), nf))
	require.Equal(t, []int64{123456, 1}, out[105].(*array.Int64).Int64Values())
	require.True(t, d.isFiltered(src, 1))
	require.False(t, d.isFiltered(src, 0))
	require.Equal(t, 1, d.GetDeletedCount())
}

func TestDeltaRejectMalformed(t *testing.T) {
	s := replayTestSchema()
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0]}
	require.Error(t, d.addUpdates(storage.MutationDelta{Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 100, Type: schemapb.DataType_Int64}}}}))
	a := replayTestInt(7)
	defer a.Release()
	_, err := storage.ApplyMutationLiterals(a, s.Fields[0], []typeutil.Pair[int, *schemapb.UpdateLiteral]{typeutil.NewPair(0, replayTestNull(100).Literal)}, 0)
	require.Error(t, err)
	plan := &datapb.CompactionPlan{Schema: s, Channel: "v"}
	seg := &datapb.CompactionSegmentBinlogs{Manifest: "m", CollectionID: 1, PartitionID: 1}
	pathsMock := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "bad", EntriesNum: 1}}}}, nil).Build()
	defer pathsMock.UnPatch()
	for _, version := range []string{"missing", "", "999"} {
		md := arrow.MetadataFrom(map[string]string{"delta_format_version": version})
		schema := arrow.NewSchema([]arrow.Field{{Name: "keys", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)}, {Name: "ts", Type: arrow.PrimitiveTypes.Int64}}, &md)
		if version == "missing" {
			schema = arrow.NewSchema(schema.Fields(), nil)
		}
		closed := 0
		closeMock := mockey.Mock((*packed.PackedReader).Close).To(func(*packed.PackedReader) error { closed++; return nil }).Build()
		mockNew := mockey.Mock(packed.NewPackedReaderWithExtfs).Return(&packed.PackedReader{}, nil).Build()
		mockSchema := mockey.Mock((*packed.PackedReader).Schema).Return(schema).Build()
		_, err := loadMixDeltas(t.Context(), plan, seg, s.Fields[0], time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, storage.WithStorageConfig(&indexpb.StorageConfig{StorageType: "local"}))
		mockNew.UnPatch()
		mockSchema.UnPatch()
		closeMock.UnPatch()
		require.Equal(t, 1, closed)
		require.Error(t, err)
	}
}

func TestDeltaDeleteOnlyAndReaderProgress(t *testing.T) {
	s := replayTestSchema()
	plan := &datapb.CompactionPlan{Schema: s, PluginContext: []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "not-a-cipher-key"}}}
	d, err := loadMixDeltas(t.Context(), plan, &datapb.CompactionSegmentBinlogs{}, s.Fields[0], time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20)
	require.NoError(t, err)
	src := replayTestBase(t)
	require.False(t, d.isFiltered(src, 0))
	mat, err := NewRecordMaterializer(s, nil, nil)
	require.NoError(t, err)
	require.False(t, mat.hasMaterialization())
	d.EntityFilter = compaction.NewEntityFilter(map[any]uint64{int64(1): 150}, 0, time.Now(), 0)
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(180, []int64{1, 2}, replayTestAge(99))}}))
	defer mat.Close()
	for _, ts := range []int64{100, 160, 200} {
		base := &materializerTestRecord{columns: map[int64]arrow.Array{100: replayTestInt(1), 1: replayTestInt(ts), 101: replayTestInt(12)}, len: 1}
		reader := d.wrapReader(t.Context(), &replayTestReader{r: base}, 1024, getTTLFieldID(d.schema), nil)
		r, err := reader.Next()
		require.NoError(t, err)
		require.Equal(t, ts == 100, d.isFiltered(r, 0))
		if ts == 160 {
			require.EqualValues(t, 99, r.Column(101).(*array.Int64).Value(0))
		} else {
			require.EqualValues(t, 12, r.Column(101).(*array.Int64).Value(0))
		}
		require.NoError(t, reader.Close())
		releaseArrowArrays(base.columns)
	}
	require.Equal(t, 1, d.GetDeletedCount())
}

func TestDeltaV3DeleteOnlyMatchesExistingReader(t *testing.T) {
	paramtable.Init()
	opens, stopObserving := observeDeltaReaders(t)
	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	s := replayTestSchema()
	s.Fields[0].DataType = schemapb.DataType_VarChar
	plan := &datapb.CompactionPlan{Schema: s, Channel: "v"}
	seg := &datapb.CompactionSegmentBinlogs{SegmentID: 1, CollectionID: 1, PartitionID: 1, Manifest: "manifest"}
	paths := []string{filepath.Join(dir, "d1"), filepath.Join(dir, "d2")}
	for i, path := range paths {
		w, err := storage.NewDeltalogWriter(ctx, 1, 1, 1, 10, schemapb.DataType_VarChar, path, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
		require.NoError(t, err)
		rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewVarCharPrimaryKey("茶"), storage.NewVarCharPrimaryKey("other")}, []uint64{[]uint64{500, 100}[i], []uint64{120, 310}[i]})
		require.NoError(t, err)
		require.NoError(t, w.Write(rec))
		rec.Release()
		require.NoError(t, w.Close())
	}
	mockGet := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: paths[0], EntriesNum: 2}, {LogPath: paths[1], EntriesNum: 2}}}}, nil).Build()
	defer mockGet.UnPatch()
	expected, err := compaction.ComposeDeleteFromDeltalogs(ctx, schemapb.DataType_VarChar, seg, storage.WithStorageConfig(cfg))
	require.NoError(t, err)
	require.Equal(t, map[any]uint64{"茶": 500, "other": 310}, expected)
	*opens = nil
	d, err := loadMixDeltas(ctx, plan, seg, s.Fields[0], time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, storage.WithStorageConfig(cfg))
	require.NoError(t, err)
	require.Empty(t, d.updates)
	require.Equal(t, 2, d.GetDeltalogDeleteCount())
	for key, ts := range expected {
		require.True(t, d.Filtered(key, ts-1, -1))
		require.False(t, d.Filtered(key, ts, -1))
	}

	var opened []string
	for _, op := range *opens {
		require.Nil(t, op.schema)
		opened = append(opened, op.path)
	}
	stopObserving()
	require.Equal(t, paths, opened)
	plan.PluginContext = []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:dGVzdA=="}}
	stop := errors.New("stop before reading the encrypted file")
	defer mockey.Mock(packed.NewPackedReaderWithExtfs).To(func(_ []string, _ *arrow.Schema, _ int64, _ *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext, _ packed.ExternalReaderContext, _ ...packed.ReaderOption) (*packed.PackedReader, error) {
		require.NotNil(t, plugin)
		require.EqualValues(t, 17, plugin.GetEncryptionZoneId())
		require.EqualValues(t, 1, plugin.GetCollectionId())
		return nil, stop
	}).Build().UnPatch()
	_, err = loadMixDeltas(ctx, plan, seg, s.Fields[0], time.Now(), newUpdateProjection(s), 4<<20, storage.WithStorageConfig(cfg))
	require.ErrorIs(t, err, stop)
}

type replayTestCountingRecord struct {
	*materializerTestRecord
	reads map[int64]int
}

func (r *replayTestCountingRecord) Column(id storage.FieldID) arrow.Array {
	r.reads[id]++
	return r.materializerTestRecord.Column(id)
}

func TestDeltaFilterColumnsPerRecord(t *testing.T) {
	for _, tt := range []struct {
		name                  string
		updates, varchar, ttl bool
	}{
		{"delete", false, false, false},
		{"delete-varchar-ttl", false, true, true},
		{"update-ttl", true, false, true},
		{"update-varchar", true, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			schema := replayTestSchema()
			var deleted, updated any = int64(1), int64(2)
			if tt.varchar {
				schema.Fields[0].DataType = schemapb.DataType_VarChar
				deleted, updated = "a", "b"
			}
			d := &mixDeltas{
				schema:       schema,
				projection:   newUpdateProjection(schema),
				pkField:      schema.Fields[0],
				EntityFilter: compaction.NewEntityFilter(map[any]uint64{deleted: 150}, 0, time.UnixMicro(100), 0),
			}
			if tt.ttl {
				replayTestUseTTL(schema)
			}
			if tt.updates {
				d.projection = newUpdateProjection(schema)
				d.updates = map[any]map[int64]*cellUpdate{updated: {101: {ts: 160, literal: replayTestAge(99).GetLiteral()}}}
			}
			mat, err := NewRecordMaterializer(schema, nil, nil)
			require.NoError(t, err)
			defer mat.Close()
			for batch := 0; batch < 2; batch++ {
				cols := map[int64]arrow.Array{101: replayTestInt(10, 20, 30)}
				if tt.varchar {
					if batch == 0 {
						cols[100] = replayTestStr("a", "b", "c")
					} else {
						cols[100] = replayTestStr("b", "c", "a")
					}
				} else {
					if batch == 0 {
						cols[100] = replayTestInt(1, 2, 3)
					} else {
						cols[100] = replayTestInt(2, 3, 1)
					}
				}
				if batch == 0 {
					cols[1] = replayTestInt(100, 100, 100)
				} else {
					cols[1] = replayTestInt(170, 170, 170)
				}
				if tt.ttl {
					if batch == 0 {
						cols[103] = replayTestInt(200, 200, 90)
					} else {
						cols[103] = replayTestInt(200, 90, 200)
					}
				}
				rec := &replayTestCountingRecord{&materializerTestRecord{columns: cols, len: 3}, make(map[int64]int)}
				reader := d.wrapReader(t.Context(), &replayTestReader{r: rec}, 1024, getTTLFieldID(d.schema), nil)
				r, err := reader.Next()
				require.NoError(t, err)
				for _, id := range []int64{100, 1, 103} {
					expected := 0
					if tt.updates && (id != 103 || tt.ttl) {
						expected = 1
					}
					require.Equal(t, expected, rec.reads[id])
				}
				for i := range r.Len() {
					want := batch == 0 && i == 0 || tt.ttl && i == 2-batch
					require.Equal(t, want, d.isFiltered(r, i))
				}
				if tt.updates {
					want := []int64{10, 20, 30}
					if batch == 0 {
						want[1] = 99
					}
					require.Equal(t, want, r.Column(101).(*array.Int64).Int64Values())
				}
				require.NoError(t, reader.Close())
				releaseArrowArrays(cols)
			}
			require.Equal(t, 1, d.GetDeletedCount())
			if tt.ttl {
				require.Equal(t, 2, d.GetExpiredCount())
			} else {
				require.Zero(t, d.GetExpiredCount())
			}
		})
	}
}

type replayTestSink struct {
	storage.BinlogRecordWriter
	onWrite func(storage.Record) error
}

func (s *replayTestSink) Write(r storage.Record) error { return s.onWrite(r) }

func (s *replayTestSink) Close() error { return nil }

func (s *replayTestSink) GetStatsBlobSize() int64 { return 0 }

func (s *replayTestSink) GetLogs() (map[int64]*datapb.FieldBinlog, *datapb.FieldBinlog, map[int64]*datapb.FieldBinlog, string, []int64) {
	return nil, nil, nil, "output", nil
}

func TestDeltaSortAndBumpReplay(t *testing.T) {
	paramtable.Init()

	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := replayTestSchema()
	segment := &datapb.CompactionSegmentBinlogs{
		SegmentID:       17,
		CollectionID:    1,
		PartitionID:     1,
		InsertChannel:   "v",
		Manifest:        "source",
		StorageVersion:  storage.StorageV3,
		CommitTimestamp: 200,
	}
	plan := &datapb.CompactionPlan{
		Channel:                "v",
		Schema:                 schema,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{segment},
		TotalRows:              6,
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 11, End: 111},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 99, End: 100},
	}
	params := compaction.Params{StorageConfig: cfg, BinLogMaxSize: 64 << 20, StorageVersion: storage.StorageV3}
	plan.ReadBasisBytes = 128
	var write func(*updateRecordWriter, storage.Record) error
	var limits []uint64
	defer mockey.Mock((*updateRecordWriter).Write).Origin(&write).To(func(w *updateRecordWriter, rec storage.Record) error {
		limits = append(limits, w.limit)
		return write(w, rec)
	}).Build().UnPatch()
	path := filepath.Join(dir, "upd")
	l := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "v",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}, {ID: 102, Type: schemapb.DataType_VarChar}},
	}
	_, err := storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: l, Rows: []deltacodec.Row{
		replayTestRow(220, []int64{1, 2, 3, 4, 5}, replayTestAge(71)), replayTestRow(290, []int64{2}, replayTestAge(81), replayTestNull(102)), replayTestRow(200, []int64{6}, replayTestAge(111)),
	}}, cfg, nil)
	require.NoError(t, err)
	del := filepath.Join(dir, "del")
	w, err := storage.NewDeltalogWriter(ctx, 1, 1, 17, 10, schemapb.DataType_Int64, del, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
	require.NoError(t, err)
	rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(3), storage.NewInt64PrimaryKey(1)}, []uint64{301, 150})
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	rec.Release()
	require.NoError(t, w.Close())
	lookup := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 3}, {LogPath: del, EntriesNum: 2}}}}, nil).Build()
	defer lookup.UnPatch()
	existing := collectionSchemaFields(schema)
	source := replayTestBase(t)
	rr := mockey.Mock(newTextDecodedCompactionSegmentRecordReader).To(func(context.Context, *datapb.CompactionSegmentBinlogs, *schemapb.CollectionSchema, *indexpb.StorageConfig, []packed.TextColumnConfig, ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
		return &replayTestReader{r: source}, existing, nil
	}).Build()
	defer rr.UnPatch()
	br := mockey.Mock(newCompactionSegmentRecordReaderWithFields).To(func(context.Context, *datapb.CompactionSegmentBinlogs, *schemapb.CollectionSchema, *indexpb.StorageConfig, map[int64]struct{}, ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
		return &replayTestReader{r: source}, existing, nil
	}).Build()
	defer br.UnPatch()
	for _, kind := range []string{"sort", "bump"} {
		t.Run(kind, func(t *testing.T) {
			var ids, ages []int64
			var nulls []bool
			writes := 0
			sink := &replayTestSink{onWrite: func(r storage.Record) error {
				writes++
				for i := range r.Len() {
					ids = append(ids, r.Column(100).(*array.Int64).Value(i))
					ages = append(ages, r.Column(101).(*array.Int64).Value(i))
					nulls = append(nulls, r.Column(102).IsNull(i))
					require.EqualValues(t, 200, r.Column(1).(*array.Int64).Value(i))
				}
				return nil
			}}
			writer := mockey.Mock(storage.NewBinlogRecordWriter).Return(sink, nil).Build()
			defer writer.UnPatch()
			cm := mocks.NewChunkManager(t)
			var result *datapb.CompactionPlanResult
			var err error
			if kind == "sort" {
				// Feed Sort reverse PKs and retain the original TS associated with each PK.
				original := source
				source = &materializerTestRecord{len: 6, columns: map[int64]arrow.Array{
					100: replayTestInt(6, 5, 4, 3, 2, 1), 101: replayTestInt(60, 50, 40, 30, 20, 10), 102: replayTestStr("c", "b", "a", "z", "y", "x"), 1: replayTestInt(100, 300, 290, 100, 100, 100), 0: replayTestInt(66, 55, 44, 33, 22, 11),
				}}
				defer func() { releaseArrowArrays(source.columns); source = original }()
				plan.Type = datapb.CompactionType_SortCompaction
				task := NewSortCompactionTask(ctx, cm, plan, params, []int64{100})
				defer task.cancel()
				result, err = task.sortSegment(ctx, nil)
			} else {
				plan.Type = datapb.CompactionType_BumpSchemaVersionCompaction
				task := NewBumpSchemaVersionCompactionTask(ctx, cm, plan, params)
				defer task.cancel()
				result, err = task.runFullSchemaRewrite(existing)
			}
			require.NoError(t, err)
			require.NotEmpty(t, limits)
			for _, limit := range limits {
				require.EqualValues(t, taskcost.NewBudget(plan.ReadBasisBytes).WriteBufferBytes(1), limit)
			}
			limits = nil
			require.Greater(t, writes, 1)
			require.Equal(t, []int64{1, 2, 4, 5, 6}, ids)
			require.Equal(t, []int64{71, 81, 40, 50, 60}, ages)
			require.Equal(t, []bool{false, true, false, false, false}, nulls)
			require.EqualValues(t, 5, result.Segments[0].NumOfRows)
			require.Empty(t, result.Segments[0].GetDeltalogs())
			require.Zero(t, result.Segments[0].GetStats().GetUpdateNumRows())
		})
	}
}

func TestDeltaBoundedExpansion(t *testing.T) {
	const n = 4096
	limit := uint64(taskcost.NewBudget(64 << 20).ReadBatchBytes(4))
	data := strings.Repeat("z", 32<<10)
	keys := make([]int64, n)
	for i := range keys {
		keys[i] = int64(i + 1)
	}
	s := replayTestSchema()
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0], EntityFilter: compaction.NewEntityFilter(nil, 0, time.Now(), 0)}
	lit := &schemapb.UpdateLiteral{
		Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: data}}},
	}
	require.NoError(t, d.addUpdates(storage.MutationDelta{
		Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 102}}},
		Rows:   []deltacodec.Row{replayTestRow(100, keys, &messagespb.UpdateAssignment{FieldId: 102, Literal: lit})},
	}))
	src := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			100: replayTestInt(keys...),
			101: replayTestInt(keys...),
			1:   replayTestInt(make([]int64, n)...),
			0:   replayTestInt(keys...),
			102: replayTestStr(make([]string, n)...),
		},
	}
	defer releaseArrowArrays(src.columns)
	reader := d.wrapReader(t.Context(), &replayTestReader{r: src}, limit, getTTLFieldID(d.schema), nil)
	defer reader.Close()
	it := storage.NewRecordIterator(reader)
	defer it.Release()
	var rows, batches int
	var peak uint64
	for {
		r, err := it.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		col := r.Column(102).(*array.String)
		sz := storage.ActualSizeInBytes(col.Data())
		require.LessOrEqual(t, sz, uint64(limit))
		peak = max(peak, sz)
		for i := range r.Len() {
			require.EqualValues(t, rows+i+1, r.Column(100).(*array.Int64).Value(i))
			require.Equal(t, data, col.Value(i))
		}
		rows += r.Len()
		batches++
	}

	require.Equal(t, n, rows)
	require.Greater(t, batches, 1)
	require.Zero(t, d.GetDeletedCount())
}

func TestDeltaSingleRowAndWriteFailure(t *testing.T) {
	schema := replayTestSchema()
	d := &mixDeltas{
		schema:       schema,
		projection:   newUpdateProjection(schema),
		pkField:      schema.Fields[0],
		EntityFilter: compaction.NewEntityFilter(nil, 0, time.Now(), 0),
	}
	require.NoError(t, d.addUpdates(storage.MutationDelta{
		Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 101}}},
		Rows:   []deltacodec.Row{replayTestRow(500, []int64{1, 2, 3, 4, 5, 6}, replayTestAge(71))},
	}))
	source := replayTestBase(t)
	writes := 0
	sink := &replayTestSink{onWrite: func(r storage.Record) error {
		writes++
		require.Equal(t, 1, r.Len())
		require.EqualValues(t, writes, r.Column(100).(*array.Int64).Value(0))
		require.EqualValues(t, 71, r.Column(101).(*array.Int64).Value(0))
		if writes == 3 {
			return io.ErrClosedPipe
		}
		return nil
	}}
	w := &updateRecordWriter{ctx: t.Context(), RecordWriter: sink, deltas: d, limit: 1}
	require.ErrorIs(t, w.Write(source), io.ErrClosedPipe)
	require.Equal(t, 3, writes)
	require.EqualValues(t, 10, source.Column(101).(*array.Int64).Value(0))
}

func TestDeltaCancelManifestBetweenFiles(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := &indexpb.StorageConfig{StorageType: "local"}
	schema := replayTestSchema()
	scope := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "v",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	file := &datapb.Binlog{LogPath: "fixture", EntriesNum: 1}
	mockGet := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{file, file}}}, nil).Build()
	defer mockGet.UnPatch()
	enc, err := deltacodec.NewEncoder(scope, nil)
	require.NoError(t, err)
	rec, err := enc.Encode([]deltacodec.Row{replayTestRow(200, []int64{2}, replayTestAge(19))})
	require.NoError(t, err)
	defer rec.Release()
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	mockNew := mockey.Mock(packed.NewPackedReaderWithExtfs).Return(&packed.PackedReader{}, nil).Build()
	defer mockNew.UnPatch()
	mockSchema := mockey.Mock((*packed.PackedReader).Schema).Return(arrow.NewSchema(rec.Schema().Fields(), &md)).Build()
	defer mockSchema.UnPatch()
	readMock := mockey.Mock((*packed.PackedReader).ReadNext).Return(mockey.Sequence(rec, nil).Then(nil, io.EOF)).Build()
	defer readMock.UnPatch()
	closeMock := mockey.Mock((*packed.PackedReader).Close).To(func(*packed.PackedReader) error { cancel(); return nil }).Build()
	defer closeMock.UnPatch()
	err = storage.VisitManifestDeltaFiles(ctx, "fixture", func(f *datapb.Binlog, r *packed.PackedReader) error {
		return storage.VisitManifestMutationDelta(ctx, r, f, scope, deltacodec.NewFieldProjection(schema), func(storage.MutationDelta) error { return nil })
	}, storage.WithStorageConfig(cfg))
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, mockNew.Times())
	require.Equal(t, 1, closeMock.Times())
}

func TestDeltaMergeSortBoundedReaders(t *testing.T) {
	schema := replayTestSchema()
	var readers []storage.RecordReader
	var all []*mixDeltas
	for _, age := range []int64{90, 80} {
		d := &mixDeltas{
			schema:       schema,
			projection:   newUpdateProjection(schema),
			pkField:      schema.Fields[0],
			EntityFilter: compaction.NewEntityFilter(nil, 0, time.Now(), 0),
		}
		require.NoError(t, d.addUpdates(storage.MutationDelta{
			Layout: deltacodec.Layout{Fields: []deltacodec.Field{{ID: 101}}},
			Rows:   []deltacodec.Row{replayTestRow(500, []int64{1, 2, 3, 4, 5, 6}, replayTestAge(age))},
		}))
		reader := d.wrapReader(t.Context(), &replayTestReader{r: replayTestBase(t)}, 18, getTTLFieldID(d.schema), nil)
		defer reader.Close()
		readers = append(readers, reader)
		all = append(all, d)
	}
	var ids, ages []int64
	sink := &replayTestSink{onWrite: func(r storage.Record) error {
		for i := range r.Len() {
			ids = append(ids, r.Column(100).(*array.Int64).Value(i))
			ages = append(ages, r.Column(101).(*array.Int64).Value(i))
		}
		return nil
	}}
	n, err := storage.MergeSort(36, schema, readers, sink, func(r storage.Record, ri, i int) bool {
		require.LessOrEqual(t, r.Len(), 2)
		return !all[ri].isFiltered(r, i)
	}, []int64{100})
	require.NoError(t, err)
	require.Equal(t, 12, n)
	require.Equal(t, []int64{1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6}, ids)
	require.Equal(t, []int64{90, 80, 90, 80, 90, 80, 90, 80, 90, 80, 90, 80}, ages)
}

func TestDeltaNonManifestUpdateCounts(t *testing.T) {
	paramtable.Init()

	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := replayTestSchema()
	plan := &datapb.CompactionPlan{Schema: schema, Channel: "p1_1v0"}
	layout := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     plan.Channel,
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	path := filepath.Join(dir, "two_rows")
	_, err := storage.WriteMutationDeltaBinlog(t.Context(), path, storage.MutationDelta{Layout: layout, Rows: []deltacodec.Row{
		replayTestRow(100, []int64{10, 20, 30}, replayTestAge(41)),
		replayTestRow(120, []int64{10, 40}, replayTestAge(52)),
	}}, cfg, nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		rows, keys int64
		mismatch   bool
	}{
		{"valid", 2, 5, false}, {"short_file", 3, 5, true}, {"wrong_pk_count", 2, 6, true}, {"counted_unique_pks", 2, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := &datapb.Binlog{LogID: 47, LogPath: path, EntriesNum: tc.rows, UpdateKeys: tc.keys}
			seg := &datapb.CompactionSegmentBinlogs{CollectionID: 1, PartitionID: 1, SegmentID: 33, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{file}}}}
			d, err := loadMixDeltas(t.Context(), plan, seg, schema.Fields[0], time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, storage.WithStorageConfig(cfg))
			if tc.mismatch {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.ErrorContains(t, err, "reading segment 33 delta "+path)
				require.ErrorContains(t, err, "UPDATE log 47 has 2 rows and 5 keys")
				require.Nil(t, d)
				return
			}
			require.NoError(t, err)
			require.Len(t, d.updates, 4)
			require.EqualValues(t, 120, d.updates[int64(10)][101].ts)
			require.EqualValues(t, 52, d.updates[int64(10)][101].literal.GetScalarValue().GetLongData())
		})
	}
}

func TestDeltaUnexpectedManifestEOF(t *testing.T) {
	for _, op := range []string{"DELETE", "UPDATE"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			s := replayTestSchema()
			plan := &datapb.CompactionPlan{Channel: "v", Schema: s}
			seg := &datapb.CompactionSegmentBinlogs{CollectionID: 1, PartitionID: 1, Manifest: "fixture"}
			files := []*datapb.Binlog{{LogPath: "good", EntriesNum: 1}, {LogPath: "empty", EntriesNum: 1}, {LogPath: "later", EntriesNum: 1}}
			listing := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: files}}, nil).Build()
			defer listing.UnPatch()
			plain := arrow.NewSchema([]arrow.Field{{Type: arrow.PrimitiveTypes.Int64}, {Type: arrow.PrimitiveTypes.Int64}}, nil)
			bad := plain
			if op == "UPDATE" {
				scope := deltacodec.Layout{
					CollectionID: 1,
					PartitionID:  1,
					VChannel:     "v",
					PKType:       schemapb.DataType_Int64,
					Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
				}
				schema, err := scope.Schema()
				require.NoError(t, err)
				md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
				bad = arrow.NewSchema(schema.Fields(), &md)
			}
			b := array.NewRecordBuilder(memory.DefaultAllocator, plain)
			defer b.Release()
			b.Field(0).(*array.Int64Builder).Append(3)
			b.Field(1).(*array.Int64Builder).Append(5)
			rec := b.NewRecord()
			defer rec.Release()
			open := mockey.Mock(packed.NewPackedReaderWithExtfs).Return(&packed.PackedReader{}, nil).Build()
			defer open.UnPatch()
			schemas := mockey.Mock((*packed.PackedReader).Schema).To(func(*packed.PackedReader) *arrow.Schema {
				if open.Times() == 1 {
					return plain
				}
				return bad
			}).Build()
			defer schemas.UnPatch()
			reads := 0
			next := mockey.Mock((*packed.PackedReader).ReadNext).To(func(*packed.PackedReader) (arrow.Record, error) {
				reads++
				if reads == 1 {
					return rec, nil
				}
				return nil, io.EOF
			}).Build()
			defer next.UnPatch()
			closeMock := mockey.Mock((*packed.PackedReader).Close).Return(nil).Build()
			defer closeMock.UnPatch()
			result, err := loadMixDeltas(ctx, plan, seg, s.Fields[0], time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, storage.WithStorageConfig(&indexpb.StorageConfig{StorageType: "local"}))
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, op+" log empty has 0 rows")
			require.Equal(t, 2, open.Times())
			require.Equal(t, 2, closeMock.Times())
		})
	}
}

func replayTestUseTTL(s *schemapb.CollectionSchema) {
	s.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "expires"}}
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "expires", DataType: schemapb.DataType_Timestamptz})
}

func (d *mixDeltas) isFiltered(r storage.Record, i int) bool {
	var key any
	switch col := r.Column(d.pkField.FieldID).(type) {
	case *array.Int64:
		key = col.Value(i)
	case *array.String:
		key = col.Value(i)
	}
	exp := int64(-1)
	if id := getTTLFieldID(d.schema); id >= 100 {
		col := r.Column(id).(*array.Int64)
		if col.IsValid(i) {
			exp = col.Value(i)
		}
	}
	return d.Filtered(key, uint64(r.Column(1).(*array.Int64).Value(i)), exp)
}
