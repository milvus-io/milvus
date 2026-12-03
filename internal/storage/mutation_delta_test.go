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

package storage

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Exercise the real delta encoder and file statistics with a Go Parquet sink on this host.
func useGoParquetSink(t *testing.T) {
	t.Helper()
	var buf bytes.Buffer
	var path string
	var fw *pqarrow.FileWriter
	open := mockey.Mock(packed.NewPackedWriter).To(func(paths []string, schema *arrow.Schema, _, _ int64, _ []storagecommon.ColumnGroup, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) (*packed.PackedWriter, error) {
		buf.Reset()
		path = paths[0]
		var err error
		fw, err = pqarrow.NewFileWriter(schema, &buf, parquet.NewWriterProperties(), pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
		return &packed.PackedWriter{}, err
	}).Build()
	t.Cleanup(func() { open.UnPatch() })
	write := mockey.Mock((*packed.PackedWriter).WriteRecordBatch).To(func(_ *packed.PackedWriter, rec arrow.Record) error { return fw.Write(rec) }).Build()
	t.Cleanup(func() { write.UnPatch() })
	closeMock := mockey.Mock((*packed.PackedWriter).CloseAndTell).To(func(_ *packed.PackedWriter, _ int) ([]int64, error) {
		if err := fw.Close(); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
			return nil, err
		}
		return []int64{int64(buf.Len())}, nil
	}).Build()
	t.Cleanup(func() { closeMock.UnPatch() })
}

func TestMutationDeltaInvalidIdentityCreatesNoObject(t *testing.T) {
	useGoParquetSink(t)
	paramtable.Init()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}
	for _, tc := range []struct {
		name              string
		collection, scope int64
		channel           string
	}{
		{"empty-channel", 1, 10, ""},
		{"zero-collection", 0, 10, "p_1v0"},
		{"negative-collection", -1, 10, "p_1v0"},
		{"zero-scope", 1, 0, "p_1v0"},
		{"invalid-scope", 1, -2, "p_1v0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, tc.name)
			data := MutationDelta{
				Layout: deltacodec.Layout{CollectionID: tc.collection, VChannel: tc.channel, PartitionID: tc.scope, PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: 105, Type: schemapb.DataType_Int64, Nullable: true}}},
				Rows: []deltacodec.Row{{
					TimeTick: 100, PrimaryKeys: keys, Operation: deltacodec.Update,
					Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}},
				}},
			}
			binlog, err := WriteMutationDeltaBinlog(context.Background(), path, data, cfg, nil)
			require.Error(t, err)
			require.Nil(t, binlog)
			require.NoFileExists(t, path)
		})
	}
}

func TestWideSparseMutationDelta(t *testing.T) {
	useGoParquetSink(t)
	paramtable.Init()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	path := filepath.Join(dir, "wide")
	d := MutationDelta{Layout: deltacodec.Layout{CollectionID: 1, PartitionID: -1, VChannel: "p_1v0", PKType: schemapb.DataType_Int64}}
	for i := 0; i < 20; i++ {
		typ := schemapb.DataType_Int64
		if i >= 10 {
			typ = schemapb.DataType_VarChar
		}
		d.Layout.Fields = append(d.Layout.Fields, deltacodec.Field{ID: int64(i + 105), Type: typ, Nullable: true})
	}
	for i := 0; i < 10000; i++ {
		r := deltacodec.Row{TimeTick: uint64(100 + i), Operation: deltacodec.Update, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{int64(2 * i), int64(2*i + 1)}}}}}
		for j := 0; j < 1+i%2; j++ {
			index := (i + 7*j) % 20
			v := &schemapb.UpdateLiteral{}
			switch {
			case (i+j)%5 == 0:
				v.Value = &schemapb.UpdateLiteral_SetNull{SetNull: true}
			case index < 10:
				v.Value = &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64(i)}}}
			default:
				v.Value = &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: fmt.Sprintf("%032d", i)}}}
			}
			r.Assignments = append(r.Assignments, &messagespb.UpdateAssignment{FieldId: int64(index + 105), Literal: v})
		}
		d.Rows = append(d.Rows, r)
	}
	log, err := WriteMutationDeltaBinlog(ctx, path, d, cfg, nil)
	require.NoError(t, err)

	st, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, st.Size(), log.GetLogSize())
	var expectedBytes int64
	for _, row := range d.Rows {
		expectedBytes += row.MemorySize()
	}
	require.Equal(t, expectedBytes, log.GetMemorySize())
	require.EqualValues(t, 10000, log.GetEntriesNum())
	require.EqualValues(t, 20000, log.GetUpdateKeys())
}

func TestMutationDeltaCancellation(t *testing.T) {
	useGoParquetSink(t)
	paramtable.Init()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	layout := deltacodec.Layout{CollectionID: 1, VChannel: "p_1v0", PartitionID: -1, PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: 105, Type: schemapb.DataType_Int64}}}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	row := deltacodec.Row{Operation: deltacodec.Update, TimeTick: 10, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}}}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	log, err := WriteMutationDeltaBinlog(canceled, filepath.Join(dir, "cancelled"), MutationDelta{Layout: layout, Rows: []deltacodec.Row{row}}, cfg, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, log)
}

func TestMutationDeltaArrayFlags(t *testing.T) {
	useGoParquetSink(t)
	paramtable.Init()
	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	for _, tc := range []struct {
		name   string
		flag   *bool
		target bool
		mixed  bool
	}{
		{"explicit_false", proto.Bool(false), true, false}, {"explicit_true", proto.Bool(true), false, false}, {"legacy_null_in_required_elements", nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arr := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{23}}}}
			if tc.mixed {
				arr.ValidData = []bool{true, false}
			}
			layout := deltacodec.Layout{CollectionID: 1, VChannel: "p_1v0", PartitionID: -1, PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: 105, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, ElementNullable: tc.flag}}}
			row := deltacodec.Row{Operation: deltacodec.Update, TimeTick: 10, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: arr}}}}}
			path := filepath.Join(dir, tc.name)
			log, err := WriteMutationDeltaBinlog(ctx, path, MutationDelta{Layout: layout, Rows: []deltacodec.Row{row}}, cfg, nil)
			require.NoError(t, err)

			require.EqualValues(t, 1, log.GetUpdateKeys())
			require.EqualValues(t, 1, log.GetEntriesNum())
		})
	}
}

func TestMutationDeltaSchemaTypes(t *testing.T) {
	useGoParquetSink(t)
	paramtable.Init()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	types := []schemapb.DataType{schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar, schemapb.DataType_Timestamptz}
	values := []*schemapb.ValueField{
		{Data: &schemapb.ValueField_BoolData{BoolData: true}},
		{Data: &schemapb.ValueField_IntData{IntData: -128}},
		{Data: &schemapb.ValueField_IntData{IntData: -32768}},
		{Data: &schemapb.ValueField_IntData{IntData: 123456}},
		{Data: &schemapb.ValueField_LongData{LongData: 123456789012}},
		{Data: &schemapb.ValueField_FloatData{FloatData: 1.25}},
		{Data: &schemapb.ValueField_DoubleData{DoubleData: 2.5}},
		{Data: &schemapb.ValueField_StringData{StringData: "hello 雪"}},
		{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: 1732161708901777}},
	}
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(pkType.String(), func(t *testing.T) {
			l := deltacodec.Layout{CollectionID: 2, PartitionID: -1, VChannel: "p_2v0", PKType: pkType}
			keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 7}}}}
			if pkType == schemapb.DataType_VarChar {
				keys.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"one", "雪"}}}
			}
			row := deltacodec.Row{TimeTick: 200, Operation: deltacodec.Update, PrimaryKeys: keys}
			for i, typ := range types {
				id := int64(100 + i)
				l.Fields = append(l.Fields, deltacodec.Field{ID: id, Type: typ})
				row.Assignments = append(row.Assignments, &messagespb.UpdateAssignment{FieldId: id, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: values[i]}}})
			}
			for i, nullable := range []bool{false, true} {
				id := int64(120 + i)
				l.Fields = append(l.Fields, deltacodec.Field{ID: id, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, ElementNullable: proto.Bool(nullable)})
				value := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7, 0}}}}
				if nullable {
					value.ValidData = []bool{true, false}
				}
				row.Assignments = append(row.Assignments, &messagespb.UpdateAssignment{FieldId: id, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: value}}})
			}
			path := filepath.Join(dir, pkType.String())
			log, err := WriteMutationDeltaBinlog(t.Context(), path, MutationDelta{Layout: l, Rows: []deltacodec.Row{row}}, cfg, nil)
			require.NoError(t, err)

			require.EqualValues(t, 2, log.GetUpdateKeys())
			require.EqualValues(t, 1, log.GetEntriesNum())
			require.Positive(t, log.GetLogSize())
		})
	}
}

func TestMutationDeltaFileMetadata(t *testing.T) {
	useGoParquetSink(t)
	paramtable.Init()
	dir := t.TempDir()
	ctx := context.Background()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	path := filepath.Join(dir, "delta.parquet")
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3, 7}}}}
	row := func(tt uint64, field int64, v *schemapb.UpdateLiteral) deltacodec.Row {
		r := deltacodec.Row{TimeTick: tt, PrimaryKeys: keys, Operation: deltacodec.Delete}
		if field != 0 {
			r.Operation = deltacodec.Update
			r.Assignments = []*messagespb.UpdateAssignment{{FieldId: field, Literal: v}}
		}
		return r
	}
	empty := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: ""}}}}
	val := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 21}}}}
	null := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}
	data := MutationDelta{Layout: deltacodec.Layout{CollectionID: 1, PartitionID: 10, VChannel: "p_1v0", PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: 105, Type: schemapb.DataType_Int64, Nullable: true}, {ID: 106, Type: schemapb.DataType_VarChar}}}, Rows: []deltacodec.Row{row(100, 105, val), row(110, 106, empty), row(120, 105, null)}}
	log, err := WriteMutationDeltaBinlog(ctx, path, data, cfg, nil)
	require.NoError(t, err)

	st, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, st.Size(), log.GetLogSize())
	require.Equal(t, path, log.GetLogPath())
	require.EqualValues(t, 3, log.GetEntriesNum())
	require.EqualValues(t, 6, log.GetUpdateKeys())
	var expectedBytes int64
	for _, row := range data.Rows {
		expectedBytes += row.MemorySize()
	}
	require.Equal(t, expectedBytes, log.GetMemorySize())
}

func TestUpdateDeltaPhysicalTypesMatchExistingStorage(t *testing.T) {
	useGoParquetSink(t)
	// Compare the actual insert schema selector, not a second copy of the mapping.
	for _, typ := range []schemapb.DataType{schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar, schemapb.DataType_Timestamptz} {
		want, err := ArrowTypeForField(&schemapb.FieldSchema{FieldID: 105, DataType: typ})
		require.NoError(t, err)
		schema, err := (deltacodec.Layout{PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: 105, Type: typ}}}).Schema()
		require.NoError(t, err)
		require.True(t, arrow.TypeEqual(want, schema.Field(2).Type.(*arrow.StructType).Field(0).Type), typ.String())
	}
	for _, nullable := range []bool{false, true} {
		schema, err := (deltacodec.Layout{PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: 106, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, ElementNullable: proto.Bool(nullable)}}}).Schema()
		require.NoError(t, err)
		list := schema.Field(2).Type.(*arrow.StructType).Field(0).Type.(*arrow.ListType)
		require.Equal(t, nullable, list.ElemField().Nullable)
		require.True(t, arrow.TypeEqual(arrow.PrimitiveTypes.Int64, list.Elem()))
	}
}

func TestUpdateDeltaGoParquetInt64TimestampsAndList(t *testing.T) {
	useGoParquetSink(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "update.parquet")
	layout := deltacodec.Layout{CollectionID: 1, VChannel: "p_1v0", PartitionID: 10, PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{
		{ID: 105, Type: schemapb.DataType_Timestamptz, Nullable: true},
		{ID: 106, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, ElementNullable: proto.Bool(true)},
	}}
	ticks := []uint64{0, 470000000000000001, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64}
	values := []int64{-2208988800123456, 0, 1732161708901777, math.MaxInt64, math.MinInt64}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	var rows []deltacodec.Row
	var deletePKs []PrimaryKey
	for i, tt := range ticks {
		rows = append(rows, deltacodec.Row{TimeTick: tt, Operation: deltacodec.Update, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{
			{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: values[i]}}}}},
			{FieldId: 106, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{11, 22}}}, ValidData: []bool{true, false, true}}}}},
		}})
		deletePKs = append(deletePKs, NewInt64PrimaryKey(7))
	}
	// Preserve explicit NULL separately from an absent assignment.
	rows[3].Assignments[0].Literal = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}
	rows[4].Assignments = rows[4].Assignments[1:]
	legacy, _, _, err := BuildDeleteRecord(deletePKs, ticks)
	require.NoError(t, err)
	defer legacy.Release()
	log, err := WriteMutationDeltaBinlog(context.Background(), path, MutationDelta{Layout: layout, Rows: rows}, &indexpb.StorageConfig{StorageType: "local", RootPath: dir}, nil)
	require.NoError(t, err)
	require.EqualValues(t, len(ticks), log.GetUpdateKeys())
	input, err := os.Open(path)
	require.NoError(t, err)
	defer input.Close()
	parquetReader, err := file.NewParquetReader(input)
	require.NoError(t, err)
	defer parquetReader.Close()
	require.Equal(t, "1", *parquetReader.MetaData().KeyValueMetadata().FindValue("delta_format_version"))
	reader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
	require.NoError(t, err)
	records, err := reader.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)
	defer records.Release()
	require.True(t, records.Next())
	rec := records.Record()
	require.True(t, arrow.TypeEqual(legacy.Column(1).DataType(), rec.Column(1).DataType()))
	require.Equal(t, legacy.Column(1).(*array.Int64).Int64Values(), rec.Column(1).(*array.Int64).Int64Values())
	for i, tt := range ticks {
		require.Equal(t, tt, uint64(rec.Column(1).(*array.Int64).Value(i)))
	}
	assigned := rec.Column(2).(*array.Struct)
	for i := 0; i < 3; i++ {
		require.Equal(t, values[i], assigned.Field(0).(*array.Int64).Value(i))
	}
	require.True(t, assigned.IsValid(3))
	require.True(t, assigned.Field(0).IsNull(3))
	require.True(t, assigned.IsNull(4))
	lists := rec.Column(3).(*array.Struct).Field(0).(*array.List)
	for i := 0; i < len(rows); i++ {
		start, end := lists.ValueOffsets(i)
		require.EqualValues(t, 3, end-start)
		values := lists.ListValues().(*array.Int64)
		require.Equal(t, int64(11), values.Value(int(start)))
		require.True(t, values.IsNull(int(start+1)))
		require.Equal(t, int64(22), values.Value(int(start+2)))
	}
}
