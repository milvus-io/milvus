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
	"context"
	"fmt"
	"io"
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
	"github.com/apache/arrow/go/v17/parquet/schema"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Read the native PackedWriter output independently of the delta encoder and binlog stats.
func readMutationDeltaFile(t *testing.T, path string, rows int64) (arrow.Record, *schema.Schema) {
	t.Helper()
	pr, err := file.OpenParquetFile(path, false)
	require.NoError(t, err)
	defer pr.Close()
	require.Equal(t, rows, pr.NumRows())
	version := pr.MetaData().KeyValueMetadata().FindValue("delta_format_version")
	require.NotNil(t, version)
	require.Equal(t, "1", *version)
	reader, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{BatchSize: rows}, memory.DefaultAllocator)
	require.NoError(t, err)
	records, err := reader.GetRecordReader(t.Context(), nil, nil)
	require.NoError(t, err)
	defer records.Release()
	rec, err := records.Read()
	require.NoError(t, err)
	require.Equal(t, rows, rec.NumRows())
	rec.Retain()
	t.Cleanup(rec.Release)
	_, err = records.Read()
	require.ErrorIs(t, err, io.EOF)
	return rec, pr.MetaData().Schema
}

func TestMutationDeltaInvalidIdentityCreatesNoObject(t *testing.T) {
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
	const rows = 22000
	for i := 0; i < rows; i++ {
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
	var expectedBytes int64
	for _, row := range d.Rows {
		expectedBytes += row.MemorySize()
	}
	// Exercise a successful write spanning multiple encoder batches.
	firstEnd := deltaBatchEnd(d.Rows, 0, len(d.Layout.Fields), deltaWriteBufferSize/4)
	require.Positive(t, firstEnd)
	require.Less(t, firstEnd, rows)
	log, err := WriteMutationDeltaBinlog(ctx, path, d, cfg, nil)
	require.NoError(t, err)

	st, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, st.Size(), log.GetLogSize())
	require.Equal(t, expectedBytes, log.GetMemorySize())
	require.EqualValues(t, rows, log.GetEntriesNum())
	require.EqualValues(t, 2*rows, log.GetUpdateKeys())

	rec, _ := readMutationDeltaFile(t, path, rows)
	keys := rec.Column(0).(*array.List)
	ids := keys.ListValues().(*array.Int64)
	ticks := rec.Column(1).(*array.Int64)
	require.Zero(t, keys.NullN())
	require.Zero(t, ids.NullN())
	require.Zero(t, ticks.NullN())
	// Derive expected cells from the fixture, even if the writer mutates its input.
	present := make([]int, 20)
	for i := range rows {
		start, end := keys.ValueOffsets(i)
		require.EqualValues(t, 2, end-start)
		require.Equal(t, int64(2*i), ids.Value(int(start)))
		require.Equal(t, int64(2*i+1), ids.Value(int(start)+1))
		require.Equal(t, int64(100+i), ticks.Value(i))
		for j := 0; j < 1+i%2; j++ {
			n := (i + 7*j) % 20
			present[n]++
			field := rec.Column(n + 2).(*array.Struct)
			require.True(t, field.IsValid(i), "missing field %d at row %d", 105+n, i)
			value := field.Field(0)
			if (i+j)%5 == 0 {
				require.True(t, value.IsNull(i))
				continue
			}
			require.True(t, value.IsValid(i))
			if n < 10 {
				require.Equal(t, int64(i), value.(*array.Int64).Value(i))
			} else {
				require.Equal(t, fmt.Sprintf("%032d", i), value.(*array.String).Value(i))
			}
		}
	}
	// Every expected assignment was present. Additional values would fill absent cells.
	for i, count := range present {
		require.Equal(t, rows-count, rec.Column(i+2).NullN(), "field %d", 105+i)
	}
}

func TestMutationDeltaCancellation(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	layout := deltacodec.Layout{CollectionID: 1, VChannel: "p_1v0", PartitionID: -1, PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: 105, Type: schemapb.DataType_Int64, Nullable: true}}}
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	row := deltacodec.Row{Operation: deltacodec.Update, TimeTick: 10, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}}}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	log, err := WriteMutationDeltaBinlog(canceled, filepath.Join(dir, "canceled"), MutationDelta{Layout: layout, Rows: []deltacodec.Row{row}}, cfg, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, log)
}

func TestMutationDeltaArrayFlags(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	for _, tc := range []struct {
		name  string
		flag  *bool
		mixed bool
	}{
		{"explicit_false", proto.Bool(false), false},
		{"explicit_true", proto.Bool(true), false},
		{"nullable_with_null", proto.Bool(true), true},
		{"legacy_with_null", nil, true},
		{"required_with_null", proto.Bool(false), true},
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
			if tc.mixed && tc.flag != nil && !*tc.flag {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, log)
				return
			}
			require.NoError(t, err)

			require.EqualValues(t, 1, log.GetUpdateKeys())
			require.EqualValues(t, 1, log.GetEntriesNum())
			rec, physical := readMutationDeltaFile(t, path, 1)
			// Arrow Go reconstructs lists with nullable elements. Check the Parquet leaf directly.
			repetition := parquet.Repetitions.Optional
			if tc.flag != nil && !*tc.flag {
				repetition = parquet.Repetitions.Required
			}
			require.Equal(t, repetition, physical.Column(2).SchemaNode().RepetitionType())
			require.True(t, rec.Column(2).IsValid(0))
			values := rec.Column(2).(*array.Struct).Field(0).(*array.List)
			require.True(t, values.IsValid(0))
			items := values.ListValues().(*array.Int64)
			require.Positive(t, items.Len())
			require.True(t, items.IsValid(0))
			require.EqualValues(t, 23, items.Value(0))
			if tc.mixed {
				require.Equal(t, 2, items.Len())
				require.True(t, items.IsNull(1))
			} else {
				require.Equal(t, 1, items.Len())
			}
		})
	}
}

func TestMutationDeltaSchemaTypes(t *testing.T) {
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

			rec, physical := readMutationDeltaFile(t, path, 1)
			require.EqualValues(t, 2+len(types)+2, rec.NumCols())
			require.Equal(t, parquet.Repetitions.Required, physical.Column(0).SchemaNode().RepetitionType())
			require.Equal(t, "primary_keys", rec.ColumnName(0))
			require.Equal(t, "mutation_ts", rec.ColumnName(1))
			require.Equal(t, []int64{200}, rec.Column(1).(*array.Int64).Int64Values())
			pks := rec.Column(0).(*array.List)
			require.True(t, pks.IsValid(0))
			require.Equal(t, []int32{0, 2}, pks.Offsets())
			require.Zero(t, pks.ListValues().NullN())
			if pkType == schemapb.DataType_VarChar {
				ids := pks.ListValues().(*array.String)
				require.Equal(t, []string{"one", "雪"}, []string{ids.Value(0), ids.Value(1)})
			} else {
				require.Equal(t, []int64{1, 7}, pks.ListValues().(*array.Int64).Int64Values())
			}
			for i, f := range l.Fields {
				col := rec.Column(i + 2).(*array.Struct)
				require.Equal(t, fmt.Sprintf("field_%d", f.ID), rec.ColumnName(i+2))
				require.Equal(t, fmt.Sprint(f.ID), rec.Schema().Field(i + 2).Metadata.ToMap()["PARQUET:field_id"])
				require.True(t, col.IsValid(0))
				require.True(t, col.Field(0).IsValid(0))
			}
			// Check the stored values against the fixture, including the physical widths.
			field := func(i int) arrow.Array { return rec.Column(2 + i).(*array.Struct).Field(0) }
			require.True(t, field(0).(*array.Boolean).Value(0))
			require.Equal(t, int8(-128), field(1).(*array.Int8).Value(0))
			require.Equal(t, int16(-32768), field(2).(*array.Int16).Value(0))
			require.Equal(t, int32(123456), field(3).(*array.Int32).Value(0))
			require.Equal(t, int64(123456789012), field(4).(*array.Int64).Value(0))
			require.Equal(t, float32(1.25), field(5).(*array.Float32).Value(0))
			require.Equal(t, 2.5, field(6).(*array.Float64).Value(0))
			require.Equal(t, "hello 雪", field(7).(*array.String).Value(0))
			require.Equal(t, int64(1732161708901777), field(8).(*array.Int64).Value(0))
			for i := 0; i < 2; i++ {
				list := field(len(types) + i).(*array.List)
				require.Equal(t, []int32{0, 2}, list.Offsets())
				items := list.ListValues().(*array.Int64)
				require.EqualValues(t, 7, items.Value(0))
				require.True(t, items.IsValid(0))
				require.Equal(t, i == 1, items.IsNull(1))
				if i == 0 {
					require.Zero(t, items.Value(1))
				}
			}
		})
	}
}

func TestMutationDeltaFileMetadata(t *testing.T) {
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
	flag := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: false}}}}
	data := MutationDelta{
		Layout: deltacodec.Layout{CollectionID: 1, PartitionID: 10, VChannel: "p_1v0", PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{
			{ID: 105, Type: schemapb.DataType_Int64, Nullable: true},
			{ID: 106, Type: schemapb.DataType_VarChar},
			{ID: 107, Type: schemapb.DataType_Bool},
		}},
		Rows: []deltacodec.Row{row(100, 105, val), row(110, 106, empty), row(120, 105, null), row(130, 107, flag)},
	}
	log, err := WriteMutationDeltaBinlog(ctx, path, data, cfg, nil)
	require.NoError(t, err)

	st, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, st.Size(), log.GetLogSize())
	require.Equal(t, path, log.GetLogPath())
	require.EqualValues(t, 4, log.GetEntriesNum())
	require.EqualValues(t, 8, log.GetUpdateKeys())
	var expectedBytes int64
	for _, row := range data.Rows {
		expectedBytes += row.MemorySize()
	}
	require.Equal(t, expectedBytes, log.GetMemorySize())

	rec, _ := readMutationDeltaFile(t, path, 4)
	age := rec.Column(2).(*array.Struct)
	text := rec.Column(3).(*array.Struct)
	require.True(t, age.IsValid(0))
	require.True(t, age.Field(0).IsValid(0))
	require.EqualValues(t, 21, age.Field(0).(*array.Int64).Value(0))
	require.True(t, age.IsNull(1))
	require.True(t, age.IsValid(2))
	require.True(t, age.Field(0).IsNull(2))
	require.True(t, text.IsNull(0))
	require.True(t, text.IsValid(1))
	require.True(t, text.Field(0).IsValid(1))
	require.Empty(t, text.Field(0).(*array.String).Value(1))
	require.True(t, text.IsNull(2))
	require.True(t, age.IsNull(3))
	require.True(t, text.IsNull(3))
	enabled := rec.Column(4).(*array.Struct)
	require.Equal(t, 3, enabled.NullN())
	require.True(t, enabled.IsValid(3))
	require.True(t, enabled.Field(0).IsValid(3))
	require.False(t, enabled.Field(0).(*array.Boolean).Value(3))

	// A regular file as the parent directory forces the native open to fail.
	failed, err := WriteMutationDeltaBinlog(ctx, filepath.Join(path, "child"), data, cfg, nil)
	require.Error(t, err)
	require.Nil(t, failed)
}

func TestUpdateDeltaPhysicalTypesMatchExistingStorage(t *testing.T) {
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
	rec, _ := readMutationDeltaFile(t, path, int64(len(ticks)))
	require.True(t, arrow.TypeEqual(legacy.Column(1).DataType(), rec.Column(1).DataType()))
	require.Equal(t, legacy.Column(1).(*array.Int64).Int64Values(), rec.Column(1).(*array.Int64).Int64Values())
	for i, tt := range ticks {
		require.Equal(t, tt, uint64(rec.Column(1).(*array.Int64).Value(i)))
	}
	assigned := rec.Column(2).(*array.Struct)
	for i := 0; i < 3; i++ {
		require.True(t, assigned.IsValid(i))
		require.True(t, assigned.Field(0).IsValid(i))
		require.Equal(t, values[i], assigned.Field(0).(*array.Int64).Value(i))
	}
	require.True(t, assigned.IsValid(3))
	require.True(t, assigned.Field(0).IsNull(3))
	require.True(t, assigned.IsNull(4))
	require.Zero(t, rec.Column(3).NullN())
	lists := rec.Column(3).(*array.Struct).Field(0).(*array.List)
	require.Zero(t, lists.NullN())
	for i := 0; i < len(rows); i++ {
		start, end := lists.ValueOffsets(i)
		require.EqualValues(t, 3, end-start)
		values := lists.ListValues().(*array.Int64)
		require.True(t, values.IsValid(int(start)))
		require.True(t, values.IsValid(int(start+2)))
		require.Equal(t, int64(11), values.Value(int(start)))
		require.True(t, values.IsNull(int(start+1)))
		require.Equal(t, int64(22), values.Value(int(start+2)))
	}
}
