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
	"io"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestReadMutationDeltaCountsAndSchema(t *testing.T) {
	paramtable.Init()
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(pkType.String(), func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			path := filepath.Join(dir, "update")
			keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 20}}}}
			if pkType == schemapb.DataType_VarChar {
				keys.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"x", "y"}}}
			}
			l := deltacodec.Layout{
				CollectionID: 100,
				VChannel:     "p1_100v0",
				PartitionID:  -1,
				PKType:       pkType,
				Fields: []deltacodec.Field{
					{ID: 101, Type: schemapb.DataType_Timestamptz},
					{ID: 102, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, ElementNullable: proto.Bool(true)},
				},
			}
			scalar := &messagespb.UpdateAssignment{
				FieldId: 101,
				Literal: &schemapb.UpdateLiteral{
					Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: 123456789}}},
				},
			}
			array := &messagespb.UpdateAssignment{
				FieldId: 102,
				Literal: &schemapb.UpdateLiteral{
					Value: &schemapb.UpdateLiteral_ArrayValue{
						ArrayValue: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{35, 0}}}, ValidData: []bool{true, false}},
					},
				},
			}
			rows := []deltacodec.Row{
				{TimeTick: math.MaxUint64, Operation: deltacodec.Update, PrimaryKeys: keys, Assignments: []*messagespb.UpdateAssignment{scalar, array}},
				{
					TimeTick:    100,
					Operation:   deltacodec.Update,
					PrimaryKeys: keys,
					Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}},
				},
			}
			_, err := WriteMutationDeltaBinlog(t.Context(), path, MutationDelta{Layout: l, Rows: rows}, cfg, nil)
			require.NoError(t, err)
			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 101, DataType: schemapb.DataType_Timestamptz},
					{FieldID: 102, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true},
				},
				Properties: []*commonpb.KeyValuePair{{Key: "max_field_id", Value: "102"}},
			}
			meta := &datapb.Binlog{LogPath: path, EntriesNum: 2, UpdateKeys: 4}
			var got []deltacodec.Row
			require.ErrorContains(t, ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { return nil }), "NULL assignment")
			schema.Fields[0].Nullable = true
			meta.TimestampFrom, meta.TimestampTo = 100, math.MaxUint64-1
			require.ErrorIs(t, ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { t.Fatal("invalid batch delivered"); return nil }), merr.ErrDataIntegrity)
			meta.TimestampTo = math.MaxUint64
			for _, bad := range []*datapb.Binlog{{LogPath: path, EntriesNum: 3, UpdateKeys: 4}, {LogPath: path, EntriesNum: 2, UpdateKeys: 5}} {
				require.ErrorContains(t, ReadMutationDelta(t.Context(), bad, l, schema, cfg, nil, func(MutationDelta) error { return nil }), "expected")
			}
			err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(d MutationDelta) error { got = append(got, d.Rows...); return nil })
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.Equal(t, rows[0].TimeTick, got[0].TimeTick)
			require.True(t, proto.Equal(keys, got[0].PrimaryKeys))
			require.True(t, proto.Equal(scalar, got[0].Assignments[0]))
			require.True(t, proto.Equal(array, got[0].Assignments[1]))
			require.True(t, got[1].Assignments[0].GetLiteral().GetSetNull())
			ctx, cancel := context.WithCancel(t.Context())
			err = ReadMutationDelta(ctx, meta, l, schema, cfg, nil, func(MutationDelta) error { cancel(); return nil })
			require.ErrorIs(t, err, context.Canceled)
			schema.Fields = nil
			called := false
			err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { called = true; return nil })
			require.NoError(t, err)
			require.False(t, called)
			for _, tc := range []struct {
				from, to uint64
				invalid  bool
			}{
				{100, math.MaxUint64, false}, {101, 0, true}, {0, math.MaxUint64 - 1, true}, {100, 99, true}, {0, 0, false},
			} {
				meta.TimestampFrom, meta.TimestampTo = tc.from, tc.to
				err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { t.Fatal("dropped row was delivered"); return nil })
				if tc.invalid {
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
					require.ErrorContains(t, err, "timestamp")
				} else {
					require.NoError(t, err)
				}
			}
			meta.TimestampFrom, meta.TimestampTo = 0, 0
			schema.Properties[0].Value = "101"
			err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { return nil })
			require.ErrorIs(t, err, merr.ErrCollectionSchemaVersionNotReady)
			err = ReadMutationDelta(t.Context(), &datapb.Binlog{LogPath: path + "missing"}, l, schema, cfg, nil, func(MutationDelta) error { return nil })
			require.Error(t, err)
		})
	}
}

func TestManifestDeleteColumnNames(t *testing.T) {
	for _, tc := range []struct {
		label, n0, n1, id0, id1 string
		bad                     bool
	}{
		{"legacy-swapped", "ts", "pk", "", "", true},
		{"legacy-conflict", "ts", "pk", "0", "1", true},
		{"duplicate-pk", "pk", "pk", "", "", true},
		{"duplicate-ts", "ts", "ts", "", "", true},
		{"only-pk", "", "pk", "", "", true},
		{"only-ts", "ts", "", "", "", true},
		{"unnamed", "", "", "", "", false},
		{"opaque", "foo", "bar", "", "", false},
		{"legacy", "pk", "ts", "", "", false},
		{"current", "0", "1", "0", "1", false},
		{"historical", "", "", "0", "1", false},
		{"swapped-ids", "pk", "ts", "1", "0", true},
		{"swapped-names", "1", "0", "", "", true},
		{"ids-vs-names", "1", "0", "0", "1", true},
		{"duplicate-id", "pk", "ts", "0", "0", true},
		{"duplicate-name", "0", "0", "", "", true},
	} {
		t.Run(tc.label, func(t *testing.T) {
			fields := []arrow.Field{{Name: tc.n0, Type: arrow.PrimitiveTypes.Int64}, {Name: tc.n1, Type: arrow.PrimitiveTypes.Int64}}
			for i, id := range []string{tc.id0, tc.id1} {
				if id != "" {
					fields[i].Metadata = arrow.MetadataFrom(map[string]string{packed.ArrowFieldIdMetadataKey: id})
				}
			}
			s := arrow.NewSchema(fields, nil)
			b := array.NewRecordBuilder(memory.DefaultAllocator, s)
			b.Field(0).(*array.Int64Builder).Append(42)
			b.Field(1).(*array.Int64Builder).Append(129)
			rec := b.NewRecord()
			b.Release()
			defer rec.Release()
			// Current packed writers require field IDs. Supply the historical schema directly.
			r := &packed.PackedReader{}
			defer mockey.Mock((*packed.PackedReader).Schema).Return(s).Build().UnPatch()
			defer mockey.Mock((*packed.PackedReader).ReadNext).Return(mockey.Sequence(rec, nil).Then(nil, io.EOF)).Build().UnPatch()
			rr, err := NewManifestDeleteReader(r, &datapb.Binlog{LogPath: tc.label, EntriesNum: 1}, schemapb.DataType_Int64)
			if tc.bad {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, rr)
				return
			}
			require.NoError(t, err)
			got, err := rr.Next()
			require.NoError(t, err)
			require.EqualValues(t, 42, got.Column(0).(*array.Int64).Value(0))
			require.EqualValues(t, 129, got.Column(1).(*array.Int64).Value(0))
			_, err = rr.Next()
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestDeltaNullManifestDelete(t *testing.T) {
	for _, pk := range []arrow.DataType{arrow.PrimitiveTypes.Int64, arrow.BinaryTypes.String} {
		for _, bad := range []int{-1, 0, 1} {
			b := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{{Type: pk, Nullable: true}, {Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil))
			for i := 0; i < 2; i++ {
				if bad == i {
					b.Field(i).AppendNull()
				} else {
					b.Field(i).AppendEmptyValue()
				}
			}
			rec := b.NewRecord()
			b.Release()
			mr := &manifestDeleteReader{
				packedRecordReader: packedRecordReader{reader: &packed.PackedReader{}, field2Col: map[FieldID]int{0: 0, 1: 1}},
				file:               &datapb.Binlog{LogPath: "bad-delete", EntriesNum: 1},
			}
			rd := mockey.Mock((*packed.PackedReader).ReadNext).Return(rec, nil).Build()
			got, err := mr.Next()
			rd.UnPatch()
			if bad >= 0 {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, got)
				require.Zero(t, mr.rows)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, got.Len())
			}
			rec.Release()
		}
	}
}

func TestDeltaCheckBeforeVisit(t *testing.T) {
	l := deltacodec.Layout{
		CollectionID: 3,
		VChannel:     "p_3v0",
		PartitionID:  1,
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	e, err := deltacodec.NewEncoder(l, &md)
	require.NoError(t, err)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}}}
	pk := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}
	a := &messagespb.UpdateAssignment{
		FieldId: 101,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 42}}},
		},
	}
	row := deltacodec.Row{TimeTick: 6, Operation: deltacodec.Update, PrimaryKeys: pk, Assignments: []*messagespb.UpdateAssignment{a}}
	rec, err := e.Encode([]deltacodec.Row{row, row})
	require.NoError(t, err)
	defer rec.Release()
	slice := rec.NewSlice(1, 2)
	defer slice.Release()
	r := &packed.PackedReader{}
	defer mockey.Mock((*packed.PackedReader).Schema).Return(e.Schema()).Build().UnPatch()
	for _, tc := range []struct {
		check      bool
		rows, keys int64
		visits     int
		fail       bool
	}{
		{true, 2, 4, 2, false}, {false, 2, 0, 2, false}, {true, 0, 4, 0, true}, {true, 1, 4, 1, true}, {true, 2, 1, 0, true}, {true, 2, 3, 1, true}, {false, 1, 0, 1, true}, {false, 3, 0, 2, true}, {true, 2, 5, 2, true},
	} {
		rd := mockey.Mock((*packed.PackedReader).ReadNext).Return(mockey.Sequence(slice, nil).Then(slice, nil).Then(nil, io.EOF)).Build()
		calls := 0
		err := readMutationDelta(t.Context(), r, &datapb.Binlog{EntriesNum: tc.rows, UpdateKeys: tc.keys}, l, deltacodec.NewFieldProjection(schema), func(MutationDelta) error { calls++; return nil }, tc.check)
		rd.UnPatch()
		if tc.fail {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, tc.visits, calls, "%+v", tc)
	}
}

func TestDeltaSharedBinaryArray(t *testing.T) {
	f := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}
	b := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	b.AppendNulls(1026)
	base := b.NewArray()
	b.Release()
	defer base.Release()
	sf := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{42, 10}}}}
	lit := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: sf}}
	vals := map[int]*schemapb.UpdateLiteral{}
	for i := 0; i < 1024; i++ {
		vals[i] = lit
	}
	vals[1024] = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}
	var orig func(proto.Message) ([]byte, error)
	calls := 0
	patch := mockey.Mock(proto.Marshal).Origin(&orig).To(func(m proto.Message) ([]byte, error) {
		if m == sf {
			calls++
		}
		return orig(m)
	}).Build()
	out, err := ApplyMutationLiterals(base, f, orderedMutationLiterals(vals), mutationTestPayload(vals, f))
	patch.UnPatch()
	require.NoError(t, err)
	defer out.Release()
	require.Equal(t, 1, calls)
	saved := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer saved.Release()
	require.NoError(t, serdeMap[f.DataType].serialize(saved, sf, f.ElementType, 0, false))
	for i := 0; i < 1024; i++ {
		require.Equal(t, saved.Value(0), out.(*array.Binary).Value(i))
	}
	require.True(t, out.IsNull(1024))
	require.True(t, out.IsNull(1025))
}

func orderedMutationLiterals(m map[int]*schemapb.UpdateLiteral) []typeutil.Pair[int, *schemapb.UpdateLiteral] {
	var out []typeutil.Pair[int, *schemapb.UpdateLiteral]
	for _, i := range slices.Sorted(maps.Keys(m)) {
		out = append(out, typeutil.NewPair(i, m[i]))
	}
	return out
}

func mutationTestPayload(v map[int]*schemapb.UpdateLiteral, f *schemapb.FieldSchema) int {
	n := 0
	for _, lit := range v {
		n += int(MutationLiteralSize(lit, f))
	}
	return n
}
