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
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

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

func TestDeltaReaderPreconditions(t *testing.T) {
	ctx := t.Context()
	cancelled, stop := context.WithCancel(ctx)
	stop()
	cfg := &indexpb.StorageConfig{}
	valid := deltacodec.Layout{CollectionID: 1, PartitionID: -1, VChannel: "v", PKType: schemapb.DataType_Int64}
	bad := valid
	bad.PartitionID = 0
	p := deltacodec.NewFieldProjection(&schemapb.CollectionSchema{})
	visit := func(MutationDelta) error { t.Fatal("invalid input delivered"); return nil }
	file := &datapb.Binlog{}
	deny := errors.New("unexpected I/O")
	open := mockey.Mock(packed.NewPackedReader).Return(nil, deny).Build()
	defer open.UnPatch()
	require.ErrorIs(t, VisitMutationDelta(cancelled, file, valid, p, cfg, nil, 16, visit), context.Canceled)
	require.ErrorIs(t, VisitMutationDelta(ctx, file, bad, p, cfg, nil, 16, visit), merr.ErrDataIntegrity)
	require.ErrorContains(t, VisitMutationDelta(ctx, file, valid, nil, cfg, nil, 16, visit), "requires task schema")
	require.ErrorContains(t, VisitMutationDelta(ctx, file, valid, p, nil, nil, 16, visit), "storage config")
	require.ErrorContains(t, VisitMutationDelta(ctx, file, valid, p, cfg, nil, 16, nil), "visitor")
	require.Zero(t, open.Times())
	mockRead := mockey.Mock(readMutationDelta).Return(deny).Build()
	defer mockRead.UnPatch()
	r := &packed.PackedReader{}
	require.ErrorIs(t, VisitManifestMutationDelta(ctx, r, file, bad, p, visit), merr.ErrDataIntegrity)
	require.ErrorContains(t, VisitManifestMutationDelta(ctx, r, file, valid, nil, visit), "requires task schema")
	require.ErrorContains(t, VisitManifestMutationDelta(ctx, r, file, valid, p, nil), "visitor")
	require.Zero(t, mockRead.Times())
}

func TestDeltaReaderStops(t *testing.T) {
	l := deltacodec.Layout{
		CollectionID: 3,
		VChannel:     "v",
		PartitionID:  1,
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	enc, err := deltacodec.NewEncoder(l, &md)
	require.NoError(t, err)
	p := deltacodec.NewFieldProjection(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}}})
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3, 4}}}}
	value := &schemapb.UpdateLiteral{
		Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 99}}},
	}
	rec, err := enc.Encode([]deltacodec.Row{
		{TimeTick: 22, Operation: deltacodec.Update, PrimaryKeys: ids, Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: value}}},
	})
	require.NoError(t, err)
	defer rec.Release()
	defer mockey.Mock((*packed.PackedReader).Schema).Return(enc.Schema()).Build().UnPatch()
	fail := errors.New("reader stopped")
	for _, cause := range []string{"read", "visitor", "cancel", "eof"} {
		t.Run(cause, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			defer mockey.Mock(packed.NewPackedReader).Return(&packed.PackedReader{}, nil).Build().UnPatch()
			closed := mockey.Mock((*packed.PackedReader).Close).Return(nil).Build()
			defer closed.UnPatch()
			reads, calls := 0, 0
			defer mockey.Mock((*packed.PackedReader).ReadNext).To(func(*packed.PackedReader) (arrow.Record, error) {
				reads++
				if reads > 1 {
					return nil, io.EOF
				}
				if cause == "read" {
					return nil, fail
				}
				return rec, nil
			}).Build().UnPatch()
			err := VisitMutationDelta(ctx, &datapb.Binlog{EntriesNum: 1, UpdateKeys: 2, TimestampFrom: 22, TimestampTo: 22}, l, p, &indexpb.StorageConfig{}, nil, 1024, func(d MutationDelta) error {
				calls++
				require.Len(t, d.Rows, 1)
				require.EqualValues(t, 22, d.Rows[0].TimeTick)
				require.EqualValues(t, 99, d.Rows[0].Assignments[0].GetLiteral().GetScalarValue().GetLongData())
				if cause == "visitor" {
					return fail
				}
				if cause == "cancel" {
					cancel()
				}
				return nil
			})
			switch cause {
			case "eof":
				require.NoError(t, err)
				require.Equal(t, 2, reads)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, reads)
			default:
				require.ErrorIs(t, err, fail)
				require.Equal(t, 1, reads)
			}
			if cause == "read" {
				require.Zero(t, calls)
			} else {
				require.Equal(t, 1, calls)
			}
			require.EqualValues(t, 1, closed.Times())
		})
	}
}

func TestDeltaManifestOwnership(t *testing.T) {
	for _, cause := range []string{"config", "list", "open", "visitor", "close", "both", "normal"} {
		t.Run(cause, func(t *testing.T) {
			cfg := WithStorageConfig(&indexpb.StorageConfig{})
			groups := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "marker"}, {LogPath: "a", EntriesNum: 1}, {LogPath: "b", EntriesNum: 1}}}}
			sentinel, closeFail := errors.New("I/O failed"), errors.New("close failed")
			var listErr, openErr, closeErr error
			if cause == "list" {
				listErr = sentinel
			}
			if cause == "open" {
				openErr = sentinel
			}
			if cause == "close" || cause == "both" {
				closeErr = closeFail
			}
			if cause == "config" {
				cfg = WithStorageConfig(nil)
			}
			list := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return(groups, listErr).Build()
			defer list.UnPatch()
			r := &packed.PackedReader{}
			open := mockey.Mock(packed.NewPackedReaderWithExtfs).Return(r, openErr).Build()
			defer open.UnPatch()
			closed := mockey.Mock((*packed.PackedReader).Close).Return(closeErr).Build()
			defer closed.UnPatch()
			var seen []string
			err := VisitManifestDeltaFiles(t.Context(), "manifest", func(f *datapb.Binlog, got *packed.PackedReader) error {
				require.Same(t, r, got)
				require.EqualValues(t, len(seen), closed.Times())
				seen = append(seen, f.GetLogPath())
				if cause == "visitor" || cause == "both" {
					return sentinel
				}
				return nil
			}, cfg)
			switch cause {
			case "config":
				require.ErrorContains(t, err, "storage config")
				require.Zero(t, list.Times())
			case "close":
				require.ErrorIs(t, err, closeFail)
			case "normal":
				require.NoError(t, err)
			default:
				require.ErrorIs(t, err, sentinel)
			}
			require.EqualValues(t, len(seen), closed.Times())
			switch cause {
			case "config", "list":
				require.Zero(t, open.Times())
				require.Empty(t, seen)
			case "open":
				require.EqualValues(t, 1, open.Times())
				require.Empty(t, seen)
			case "normal":
				require.Equal(t, []string{"a", "b"}, seen)
			default:
				require.Equal(t, []string{"a"}, seen)
			}
		})
	}
}

func TestDeltaDeleteSchema(t *testing.T) {
	for _, tc := range []struct {
		name, a, b, id string
		valid          bool
	}{
		{"legacy", "pk", "ts", "", true},
		{"numeric", "0", "1", "0", true},
		{"opaque", "old_a", "old_b", "", true},
		{"bad-id", "pk", "ts", "1", false},
		{"reverse", "1", "0", "", false},
		{"duplicate", "pk", "pk", "", false},
		{"swapped", "ts", "pk", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := []arrow.Field{{Name: tc.a, Type: arrow.PrimitiveTypes.Int64}, {Name: tc.b, Type: arrow.PrimitiveTypes.Int64}}
			if tc.id != "" {
				fields[0].Metadata = arrow.MetadataFrom(map[string]string{packed.ArrowFieldIdMetadataKey: tc.id})
			}
			defer mockey.Mock((*packed.PackedReader).Schema).Return(arrow.NewSchema(fields, nil)).Build().UnPatch()
			r, e := NewManifestDeleteReader(&packed.PackedReader{}, &datapb.Binlog{}, schemapb.DataType_Int64)
			if tc.valid {
				require.NoError(t, e)
				require.NotNil(t, r)
			} else {
				require.ErrorIs(t, e, merr.ErrDataIntegrity)
				require.Nil(t, r)
			}
			_, e = NewManifestDeleteReader(&packed.PackedReader{}, &datapb.Binlog{}, schemapb.DataType_None)
			require.ErrorContains(t, e, "unsupported Arrow field type")
		})
	}
}

func TestDeltaLiteralFailures(t *testing.T) {
	f := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Int64}
	b := array.NewInt64Builder(memory.DefaultAllocator)
	b.Append(12)
	base := b.NewArray()
	b.Release()
	defer base.Release()
	expect := func(src arrow.Array, s *schemapb.FieldSchema, lit *schemapb.UpdateLiteral, msg string) {
		t.Helper()
		var v []typeutil.Pair[int, *schemapb.UpdateLiteral]
		if lit != nil {
			v = append(v, typeutil.NewPair(0, lit))
		}
		out, e := ApplyMutationLiterals(src, s, v, 0)
		if out != nil {
			defer out.Release()
		}
		require.ErrorContains(t, e, msg)
		require.Nil(t, out)
	}
	expect(base, nil, nil, "nil field schema")
	expect(nil, f, nil, "invalid base column")
	expect(base, &schemapb.FieldSchema{DataType: schemapb.DataType_Bool}, nil, "invalid base column")
	expect(base, f, &schemapb.UpdateLiteral{}, "has no literal")
	t.Run("copy", func(t *testing.T) {
		defer mockey.Mock(appendValueAt).Return(uint64(0), errors.New("copy failed")).Build().UnPatch()
		expect(base, f, nil, "copy failed")
	})
	listField := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}
	dt, e := ArrowTypeForField(listField)
	require.NoError(t, e)
	lb := array.NewBuilder(memory.DefaultAllocator, dt)
	lb.AppendNull()
	list := lb.NewArray()
	lb.Release()
	defer list.Release()
	row := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1}}}, ValidData: []bool{true, false}}
	expect(list, listField, &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: row}}, "validity length")
	require.EqualValues(t, 12, base.(*array.Int64).Value(0))
}

func TestDeltaBinaryArrayGrowth(t *testing.T) {
	f := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar}
	b := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	b.AppendNulls(3)
	src := b.NewArray()
	b.Release()
	defer src.Release()
	values := func(s string) []typeutil.Pair[int, *schemapb.UpdateLiteral] {
		row := &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{s}}}}
		lit := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: row}}
		return []typeutil.Pair[int, *schemapb.UpdateLiteral]{typeutil.NewPair(0, lit), typeutil.NewPair(1, lit), typeutil.NewPair(2, lit)}
	}
	_, err := ApplyMutationLiterals(src, f, values(string([]byte{255})), 0)
	require.ErrorContains(t, err, "marshal ScalarField")
	v := values(strings.Repeat("a", 119))
	data, err := proto.Marshal(v[0].B.GetArrayValue())
	require.NoError(t, err)
	// Deliberately understate the size hint to exercise growth before reusing a borrowed value.
	got, err := ApplyMutationLiterals(src, f, v, 0)
	require.NoError(t, err)
	defer got.Release()
	for i := range 3 {
		require.Equal(t, data, got.(*array.Binary).Value(i))
	}
}

func TestApplyMutationDistinctArrayLiterals(t *testing.T) {
	f := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, Nullable: true}
	const count = 32
	b := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	b.AppendNulls(count + 5)
	base := b.NewArray()
	b.Release()
	defer base.Release()
	v := make(map[int]*schemapb.UpdateLiteral, count)
	for i := range count {
		row := &schemapb.ScalarField{
			Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{strings.Repeat(string(rune('A'+i%26)), 4096)}}},
		}
		v[i] = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: row}}
	}
	v[count] = v[0]
	v[count+1] = v[1]
	v[count+3] = v[7]
	calls := 0
	var orig func(proto.Message) ([]byte, error)
	patch := mockey.Mock(proto.Marshal).Origin(&orig).To(func(m proto.Message) ([]byte, error) {
		if _, ok := m.(*schemapb.ScalarField); ok {
			calls++
		}
		return orig(m)
	}).Build()
	got, err := ApplyMutationLiterals(base, f, orderedMutationLiterals(v), mutationTestPayload(v, f))
	patch.UnPatch()
	require.NoError(t, err)
	defer got.Release()
	require.Equal(t, count, calls)

	for i := 0; i < base.Len(); i++ {
		if v[i] == nil {
			require.True(t, got.IsNull(i))
			continue
		}
		data, err := proto.Marshal(v[i].GetArrayValue())
		require.NoError(t, err)
		require.Equal(t, data, got.(*array.Binary).Value(i))
	}
}

func TestDeltaCompactNullReplay(t *testing.T) {
	paramtable.Init()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	field := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}
	layout := deltacodec.Layout{
		CollectionID: 3,
		VChannel:     "p_3v0",
		PartitionID:  1,
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: field.DataType, Element: field.ElementType, ElementNullable: &field.ElementNullable}},
	}
	pks := make([]int64, 4096)
	for i := range pks {
		pks[i] = int64(i + 1)
	}
	pk := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}}
	compact := &schemapb.ScalarField{ValidData: make([]bool, 1024), Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{}}}
	literal := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: compact}}
	require.EqualValues(t, 8320, MutationLiteralSize(literal, field))
	row := deltacodec.Row{
		TimeTick:    6,
		Operation:   deltacodec.Update,
		PrimaryKeys: pk,
		Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: literal}},
	}
	path := filepath.Join(cfg.RootPath, "nullarrays")
	_, err := WriteMutationDeltaBinlog(t.Context(), path, MutationDelta{Layout: layout, Rows: []deltacodec.Row{row}}, cfg, nil)
	require.NoError(t, err)
	count := 0
	err = ReadMutationDelta(t.Context(), &datapb.Binlog{EntriesNum: 1, UpdateKeys: int64(len(pks)), LogPath: path}, layout, schema, cfg, nil, func(m MutationDelta) error {
		count++
		got := m.Rows[0].Assignments[0].GetLiteral()
		require.Len(t, got.GetArrayValue().GetLongData().GetData(), 1024)
		require.Equal(t, compact.ValidData, got.GetArrayValue().GetValidData())
		size := MutationLiteralSize(got, field)

		require.EqualValues(t, 8320, size)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

func TestDeltaOrderedInvalidRow(t *testing.T) {
	f := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Int64, Nullable: true}
	b := array.NewInt64Builder(memory.DefaultAllocator)
	b.AppendValues([]int64{1, 2, 3}, nil)
	a := b.NewArray()
	b.Release()
	defer a.Release()
	null := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}
	for _, indices := range [][]int{{-1}, {3}, {2, 1}, {0, 0}} {
		var pairs []typeutil.Pair[int, *schemapb.UpdateLiteral]
		for _, i := range indices {
			pairs = append(pairs, typeutil.NewPair(i, null))
		}
		out, err := ApplyMutationLiterals(a, f, pairs, 0)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Nil(t, out)
	}
}

func TestMutationStringListPayload(t *testing.T) {
	const n = 512
	field := &schemapb.FieldSchema{FieldID: 103, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true, Nullable: true}
	typ, err := ArrowTypeForField(field)
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, typ).(*array.ListBuilder)
	b.AppendNulls(n)
	src := b.NewArray()
	b.Release()
	defer src.Release()
	var lits []*schemapb.UpdateLiteral
	var total int
	for _, s := range []string{"abc", "中文"} {
		row := &schemapb.ScalarField{
			ValidData: make([]bool, 1023),
			Data:      &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: make([]string, 1023)}},
		}
		for i := range row.ValidData {
			row.ValidData[i] = i%3 != 0
			row.GetStringData().Data[i] = s
		}
		v := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: row}}
		// Each of 1,023 offsets takes four bytes. One bit per element and 682 present strings.
		charge := 1023*4 + 128 + 682*len(s)
		require.EqualValues(t, charge, MutationLiteralSize(v, field))
		total += charge * n / 2
		lits = append(lits, v)
	}
	changes := make([]typeutil.Pair[int, *schemapb.UpdateLiteral], n)
	for i := range changes {
		changes[i] = typeutil.NewPair(i, lits[i%2])
	}
	var orig func(*schemapb.ScalarField, []bool) int
	calls := 0
	patch := mockey.Mock(mutationStringPayloadBytes).Origin(&orig).To(func(r *schemapb.ScalarField, vs []bool) int { calls++; return orig(r, vs) }).Build()
	defer patch.UnPatch()
	dst, err := ApplyMutationLiterals(src, field, changes, total)
	require.NoError(t, err)
	defer dst.Release()
	child := dst.(*array.List).ListValues().(*array.String)
	require.Equal(t, n*1023, child.Len())
	require.Equal(t, n*341, child.NullN())
	require.Equal(t, n/2*682*9, len(child.ValueBytes()))

	require.Zero(t, calls)
}
