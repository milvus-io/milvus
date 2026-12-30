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
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func copiedListRowBytes(columnCount int, variable []arrow.Array, i int) (uint64, uint64) {
	var cols []typeutil.Pair[int64, arrow.Array]
	for j, c := range variable {
		cols = append(cols, typeutil.NewPair(int64(j), c))
	}
	return copiedRowBytes(columnCount*72, cols, i, nil, 0)
}

func TestUpdateReplayFixedWidthLists(t *testing.T) {
	for _, typ := range []arrow.DataType{
		arrow.FixedWidthTypes.Boolean,
		arrow.PrimitiveTypes.Int8,
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Float32,
		arrow.PrimitiveTypes.Float64,
	} {
		b := array.NewListBuilder(memory.DefaultAllocator, typ)
		b.Append(true)
		b.ValueBuilder().AppendNulls(33)
		b.Append(true)
		b.ValueBuilder().AppendNulls(17)
		v := b.NewArray()
		b.Release()
		s := array.NewSlice(v, 1, 2)
		size, extra := copiedListRowBytes(1, []arrow.Array{s}, 0)
		require.EqualValues(t, 9+3+(17*typ.(arrow.FixedWidthDataType).BitWidth()+7)/8, size)
		require.GreaterOrEqual(t, size-9+extra, uint64(17))
		s.Release()
		v.Release()
	}
}

func TestUpdateReplayInvisibleKeys(t *testing.T) {
	const n = 8192
	ids := make([]int64, n)
	words := make([]string, n)
	ts := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 300)
		words[i] = strconv.Itoa(i + 300)
		ts[i] = 1
	}
	for _, str := range []bool{false, true} {
		s := replayTestSchema()
		k := replayTestInt(ids...)
		if str {
			k.Release()
			k = replayTestStr(words...)
			s.Fields[0].DataType = schemapb.DataType_VarChar
		}
		src := &materializerTestRecord{len: n, columns: map[int64]arrow.Array{1: replayTestInt(ts...), 100: k, 101: replayTestInt(ids...)}}
		defer releaseArrowArrays(src.columns)
		var hit any = ids[400]
		if str {
			hit = words[400]
		}
		f := compaction.NewEntityFilter(map[any]uint64{hit: 100}, 0, time.Now(), 0)
		d := &mixDeltas{
			schema:       s,
			projection:   newUpdateProjection(s),
			pkField:      s.Fields[0],
			EntityFilter: f,
			updates:      map[any]map[int64]*cellUpdate{hit: {101: {ts: 99, literal: replayTestAge(45).GetLiteral()}}},
		}
		var replayErr error
		var unchanged bool
		allocs := testing.AllocsPerRun(5, func() {
			b := updateBatch{base: src}
			rec, err := b.next(d, 1<<24, true)
			replayErr, unchanged = err, rec == src
		})

		require.NoError(t, replayErr)
		require.True(t, unchanged)
		require.Less(t, allocs, 10.0)
		b := updateBatch{base: src}
		rec, err := b.next(d, 1<<24, false)
		require.NoError(t, err)
		require.EqualValues(t, 45, rec.Column(101).(*array.Int64).Value(400))
		cleanupMaterializedRecord(rec)
	}
}

func TestUpdateReplayListBudget(t *testing.T) {
	const n = 8192
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	s := replayTestSchema()
	field := &schemapb.FieldSchema{
		FieldID:         103,
		Name:            "flags",
		DataType:        schemapb.DataType_Array,
		ElementType:     schemapb.DataType_Bool,
		ElementNullable: true,
		Nullable:        true,
	}
	s.Fields = append(s.Fields, field)
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0]}
	a := replayTestBinaryArray("")
	a.GetLiteral().GetArrayValue().Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{true}}}
	a.GetLiteral().GetArrayValue().ValidData = []bool{true}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(90000, []int64{1}, a)}}))
	typ, err := storage.ArrowTypeForField(field)
	require.NoError(t, err)
	builder := array.NewBuilder(memory.DefaultAllocator, typ).(*array.ListBuilder)
	for i := 0; i < n; i++ {
		builder.Append(true)
		builder.ValueBuilder().AppendNulls(1024)
	}
	base := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			0:   replayTestInt(ids...),
			1:   replayTestInt(ids...),
			100: replayTestInt(ids...),
			101: replayTestInt(ids...),
			102: replayTestStr(make([]string, n)...),
			103: builder.NewArray(),
		},
	}
	builder.Release()
	defer releaseArrowArrays(base.columns)
	b := updateBatch{base: base}
	rec, err := b.next(d, 8<<20, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(rec)

	require.Equal(t, n, rec.Len())
	require.Equal(t, 1+(n-1)*1024, rec.Column(103).(*array.List).ListValues().Len())
	d.updates[int64(1)][103].size = math.MaxInt32 - 850
	b = updateBatch{base: base}
	rec, err = b.next(d, math.MaxUint64, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(rec)
	require.Equal(t, 1, rec.Len(), "subsequent BOOL list must respect the physical offset limit")
}

type cancelDuringInput struct {
	storage.RecordReader
	cancel context.CancelFunc
}

func (r cancelDuringInput) Next() (storage.Record, error) {
	rec, err := r.RecordReader.Next()
	r.cancel()
	return rec, err
}

func TestUpdateReplayCancellation(t *testing.T) {
	d := replayTestVariableReplay(t, []deltacodec.Row{replayTestRow(500, []int64{1, 2, 3, 4, 5, 6}, replayTestAge(12))})
	d.schema.Fields = d.schema.Fields[:5]
	d.EntityFilter = compaction.NewEntityFilter(nil, 0, time.Now(), 0)
	t.Run("reader", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		src := replayTestBase(t)
		reader := d.wrapReader(ctx, &replayTestReader{r: src}, 1, -1, nil)
		defer reader.Close()
		part, err := reader.Next()
		require.NoError(t, err)
		require.Equal(t, 1, part.Len())
		cancel()
		part, err = reader.Next()
		require.ErrorIs(t, err, ctx.Err())
		require.Nil(t, part)
		require.Nil(t, reader.(*updateRecordReader).current)
	})
	t.Run("cancel during read through prefetch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		src := replayTestBase(t)
		reader := d.wrapReader(ctx, cancelDuringInput{&replayTestReader{r: src}, cancel}, 1, -1, nil)
		defer reader.Close()
		it := storage.NewRecordIterator(reader)
		defer it.Release()
		rec, err := it.Next()
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, rec)
		require.Zero(t, reader.(*updateRecordReader).batch.start)
	})
	t.Run("writer", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		src := replayTestBase(t)
		writes := 0
		writer := updateRecordWriter{
			ctx:          ctx,
			RecordWriter: &replayTestSink{onWrite: func(r storage.Record) error { writes++; cancel(); return nil }},
			limit:        1,
			deltas:       d,
		}
		err := writer.Write(src)
		require.ErrorIs(t, err, ctx.Err())
		require.Equal(t, 1, writes)
	})
}

func TestUpdateReplayArrayLiteral(t *testing.T) {
	d := replayTestVariableReplay(t, nil)
	f := d.schema.Fields[5]
	for _, tc := range []struct {
		words []string
		valid []bool
		want  int
	}{
		{nil, nil, 0},
		{[]string{"猫", "ignored", "x"}, []bool{true, false, true}, 17},
		{nil, make([]bool, 9), 38},
		{[]string{"", ""}, []bool{true, true}, 9},
	} {
		a := replayTestBinaryArray("").GetLiteral()
		row := a.GetArrayValue()
		row.ValidData = tc.valid
		row.GetStringData().Data = tc.words
		f.ElementNullable = false
		require.EqualValues(t, proto.Size(row), storage.MutationLiteralSize(a, f))
		f.ElementNullable = true
		typ, err := storage.ArrowTypeForField(f)
		require.NoError(t, err)
		b := array.NewBuilder(memory.DefaultAllocator, typ)
		require.NoError(t, storage.SerializeNativeArrayRow(b, row, f))
		out := b.NewArray()
		b.Release()
		defer out.Release()
		ch := out.(*array.List).ListValues().(*array.String)
		require.Equal(t, tc.want, 4*ch.Len()+(ch.Len()+7)/8+len(ch.ValueBytes()))
		require.EqualValues(t, tc.want, storage.MutationLiteralSize(a, f))
	}
}

func TestUpdateReplayArrayBudget(t *testing.T) {
	const n = 4096
	d := replayTestVariableReplay(t, nil)
	f := d.schema.Fields[5]
	f.ElementNullable = true
	a := replayTestBinaryArray("")
	row := a.GetLiteral().GetArrayValue()
	row.ValidData = make([]bool, 1024)
	row.GetStringData().Data = make([]string, 1024)
	for i := range row.ValidData {
		row.ValidData[i] = true
	}
	typ, err := storage.ArrowTypeForField(f)
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, typ).(*array.ListBuilder)
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
		b.Append(true)
	}
	src := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			100: replayTestInt(ids...),
			101: replayTestInt(ids...),
			102: replayTestStr(make([]string, n)...),
			103: b.NewArray(),
			1:   replayTestInt(make([]int64, n)...),
			0:   replayTestInt(ids...),
		},
	}
	b.Release()
	defer releaseArrowArrays(src.columns)
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(100, ids, a)}}))
	require.Same(t, d.updates[ids[0]][103], d.updates[ids[n-1]][103])

	batch := updateBatch{base: src}
	first, err := batch.next(d, 32<<20, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(first)
	require.Equal(t, n, first.Len())
	require.Nil(t, batch.base)
	child := first.Column(103).(*array.List).ListValues().(*array.String)
	require.Equal(t, n*1024, child.Len())
	require.Empty(t, child.ValueBytes())
	require.Zero(t, child.NullN())
}

func TestUpdateReplayNumericListBudget(t *testing.T) {
	const n = 1900
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	s := replayTestSchema()
	f := &schemapb.FieldSchema{
		FieldID:         103,
		Name:            "flags",
		DataType:        schemapb.DataType_Array,
		ElementType:     schemapb.DataType_Int64,
		ElementNullable: true,
		Nullable:        true,
	}
	s.Fields = append(s.Fields, f)
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0]}
	a := replayTestBinaryArray("")
	cell := a.GetLiteral().GetArrayValue()
	flags := make([]int64, 1024)
	flags[0] = 200
	cell.ValidData = make([]bool, 1024)
	for i := range cell.ValidData {
		cell.ValidData[i] = i%2 == 0
	}
	cell.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: flags}}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(90000, ids, a)}}))
	typ, err := storage.ArrowTypeForField(f)
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, typ).(*array.ListBuilder)
	for range ids {
		b.Append(true)
	}
	src := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			100: replayTestInt(ids...),
			101: replayTestInt(ids...),
			102: replayTestStr(make([]string, n)...),
			103: b.NewArray(),
			1:   replayTestInt(ids...),
			0:   replayTestInt(ids...),
		},
	}
	b.Release()
	defer releaseArrowArrays(src.columns)
	batch := updateBatch{base: src}
	out, err := batch.next(d, 16<<20, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(out)

	require.Equal(t, n, out.Len())
	child := out.Column(103).(*array.List).ListValues().(*array.Int64)
	require.Equal(t, n*1024, child.Len())
	require.EqualValues(t, 200, child.Value(0))
	require.True(t, child.IsNull(child.Len()-1))
	require.EqualValues(t, n*8320, d.updates[int64(1)][103].size*n)
	require.Equal(t, n*8320, len(child.Data().Buffers()[0].Bytes())+len(child.Data().Buffers()[1].Bytes()))
}

func TestUpdateReplayOverwrittenValues(t *testing.T) {
	const n = 1024
	ids := make([]int64, n)
	names := make([]string, n)
	payload := strings.Repeat("x", 32768)
	for i := range ids {
		ids[i] = int64(i + 1)
		names[i] = payload
	}
	s := replayTestSchema()
	src := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			100: replayTestInt(ids...),
			101: replayTestInt(ids...),
			102: replayTestStr(names...),
			1:   replayTestInt(ids...),
			0:   replayTestInt(ids...),
		},
	}
	defer releaseArrowArrays(src.columns)
	a := replayTestNull(102)
	a.Literal.Value = &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: ""}}}
	for _, tc := range []struct {
		name  string
		ts    uint64
		pks   []int64
		want  int
		limit uint64
	}{
		{"all", 90000, ids, n, 16 << 20}, {"prefix", 90000, ids[4:], n, 256 << 10}, {"stale", 3, ids, 3, 48 << 10}, {"holes", 90000, ids[:1], 2, 48 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0]}
			require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(tc.ts, tc.pks, a)}}))
			batch := updateBatch{base: src}
			out, err := batch.next(d, tc.limit, false)
			require.NoError(t, err)
			defer cleanupMaterializedRecord(out)

			require.Equal(t, tc.want, out.Len())
			for i := 0; i < out.Len(); i++ {
				expected := payload
				if ids[i] >= tc.pks[0] && ids[i] <= tc.pks[len(tc.pks)-1] && uint64(ids[i]) < tc.ts {
					expected = ""
				}
				require.Equal(t, len(expected), out.Column(102).(*array.String).ValueLen(i))
			}
		})
	}
}
