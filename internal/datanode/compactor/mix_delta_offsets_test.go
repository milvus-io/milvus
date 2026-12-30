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
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type replayTestCappedAllocator struct{ memory.Allocator }

func (a *replayTestCappedAllocator) Allocate(n int) []byte {
	if n > 1<<27 {
		panic(n)
	}
	return a.Allocator.Allocate(n)
}

func TestDeltaInspectOffsetLimit(t *testing.T) {
	paramtable.Init()
	const n = 40000
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	schema := replayTestSchema()
	d := &mixDeltas{schema: schema, projection: newUpdateProjection(schema), pkField: schema.Fields[0]}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(500, ids, replayTestText(strings.Repeat("v", 60<<10)))}}))
	src := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			0:   replayTestInt(ids...),
			101: replayTestInt(ids...),
			100: replayTestInt(ids...),
			1:   replayTestInt(make([]int64, n)...),
			102: replayTestStr(make([]string, n)...),
		},
	}
	defer releaseArrowArrays(src.columns)
	batch := updateBatch{base: src}
	limit := taskcost.NewBudget(5 << 30).WriteBufferBytes(1)
	old := memory.DefaultAllocator
	var request any
	func() {
		defer func() { memory.DefaultAllocator = old; request = recover() }()
		memory.DefaultAllocator = &replayTestCappedAllocator{old}
		out, err := batch.next(d, uint64(limit), false)
		if err != nil {
			t.Fatal(err)
		}
		cleanupMaterializedRecord(out)
	}()

	require.IsType(t, 0, request)
	require.LessOrEqual(t, request.(int), math.MaxInt32)
	require.Positive(t, batch.start)
	require.Less(t, batch.start, n)
	require.Equal(t, (batch.start * (60 << 10)), request)
}

func TestDeltaInspectListChild(t *testing.T) {
	const n = 10000
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	d := replayTestVariableReplay(t, nil)
	d.schema.Fields[len(d.schema.Fields)-1].ElementNullable = true
	lit := replayTestBinaryArray(strings.Repeat("a", 4096))
	lit.GetLiteral().GetArrayValue().ValidData = []bool{true}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(500, ids, lit)}}))
	typ, err := storage.ArrowTypeForField(d.schema.Fields[len(d.schema.Fields)-1])
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, typ)
	b.AppendNulls(n)
	src := &materializerTestRecord{len: n, columns: map[int64]arrow.Array{100: replayTestInt(ids...), 1: replayTestInt(make([]int64, n)...), 103: b.NewArray()}}
	b.Release()
	defer releaseArrowArrays(src.columns)
	batch := updateBatch{base: src}
	trace := &replayTestAllocator{Allocator: memory.DefaultAllocator}
	memory.DefaultAllocator = trace
	defer func() { memory.DefaultAllocator = trace.Allocator }()
	out, err := batch.next(d, 48<<20, false)
	memory.DefaultAllocator = trace.Allocator
	require.NoError(t, err)
	defer cleanupMaterializedRecord(out)
	child := out.Column(103).(*array.List).ListValues().(*array.String)

	require.Equal(t, n*4096, len(child.ValueBytes()))
	require.Equal(t, n*4096, child.Data().Buffers()[2].Cap())
	// Int32Builder.newData trims the parent offset buffer at finalization.
	for _, r := range trace.realloc {
		require.Less(t, r[1], r[0], "unexpected growth: %v", r)
	}
	require.Equal(t, strings.Repeat("a", 4096), child.Value(n-1))
}

func TestDeltaOffsetsSoftAndPhysical(t *testing.T) {
	s := replayTestSchema()
	src := replayTestBase(t)
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0], EntityFilter: compaction.NewEntityFilter(nil, 0, time.Now(), 0)}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(500, []int64{1, 2, 3, 4, 5, 6}, replayTestAge(27))}}))
	u := d.updates[int64(1)][101]
	// Only inflate the accounting, never allocate a 2 GiB array.
	first := array.NewSlice(src.Column(101), 0, 1)
	u.size = math.MaxInt32 - storage.ActualSizeInBytes(first.Data()) - 32
	first.Release()
	for _, limit := range []uint64{1, math.MaxInt32, math.MaxUint64} {
		batch := updateBatch{base: src}
		for i := 0; i < 6; i++ {
			rec, err := batch.next(d, limit, false)
			require.NoError(t, err)
			require.Equal(t, 1, rec.Len())
			require.EqualValues(t, i+1, rec.Column(100).(*array.Int64).Value(0))
			require.EqualValues(t, 27, rec.Column(101).(*array.Int64).Value(0))
			cleanupMaterializedRecord(rec)
		}
		require.Nil(t, batch.base)
	}
	u.size++
	for _, limit := range []uint64{1, math.MaxUint64} {
		reader := d.wrapReader(t.Context(), &replayTestReader{r: src}, limit, -1, nil)
		rec, err := reader.Next()
		require.ErrorIs(t, err, merr.ErrSerializationFailed)
		require.Nil(t, rec)
		require.NoError(t, reader.Close())
		wrote := false
		writer := updateRecordWriter{
			ctx:          t.Context(),
			RecordWriter: &replayTestSink{onWrite: func(storage.Record) error { wrote = true; return nil }},
			deltas:       d,
			limit:        limit,
		}
		require.ErrorIs(t, writer.Write(src), merr.ErrSerializationFailed)
		require.False(t, wrote)
	}
}

func TestDeltaOffsetsNativeListRetained(t *testing.T) {
	f := &schemapb.FieldSchema{FieldID: 103, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true, Nullable: true}
	typ, err := storage.ArrowTypeForField(f)
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, typ).(*array.ListBuilder)
	str := b.ValueBuilder().(*array.StringBuilder)
	// Include nonempty spans behind NULLs and a nonzero list slice offset.
	extra := strings.Repeat("unselected", 511)
	for i := 0; i < 10; i++ {
		b.Append(i != 2)
		if i == 1 || i == 7 {
			str.AppendValues([]string{"α", extra, "中"}, []bool{true, false, true})
		} else {
			str.Append(extra)
		}
	}
	full := b.NewArray()
	b.Release()
	defer full.Release()
	base := array.NewSlice(full, 1, 9)
	defer base.Release()
	lit := replayTestBinaryArray("x").GetLiteral()
	row := lit.GetArrayValue()
	row.ValidData = []bool{true, false, true}
	row.GetStringData().Data = []string{strings.Repeat("q", 1025), extra, "值"}
	nulls := replayTestBinaryArray("").GetLiteral()
	nulls.GetArrayValue().ValidData = make([]bool, 101)
	nulls.GetArrayValue().GetStringData().Data = nil
	empty := replayTestBinaryArray("").GetLiteral()
	empty.GetArrayValue().GetStringData().Data = nil
	changes := []typeutil.Pair[int, *schemapb.UpdateLiteral]{
		typeutil.NewPair(2, lit), typeutil.NewPair(3, replayTestNull(103).GetLiteral()), typeutil.NewPair(4, empty), typeutil.NewPair(5, nulls), typeutil.NewPair(7, lit),
	}
	var charge int
	for _, ch := range changes {
		charge += int(storage.MutationLiteralSize(ch.B, f))
	}
	trace := &replayTestAllocator{Allocator: memory.DefaultAllocator}
	memory.DefaultAllocator = trace
	defer func() { memory.DefaultAllocator = trace.Allocator }()
	col, err := storage.ApplyMutationLiterals(base, f, changes, charge)
	memory.DefaultAllocator = trace.Allocator
	require.NoError(t, err)
	defer col.Release()
	a := col.(*array.List)
	require.True(t, a.IsNull(1))
	require.True(t, a.IsNull(3))
	require.True(t, a.IsValid(4))
	wantCount := []int{3, 0, 3, 0, 0, 101, 3, 3}
	for i, n := range wantCount {
		start, end := a.ValueOffsets(i)
		require.Equal(t, n, int(end-start))
	}
	data := a.ListValues().(*array.String)
	require.Equal(t, 105, data.NullN())
	require.Equal(t, "α", data.Value(0))
	require.Equal(t, "值", data.Value(5))
	require.Equal(t, "值", data.Value(data.Len()-1))
	want := 2 * (1025 + len("值") + len("α中"))
	require.Equal(t, want, len(data.ValueBytes()))
	require.Equal(t, (want+63)&^63, data.Data().Buffers()[2].Cap())
	// Int32Builder.newData trims the parent offset buffer at finalization.
	for _, r := range trace.realloc {
		require.Less(t, r[1], r[0], "unexpected growth: %v", r)
	}
}

func TestDeltaOffsetsBoolListPrefix(t *testing.T) {
	// Boolean list offsets count values, even when their Arrow representation is packed.
	src := replayTestBase(t)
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
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(500, []int64{4}, a)}}))
	typ, err := storage.ArrowTypeForField(field)
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, typ).(*array.ListBuilder)
	for i := 0; i < src.Len(); i++ {
		b.Append(true)
		if i < 3 {
			b.ValueBuilder().AppendNulls(1024)
		}
	}
	src.columns[103] = b.NewArray()
	b.Release()
	small := updateBatch{base: src}
	ordinary, err := small.next(d, 1200, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(ordinary)
	require.Equal(t, src.Len(), ordinary.Len(), "bit-packed BOOLs should retain their byte-based soft budget")

	d.updates[int64(4)][103].size = math.MaxInt32 - 2048
	batch := updateBatch{base: src}
	rec, err := batch.next(d, math.MaxUint64, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(rec)
	require.Equal(t, 3, rec.Len())
	out, err := batch.next(d, math.MaxUint64, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(out)
	require.Equal(t, 3, out.Len())
	require.True(t, out.Column(103).(*array.List).ListValues().(*array.Boolean).Value(0))
}

func TestDeltaOffsetsNativeParquet(t *testing.T) {
	paramtable.Init()
	d := replayTestVariableReplay(t, nil)
	field := d.schema.Fields[len(d.schema.Fields)-1]
	field.ElementNullable = true
	scope := deltacodec.Layout{
		CollectionID: 3,
		VChannel:     "channel_3v0",
		PartitionID:  2,
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 103, Type: field.DataType, Element: field.ElementType, ElementNullable: &field.ElementNullable, Nullable: true}},
	}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	path := filepath.Join(cfg.RootPath, "updates")
	shared := replayTestBinaryArray("")
	cell := shared.GetLiteral().GetArrayValue()
	cell.ValidData = []bool{true, false, true}
	word := strings.Repeat("文", 500)
	cell.GetStringData().Data = []string{word, "ignored", "y"}
	rows := []deltacodec.Row{replayTestRow(400, []int64{2, 4, 5}, shared), replayTestRow(450, []int64{3}, replayTestNull(103))}
	_, err := storage.WriteMutationDeltaBinlog(t.Context(), path, storage.MutationDelta{Layout: scope, Rows: rows}, cfg, nil)
	require.NoError(t, err)
	require.NoError(t, storage.ReadMutationDelta(t.Context(), &datapb.Binlog{EntriesNum: 2, UpdateKeys: 4, LogPath: path}, scope, d.schema, cfg, nil, d.addUpdates))
	src := replayTestBase(t)
	typ, err := storage.ArrowTypeForField(field)
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, typ).(*array.ListBuilder)
	for i := 0; i < src.Len(); i++ {
		b.Append(true)
		b.ValueBuilder().(*array.StringBuilder).Append("origin")
	}
	src.columns[103] = b.NewArray()
	b.Release()
	for _, limit := range []uint64{1900, 1 << 20} {
		pos := 0
		batch := updateBatch{base: src}
		for batch.base != nil {
			part, err := batch.next(d, limit, false)
			require.NoError(t, err)
			a := part.Column(103).(*array.List)
			c := a.ListValues().(*array.String)
			for i := range a.Len() {
				pos++
				lo, hi := a.ValueOffsets(i)
				switch pos {
				case 1, 6:
					require.EqualValues(t, 1, hi-lo)
					require.Equal(t, "origin", c.Value(int(lo)))
				case 3:
					require.True(t, a.IsNull(i))
				default:
					require.EqualValues(t, 3, hi-lo)
					require.Equal(t, word, c.Value(int(lo)))
					require.True(t, c.IsNull(int(lo+1)))
					require.Equal(t, "y", c.Value(int(lo+2)))
				}
			}
			cleanupMaterializedRecord(part)
		}
		require.Equal(t, 6, pos)
	}
}

func replayTestText(s string) *messagespb.UpdateAssignment {
	return &messagespb.UpdateAssignment{
		FieldId: 102,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: s}}},
		},
	}
}

func replayTestBinaryArray(s string) *messagespb.UpdateAssignment {
	return &messagespb.UpdateAssignment{
		FieldId: 103,
		Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_ArrayValue{
				ArrayValue: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{s}}}},
			},
		},
	}
}

func replayTestVariableReplay(t *testing.T, rows []deltacodec.Row) *mixDeltas {
	s := replayTestSchema()
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "tags", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, Nullable: true})
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0]}
	require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: rows}))
	return d
}

func TestDeltaReserveSharedPayload(t *testing.T) {
	const n = 10000
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	tags := replayTestBinaryArray(strings.Repeat("x", 4090))
	data, err := proto.Marshal(tags.GetLiteral().GetArrayValue())
	require.NoError(t, err)
	require.Len(t, data, 4096)
	text := strings.Repeat("z", 257)
	d := replayTestVariableReplay(t, []deltacodec.Row{replayTestRow(500, ids, tags, replayTestText(text))})
	b := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	b.AppendNulls(n)
	src := &materializerTestRecord{
		len:     n,
		columns: map[int64]arrow.Array{100: replayTestInt(ids...), 1: replayTestInt(make([]int64, n)...), 102: replayTestStr(make([]string, n)...), 103: b.NewArray()},
	}
	b.Release()
	defer releaseArrowArrays(src.columns)
	trace := &replayTestAllocator{Allocator: memory.DefaultAllocator}
	memory.DefaultAllocator = trace
	defer func() { memory.DefaultAllocator = trace.Allocator }()
	batch := updateBatch{base: src}
	part, err := batch.next(d, 48<<20, false)
	memory.DefaultAllocator = trace.Allocator
	require.NoError(t, err)
	defer cleanupMaterializedRecord(part)
	require.Equal(t, n, part.Len())
	a := part.Column(103).(*array.Binary)
	s := part.Column(102).(*array.String)

	for i := range n {
		require.Equal(t, data, a.Value(i))
		require.Equal(t, text, s.Value(i))
	}
	require.Equal(t, 4096*n, a.Data().Buffers()[2].Cap())
	require.Equal(t, (len(text)*n+63)&^63, s.Data().Buffers()[2].Cap())
	require.Empty(t, trace.realloc)
	require.Contains(t, trace.alloc, 40960000)
	require.Contains(t, trace.alloc, 2570048)
}

func TestDeltaReserveSplitSchema(t *testing.T) {
	for _, limit := range []uint64{1, 1 << 20} {
		src := replayTestBase(t)
		schema := replayTestSchema()
		d := &mixDeltas{schema: schema, projection: newUpdateProjection(schema)}
		d.pkField = d.schema.Fields[0]
		require.NoError(t, d.addUpdates(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(700, []int64{1, 2, 3, 4, 5, 6}, replayTestText("ok"))}}))
		extra := &schemapb.FieldSchema{FieldID: 150, DataType: schemapb.DataType_Int64}
		d.schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Fields: []*schemapb.FieldSchema{extra}}}
		src.columns[150] = replayTestInt(1, 2, 3, 4, 5, 6)
		fields := typeutil.GetAllFieldSchemas(d.schema)
		p := mockey.Mock(typeutil.GetAllFieldSchemas).Return(fields).Build()
		var n, parts int
		batch := updateBatch{base: src}
		for batch.base != nil {
			out, err := batch.next(d, limit, false)
			require.NoError(t, err)
			for i := range out.Len() {
				require.EqualValues(t, n+i+1, out.Column(150).(*array.Int64).Value(i))
				require.Equal(t, "ok", out.Column(102).(*array.String).Value(i))
			}
			n += out.Len()
			parts++
			cleanupMaterializedRecord(out)
		}
		times := p.Times()
		p.UnPatch()

		require.Equal(t, 6, n)
		if limit == 1 {
			require.Equal(t, 6, parts)
			require.EqualValues(t, 1, times)
		} else {
			require.Equal(t, 1, parts)
			require.Zero(t, times)
		}
	}
}

func TestDeltaReserveRetainedPayload(t *testing.T) {
	const n = 33
	var ids, ts []int64
	var text []string
	var tags [][]byte
	var valid []bool
	var rows []deltacodec.Row
	var wantText []string
	var wantTags [][]byte
	var wantValid []bool
	for i := 0; i < n+2; i++ {
		val := strings.Repeat("x", 73+i)
		data := []byte(strings.Repeat("y", 91+2*i))
		v := i%4 != 0
		text = append(text, val)
		tags = append(tags, data)
		valid = append(valid, v)
		if i == 0 || i == n+1 {
			continue
		}
		ids = append(ids, int64(i))
		ts = append(ts, 100)
		switch i % 5 {
		case 1, 2:
			val = "测量" + strings.Repeat("A", i)
			tag := replayTestBinaryArray(strings.Repeat("data", i))
			rows = append(rows, replayTestRow(200, []int64{int64(i)}, replayTestText(val), tag))
			var err error
			data, err = proto.Marshal(tag.GetLiteral().GetArrayValue())
			require.NoError(t, err)
			v = true
		case 3:
			rows = append(rows, replayTestRow(300, []int64{int64(i)}, replayTestNull(102), replayTestNull(103)))
			v = false
		case 4:
			rows = append(rows, replayTestRow(99, []int64{int64(i)}, replayTestText("older"), replayTestBinaryArray("ignore")))
		}
		wantText = append(wantText, val)
		wantTags = append(wantTags, data)
		wantValid = append(wantValid, v)
	}
	d := replayTestVariableReplay(t, rows)
	sb := array.NewStringBuilder(memory.DefaultAllocator)
	bb := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	sb.AppendValues(text, valid)
	bb.AppendValues(tags, valid)
	ss, bs := sb.NewArray(), bb.NewArray()
	sb.Release()
	bb.Release()
	defer ss.Release()
	defer bs.Release()
	src := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			100: replayTestInt(ids...),
			1:   replayTestInt(ts...),
			0:   replayTestInt(ids...),
			101: replayTestInt(ids...),
			102: array.NewSlice(ss, 1, n+1),
			103: array.NewSlice(bs, 1, n+1),
		},
	}
	defer releaseArrowArrays(src.columns)
	for _, limit := range []uint64{520, 1300, 2300, 1 << 20} {
		batch := updateBatch{base: src}
		start := 0
		for batch.base != nil {
			part, err := batch.next(d, limit, false)

			require.NoError(t, err)
			s := part.Column(102).(*array.String)
			a := part.Column(103).(*array.Binary)
			var sizeText, sizeTags int
			anyChanged := false
			for j := range part.Len() {
				i := start + j
				if (i+1)%5 >= 1 && (i+1)%5 <= 3 {
					anyChanged = true
				}
				require.Equal(t, wantValid[i], s.IsValid(j))
				require.Equal(t, wantValid[i], a.IsValid(j))
				if !wantValid[i] {
					continue
				}
				require.Equal(t, wantText[i], s.Value(j))
				require.Equal(t, wantTags[i], a.Value(j))
				sizeText += len(wantText[i])
				sizeTags += len(wantTags[i])
			}
			if anyChanged {
				require.Equal(t, (sizeText+63)&^63, s.Data().Buffers()[2].Cap(), "limit=%d start=%d", limit, start)
				require.Equal(t, (sizeTags+63)&^63, a.Data().Buffers()[2].Cap(), "limit=%d start=%d", limit, start)
			} else {
				require.Same(t, src.columns[102].Data().Buffers()[2], s.Data().Buffers()[2])
			}
			start += part.Len()
			cleanupMaterializedRecord(part)
		}
		require.Equal(t, n, start)
	}
}

type replayTestAllocator struct {
	memory.Allocator
	alloc   []int
	realloc [][2]int
}

func (a *replayTestAllocator) Allocate(n int) []byte {
	a.alloc = append(a.alloc, n)
	return a.Allocator.Allocate(n)
}

func (a *replayTestAllocator) Reallocate(n int, buf []byte) []byte {
	a.realloc = append(a.realloc, [2]int{len(buf), n})
	return a.Allocator.Reallocate(n, buf)
}
