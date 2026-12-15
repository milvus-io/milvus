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
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type rangeFunctionMaterializer struct{ FunctionMaterializer }

func (rangeFunctionMaterializer) materializeRows(_ storage.Record, rows []int) (map[int64]arrow.Array, error) {
	out := make([]int64, len(rows))
	for i, row := range rows {
		out[i] = int64(row) + 300000
	}
	return map[int64]arrow.Array{101: replayTestInt(out...)}, nil
}

func TestFunctionRefreshRowRanges(t *testing.T) {
	prefix := make([]int, 65535)
	for i := range prefix {
		prefix[i] = i
	}
	for _, tc := range []struct {
		name          string
		n             int
		rows          []int
		calls, failAt int
	}{
		{"dense-prefix", 65536, prefix, 2, 0},
		{"full", 5, []int{0, 1, 2, 3, 4}, 0, 0},
		{"first", 5, []int{0}, 2, 0},
		{"last", 5, []int{4}, 2, 0},
		{"middle", 7, []int{2, 3, 4}, 3, 0},
		{"mixed", 10, []int{0, 2, 3, 4, 7, 8, 9}, 5, 0},
		{"sparse", 9, []int{1, 3, 5, 7}, 9, 0},
		{"fail-unchanged", 7, []int{2, 3, 4}, 1, 1},
		{"fail-changed", 7, []int{2, 3, 4}, 2, 2},
		{"fail-tail", 7, []int{2, 3, 4}, 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := make([]int64, tc.n)
			for i := range source {
				source[i] = int64(i)
			}
			original := replayTestInt(source...)
			defer original.Release()
			rec := &materializedRecord{base: &materializerTestRecord{len: tc.n, columns: map[int64]arrow.Array{101: original}}, computed: make(map[int64]arrow.Array)}
			defer rec.cleanupDerived()
			fn := functionRefresh{fn: &schemapb.FunctionSchema{OutputFieldIds: []int64{101}}, mat: rangeFunctionMaterializer{}}
			var orig func(*storage.RecordBuilder, storage.Record, int, int) error
			calls := 0
			injected := errors.New("injected")
			m := mockey.Mock((*storage.RecordBuilder).Append).Origin(&orig).To(func(b *storage.RecordBuilder, r storage.Record, start, end int) error {
				calls++
				if tc.failAt == calls {
					return injected
				}
				return orig(b, r, start, end)
			}).Build()
			defer m.UnPatch()
			err := fn.apply(replayTestSchema(), rec, tc.rows)

			if tc.failAt != 0 {
				require.ErrorIs(t, err, injected)
				require.Empty(t, rec.computed)
				return
			}
			require.NoError(t, err)
			for _, i := range tc.rows {
				source[i] += 300000
			}
			require.Equal(t, source, rec.Column(101).(*array.Int64).Int64Values())
			require.Equal(t, tc.calls, calls)
		})
	}
}

func TestUpdateReplayBooleanListOffsets(t *testing.T) {
	const n = 32768
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	s := replayTestSchema()
	f := &schemapb.FieldSchema{
		FieldID:         103,
		Name:            "flags",
		DataType:        schemapb.DataType_Array,
		ElementType:     schemapb.DataType_Bool,
		ElementNullable: true,
		Nullable:        true,
	}
	s.Fields = append(s.Fields, f)
	d := &mixDeltas{schema: s, projection: newUpdateProjection(s), pkField: s.Fields[0]}
	a := replayTestBinaryArray("")
	cell := a.GetLiteral().GetArrayValue()
	flags := make([]bool, 1024)
	flags[0] = true
	cell.ValidData = make([]bool, 1024)
	for i := range cell.ValidData {
		cell.ValidData[i] = i%2 == 0
	}
	cell.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: flags}}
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
	child := out.Column(103).(*array.List).ListValues().(*array.Boolean)
	require.Equal(t, n*1024, child.Len())
	require.True(t, child.Value(0))
	require.True(t, child.IsNull(child.Len()-1))
	require.EqualValues(t, 8<<20, d.updates[int64(1)][103].size*n)
	require.Equal(t, 8<<20, len(child.Data().Buffers()[0].Bytes())+len(child.Data().Buffers()[1].Bytes()))
	// Near the physical limit, the next replacement needs 1024 offsets, not 256.
	d.updates[int64(1)][103] = &cellUpdate{ts: 90000, literal: a.GetLiteral(), size: math.MaxInt32 - 910}
	batch = updateBatch{base: src}
	out, err = batch.next(d, math.MaxUint64, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(out)
	require.Equal(t, 1, out.Len())
}

type reusableFunctionMaterializer struct{ rangeFunctionMaterializer }

func (reusableFunctionMaterializer) Close() {}

func TestFunctionRefreshBuilderReuse(t *testing.T) {
	f := functionRefresh{fn: &schemapb.FunctionSchema{OutputFieldIds: []int64{101}}, mat: reusableFunctionMaterializer{}}
	m := &RecordMaterializer{refresh: []functionRefresh{f}}
	defer m.Close()
	orig := replayTestInt(0, 1, 2, 3)
	defer orig.Release()
	base := &materializerTestRecord{len: 4, columns: map[int64]arrow.Array{101: orig}}
	schema := replayTestSchema()
	var old func(*schemapb.CollectionSchema) *storage.RecordBuilder
	calls := 0
	patch := mockey.Mock(storage.NewRecordBuilder).Origin(&old).To(func(s *schemapb.CollectionSchema) *storage.RecordBuilder { calls++; return old(s) }).Build()
	defer patch.UnPatch()
	materialize := func(i int) (*materializedRecord, error) {
		rec := &materializedRecord{base: base, computed: make(map[int64]arrow.Array)}
		return rec, m.refresh[0].apply(schema, rec, []int{i})
	}
	a, err := materialize(1)
	require.NoError(t, err)
	defer a.cleanupDerived()
	b, err := materialize(2)
	require.NoError(t, err)
	defer b.cleanupDerived()
	require.Equal(t, []int64{0, 300001, 2, 3}, a.Column(101).(*array.Int64).Int64Values())
	require.Equal(t, []int64{0, 1, 300002, 3}, b.Column(101).(*array.Int64).Int64Values())
	require.Equal(t, 1, calls)
	injected := errors.New("append")
	var appendOrig func(*storage.RecordBuilder, storage.Record, int, int) error
	count := 0
	p := mockey.Mock((*storage.RecordBuilder).Append).Origin(&appendOrig).To(func(x *storage.RecordBuilder, r storage.Record, i, j int) error {
		count++
		if count == 2 {
			return injected
		}
		return appendOrig(x, r, i, j)
	}).Build()
	_, err = materialize(2)
	p.UnPatch()
	require.ErrorIs(t, err, injected)
	c, err := materialize(1)
	require.NoError(t, err)
	defer c.cleanupDerived()
	require.Equal(t, 2, calls)
	require.Equal(t, []int64{0, 300001, 2, 3}, c.Column(101).(*array.Int64).Int64Values())
	m.Close()
	require.Equal(t, []int64{0, 300001, 2, 3}, a.Column(101).(*array.Int64).Int64Values())
}

func TestUpdateReplayBooleanColumnBudget(t *testing.T) {
	const n = 65536
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	s := replayTestSchema()
	base := &materializerTestRecord{
		len: n,
		columns: map[int64]arrow.Array{
			100: replayTestInt(ids...),
			1:   replayTestInt(ids...),
			0:   replayTestInt(ids...),
			101: replayTestInt(ids...),
			102: replayTestStr(make([]string, n)...),
		},
	}
	defer releaseArrowArrays(base.columns)
	d := &mixDeltas{schema: s, pkField: s.Fields[0], updates: map[any]map[int64]*cellUpdate{}}
	updates := map[int64]*cellUpdate{}
	for id := int64(103); id < 103+64; id++ {
		s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: id, Name: fmt.Sprintf("flag%d", id), DataType: schemapb.DataType_Bool, Nullable: true})
		b := array.NewBooleanBuilder(memory.DefaultAllocator)
		b.AppendNulls(n)
		base.columns[id] = b.NewArray()
		b.Release()
		updates[id] = &cellUpdate{
			ts: 100000,
			literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: true}}},
			},
		}
	}
	d.projection = newUpdateProjection(s)
	for i := 0; i < n; i += 4096 {
		d.updates[ids[i]] = updates
	}
	batch := updateBatch{base: base}
	rec, err := batch.next(d, 16<<20, false)
	require.NoError(t, err)
	defer cleanupMaterializedRecord(rec)

	require.Equal(t, n, rec.Len())
	total := uint64(0)
	for id := range updates {
		a := rec.Column(id).(*array.Boolean)
		require.Equal(t, n-16, a.NullN())
		require.True(t, a.Value(4096))
		total += storage.ActualSizeInBytes(a.Data())
	}
	require.EqualValues(t, 1<<20, total)
}

type denseFunctionMaterializer struct {
	reusableFunctionMaterializer
	explicit int
	calls    int
}

func (m *denseFunctionMaterializer) materializeRows(rec storage.Record, rows []int) (map[int64]arrow.Array, error) {
	m.explicit = len(rows)
	m.calls++
	n := rec.Len()
	if rows != nil {
		n = len(rows)
	}
	return map[int64]arrow.Array{101: replayTestInt(make([]int64, n)...)}, nil
}

func TestFunctionRefreshDenseRows(t *testing.T) {
	const n = 65536
	full := columnChanges{}
	for i := range n {
		full.values = append(full.values, typeutil.NewPair(i, replayTestAge(1).Literal))
	}
	sparse := columnChanges{values: full.values[:2]}
	f := &denseFunctionMaterializer{}
	m := &RecordMaterializer{
		schema:  replayTestSchema(),
		refresh: []functionRefresh{{inputIDs: []int64{102, 103}, mat: f, fn: &schemapb.FunctionSchema{OutputFieldIds: []int64{101}}}},
	}
	defer m.Close()
	rec := &materializedRecord{base: &materializerTestRecord{len: n}, computed: make(map[int64]arrow.Array)}
	defer rec.cleanupDerived()
	require.NoError(t, m.refreshOutputs(rec, map[int64]columnChanges{}))
	require.Zero(t, f.calls)
	require.NoError(t, m.refreshOutputs(rec, map[int64]columnChanges{102: sparse, 103: full}))
	require.Equal(t, n, rec.Column(101).Len())

	require.Zero(t, f.explicit)
	require.Equal(t, 1, f.calls)
	require.Nil(t, m.refresh[0].builder)
}
