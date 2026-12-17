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

package nodes

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func schema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: "ts", DataType: schemapb.DataType_Int64},
	}}
}

func longs(id int64, values ...int64) *schemapb.FieldData {
	return &schemapb.FieldData{FieldId: id, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{
		Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}},
	}}
}

func shard(ids, values []int64) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
		FieldsData: []*schemapb.FieldData{longs(100, ids...), longs(101, values...), longs(common.TimeStampField, make([]int64, len(ids))...)},
	}
}

func graph(t *testing.T, b *dag.Builder, outputs ...dag.NodeID) *dag.Graph {
	t.Helper()
	g, err := b.Build(outputs...)
	require.NoError(t, err)
	return g
}

func run[T any](t *testing.T, b *dag.Builder, input dag.InputValue, output dag.Ref[T]) (T, error) {
	t.Helper()
	r, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, b, output.NodeID()), input)
	if err != nil {
		var zero T
		return zero, err
	}
	return dag.MustRead(r, output)
}

func TestPlainPageAndMetadata(t *testing.T) {
	paramtable.Init()
	batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{
		shard([]int64{1, 3}, []int64{10, 30}), shard([]int64{2, 4}, []int64{20, 40}),
	}, &frame.ReadBinding{ReadSchema: schema()}, []frame.ShardPlan{}, frame.QueryRetained)
	batch.ReadUsage = &internalpb.QueryReadUsage{DataBytes: 8, ValidityBits: map[int64]uint64{101: 3}}
	var b dag.Builder
	input := dag.AddInput[*frame.QueryBatch](&b, "batch")
	page := dag.Add(&b, QueryMergeNode("page", input, MergeSpec{Mode: frame.QueryPlain, Schema: schema(), ReduceType: reduce.IReduceNoOrder, Limit: 2, Offset: 1}))
	output := dag.Add(&b, QueryComplementFieldsNode("complement", page, schema()))
	f, err := run(t, &b, input.Bind(batch), output)
	require.NoError(t, err)
	require.Equal(t, frame.QueryPlain, f.Mode)
	require.Equal(t, batch.QueryMeta, f.QueryMeta)
	require.NotNil(t, f.Plans)
	require.Same(t, batch.ReadUsage, f.ReadUsage)
	require.Same(t, batch.Binding, f.Binding)
	require.Len(t, f.Result.FieldsData, 2)
	require.Equal(t, "pk", f.Result.FieldsData[0].GetFieldName())
	require.Equal(t, []int64{2, 3}, f.Result.FieldsData[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{20, 30}, f.Result.FieldsData[1].GetScalars().GetLongData().GetData())
}

func TestOrderPageAndCopyOnWrite(t *testing.T) {
	paramtable.Init()
	raw := shard([]int64{1, 2, 3}, []int64{30, 10, 20})
	col := longs(0, 300, 100, 200)
	col.FieldName = "computed"
	col.ValidData = []bool{true, true, true} // legacy-only mask, normalized by queryutil
	raw.ComputedResults = []*schemapb.FieldData{col}
	original := proto.Clone(raw)
	batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{nil, raw, {HasMoreResult: true}}, nil, nil, frame.QueryOrdinary)
	var b dag.Builder
	input := dag.AddInput[*frame.QueryBatch](&b, "batch")
	merge := dag.Add(&b, QueryMergeNode("concat", input, MergeSpec{Mode: frame.QueryOrderBy, Schema: schema()}))
	order := OrderSpec{Fields: []*orderby.OrderByField{orderby.NewOrderByField(101, "val", schemapb.DataType_Int64)}}
	sorted := dag.Add(&b, QueryOrderByNode("sort", merge, order, 2))
	page := dag.Add(&b, QuerySliceNode("slice", sorted, 1, 1))
	mapped := dag.Add(&b, QueryRemapNode("remap", page, []int64{101, 100}, nil))
	out := dag.Add(&b, QueryComplementFieldsNode("complement", mapped, schema()))
	g := graph(t, &b, merge.NodeID(), out.NodeID(), page.NodeID())
	e := dag.NewExecutor(dag.ExecConfig{})
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := e.Run(t.Context(), g, input.Bind(batch))
			if !assert.NoError(t, err) {
				return
			}
			first, err := dag.MustRead(result, merge)
			assert.NoError(t, err)
			assert.True(t, first.Result.GetHasMoreResult())
			assert.Same(t, raw.GetIds(), first.Result.GetIds())
			assert.Same(t, col.GetScalars().GetLongData(), first.Result.ComputedResults[0].GetScalars().GetLongData())
			assert.Equal(t, col.ValidData, first.Result.ComputedResults[0].GetScalars().GetValidData())
			last, err := dag.MustRead(result, out)
			assert.NoError(t, err)
			assert.Equal(t, []int64{3}, last.Result.GetIds().GetIntId().GetData())
			assert.Equal(t, "val", last.Result.FieldsData[0].GetFieldName())
			assert.Equal(t, []int64{20}, last.Result.FieldsData[0].GetScalars().GetLongData().GetData())
			assert.Equal(t, []int64{200}, last.Result.ComputedResults[0].GetScalars().GetLongData().GetData())
			saved, err := dag.MustRead(result, page)
			assert.NoError(t, err)
			assert.Len(t, saved.Result.FieldsData, 3)
			assert.EqualValues(t, 100, saved.Result.FieldsData[0].FieldId)
			assert.Empty(t, saved.Result.FieldsData[0].FieldName)
		}()
	}
	wg.Wait()
	require.True(t, proto.Equal(original, raw))
}

func TestElementPagesDoNotModifyPublishedIndices(t *testing.T) {
	raw := shard([]int64{1, 2}, []int64{10, 20})
	raw.ElementLevel = true
	raw.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{1, 2, 3}}, {Indices: []int32{4, 5}}}
	var b dag.Builder
	arg := dag.AddInput[*frame.QueryBatch](&b, "batch")
	page := dag.Add(&b, QueryMergeNode("first", arg, MergeSpec{Mode: frame.QueryPlain, Schema: schema(), Limit: 3, Offset: 1}))
	subpage := dag.Add(&b, QuerySliceNode("second", page, 1, 1))
	batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{raw}, nil, nil, frame.QueryOrdinary)
	result, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, page.NodeID(), subpage.NodeID()), arg.Bind(batch))
	require.NoError(t, err)
	f, err := dag.MustRead(result, page)
	require.NoError(t, err)
	require.Equal(t, []int32{2, 3}, f.Result.ElementIndices[0].Indices)
	require.Equal(t, []int32{4}, f.Result.ElementIndices[1].Indices)
	f, err = dag.MustRead(result, subpage)
	require.NoError(t, err)
	require.Equal(t, []int32{3}, f.Result.ElementIndices[0].Indices)
	require.Equal(t, []int32{1, 2, 3}, raw.ElementIndices[0].Indices)
	require.Equal(t, []int32{4, 5}, raw.ElementIndices[1].Indices)
}

func TestQueryNodeErrorsAndEmptyFrames(t *testing.T) {
	var b dag.Builder
	for _, mode := range []frame.QueryMode{frame.QueryGroupRaw, frame.QueryOrderBy} {
		in := dag.AddInput[*frame.QueryBatch](&b, "raw")
		out := dag.Add(&b, QueryMergeNode("merge", in, MergeSpec{Mode: mode, Schema: schema()}))
		duplicate := shard([]int64{1}, []int64{10})
		batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{duplicate, duplicate}, nil, nil, frame.QueryOrdinary)
		_, err := run(t, &b, in.Bind(batch), out)
		require.ErrorContains(t, err, "node [merge] operator failed")
		if mode == frame.QueryOrderBy {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		} else {
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		}
	}
	for _, mode := range []frame.QueryMode{frame.QueryOrderBy, frame.QueryGroupRaw} {
		in := dag.AddInput[*frame.QueryFrame](&b, "in")
		remap := dag.Add(&b, QueryRemapNode("remap", in, nil, nil))
		end := dag.Add(&b, QueryComplementFieldsNode("end", remap, schema()))
		f, err := run(t, &b, in.Bind(&frame.QueryFrame{Mode: mode}), end)
		require.NoError(t, err)
		require.Nil(t, f.Result)
	}

	in := dag.AddInput[*frame.QueryFrame](&b, "in")
	out := dag.Add(&b, QueryComplementFieldsNode("out", in, schema()))
	fields := []*schemapb.FieldData{nil, longs(777, 0), longs(common.TimeStampField, 1)}
	f, err := run(t, &b, in.Bind(&frame.QueryFrame{Result: &internalpb.RetrieveResults{FieldsData: fields}}), out)
	require.NoError(t, err)
	require.Len(t, f.Result.FieldsData, 2)
	require.Nil(t, f.Result.FieldsData[0])
	require.EqualValues(t, 777, f.Result.FieldsData[1].FieldId)
	require.Len(t, fields, 3)
}

func TestRequireCompleteBatch(t *testing.T) {
	var b dag.Builder
	input := dag.AddInput[*frame.QueryBatch](&b, "batch")
	check := RequireCompleteBatchNode{ID: "check", Input: input}
	require.Equal(t, frame.KindCompute, check.Spec().Kind)
	output := dag.Add(&b, check)
	g := graph(t, &b, output.NodeID())
	e := dag.NewExecutor(dag.ExecConfig{})
	batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{{Status: merr.Success()}, {}}, nil, nil, frame.QueryDML)
	result, err := e.Run(t.Context(), g, input.Bind(batch))
	require.NoError(t, err)
	checked, err := dag.MustRead(result, output)
	require.NoError(t, err)
	require.Same(t, batch, checked)
	batch.Results[1].HasMoreResult = true
	_, err = e.Run(t.Context(), g, input.Bind(batch))
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "incomplete QueryView batch")
	check.Purpose = "full read"
	require.ErrorContains(t, check.Check(batch.Results[1]), "for full read")
	batch.Results[1] = &internalpb.RetrieveResults{Status: merr.Status(merr.ErrServiceUnavailable)}
	_, err = e.Run(t.Context(), g, input.Bind(batch))
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)

	// A node cannot read a ref from an earlier compilation, even if called
	// directly with another graph's otherwise valid output snapshot.
	ref := dag.AddInput[*frame.QueryBatch](&b, "batch")
	other, err := e.Run(t.Context(), graph(t, &b, ref.NodeID()), ref.Bind(batch))
	require.NoError(t, err)
	_, err = check.Run(t.Context(), nil, other)
	require.ErrorContains(t, err, "another graph")
	_, err = QueryMergeNode("merge", input, MergeSpec{}).Run(context.Background(), nil, other)
	require.ErrorContains(t, err, "another graph")
}
