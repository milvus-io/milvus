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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func pkLookup(valid []bool, vectors ...float32) *frame.QueryResponse {
	pk := longs(100, 1, 2, 3)
	pk.FieldName = "pk"
	column := &schemapb.FieldData{
		FieldName: "vec", FieldId: 101, Type: schemapb.DataType_FloatVector, ValidData: valid,
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectors}},
		}},
	}
	q := &frame.QueryResponse{Result: &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{pk, column}}}
	q.Binding = &frame.ReadBinding{CollectionID: 42, ReadSchema: &schemapb.CollectionSchema{
		Version: 3, Fields: []*schemapb.FieldSchema{
			{Name: "pk", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "vec", FieldID: 101, DataType: schemapb.DataType_FloatVector, Nullable: len(valid) > 0},
		},
	}}
	return q
}

func TestSearchByPKDAG(t *testing.T) {
	for _, tc := range []struct {
		name     string
		query    *frame.QueryResponse
		mask     []bool
		want     [][]float32
		topks    []int64
		expanded dag.NodeStatus
	}{
		{"all null", pkLookup([]bool{false, false, false}), []bool{false, false, false}, nil, []int64{0, 0, 0}, dag.CascadeSkipped},
		{"partial", pkLookup([]bool{false, true, true}, 2, 20, 3, 30), []bool{true, false, true}, [][]float32{{3, 30}, {2, 20}}, []int64{2, 0, 1}, dag.Done},
		{"dense", pkLookup(nil, 1, 10, 2, 20, 3, 30), nil, [][]float32{{3, 30}, {1, 10}, {2, 20}}, []int64{2, 1, 0}, dag.BypassSkipped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := proto.CloneOf(tc.query.Result)
			var b dag.Builder
			input := dag.AddInput[*frame.QueryResponse](&b, "lookup")
			pack := dag.Add(&b, PackPlaceholderNode{
				ID: "pack", Input: input, IDs: testSearchResultIDs(3, 1, 2),
				PrimaryField: tc.query.Binding.ReadSchema.Fields[0], FieldToFetch: "vec",
				EmptyTarget: "empty", NormalTargets: []dag.NodeID{"main", "expand"},
			})
			empty := dag.Add(&b, NewEmptySearchResponseFunc("empty", pack))
			exec := dag.NewExecutor(dag.ExecConfig{TraceEnabled: true, PoolCap: 1})
			searches := 0
			var searched frame.PackedPath
			hits := &milvuspb.SearchResults{
				Status: merr.Success(), CollectionName: "test", SessionTs: 123,
				Results: &schemapb.SearchResultData{
					NumQueries: int64(len(tc.want)), TopK: 2, Topks: []int64{2, 1, 0}[:len(tc.want)],
					Ids: testSearchResultIDs(8, 9, 10), Scores: []float32{.9, .8, .7}, FieldsData: []*schemapb.FieldData{longs(105, 1, 2, 3)},
				},
			}
			hits.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
			originalHits := proto.CloneOf(hits)
			main := dag.Add(&b, dag.NestedQueryNode(dag.NodeSpec{ID: "main", Kind: frame.KindControl}.WithDeps(pack), exec,
				func(_ context.Context, in dag.Inputs) (*dag.Graph, dag.Ref[*milvuspb.SearchResults], error) {
					p, err := dag.MustRead(in, pack)
					if err != nil {
						return nil, dag.Ref[*milvuspb.SearchResults]{}, err
					}
					req, err := p.ApplyToSearchRequest(&internalpb.SearchRequest{CollectionID: 42, SchemaVersion: 3})
					if err != nil {
						return nil, dag.Ref[*milvuspb.SearchResults]{}, err
					}
					var child dag.Builder
					scan := dag.Add(&child, dag.NewFuncNode(dag.NodeSpec{ID: "scan", Kind: frame.KindScan},
						func(_ context.Context, _ *dag.ExecContext, _ dag.Inputs) (dag.Result[*milvuspb.SearchResults], error) {
							searches++
							searched = frame.PackedPath{PlaceholderGroup: req.PlaceholderGroup, Nq: req.Nq}
							return dag.Continue(hits), nil
						}))
					g, err := child.Build(scan.NodeID())
					return g, scan, err
				}))
			expanded := dag.Add(&b, ExpandNullVectorsNode{ID: "expand", Input: main, Packed: pack})
			merged := dag.Add(&b, dag.MergeExactlyOne(dag.NodeSpec{ID: "merge", Kind: frame.KindControl}, empty, expanded))
			r, err := exec.Run(t.Context(), graph(t, &b, merged.NodeID(), pack.NodeID()), input.Bind(tc.query))
			require.NoError(t, err)
			result, err := dag.MustRead(r, merged)
			require.NoError(t, err)
			require.True(t, proto.Equal(before, tc.query.Result))
			require.True(t, proto.Equal(originalHits, hits))
			require.True(t, merr.Ok(result.Status))
			require.EqualValues(t, 3, result.Results.NumQueries)
			require.Equal(t, tc.topks, result.Results.Topks)
			require.Equal(t, frame.KindShape, searchEvent(t, r, "pack").Kind)
			require.Equal(t, frame.KindControl, searchEvent(t, r, "empty").Kind)
			require.Equal(t, frame.KindShape, searchEvent(t, r, "expand").Kind)
			require.Equal(t, dag.Jumped, searchEvent(t, r, "pack").Status)
			require.Equal(t, tc.expanded, searchEvent(t, r, "expand").Status)
			require.Equal(t, dag.Done, searchEvent(t, r, "merge").Status)
			p, err := dag.MustRead(r, pack)
			require.NoError(t, err)
			require.Equal(t, frame.PlaceholderFromPK, p.Source)
			require.EqualValues(t, 3, p.OrigNQ)
			require.EqualValues(t, len(tc.want), p.ValidNQ)
			require.Equal(t, p.ValidNQ, p.Nq)
			require.Equal(t, tc.mask, p.ValidData)
			group := &commonpb.PlaceholderGroup{}
			require.NoError(t, proto.Unmarshal(p.PlaceholderGroup, group))
			require.True(t, proto.Equal(funcutil.Float32VectorsToPlaceholderGroup(tc.want), group))
			if len(tc.want) == 0 {
				require.Zero(t, searches)
				require.Equal(t, []dag.NodeID{"empty"}, searchEvent(t, r, "pack").JumpTo)
				require.Equal(t, dag.Done, searchEvent(t, r, "empty").Status)
				require.Equal(t, dag.CascadeSkipped, searchEvent(t, r, "main").Status)
				require.Nil(t, searchEvent(t, r, "main").SubTrace)
				require.Zero(t, result.Results.TopK)
				require.NotNil(t, result.Results.Ids.GetIntId())
				require.Empty(t, result.Results.Ids.GetIntId().Data)
				require.Empty(t, result.Results.Scores)
				return
			}
			require.Equal(t, 1, searches)
			require.Equal(t, hits.Results.NumQueries, searched.Nq)
			require.Equal(t, p.PlaceholderGroup, searched.PlaceholderGroup)
			require.Equal(t, []dag.NodeID{"main", "expand"}, searchEvent(t, r, "pack").JumpTo)
			require.Equal(t, dag.CascadeSkipped, searchEvent(t, r, "empty").Status)
			require.Equal(t, dag.Done, searchEvent(t, r, "main").Status)
			require.Len(t, searchEvent(t, r, "main").SubTrace.Events, 1)
			require.Same(t, hits.Results.Ids, result.Results.Ids)
			require.Same(t, &hits.Results.Scores[0], &result.Results.Scores[0])
			require.Same(t, hits.Results.FieldsData[0], result.Results.FieldsData[0])
			originalHits.Results.NumQueries, originalHits.Results.Topks = 3, tc.topks
			require.True(t, proto.Equal(originalHits, result))
			if tc.expanded == dag.BypassSkipped {
				require.Same(t, hits, result)
			} else {
				require.NotSame(t, hits, result)
				require.NotSame(t, hits.Results, result.Results)
				require.NotSame(t, &hits.Results.Topks[0], &result.Results.Topks[0])
			}
		})
	}
}

func pkText(id int64, name string, values ...string) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldName: name, FieldId: id, Type: schemapb.DataType_VarChar,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{
			StringData: &schemapb.StringArray{Data: values},
		}}},
	}
}

func TestPackPlaceholderNullableBM25AndStringIDs(t *testing.T) {
	q := pkLookup(nil)
	pk := q.Binding.ReadSchema.Fields[0]
	pk.DataType = schemapb.DataType_VarChar
	q.Binding.ReadSchema.Fields[1] = &schemapb.FieldSchema{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, Nullable: true}
	text := pkText(101, "text", "", "", "three")
	text.GetScalars().ValidData = []bool{false, true, true}
	q.Result.FieldsData = []*schemapb.FieldData{pkText(100, "pk", "a", "b", "c"), text}
	before := proto.CloneOf(q.Result)
	var b dag.Builder
	input := dag.AddInput[*frame.QueryResponse](&b, "lookup")
	n := PackPlaceholderNode{ID: "pack", Input: input, IDs: testSearchResultStringIDs("c", "a", "b"), PrimaryField: pk, FieldToFetch: "text", BM25: true}
	packed, err := run(t, &b, input.Bind(q), dag.Add(&b, n))
	require.NoError(t, err)
	require.True(t, proto.Equal(before, q.Result))
	require.Equal(t, []bool{true, false, true}, packed.ValidData)
	require.EqualValues(t, 2, packed.Nq)
	group := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, group))
	require.Len(t, group.Placeholders, 1)
	require.Equal(t, commonpb.PlaceholderType_VarChar, group.Placeholders[0].Type)
	require.Equal(t, []string{"three", ""}, funcutil.GetVarCharFromPlaceholder(group.Placeholders[0]))

	text.GetScalars().ValidData = []bool{false, false, false}
	packed, err = n.Pack(q.Result, q.Binding)
	require.NoError(t, err)
	require.True(t, packed.AllNull())
	empty, err := EmptySearchResponseFunc(packed)
	require.NoError(t, err)
	require.NotNil(t, empty.Results.Ids.GetStrId())
	require.Empty(t, empty.Results.Ids.GetStrId().Data)
	require.Equal(t, []int64{0, 0, 0}, empty.Results.Topks)

	n.IDs = testSearchResultStringIDs("z%", "a", "x", "b")
	_, err = n.Pack(q.Result, q.Binding)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "some of the provided primary key IDs do not exist: missing IDs = [z% x]")
}

func TestPackPlaceholderStructAndOmittedValidity(t *testing.T) {
	q := pkLookup(nil, 1, 10, 2, 20, 3, 30)
	child := q.Result.FieldsData[1]
	q.Result.FieldsData[1] = &schemapb.FieldData{
		FieldName: "books", Type: schemapb.DataType_ArrayOfStruct,
		Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{
			Fields: []*schemapb.FieldData{pkText(102, "author", "a", "b", "c"), child},
		}},
	}
	n := PackPlaceholderNode{IDs: testSearchResultIDs(3, 1, 2), PrimaryField: q.Binding.ReadSchema.Fields[0], FieldToFetch: "books[vec]"}
	packed, err := n.Pack(q.Result, q.Binding)
	require.NoError(t, err)
	group := &commonpb.PlaceholderGroup{}
	require.NoError(t, proto.Unmarshal(packed.PlaceholderGroup, group))
	require.True(t, proto.Equal(funcutil.Float32VectorsToPlaceholderGroup([][]float32{{3, 30}, {1, 10}, {2, 20}}), group))
	n.FieldToFetch = "photos[vec]"
	_, err = n.Pack(q.Result, q.Binding)
	require.ErrorIs(t, err, merr.ErrFieldNotFound)

	// A nullable vector with no data and an omitted bitmap denotes all nulls.
	q = pkLookup(nil)
	q.Binding.ReadSchema.Fields[1].Nullable = true
	n.FieldToFetch = "vec"
	packed, err = n.Pack(q.Result, q.Binding)
	require.NoError(t, err)
	require.True(t, packed.AllNull())
	require.Equal(t, []bool{false, false, false}, packed.ValidData)
}

func TestPackPlaceholderRejectsInvalidLookup(t *testing.T) {
	q := pkLookup(nil, 1, 10, 2, 20, 3, 30)
	var b dag.Builder
	input := dag.AddInput[*frame.QueryResponse](&b, "lookup")
	n := PackPlaceholderNode{ID: "pack", Input: input, IDs: testSearchResultIDs(3, 1, 2), PrimaryField: q.Binding.ReadSchema.Fields[0], FieldToFetch: "vec"}
	q.Result.Status = merr.Status(merr.ErrCollectionNotFound)
	_, err := run(t, &b, input.Bind(q), dag.Add(&b, n))
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)

	q.Result.Status = merr.Success()
	_, err = n.Pack(&milvuspb.QueryResults{Status: merr.Success()}, q.Binding)
	require.ErrorIs(t, err, merr.ErrFieldNotFound)
	require.ErrorContains(t, err, "primary key field not found in query result")
	n.IDs = testSearchResultIDs(8, 1, 5, 3)
	_, err = n.Pack(q.Result, q.Binding)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "some of the provided primary key IDs do not exist: missing IDs = [8 5]")
	n.IDs = testSearchResultIDs(3, 1, 9)
	_, err = n.Pack(q.Result, q.Binding)
	require.ErrorIs(t, err, merr.ErrInconsistentRequery)
	n.IDs = testSearchResultIDs(3, 1, 2)
	q.Result.FieldsData[1] = longs(101, 1, 2, 3)
	q.Result.FieldsData[1].FieldName = "vec"
	_, err = n.Pack(q.Result, q.Binding)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "field is not a vector field")
}

func TestSearchByPKRejectsBothBranches(t *testing.T) {
	// Leaving both branches active must fail the same typed join the routed
	// graph uses, even when both responses are individually valid.
	q := pkLookup(nil, 1, 10, 2, 20, 3, 30)
	var b dag.Builder
	lookup := dag.AddInput[*frame.QueryResponse](&b, "lookup")
	pack := dag.Add(&b, PackPlaceholderNode{
		ID: "pack", Input: lookup, IDs: testSearchResultIDs(1, 2, 3),
		PrimaryField: q.Binding.ReadSchema.Fields[0], FieldToFetch: "vec",
	})
	empty := dag.Add(&b, NewEmptySearchResponseFunc("empty", pack))
	main := dag.AddInput[*milvuspb.SearchResults](&b, "main")
	expanded := dag.Add(&b, ExpandNullVectorsNode{ID: "expand", Input: main, Packed: pack})
	merged := dag.Add(&b, dag.MergeExactlyOne(dag.NodeSpec{ID: "merge", Kind: frame.KindControl}, empty, expanded))
	resp := &milvuspb.SearchResults{Status: merr.Success(), Results: &schemapb.SearchResultData{NumQueries: 3, Topks: []int64{0, 0, 0}}}
	_, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, merged.NodeID()), lookup.Bind(q), main.Bind(resp))
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "exactly-one join \"merge\" has 2 active inputs")
}

func TestSearchByPKInvalidResultShape(t *testing.T) {
	p := &frame.PackedPlaceholder{OrigNQ: 3, ValidNQ: 2, ValidData: []bool{true, false, true}}
	_, err := EmptySearchResponseFunc(p)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	for _, topks := range [][]int64{{1}, {1, 2, 3}} {
		resp := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{Topks: topks}}
		_, err := (ExpandNullVectorsNode{}).Expand(resp, p)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	for _, aggTopks := range [][]int64{{2}, {2, 1, 3}} {
		resp := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{Topks: []int64{0, 0}, AggTopks: aggTopks}}
		_, err := (ExpandNullVectorsNode{}).Expand(resp, p)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

func TestExpandNullVectorsExpandsAggTopks(t *testing.T) {
	p := &frame.PackedPlaceholder{OrigNQ: 3, ValidNQ: 2, ValidData: []bool{true, false, true}}
	resp := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 2,
			Topks:      []int64{0, 0},
			AggTopks:   []int64{2, 1},
			AggBuckets: []*schemapb.AggBucket{{Count: 5}, {Count: 3}, {Count: 1}},
		},
	}
	before := proto.CloneOf(resp)
	got, err := (ExpandNullVectorsNode{}).Expand(resp, p)
	require.NoError(t, err)
	require.Equal(t, dag.ActionContinue, got.Action)
	require.EqualValues(t, 3, got.Output.Results.NumQueries)
	require.Equal(t, []int64{0, 0, 0}, got.Output.Results.Topks)
	require.Equal(t, []int64{2, 0, 1}, got.Output.Results.AggTopks)
	require.Len(t, got.Output.Results.AggBuckets, 3)
	require.True(t, proto.Equal(before, resp))
}

func TestPlaceholderNodesRejectCrossGraphInputs(t *testing.T) {
	var b, other dag.Builder
	resp := dag.AddInput[*milvuspb.SearchResults](&b, "resp")
	foreignResp := dag.AddInput[*milvuspb.SearchResults](&other, "resp")
	packed := dag.AddInput[*frame.PackedPlaceholder](&other, "packed")
	lookup := dag.AddInput[*frame.QueryResponse](&other, "lookup")
	req := dag.AddInput[*internalpb.SearchRequest](&other, "req")
	in, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, resp.NodeID()), resp.Bind(&milvuspb.SearchResults{}))
	require.NoError(t, err)
	for _, n := range []dag.Node[*frame.PackedPlaceholder]{EmbeddingNode{Input: req}, PackPlaceholderNode{Input: lookup}} {
		_, err := n.Run(t.Context(), nil, in)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, "another graph")
	}
	for _, n := range []dag.Node[*milvuspb.SearchResults]{
		NewEmptySearchResponseFunc("empty", packed),
		ExpandNullVectorsNode{Input: foreignResp, Packed: packed},
		ExpandNullVectorsNode{Input: resp, Packed: packed},
	} {
		_, err := n.Run(t.Context(), nil, in)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, "another graph")
	}
}

func TestExpandNullVectorRecalls(t *testing.T) {
	for _, tc := range []struct {
		mask          []bool
		recalls, want []float32
	}{
		{[]bool{false, true, false, true}, []float32{.5, 1}, []float32{0, .5, 0, 1}},
		{[]bool{true, true}, []float32{.5, 1}, []float32{.5, 1}},
		{nil, []float32{.5, 1}, []float32{.5, 1}},
		{[]bool{true, false, true}, []float32{.5}, nil},
		{[]bool{true, false, true}, []float32{.5, 1, .25}, nil},
	} {
		resp := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{NumQueries: 2, Topks: []int64{2, 1}, Recalls: tc.recalls}}
		packed := &frame.PackedPlaceholder{OrigNQ: int64(max(2, len(tc.mask))), ValidNQ: 2, ValidData: tc.mask}
		before := proto.CloneOf(resp)
		got, err := (ExpandNullVectorsNode{}).Expand(resp, packed)
		require.True(t, proto.Equal(before, resp))
		if tc.want == nil {
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.ErrorContains(t, err, "recalls")
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.want, got.Output.Results.Recalls)
		require.Equal(t, packed.OrigNQ, got.Output.Results.NumQueries)
	}
}
