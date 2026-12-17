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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestProjectSearchFieldsDoesNotChangeReducedColumns(t *testing.T) {
	s := schema()
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON})
	d := searchData([]int64{1}, []float32{.9})
	d.FieldsData = []*schemapb.FieldData{longs(100, 1), nil, longs(101, 7), {FieldId: 102}, {FieldId: 999, FieldName: "intermediate"}}
	d.OutputFields = []string{"intermediate"}
	d.HighlightResults = []*commonpb.HighlightResult{{FieldName: "intermediate"}}
	before := proto.Clone(d)
	f := searchFrame(d)
	f.AllSearchCount = 88
	f.TopK, f.Offset = 3, 1
	var b dag.Builder
	in := dag.AddInput[*frame.SearchFrame](&b, "reduced")
	project := dag.Add(&b, SearchProjectNode("project", in, frame.SearchProjectSpec{
		Schema: s, TranslatedOutputFields: []string{"val", "$meta"},
		Output: &frame.SearchOutputSpec{PrimaryField: s.Fields[0], CollectionName: "alias", UserOutputFields: []string{"val", "dynamic_key"}},
	}))
	out, err := run(t, &b, in.Bind(f), project)
	require.NoError(t, err)
	r := out.Results[0]
	require.NotSame(t, d, r)
	require.Equal(t, "alias", out.CollectionName)
	require.True(t, out.ResultSizeInsufficient)
	require.False(t, f.ResultSizeInsufficient)
	require.Equal(t, "pk", r.PrimaryFieldName)
	require.Equal(t, []string{"val", "dynamic_key"}, r.OutputFields)
	require.Len(t, r.FieldsData, 2)
	require.Equal(t, "val", r.FieldsData[0].FieldName)
	require.Equal(t, schemapb.DataType_JSON, r.FieldsData[1].Type)
	require.True(t, r.FieldsData[1].IsDynamic)
	require.Same(t, d.FieldsData[2].GetScalars().GetLongData(), r.FieldsData[0].GetScalars().GetLongData())
	require.Equal(t, d.HighlightResults, r.HighlightResults)
	require.EqualValues(t, 88, r.AllSearchCount)
	require.True(t, proto.Equal(before, d))
}

func TestProjectStructAndExplicitPrimaryKey(t *testing.T) {
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		s := schema()
		s.Fields[0].DataType = pkType
		s.StructArrayFields = []*schemapb.StructArrayFieldSchema{
			{FieldID: 200, Name: "clips", Fields: []*schemapb.FieldSchema{
				{FieldID: 201, Name: "clips[start]", DataType: schemapb.DataType_Array},
				{FieldID: 202, Name: "clips[end]", DataType: schemapb.DataType_Array},
			}},
			{FieldID: 300, Name: "photos", Fields: []*schemapb.FieldSchema{{FieldID: 301, Name: "photos[url]"}}},
		}
		d := searchData([]int64{17}, []float32{.856})
		if pkType == schemapb.DataType_VarChar {
			d.Ids = testSearchResultStringIDs("A")
		}
		d.FieldsData = []*schemapb.FieldData{{FieldId: 201}, {FieldId: 202}, longs(101, 5)}
		before := proto.Clone(d)
		var b dag.Builder
		input := dag.AddInput[*frame.SearchFrame](&b, "reduced")
		out := dag.Add(&b, SearchProjectNode("project", input, frame.SearchProjectSpec{
			Schema: s, TranslatedOutputFields: []string{"val", "clips[start]"},
			Output: &frame.SearchOutputSpec{
				PrimaryField: s.Fields[0], CollectionName: "alias",
				UserOutputFields: []string{"val", "clips[start]"}, IncludePrimaryKey: true,
			},
		}))
		g := graph(t, &b, out.NodeID())
		exec := dag.NewExecutor(dag.ExecConfig{})
		for range 2 {
			run, err := exec.Run(t.Context(), g, input.Bind(searchFrame(d)))
			require.NoError(t, err)
			result, err := dag.MustRead(run, out)
			require.NoError(t, err)
			data := result.Results[0]
			require.Equal(t, []string{"val", "clips", "pk"}, data.OutputFields)
			require.Len(t, data.FieldsData, 3)
			children := data.FieldsData[1].GetStructArrays().GetFields()
			require.Len(t, children, 1)
			require.Equal(t, "start", children[0].GetFieldName())
			require.Equal(t, pkType, data.FieldsData[2].GetType())
			if pkType == schemapb.DataType_Int64 {
				require.Same(t, d.Ids.GetIntId(), data.FieldsData[2].GetScalars().GetLongData())
			} else {
				require.Same(t, d.Ids.GetStrId(), data.FieldsData[2].GetScalars().GetStringData())
			}
			require.Equal(t, d.Scores, data.Scores)
			require.True(t, proto.Equal(before, d))
		}
	}
}

func TestReconstructStructFieldNames(t *testing.T) {
	s := schema()
	s.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "clips", Fields: []*schemapb.FieldSchema{{FieldID: 201}}}}
	for _, name := range []string{"start", "clips[start", "[start]", "clips[]"} {
		r, names := ReconstructStructFieldData(t.Context(), []*schemapb.FieldData{{FieldId: 201, FieldName: name}}, nil, s)
		require.Equal(t, []string{"clips"}, names)
		require.Equal(t, name, r[0].GetStructArrays().GetFields()[0].GetFieldName())
	}
}

func TestRetainedRequeryCostAndSkip(t *testing.T) {
	delta := segcore.StorageCost{ScannedRemoteBytes: 2, ScannedTotalBytes: 4}
	column := longs(101, 8, 9)
	var requested *schemapb.IDs
	var columns []string
	var calls int
	read := func(_ context.Context, _ frame.ExecutionMeta, ids *schemapb.IDs, names []string) (*frame.FieldBatch, segcore.StorageCost, error) {
		calls++
		requested = proto.Clone(ids).(*schemapb.IDs)
		columns = slices.Clone(names)
		return &frame.FieldBatch{Source: frame.FieldsFromRetainedRead, Fields: []*schemapb.FieldData{column}}, delta, nil
	}
	var b dag.Builder
	in := dag.AddInput[*frame.SearchFrame](&b, "reduced")
	fields := dag.Add(&b, RetainedRequeryNode("requery", in, []string{"val"}, read))
	g := graph(t, &b, fields.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger, TraceEnabled: true})
	empty := searchFrame(&schemapb.SearchResultData{Ids: &schemapb.IDs{}, Topks: []int64{0}})
	out, err := exec.Run(t.Context(), g, in.Bind(empty))
	require.NoError(t, err)
	require.Zero(t, calls)
	require.Nil(t, out.Cost)
	require.Equal(t, dag.BypassSkipped, searchEvent(t, out, fields.NodeID()).Status)
	batch, err := dag.MustRead(out, fields)
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.Empty(t, batch.Fields)
	require.Equal(t, frame.FieldsFromRetainedRead, batch.Source)
	a := searchData([]int64{7, 7, 8}, []float32{1, .9, .8})
	bb := searchData([]int64{7, 9}, []float32{1, .7})
	fused := searchFrame(a)
	fused.Mode = frame.SearchFused
	for _, tc := range []struct {
		f   *frame.SearchFrame
		ids *schemapb.IDs
	}{
		{searchFrame(a, bb), testSearchResultIDs(7, 8, 9)},
		{searchFrame(&schemapb.SearchResultData{Ids: testSearchResultStringIDs("b", "a", "b")}), testSearchResultStringIDs("b", "a")},
		{fused, a.Ids},
	} {
		out, err := exec.Run(t.Context(), g, in.Bind(tc.f))
		require.NoError(t, err)
		require.True(t, proto.Equal(requested, tc.ids))
		require.Equal(t, []string{"val"}, columns)
		require.Equal(t, delta, out.Cost)
		require.Equal(t, delta, searchEvent(t, out, fields.NodeID()).Cost)
		require.Equal(t, &dag.NodeProfile{
			InputRows: int64(typeutil.GetSizeOfIDs(tc.ids)), OutputRows: 2, OutputBytes: int64(proto.Size(column)),
		}, searchEvent(t, out, fields.NodeID()).Profile)
	}
	require.Equal(t, 3, calls)
	var failed dag.Builder
	source := dag.AddInput[*frame.SearchFrame](&failed, "reduced")
	requery := dag.Add(&failed, RetainedRequeryNode("requery", source, nil, func(context.Context, frame.ExecutionMeta, *schemapb.IDs, []string) (*frame.FieldBatch, segcore.StorageCost, error) {
		return nil, segcore.StorageCost{}, merr.ErrInconsistentRequery
	}))
	_, err = run(t, &failed, source.Bind(fused), requery)
	require.ErrorIs(t, err, merr.ErrInconsistentRequery)
}

func TestOrganizeSharedRequery(t *testing.T) {
	s := schema()
	spec := frame.OrganizeFieldsSpec{Schema: s, PrimaryField: s.Fields[0], CollectionID: 500}
	d := searchData([]int64{3, 1}, []float32{.9, .8})
	target := searchFrame(d)
	raw := []*schemapb.FieldData{longs(100, 3, 1), longs(101, 30, 10)}
	cost := segcore.StorageCost{ScannedTotalBytes: 123}
	for _, shared := range []bool{false, true} {
		var b dag.Builder
		in := dag.AddInput[*frame.SearchFrame](&b, "hits")
		calls := 0
		fields := dag.Add(&b, RetainedRequeryNode("read", in, []string{"val"}, func(context.Context, frame.ExecutionMeta, *schemapb.IDs, []string) (*frame.FieldBatch, segcore.StorageCost, error) {
			calls++
			return &frame.FieldBatch{Source: frame.FieldsFromRetainedRead, Fields: raw}, cost, nil
		}))
		before := dag.Add(&b, OrganizeFieldsNode("before", in, fields, spec))
		after := before
		if shared {
			after = dag.Add(&b, OrganizeFieldsNode("after", before, fields, spec))
		}
		output, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(t.Context(), graph(t, &b, after.NodeID()), in.Bind(target))
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.Equal(t, cost, output.Cost)
		result, err := dag.MustRead(output, after)
		require.NoError(t, err)
		require.Empty(t, d.FieldsData)
		got := result.Results[0].FieldsData[1]
		require.Equal(t, []int64{30, 10}, got.GetScalars().GetLongData().GetData())
		if shared {
			require.NotSame(t, raw[1], got)
			got.GetScalars().GetLongData().Data[0] = 123
			require.EqualValues(t, 30, raw[1].GetScalars().GetLongData().Data[0])
		} else {
			require.Same(t, raw[1], got)
		}
	}
}

func TestOrganizeReducedElements(t *testing.T) {
	s := schema()
	spec := frame.OrganizeFieldsSpec{Schema: s, PrimaryField: s.Fields[0]}
	candidates := searchData([]int64{7, 7, 8}, []float32{.9, .8, .7})
	candidates.ElementIndices = &schemapb.LongArray{Data: []int64{2, 1, 0}}
	candidates.FieldsData = []*schemapb.FieldData{longs(101, 72, 71, 80)}
	winners := searchData([]int64{8, 7}, []float32{.9, .8})
	winners.ElementIndices = &schemapb.LongArray{Data: []int64{0, 2}}
	var b dag.Builder
	source := dag.AddInput[*frame.SearchFrame](&b, "candidates")
	hits := dag.AddInput[*frame.SearchFrame](&b, "winners")
	fields := dag.Add(&b, ReducedFieldExtractFunc("fields", source))
	out := dag.Add(&b, OrganizeFieldsNode("organize", hits, fields, spec))
	g := graph(t, &b, out.NodeID(), fields.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{})
	r, err := exec.Run(t.Context(), g, source.Bind(searchFrame(candidates)), hits.Bind(searchFrame(winners)))
	require.NoError(t, err)
	result, err := dag.MustRead(r, out)
	require.NoError(t, err)
	require.Equal(t, []int64{80, 72}, result.Results[0].FieldsData[0].GetScalars().GetLongData().GetData())
	require.Empty(t, winners.FieldsData)
	batch, err := dag.MustRead(r, fields)
	require.NoError(t, err)
	require.Equal(t, frame.FieldsFromReduce, batch.Source)
	require.Same(t, candidates.FieldsData[0], batch.Fields[0])
	winners.ElementIndices.Data[1] = 4
	_, err = exec.Run(t.Context(), g, source.Bind(searchFrame(candidates)), hits.Bind(searchFrame(winners)))
	require.ErrorIs(t, err, merr.ErrInconsistentRequery)
}

func TestFieldBatchAlignment(t *testing.T) {
	s := schema()
	spec := frame.OrganizeFieldsSpec{Schema: s, PrimaryField: s.Fields[0]}
	dest := searchData([]int64{2}, []float32{1})
	targets := []*schemapb.SearchResultData{dest, searchData(nil, nil)}
	batch := &frame.FieldBatch{Fields: []*schemapb.FieldData{longs(101, 20, 10)}, IDs: testSearchResultIDs(1, 2), RowMapping: []int{1, 0}}
	results, err := organizeFields(targets, batch, spec, false)
	require.NoError(t, err)
	require.Equal(t, []int64{20}, results[0].FieldsData[0].GetScalars().GetLongData().GetData())
	require.EqualValues(t, 101, results[1].FieldsData[0].GetFieldId())
	require.Nil(t, results[1].FieldsData[0].GetScalars())
	results, err = organizeFields(targets, &frame.FieldBatch{}, spec, false)
	require.NoError(t, err)
	require.Empty(t, results[0].FieldsData)
	for _, bad := range []*frame.FieldBatch{
		{Fields: batch.Fields},
		{Fields: batch.Fields, IDs: batch.IDs, RowMapping: []int{0}},
		{Fields: batch.Fields, IDs: batch.IDs, ElementIndices: []int64{1}},
		{Fields: batch.Fields, IDs: batch.IDs, ElementIndices: []int64{1, 2}},
	} {
		_, err = organizeFields(targets[:1], bad, spec, false)
		require.Error(t, err)
	}
	pk := &schemapb.FieldData{FieldId: 100, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"b", "a"}}}}}}
	require.True(t, resultHasIDs([]*schemapb.FieldData{pk}, spec.PrimaryField, testSearchResultStringIDs("b", "a")))
	require.False(t, resultHasIDs([]*schemapb.FieldData{pk}, spec.PrimaryField, &schemapb.IDs{}))
}
