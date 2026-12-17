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

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type testAnalyzer struct{}

func (*testAnalyzer) RunAnalyzer(context.Context, *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error) {
	panic("unexpected analyzer call")
}

func textField(id int64, values ...string) *schemapb.FieldData {
	return &schemapb.FieldData{FieldId: id, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{
		Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values}}},
	}}
}

func TestLexicalHighlightRunIsolation(t *testing.T) {
	const runs = 6
	requests := make(chan *querypb.GetHighlightRequest, runs)
	defer mockey.Mock((*testAnalyzer).RunAnalyzer).To(func(_ *testAnalyzer, _ context.Context, req *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error) {
		requests <- proto.Clone(req).(*querypb.GetHighlightRequest)
		return &querypb.GetHighlightResponse{Results: []*querypb.HighlightResult{
			{Fragments: []*querypb.HighlightFragment{{StartOffset: 0, EndOffset: 5, Offsets: []int64{1, 2, 3, 4}}}}, {},
		}}, nil
	}).Build().UnPatch()
	template := &querypb.HighlightTask{FieldId: 101, FieldName: "body", SearchTextNum: 1, Texts: []string{"query"}, AnalyzerNames: []string{"en"}}
	original := proto.Clone(template)
	spec := frame.HighlightSpec{Analyzer: &testAnalyzer{}, Tasks: []frame.HighlightTaskSpec{{
		HighlightTask: template, PreTags: [][]byte{[]byte("<b>"), []byte("<i>")}, PostTags: [][]byte{[]byte("</b>"), []byte("</i>")}, AnalyzerNameFieldID: 102,
	}}}
	var b dag.Builder
	in := dag.AddInput[*frame.SearchFrame](&b, "hits")
	out := dag.Add(&b, HighlightNode("highlight", in, spec))
	g := graph(t, &b, out.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{TraceEnabled: true})
	empty := searchData(nil, nil)
	empty.FieldsData = []*schemapb.FieldData{textField(101)}
	f := searchFrame(empty)
	r, err := exec.Run(t.Context(), g, in.Bind(f))
	require.NoError(t, err)
	require.Equal(t, dag.BypassSkipped, searchEvent(t, r, out.NodeID()).Status)
	skipped, err := dag.MustRead(r, out)
	require.NoError(t, err)
	require.Same(t, f, skipped)
	require.Empty(t, requests)

	d := searchData([]int64{1, 2}, []float32{.9, .8})
	texts := textField(101, "你好啊世界")
	texts.ValidData = []bool{true, false}
	d.FieldsData = []*schemapb.FieldData{texts, textField(102, "zh", "")}
	f = searchFrame(d)
	before := proto.Clone(d)
	results := make([]*dag.RunResult, runs)
	errs := make([]error, runs)
	var wg sync.WaitGroup
	for i := range runs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = exec.Run(t.Context(), g, in.Bind(f))
		}()
	}
	wg.Wait()
	require.True(t, proto.Equal(original, template))
	require.True(t, proto.Equal(before, d))
	for i := range runs {
		require.NoError(t, errs[i])
		result, err := dag.MustRead(results[i], out)
		require.NoError(t, err)
		require.Equal(t, frame.KindAnalyzer, searchEvent(t, results[i], out.NodeID()).Kind)
		col := result.Results[0].HighlightResults[0]
		require.Equal(t, "body", col.FieldName)
		require.Equal(t, []string{"你<b>好</b>啊<i>世</i>界"}, col.Datas[0].Fragments)
		require.Empty(t, col.Datas[1].Fragments)
	}
	require.Len(t, requests, runs)
	for range runs {
		req := <-requests
		require.Equal(t, d.Topks, req.GetTopks())
		require.Equal(t, []string{"query", "你好啊世界", ""}, req.Tasks[0].Texts)
		require.Equal(t, []string{"en", "zh", "default"}, req.Tasks[0].AnalyzerNames)
		require.EqualValues(t, 2, req.Tasks[0].CorpusTextNum)
	}
}

func TestLexicalHighlightErrors(t *testing.T) {
	task := frame.HighlightTaskSpec{HighlightTask: &querypb.HighlightTask{FieldId: 101, FieldName: "body"}, AnalyzerNameFieldID: 102}
	spec := frame.HighlightSpec{Analyzer: &testAnalyzer{}, Tasks: []frame.HighlightTaskSpec{task}}
	for _, tc := range []struct {
		fields []*schemapb.FieldData
		want   string
	}{
		{[]*schemapb.FieldData{longs(100, 1)}, "text field not in output"},
		{[]*schemapb.FieldData{textField(101)}, "has 0 rows"},
		{[]*schemapb.FieldData{textField(101, "a")}, "analyzer name field"},
		{[]*schemapb.FieldData{textField(101, "a"), textField(102)}, "has 0 rows"},
	} {
		d := &schemapb.SearchResultData{FieldsData: tc.fields, Topks: []int64{1}}
		_, err := lexicalHighlight(t.Context(), spec, d, 1)
		require.ErrorContains(t, err, tc.want)
	}
	d := &schemapb.SearchResultData{FieldsData: []*schemapb.FieldData{textField(101, "a"), textField(102, "en")}, Topks: []int64{1}}
	t.Run("RPC failure", func(t *testing.T) {
		defer mockey.Mock((*testAnalyzer).RunAnalyzer).Return(nil, context.Canceled).Build().UnPatch()
		_, err := lexicalHighlight(t.Context(), spec, d, 1)
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("missing row", func(t *testing.T) {
		defer mockey.Mock((*testAnalyzer).RunAnalyzer).Return(&querypb.GetHighlightResponse{}, nil).Build().UnPatch()
		_, err := lexicalHighlight(t.Context(), spec, d, 1)
		require.ErrorContains(t, err, "result count")
	})
	_, err := rowAlignedStringFieldData(nil, 1)
	require.Error(t, err)
	text := textField(101, "a")
	text.ValidData = []bool{true, true}
	_, err = rowAlignedStringFieldData(text, 1)
	require.ErrorContains(t, err, "ValidData length")
	_, err = rowAlignedStringFieldData(text, 2)
	require.ErrorContains(t, err, "compact rows")
}

func TestSemanticHighlightErrors(t *testing.T) {
	model := &highlight.SemanticHighlight{}
	defer mockey.Mock((*highlight.SemanticHighlight).FieldIDs).Return([]int64{}).Build().UnPatch()
	defer mockey.Mock((*highlight.SemanticHighlight).HasDynamicFields).Return(true).Build().UnPatch()
	defer mockey.Mock((*highlight.SemanticHighlight).DynamicFieldID).Return(int64(102)).Build().UnPatch()
	defer mockey.Mock((*highlight.SemanticHighlight).DynamicFieldNames).Return([]string{"title"}).Build().UnPatch()
	for _, tc := range []struct {
		field *schemapb.FieldData
		want  string
	}{
		{longs(100, 1), "not in output"},
		{&schemapb.FieldData{FieldId: 102}, "no scalar"},
		{textField(102, "text"), "no JSON"},
		{&schemapb.FieldData{FieldId: 102, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte("{")}}},
		}}}, "invalid JSON"},
	} {
		_, err := semanticHighlight(t.Context(), model, &schemapb.SearchResultData{FieldsData: []*schemapb.FieldData{tc.field}}, 1)
		require.ErrorContains(t, err, tc.want)
	}
	t.Run("model failed", func(t *testing.T) {
		defer mockey.Mock((*highlight.SemanticHighlight).Process).Return(nil, nil, context.Canceled).Build().UnPatch()
		_, err := processFieldHighlight(t.Context(), model, "title", []string{"body"}, []int64{1})
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("missing scores", func(t *testing.T) {
		defer mockey.Mock((*highlight.SemanticHighlight).Process).Return([][]string{{"text"}}, nil, nil).Build().UnPatch()
		_, err := processFieldHighlight(t.Context(), model, "title", []string{"body"}, []int64{1})
		require.ErrorContains(t, err, "scores size")
	})
}
