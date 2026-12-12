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

package frontend

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type highlightAnalyzer struct{}

func (*highlightAnalyzer) RunAnalyzer(context.Context, *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error) {
	panic("unpatched")
}

func TestHighlightStreamingAnalyzer(t *testing.T) {
	for _, scenario := range []string{"success", "old schema", "no channel", "business", "late business", "transport", "canceled", "malformed"} {
		mockey.PatchConvey(scenario, t, func() {
			version := int32(0) // Zero is an exact version, not the current-schema selector.
			if scenario == "old schema" {
				version = 3
			}
			info := &model.CollectionMeta{CollectionID: 7, Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Version: version}}, VChannels: []string{"p_7v0", "p_7v1"}}
			if scenario == "no channel" {
				info.VChannels = nil
			}
			calls := 0
			mockey.Mock((*highlightAnalyzer).RunAnalyzer).To(func(_ *highlightAnalyzer, _ context.Context, req *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error) {
				calls++
				require.Equal(t, int64(100+calls), req.GetFieldAnalyzer().GetFieldId())
				require.Equal(t, int64(7), req.GetFieldAnalyzer().GetCollectionId())
				require.NotNil(t, req.GetFieldAnalyzer().ReadSchemaVersion)
				require.Equal(t, version, req.GetFieldAnalyzer().GetReadSchemaVersion())
				require.Equal(t, "p_7v0", req.GetFieldAnalyzer().GetVchannel())
				require.Equal(t, []string{"default", "zh", "default", "zh"}, req.GetFieldAnalyzer().GetAnalyzerNames())
				require.NotNil(t, req.GetHighlight())
				require.Equal(t, int64(2), req.GetHighlight().GetSearchTextNum())
				require.Equal(t, int64(2), req.GetHighlight().GetCorpusTextNum())
				require.Equal(t, []int64{1, 1}, req.GetHighlight().GetTopks())
				require.Equal(t, [][]byte{[]byte("hello"), []byte("世界"), []byte("hello 👋"), []byte("你好世界")}, req.GetPlaceholder())
				if scenario == "transport" {
					return nil, streamingstatus.NewOnShutdownError("WAL is closing")
				}
				if scenario == "canceled" {
					return nil, context.DeadlineExceeded
				}
				if scenario == "business" || (scenario == "late business" && calls == 2) {
					return &streamingpb.StreamingNodeRunAnalyzerResponse{Status: merr.Status(merr.ErrParameterInvalid)}, nil
				}
				resp := &streamingpb.StreamingNodeRunAnalyzerResponse{Status: merr.Success(), Result: &streamingpb.StreamingNodeRunAnalyzerResponse_Highlight{Highlight: &streamingpb.HighlightResult{Results: []*streamingpb.HighlightRowResult{
					{Fragments: []*streamingpb.HighlightFragment{{Offsets: []int64{0, 5}}}},
					{Fragments: []*streamingpb.HighlightFragment{{Offsets: []int64{2, 4}}}},
				}}}}
				if scenario == "malformed" {
					resp.GetHighlight().Results = resp.GetHighlight().Results[:1]
				}
				return resp, nil
			}).Build()
			req := &querypb.GetHighlightRequest{Topks: []int64{1, 1}}
			for _, id := range []int64{101, 102} {
				req.Tasks = append(req.Tasks, &querypb.HighlightTask{FieldId: id, Texts: []string{"hello", "世界", "hello 👋", "你好世界"}, SearchTextNum: 2, CorpusTextNum: 2, AnalyzerNames: []string{"default", "zh", "default", "zh"}, Options: &querypb.HighlightOptions{FragmentSize: 100, NumOfFragments: 5}})
			}
			result, err := runLexicalAnalyzer(t.Context(), &highlightAnalyzer{}, info, req)
			if scenario != "success" && scenario != "old schema" {
				require.Error(t, err)
				require.Nil(t, result, "do not publish partial highlight results")
				if scenario == "business" || scenario == "late business" {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
				}
				if scenario == "transport" {
					require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				}
				if scenario == "canceled" {
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, 2, calls)
			require.Len(t, result.Results, 4)
			require.Equal(t, []int64{0, 5}, result.Results[0].Fragments[0].Offsets)
			require.Equal(t, []int64{2, 4}, result.Results[1].Fragments[0].Offsets)
		})
	}
}

func TestLexicalHighlightUsesAttemptLocalRows(t *testing.T) {
	schema := mustNewSchemaInfo(searchByPKBM25Schema())
	schema.MultiAnalyzerFieldMap.Insert(101, 103)
	info := &model.CollectionMeta{CollectionID: 7, Schema: schema, VChannels: []string{"p_7v0"}}
	plan := &SearchPlan{schema: schema, meta: info, Analyzer: &highlightAnalyzer{}}
	task := &highlightTask{HighlightTask: &querypb.HighlightTask{FieldId: 101, FieldName: "text", Texts: []string{"界"}, SearchTextNum: 1, AnalyzerNames: []string{"zh"}}, preTags: [][]byte{[]byte("<b>")}, postTags: [][]byte{[]byte("</b>")}}
	op := &LexicalHighlighter{tasks: map[int64]*highlightTask{101: task}}
	rows := searchByPKBM25QueryResult([]int64{1}, []string{"世界"}, nil).FieldsData
	rows[0] = proto.CloneOf(rows[1])
	rows[0].FieldId = 103
	rows[0].FieldName = "lang"
	rows[0].GetScalars().GetStringData().Data = []string{""}
	result := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{Ids: testSearchResultIDs(1), Topks: []int64{1}, FieldsData: rows}}
	patch := mockey.Mock((*highlightAnalyzer).RunAnalyzer).To(func(_ *highlightAnalyzer, _ context.Context, req *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error) {
		require.Equal(t, []string{"zh", "default"}, req.GetFieldAnalyzer().GetAnalyzerNames())
		require.Equal(t, [][]byte{[]byte("界"), []byte("世界")}, req.GetPlaceholder())
		return &streamingpb.StreamingNodeRunAnalyzerResponse{Status: merr.Success(), Result: &streamingpb.StreamingNodeRunAnalyzerResponse_Highlight{Highlight: &streamingpb.HighlightResult{Results: []*streamingpb.HighlightRowResult{{Fragments: []*streamingpb.HighlightFragment{{StartOffset: 0, EndOffset: 2, Offsets: []int64{1, 2}}}}}}}}, nil
	}).Build()
	defer patch.UnPatch()
	for range 2 {
		out, err := op.Apply(t.Context(), plan, proto.CloneOf(result))
		require.NoError(t, err)
		require.Equal(t, []string{"世<b>界</b>"}, out.Results.HighlightResults[0].Datas[0].Fragments)
		require.Equal(t, []string{"界"}, task.Texts)
	}
	for _, drop := range []int{0, 1} {
		invalid := proto.CloneOf(result)
		invalid.Results.FieldsData = []*schemapb.FieldData{invalid.Results.FieldsData[drop]}
		_, err := op.Apply(t.Context(), plan, invalid)
		require.Error(t, err)
	}
}
