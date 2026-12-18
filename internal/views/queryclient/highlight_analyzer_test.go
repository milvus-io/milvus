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

package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestHighlightStreamingAnalyzer(t *testing.T) {
	for _, scenario := range []string{"success", "old schema", "no analyzer", "no channel", "business", "late business", "transport", "canceled", "malformed"} {
		mockey.PatchConvey(scenario, t, func() {
			version := int32(0) // Zero is an exact version, not the current-schema selector.
			if scenario == "old schema" {
				version = 3
			}
			channel := []string{"p_7v0", "p_7v1"}
			if scenario == "no channel" {
				channel = nil
			}
			op := &boundAnalyzer{client: &testSearchAnalyzer{}, binding: &frame.ReadBinding{CollectionID: 7, ReadSchema: &schemapb.CollectionSchema{Version: version}, VChannels: channel}}
			if scenario == "no analyzer" {
				op.client = nil
			}
			calls := 0
			mockey.Mock((*testSearchAnalyzer).RunAnalyzer).To(func(_ *testSearchAnalyzer, _ context.Context, req *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error) {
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
			task := &querypb.GetHighlightRequest{Topks: []int64{1, 1}}
			for _, id := range []int64{101, 102} {
				task.Tasks = append(task.Tasks, &querypb.HighlightTask{FieldId: id, Texts: []string{"hello", "世界", "hello 👋", "你好世界"}, SearchTextNum: 2, CorpusTextNum: 2, AnalyzerNames: []string{"default", "zh", "default", "zh"}, Options: &querypb.HighlightOptions{FragmentSize: 100, NumOfFragments: 5}})
			}
			res, err := op.RunAnalyzer(t.Context(), task)
			if scenario != "success" && scenario != "old schema" {
				require.Error(t, err)
				require.Nil(t, res, "do not publish partial highlight results")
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
			require.Len(t, res.Results, 4)
			require.Equal(t, []int64{0, 5}, res.Results[0].Fragments[0].Offsets)
			require.Equal(t, []int64{2, 4}, res.Results[1].Fragments[0].Offsets)
		})
	}
}
