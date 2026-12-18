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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
)

// Execute individual DAG operations with the same edge checks as the host.
func runSearchStage[T any](ctx context.Context, value T, build func(dag.Ref[T]) dag.Node[*frame.SearchFrame]) (*frame.SearchFrame, error) {
	var b dag.Builder
	input := dag.AddInput[T](&b, "input")
	out := dag.Add(&b, build(input))
	g, err := b.Build(out.NodeID())
	if err != nil {
		return nil, err
	}
	r, err := dag.NewExecutor(dag.ExecConfig{}).Run(ctx, g, input.Bind(value))
	if err != nil {
		return nil, err
	}
	return dag.MustRead(r, out)
}

func testSearchResults(f *frame.SearchFrame) []*milvuspb.SearchResults {
	out := make([]*milvuspb.SearchResults, len(f.Results))
	for i, d := range f.Results {
		out[i] = &milvuspb.SearchResults{Status: merr.Success(), Results: d}
	}
	return out
}

func testReducedFrame(data []*milvuspb.SearchResults, scores []searchScoreInfo) *frame.SearchFrame {
	f := &frame.SearchFrame{SearchLayout: frame.SearchLayout{Scores: scores, IsAdvanced: len(data) > 1}}
	for _, r := range data {
		f.Results = append(f.Results, r.GetResults())
		f.AllSearchCount += r.GetResults().GetAllSearchCount()
	}
	return f
}

func testReductionTask(pk *schemapb.FieldSchema, nq, topK, offset int64, subs []*internalpb.SubSearchRequest) *searchFixture {
	return &searchFixture{
		searchCompiler: searchCompiler{
			schema:        &schemaInfo{PkField: pk},
			SearchRequest: &internalpb.SearchRequest{Nq: nq, Topk: topK, Offset: offset, SubReqs: subs},
			queryInfos:    make([]*planpb.QueryInfo, max(1, len(subs))),
		},
	}
}

func testReduce(ctx context.Context, task *searchFixture, parts []*internalpb.SearchResults) (*frame.SearchFrame, error) {
	pk, err := task.schema.GetPkField()
	if err != nil {
		return nil, err
	}
	batch := &frame.SearchBatch{SearchLayout: searchLayout(task.compile()), Results: parts}
	return runSearchStage(ctx, batch, func(input dag.Ref[*frame.SearchBatch]) dag.Node[*frame.SearchFrame] {
		return nodes.SearchReduceNode("reduce", input, frame.SearchReduceSpec{PKType: pk.GetDataType(), Schema: task.schema.CollectionSchema, QueryInfos: task.queryInfos, ReduceOffset: task.GetOffset(), CollectionID: task.GetCollectionID(), PartitionIDs: task.GetPartitionIDs()})
	})
}

func testRankSpec(t *testing.T, spec frame.RerankSpec, meta rerankMeta) *frame.RerankSpec {
	t.Helper()
	bound, err := bindRerankMeta(&spec, meta)
	require.NoError(t, err)
	return bound
}

func testRank(ctx context.Context, spec *frame.RerankSpec, results []*milvuspb.SearchResults, scores []searchScoreInfo) ([]*milvuspb.SearchResults, error) {
	f, err := runSearchStage(ctx, testReducedFrame(results, scores), func(input dag.Ref[*frame.SearchFrame]) dag.Node[*frame.SearchFrame] {
		if spec.Chain != nil {
			return nodes.FunctionChainNode("rank", input, *spec)
		}
		return nodes.ScoreRerankNode("rank", input, *spec)
	})
	if err != nil {
		return nil, err
	}
	return testSearchResults(f), nil
}

func testAssemble(ctx context.Context, collectionID int64, elements bool, results []*milvuspb.SearchResults, ranked *milvuspb.SearchResults) (*milvuspb.SearchResults, error) {
	var b dag.Builder
	candidates := dag.AddInput[*frame.SearchFrame](&b, "candidates")
	rank := dag.AddInput[*frame.SearchFrame](&b, "ranked")
	out := dag.Add(&b, nodes.HybridAssembleNode("assemble", candidates, rank, collectionID, elements))
	g, err := b.Build(out.NodeID())
	if err != nil {
		return nil, err
	}
	r, err := dag.NewExecutor(dag.ExecConfig{}).Run(ctx, g, candidates.Bind(testReducedFrame(results, nil)), rank.Bind(testReducedFrame([]*milvuspb.SearchResults{ranked}, nil)))
	if err != nil {
		return nil, err
	}
	f, err := dag.MustRead(r, out)
	if err != nil {
		return nil, err
	}
	return testSearchResults(f)[0], nil
}

func testHighlight(ctx context.Context, spec frame.HighlightSpec, result *milvuspb.SearchResults) ([]*milvuspb.SearchResults, error) {
	f, err := runSearchStage(ctx, testReducedFrame([]*milvuspb.SearchResults{result}, nil), func(input dag.Ref[*frame.SearchFrame]) dag.Node[*frame.SearchFrame] {
		return nodes.HighlightNode("highlight", input, spec)
	})
	if err != nil {
		return nil, err
	}
	return testSearchResults(f), nil
}

func TestSearchDAGRetainedReadAndHighlight(t *testing.T) {
	ctx, meter := querymeter.WithSearchUsage(t.Context())
	parent := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx = trace.ContextWithSpanContext(ctx, parent)
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{Name: "test", Version: 17, Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "body", DataType: schemapb.DataType_VarChar},
	}})
	template := &querypb.HighlightTask{FieldId: 101, FieldName: "body", SearchTextNum: 1, Texts: []string{"abc"}}
	task := &searchFixture{
		searchCompiler: searchCompiler{
			ctx:           ctx,
			schema:        schema,
			SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{Timestamp: 12}, CollectionID: 55, Nq: 1, Topk: 1},
			queryInfos:    []*planpb.QueryInfo{{RoundDecimal: 1}},
			needRequery:   true,
			highlighter: &LexicalHighlighter{tasks: map[int64]*highlightTask{101: {
				HighlightTask: template, preTags: [][]byte{[]byte("<b>")}, postTags: [][]byte{[]byte("</b>")},
			}}},
		},
		request:        &milvuspb.SearchRequest{CollectionName: "test"},
		queryViewPlans: []frame.ShardPlan{},
		traceEnabled:   true,
	}
	p, err := fixtureSearchPipeline(task)
	require.NoError(t, err)
	require.Equal(t, plan.FetchRetainedAfterRerank, p.fetch.Mode)
	cost := segcore.StorageCost{ScannedRemoteBytes: 10, ScannedTotalBytes: 80}
	delta := segcore.StorageCost{ScannedRemoteBytes: 3, ScannedTotalBytes: 9}
	var (
		sameMeter, sameSchema, retainedEmpty, hasSpan bool
		texts                                         []string
		outputIDs                                     []int64
		version                                       int32
		status                                        *commonpb.Status
	)

	query := mockTestTo(t, (*shardScanner).ScanRetained, func(_ *shardScanner, ctx context.Context, req frame.RetainedScanRequest) (*frame.QueryBatch, error) {
		sameMeter = querymeter.SearchUsageFromContext(ctx) == meter
		sameSchema = req.Binding.ReadSchema == schema.CollectionSchema && req.Binding.CollectionID == 55
		retainedEmpty = req.Plans != nil && len(req.Plans) == 0
		hasSpan = trace.SpanContextFromContext(ctx).TraceID() == parent.TraceID()
		outputIDs = slices.Clone(req.Req.OutputFieldsId)
		if err := merr.Error(status); err != nil {
			return nil, err
		}
		row := &internalpb.RetrieveResults{Ids: testSearchResultIDs(7), FieldsData: []*schemapb.FieldData{
			testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "id", 100, []int64{7}),
			testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_VarChar, "body", 101, []string{"abcd"}),
		}}
		r := frame.NewQueryBatch([]*internalpb.RetrieveResults{row}, req.Binding, req.Plans, req.Purpose)
		r.ScanCost = delta
		return r, nil
	})
	analyzer := mockTestTo(t, (*boundAnalyzer).RunAnalyzer, func(a *boundAnalyzer, _ context.Context, req *querypb.GetHighlightRequest) (*querypb.GetHighlightResponse, error) {
		version = a.binding.ReadSchema.GetVersion()
		texts = slices.Clone(req.GetTasks()[0].GetTexts())
		return &querypb.GetHighlightResponse{Results: []*querypb.HighlightResult{{Fragments: []*querypb.HighlightFragment{{Offsets: []int64{0, 3}, EndOffset: 4}}}}}, nil
	})
	d := &schemapb.SearchResultData{NumQueries: 1, TopK: 1, Topks: []int64{1}, Ids: testSearchResultIDs(7), Scores: []float32{.856}, AllSearchCount: 91}
	before := proto.Clone(d)
	for _, stream := range []bool{false, true} {
		var result *milvuspb.SearchResults
		var total segcore.StorageCost
		if stream {
			result, total, err = p.RunFromReduced(ctx, nil, []*milvuspb.SearchResults{{Results: d}}, testSearchScoreInfos("IP"), cost)
		} else {
			result, total, err = p.Run(ctx, nil, []*internalpb.SearchResults{{ResultData: d, MetricType: "IP"}}, cost)
		}
		require.NoError(t, err)
		require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 13, ScannedTotalBytes: 89}, total)
		require.True(t, sameMeter)
		require.True(t, sameSchema)
		require.True(t, retainedEmpty)
		require.True(t, hasSpan)
		require.ElementsMatch(t, []int64{100, 101, common.TimeStampField}, outputIDs)
		require.EqualValues(t, 17, version)
		require.Equal(t, []string{"abc", "abcd"}, texts)
		require.Equal(t, []string{"abc"}, template.Texts)
		require.Empty(t, result.Results.FieldsData)
		require.Equal(t, "id", result.Results.PrimaryFieldName)
		require.Equal(t, "test", result.CollectionName)
		require.Equal(t, []string{"<b>abc</b>d"}, result.Results.HighlightResults[0].Datas[0].Fragments)
		require.Equal(t, []float32{.9}, result.Results.Scores)
		require.EqualValues(t, 91, result.Results.AllSearchCount)
		require.True(t, proto.Equal(before, d))
	}
	empty := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{0}}}
	result, total, err := p.RunFromReduced(ctx, nil, []*milvuspb.SearchResults{empty}, testSearchScoreInfos("IP"), cost)
	require.NoError(t, err)
	require.Empty(t, result.Results.HighlightResults)
	require.Equal(t, cost, total)
	require.Equal(t, 2, query.Times())
	require.Equal(t, 2, analyzer.Times())
	// A retained-read failure must go back to the outer retry owner, with
	// no local retry or partial charge for the failed requery.
	status = merr.Status(merr.ErrInconsistentRequery)
	status.ErrorCode = commonpb.ErrorCode_Success
	_, total, err = p.RunFromReduced(ctx, nil, []*milvuspb.SearchResults{{Results: d}}, testSearchScoreInfos("IP"), cost)
	require.ErrorIs(t, err, merr.ErrInconsistentRequery)
	require.Equal(t, cost, total)
	require.Equal(t, 3, query.Times())
	require.Equal(t, 2, analyzer.Times())
}

func TestSearchDAGValidation(t *testing.T) {
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	task := testReductionTask(pk, 1, 1, 0, nil)
	task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}})
	task.request = &milvuspb.SearchRequest{}
	task.GroupByFieldId = 100
	task.queryInfos[0] = &planpb.QueryInfo{GroupByFieldId: 100}
	p, err := fixtureSearchPipeline(task)
	require.NoError(t, err)
	require.Equal(t, []int64{100}, p.layout.GroupByFieldIDs)
	require.Equal(t, "id", resolveFieldName(task.schema.CollectionSchema, 100))
	cost := segcore.StorageCost{ScannedRemoteBytes: 10, ScannedTotalBytes: 11}
	for _, reduced := range [][]*milvuspb.SearchResults{nil, {nil}, {{}, {}}} {
		_, actual, err := p.RunFromReduced(t.Context(), nil, reduced, testSearchScoreInfos("IP"), cost)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Equal(t, cost, actual)
	}
	task.highlighter = &LexicalHighlighter{tasks: map[int64]*highlightTask{123: {HighlightTask: &querypb.HighlightTask{FieldId: 123}}}}
	_, err = fixtureSearchPipeline(task)
	require.Error(t, err)
	task.needRequery = true
	_, err = fixtureSearchPipeline(task)
	require.ErrorContains(t, err, "cannot resolve planned highlight field")
	task.highlighter = nil
	task.schema = &schemaInfo{}
	_, err = fixtureSearchPipeline(task)
	require.Error(t, err)
	hybrid := hybridFixture("test", [][]string{{"a"}, {"b"}}, nil)
	hybrid.orderByFields = []frame.OrderByField{{FieldID: 101}}
	_, err = fixtureSearchPipeline(hybrid)
	require.ErrorContains(t, err, "order_by")
	hybrid.orderByFields = nil
	hybrid.rerankMeta = nil
	_, err = fixtureSearchPipeline(hybrid)
	require.ErrorContains(t, err, "unsupported rerankMeta")
}
