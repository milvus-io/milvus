package frontend

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSearchPlanConsumesHybridStreamsWithIndependentWindows(t *testing.T) {
	firstChunk := newFinalSearchChunk([]int64{10, 20, 30, 40}, []float32{.9, .8, .7, .6}, "first")
	secondChunk := newFinalSearchChunk([]int64{50, 60}, []float32{-.1, -.2}, "second")
	secondChunk.MetricType = "L2"
	firstChunk.FeatureBits, secondChunk.FeatureBits = 1, 2
	first := &fixtureSearchStream{recv: []fixtureSearchRecv{{chunk: firstChunk}}}
	second := &fixtureSearchStream{recv: []fixtureSearchRecv{{chunk: secondChunk}}}
	task := streamTestPlan(1)
	task.IsIterator, task.IsAdvanced = false, true
	task.rerankMeta = &legacyRerankMeta{}
	task.SubReqs = []*internalpb.SubSearchRequest{
		{Nq: 1, Topk: 4, Offset: 1, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
		{Nq: 1, Topk: 2, MetricType: "L2", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
	}
	var observed atomic.Uint64
	candidates, err, closeErr := task.ConsumeSearchStreams(task.SearchRequest, nil, []searchreducestream.ReduceStream{first, second}, func(c *internalpb.SearchResults) { observed.Or(c.FeatureBits) })
	require.NoError(t, err)
	require.NoError(t, closeErr)
	require.Len(t, candidates.Results, 2)
	require.Equal(t, []int64{20, 30, 40}, candidates.Results[0].GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, []int64{50, 60}, candidates.Results[1].GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{.1, .2}, candidates.Results[1].GetResults().GetScores())
	require.Equal(t, []searchScoreInfo{newSearchScoreInfo("IP", false), newSearchScoreInfo("L2", false)}, candidates.Scores)
	require.EqualValues(t, 3, observed.Load())
	require.Equal(t, 1, first.closeCalls)
	require.Equal(t, 1, second.closeCalls)
}

func TestHybridGroupStreamingCandidatesMatchBatch(t *testing.T) {
	for _, nq := range []int64{1, 2} {
		for _, metric := range []string{"IP", "L2"} {
			for _, groupSize := range []int64{1, 2} {
				for _, chunkBytes := range []int{1, 128, 256 * 1024} {
					t.Run(fmt.Sprintf("nq=%d/%s/group=%d/chunk=%d", nq, metric, groupSize, chunkBytes), func(t *testing.T) {
						request := &internalpb.SearchRequest{Nq: nq, Topk: 3, Offset: 1, MetricType: metric, GroupSize: groupSize, GroupByFieldIds: []int64{101}}
						info := reduce.NewReduceSearchResultInfo(nq, request.GetTopk()).WithMetricType(metric).
							WithGroupSize(groupSize).WithGroupByFieldIdsFromProto(0, request.GetGroupByFieldIds())
						hits := [][][]groupStreamHit{
							{{{1, .99, int64(10)}, {2, .95, int64(20)}, {3, .90, int64(10)}}, {{11, .99, int64(50)}, {12, .80, int64(60)}}},
							{{{4, .98, int64(10)}, {5, .95, int64(30)}, {6, .80, int64(30)}}, {{13, .97, int64(50)}, {14, .90, int64(70)}}},
							{{{7, .97, int64(20)}, {8, .90, int64(40)}}, {{15, .95, int64(70)}}},
							{{}, {}},
						}
						var batchShards []*schemapb.SearchResultData
						var shardStreams []searchreducestream.ReduceStream
						for shard := 0; shard < 2; shard++ {
							var workers []*internalpb.SearchResults
							var children []searchreducestream.ReduceStream
							for _, nodeHits := range hits[shard*2 : shard*2+2] {
								node := groupStreamResult(t, request, nodeHits[:nq], false)
								workers = append(workers, proto.Clone(node).(*internalpb.SearchResults))
								chunks, err := searchreducestream.SplitSearchResult(node, chunkBytes)
								require.NoError(t, err)
								children = append(children, &searchTaskReduceStream{chunks: chunks})
							}
							batch, err := segments.ReduceSearchOnQueryNode(context.Background(), workers, info)
							require.NoError(t, err)
							decoded, err := decodeSearchResults(context.Background(), []*internalpb.SearchResults{batch}, nq)
							require.NoError(t, err)
							require.Len(t, decoded, 1)
							batchShards = append(batchShards, decoded[0])
							stream, err := searchreducestream.NewShardReduceStream(request, children, chunkBytes)
							require.NoError(t, err)
							shardStreams = append(shardStreams, stream)
						}
						batch, err := reduceAdvanceGroupBy(context.Background(), batchShards, nq, request.GetTopk(), schemapb.DataType_Int64, metric, request.GetGroupByFieldIds(), false)
						require.NoError(t, err)
						stream, err := searchreducestream.NewHybridGroupReduceStream(request, shardStreams, chunkBytes)
						require.NoError(t, err)
						defer stream.Close()
						task := &SearchPlan{Runtime: testSearchRuntime(), SearchRequest: &internalpb.SearchRequest{IsAdvanced: true, GroupByFieldIds: []int64{101}}}
						actual, _, err := task.consumeSearchResultStream(stream, request, newSearchScoreInfo(metric, false), func(*internalpb.SearchResults) {})
						require.NoError(t, err)
						require.True(t, proto.Equal(batch.GetResults(), actual.GetResults()), "batch=%s\nstream=%s", batch.GetResults(), actual.GetResults())
					})
				}
			}
		}
	}
}

func TestHybridGroupStreamingEmptyCandidates(t *testing.T) {
	request := &internalpb.SearchRequest{Nq: 2, Topk: 3, MetricType: "IP", GroupSize: 1, GroupByFieldIds: []int64{101}}
	stream, err := searchreducestream.NewHybridGroupReduceStream(request, nil, 128)
	require.NoError(t, err)
	defer stream.Close()
	task := &SearchPlan{Runtime: testSearchRuntime(), SearchRequest: &internalpb.SearchRequest{IsAdvanced: true, GroupByFieldIds: []int64{101}}}
	result, _, err := task.consumeSearchResultStream(stream, request, newSearchScoreInfo("IP", false), func(*internalpb.SearchResults) {})
	require.NoError(t, err)
	require.Equal(t, []int64{0, 0}, result.GetResults().GetTopks())
	require.Zero(t, typeutil.GetSizeOfIDs(result.GetResults().GetIds()))
}

type blockedHybridSearchStream struct {
	closed chan struct{}
	once   sync.Once
}

func (s *blockedHybridSearchStream) Recv() (*internalpb.SearchResults, error) {
	<-s.closed
	return nil, io.ErrClosedPipe
}

func (s *blockedHybridSearchStream) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

func (*blockedHybridSearchStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, errors.New("not implemented")
}

func TestHybridStreamFailureUnblocksSibling(t *testing.T) {
	failure := errors.New("failed sub-search")
	failed := &fixtureSearchStream{recv: []fixtureSearchRecv{{err: failure}}}
	blocked := &blockedHybridSearchStream{closed: make(chan struct{})}
	task := streamTestPlan(1)
	task.IsAdvanced = true
	task.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 2}, {Nq: 1, Topk: 2}}
	done := make(chan error, 1)
	go func() {
		_, _, err := task.consumeHybridResultStreams(task.SearchRequest, []searchreducestream.ReduceStream{failed, blocked}, func(*internalpb.SearchResults) {})
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, failure)
	case <-time.After(5 * time.Second):
		blocked.Close()
		t.Fatal("Hybrid failure did not unblock its sibling stream")
	}
	require.Equal(t, 1, failed.closeCalls)
}

func TestHybridStreamingHandoffMatchesBatch(t *testing.T) {
	for _, strategy := range []string{"rrf", "weighted"} {
		t.Run(strategy, func(t *testing.T) {
			task := hybridFixturePlan("test_collection", [][]string{{"1", "2"}, {"3", "4"}}, nil)
			params := `{"k":60}`
			if strategy == "weighted" {
				params = `{"weights":[0.3,0.7]}`
			}
			task.rerankMeta = newRerankMetaFromLegacy([]*commonpb.KeyValuePair{{Key: "strategy", Value: strategy}, {Key: "params", Value: params}})
			task.rankParams.limit, task.rankParams.offset = 3, 1
			task.SubReqs[0].Offset, task.SubReqs[1].Topk = 2, 5
			inputs := []*internalpb.SearchResults{genTestSearchResultData(2, 10, schemapb.DataType_Int64, "intField", 101, true)}

			batch, err := runFixtureGraph(t.Context(), task, inputs, nil, nil)
			require.NoError(t, err)
			op, err := newHybridSearchReduceOperator(task)
			require.NoError(t, err)
			reduced, err := op.run(context.Background(), inputs)
			require.NoError(t, err)
			streamed, err := runFixtureGraph(t.Context(), task, nil, reduced, nil)
			require.NoError(t, err)
			require.Equal(t, batch.GetResults(), streamed.GetResults())
		})
	}
}

func TestHybridElementStreamingMatchesBatch(t *testing.T) {
	cases := []struct {
		name         string
		kinds        [2]hybridSubSearchKind
		elementLevel bool
		collapse     elementCollapseConfig
	}{
		{"native-elements", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchStructElement}, true, defaultElementCollapseConfig()},
		{"mixed-max", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchNormal}, false, defaultElementCollapseConfig()},
		{"different-parents", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchStructElement}, false, defaultElementCollapseConfig()},
		{"mixed-sum", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchNormal}, false, elementCollapseConfig{Strategy: elementCollapseSum}},
		{"mixed-avg", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchNormal}, false, elementCollapseConfig{Strategy: elementCollapseAvg}},
		{"mixed-topk-sum", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchNormal}, false, elementCollapseConfig{Strategy: elementCollapseTopKSum, TopK: 2}},
		{"mixed-topk-avg", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchNormal}, false, elementCollapseConfig{Strategy: elementCollapseTopKAvg, TopK: 2}},
		{"embedding-list", [2]hybridSubSearchKind{hybridSubSearchStructEmbList, hybridSubSearchStructEmbList}, false, defaultElementCollapseConfig()},
		{"element-and-list", [2]hybridSubSearchKind{hybridSubSearchStructElement, hybridSubSearchStructEmbList}, false, defaultElementCollapseConfig()},
		{"worker-l0-l1", [2]hybridSubSearchKind{hybridSubSearchNormal, hybridSubSearchNormal}, false, defaultElementCollapseConfig()},
	}
	for _, tc := range cases {
		for _, metric := range []string{"IP", "L2"} {
			if metric == "L2" && isElementCollapseSumFamily(tc.collapse.Strategy) {
				continue // The existing API rejects sum-family collapse for L2.
			}
			for _, strategy := range []string{"rrf", "weighted", "function-score"} {
				for _, nq := range []int64{1, 2} {
					for _, emptyFirst := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/%s/%s/nq%d/empty%t", tc.name, metric, strategy, nq, emptyFirst), func(t *testing.T) {
							task := hybridFixturePlan("test_collection", [][]string{{"1", "2"}, {"3", "4"}}, nil)
							task.Nq, task.hybridElementLevel = nq, tc.elementLevel
							params := `{"k":60}`
							if strategy == "weighted" {
								params = `{"weights":[0.3,0.7]}`
							}
							if strategy != "function-score" {
								task.rerankMeta = newRerankMetaFromLegacy([]*commonpb.KeyValuePair{{Key: "strategy", Value: strategy}, {Key: "params", Value: params}})
							}
							if tc.name == "worker-l0-l1" {
								task.request.FunctionScore = nil
								if strategy == "function-score" {
									return // function_score with sub-search chains is rejected by request validation.
								}
								task.request.SubReqs[0].FunctionChains = []*schemapb.FunctionChain{
									l0FunctionChain(mapOp("$score", "num_combine", columnArg("$score"), columnArg("$score"))),
									l1LimitFunctionChain(2),
								}
								task.queryInfos = []*planpb.QueryInfo{{}, {}}
							}
							task.rankParams.limit, task.rankParams.offset, task.rankParams.roundDecimal = 2, 1, -1
							task.hybridSubSearchInfos = make([]hybridSubSearchInfo, 2)
							batch := make([]*milvuspb.SearchResults, 2)
							streams := make([]searchreducestream.ReduceStream, 2)
							rewritten := task.subSearchScoresRewritten()
							require.Equal(t, []bool{tc.name == "worker-l0-l1", false}, rewritten)
							for index, kind := range tc.kinds {
								task.SubReqs[index].Nq, task.SubReqs[index].Topk = nq, 4
								task.SubReqs[index].Offset = int64(index)
								task.SubReqs[index].MetricType, task.SubReqs[index].SearchType = metric, internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER
								if tc.name == "worker-l0-l1" && index == 0 {
									task.SubReqs[index].SearchType = internalpb.SearchType_DEFAULT
								}
								task.hybridSubSearchInfos[index] = hybridSubSearchInfo{Kind: kind, Collapse: tc.collapse}
								request, err := viewquery.BuildSubSearchRequest(task.SearchRequest, task.SubReqs[index])
								require.NoError(t, err)
								data := make([]*schemapb.SearchResultData, 2)
								children := make([]searchreducestream.ReduceStream, 2)
								for channel := range children {
									chunk := &internalpb.SearchResults{NumQueries: nq, TopK: 4, MetricType: metric, ResultData: &schemapb.SearchResultData{NumQueries: nq, TopK: 4, Ids: &schemapb.IDs{}}}
									for query := int64(0); query < nq; query++ {
										count := int64(3)
										if emptyFirst && index == 0 {
											count = 0
										}
										chunk.ResultData.Topks = append(chunk.ResultData.Topks, count)
										for row := int64(0); row < count; row++ {
											pk := 1 + int64(channel) + row*2
											if kind == hybridSubSearchStructElement && row < 2 {
												pk = 1 + int64(channel)
											}
											typeutil.AppendPKs(chunk.ResultData.Ids, pk+query*10)
											score := float32(1) - float32(channel)*.1 - float32(row)*.2
											if metric == "L2" {
												score -= 1.1
											}
											chunk.ResultData.Scores = append(chunk.ResultData.Scores, score)
											if kind == hybridSubSearchStructElement {
												if chunk.ResultData.ElementIndices == nil {
													chunk.ResultData.ElementIndices = &schemapb.LongArray{}
												}
												chunk.ResultData.ElementIndices.Data = append(chunk.ResultData.ElementIndices.Data, row%2)
											}
										}
									}
									data[channel] = proto.Clone(chunk.ResultData).(*schemapb.SearchResultData)
									chunks, err := searchreducestream.SplitSearchResult(chunk, 20)
									require.NoError(t, err)
									// Duplicate worker replies must retain distinct elements of the same PK.
									workers := make([]searchreducestream.ReduceStream, 2)
									for worker := range workers {
										leaf := &fixtureSearchStream{}
										for _, part := range chunks {
											leaf.recv = append(leaf.recv, fixtureSearchRecv{chunk: part})
										}
										workers[worker] = leaf
									}
									children[channel], err = searchreducestream.NewShardReduceStream(request, workers, 20)
									require.NoError(t, err)
								}
								batch[index], err = reduceSearchResultDataNoGroupBy(context.Background(), data, nq, 4, metric, schemapb.DataType_Int64, request.GetOffset(), scoreRewrittenAt(rewritten, index), task.Runtime.MaxOutputSize)
								require.NoError(t, err)
								streams[index], err = searchreducestream.NewReduceStream(request, children, 20)
								require.NoError(t, err)
							}
							streamed, scoreInfos, err := task.consumeHybridResultStreams(task.SearchRequest, streams, func(*internalpb.SearchResults) {})
							require.NoError(t, err)
							for i := range batch {
								require.Equal(t, newSearchScoreInfo(metric, scoreRewrittenAt(rewritten, i)), scoreInfos[i])
								if len(batch[i].GetResults().GetScores()) == 0 {
									require.Empty(t, streamed[i].GetResults().GetScores())
									require.Zero(t, typeutil.GetSizeOfIDs(streamed[i].GetResults().GetIds()))
									require.Equal(t, batch[i].GetResults().GetTopks(), streamed[i].GetResults().GetTopks())
									continue
								}
								require.True(t, proto.Equal(batch[i].GetResults(), streamed[i].GetResults()), "Batch: %v; Streaming: %v", batch[i], streamed[i])
							}

							expected, err := runFixtureGraph(t.Context(), task, nil, &Candidates{batch, scoreInfos}, nil)
							require.NoError(t, err)
							actual, err := runFixtureGraph(t.Context(), task, nil, &Candidates{streamed, scoreInfos}, nil)
							require.NoError(t, err)
							require.Equal(t, expected.GetResults(), actual.GetResults())
						})
					}
				}
			}
		}
	}
}
