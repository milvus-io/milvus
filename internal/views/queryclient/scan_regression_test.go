// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package queryclient

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type fakeShardScanner struct {
	searchCalled      int
	queryCalled       int
	maxRetries        int
	searchResult      *searchScanResult
	lastSearchRequest *searchScanRequest
	queryResult       *queryScanResult
	lastQueryRequest  *queryScanRequest
	err               error
	search            func(int) (*searchScanResult, error)
	query             func(int) (*queryScanResult, error)
}

func (c *fakeShardScanner) scanSearch(request *searchScanRequest) (*searchScanResult, error) {
	c.searchCalled++
	c.lastSearchRequest = request
	if c.search != nil {
		return c.search(c.searchCalled)
	}
	return c.searchResult, c.err
}

func (c *fakeShardScanner) SearchBatch(_ context.Context, plan frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
	result, err := c.scanSearch(newSearchScanRequest(plan, false, nil))
	if err != nil {
		return nil, nil, err
	}
	return result.Results, result.GetPlans(), nil
}

func (c *fakeShardScanner) SearchStream(_ context.Context, plan frame.CompiledSearchPlan, retries []error) (*frame.SearchStreamBundle, error) {
	result, err := c.scanSearch(newSearchScanRequest(plan, true, retries))
	if err != nil {
		return nil, err
	}
	return result.streamBundle(), nil
}

func (c *fakeShardScanner) scanQuery(request *queryScanRequest) (*queryScanResult, error) {
	c.queryCalled++
	c.lastQueryRequest = request
	if c.query != nil {
		return c.query(c.queryCalled)
	}
	return c.queryResult, c.err
}

func (c *fakeShardScanner) QueryBatch(_ context.Context, plan frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
	result, err := c.scanQuery(newQueryScanRequest(plan, false, nil))
	if err != nil {
		return nil, nil, err
	}
	return result.Results, result.GetPlans(), nil
}

func (c *fakeShardScanner) QueryStream(_ context.Context, plan frame.CompiledQueryPlan, retries []error) (*frame.QueryStreamHandle, error) {
	result, err := c.scanQuery(newQueryScanRequest(plan, true, retries))
	if err != nil {
		return nil, err
	}
	return result.streamHandle(plan), nil
}

func (c *fakeShardScanner) MaxRetries() int {
	return max(1, c.maxRetries)
}

type fakeScanSearchRecv struct {
	chunk *internalpb.SearchResults
	err   error
}

type fakeScanSearchStream struct {
	recv       []fakeScanSearchRecv
	next       int
	closeCalls int
	closeErr   error
}

func (s *fakeScanSearchStream) Recv() (*internalpb.SearchResults, error) {
	if s.next >= len(s.recv) {
		return nil, io.EOF
	}
	result := s.recv[s.next]
	s.next++
	return result.chunk, result.err
}

func (s *fakeScanSearchStream) Close() error {
	s.closeCalls++
	return s.closeErr
}

func (*fakeScanSearchStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, nil
}

type fakeScanQueryRecv struct {
	chunk *internalpb.RetrieveResults
	err   error
}

type fakeScanQueryStream struct {
	recv       []fakeScanQueryRecv
	next       int
	closeCalls int
	closeErr   error
}

func (s *fakeScanQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	if s.next >= len(s.recv) {
		return nil, io.EOF
	}
	result := s.recv[s.next]
	s.next++
	return result.chunk, result.err
}

func (s *fakeScanQueryStream) Close() error {
	s.closeCalls++
	return s.closeErr
}

func (*fakeScanQueryStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, nil
}

var (
	_ searchreducestream.ReduceStream = (*fakeScanSearchStream)(nil)
	_ queryreducestream.ReduceStream  = (*fakeScanQueryStream)(nil)
)

func newSearchScanFixture(t *testing.T, scanner frame.SearchScanner, topK int64) *searchFixture {
	t.Helper()
	params := paramtable.Get()
	key, old := params.ProxyCfg.EnableReduceStream.Key, params.ProxyCfg.EnableReduceStream.GetValue()
	require.NoError(t, params.Save(key, "true"))
	t.Cleanup(func() { require.NoError(t, params.Save(key, old)) })
	return &searchFixture{
		searchCompiler: searchCompiler{
			schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{}},
			SearchRequest: &internalpb.SearchRequest{
				Base:         commonpbutil.NewMsgBase(commonpbutil.WithMsgID(2)),
				CollectionID: 1,
				Nq:           1,
				Topk:         topK,
				MetricType:   "IP",
				IsIterator:   true,
			},
		},
		request:   &milvuspb.SearchRequest{DbName: "default"},
		resultBuf: typeutil.NewConcurrentSet[*internalpb.SearchResults](),
		scanner:   scanner,
	}
}

func newQueryScanFixture(t *testing.T, scanner frame.QueryScanner, limit int64) *queryScanFixture {
	t.Helper()
	params := paramtable.Get()
	key, old := params.ProxyCfg.EnableReduceStream.Key, params.ProxyCfg.EnableReduceStream.GetValue()
	require.NoError(t, params.Save(key, "true"))
	t.Cleanup(func() { require.NoError(t, params.Save(key, old)) })
	return &queryScanFixture{
		schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{}},
		RetrieveRequest: &internalpb.RetrieveRequest{
			Base:         commonpbutil.NewMsgBase(commonpbutil.WithMsgID(1)),
			CollectionID: 1,
			Limit:        limit,
		},
		request: &milvuspb.QueryRequest{DbName: "default"},
		scanner: scanner,
	}
}

func newFinalSearchChunk(ids []int64, scores []float32, channel string) *internalpb.SearchResults {
	return &internalpb.SearchResults{
		Status:       merr.Success(),
		MetricType:   "IP",
		ChannelsMvcc: map[string]uint64{channel: 1},
		ResultData: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       int64(len(ids)),
			Topks:      []int64{int64(len(ids))},
			Scores:     scores,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
			},
		},
	}
}

func newFinalQueryChunk(ids []int64, mvcc uint64) *internalpb.RetrieveResults {
	values := append([]int64(nil), ids...)
	return &internalpb.RetrieveResults{
		Status:        merr.Success(),
		MvccTimestamp: mvcc,
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		},
		FieldsData: []*schemapb.FieldData{{
			Type:      schemapb.DataType_Int64,
			FieldName: "value",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
			}},
		}},
	}
}

func TestQueryScanStreamComputedResultsMatchBatch(t *testing.T) {
	for _, chunkBytes := range []int{1, 256, 1 << 20} {
		for _, empty := range []bool{false, true} {
			for _, page := range [][2]int64{{2, 0}, {2, 1}, {2, 100}, {typeutil.Unlimited, 0}} {
				t.Run(fmt.Sprintf("bytes=%d/empty=%t/page=%v", chunkBytes, empty, page), func(t *testing.T) {
					limit, offset := page[0], page[1]
					internalLimit := limit
					if limit > 0 {
						internalLimit += offset
					}
					scanner := &fakeShardScanner{}
					task := newQueryScanFixture(t, scanner, internalLimit)
					task.schema = mustNewSchemaInfo(scanFixtureSchema())
					task.request.FunctionChains = []*schemapb.FunctionChain{{Stage: schemapb.FunctionChainStage_FunctionChainStageQueryScan}}
					var shards []queryreducestream.ReduceStream
					var batches []*internalpb.RetrieveResults
					for shard := int64(0); shard < 2; shard++ {
						var children []queryreducestream.ReduceStream
						var inputs []*internalpb.RetrieveResults
						for child := int64(0); child < 2; child++ {
							ids := []int64{1 + shard + 2*child, 5 + shard}
							if empty {
								ids = nil
							}
							input := computedQueryInput(ids)
							input.Status = merr.Success()
							var timestamps []int64
							var details [][]byte
							for _, id := range ids {
								timestamps = append(timestamps, 10+child)
								details = append(details, []byte(fmt.Sprintf(`[{"content":"pk=%d version=%d","starts":[0],"ends":[2]}]`, id, child)))
							}
							input.FieldsData = append(input.FieldsData, makeTestInt64Field(1, "", timestamps))
							input.ComputedResults[0].FieldId = 300 + child // Computed identities are names, not IDs.
							jsonField := &schemapb.FieldData{
								FieldName: "scan.matches", Type: schemapb.DataType_JSON,
								Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: details}}}},
							}
							input.ComputedResults = append(input.ComputedResults, jsonField)
							if child == 1 {
								if !empty {
									typeutil.SetFieldDataValidData(input.ComputedResults[0], []bool{true, false})
								}
								input.ComputedResults[0], input.ComputedResults[1] = input.ComputedResults[1], input.ComputedResults[0]
							}
							inputs = append(inputs, proto.Clone(input).(*internalpb.RetrieveResults))
							chunks, err := queryreducestream.SplitRetrieveResult(input, chunkBytes)
							require.NoError(t, err)
							worker := &fakeScanQueryStream{}
							for _, chunk := range chunks {
								worker.recv = append(worker.recv, fakeScanQueryRecv{chunk: chunk})
							}
							children = append(children, worker)
						}
						batch, err := queryutil.NewReduceByPKWithTimestampOperator(0, 1<<20, internalLimit, scanFixtureSchema()).Run(t.Context(), nil, inputs)
						require.NoError(t, err)
						batches = append(batches, batch[0].(*internalpb.RetrieveResults))
						stream, err := queryreducestream.NewShardReduceStream(task.RetrieveRequest, scanFixtureSchema(), children, chunkBytes)
						require.NoError(t, err)
						shards = append(shards, stream)
					}
					stream, err := queryreducestream.NewReduceStream(task.RetrieveRequest, scanFixtureSchema(), shards, chunkBytes)
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, stream.Close()) })
					scanner.queryResult = &queryScanResult{Stream: stream}
					require.NoError(t, task.Execute(t.Context()))
					require.True(t, scanner.lastQueryRequest.AllowStreaming)
					pipeline, err := NewQueryPipeline(scanFixtureSchema(), limit, offset, 0, nil, nil, nil, nil, []int64{100}, nil, nil)
					require.NoError(t, err)
					want, err := pipeline.Execute(t.Context(), batches)
					require.NoError(t, err)
					got, err := pipeline.Execute(t.Context(), task.resultBuf.Collect())
					require.NoError(t, err)
					// Header order/producer-local IDs may differ; names, types and row values must agree.
					require.Len(t, got.FieldsData, len(want.FieldsData))
					for _, expected := range want.FieldsData {
						var actual *schemapb.FieldData
						for _, field := range got.FieldsData {
							if field.FieldName == expected.FieldName {
								actual = field
							}
						}
						require.NotNil(t, actual)
						require.Equal(t, expected.Type, actual.Type)
						// An omitted validity mask and an explicit all-valid mask are equivalent.
						for _, field := range []*schemapb.FieldData{expected, actual} {
							if len(typeutil.GetFieldDataValidData(field)) == 0 {
								rows := len(field.GetScalars().GetLongData().GetData())
								if field.Type == schemapb.DataType_JSON {
									rows = len(field.GetScalars().GetJsonData().GetData())
								}
								valid := make([]bool, rows)
								for i := range valid {
									valid[i] = true
								}
								typeutil.SetFieldDataValidData(field, valid)
							}
						}
						require.True(t, proto.Equal(expected.GetScalars(), actual.GetScalars()), "batch=%v streaming=%v", expected, actual)
					}
				})
			}
		}
	}
}

func TestConsumeQueryStreamComputedValidationAndQuota(t *testing.T) {
	paramtable.Init()
	for _, missingFirst := range []bool{false, true} {
		first, second := computedQueryInput([]int64{1}), computedQueryInput([]int64{2})
		first.Status, second.Status = merr.Success(), merr.Success()
		if missingFirst {
			first.ComputedResults = nil
		} else {
			second.ComputedResults = nil
		}
		task := &queryScanFixture{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 2}}
		_, err := task.consumeQueryResultStream(&fakeScanQueryStream{recv: []fakeScanQueryRecv{{chunk: first}, {chunk: second}}})
		require.ErrorContains(t, err, "computed")
	}
	input := computedQueryInput([]int64{1})
	input.Status = merr.Success()
	input.ComputedResults[0].Type = schemapb.DataType_JSON
	input.ComputedResults[0].GetScalars().Data = &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`"` + strings.Repeat("x", 4096) + `"`)}}}
	maxSize := &paramtable.Get().QuotaConfig.MaxOutputSize
	previous := maxSize.GetValue()
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(maxSize.Key, previous)) })
	require.NoError(t, paramtable.Get().Save(maxSize.Key, "1024"))
	task := &queryScanFixture{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 1}}
	_, err := task.consumeQueryResultStream(&fakeScanQueryStream{recv: []fakeScanQueryRecv{{chunk: input}}})
	require.ErrorContains(t, err, "maxOutputSize")
}

func streamViewError(code viewpb.ViewCode, format string, args ...interface{}) error {
	return viewerror.NewGRPCStatusFromViewError(viewerror.New(code, format, args...)).Err()
}

func TestQueryExecuteUsesQueryScanner(t *testing.T) {
	scanner := &fakeShardScanner{
		queryResult: &queryScanResult{Results: []*internalpb.RetrieveResults{{
			Base:   commonpbutil.NewMsgBase(commonpbutil.WithSourceID(101)),
			Status: merr.Success(),
		}}},
	}
	task := newQueryScanFixture(t, scanner, 0)

	require.NoError(t, task.Execute(context.Background()))
	require.Equal(t, 1, scanner.queryCalled)
	require.Equal(t, 0, scanner.searchCalled)

	var sourceIDs []int64
	task.resultBuf.Range(func(result *internalpb.RetrieveResults) bool {
		sourceIDs = append(sourceIDs, result.GetBase().GetSourceID())
		return true
	})
	require.ElementsMatch(t, []int64{101}, sourceIDs)
}

func TestSearchExecuteUsesSearchScanner(t *testing.T) {
	scanner := &fakeShardScanner{
		searchResult: &searchScanResult{Results: []*internalpb.SearchResults{{
			Base:   commonpbutil.NewMsgBase(commonpbutil.WithSourceID(202)),
			Status: merr.Success(),
		}}},
	}
	task := newSearchScanFixture(t, scanner, 1)

	require.NoError(t, task.Execute(context.Background()))
	require.Equal(t, 1, scanner.searchCalled)
	require.Equal(t, 0, scanner.queryCalled)
	require.Nil(t, task.reducedResult)

	var sourceIDs []int64
	task.resultBuf.Range(func(result *internalpb.SearchResults) bool {
		sourceIDs = append(sourceIDs, result.GetBase().GetSourceID())
		return true
	})
	require.ElementsMatch(t, []int64{202}, sourceIDs)
}

func TestQueryViewRecordsFinalReadFrontiersIncludingEmptyShards(t *testing.T) {
	scanner := &fakeShardScanner{queryResult: &queryScanResult{Plans: []frame.ShardPlan{
		{ShardID: qviews.ShardID{VChannel: "insert"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 200, TransformingTimetick: 100}},
		{ShardID: qviews.ShardID{VChannel: "transform"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 300}},
	}}}
	task := &queryScanFixture{
		schema:          &schemaInfo{},
		RetrieveRequest: &internalpb.RetrieveRequest{Base: commonpbutil.NewMsgBase()}, request: &milvuspb.QueryRequest{},
		scanner: scanner,
	}
	require.NoError(t, task.Execute(t.Context()))
	require.Equal(t, map[string]uint64{"insert": 200, "transform": 300}, task.scanMeta.ChannelSnapshots)
}

func TestSearchExecuteConsumesReduceStream(t *testing.T) {
	stream := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{
		chunk: newFinalSearchChunk([]int64{10}, []float32{0.9}, "replacement"),
	}}}
	scanner := &fakeShardScanner{
		searchResult: &searchScanResult{Stream: stream},
	}
	task := newSearchScanFixture(t, scanner, 1)

	require.NoError(t, task.Execute(context.Background()))
	require.Equal(t, 1, stream.closeCalls)
	require.Empty(t, task.resultBuf.Collect())
	require.Equal(t, []int64{10}, task.reducedResult.GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, map[string]uint64{"replacement": 1}, task.queryChannelsTs)
}

func TestSearchRetriesCompleteStreamAttempt(t *testing.T) {
	for _, code := range []viewpb.ViewCode{
		viewpb.ViewCode_VIEW_CODE_VIEW_INVALIDATED,
		viewpb.ViewCode_VIEW_CODE_VIEW_NOT_FOUND,
		viewpb.ViewCode_VIEW_CODE_ON_SHUTDOWN,
		viewpb.ViewCode_VIEW_CODE_NOT_PRIMARY,
	} {
		t.Run(code.String(), func(t *testing.T) {
			failed := &fakeScanSearchStream{recv: []fakeScanSearchRecv{
				{chunk: newFinalSearchChunk([]int64{1}, []float32{1}, "failed")},
				{err: streamViewError(code, "retry attempt")},
			}}
			replacement := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{
				chunk: newFinalSearchChunk([]int64{2, 3}, []float32{0.9, 0.8}, "replacement"),
			}}}
			scanner := &fakeShardScanner{maxRetries: 2}
			scanner.search = func(attempt int) (*searchScanResult, error) {
				if attempt == 1 {
					return &searchScanResult{Stream: failed}, nil
				}
				return &searchScanResult{Stream: replacement}, nil
			}
			task := newSearchScanFixture(t, scanner, 2)

			require.NoError(t, task.Execute(context.Background()))
			require.Equal(t, 2, scanner.searchCalled)
			require.Equal(t, 1, failed.closeCalls)
			require.Equal(t, 1, replacement.closeCalls)
			require.Equal(t, []int64{2, 3}, task.reducedResult.GetResults().GetIds().GetIntId().GetData())
			require.Equal(t, map[string]uint64{"replacement": 1}, task.queryChannelsTs)
		})
	}
}

func TestSearchRetriesUnavailableStream(t *testing.T) {
	for _, afterChunk := range []bool{false, true} {
		t.Run(fmt.Sprintf("after_chunk_%t", afterChunk), func(t *testing.T) {
			failed := &fakeScanSearchStream{}
			if afterChunk {
				failed.recv = append(failed.recv, fakeScanSearchRecv{chunk: newFinalSearchChunk([]int64{1}, []float32{1}, "failed")})
			}
			failed.recv = append(failed.recv, fakeScanSearchRecv{err: status.Error(codes.Unavailable, "worker unavailable")})
			replacement := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{chunk: newFinalSearchChunk([]int64{2, 3}, []float32{0.9, 0.8}, "replacement")}}}
			scanner := &fakeShardScanner{maxRetries: 2}
			scanner.search = func(attempt int) (*searchScanResult, error) {
				if attempt == 1 {
					return &searchScanResult{Stream: failed}, nil
				}
				return &searchScanResult{Stream: replacement}, nil
			}
			task := newSearchScanFixture(t, scanner, 2)
			require.NoError(t, task.Execute(t.Context()))
			require.Equal(t, 2, scanner.searchCalled)
			require.Len(t, scanner.lastSearchRequest.RetryErrors, 1)
			require.Equal(t, codes.Unavailable, status.Code(scanner.lastSearchRequest.RetryErrors[0]))
			require.Equal(t, 1, failed.closeCalls)
			require.Equal(t, 1, replacement.closeCalls)
			require.Equal(t, []int64{2, 3}, task.reducedResult.GetResults().GetIds().GetIntId().GetData())
			require.Equal(t, map[string]uint64{"replacement": 1}, task.queryChannelsTs)
		})
	}
}

func TestSearchRetriesStreamCreation(t *testing.T) {
	replacement := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{
		chunk: newFinalSearchChunk([]int64{2}, []float32{0.9}, "replacement"),
	}}}
	scanner := &fakeShardScanner{maxRetries: 2}
	scanner.search = func(attempt int) (*searchScanResult, error) {
		if attempt == 1 {
			return nil, streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_NOT_FOUND, "re-plan")
		}
		return &searchScanResult{Stream: replacement}, nil
	}
	task := newSearchScanFixture(t, scanner, 1)

	require.NoError(t, task.Execute(context.Background()))
	require.Equal(t, 2, scanner.searchCalled)
	require.Equal(t, []int64{2}, task.reducedResult.GetResults().GetIds().GetIntId().GetData())
}

func TestSearchRetriesRecvErrorBeforeFirstChunk(t *testing.T) {
	failed := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{
		err: streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_INVALIDATED, "retry before first Chunk"),
	}}}
	replacement := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{
		chunk: newFinalSearchChunk([]int64{2}, []float32{0.9}, "replacement"),
	}}}
	scanner := &fakeShardScanner{maxRetries: 2}
	scanner.search = func(attempt int) (*searchScanResult, error) {
		if attempt == 1 {
			return &searchScanResult{Stream: failed}, nil
		}
		return &searchScanResult{Stream: replacement}, nil
	}
	task := newSearchScanFixture(t, scanner, 1)

	require.NoError(t, task.Execute(context.Background()))
	require.Equal(t, 2, scanner.searchCalled)
	require.Equal(t, 1, failed.closeCalls)
	require.Equal(t, 1, replacement.closeCalls)
}

func TestSearchDoesNotRetryNonRetryableStreamError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		chunk *internalpb.SearchResults
	}{
		{name: "unknown before Chunk", err: streamViewError(viewpb.ViewCode_VIEW_CODE_UNKNOWN, "unknown")},
		{name: "unknown after Chunk", err: streamViewError(viewpb.ViewCode_VIEW_CODE_UNKNOWN, "unknown"), chunk: newFinalSearchChunk([]int64{1}, []float32{1}, "failed")},
		{name: "canceled", err: context.Canceled},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recv := make([]fakeScanSearchRecv, 0, 2)
			if tc.chunk != nil {
				recv = append(recv, fakeScanSearchRecv{chunk: tc.chunk})
			}
			recv = append(recv, fakeScanSearchRecv{err: tc.err})
			stream := &fakeScanSearchStream{recv: recv}
			scanner := &fakeShardScanner{
				maxRetries:   3,
				searchResult: &searchScanResult{Stream: stream},
			}
			task := newSearchScanFixture(t, scanner, 2)

			require.Error(t, task.Execute(context.Background()))
			require.Equal(t, 1, scanner.searchCalled)
			require.Equal(t, 1, stream.closeCalls)
			require.Nil(t, task.reducedResult)
		})
	}
}

func TestSearchRetryExhaustionReturnsLastFailure(t *testing.T) {
	lookup := mockey.Mock((*loadCheckTestClient).GetQueryViewLoadInfo).Return(
		&querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil).Build()
	defer lookup.UnPatch()
	streams := make([]*fakeScanSearchStream, 3)
	scanner := &fakeShardScanner{maxRetries: len(streams)}
	scanner.search = func(attempt int) (*searchScanResult, error) {
		stream := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{
			err: streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_INVALIDATED, "attempt %d", attempt),
		}}}
		streams[attempt-1] = stream
		return &searchScanResult{Stream: stream}, nil
	}
	task := newSearchScanFixture(t, scanner, 1)
	task.loadInfo = &loadCheckTestClient{}

	err := task.Execute(context.Background())
	require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
	require.Contains(t, err.Error(), "attempt 3")
	require.EqualValues(t, 1, lookup.Times())
	require.Equal(t, 3, scanner.searchCalled)
	for _, stream := range streams {
		require.Equal(t, 1, stream.closeCalls)
	}
}

func TestQueryViewBatchCancellationErrorPrecedence(t *testing.T) {
	for _, query := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		primaryErr := merr.WrapErrParameterInvalidMsg("batch failed")
		scanner := &fakeShardScanner{maxRetries: 2}
		scanner.query = func(int) (*queryScanResult, error) {
			cancel()
			return nil, primaryErr
		}
		scanner.search = func(int) (*searchScanResult, error) {
			cancel()
			return nil, primaryErr
		}
		var execute func(context.Context) error
		if query {
			execute = newQueryScanFixture(t, scanner, 1).Execute
		} else {
			execute = newSearchScanFixture(t, scanner, 1).Execute
		}
		require.NoError(t, paramtable.Get().Save(paramtable.Get().ProxyCfg.EnableReduceStream.Key, "false"))
		err := execute(ctx)
		require.ErrorIs(t, err, primaryErr, "query=%t", query)
		require.EqualValues(t, 1100, merr.Status(err).GetCode(), "query=%t", query)
		require.Equal(t, 1, scanner.queryCalled+scanner.searchCalled)
	}
}

func TestQueryViewUnavailableRetryBudget(t *testing.T) {
	for _, query := range []bool{false, true} {
		for _, canceled := range []bool{false, true} {
			t.Run(fmt.Sprintf("query_%t/canceled_%t", query, canceled), func(t *testing.T) {
				lookup := mockey.Mock((*loadCheckTestClient).GetQueryViewLoadInfo).Return(
					&querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil).Build()
				defer lookup.UnPatch()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				failure := status.Error(codes.Unavailable, "worker disconnected")
				scanner := &fakeShardScanner{maxRetries: 2}
				var queryStreams []*fakeScanQueryStream
				var searchStreams []*fakeScanSearchStream
				scanner.query = func(int) (*queryScanResult, error) {
					if canceled {
						cancel()
					}
					stream := &fakeScanQueryStream{recv: []fakeScanQueryRecv{{err: failure}}}
					queryStreams = append(queryStreams, stream)
					return &queryScanResult{Stream: stream}, nil
				}
				scanner.search = func(int) (*searchScanResult, error) {
					if canceled {
						cancel()
					}
					stream := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{err: failure}}}
					searchStreams = append(searchStreams, stream)
					return &searchScanResult{Stream: stream}, nil
				}
				var err error
				if query {
					task := newQueryScanFixture(t, scanner, 2)
					task.loadInfo = &loadCheckTestClient{}
					err = task.Execute(ctx)
					require.Empty(t, task.resultBuf.Collect())
				} else {
					task := newSearchScanFixture(t, scanner, 2)
					task.loadInfo = &loadCheckTestClient{}
					err = task.Execute(ctx)
					require.Nil(t, task.reducedResult)
				}
				wantAttempts := 2
				if canceled {
					wantAttempts = 1
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, lookup.Times())
				} else {
					require.ErrorIs(t, err, merr.ErrServiceUnavailable)
					require.Equal(t, merr.Status(merr.ErrServiceUnavailable).GetCode(), merr.Status(err).GetCode())
					require.EqualValues(t, 1, lookup.Times())
				}
				require.Equal(t, wantAttempts, scanner.queryCalled+scanner.searchCalled)
				for _, stream := range queryStreams {
					require.Equal(t, 1, stream.closeCalls)
				}
				for _, stream := range searchStreams {
					require.Equal(t, 1, stream.closeCalls)
				}
			})
		}
	}
}

func TestSearchDoesNotAddRequestRetryToBatchPath(t *testing.T) {
	scanner := &fakeShardScanner{
		maxRetries: 3,
		err:        merr.WrapErrServiceInternalMsg("batch failed after its own retries"),
	}
	task := newSearchScanFixture(t, scanner, 1)
	require.NoError(t, paramtable.Get().Save(paramtable.Get().ProxyCfg.EnableReduceStream.Key, "false"))

	require.Error(t, task.Execute(context.Background()))
	require.Equal(t, 1, scanner.searchCalled)
}

func TestQueryStopsAtRequestedWindow(t *testing.T) {
	for _, limit := range []int64{3, typeutil.Unlimited} {
		offset := int64(0)
		end := fakeScanQueryRecv{err: io.EOF}
		if limit > 0 {
			offset = 2
			end.err = io.ErrUnexpectedEOF // An extra Recv after the fifth row must fail the test.
		}
		first := newFinalQueryChunk([]int64{1, 2}, 10)
		last := newFinalQueryChunk([]int64{3, 4, 5, 6}, 20)
		stream := &fakeScanQueryStream{recv: []fakeScanQueryRecv{{chunk: first}, {chunk: last}, end}}
		task := newQueryScanFixture(t, &fakeShardScanner{
			queryResult: &queryScanResult{Stream: stream},
		}, offset+limit)
		require.NoError(t, task.Execute(t.Context()))
		require.Equal(t, 1, stream.closeCalls)
		output := task.resultBuf.Collect()
		require.Len(t, output, 1)
		require.Equal(t, uint64(20), output[0].GetMvccTimestamp())
		if limit > 0 {
			require.Equal(t, []int64{1, 2, 3, 4, 5}, output[0].GetIds().GetIntId().GetData())
			require.Equal(t, 2, stream.next)
		} else {
			require.Equal(t, 3, stream.next)
		}
		op := queryutil.NewSortAndCheckPKPageOperator(0, nil, limit, offset)
		got, err := op.Run(t.Context(), nil, output)
		require.NoError(t, err)
		batch, err := op.Run(t.Context(), nil, []*internalpb.RetrieveResults{first, last})
		require.NoError(t, err)
		wantPage, gotPage := batch[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)
		require.Equal(t, wantPage.GetIds().GetIntId().GetData(), gotPage.GetIds().GetIntId().GetData())
		require.Len(t, gotPage.GetFieldsData(), 1)
		require.True(t, proto.Equal(wantPage.GetFieldsData()[0], gotPage.GetFieldsData()[0]))
	}
}

func TestQueryOrderByDrainsBeyondPage(t *testing.T) {
	for _, failTail := range []bool{false, true} {
		stream := &fakeScanQueryStream{recv: []fakeScanQueryRecv{
			{chunk: newFinalQueryChunk([]int64{1, 2}, 10)},
			{chunk: newFinalQueryChunk([]int64{3, 4}, 20)},
			{err: io.EOF},
		}}
		if failTail {
			stream.recv[2].err = merr.WrapErrDataIntegrityMsg("duplicate PK 1")
		}
		scanner := &fakeShardScanner{
			queryResult: &queryScanResult{Stream: stream},
		}
		task := newQueryScanFixture(t, scanner, 2)
		task.OrderByFields = []*planpb.OrderByField{{Ascending: true}}
		err := task.Execute(t.Context())
		require.True(t, scanner.lastQueryRequest.AllowStreaming)
		if failTail {
			require.ErrorContains(t, err, "duplicate PK 1")
			require.Empty(t, task.resultBuf.Collect())
		} else {
			require.NoError(t, err)
			output := task.resultBuf.Collect()
			require.Len(t, output, 1)
			require.Equal(t, []int64{1, 2}, output[0].GetIds().GetIntId().GetData())
			require.EqualValues(t, 20, output[0].GetMvccTimestamp())
			page, err := queryutil.NewSliceOperator(1, 1).Run(t.Context(), nil, output[0])
			require.NoError(t, err)
			require.Equal(t, []int64{2}, page[0].(*internalpb.RetrieveResults).GetIds().GetIntId().GetData())
		}
		require.Equal(t, 3, stream.next)
		require.Equal(t, 1, stream.closeCalls)
	}
}

func TestQueryUnlimitedStreamEnforcesMaxOutputSize(t *testing.T) {
	params := paramtable.Get()
	key := params.QuotaConfig.MaxOutputSize.Key
	old := params.QuotaConfig.MaxOutputSize.GetValue()
	t.Cleanup(func() { params.Save(key, old) })
	params.Save(key, "1")
	for _, failClose := range []bool{false, true} {
		t.Run(fmt.Sprintf("close_fails=%t", failClose), func(t *testing.T) {
			logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
			stream := &fakeScanQueryStream{recv: []fakeScanQueryRecv{{chunk: newFinalQueryChunk([]int64{1}, 10)}}}
			if failClose {
				stream.closeErr = merr.WrapErrServiceInternalMsg("query cleanup failed")
			}
			task := newQueryScanFixture(t, &fakeShardScanner{queryResult: &queryScanResult{Stream: stream}}, typeutil.Unlimited)
			err := task.Execute(t.Context())
			require.ErrorContains(t, err, "maxOutputSize")
			require.Equal(t, int32(1100), merr.Status(err).GetCode())
			if failClose {
				require.NotErrorIs(t, err, stream.closeErr)
				require.Contains(t, logs.String(), "query cleanup failed")
			}
			require.Equal(t, 1, stream.closeCalls)
			require.Empty(t, task.resultBuf.Collect())
		})
	}
}

func TestSearchStreamPreservesPrimaryError(t *testing.T) {
	for _, failClose := range []bool{false, true} {
		t.Run(fmt.Sprintf("close_fails=%t", failClose), func(t *testing.T) {
			logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
			primaryErr := merr.WrapErrParameterInvalidMsg("search reduction failed")
			stream := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{err: primaryErr}}}
			if failClose {
				stream.closeErr = merr.WrapErrServiceInternalMsg("search cleanup failed")
			}
			task := newSearchScanFixture(t, &fakeShardScanner{searchResult: &searchScanResult{Stream: stream}}, 1)
			err := task.Execute(t.Context())
			require.ErrorIs(t, err, primaryErr)
			require.Equal(t, int32(1100), merr.Status(err).GetCode())
			if failClose {
				require.NotErrorIs(t, err, stream.closeErr)
				require.Contains(t, logs.String(), "search cleanup failed")
			}
			require.Equal(t, 1, stream.closeCalls)
		})
	}
}

func TestQueryAndSearchNestedStreamPreservePrimaryError(t *testing.T) {
	for _, failClose := range []bool{false, true} {
		t.Run(fmt.Sprintf("close_fails=%t", failClose), func(t *testing.T) {
			logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
			primaryErr := merr.WrapErrParameterInvalidMsg("nested reduction failed")
			var closeErr error
			if failClose {
				closeErr = merr.WrapErrServiceInternalMsg("nested cleanup failed")
			}
			queryChild := &fakeScanQueryStream{recv: []fakeScanQueryRecv{{err: primaryErr}}, closeErr: closeErr}
			queryStream, err := queryreducestream.NewReduceStream(&internalpb.RetrieveRequest{Limit: 1}, nil, []queryreducestream.ReduceStream{queryChild}, 128)
			require.NoError(t, err)
			queryTask := newQueryScanFixture(t, &fakeShardScanner{queryResult: &queryScanResult{Stream: queryStream}}, 1)
			err = queryTask.Execute(t.Context())
			require.ErrorIs(t, err, primaryErr)
			require.Equal(t, int32(1100), merr.Status(err).GetCode())
			if failClose {
				require.NotErrorIs(t, err, closeErr)
			}

			searchChild := &fakeScanSearchStream{recv: []fakeScanSearchRecv{{err: primaryErr}}, closeErr: closeErr}
			searchStream, err := searchreducestream.NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, MetricType: "IP"}, []searchreducestream.ReduceStream{searchChild}, 128)
			require.NoError(t, err)
			searchTask := newSearchScanFixture(t, &fakeShardScanner{searchResult: &searchScanResult{Stream: searchStream}}, 1)
			err = searchTask.Execute(t.Context())
			require.ErrorIs(t, err, primaryErr)
			require.Equal(t, int32(1100), merr.Status(err).GetCode())
			if failClose {
				require.NotErrorIs(t, err, closeErr)
				require.Contains(t, logs.String(), "nested cleanup failed")
			}
			require.Equal(t, 1, queryChild.closeCalls)
			require.Equal(t, 1, searchChild.closeCalls)
		})
	}
}

func TestHybridStreamPreservesPrimaryError(t *testing.T) {
	for _, primaryFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("primary_failure=%t", primaryFailure), func(t *testing.T) {
			logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
			closeErr := merr.WrapErrServiceInternalMsg("hybrid cleanup failed")
			if !primaryFailure {
				closeErr = merr.WrapErrParameterInvalidMsg("hybrid cleanup failed")
			}
			stream := &fakeScanSearchStream{closeErr: closeErr}
			primaryErr := merr.WrapErrParameterInvalidMsg("hybrid reduction failed")
			if primaryFailure {
				stream.recv = []fakeScanSearchRecv{{err: primaryErr}}
			}
			task := newSearchScanFixture(t, nil, 1)
			task.IsAdvanced = true
			task.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 1}}
			_, _, err := task.consumeHybridResultStreams([]searchreducestream.ReduceStream{stream}, func(*internalpb.SearchResults) {})
			if primaryFailure {
				require.ErrorIs(t, err, primaryErr)
				require.NotErrorIs(t, err, closeErr)
				require.Contains(t, logs.String(), "hybrid cleanup failed")
			} else {
				require.ErrorIs(t, err, closeErr)
			}
			err = QueryViewLoadError(t.Context(), nil, 1, nil, err)
			require.Equal(t, int32(1100), merr.Status(err).GetCode())
			require.Equal(t, 1, stream.closeCalls)
		})
	}
}

func TestQueryAndSearchStreamCloseOnlyError(t *testing.T) {
	closeErr := merr.WrapErrParameterInvalidMsg("cleanup failed")
	t.Run("query", func(t *testing.T) {
		child := &fakeScanQueryStream{closeErr: closeErr}
		stream, err := queryreducestream.NewReduceStream(&internalpb.RetrieveRequest{Limit: 1}, nil, []queryreducestream.ReduceStream{child}, 128)
		require.NoError(t, err)
		task := newQueryScanFixture(t, &fakeShardScanner{queryResult: &queryScanResult{Stream: stream}}, 1)
		err = task.Execute(t.Context())
		require.ErrorIs(t, err, closeErr)
		require.Equal(t, int32(1100), merr.Status(err).GetCode())
	})
	t.Run("search", func(t *testing.T) {
		child := &fakeScanSearchStream{closeErr: closeErr}
		stream, err := searchreducestream.NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, MetricType: "IP"}, []searchreducestream.ReduceStream{child}, 128)
		require.NoError(t, err)
		task := newSearchScanFixture(t, &fakeShardScanner{searchResult: &searchScanResult{Stream: stream}}, 1)
		err = task.Execute(t.Context())
		require.ErrorIs(t, err, closeErr)
		require.Equal(t, int32(1100), merr.Status(err).GetCode())
	})
}

func TestQueryGlobalAggregationBatchParity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	for _, outputs := range [][]string{{"count(*)"}, {"count(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}} {
		for _, shape := range []string{"values", "zero", "null", "empty", "no_children"} {
			for _, chunkBytes := range []int{1, 1 << 20} {
				t.Run(fmt.Sprintf("%v/%s/bytes=%d", outputs, shape, chunkBytes), func(t *testing.T) {
					scanner := &fakeShardScanner{}
					task := newQueryScanFixture(t, scanner, typeutil.Unlimited)
					task.schema = mustNewSchemaInfo(schema)

					task.request.Expr, task.request.OutputFields = "pk >= 0", outputs
					require.NoError(t, task.createPlan(t.Context()))
					require.NotEmpty(t, task.GetAggregates()) // COUNT(*) uses the same aggregate plan.
					require.False(t, task.GetIsCount())
					var batches []*internalpb.RetrieveResults
					var shards []queryreducestream.ReduceStream
					var workers []*fakeScanQueryStream
					for shard := 0; shard < 2; shard++ {
						var children []queryreducestream.ReduceStream
						if shape != "no_children" {
							for child := 0; child < 2; child++ {
								n := int64(1 + shard*2 + child)
								batch := &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: n}
								if shape != "empty" {
									for _, operator := range task.GetAggregates() {
										value, valid := 30*n, shape != "null"
										if shape == "zero" || shape == "null" {
											value = 0
										}
										if operator.GetOp() == planpb.AggregateOp_count {
											value, valid = n+1, true
											if shape == "null" && outputs[0] != "count(*)" {
												value = 0
											}
										}
										field := makeTestInt64Field(101, "", []int64{value})
										typeutil.SetFieldDataValidData(field, []bool{valid})
										batch.FieldsData = append(batch.FieldsData, field)
									}
								}
								batches = append(batches, proto.Clone(batch).(*internalpb.RetrieveResults))
								chunks, err := queryreducestream.SplitRetrieveResult(batch, chunkBytes)
								require.NoError(t, err)
								worker := &fakeScanQueryStream{}
								for _, chunk := range chunks {
									worker.recv = append(worker.recv, fakeScanQueryRecv{chunk: chunk})
								}
								workers = append(workers, worker)
								children = append(children, worker)
							}
						}
						stream, err := queryreducestream.NewShardReduceStream(task.RetrieveRequest, schema, children, chunkBytes)
						require.NoError(t, err)
						require.IsType(t, &queryreducestream.UnOrderedReduceStream{}, stream)
						shards = append(shards, stream)
					}
					stream, err := queryreducestream.NewReduceStream(task.RetrieveRequest, schema, shards, chunkBytes)
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, stream.Close()) })
					scanner.queryResult = &queryScanResult{Stream: stream}
					require.NoError(t, task.Execute(t.Context()))
					require.True(t, scanner.lastQueryRequest.AllowStreaming)
					output := task.resultBuf.Collect()
					require.Len(t, output, 1)
					require.Equal(t, 1, queryutil.GetRowCount(output[0]))
					wantCount := int64(10)
					if shape == "no_children" {
						wantCount = 0
					}
					require.Equal(t, wantCount, output[0].GetAllRetrieveCount())
					for _, worker := range workers {
						require.Equal(t, len(worker.recv), worker.next)
						require.Equal(t, 1, worker.closeCalls)
					}
					pipeline, err := NewQueryPipeline(schema, typeutil.Unlimited, 0, 0, nil, nil, task.GetAggregates(), task.aggregationFieldMap, nil, nil, nil)
					require.NoError(t, err)
					want, err := pipeline.Execute(t.Context(), batches)
					require.NoError(t, err)
					got, err := pipeline.Execute(t.Context(), output)
					require.NoError(t, err)
					require.True(t, proto.Equal(want, got), "batch=%v streaming=%v", want, got)
					for _, field := range got.GetFieldsData() {
						isCount := strings.HasPrefix(field.GetFieldName(), "count(")
						isNull := !isCount && (shape == "empty" || shape == "no_children" || shape == "null")
						if isNull {
							require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(field))
							continue
						}
						if field.GetFieldName() == "avg(val)" {
							expected := float64(0)
							if shape == "values" {
								expected = 300.0 / 14
							}
							require.InDelta(t, expected, field.GetScalars().GetDoubleData().GetData()[0], 1e-12)
						} else {
							expected := int64(0)
							if isCount && (shape == "values" || shape == "zero" || (shape == "null" && field.GetFieldName() == "count(*)")) {
								expected = 14
							} else if shape == "values" {
								expected = map[string]int64{"sum(val)": 300, "min(val)": 30, "max(val)": 120}[field.GetFieldName()]
							}
							require.Equal(t, []int64{expected}, field.GetScalars().GetLongData().GetData())
						}
					}
				})
			}
		}
	}
}

func TestQueryGroupedOrderByBatchParity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 201, Name: "region", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 202, Name: "city", DataType: schemapb.DataType_Int64},
		{FieldID: 203, Name: "value", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	for _, operation := range []string{"distinct", "count", "sum", "avg", "min", "max"} {
		for _, ascending := range []bool{false, true} {
			for _, chunkBytes := range []int{1, 1 << 20} {
				for _, offset := range []int64{0, 1, 10} {
					t.Run(fmt.Sprintf("%s/asc=%v/bytes=%d/offset=%d", operation, ascending, chunkBytes, offset), func(t *testing.T) {
						var operators []agg.AggregateBase
						names := []string{"city", "region"} // Output order differs from the raw group layout.
						if operation != "distinct" {
							name := operation + "(value)"
							var err error
							operators, err = agg.NewAggregate(operation, 203, name, schemapb.DataType_Int64)
							require.NoError(t, err)
							names = append(names, name)
						}
						outputMap, err := agg.NewAggregationFieldMap(names, []string{"region", "city"}, operators)
						require.NoError(t, err)
						direction := "desc"
						if ascending {
							direction = "asc"
						}
						orderFields, err := TranslateOrderByFields([]OrderByField{{Name: "region", Descending: direction == "desc"}}, []int64{201, 202}, schema)
						require.NoError(t, err)
						request := &internalpb.RetrieveRequest{
							Limit: 2 + offset, GroupByFieldIds: []int64{201, 202},
							Aggregates: agg.AggregatesToPB(operators), OrderByFields: orderFields,
						}
						var batches []*internalpb.RetrieveResults
						var shards []queryreducestream.ReduceStream
						var workers []*fakeScanQueryStream
						for shard := 0; shard < 2; shard++ {
							var children []queryreducestream.ReduceStream
							for child := 0; child < 2; child++ {
								n := int64(1 + shard*2 + child)
								region := makeTestInt64Field(201, "region", []int64{1, 1, 2, 0})
								typeutil.SetFieldDataValidData(region, []bool{true, true, true, false})
								fields := []*schemapb.FieldData{region, makeTestInt64Field(202, "city", []int64{2, 1, 1, 1})}
								for _, operator := range operators {
									values := makeTestInt64Field(203, "value", []int64{10 * n, 20 * n, 0, 0})
									typeutil.SetFieldDataValidData(values, []bool{true, true, true, false})
									if operator.ToPB().GetOp() == planpb.AggregateOp_count {
										values = makeTestInt64Field(203, "count", []int64{n + 1, n + 2, 1, 0})
									}
									fields = append(fields, values)
								}
								batch := &internalpb.RetrieveResults{Status: merr.Success(), FieldsData: fields, AllRetrieveCount: n}
								batches = append(batches, proto.Clone(batch).(*internalpb.RetrieveResults))
								chunks, err := queryreducestream.SplitRetrieveResult(batch, chunkBytes)
								require.NoError(t, err)
								worker := &fakeScanQueryStream{}
								for _, chunk := range chunks {
									worker.recv = append(worker.recv, fakeScanQueryRecv{chunk: chunk})
								}
								workers = append(workers, worker)
								children = append(children, worker)
							}
							stream, err := queryreducestream.NewShardReduceStream(request, schema, children, chunkBytes)
							require.NoError(t, err)
							shards = append(shards, stream)
						}
						stream, err := queryreducestream.NewReduceStream(request, schema, shards, chunkBytes)
						require.NoError(t, err)
						t.Cleanup(func() { require.NoError(t, stream.Close()) })
						scanner := &fakeShardScanner{queryResult: &queryScanResult{Stream: stream}}
						task := newQueryScanFixture(t, scanner, request.Limit)
						task.GroupByFieldIds, task.Aggregates, task.OrderByFields = request.GroupByFieldIds, request.Aggregates, request.OrderByFields
						task.schema.CollectionSchema = schema
						require.NoError(t, task.Execute(t.Context()))
						require.True(t, scanner.lastQueryRequest.AllowStreaming)
						output := task.resultBuf.Collect()
						require.Len(t, output, 1)
						require.Equal(t, 4, queryutil.GetRowCount(output[0])) // Never truncate before ordering.
						require.EqualValues(t, 10, output[0].GetAllRetrieveCount())
						require.Equal(t, request.Limit, task.GetLimit())
						for _, worker := range workers {
							require.Equal(t, len(worker.recv), worker.next)
							require.Equal(t, 1, worker.closeCalls)
						}
						ordering, err := orderby.ConvertFromPlanOrderByFields(orderFields, schema)
						require.NoError(t, err)
						pipeline, err := NewQueryPipeline(schema, 2, offset, 0, ordering, request.GroupByFieldIds, request.Aggregates, outputMap, nil, nil, nil)
						require.NoError(t, err)
						want, err := pipeline.Execute(t.Context(), batches)
						require.NoError(t, err)
						got, err := pipeline.Execute(t.Context(), output)
						require.NoError(t, err)
						require.True(t, proto.Equal(want, got), "batch=%v streaming=%v", want, got)
					})
				}
			}
		}
	}
}

func TestQueryGroupedOrderByDrainErrors(t *testing.T) {
	for _, tail := range []error{io.EOF, io.ErrUnexpectedEOF, context.Canceled, context.DeadlineExceeded} {
		stream := &fakeScanQueryStream{recv: []fakeScanQueryRecv{
			{chunk: newFinalQueryChunk([]int64{3, 2}, 10)},
			{chunk: newFinalQueryChunk([]int64{1}, 20)},
			{err: tail},
		}}
		for _, item := range stream.recv[:2] {
			item.chunk.Ids = nil
			item.chunk.FieldsData[0].FieldId = 100
		}
		scanner := &fakeShardScanner{queryResult: &queryScanResult{Stream: stream}}
		task := newQueryScanFixture(t, scanner, 1)
		task.GroupByFieldIds = []int64{100}
		task.OrderByFields = []*planpb.OrderByField{{FieldId: 100, Ascending: true}}
		err := task.Execute(t.Context())
		if tail == io.EOF {
			require.NoError(t, err)
			require.Equal(t, []int64{3, 2, 1}, task.resultBuf.Collect()[0].GetFieldsData()[0].GetScalars().GetLongData().GetData())
		} else {
			if merr.IsCanceledOrTimeout(tail) {
				require.True(t, merr.IsCanceledOrTimeout(err))
				require.Equal(t, merr.Code(tail), merr.Code(err))
			} else {
				require.ErrorIs(t, err, tail)
			}
			require.Empty(t, task.resultBuf.Collect())
		}
		require.Equal(t, 3, stream.next)
		require.Equal(t, 1, stream.closeCalls)
		require.Equal(t, 1, scanner.queryCalled)
	}
}

func TestQueryGroupedOrderByEmptyStream(t *testing.T) {
	task := newQueryScanFixture(t, nil, 1)
	task.GroupByFieldIds = []int64{101}
	task.OrderByFields = []*planpb.OrderByField{{FieldId: 101, Ascending: true}}
	stream, err := queryreducestream.NewReduceStream(task.RetrieveRequest, scanFixtureSchema(), nil, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stream.Close()) })
	output, err := task.consumeQueryResultStream(stream)
	require.NoError(t, err)
	require.Zero(t, queryutil.GetRowCount(output))
	outputMap, err := agg.NewAggregationFieldMap([]string{"val"}, []string{"val"}, nil)
	require.NoError(t, err)
	ordering, err := orderby.ConvertFromPlanOrderByFields(task.OrderByFields, scanFixtureSchema())
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(scanFixtureSchema(), 1, 0, 0, ordering, task.GroupByFieldIds, nil, outputMap, nil, nil, nil)
	require.NoError(t, err)
	result, err := pipeline.Execute(t.Context(), []*internalpb.RetrieveResults{output})
	require.NoError(t, err)
	require.Len(t, result.GetFieldsData(), 1)
	require.Empty(t, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func TestQueryConsumesElementChunks(t *testing.T) {
	first := newFinalQueryChunk([]int64{1}, 10)
	first.ElementLevel = true
	first.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{0, 2, 4}}}
	second := newFinalQueryChunk([]int64{2}, 10)
	second.ElementLevel = true
	second.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{1, 3}}}
	task := newQueryScanFixture(t, nil, 4)
	output, err := task.consumeQueryResultStream(&fakeScanQueryStream{recv: []fakeScanQueryRecv{
		{chunk: &internalpb.RetrieveResults{Status: merr.Success(), ElementLevel: true}},
		{chunk: first},
		{chunk: second},
		{err: io.ErrUnexpectedEOF},
	}})
	require.NoError(t, err)
	require.True(t, output.GetElementLevel())
	require.Equal(t, []int64{1, 2}, output.GetIds().GetIntId().GetData())
	require.Equal(t, []*internalpb.ElementIndices{first.ElementIndices[0], second.ElementIndices[0]}, output.ElementIndices)
	for _, page := range [][2]int64{{4, 0}, {4, 4}, {3, 1}, {1, 3}, {1, 6}} {
		op := queryutil.NewSortAndCheckPKPageOperator(0, nil, page[0], page[1])
		got, err := op.Run(context.Background(), nil, []*internalpb.RetrieveResults{proto.Clone(output).(*internalpb.RetrieveResults)})
		require.NoError(t, err)
		batch, err := op.Run(context.Background(), nil, []*internalpb.RetrieveResults{first, second})
		require.NoError(t, err)
		require.True(t, proto.Equal(batch[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)),
			"page=%v batch=%v streaming=%v", page, batch[0], got[0])
	}
	for _, inconsistent := range []bool{false, true} {
		invalid := proto.Clone(second).(*internalpb.RetrieveResults)
		if inconsistent {
			invalid.ElementLevel = false
		} else {
			invalid.ElementIndices = nil
		}
		_, err := task.consumeQueryResultStream(&fakeScanQueryStream{recv: []fakeScanQueryRecv{{chunk: first}, {chunk: invalid}}})
		require.ErrorContains(t, err, "element")
	}
}

func TestQueryRetriesCompleteStreamAttempt(t *testing.T) {
	for _, code := range []viewpb.ViewCode{
		viewpb.ViewCode_VIEW_CODE_VIEW_INVALIDATED,
		viewpb.ViewCode_VIEW_CODE_VIEW_NOT_FOUND,
		viewpb.ViewCode_VIEW_CODE_ON_SHUTDOWN,
		viewpb.ViewCode_VIEW_CODE_NOT_PRIMARY,
	} {
		t.Run(code.String(), func(t *testing.T) {
			failed := &fakeScanQueryStream{recv: []fakeScanQueryRecv{
				{chunk: newFinalQueryChunk([]int64{1}, 1)},
				{err: streamViewError(code, "retry Query")},
			}}
			replacement := &fakeScanQueryStream{recv: []fakeScanQueryRecv{
				{chunk: newFinalQueryChunk([]int64{2, 3}, 2)},
				{err: io.EOF},
			}}
			scanner := &fakeShardScanner{maxRetries: 2}
			scanner.query = func(attempt int) (*queryScanResult, error) {
				if attempt == 1 {
					return &queryScanResult{Stream: failed}, nil
				}
				return &queryScanResult{Stream: replacement}, nil
			}
			task := newQueryScanFixture(t, scanner, 2)

			require.NoError(t, task.Execute(context.Background()))
			require.Equal(t, 2, scanner.queryCalled)
			require.Equal(t, 1, failed.closeCalls)
			require.Equal(t, 1, replacement.closeCalls)
			require.Len(t, task.resultBuf.Collect(), 1)
			result := task.resultBuf.Collect()[0]
			require.Equal(t, []int64{2, 3}, result.GetIds().GetIntId().GetData())
			require.Equal(t, uint64(2), result.GetMvccTimestamp())
		})
	}
}

func TestQueryRetriesUnavailableStream(t *testing.T) {
	for _, afterChunk := range []bool{false, true} {
		t.Run(fmt.Sprintf("after_chunk_%t", afterChunk), func(t *testing.T) {
			failed := &fakeScanQueryStream{}
			if afterChunk {
				failed.recv = append(failed.recv, fakeScanQueryRecv{chunk: newFinalQueryChunk([]int64{1}, 1)})
			}
			failed.recv = append(failed.recv, fakeScanQueryRecv{err: status.Error(codes.Unavailable, "worker unavailable")})
			replacement := &fakeScanQueryStream{recv: []fakeScanQueryRecv{{chunk: newFinalQueryChunk([]int64{2, 3}, 2)}, {err: io.EOF}}}
			scanner := &fakeShardScanner{maxRetries: 2}
			scanner.query = func(attempt int) (*queryScanResult, error) {
				if attempt == 1 {
					return &queryScanResult{Stream: failed}, nil
				}
				return &queryScanResult{Stream: replacement}, nil
			}
			task := newQueryScanFixture(t, scanner, 2)
			require.NoError(t, task.Execute(t.Context()))
			require.Equal(t, 2, scanner.queryCalled)
			require.Len(t, scanner.lastQueryRequest.RetryErrors, 1)
			require.Equal(t, codes.Unavailable, status.Code(scanner.lastQueryRequest.RetryErrors[0]))
			require.Equal(t, 1, failed.closeCalls)
			require.Equal(t, 1, replacement.closeCalls)
			require.Len(t, task.resultBuf.Collect(), 1)
			result := task.resultBuf.Collect()[0]
			require.Equal(t, []int64{2, 3}, result.GetIds().GetIntId().GetData())
			require.Equal(t, uint64(2), result.GetMvccTimestamp())
		})
	}
}

func TestQueryDoesNotRetryNonRetryableStreamError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		chunk *internalpb.RetrieveResults
	}{
		{name: "unknown before Chunk", err: streamViewError(viewpb.ViewCode_VIEW_CODE_UNKNOWN, "unknown")},
		{name: "unknown after Chunk", err: streamViewError(viewpb.ViewCode_VIEW_CODE_UNKNOWN, "unknown"), chunk: newFinalQueryChunk([]int64{1}, 1)},
		{name: "canceled", err: context.Canceled},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recv := make([]fakeScanQueryRecv, 0, 2)
			if tc.chunk != nil {
				recv = append(recv, fakeScanQueryRecv{chunk: tc.chunk})
			}
			recv = append(recv, fakeScanQueryRecv{err: tc.err})
			stream := &fakeScanQueryStream{recv: recv}
			scanner := &fakeShardScanner{
				maxRetries:  3,
				queryResult: &queryScanResult{Stream: stream},
			}
			task := newQueryScanFixture(t, scanner, 2)

			require.Error(t, task.Execute(context.Background()))
			require.Equal(t, 1, scanner.queryCalled)
			require.Equal(t, 1, stream.closeCalls)
			require.Empty(t, task.resultBuf.Collect())
		})
	}
}
