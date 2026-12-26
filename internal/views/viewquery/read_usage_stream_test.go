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

package viewquery

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type stubNodeExecution struct {
	searchResult *internalpb.SearchResults
	queryResult  *internalpb.RetrieveResults
}

func (e *stubNodeExecution) search(context.Context, *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
	return e.searchResult, nil
}

func (e *stubNodeExecution) query(context.Context, *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
	return e.queryResult, nil
}

func (e *stubNodeExecution) statistics(context.Context, *viewpb.StatisticsOnViewRequest) (int64, error) {
	return 0, nil
}

type captureSearchStreamServer struct {
	ctx  context.Context
	req  *viewpb.SearchOnViewStreamRequest
	sent []*viewpb.SearchOnViewStreamResponse
	read bool
}

func (s *captureSearchStreamServer) Context() context.Context     { return s.ctx }
func (s *captureSearchStreamServer) SetHeader(metadata.MD) error  { return nil }
func (s *captureSearchStreamServer) SendHeader(metadata.MD) error { return nil }
func (s *captureSearchStreamServer) SetTrailer(metadata.MD)       {}
func (s *captureSearchStreamServer) SendMsg(any) error            { return nil }
func (s *captureSearchStreamServer) RecvMsg(any) error            { return nil }
func (s *captureSearchStreamServer) Send(r *viewpb.SearchOnViewStreamResponse) error {
	s.sent = append(s.sent, r)
	return nil
}

func (s *captureSearchStreamServer) Recv() (*viewpb.SearchOnViewStreamRequest, error) {
	if s.read {
		return nil, io.EOF
	}
	s.read = true
	return s.req, nil
}

type captureQueryStreamServer struct {
	ctx  context.Context
	req  *viewpb.QueryOnViewStreamRequest
	sent []*viewpb.QueryOnViewStreamResponse
	read bool
}

func (s *captureQueryStreamServer) Context() context.Context     { return s.ctx }
func (s *captureQueryStreamServer) SetHeader(metadata.MD) error  { return nil }
func (s *captureQueryStreamServer) SendHeader(metadata.MD) error { return nil }
func (s *captureQueryStreamServer) SetTrailer(metadata.MD)       {}
func (s *captureQueryStreamServer) SendMsg(any) error            { return nil }
func (s *captureQueryStreamServer) RecvMsg(any) error            { return nil }
func (s *captureQueryStreamServer) Send(r *viewpb.QueryOnViewStreamResponse) error {
	s.sent = append(s.sent, r)
	return nil
}

func (s *captureQueryStreamServer) Recv() (*viewpb.QueryOnViewStreamRequest, error) {
	if s.read {
		return nil, io.EOF
	}
	s.read = true
	return s.req, nil
}

// TestStreamRPCsNeverSendMetadataPayload verifies old-Proxy compatibility:
// new QueryNode/StreamingNode only send Payload_Chunk (never Payload_Metadata)
// on SearchOnViewStream and QueryOnViewStream across metered, unmetered,
// empty, and multi-chunk responses.
func TestStreamRPCsNeverSendMetadataPayload(t *testing.T) {
	t.Run("search_stream_multi_chunk_and_empty", func(t *testing.T) {
		for _, metered := range []bool{false, true} {
			for _, empty := range []bool{false, true} {
				var ids []int64
				var scores []float32
				topks := []int64{0}
				if !empty {
					ids = []int64{1, 2, 3}
					scores = []float32{0.9, 0.8, 0.7}
					topks = []int64{3}
				}
				res := &internalpb.SearchResults{
					Status:     merr.Success(),
					MetricType: "IP",
					NumQueries: 1,
					TopK:       3,
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1, TopK: 3, Topks: topks, Scores: scores,
						Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
					},
				}
				if metered {
					res.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 64}
				}
				fw := &Framework{execution: &stubNodeExecution{searchResult: res}}
				srv := &captureSearchStreamServer{
					ctx: t.Context(),
					req: &viewpb.SearchOnViewStreamRequest{
						Payload: &viewpb.SearchOnViewStreamRequest_Request{
							Request: &viewpb.SearchOnViewRequest{
								ShardId:          &viewpb.ShardID{ReplicaId: 1, Vchannel: "v0"},
								Version:          &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}},
								Mvcc:             &viewpb.QueryPlanMVCC{GrowingTimetick: 10},
								StreamChunkBytes: 1,
								LegacyReq: &internalpb.SearchRequest{
									Nq: 1, Topk: 3, MetricType: "IP", CollectSearchReadUsage: metered,
								},
							},
						},
					},
				}
				require.NoError(t, fw.SearchOnViewStream(srv))
				require.NotEmpty(t, srv.sent)
				for i, msg := range srv.sent {
					require.NotNil(t, msg.GetChunk(), "message %d must use Payload_Chunk", i)
					require.Nil(t, msg.GetMetadata(), "message %d must never use Payload_Metadata", i)
					if i == 0 && metered {
						require.EqualValues(t, 64, msg.GetChunk().GetSearchReadUsage().GetDataBytes())
					} else {
						require.Nil(t, msg.GetChunk().GetSearchReadUsage())
					}
				}
			}
		}
	})

	t.Run("query_stream_multi_chunk_and_empty", func(t *testing.T) {
		for _, metered := range []bool{false, true} {
			for _, empty := range []bool{false, true} {
				res := &internalpb.RetrieveResults{Status: merr.Success()}
				if !empty {
					res.Ids = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}
					res.FieldsData = []*schemapb.FieldData{{
						FieldId: 100, FieldName: "pk", Type: schemapb.DataType_Int64,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
					}}
				}
				if metered {
					res.CostAggregation = &internalpb.CostAggregation{
						QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 48},
					}
				}
				fw := &Framework{execution: &stubNodeExecution{queryResult: res}}
				srv := &captureQueryStreamServer{
					ctx: t.Context(),
					req: &viewpb.QueryOnViewStreamRequest{
						Payload: &viewpb.QueryOnViewStreamRequest_Request{
							Request: &viewpb.QueryOnViewRequest{
								ShardId:          &viewpb.ShardID{ReplicaId: 1, Vchannel: "v0"},
								Version:          &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}},
								Mvcc:             &viewpb.QueryPlanMVCC{GrowingTimetick: 10},
								StreamChunkBytes: 1,
								LegacyReq:        &internalpb.RetrieveRequest{Limit: 3, CollectQueryReadUsage: metered},
							},
						},
					},
				}
				require.NoError(t, fw.QueryOnViewStream(srv))
				require.NotEmpty(t, srv.sent)
				for i, msg := range srv.sent {
					require.NotNil(t, msg.GetChunk(), "message %d must use Payload_Chunk", i)
					require.Nil(t, msg.GetMetadata(), "message %d must never use Payload_Metadata", i)
					if i == 0 && metered {
						require.EqualValues(t, 48, msg.GetChunk().GetCostAggregation().GetQueryReadUsage().GetDataBytes())
					} else {
						require.Nil(t, msg.GetChunk().GetCostAggregation().GetQueryReadUsage())
					}
				}
			}
		}
	})
}

func TestEmptySearchResultsNeverClaimsTopkReduce(t *testing.T) {
	plain, err := EmptySearchResults(&internalpb.SearchRequest{
		Nq: 1, Topk: 5, MetricType: "IP", IsTopkReduce: true, CollectSearchReadUsage: true,
	})
	require.NoError(t, err)
	require.False(t, plain.GetIsTopkReduce())
	require.NotNil(t, plain.GetSearchReadUsage())
	require.Zero(t, plain.GetSearchReadUsage().GetDataBytes())

	hybrid, err := EmptySearchResults(&internalpb.SearchRequest{
		Nq: 1, Topk: 5, IsAdvanced: true, IsTopkReduce: true, CollectSearchReadUsage: true,
		SubReqs: []*internalpb.SubSearchRequest{
			{Nq: 1, Topk: 5, MetricType: "IP"},
			{Nq: 1, Topk: 5, MetricType: "IP"},
		},
	})
	require.NoError(t, err)
	require.False(t, hybrid.GetIsTopkReduce())
	require.NotNil(t, hybrid.GetSearchReadUsage())
	require.Zero(t, hybrid.GetSearchReadUsage().GetDataBytes())
}
