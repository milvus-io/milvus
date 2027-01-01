package queryclient

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLegacyClientPlainSearchUsesBatchWhenStreamingDisabled(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: legacySearchPlan(shardA, queryNode),
			shardB.VChannel: legacySearchPlan(shardB, queryNode),
		}},
		&legacyServiceClient{
			searchResults: map[string]*internalpb.SearchResults{
				shardA.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 101}},
				shardB.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 102}},
			},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&legacyResolver{
			vchannels: []string{shardA.VChannel, shardB.VChannel},
		},
	)

	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{
		Req: &internalpb.SearchRequest{
			CollectionID:     collectionID,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
			Nq:               1,
			Topk:             1,
			MetricType:       "IP",
		},
	})
	require.NoError(t, err)

	require.Len(t, result.Results, 2)
	require.ElementsMatch(t, []int64{101, 102}, []int64{
		result.Results[0].GetBase().GetSourceID(),
		result.Results[1].GetBase().GetSourceID(),
	})
	require.Len(t, result.Plans, 2)
}

func TestOpenVchannelStreamsCancelsLateRegistration(t *testing.T) {
	primaryErr := errors.New("vchannel failed")
	failed := make(chan struct{})
	registered := make(chan struct{})
	_, _, _, err := openVchannelStreams(t.Context(), 2,
		func(setupCtx context.Context, register func(context.CancelFunc), i int) (int, *ShardPlan, error) {
			if i == 0 {
				close(failed)
				return 0, nil, primaryErr
			}
			<-failed
			<-setupCtx.Done()
			workerCtx, cancel := context.WithCancel(t.Context())
			register(cancel)
			close(registered)
			<-workerCtx.Done()
			return 0, nil, workerCtx.Err()
		}, func(int) {})
	require.ErrorIs(t, err, primaryErr)
	select {
	case <-registered:
	default:
		t.Fatal("late worker context was not registered")
	}
}

func TestOpenVchannelStreamsKeepsWorkerContextAfterSetup(t *testing.T) {
	workerCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, _, _, err := openVchannelStreams(t.Context(), 1,
		func(_ context.Context, register func(context.CancelFunc), _ int) (int, *ShardPlan, error) {
			register(cancel)
			return 1, &ShardPlan{}, nil
		}, func(int) {})
	require.NoError(t, err)
	require.NoError(t, workerCtx.Err())
}

func TestLegacyStreamSetupCancelsBlockedVChannel(t *testing.T) {
	for _, mode := range []string{"query", "search", "hybrid"} {
		t.Run(mode, func(t *testing.T) {
			search := mode != "query"
			setupTestReplicaRouting(t)
			shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
			shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
			node := qviews.NewQueryNode(11)
			plans := map[string]*viewpb.QueryPlan{}
			for _, shard := range []qviews.ShardID{shardA, shardB} {
				if search {
					plans[shard.VChannel] = legacySearchPlan(shard, node)
				} else {
					plans[shard.VChannel] = legacyQueryPlan(shard, node)
				}
			}
			started := make(chan struct{})
			primaryErr := merr.WrapErrParameterInvalidMsg("vchannel open failed")
			open := func(ctx context.Context, vchannel string) error {
				if vchannel == shardA.VChannel {
					close(started)
					<-ctx.Done()
					return ctx.Err()
				}
				<-started
				return primaryErr
			}
			service := &legacyServiceClient{
				searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					return nil, open(ctx, req.GetShardId().GetVchannel())
				},
				queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
					return nil, open(ctx, req.GetShardId().GetVchannel())
				},
			}
			client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 1}, &legacyPlanClient{plans: plans}, service, &legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				if search {
					request := newTestSearchRequest(1)
					if mode == "hybrid" {
						request = hybridStreamRequest()
						for _, plan := range plans {
							plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: request}
						}
					}
					_, err := client.Legacy().Search(ctx, &LegacySearchRequest{Req: request, AllowStreaming: true, ReduceStreamChunkBytes: 32})
					done <- err
				} else {
					_, err := client.Legacy().Query(ctx, &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1}, AllowStreaming: true, ReduceStreamChunkBytes: 32})
					done <- err
				}
			}()
			select {
			case err := <-done:
				require.ErrorIs(t, err, primaryErr)
			case <-time.After(time.Second):
				t.Fatal("blocked vchannel was not canceled after sibling failure")
			}
		})
	}
}

func TestLegacyClientSearchReducesIteratorVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: legacySearchPlan(shardA, queryNode),
			shardB.VChannel: legacySearchPlan(shardB, queryNode),
		}},
		&legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{
			shardA.VChannel: newTestSearchChunk(3, []int64{1, 4}, []float32{0.9, 0.6}),
			shardB.VChannel: newTestSearchChunk(3, []int64{2, 3}, []float32{0.8, 0.7}),
		}},
		&legacyResolver{
			vchannels: []string{shardA.VChannel, shardB.VChannel},
		},
	)

	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{
		AllowStreaming: true, ReduceStreamChunkBytes: 20,
		Req: &internalpb.SearchRequest{
			CollectionID:     collectionID,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
			Nq:               1,
			Topk:             3,
			MetricType:       "IP",
			IsIterator:       true,
		},
	})
	require.NoError(t, err)
	require.NotNil(t, result.Stream)
	chunk, err := result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.9, 0.8}, chunk.GetResultData().GetScores())
	chunk, err = result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.7}, chunk.GetResultData().GetScores())
	chunk, err = result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{4}, chunk.GetResultData().GetIds().GetIntId().GetData())
	_, err = result.Stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, result.Stream.Close())
	require.Len(t, result.Plans, 2)
}

func TestLegacyClientPlainANNUsesStreamingWhenEnabled(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacySearchPlan(shardID, queryNode),
		}},
		&legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{
			shardID.VChannel: newTestSearchChunk(2, []int64{10, 20}, []float32{0.9, 0.8}),
		}},
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{AllowStreaming: true, ReduceStreamChunkBytes: 20, Req: &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             2,
		MetricType:       "IP",
		SearchType:       internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
	}})
	require.NoError(t, err)
	require.NotNil(t, result.Stream)
	chunk, err := result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{10, 20}, chunk.GetResultData().GetIds().GetIntId().GetData())
	_, err = result.Stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, result.Stream.Close())
}

func TestLegacyClientGroupedSearchStreamingSwitch(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "Batch", true: "Streaming"}[enabled], func(t *testing.T) {
			shard := qviews.ShardID{ReplicaID: 1, VChannel: "grouped-search-vchannel"}
			node := qviews.NewQueryNode(11)
			input := newTestSearchChunk(2, []int64{1, 2, 3}, []float32{.9, .8, .7})
			input.ResultData.GroupByFieldValues = []*schemapb.FieldData{{
				FieldId: 101, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20, 10}}},
				}},
			}}
			streamCalls := 0
			service := &legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{shard.VChannel: input}}
			service.searchOnViewStream = func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				streamCalls++
				var chunks []*internalpb.SearchResults
				err := searchreducestream.SplitSearchResult(proto.Clone(input).(*internalpb.SearchResults), int(req.GetStreamChunkBytes()), func(chunk *internalpb.SearchResults) error {
					chunks = append(chunks, chunk)
					return nil
				})
				if err != nil {
					return nil, err
				}
				stream := &fakeSearchStream{ctx: ctx}
				for _, chunk := range chunks {
					stream.recv = append(stream.recv, fakeSearchStreamRecv{chunk: chunk})
				}
				return stream, nil
			}
			client := NewLegacyViewQueryClient(
				ViewQueryClientConfig{MaxRetries: 1},
				&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: legacySearchPlan(shard, node)}},
				service, &legacyResolver{vchannels: []string{shard.VChannel}},
			)
			result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{
				AllowStreaming: enabled, ReduceStreamChunkBytes: 1,
				Req: &internalpb.SearchRequest{
					CollectionID: 100, ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
					Nq: 1, Topk: 2, GroupSize: 2, GroupByFieldIds: []int64{101}, MetricType: "IP",
				},
			})
			require.NoError(t, err)
			if !enabled {
				require.Zero(t, streamCalls)
				require.Nil(t, result.Stream)
				require.Len(t, result.Results, 1)
				return
			}
			require.Equal(t, 1, streamCalls)
			require.NotNil(t, result.Stream)
			defer result.Stream.Close()
			var ids, groups []int64
			for {
				chunk, err := result.Stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				ids = append(ids, chunk.GetResultData().GetIds().GetIntId().GetData()...)
				groups = append(groups, chunk.GetResultData().GetGroupByFieldValues()[0].GetScalars().GetLongData().GetData()...)
			}
			require.Equal(t, []int64{1, 2, 3}, ids)
			require.Equal(t, []int64{10, 20, 10}, groups)
		})
	}
}

func TestLegacyClientIteratorSearchUsesBatchWhenStreamingDisabled(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	batchResult := newTestSearchChunk(1, []int64{10}, []float32{0.9})
	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacySearchPlan(shardID, queryNode),
		}},
		&legacyServiceClient{
			searchResults: map[string]*internalpb.SearchResults{shardID.VChannel: batchResult},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{Req: &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
		IsIterator:       true,
	}})
	require.NoError(t, err)
	require.Nil(t, result.Stream)
	require.Len(t, result.Results, 1)
	require.Same(t, batchResult, result.Results[0])
}

func TestLegacyClientSearchUsesBatchForUnsupportedIterator(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	batchResult := newTestSearchChunk(1, []int64{10}, []float32{0.9})
	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacySearchPlan(shardID, queryNode),
		}},
		&legacyServiceClient{
			searchResults: map[string]*internalpb.SearchResults{shardID.VChannel: batchResult},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{Req: &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
		IsIterator:       true,
		GroupByFieldId:   100,
	}})
	require.NoError(t, err)
	require.Len(t, result.Results, 1)
	require.Same(t, batchResult, result.Results[0])
}

func TestLegacyClientSearchReturnsUnconsumedStream(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	childStream := &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: errors.New("first receive failed")}}}
	openCount := 0

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 2},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacySearchPlan(shardID, queryNode),
		}},
		&legacyServiceClient{
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				openCount++
				return childStream, nil
			},
		},
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{AllowStreaming: true, ReduceStreamChunkBytes: 32, Req: &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
		IsIterator:       true,
	}})
	require.NoError(t, err)
	require.Equal(t, 1, openCount)
	require.Equal(t, 2, client.Legacy().MaxRetries())
	require.NotNil(t, result.Stream)
	_, err = result.Stream.Recv()
	require.ErrorContains(t, err, "first receive failed")
	require.NoError(t, result.Stream.Close())
	require.Equal(t, 1, childStream.closeCount())
}

func TestLegacyClientQueryReturnsRawResults(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacyQueryPlan(shardID, queryNode),
		}},
		&legacyServiceClient{
			queryResults: map[string]*internalpb.RetrieveResults{
				shardID.VChannel: {
					Status: merr.Success(),
					Base:   &commonpb.MsgBase{SourceID: 201},
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}},
					},
				},
			},
		},
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.Legacy().Query(context.Background(), &LegacyQueryRequest{
		Req: &internalpb.RetrieveRequest{
			CollectionID:     collectionID,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
			Limit:            1,
		},
	})
	require.NoError(t, err)

	require.Nil(t, result.Stream)
	require.Len(t, result.Results, 1)
	require.Equal(t, int64(201), result.Results[0].GetBase().GetSourceID())
	require.Len(t, result.Plans, 1)
}

func TestLegacyClientQueryReducesIteratorVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: legacyQueryPlan(shardA, queryNode),
			shardB.VChannel: legacyQueryPlan(shardB, queryNode),
		}},
		&legacyServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: newTestQueryChunk([]int64{1, 3}),
			shardB.VChannel: newTestQueryChunk([]int64{2, 4}),
		}},
		&legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)

	result, err := client.Legacy().Query(context.Background(), &LegacyQueryRequest{
		AllowStreaming: true, ReduceStreamChunkBytes: 32,
		Req: &internalpb.RetrieveRequest{
			CollectionID:     collectionID,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
			IsIterator:       true,
			Limit:            3,
		},
	})

	require.NoError(t, err)
	require.Empty(t, result.Results)
	require.Len(t, result.Plans, 2)
	first, err := result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, first.GetIds().GetIntId().GetData())
	second, err := result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3}, second.GetIds().GetIntId().GetData())
	chunk, err := result.Stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
}

func TestLegacyClientQueryReducesUnlimitedOrdinaryVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	filter, err := planparserv2.CreateRetrievePlan(helper, "id > 0", nil)
	require.NoError(t, err)
	expr, err := proto.Marshal(filter)
	require.NoError(t, err)
	req := &internalpb.RetrieveRequest{
		CollectionID: collectionID, ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Limit: typeutil.Unlimited, SerializedExprPlan: expr,
	}

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := legacyQueryPlan(shard, queryNode)
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(input.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		&legacyServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: newTestQueryChunk([]int64{1, 3}),
			shardB.VChannel: newTestQueryChunk([]int64{2, 4}),
		}},
		&legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)

	request := &LegacyQueryRequest{Req: req, Schema: schema, AllowStreaming: true, ReduceStreamChunkBytes: 32}
	result, err := client.Legacy().Query(t.Context(), request)
	require.NoError(t, err)
	require.NotNil(t, result.Stream)
	defer result.Stream.Close()
	require.Empty(t, result.Results)
	require.Len(t, result.Plans, 2)
	first, err := result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, first.GetIds().GetIntId().GetData())
	second, err := result.Stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, second.GetIds().GetIntId().GetData())
	_, err = result.Stream.Recv()
	require.ErrorIs(t, err, io.EOF)

	request.AllowStreaming = false
	batch, err := client.Legacy().Query(t.Context(), request)
	require.NoError(t, err)
	require.Nil(t, batch.Stream)
	op := queryutil.NewSortAndCheckPKPageOperator(0, schema, typeutil.Unlimited, 0)
	want, err := op.Run(t.Context(), nil, batch.Results)
	require.NoError(t, err)
	got, err := op.Run(t.Context(), nil, []*internalpb.RetrieveResults{first, second})
	require.NoError(t, err)
	require.True(t, proto.Equal(want[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)))
}

func TestLegacyClientElementFilterQueryStreamingParity(t *testing.T) {
	setupTestReplicaRouting(t)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 102, Name: "items", Fields: []*schemapb.FieldSchema{{
				FieldID: 103, Name: "items[score]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
			}},
		}},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	plan, err := planparserv2.CreateRetrievePlan(helper, "element_filter(items, $[score] > 10)", nil)
	require.NoError(t, err)
	planBytes, err := proto.Marshal(plan)
	require.NoError(t, err)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	for _, streaming := range []bool{false, true} {
		for _, iterator := range []bool{false, true} {
			left, right := newTestQueryChunk([]int64{1, 3}), newTestQueryChunk([]int64{2, 4})
			left.ElementLevel, right.ElementLevel = true, true
			left.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{0, 2, 4}}, {Indices: []int32{1}}}
			right.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{1, 3}}, {Indices: []int32{0}}}
			client := NewLegacyViewQueryClient(
				ViewQueryClientConfig{MaxRetries: 1},
				&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
					shardA.VChannel: legacyQueryPlan(shardA, qviews.NewQueryNode(11)),
					shardB.VChannel: legacyQueryPlan(shardB, qviews.NewQueryNode(12)),
				}},
				&legacyServiceClient{queryResults: map[string]*internalpb.RetrieveResults{shardA.VChannel: left, shardB.VChannel: right}},
				&legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
			)
			request := &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4, IsIterator: iterator, SerializedExprPlan: planBytes}
			result, err := client.Legacy().Query(context.Background(), &LegacyQueryRequest{
				Req: request, Schema: schema, AllowStreaming: streaming, ReduceStreamChunkBytes: 1,
			})
			require.NoError(t, err)
			results := result.Results
			if streaming {
				require.NotNil(t, result.Stream)
				for {
					chunk, err := result.Stream.Recv()
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					results = append(results, chunk)
				}
				require.NoError(t, result.Stream.Close())
			} else {
				require.Nil(t, result.Stream)
			}
			op := queryutil.NewSortAndCheckPKPageOperator(0, nil, 3, 1)
			got, err := op.Run(context.Background(), nil, results)
			require.NoError(t, err)
			batch, err := op.Run(context.Background(), nil, []*internalpb.RetrieveResults{left, right})
			require.NoError(t, err)
			require.True(t, proto.Equal(batch[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)))
		}
	}
}

func TestLegacyClientQueryReducesGroupedVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)
	groupChunk := func(groups, counts []int64) *internalpb.RetrieveResults {
		return &internalpb.RetrieveResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					Type:    schemapb.DataType_Int64,
					FieldId: 100,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: groups}},
					}},
				},
				{
					Type:    schemapb.DataType_Int64,
					FieldId: 101,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: counts}},
					}},
				},
			},
		}
	}

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: legacyQueryPlan(shardA, queryNode),
			shardB.VChannel: legacyQueryPlan(shardB, queryNode),
		}},
		&legacyServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: groupChunk([]int64{1, 2}, []int64{2, 3}),
			shardB.VChannel: groupChunk([]int64{1, 3}, []int64{5, 6}),
		}},
		&legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "count", DataType: schemapb.DataType_Int64},
	}}

	result, err := client.Legacy().Query(context.Background(), &LegacyQueryRequest{
		AllowStreaming: true, ReduceStreamChunkBytes: 1 << 20,
		Schema: schema,
		Req: &internalpb.RetrieveRequest{
			CollectionID:    100,
			GroupByFieldIds: []int64{100},
			Aggregates: []*planpb.Aggregate{
				{Op: planpb.AggregateOp_count, FieldId: 101},
			},
		},
	})

	require.NoError(t, err)
	require.Empty(t, result.Results)
	require.Len(t, result.Plans, 2)
	chunk, err := result.Stream.Recv()
	require.NoError(t, err)
	groups := chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData()
	counts := chunk.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	actual := make(map[int64]int64, len(groups))
	for i, group := range groups {
		actual[group] = counts[i]
	}
	require.Equal(t, map[int64]int64{1: 7, 2: 3, 3: 6}, actual)
	_, err = result.Stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestLegacyClientQueryGlobalAggregateStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%v", empty), func(t *testing.T) {
			shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
			plan := legacyQueryPlan(shard, qviews.NewQueryNode(11))
			if empty {
				plan = legacyQueryPlanWithoutWorkNodes(shard)
			}
			payload := newTestQueryChunk([]int64{7})
			payload.Ids, payload.FieldsData = nil, payload.FieldsData[:1]
			payload.FieldsData[0].FieldId = 100
			payload.FieldsData[0].GetScalars().GetLongData().Data = []int64{7}
			service := &legacyServiceClient{queryResults: map[string]*internalpb.RetrieveResults{shard.VChannel: payload}}
			client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 1},
				&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: plan}}, service,
				&legacyResolver{vchannels: []string{shard.VChannel}})
			req := &internalpb.RetrieveRequest{
				CollectionID: 100, Limit: typeutil.Unlimited,
				Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 100}},
			}
			result, err := client.Legacy().Query(t.Context(), &LegacyQueryRequest{
				Req: req, AllowStreaming: true, ReduceStreamChunkBytes: 1,
				Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}},
			})
			require.NoError(t, err)
			require.Empty(t, result.Results)
			require.NotNil(t, result.Stream)
			defer result.Stream.Close()
			chunk, err := result.Stream.Recv()
			require.NoError(t, err)
			expected := int64(7)
			if empty {
				expected = 0
			}
			require.Equal(t, []int64{expected}, chunk.FieldsData[0].GetScalars().GetLongData().GetData())
			_, err = result.Stream.Recv()
			require.ErrorIs(t, err, io.EOF)
			require.Zero(t, service.queryCallCount)
		})
	}
}

func TestLegacyClientQueryOrderByStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	service := &legacyServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
		shardA.VChannel: newTestQueryChunk([]int64{3, 1}),
		shardB.VChannel: newTestQueryChunk([]int64{4, 2}),
	}}
	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := legacyQueryPlan(shard, qviews.NewQueryNode(11))
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(input.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		service,
		&legacyResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)
	req := &internalpb.RetrieveRequest{
		CollectionID: 100, Limit: 2,
		OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: false}},
	}
	result, err := client.Legacy().Query(t.Context(), &LegacyQueryRequest{
		Req: req, AllowStreaming: true, ReduceStreamChunkBytes: 1,
	})
	require.NoError(t, err)
	require.Empty(t, result.Results)
	require.NotNil(t, result.Stream)
	t.Cleanup(func() { require.NoError(t, result.Stream.Close()) })
	var ids []int64
	for {
		chunk, err := result.Stream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		ids = append(ids, chunk.GetIds().GetIntId().GetData()...)
	}
	require.Equal(t, []int64{4, 3, 2, 1}, ids)
	require.Zero(t, service.queryCallCount)
}

func TestLegacyClientQueryPreservesEmptyDownstreamSnapshot(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacyQueryPlan(shardID, queryNode),
		}},
		&legacyServiceClient{
			queryResults: map[string]*internalpb.RetrieveResults{
				shardID.VChannel: {Status: merr.Success(), CostAggregation: &internalpb.CostAggregation{}},
			},
		},
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.Legacy().Query(context.Background(), &LegacyQueryRequest{
		Req: &internalpb.RetrieveRequest{
			CollectionID:     collectionID,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		},
	})
	require.NoError(t, err)

	require.Len(t, result.Results, 1)
	require.Empty(t, result.Results[0].GetIds())
	require.EqualValues(t, 100, result.Results[0].GetMvccTimestamp())
	require.Zero(t, result.Results[0].GetFeatureBits())
	require.Len(t, result.Plans, 1)
}

func TestLegacyClientQueryDoesNotDispatchWhenPlanHasNoWorkNodes(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	service := &legacyServiceClient{
		queryResults: map[string]*internalpb.RetrieveResults{
			shardID.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 201}},
		},
	}

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacyQueryPlanWithoutWorkNodes(shardID),
		}},
		service,
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.Legacy().Query(context.Background(), &LegacyQueryRequest{
		Req: &internalpb.RetrieveRequest{
			CollectionID:     collectionID,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		},
	})
	require.NoError(t, err)

	require.Len(t, result.Results, 1)
	require.Empty(t, result.Results[0].GetIds())
	require.EqualValues(t, 100, result.Results[0].GetMvccTimestamp())
	require.Zero(t, result.Results[0].GetFeatureBits())
	require.Len(t, result.Plans, 1)
	require.Zero(t, service.queryCallCount)
}

func TestLegacyClientSearchReturnsStatusError(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := NewLegacyViewQueryClient(
		ViewQueryClientConfig{MaxRetries: 1},
		&legacyPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: legacySearchPlan(shardID, queryNode),
		}},
		&legacyServiceClient{
			searchResults: map[string]*internalpb.SearchResults{
				shardID.VChannel: {Status: merr.Status(merr.WrapErrServiceInternalMsg("search failed"))},
			},
		},
		&legacyResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	_, err := client.Legacy().Search(context.Background(), &LegacySearchRequest{
		Req: &internalpb.SearchRequest{
			CollectionID:     collectionID,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
			Nq:               1,
			Topk:             1,
			MetricType:       "IP",
		},
	})
	require.Error(t, err)
}

type legacyResolver struct {
	vchannels []string
}

func (r *legacyResolver) ResolveVChannels(context.Context, int64) ([]string, error) {
	return r.vchannels, nil
}

type legacyPlanClient struct {
	QueryPlanClient
	plans        map[string]*viewpb.QueryPlan
	getQueryPlan func(context.Context, qviews.ShardID, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
}

func (c *legacyPlanClient) GetQueryPlan(ctx context.Context, shardID qviews.ShardID, request *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	if c.getQueryPlan != nil {
		return c.getQueryPlan(ctx, shardID, request)
	}
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: c.plans[shardID.VChannel]}}, nil
}

func (c *legacyPlanClient) GetMVCCTimestamp(context.Context, qviews.ShardID, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return &viewpb.GetMVCCTimestampResponse{}, nil
}

type legacyServiceClient struct {
	ViewQueryServiceClient
	searchResults      map[string]*internalpb.SearchResults
	searchOnView       func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	searchOnViewStream func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error)
	queryResults       map[string]*internalpb.RetrieveResults
	queryOnView        func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	queryOnViewStream  func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error)
	queryMu            sync.Mutex
	queryCallCount     int
}

func (c *legacyServiceClient) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	if c.searchOnView != nil {
		return c.searchOnView(ctx, node, req)
	}
	return &viewpb.SearchOnViewResponse{
		LegacyResults: c.searchResults[req.GetShardId().GetVchannel()],
	}, nil
}

func (c *legacyServiceClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	if c.searchOnViewStream != nil {
		return c.searchOnViewStream(ctx, node, req)
	}
	return &fakeSearchStream{
		ctx:  ctx,
		recv: []fakeSearchStreamRecv{{chunk: c.searchResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

func (c *legacyServiceClient) QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	c.queryMu.Lock()
	c.queryCallCount++
	c.queryMu.Unlock()
	if c.queryOnView != nil {
		return c.queryOnView(ctx, node, req)
	}
	return &viewpb.QueryOnViewResponse{
		LegacyResults: c.queryResults[req.GetShardId().GetVchannel()],
	}, nil
}

func (c *legacyServiceClient) QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	if c.queryOnViewStream != nil {
		return c.queryOnViewStream(ctx, node, req)
	}
	return &fakeQueryStream{
		ctx:  ctx,
		recv: []fakeQueryStreamRecv{{chunk: c.queryResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

func legacySearchPlan(shardID qviews.ShardID, node qviews.QueryNode) *viewpb.QueryPlan {
	return &viewpb.QueryPlan{
		ShardId: shardID.IntoProto(),
		Version: &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90},
		Request: &viewpb.QueryPlan_LegacySearchRequest{
			LegacySearchRequest: &internalpb.SearchRequest{},
		},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: node.ID}}},
		},
	}
}

func legacyQueryPlan(shardID qviews.ShardID, node qviews.QueryNode) *viewpb.QueryPlan {
	return &viewpb.QueryPlan{
		ShardId: shardID.IntoProto(),
		Version: &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90},
		Request: &viewpb.QueryPlan_LegacyRetrieveRequest{
			LegacyRetrieveRequest: &internalpb.RetrieveRequest{},
		},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: node.ID}}},
		},
	}
}

func legacyQueryPlanWithoutWorkNodes(shardID qviews.ShardID) *viewpb.QueryPlan {
	return &viewpb.QueryPlan{
		ShardId: shardID.IntoProto(),
		Version: &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90},
		Request: &viewpb.QueryPlan_LegacyRetrieveRequest{
			LegacyRetrieveRequest: &internalpb.RetrieveRequest{},
		},
	}
}

func TestLegacyRequeryUsesRetainedViewWithoutReplanning(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("requery preserves the exact parent plan, including failures", t, func() {
		node := qviews.NewQueryNode(9)
		plan := ShardPlan{ShardID: qviews.ShardID{VChannel: "p_1v0", ReplicaID: 2}, Version: &viewpb.QueryViewVersion{QueryVersion: 5}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}, WorkNodes: []qviews.WorkNode{node}}
		plan.walReplica = &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", WALReplicaID: 7}}
		selection := &viewpb.SegmentSelection{SegmentIds: []int64{777}, Mode: viewpb.SegmentSelection_Include}
		plan.Selections = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 9}}, SegmentSelection: selection}}
		service := &fakeViewQueryServiceClient{}
		client := &legacyClient{shardClient: &shardViewQueryClient{queryServiceClient: service}}
		var failure error
		calls := 0
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, selected qviews.WorkNode, request *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			calls++
			require.Equal(t, plan.walReplica, contextutil.QueryWALReplica(ctx))
			require.Equal(t, node, selected)
			require.True(t, proto.Equal(selection, request.GetSegmentSelection()))
			require.True(t, proto.Equal(plan.Version, request.GetVersion()))
			require.True(t, proto.Equal(plan.Mvcc, request.GetMvcc()))
			require.EqualValues(t, 90, request.GetLegacyReq().GetMvccTimestamp())
			require.EqualValues(t, 1, request.GetLegacyReq().GetSchemaVersion())
			require.Equal(t, []int64{101, 102}, request.GetLegacyReq().GetOutputFieldsId())
			if failure != nil {
				return nil, failure
			}
			return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}, nil
		}).Build()
		// Requery chooses its output fields now; the retained plan carries no
		// field allowlist and does not require another Phase 1 request.
		request := &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{SchemaVersion: 1, OutputFieldsId: []int64{101, 102}}, Plans: []ShardPlan{plan}}
		result, err := client.Query(t.Context(), request)
		require.NoError(t, err)
		require.Len(t, result.Plans, 1)
		require.Equal(t, 1, calls)
		failure = viewerror.NewViewInvalidated("original view retired")
		_, err = client.Query(t.Context(), request)
		require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		require.Equal(t, 2, calls, "do not retry into another snapshot")
		failure = merr.WrapErrFieldNotFound(102, "not available during requery")
		_, err = client.Query(t.Context(), request)
		require.ErrorIs(t, err, failure)
		require.Equal(t, 3, calls, "field errors abort requery without replanning")
		require.Zero(t, request.Req.MvccTimestamp, "dispatch must not mutate the shared request")
	})
}

func TestPercentileRetainedPlanUsesEffectiveRequest(t *testing.T) {
	mockey.PatchConvey("candidate scan uses the first round filter, partition and both TTL cutoffs", t, func() {
		predicate := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
		expr := &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{Predicates: predicate, Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}}}}}
		encoded, err := proto.Marshal(expr)
		require.NoError(t, err)
		original := &internalpb.RetrieveRequest{SchemaVersion: 7, PartitionIDs: []int64{10}, CollectionTtlTimestamps: 120, EntityTtlPhysicalTime: 240, SerializedExprPlan: encoded}
		node := qviews.NewQueryNode(4)
		plan := ShardPlan{ShardID: qviews.ShardID{VChannel: "test", ReplicaID: 1}, Version: &viewpb.QueryViewVersion{QueryVersion: 3}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 60, TransformingTimetick: 50}, WorkNodes: []qviews.WorkNode{node}, plannedRetrieve: original}
		scans := []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 101, Percentile: &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{{Edges: []int64{1, 10}, CollectAfter: []bool{true}}}}}}
		var seen *viewpb.QueryOnViewRequest
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			seen = req
			return nil, viewerror.NewViewInvalidated("retired")
		}).Build()
		client := &legacyClient{shardClient: &shardViewQueryClient{queryServiceClient: &fakeViewQueryServiceClient{}}}
		result, err := client.Query(t.Context(), &LegacyQueryRequest{Plans: []ShardPlan{plan}, Req: &internalpb.RetrieveRequest{Aggregates: scans}, PercentileCandidates: true})
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		require.NotNil(t, seen)
		request := seen.GetLegacyReq()
		require.Equal(t, original.PartitionIDs, request.PartitionIDs)
		require.Equal(t, original.SchemaVersion, request.SchemaVersion)
		require.Equal(t, original.EntityTtlPhysicalTime, request.EntityTtlPhysicalTime)
		require.Equal(t, original.CollectionTtlTimestamps, request.CollectionTtlTimestamps)
		require.EqualValues(t, 50, request.MvccTimestamp)
		require.True(t, proto.Equal(plan.Mvcc, seen.Mvcc))
		var sent planpb.PlanNode
		require.NoError(t, proto.Unmarshal(request.SerializedExprPlan, &sent))
		require.True(t, proto.Equal(predicate, sent.GetQuery().Predicates))
		require.True(t, proto.Equal(scans[0], sent.GetQuery().Aggregates[0]))
		require.Equal(t, encoded, original.SerializedExprPlan)
	})
}

func TestPercentileRequestSizeMatchesWorkerPayload(t *testing.T) {
	original := &planpb.QueryPlanNode{
		Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 101}},
		Predicates: &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}},
		Limit:      1,
	}
	encoded, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: original}})
	require.NoError(t, err)
	plan := ShardPlan{
		ShardID:         qviews.ShardID{VChannel: "test", ReplicaID: 1},
		Version:         &viewpb.QueryViewVersion{QueryVersion: 3},
		Mvcc:            &viewpb.QueryPlanMVCC{GrowingTimetick: 16384, TransformingTimetick: 50},
		plannedRetrieve: &internalpb.RetrieveRequest{SerializedExprPlan: encoded, Aggregates: original.Aggregates, MvccTimestamp: 1, Limit: 1},
		Selections: []*viewpb.QueryPlanWorkNode{{
			Node:             &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}},
			SegmentSelection: &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{11, 12}},
		}},
	}
	var scans []*planpb.Aggregate
	var sizes []int
	for _, id := range []int64{101, 102} {
		target := &planpb.PercentileTarget{GroupKey: make([]byte, 128), Edges: []int64{-1, 2}, CollectAfter: []bool{true}}
		scan := &planpb.Aggregate{Op: planpb.AggregateOp_percentile, FieldId: id, Percentile: &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{target}}}
		scans = append(scans, scan)
		sizes = append(sizes, proto.Size(scan))
	}
	var sent *viewpb.QueryOnViewRequest
	service := &legacyServiceClient{queryOnView: func(_ context.Context, _ qviews.WorkNode, request *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		sent = request
		return nil, viewerror.NewViewInvalidated("retired")
	}}
	client := &legacyClient{shardClient: &shardViewQueryClient{queryServiceClient: service}}
	cfg := paramtable.Get()
	compression := &cfg.QueryNodeGrpcClientCfg.CompressionEnabled // shared grpc.client setting
	old := compression.GetValue()
	t.Cleanup(func() { require.NoError(t, cfg.Save(compression.Key, old)) })
	for _, tc := range []struct {
		node, other qviews.WorkNode
		send, recv  *paramtable.ParamItem
	}{
		{qviews.NewQueryNode(4), qviews.StreamingNode{PChannel: "p"}, &cfg.QueryNodeGrpcClientCfg.ClientMaxSendSize, &cfg.QueryNodeGrpcServerCfg.ServerMaxRecvSize},
		{qviews.StreamingNode{PChannel: "p"}, qviews.NewQueryNode(4), &cfg.StreamingNodeGrpcClientCfg.ClientMaxSendSize, &cfg.StreamingNodeGrpcServerCfg.ServerMaxRecvSize},
	} {
		t.Run(tc.node.String(), func(t *testing.T) {
			require.NoError(t, cfg.Save(compression.Key, "false"))
			plan.WorkNodes = []qviews.WorkNode{tc.node}
			req := &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{Aggregates: scans}, Plans: []ShardPlan{plan}, PercentileCandidates: true}
			_, err := client.Query(t.Context(), req)
			require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
			wire, err := proto.Marshal(sent)
			require.NoError(t, err)
			oldSend := tc.send.SwapTempValue(strconv.Itoa(len(wire)))
			oldRecv := tc.recv.SwapTempValue(strconv.Itoa(len(wire)))
			t.Cleanup(func() {
				tc.send.SwapTempValue(oldSend)
				tc.recv.SwapTempValue(oldRecv)
			})
			require.NoError(t, CheckPercentileRequestSize(req.Plans, sizes))

			// Only the second shard uses the worker with the smaller limit.
			first := plan
			first.ShardID.VChannel = "other"
			first.WorkNodes = []qviews.WorkNode{tc.other}
			tc.send.SwapTempValue(strconv.Itoa(len(wire) - 1))
			require.NoError(t, CheckPercentileRequestSize([]ShardPlan{first}, sizes))
			err = CheckPercentileRequestSize([]ShardPlan{first, plan}, sizes)
			require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
			require.ErrorContains(t, err, strconv.Itoa(len(wire)))

			// The same decoded request can fit the send limit after compression.
			require.NoError(t, cfg.Save(compression.Key, "true"))
			require.NoError(t, CheckPercentileRequestSize([]ShardPlan{first, plan}, sizes))

			// The receive limit still applies to the decoded size in both modes.
			tc.recv.SwapTempValue(strconv.Itoa(len(wire) - 1))
			require.ErrorIs(t, CheckPercentileRequestSize([]ShardPlan{first, plan}, sizes), merr.ErrServiceQuotaExceeded)
			tc.send.SwapTempValue(strconv.Itoa(len(wire)))
			require.NoError(t, cfg.Save(compression.Key, "false"))
			require.ErrorIs(t, CheckPercentileRequestSize([]ShardPlan{first, plan}, sizes), merr.ErrServiceQuotaExceeded)
		})
	}
}

func TestPercentileRetainedPlanWithNoWorkersReturnsEmptyCandidateState(t *testing.T) {
	plan := ShardPlan{
		ShardID: qviews.ShardID{VChannel: "test", ReplicaID: 1},
		Version: &viewpb.QueryViewVersion{QueryVersion: 3},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 60, TransformingTimetick: 50},
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64}}}
	scans := []*planpb.Aggregate{{
		Op:         planpb.AggregateOp_percentile,
		FieldId:    101,
		InputType:  schemapb.DataType_Int64,
		Percentile: &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{{Edges: []int64{1, 10}, CollectAfter: []bool{true}}}},
	}}
	service := &legacyServiceClient{}
	client := &legacyClient{shardClient: &shardViewQueryClient{queryServiceClient: service}}

	result, err := client.Query(t.Context(), &LegacyQueryRequest{
		Req:                  &internalpb.RetrieveRequest{Aggregates: scans},
		Schema:               schema,
		Plans:                []ShardPlan{plan},
		PercentileCandidates: true,
	})
	require.NoError(t, err)
	require.Zero(t, service.queryCallCount)
	require.Len(t, result.Results, 1)
	array := result.Results[0].GetFieldsData()[0].GetScalars().GetArrayData()
	require.Equal(t, schemapb.DataType_Int64, array.GetElementType())
	require.Len(t, array.GetData(), 1)
	require.Empty(t, array.GetData()[0].GetLongData().GetData())
}

func TestPercentileShardMergeAboveWorkerOutputLimit(t *testing.T) {
	id := qviews.ShardID{VChannel: "v", ReplicaID: 1}
	plans := []ShardPlan{{ShardID: id, Mvcc: &viewpb.QueryPlanMVCC{}}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "x", DataType: schemapb.DataType_Int64}}}
	request := &LegacyQueryRequest{Schema: schema, Req: &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 100, InputType: schemapb.DataType_Int64}}}}
	summary := []int64{2, 10, 2, 10, 1, 20, 1}
	source := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{shardTestPercentileField(summary)},
	}
	collector := newLegacyQueryCollector()
	collector.results[id.String()] = []*internalpb.RetrieveResults{source}
	one, err := collector.Reduce(t.Context(), request, plans)
	require.NoError(t, err)
	table := paramtable.Get()
	key := table.QuotaConfig.MaxOutputSize.Key
	old := table.QuotaConfig.MaxOutputSize.GetValue()
	t.Cleanup(func() { require.NoError(t, table.Save(key, old)) })
	limit := max(proto.Size(source), proto.Size(one[0]))
	require.NoError(t, table.Save(key, strconv.Itoa(limit)))
	collector.results[id.String()] = append(collector.results[id.String()], source)
	merged, err := collector.Reduce(t.Context(), request, plans)
	require.NoError(t, err)
	require.Len(t, merged, 1)
	require.Greater(t, proto.Size(merged[0]), limit)
	words := merged[0].GetFieldsData()[0].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData()
	require.Equal(t, slices.Concat(summary, summary), words)
}

func TestLegacySearchHitSource(t *testing.T) {
	setupTestReplicaRouting(t)
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	node := qviews.NewQueryNode(11)
	worker := &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		result := &internalpb.SearchResults{Status: merr.Success(), ResultData: &schemapb.SearchResultData{Ids: shardTestIDs(5), Scores: []float32{1}, Topks: []int64{1}}}
		if req.ExecutionOptions.GetReturnHitLocations() {
			result.HitLocations = &internalpb.SearchHitLocations{SegmentIds: []int64{42}, SegmentOffsets: []int64{8}}
		}
		return &viewpb.SearchOnViewResponse{LegacyResults: result}, nil
	}}
	client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 1}, &legacyPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: legacySearchPlan(shard, node)}}, worker, &legacyResolver{vchannels: []string{shard.VChannel}})
	defer client.Close()
	for _, enable := range []bool{true, false, true} {
		result, err := client.Legacy().Search(t.Context(), &LegacySearchRequest{ReturnHitLocations: enable, Req: &internalpb.SearchRequest{CollectionID: 100, ConsistencyLevel: commonpb.ConsistencyLevel_Bounded, Nq: 1, Topk: 1, MetricType: "IP"}})
		require.NoError(t, err)
		require.Len(t, result.Results, 1)
		if enable {
			require.NotNil(t, result.Hits)
			require.Equal(t, []uint32{0}, result.Results[0].GetHitLocations().GetSourceIndices())
		} else {
			require.Nil(t, result.Hits)
			require.Nil(t, result.Results[0].HitLocations)
		}
	}
}
