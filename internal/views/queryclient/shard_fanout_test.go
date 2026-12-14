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

func TestClientPlainSearchUsesBatchWhenStreamingDisabled(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: fanoutSearchPlan(shardA, queryNode),
			shardB.VChannel: fanoutSearchPlan(shardB, queryNode),
		}},
		&fanoutServiceClient{
			searchResults: map[string]*internalpb.SearchResults{
				shardA.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 101}},
				shardB.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 102}},
			},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&fanoutResolver{
			vchannels: []string{shardA.VChannel, shardB.VChannel},
		},
	)

	result, winning, err := client.searchBatch(context.Background(), &internalpb.SearchRequest{
		CollectionID:     collectionID,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
	})
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.ElementsMatch(t, []int64{101, 102}, []int64{
		result[0].GetBase().GetSourceID(),
		result[1].GetBase().GetSourceID(),
	})
	require.Len(t, winning, 2)
}

func TestOpenVchannelStreamsCancelsLateRegistration(t *testing.T) {
	primaryErr := errors.New("vchannel failed")
	failed := make(chan struct{})
	registered := make(chan struct{})
	_, _, err := openVchannelStreams(t.Context(), 2,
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
	_, _, err := openVchannelStreams(t.Context(), 1,
		func(_ context.Context, register func(context.CancelFunc), _ int) (int, *ShardPlan, error) {
			register(cancel)
			return 1, &ShardPlan{}, nil
		}, func(int) {})
	require.NoError(t, err)
	require.NoError(t, workerCtx.Err())
}

func TestStreamSetupCancelsBlockedVChannel(t *testing.T) {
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
					plans[shard.VChannel] = fanoutSearchPlan(shard, node)
				} else {
					plans[shard.VChannel] = fanoutQueryPlan(shard, node)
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
			service := &fanoutServiceClient{
				searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					return nil, open(ctx, req.GetShardId().GetVchannel())
				},
				queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
					return nil, open(ctx, req.GetShardId().GetVchannel())
				},
			}
			client := newFanoutTestClient(t, Config{MaxRetries: 1}, &fanoutPlanClient{plans: plans}, service, &fanoutResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}})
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
					_, _, err := client.searchStream(ctx, request, 32, nil)
					done <- err
				} else {
					_, _, err := client.queryStream(ctx, &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1}, nil, 32, nil)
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

func TestClientSearchReducesIteratorVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: fanoutSearchPlan(shardA, queryNode),
			shardB.VChannel: fanoutSearchPlan(shardB, queryNode),
		}},
		&fanoutServiceClient{searchResults: map[string]*internalpb.SearchResults{
			shardA.VChannel: newTestSearchChunk(3, []int64{1, 4}, []float32{0.9, 0.6}),
			shardB.VChannel: newTestSearchChunk(3, []int64{2, 3}, []float32{0.8, 0.7}),
		}},
		&fanoutResolver{
			vchannels: []string{shardA.VChannel, shardB.VChannel},
		},
	)

	result, winning, err := client.searchStream(context.Background(), &internalpb.SearchRequest{
		CollectionID:     collectionID,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             3,
		MetricType:       "IP",
		IsIterator:       true,
	}, 20, nil)
	require.NoError(t, err)
	require.NotNil(t, result[0])
	chunk, err := result[0].Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.9, 0.8}, chunk.GetResultData().GetScores())
	chunk, err = result[0].Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3}, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.7}, chunk.GetResultData().GetScores())
	chunk, err = result[0].Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{4}, chunk.GetResultData().GetIds().GetIntId().GetData())
	_, err = result[0].Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, result[0].Close())
	require.Len(t, winning, 2)
}

func TestClientPlainANNUsesStreamingWhenEnabled(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutSearchPlan(shardID, queryNode),
		}},
		&fanoutServiceClient{searchResults: map[string]*internalpb.SearchResults{
			shardID.VChannel: newTestSearchChunk(2, []int64{10, 20}, []float32{0.9, 0.8}),
		}},
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, _, err := client.searchStream(context.Background(), &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             2,
		MetricType:       "IP",
		SearchType:       internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER,
	}, 20, nil)
	require.NoError(t, err)
	require.NotNil(t, result[0])
	chunk, err := result[0].Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{10, 20}, chunk.GetResultData().GetIds().GetIntId().GetData())
	_, err = result[0].Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, result[0].Close())
}

func TestClientGroupedSearchStreamingSwitch(t *testing.T) {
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
			service := &fanoutServiceClient{searchResults: map[string]*internalpb.SearchResults{shard.VChannel: input}}
			service.searchOnViewStream = func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				streamCalls++
				chunks, err := searchreducestream.SplitSearchResult(proto.Clone(input).(*internalpb.SearchResults), int(req.GetStreamChunkBytes()))
				if err != nil {
					return nil, err
				}
				stream := &fakeSearchStream{ctx: ctx}
				for _, chunk := range chunks {
					stream.recv = append(stream.recv, fakeSearchStreamRecv{chunk: chunk})
				}
				return stream, nil
			}
			client := newFanoutTestClient(t, Config{MaxRetries: 1},
				&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: fanoutSearchPlan(shard, node)}},
				service, &fanoutResolver{vchannels: []string{shard.VChannel}},
			)
			request := &internalpb.SearchRequest{
				CollectionID: 100, ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
				Nq: 1, Topk: 2, GroupSize: 2, GroupByFieldIds: []int64{101}, MetricType: "IP",
			}
			if !enabled {
				rows, _, err := client.searchBatch(context.Background(), request)
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Zero(t, streamCalls)
				return
			}
			result, _, err := client.searchStream(context.Background(), request, 1, nil)
			require.NoError(t, err)
			require.Equal(t, 1, streamCalls)
			require.NotNil(t, result[0])
			defer result[0].Close()
			var ids, groups []int64
			for {
				chunk, err := result[0].Recv()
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

func TestClientIteratorSearchUsesBatchWhenStreamingDisabled(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	batchResult := newTestSearchChunk(1, []int64{10}, []float32{0.9})
	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutSearchPlan(shardID, queryNode),
		}},
		&fanoutServiceClient{
			searchResults: map[string]*internalpb.SearchResults{shardID.VChannel: batchResult},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, _, err := client.searchBatch(context.Background(), &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
		IsIterator:       true,
	})
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Same(t, batchResult, result[0])
}

func TestClientSearchUsesBatchForUnsupportedIterator(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	batchResult := newTestSearchChunk(1, []int64{10}, []float32{0.9})
	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutSearchPlan(shardID, queryNode),
		}},
		&fanoutServiceClient{
			searchResults: map[string]*internalpb.SearchResults{shardID.VChannel: batchResult},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, _, err := client.searchBatch(context.Background(), &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
		IsIterator:       true,
		GroupByFieldId:   100,
	})
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Same(t, batchResult, result[0])
}

func TestClientSearchReturnsUnconsumedStream(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	childStream := &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: errors.New("first receive failed")}}}
	openCount := 0

	client := newFanoutTestClient(t, Config{MaxRetries: 2},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutSearchPlan(shardID, queryNode),
		}},
		&fanoutServiceClient{
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				openCount++
				return childStream, nil
			},
		},
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, _, err := client.searchStream(context.Background(), &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
		IsIterator:       true,
	}, 32, nil)
	require.NoError(t, err)
	require.Equal(t, 1, openCount)
	require.Equal(t, 2, client.cfg.MaxRetries)
	require.NotNil(t, result[0])
	_, err = result[0].Recv()
	require.ErrorContains(t, err, "first receive failed")
	require.NoError(t, result[0].Close())
	require.Equal(t, 1, childStream.closeCount())
}

func TestClientQueryReturnsRawResults(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutQueryPlan(shardID, queryNode),
		}},
		&fanoutServiceClient{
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
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, winning, err := client.queryBatch(context.Background(), &internalpb.RetrieveRequest{
		CollectionID:     collectionID,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Limit:            1,
	}, nil, false)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Equal(t, int64(201), result[0].GetBase().GetSourceID())
	require.Len(t, winning, 1)
}

func TestClientQueryReducesIteratorVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: fanoutQueryPlan(shardA, queryNode),
			shardB.VChannel: fanoutQueryPlan(shardB, queryNode),
		}},
		&fanoutServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: newTestQueryChunk([]int64{1, 3}),
			shardB.VChannel: newTestQueryChunk([]int64{2, 4}),
		}},
		&fanoutResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)

	result, winning, err := client.queryStream(context.Background(), &internalpb.RetrieveRequest{
		CollectionID:     collectionID,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		IsIterator:       true,
		Limit:            3,
	}, nil, 32, nil)

	require.NoError(t, err)
	require.Len(t, winning, 2)
	first, err := result.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, first.GetIds().GetIntId().GetData())
	second, err := result.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, second.GetIds().GetIntId().GetData())
	chunk, err := result.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
}

func TestClientQueryReducesUnlimitedOrdinaryVChannelStreams(t *testing.T) {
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

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := fanoutQueryPlan(shard, queryNode)
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(input.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
			return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
		}},
		&fanoutServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: newTestQueryChunk([]int64{1, 3}),
			shardB.VChannel: newTestQueryChunk([]int64{2, 4}),
		}},
		&fanoutResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)

	stream, winning, err := client.queryStream(t.Context(), req, schema, 32, nil)
	require.NoError(t, err)
	require.NotNil(t, stream)
	defer stream.Close()

	require.Len(t, winning, 2)
	first, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, first.GetIds().GetIntId().GetData())
	second, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, second.GetIds().GetIntId().GetData())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)

	batch, _, err := client.queryBatch(t.Context(), req, schema, false)
	require.NoError(t, err)

	op := queryutil.NewSortAndCheckPKPageOperator(0, schema, typeutil.Unlimited, 0)
	want, err := op.Run(t.Context(), nil, batch)
	require.NoError(t, err)
	got, err := op.Run(t.Context(), nil, []*internalpb.RetrieveResults{first, second})
	require.NoError(t, err)
	require.True(t, proto.Equal(want[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)))
}

func TestClientElementFilterQueryStreamingParity(t *testing.T) {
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
			client := newFanoutTestClient(t, Config{MaxRetries: 1},
				&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
					shardA.VChannel: fanoutQueryPlan(shardA, qviews.NewQueryNode(11)),
					shardB.VChannel: fanoutQueryPlan(shardB, qviews.NewQueryNode(12)),
				}},
				&fanoutServiceClient{queryResults: map[string]*internalpb.RetrieveResults{shardA.VChannel: left, shardB.VChannel: right}},
				&fanoutResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
			)
			request := &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4, IsIterator: iterator, SerializedExprPlan: planBytes}
			var results []*internalpb.RetrieveResults
			if streaming {
				result, _, err := client.queryStream(context.Background(), request, schema, 1, nil)
				require.NoError(t, err)
				require.NotNil(t, result)
				for {
					chunk, err := result.Recv()
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					results = append(results, chunk)
				}
				require.NoError(t, result.Close())
			} else {
				results, _, err = client.queryBatch(context.Background(), request, schema, false)
				require.NoError(t, err)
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

func TestClientQueryReducesGroupedVChannelStreams(t *testing.T) {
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

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: fanoutQueryPlan(shardA, queryNode),
			shardB.VChannel: fanoutQueryPlan(shardB, queryNode),
		}},
		&fanoutServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: groupChunk([]int64{1, 2}, []int64{2, 3}),
			shardB.VChannel: groupChunk([]int64{1, 3}, []int64{5, 6}),
		}},
		&fanoutResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "count", DataType: schemapb.DataType_Int64},
	}}

	result, winning, err := client.queryStream(context.Background(), &internalpb.RetrieveRequest{
		CollectionID:    100,
		GroupByFieldIds: []int64{100},
		Aggregates: []*planpb.Aggregate{
			{Op: planpb.AggregateOp_count, FieldId: 101},
		},
	}, schema, 1<<20, nil)

	require.NoError(t, err)
	require.Len(t, winning, 2)
	chunk, err := result.Recv()
	require.NoError(t, err)
	groups := chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData()
	counts := chunk.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	actual := make(map[int64]int64, len(groups))
	for i, group := range groups {
		actual[group] = counts[i]
	}
	require.Equal(t, map[int64]int64{1: 7, 2: 3, 3: 6}, actual)
	_, err = result.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestClientQueryGlobalAggregateStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%v", empty), func(t *testing.T) {
			shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
			plan := fanoutQueryPlan(shard, qviews.NewQueryNode(11))
			if empty {
				plan = fanoutQueryPlanWithoutWorkNodes(shard)
			}
			payload := newTestQueryChunk([]int64{7})
			payload.Ids, payload.FieldsData = nil, payload.FieldsData[:1]
			payload.FieldsData[0].FieldId = 100
			payload.FieldsData[0].GetScalars().GetLongData().Data = []int64{7}
			service := &fanoutServiceClient{queryResults: map[string]*internalpb.RetrieveResults{shard.VChannel: payload}}
			client := newFanoutTestClient(t, Config{MaxRetries: 1},
				&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: plan}}, service,
				&fanoutResolver{vchannels: []string{shard.VChannel}})
			req := &internalpb.RetrieveRequest{
				CollectionID: 100, Limit: typeutil.Unlimited,
				Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 100}},
			}
			result, _, err := client.queryStream(t.Context(), req, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}, 1, nil)
			require.NoError(t, err)
			require.NotNil(t, result)
			defer result.Close()
			chunk, err := result.Recv()
			require.NoError(t, err)
			expected := int64(7)
			if empty {
				expected = 0
			}
			require.Equal(t, []int64{expected}, chunk.FieldsData[0].GetScalars().GetLongData().GetData())
			_, err = result.Recv()
			require.ErrorIs(t, err, io.EOF)
			require.Zero(t, service.queryCallCount)
		})
	}
}

func TestClientQueryOrderByStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	service := &fanoutServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
		shardA.VChannel: newTestQueryChunk([]int64{3, 1}),
		shardB.VChannel: newTestQueryChunk([]int64{4, 2}),
	}}
	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := fanoutQueryPlan(shard, qviews.NewQueryNode(11))
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(input.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
			return &viewpb.GetQueryPlanResponse{Plan: plan}, nil
		}},
		service,
		&fanoutResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)
	req := &internalpb.RetrieveRequest{
		CollectionID: 100, Limit: 2,
		OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: false}},
	}
	result, _, err := client.queryStream(t.Context(), req, nil, 1, nil)
	require.NoError(t, err)
	require.NotNil(t, result)
	t.Cleanup(func() { require.NoError(t, result.Close()) })
	var ids []int64
	for {
		chunk, err := result.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		ids = append(ids, chunk.GetIds().GetIntId().GetData()...)
	}
	require.Equal(t, []int64{4, 3, 2, 1}, ids)
	require.Zero(t, service.queryCallCount)
}

func TestClientQueryPreservesEmptyDownstreamSnapshot(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutQueryPlan(shardID, queryNode),
		}},
		&fanoutServiceClient{
			queryResults: map[string]*internalpb.RetrieveResults{
				shardID.VChannel: {Status: merr.Success(), CostAggregation: &internalpb.CostAggregation{}},
			},
		},
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, winning, err := client.queryBatch(context.Background(), &internalpb.RetrieveRequest{
		CollectionID:     collectionID,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	}, nil, false)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Empty(t, result[0].GetIds())
	require.EqualValues(t, 100, result[0].GetMvccTimestamp())
	require.Zero(t, result[0].GetFeatureBits())
	require.Len(t, winning, 1)
}

func TestClientQueryDoesNotDispatchWhenPlanHasNoWorkNodes(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	service := &fanoutServiceClient{
		queryResults: map[string]*internalpb.RetrieveResults{
			shardID.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 201}},
		},
	}

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutQueryPlanWithoutWorkNodes(shardID),
		}},
		service,
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, winning, err := client.queryBatch(context.Background(), &internalpb.RetrieveRequest{
		CollectionID:     collectionID,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	}, nil, false)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Empty(t, result[0].GetIds())
	require.EqualValues(t, 100, result[0].GetMvccTimestamp())
	require.Zero(t, result[0].GetFeatureBits())
	require.Len(t, winning, 1)
	require.Zero(t, service.queryCallCount)
}

func TestClientSearchReturnsStatusError(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := newFanoutTestClient(t, Config{MaxRetries: 1},
		&fanoutPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: fanoutSearchPlan(shardID, queryNode),
		}},
		&fanoutServiceClient{
			searchResults: map[string]*internalpb.SearchResults{
				shardID.VChannel: {Status: merr.Status(merr.WrapErrServiceInternalMsg("search failed"))},
			},
		},
		&fanoutResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	_, _, err := client.searchBatch(context.Background(), &internalpb.SearchRequest{
		CollectionID:     collectionID,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
	})
	require.Error(t, err)
}

type fanoutResolver struct {
	vchannels []string
}

func (r *fanoutResolver) ResolveVChannels(context.Context, int64) ([]string, error) {
	return r.vchannels, nil
}

type fanoutPlanClient struct {
	QueryPlanClient
	plans        map[string]*viewpb.QueryPlan
	getQueryPlan func(context.Context, qviews.ShardID, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
}

func (c *fanoutPlanClient) GetQueryPlan(ctx context.Context, shardID qviews.ShardID, request *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	if c.getQueryPlan != nil {
		return c.getQueryPlan(ctx, shardID, request)
	}
	return &viewpb.GetQueryPlanResponse{Plan: c.plans[shardID.VChannel]}, nil
}

func (c *fanoutPlanClient) GetMVCCTimestamp(context.Context, qviews.ShardID, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return &viewpb.GetMVCCTimestampResponse{}, nil
}

type fanoutServiceClient struct {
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

func (c *fanoutServiceClient) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	if c.searchOnView != nil {
		return c.searchOnView(ctx, node, req)
	}
	return &viewpb.SearchOnViewResponse{
		LegacyResults: c.searchResults[req.GetShardId().GetVchannel()],
	}, nil
}

func (c *fanoutServiceClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	if c.searchOnViewStream != nil {
		return c.searchOnViewStream(ctx, node, req)
	}
	return &fakeSearchStream{
		ctx:  ctx,
		recv: []fakeSearchStreamRecv{{chunk: c.searchResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

func (c *fanoutServiceClient) QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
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

func (c *fanoutServiceClient) QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	if c.queryOnViewStream != nil {
		return c.queryOnViewStream(ctx, node, req)
	}
	return &fakeQueryStream{
		ctx:  ctx,
		recv: []fakeQueryStreamRecv{{chunk: c.queryResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

func fanoutSearchPlan(shardID qviews.ShardID, node qviews.QueryNode) *viewpb.QueryPlan {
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

func fanoutQueryPlan(shardID qviews.ShardID, node qviews.QueryNode) *viewpb.QueryPlan {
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

func fanoutQueryPlanWithoutWorkNodes(shardID qviews.ShardID) *viewpb.QueryPlan {
	return &viewpb.QueryPlan{
		ShardId: shardID.IntoProto(),
		Version: &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90},
		Request: &viewpb.QueryPlan_LegacyRetrieveRequest{
			LegacyRetrieveRequest: &internalpb.RetrieveRequest{},
		},
	}
}

func TestRequeryUsesRetainedViewWithoutReplanning(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("requery preserves the exact parent plan, including failures", t, func() {
		node := qviews.NewQueryNode(9)
		plan := ShardPlan{ShardID: qviews.ShardID{VChannel: "p_1v0", ReplicaID: 2}, Version: &viewpb.QueryViewVersion{QueryVersion: 5}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}, WorkNodes: []qviews.WorkNode{node}}
		plan.walReplica = &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", WALReplicaID: 7}}
		selection := &viewpb.SegmentSelection{SegmentIds: []int64{777}, Mode: viewpb.SegmentSelection_Include}
		plan.Selections = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 9}}, SegmentSelection: selection}}
		service := &fakeViewQueryServiceClient{}
		client := &viewQueryClientImpl{shardClient: &shardViewQueryClient{queryServiceClient: service}}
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
		request := &internalpb.RetrieveRequest{SchemaVersion: 1, OutputFieldsId: []int64{101, 102}}
		result, err := client.queryRetainedPlans(t.Context(), request, nil, []ShardPlan{plan}, false)
		require.NoError(t, err)
		require.Len(t, result, 1)
		require.Equal(t, 1, calls)
		failure = viewerror.NewViewInvalidated("original view retired")
		_, err = client.queryRetainedPlans(t.Context(), request, nil, []ShardPlan{plan}, false)
		require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		require.Equal(t, 2, calls, "do not retry into another snapshot")
		failure = merr.WrapErrFieldNotFound(102, "not available during requery")
		_, err = client.queryRetainedPlans(t.Context(), request, nil, []ShardPlan{plan}, false)
		require.ErrorIs(t, err, failure)
		require.Equal(t, 3, calls, "field errors abort requery without replanning")
		require.Zero(t, request.MvccTimestamp, "dispatch must not mutate the shared request")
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
			seen = proto.CloneOf(req)
			return nil, viewerror.NewViewInvalidated("retired")
		}).Build()
		client := &viewQueryClientImpl{shardClient: &shardViewQueryClient{queryServiceClient: &fakeViewQueryServiceClient{}}}
		result, err := client.queryRetainedPlans(t.Context(), &internalpb.RetrieveRequest{Aggregates: scans}, nil, []ShardPlan{plan}, true)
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
	service := &fanoutServiceClient{}
	client := &viewQueryClientImpl{shardClient: &shardViewQueryClient{queryServiceClient: service}}

	result, err := client.queryRetainedPlans(t.Context(), &internalpb.RetrieveRequest{Aggregates: scans}, schema, []ShardPlan{plan}, true)
	require.NoError(t, err)
	require.Zero(t, service.queryCallCount)
	require.Len(t, result, 1)
	array := result[0].GetFieldsData()[0].GetScalars().GetArrayData()
	require.Equal(t, schemapb.DataType_Int64, array.GetElementType())
	require.Len(t, array.GetData(), 1)
	require.Empty(t, array.GetData()[0].GetLongData().GetData())
}

func TestPercentileShardMergeAboveWorkerOutputLimit(t *testing.T) {
	id := qviews.ShardID{VChannel: "v", ReplicaID: 1}
	plans := []ShardPlan{{ShardID: id, Mvcc: &viewpb.QueryPlanMVCC{}}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "x", DataType: schemapb.DataType_Int64}}}
	request := &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 100, InputType: schemapb.DataType_Int64}}}
	summary := []int64{2, 10, 2, 10, 1, 20, 1}
	source := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{shardTestPercentileField(summary)},
	}
	collector := newQueryCollector()
	collector.results[id] = []*internalpb.RetrieveResults{source}
	one, err := collector.Reduce(t.Context(), request, schema, plans)
	require.NoError(t, err)
	table := paramtable.Get()
	key := table.QuotaConfig.MaxOutputSize.Key
	old := table.QuotaConfig.MaxOutputSize.GetValue()
	t.Cleanup(func() { require.NoError(t, table.Save(key, old)) })
	limit := max(proto.Size(source), proto.Size(one[0]))
	require.NoError(t, table.Save(key, strconv.Itoa(limit)))
	collector.results[id] = append(collector.results[id], source)
	merged, err := collector.Reduce(t.Context(), request, schema, plans)
	require.NoError(t, err)
	require.Len(t, merged, 1)
	require.Greater(t, proto.Size(merged[0]), limit)
	words := merged[0].GetFieldsData()[0].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData()
	require.Equal(t, slices.Concat(summary, summary), words)
}

func newFanoutTestClient(t *testing.T, cfg Config, planner QueryPlanClient, service ViewQueryServiceClient, resolver *fanoutResolver) *viewQueryClientImpl {
	t.Helper()
	deps := testDependencies()
	deps.QueryPlanClient, deps.QueryServiceClient, deps.ShardResolver = planner, service, resolver
	client, err := newViewQueryClient(cfg, deps)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func TestStreamReducerFailureClosesOpenedShards(t *testing.T) {
	client := newFanoutTestClient(t, Config{}, &fanoutPlanClient{}, &fanoutServiceClient{}, &fanoutResolver{vchannels: []string{"p_1v0"}})
	// Cleanup errors must not mask the failure that aborted reducer setup.
	search := &fakeSearchStream{closeErr: context.Canceled}
	query := &fakeQueryStream{closeErr: context.Canceled}
	defer mockey.Mock((*shardViewQueryClient).SearchStreams).Return([]searchreducestream.ReduceStream{search}, &ShardPlan{}, nil).Build().UnPatch()
	defer mockey.Mock((*shardViewQueryClient).QueryStream).Return(query, &ShardPlan{}, nil).Build().UnPatch()
	defer mockey.Mock(searchreducestream.NewReduceStream).Return(nil, merr.ErrParameterInvalid).Build().UnPatch()
	defer mockey.Mock(queryreducestream.NewReduceStream).Return(nil, merr.ErrParameterInvalid).Build().UnPatch()

	_, plans, err := client.searchStream(t.Context(), newTestSearchRequest(1), 128, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, plans)
	require.Equal(t, 1, search.closeCount())

	_, plans, err = client.queryStream(t.Context(), &internalpb.RetrieveRequest{}, nil, 128, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, plans)
	require.Equal(t, 1, query.closeCount())
}

func TestPercentileRescanValidatesAllPlansBeforeDispatch(t *testing.T) {
	service := &fanoutServiceClient{}
	client := newFanoutTestClient(t, Config{}, &fanoutPlanClient{}, service, &fanoutResolver{})
	payload, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}})
	require.NoError(t, err)
	first := ShardPlan{WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(1)}, plannedRetrieve: &internalpb.RetrieveRequest{SerializedExprPlan: payload}}
	for _, invalid := range []*internalpb.RetrieveRequest{nil, {SerializedExprPlan: []byte{0xff}}} {
		second := ShardPlan{WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(2)}, plannedRetrieve: invalid}
		rows, err := client.queryRetainedPlans(t.Context(), &internalpb.RetrieveRequest{}, nil, []ShardPlan{first, second}, true)
		require.Error(t, err)
		require.Nil(t, rows)
		require.Zero(t, service.queryCallCount)
	}
}
