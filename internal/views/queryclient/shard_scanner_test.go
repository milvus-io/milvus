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
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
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

func TestShardScannerPlainSearchUsesBatchWhenStreamingDisabled(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: scanSearchPlan(shardA, queryNode),
			shardB.VChannel: scanSearchPlan(shardB, queryNode),
		}},
		&scanServiceClient{
			searchResults: map[string]*internalpb.SearchResults{
				shardA.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 101}},
				shardB.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 102}},
			},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&scanResolver{
			vchannels: []string{shardA.VChannel, shardB.VChannel},
		},
	)

	result, err := client.scanSearch(context.Background(), &searchScanRequest{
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
		func(setupCtx context.Context, register func(context.CancelFunc), i int) (int, *frame.ShardPlan, error) {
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
		func(_ context.Context, register func(context.CancelFunc), _ int) (int, *frame.ShardPlan, error) {
			register(cancel)
			return 1, &frame.ShardPlan{}, nil
		}, func(int) {})
	require.NoError(t, err)
	require.NoError(t, workerCtx.Err())
}

func TestShardScannerStreamSetupCancelsBlockedVChannel(t *testing.T) {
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
					plans[shard.VChannel] = scanSearchPlan(shard, node)
				} else {
					plans[shard.VChannel] = scanQueryPlan(shard, node)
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
			service := &scanServiceClient{
				searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
					return nil, open(ctx, req.GetShardId().GetVchannel())
				},
				queryOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
					return nil, open(ctx, req.GetShardId().GetVchannel())
				},
			}
			client := newShardScanner(ViewQueryClientConfig{MaxRetries: 1}, &scanPlanClient{plans: plans}, service, &scanResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}})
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
					_, err := client.scanSearch(ctx, &searchScanRequest{Req: request, AllowStreaming: true, ReduceStreamChunkBytes: 32})
					done <- err
				} else {
					_, err := client.scanQuery(ctx, &queryScanRequest{Req: &internalpb.RetrieveRequest{CollectionID: 100, Limit: 1}, AllowStreaming: true, ReduceStreamChunkBytes: 32})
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

func TestShardScannerStreamPreflightErrors(t *testing.T) {
	resolver := &scanResolver{err: merr.ErrCollectionNotFound}
	scanner := newShardScanner(ViewQueryClientConfig{}, nil, nil, resolver)
	binding := &frame.ReadBinding{}
	search := frame.CompiledSearchPlan{Request: newTestSearchRequest(1), Binding: binding}
	_, err := scanner.SearchStream(t.Context(), search, nil)
	require.ErrorIs(t, err, resolver.err)
	_, err = scanner.QueryStream(t.Context(), frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{}, Binding: binding}, nil)
	require.ErrorIs(t, err, resolver.err)

	resolver.err = nil
	search.Request.IsAdvanced = true
	_, err = scanner.SearchStream(t.Context(), search, nil)
	require.ErrorContains(t, err, "no sub-requests")
	_, err = newShardSearchCollector().Reduce(t.Context(), search.Request, []frame.ShardPlan{{}})
	require.ErrorContains(t, err, "no sub-requests")
}

func TestShardScannerClosesOpenedStreamsOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name       string
		channels   []string
		chunkBytes int
		want       error
	}{
		{"sibling failed to open", []string{"ok", "failed"}, 1024, merr.ErrCollectionNotFound},
		{"final reducer rejected the chunk size", []string{"ok"}, 0, merr.ErrServiceInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scanner := newShardScanner(ViewQueryClientConfig{}, nil, nil, &scanResolver{vchannels: tc.channels})
			// A secondary close error must not replace the original setup failure.
			search := &fakeSearchStream{closeErr: merr.ErrServiceUnavailable}
			query := &fakeQueryStream{closeErr: merr.ErrServiceUnavailable}
			defer mockey.Mock((*shardViewQueryClient).SearchStreams).To(func(_ context.Context, req *shardSearchRequest, _ int) ([]searchreducestream.ReduceStream, *frame.ShardPlan, error) {
				if req.VChannel == "failed" {
					return nil, nil, merr.ErrCollectionNotFound
				}
				return []searchreducestream.ReduceStream{search}, &frame.ShardPlan{}, nil
			}).Build().UnPatch()
			defer mockey.Mock((*shardViewQueryClient).QueryStream).To(func(_ context.Context, req *shardQueryRequest, _ int) (queryreducestream.ReduceStream, *frame.ShardPlan, error) {
				if req.VChannel == "failed" {
					return nil, nil, merr.ErrCollectionNotFound
				}
				return query, &frame.ShardPlan{}, nil
			}).Build().UnPatch()
			_, err := scanner.SearchStream(t.Context(), frame.CompiledSearchPlan{
				Request: newTestSearchRequest(1), Binding: &frame.ReadBinding{}, ReduceStreamChunkBytes: tc.chunkBytes,
			}, nil)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 1, search.closeCount())
			_, err = scanner.QueryStream(t.Context(), frame.CompiledQueryPlan{
				Request: &internalpb.RetrieveRequest{Limit: 1}, Binding: &frame.ReadBinding{}, ReduceStreamChunkBytes: tc.chunkBytes,
			}, nil)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 1, query.closeCount())
		})
	}
}

func TestShardScannerSearchReducesIteratorVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: scanSearchPlan(shardA, queryNode),
			shardB.VChannel: scanSearchPlan(shardB, queryNode),
		}},
		&scanServiceClient{searchResults: map[string]*internalpb.SearchResults{
			shardA.VChannel: newTestSearchChunk(3, []int64{1, 4}, []float32{0.9, 0.6}),
			shardB.VChannel: newTestSearchChunk(3, []int64{2, 3}, []float32{0.8, 0.7}),
		}},
		&scanResolver{
			vchannels: []string{shardA.VChannel, shardB.VChannel},
		},
	)

	result, err := client.scanSearch(context.Background(), &searchScanRequest{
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

func TestShardScannerPlainANNUsesStreamingWhenEnabled(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanSearchPlan(shardID, queryNode),
		}},
		&scanServiceClient{searchResults: map[string]*internalpb.SearchResults{
			shardID.VChannel: newTestSearchChunk(2, []int64{10, 20}, []float32{0.9, 0.8}),
		}},
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.scanSearch(context.Background(), &searchScanRequest{AllowStreaming: true, ReduceStreamChunkBytes: 20, Req: &internalpb.SearchRequest{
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

func TestShardScannerGroupedSearchStreamingSwitch(t *testing.T) {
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
			service := &scanServiceClient{searchResults: map[string]*internalpb.SearchResults{shard.VChannel: input}}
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
			client := newShardScanner(
				ViewQueryClientConfig{MaxRetries: 1},
				&scanPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: scanSearchPlan(shard, node)}},
				service, &scanResolver{vchannels: []string{shard.VChannel}},
			)
			result, err := client.scanSearch(context.Background(), &searchScanRequest{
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

func TestShardScannerIteratorSearchUsesBatchWhenStreamingDisabled(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	batchResult := newTestSearchChunk(1, []int64{10}, []float32{0.9})
	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanSearchPlan(shardID, queryNode),
		}},
		&scanServiceClient{
			searchResults: map[string]*internalpb.SearchResults{shardID.VChannel: batchResult},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.scanSearch(context.Background(), &searchScanRequest{Req: &internalpb.SearchRequest{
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

func TestShardScannerSearchUsesBatchForUnsupportedIterator(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	batchResult := newTestSearchChunk(1, []int64{10}, []float32{0.9})
	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanSearchPlan(shardID, queryNode),
		}},
		&scanServiceClient{
			searchResults: map[string]*internalpb.SearchResults{shardID.VChannel: batchResult},
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				return nil, errors.New("stream path should not be used")
			},
		},
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.scanSearch(context.Background(), &searchScanRequest{Req: &internalpb.SearchRequest{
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

func TestShardScannerSearchReturnsUnconsumedStream(t *testing.T) {
	setupTestReplicaRouting(t)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)
	childStream := &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: errors.New("first receive failed")}}}
	openCount := 0

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 2},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanSearchPlan(shardID, queryNode),
		}},
		&scanServiceClient{
			searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
				openCount++
				return childStream, nil
			},
		},
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.scanSearch(context.Background(), &searchScanRequest{AllowStreaming: true, ReduceStreamChunkBytes: 32, Req: &internalpb.SearchRequest{
		CollectionID:     100,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		Nq:               1,
		Topk:             1,
		MetricType:       "IP",
		IsIterator:       true,
	}})
	require.NoError(t, err)
	require.Equal(t, 1, openCount)
	require.Equal(t, 2, client.MaxRetries())
	require.NotNil(t, result.Stream)
	_, err = result.Stream.Recv()
	require.ErrorContains(t, err, "first receive failed")
	require.NoError(t, result.Stream.Close())
	require.Equal(t, 1, childStream.closeCount())
}

func TestShardScannerQueryReturnsRawResults(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanQueryPlan(shardID, queryNode),
		}},
		&scanServiceClient{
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
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.scanQuery(context.Background(), &queryScanRequest{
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

func TestShardScannerQueryReducesIteratorVChannelStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	queryNode := qviews.NewQueryNode(11)

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: scanQueryPlan(shardA, queryNode),
			shardB.VChannel: scanQueryPlan(shardB, queryNode),
		}},
		&scanServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: newTestQueryChunk([]int64{1, 3}),
			shardB.VChannel: newTestQueryChunk([]int64{2, 4}),
		}},
		&scanResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)

	result, err := client.scanQuery(context.Background(), &queryScanRequest{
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
	require.Equal(t, []int64{3, 4}, second.GetIds().GetIntId().GetData())
	chunk, err := result.Stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
}

func TestShardScannerQueryReducesUnlimitedOrdinaryVChannelStreams(t *testing.T) {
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

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := scanQueryPlan(shard, queryNode)
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(input.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		&scanServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: newTestQueryChunk([]int64{1, 3}),
			shardB.VChannel: newTestQueryChunk([]int64{2, 4}),
		}},
		&scanResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)

	request := &queryScanRequest{Req: req, Schema: schema, AllowStreaming: true, ReduceStreamChunkBytes: 32}
	result, err := client.scanQuery(t.Context(), request)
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
	batch, err := client.scanQuery(t.Context(), request)
	require.NoError(t, err)
	require.Nil(t, batch.Stream)
	op := queryutil.NewSortAndCheckPKPageOperator(0, schema, typeutil.Unlimited, 0)
	want, err := op.Run(t.Context(), nil, batch.Results)
	require.NoError(t, err)
	got, err := op.Run(t.Context(), nil, []*internalpb.RetrieveResults{first, second})
	require.NoError(t, err)
	require.True(t, proto.Equal(want[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)))
}

func TestShardScannerElementFilterQueryStreamingParity(t *testing.T) {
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
			client := newShardScanner(
				ViewQueryClientConfig{MaxRetries: 1},
				&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
					shardA.VChannel: scanQueryPlan(shardA, qviews.NewQueryNode(11)),
					shardB.VChannel: scanQueryPlan(shardB, qviews.NewQueryNode(12)),
				}},
				&scanServiceClient{queryResults: map[string]*internalpb.RetrieveResults{shardA.VChannel: left, shardB.VChannel: right}},
				&scanResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
			)
			request := &internalpb.RetrieveRequest{CollectionID: 100, Limit: 4, IsIterator: iterator, SerializedExprPlan: planBytes}
			result, err := client.scanQuery(context.Background(), &queryScanRequest{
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

func TestShardScannerQueryReducesGroupedVChannelStreams(t *testing.T) {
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

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardA.VChannel: scanQueryPlan(shardA, queryNode),
			shardB.VChannel: scanQueryPlan(shardB, queryNode),
		}},
		&scanServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
			shardA.VChannel: groupChunk([]int64{1, 2}, []int64{2, 3}),
			shardB.VChannel: groupChunk([]int64{1, 3}, []int64{5, 6}),
		}},
		&scanResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "count", DataType: schemapb.DataType_Int64},
	}}

	result, err := client.scanQuery(context.Background(), &queryScanRequest{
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

func TestShardScannerQueryGlobalAggregateStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%v", empty), func(t *testing.T) {
			shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
			plan := scanQueryPlan(shard, qviews.NewQueryNode(11))
			if empty {
				plan = scanQueryPlanWithoutWorkNodes(shard)
			}
			payload := newTestQueryChunk([]int64{7})
			payload.Ids, payload.FieldsData = nil, payload.FieldsData[:1]
			payload.FieldsData[0].FieldId = 100
			payload.FieldsData[0].GetScalars().GetLongData().Data = []int64{7}
			service := &scanServiceClient{queryResults: map[string]*internalpb.RetrieveResults{shard.VChannel: payload}}
			client := newShardScanner(ViewQueryClientConfig{MaxRetries: 1},
				&scanPlanClient{plans: map[string]*viewpb.QueryPlan{shard.VChannel: plan}}, service,
				&scanResolver{vchannels: []string{shard.VChannel}})
			req := &internalpb.RetrieveRequest{
				CollectionID: 100, Limit: typeutil.Unlimited,
				Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 100}},
			}
			result, err := client.scanQuery(t.Context(), &queryScanRequest{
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

func TestShardScannerQueryOrderByStreams(t *testing.T) {
	setupTestReplicaRouting(t)
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
	service := &scanServiceClient{queryResults: map[string]*internalpb.RetrieveResults{
		shardA.VChannel: newTestQueryChunk([]int64{3, 1}),
		shardB.VChannel: newTestQueryChunk([]int64{4, 2}),
	}}
	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{getQueryPlan: func(_ context.Context, shard qviews.ShardID, input *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plan := scanQueryPlan(shard, qviews.NewQueryNode(11))
			plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.Clone(input.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}},
		service,
		&scanResolver{vchannels: []string{shardA.VChannel, shardB.VChannel}},
	)
	req := &internalpb.RetrieveRequest{
		CollectionID: 100, Limit: 2,
		OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: false}},
	}
	result, err := client.scanQuery(t.Context(), &queryScanRequest{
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

func TestShardScannerQueryPreservesEmptyDownstreamSnapshot(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanQueryPlan(shardID, queryNode),
		}},
		&scanServiceClient{
			queryResults: map[string]*internalpb.RetrieveResults{
				shardID.VChannel: {Status: merr.Success(), CostAggregation: &internalpb.CostAggregation{}},
			},
		},
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.scanQuery(context.Background(), &queryScanRequest{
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

func TestShardScannerQueryDoesNotDispatchWhenPlanHasNoWorkNodes(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	service := &scanServiceClient{
		queryResults: map[string]*internalpb.RetrieveResults{
			shardID.VChannel: {Status: merr.Success(), Base: &commonpb.MsgBase{SourceID: 201}},
		},
	}

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanQueryPlanWithoutWorkNodes(shardID),
		}},
		service,
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	result, err := client.scanQuery(context.Background(), &queryScanRequest{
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

func TestShardScannerSearchReturnsStatusError(t *testing.T) {
	setupTestReplicaRouting(t)
	collectionID := int64(100)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	queryNode := qviews.NewQueryNode(11)

	client := newShardScanner(
		ViewQueryClientConfig{MaxRetries: 1},
		&scanPlanClient{plans: map[string]*viewpb.QueryPlan{
			shardID.VChannel: scanSearchPlan(shardID, queryNode),
		}},
		&scanServiceClient{
			searchResults: map[string]*internalpb.SearchResults{
				shardID.VChannel: {Status: merr.Status(merr.WrapErrServiceInternalMsg("search failed"))},
			},
		},
		&scanResolver{
			vchannels: []string{shardID.VChannel},
		},
	)

	_, err := client.scanSearch(context.Background(), &searchScanRequest{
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

type scanResolver struct {
	vchannels []string
	err       error
}

func (r *scanResolver) ResolveVChannels(context.Context, int64) ([]string, error) {
	return r.vchannels, r.err
}

type scanPlanClient struct {
	QueryPlanClient
	plans        map[string]*viewpb.QueryPlan
	getQueryPlan func(context.Context, qviews.ShardID, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
}

func (c *scanPlanClient) GetQueryPlan(ctx context.Context, shardID qviews.ShardID, request *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	if c.getQueryPlan != nil {
		return c.getQueryPlan(ctx, shardID, request)
	}
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: c.plans[shardID.VChannel]}}, nil
}

func (c *scanPlanClient) GetMVCCTimestamp(context.Context, qviews.ShardID, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return &viewpb.GetMVCCTimestampResponse{}, nil
}

type scanServiceClient struct {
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

func (c *scanServiceClient) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	if c.searchOnView != nil {
		return c.searchOnView(ctx, node, req)
	}
	return &viewpb.SearchOnViewResponse{
		LegacyResults: c.searchResults[req.GetShardId().GetVchannel()],
	}, nil
}

func (c *scanServiceClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	if c.searchOnViewStream != nil {
		return c.searchOnViewStream(ctx, node, req)
	}
	return &fakeSearchStream{
		ctx:  ctx,
		recv: []fakeSearchStreamRecv{{chunk: c.searchResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

func (c *scanServiceClient) QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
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

func (c *scanServiceClient) QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	if c.queryOnViewStream != nil {
		return c.queryOnViewStream(ctx, node, req)
	}
	return &fakeQueryStream{
		ctx:  ctx,
		recv: []fakeQueryStreamRecv{{chunk: c.queryResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

func scanSearchPlan(shardID qviews.ShardID, node qviews.QueryNode) *viewpb.QueryPlan {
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

func scanQueryPlan(shardID qviews.ShardID, node qviews.QueryNode) *viewpb.QueryPlan {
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

func scanQueryPlanWithoutWorkNodes(shardID qviews.ShardID) *viewpb.QueryPlan {
	return &viewpb.QueryPlan{
		ShardId: shardID.IntoProto(),
		Version: &viewpb.QueryViewVersion{QueryVersion: 1},
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90},
		Request: &viewpb.QueryPlan_LegacyRetrieveRequest{
			LegacyRetrieveRequest: &internalpb.RetrieveRequest{},
		},
	}
}

func TestShardScannerRequeryUsesRetainedViewWithoutReplanning(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("requery preserves the exact parent plan, including failures", t, func() {
		node := qviews.NewQueryNode(9)
		plan := frame.ShardPlan{ShardID: qviews.ShardID{VChannel: "p_1v0", ReplicaID: 2}, Version: &viewpb.QueryViewVersion{QueryVersion: 5}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}, WorkNodes: []qviews.WorkNode{node}}
		plan.WALReplica = &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", WALReplicaID: 7}}
		selection := &viewpb.SegmentSelection{SegmentIds: []int64{777}, Mode: viewpb.SegmentSelection_Include}
		plan.Selections = []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 9}}, SegmentSelection: selection}}
		service := &fakeViewQueryServiceClient{}
		client := &shardScanner{shardClient: &shardViewQueryClient{queryServiceClient: service}}
		var failure error
		calls := 0
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, selected qviews.WorkNode, request *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			calls++
			require.Equal(t, plan.WALReplica, contextutil.QueryWALReplica(ctx))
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
		request := frame.RetainedScanRequest{Binding: &frame.ReadBinding{}, Purpose: frame.QueryRetained, Req: &internalpb.RetrieveRequest{SchemaVersion: 1, OutputFieldsId: []int64{101, 102}}, Plans: []frame.ShardPlan{plan}}
		result, err := client.ScanRetained(t.Context(), request)
		require.NoError(t, err)
		require.Len(t, result.Plans, 1)
		require.Equal(t, 1, calls)
		failure = viewerror.NewViewInvalidated("original view retired")
		_, err = client.ScanRetained(t.Context(), request)
		require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		require.Equal(t, 2, calls, "do not retry into another snapshot")
		failure = merr.WrapErrFieldNotFound(102, "not available during requery")
		_, err = client.ScanRetained(t.Context(), request)
		require.ErrorIs(t, err, failure)
		require.Equal(t, 3, calls, "field errors abort requery without replanning")
		failure = nil
		request.Req.CollectQueryReadUsage = true
		result, err = client.ScanRetained(t.Context(), request)
		require.ErrorContains(t, err, "did not report read usage")
		require.Nil(t, result)
		require.Equal(t, 4, calls, "an unmetered empty response must not trigger replanning")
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
		plan := frame.ShardPlan{ShardID: qviews.ShardID{VChannel: "test", ReplicaID: 1}, Version: &viewpb.QueryViewVersion{QueryVersion: 3}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 60, TransformingTimetick: 50}, WorkNodes: []qviews.WorkNode{node}, PlannedRetrieve: original}
		scans := []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 101, Percentile: &planpb.PercentileScan{Targets: []*planpb.PercentileTarget{{Edges: []int64{1, 10}, CollectAfter: []bool{true}}}}}}
		var seen *viewpb.QueryOnViewRequest
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			seen = proto.CloneOf(req)
			return nil, viewerror.NewViewInvalidated("retired")
		}).Build()
		client := &shardScanner{shardClient: &shardViewQueryClient{queryServiceClient: &fakeViewQueryServiceClient{}}}
		result, err := client.ScanRetained(t.Context(), frame.RetainedScanRequest{
			Binding: &frame.ReadBinding{}, Purpose: frame.QueryPercentile, Plans: []frame.ShardPlan{plan},
			Req: &internalpb.RetrieveRequest{Aggregates: scans, CollectQueryReadUsage: true}, PercentileCandidates: true,
		})
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		require.NotNil(t, seen)
		request := seen.GetLegacyReq()
		require.True(t, request.GetCollectQueryReadUsage())
		require.False(t, original.GetCollectQueryReadUsage())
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

func TestPercentileRetainedPlanValidationBeforeDispatch(t *testing.T) {
	payload, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}})
	require.NoError(t, err)
	work := []qviews.WorkNode{qviews.NewQueryNode(4)}
	valid := frame.ShardPlan{WorkNodes: work, PlannedRetrieve: &internalpb.RetrieveRequest{SerializedExprPlan: payload}}
	for _, tc := range []struct {
		name    string
		request *internalpb.RetrieveRequest
		reason  string
	}{
		{"missing", nil, "missing planned percentile request"},
		{"missing query", &internalpb.RetrieveRequest{}, "missing query in retained percentile plan"},
		{"corrupt", &internalpb.RetrieveRequest{SerializedExprPlan: []byte{0xff}}, "decode retained percentile plan"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := &scanServiceClient{}
			client := &shardScanner{shardClient: &shardViewQueryClient{queryServiceClient: service}}
			result, err := client.ScanRetained(t.Context(), frame.RetainedScanRequest{
				Binding: &frame.ReadBinding{}, Purpose: frame.QueryPercentile,
				Req:                  &internalpb.RetrieveRequest{},
				Plans:                []frame.ShardPlan{valid, {WorkNodes: work, PlannedRetrieve: tc.request}},
				PercentileCandidates: true,
			})
			require.ErrorContains(t, err, tc.reason)
			require.Nil(t, result)
			require.Zero(t, service.queryCallCount, "no shard may start when a retained plan is invalid")
		})
	}
}

func TestPercentileRetainedPlanWithNoWorkersReturnsEmptyCandidateState(t *testing.T) {
	plan := frame.ShardPlan{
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
	service := &scanServiceClient{}
	client := &shardScanner{shardClient: &shardViewQueryClient{queryServiceClient: service}}

	result, err := client.ScanRetained(t.Context(), frame.RetainedScanRequest{
		Binding: &frame.ReadBinding{ReadSchema: schema}, Purpose: frame.QueryPercentile,
		Req:                  &internalpb.RetrieveRequest{Aggregates: scans},
		Plans:                []frame.ShardPlan{plan},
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
	plans := []frame.ShardPlan{{ShardID: id, Mvcc: &viewpb.QueryPlanMVCC{}}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "x", DataType: schemapb.DataType_Int64}}}
	request := &queryScanRequest{Schema: schema, Req: &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_percentile, FieldId: 100, InputType: schemapb.DataType_Int64}}}}
	summary := []int64{2, 10, 2, 10, 1, 20, 1}
	source := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{shardTestPercentileField(summary)},
	}
	collector := newShardQueryCollector()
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
