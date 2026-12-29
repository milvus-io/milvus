package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func TestCompositeViewQueryServiceClientDispatchesByWorkNode(t *testing.T) {
	snStream := &fakeSearchStream{}
	qnStream := &fakeSearchStream{}
	snQueryStream := &fakeQueryStream{}
	qnQueryStream := &fakeQueryStream{}
	snClient := &fakeStreamingNodeViewQueryServiceClient{
		searchResp:   &viewpb.SearchOnViewResponse{},
		searchStream: snStream,
		queryStream:  snQueryStream,
	}
	qnClient := &fakeQueryNodeViewQueryServiceClient{
		queryResp:    &viewpb.QueryOnViewResponse{},
		searchStream: qnStream,
		queryStream:  qnQueryStream,
	}
	client := NewCompositeViewQueryServiceClient(snClient, qnClient)

	searchResp, err := client.SearchOnView(context.Background(), targetNode(qviews.StreamingNode{PChannel: "p0"}, nil), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, snClient.searchResp, searchResp)
	require.Equal(t, types.PChannelInfo{Name: "p0"}, snClient.pchannel)

	queryResp, err := client.QueryOnView(context.Background(), qviews.NewQueryNode(11), &viewpb.QueryOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, qnClient.queryResp, queryResp)
	require.Equal(t, int64(11), qnClient.nodeID)

	stream, err := client.SearchOnViewStream(context.Background(), targetNode(qviews.StreamingNode{PChannel: "p1"}, nil), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, snStream, stream)
	require.Equal(t, types.PChannelInfo{Name: "p1"}, snClient.pchannel)

	stream, err = client.SearchOnViewStream(context.Background(), qviews.NewQueryNode(12), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, qnStream, stream)
	require.Equal(t, int64(12), qnClient.nodeID)

	queryStream, err := client.QueryOnViewStream(context.Background(), targetNode(qviews.StreamingNode{PChannel: "p2"}, nil), &viewpb.QueryOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, snQueryStream, queryStream)
	require.Equal(t, types.PChannelInfo{Name: "p2"}, snClient.pchannel)

	queryStream, err = client.QueryOnViewStream(context.Background(), qviews.NewQueryNode(13), &viewpb.QueryOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, qnQueryStream, queryStream)
	require.Equal(t, int64(13), qnClient.nodeID)

	_, err = client.SearchOnView(t.Context(), qviews.NewQueryNode(14), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	_, err = client.QueryOnView(t.Context(), snTestTarget(nil), &viewpb.QueryOnViewRequest{})
	require.NoError(t, err)

	// A raw logical SN carries no per-call WAL binding.
	unbound := qviews.StreamingNode{PChannel: "p0"}
	_, err = client.SearchOnView(t.Context(), unbound, &viewpb.SearchOnViewRequest{})
	require.Error(t, err)
	_, err = client.SearchOnViewStream(t.Context(), unbound, &viewpb.SearchOnViewRequest{})
	require.Error(t, err)
	_, err = client.QueryOnView(t.Context(), unbound, &viewpb.QueryOnViewRequest{})
	require.Error(t, err)
	_, err = client.QueryOnViewStream(t.Context(), unbound, &viewpb.QueryOnViewRequest{})
	require.Error(t, err)
}

type fakeStreamingNodeViewQueryServiceClient struct {
	StreamingNodeViewQueryServiceClient
	pchannel     types.PChannelInfo
	searchResp   *viewpb.SearchOnViewResponse
	searchStream searchreducestream.ReduceStream
	queryStream  queryreducestream.ReduceStream
}

func (f *fakeStreamingNodeViewQueryServiceClient) SearchOnView(_ context.Context, target *WALTarget, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	f.pchannel = types.PChannelInfo{Name: target.PChannel}
	return f.searchResp, nil
}

func (f *fakeStreamingNodeViewQueryServiceClient) SearchOnViewStream(_ context.Context, target *WALTarget, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	f.pchannel = types.PChannelInfo{Name: target.PChannel}
	return f.searchStream, nil
}

func (f *fakeStreamingNodeViewQueryServiceClient) QueryOnView(context.Context, *WALTarget, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return &viewpb.QueryOnViewResponse{}, nil
}

func (f *fakeStreamingNodeViewQueryServiceClient) QueryOnViewStream(_ context.Context, target *WALTarget, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	f.pchannel = types.PChannelInfo{Name: target.PChannel}
	return f.queryStream, nil
}

type fakeQueryNodeViewQueryServiceClient struct {
	QueryNodeViewQueryServiceClient
	nodeID       int64
	queryResp    *viewpb.QueryOnViewResponse
	searchStream searchreducestream.ReduceStream
	queryStream  queryreducestream.ReduceStream
}

func (f *fakeQueryNodeViewQueryServiceClient) SearchOnView(context.Context, int64, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return &viewpb.SearchOnViewResponse{}, nil
}

func (f *fakeQueryNodeViewQueryServiceClient) SearchOnViewStream(_ context.Context, nodeID int64, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	f.nodeID = nodeID
	return f.searchStream, nil
}

func (f *fakeQueryNodeViewQueryServiceClient) QueryOnView(_ context.Context, nodeID int64, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	f.nodeID = nodeID
	return f.queryResp, nil
}

func (f *fakeQueryNodeViewQueryServiceClient) QueryOnViewStream(_ context.Context, nodeID int64, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	f.nodeID = nodeID
	return f.queryStream, nil
}

func TestCompositeReadHitsPinnedToWorker(t *testing.T) {
	sn := newSNFixture(nil, &snViewFixture{readHitsOnView: func(context.Context, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
		return &viewpb.ReadHitsOnViewResponse{}, nil
	}})
	routes := queryTestRoutes()
	sn.watcher.replicas = routes
	qn := &fakeQueryNodeViewQueryServiceClient{}
	client := NewCompositeViewQueryServiceClient(NewSNClient(sn, nil), qn)
	fromQN := &viewpb.ReadHitsOnViewResponse{}
	patch := mockey.Mock((*fakeQueryNodeViewQueryServiceClient).ReadHitsOnView).Return(fromQN, nil).Build()
	defer patch.UnPatch()
	req := &viewpb.ReadHitsOnViewRequest{}
	got, err := client.ReadHitsOnView(t.Context(), qviews.NewQueryNode(11), req)
	require.NoError(t, err)
	require.Same(t, fromQN, got)
	got, err = client.ReadHitsOnView(t.Context(), snTestTarget(&routes[1]), req)
	require.NoError(t, err)
	require.NotSame(t, fromQN, got)
	_, err = client.ReadHitsOnView(t.Context(), nil, req)
	require.Error(t, err)
}
