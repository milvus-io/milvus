package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func TestWorkerDispatcherRoutesByWorkNode(t *testing.T) {
	snStream := &fakeSearchStream{}
	qnStream := &fakeSearchStream{}
	snQueryStream := &fakeQueryStream{}
	qnQueryStream := &fakeQueryStream{}
	snClient := &dispatchSN{
		searchResp:   &viewpb.SearchOnViewResponse{},
		searchStream: snStream,
		queryStream:  snQueryStream,
	}
	qnClient := &dispatchQN{
		queryResp:    &viewpb.QueryOnViewResponse{},
		searchStream: qnStream,
		queryStream:  qnQueryStream,
	}
	executor := newShardExecutor(Config{}, snClient, qnClient)
	defer executor.Close()
	client := executor.dispatch(dispatchOptions{})

	searchResp, err := client.SearchOnView(context.Background(), wal.WrapNode(qviews.StreamingNode{PChannel: "p0"}, nil), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, snClient.searchResp, searchResp)
	require.Equal(t, types.PChannelInfo{Name: "p0"}, snClient.pchannel)

	queryResp, err := client.QueryOnView(context.Background(), qviews.NewQueryNode(11), &viewpb.QueryOnViewRequest{})
	require.NoError(t, err)
	require.Same(t, qnClient.queryResp, queryResp)
	require.Equal(t, int64(11), qnClient.nodeID)

	stream, err := client.SearchOnViewStream(context.Background(), wal.WrapNode(qviews.StreamingNode{PChannel: "p1"}, nil), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, snStream.closeCount())
	require.Equal(t, types.PChannelInfo{Name: "p1"}, snClient.pchannel)

	stream, err = client.SearchOnViewStream(context.Background(), qviews.NewQueryNode(12), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, qnStream.closeCount())
	require.Equal(t, int64(12), qnClient.nodeID)

	queryStream, err := client.QueryOnViewStream(context.Background(), wal.WrapNode(qviews.StreamingNode{PChannel: "p2"}, nil), &viewpb.QueryOnViewRequest{})
	require.NoError(t, err)
	require.NoError(t, queryStream.Close())
	require.Equal(t, 1, snQueryStream.closeCount())
	require.Equal(t, types.PChannelInfo{Name: "p2"}, snClient.pchannel)

	queryStream, err = client.QueryOnViewStream(context.Background(), qviews.NewQueryNode(13), &viewpb.QueryOnViewRequest{})
	require.NoError(t, err)
	require.NoError(t, queryStream.Close())
	require.Equal(t, 1, qnQueryStream.closeCount())
	require.Equal(t, int64(13), qnClient.nodeID)

	_, err = client.SearchOnView(t.Context(), qviews.NewQueryNode(14), &viewpb.SearchOnViewRequest{})
	require.NoError(t, err)
	_, err = client.QueryOnView(t.Context(), &wal.Target{StreamingNode: qviews.StreamingNode{PChannel: "p0"}}, &viewpb.QueryOnViewRequest{})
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

type dispatchSN struct {
	fakeSNTransport
	pchannel     types.PChannelInfo
	searchResp   *viewpb.SearchOnViewResponse
	searchStream searchreducestream.ReduceStream
	queryStream  queryreducestream.ReduceStream
}

func (f *dispatchSN) SearchOnView(_ context.Context, target types.PChannelInfoAssigned, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	f.pchannel = target.Channel
	return f.searchResp, nil
}

func (f *dispatchSN) SearchOnViewStream(_ context.Context, target types.PChannelInfoAssigned, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	f.pchannel = target.Channel
	return f.searchStream, nil
}

func (f *dispatchSN) QueryOnView(context.Context, types.PChannelInfoAssigned, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return &viewpb.QueryOnViewResponse{}, nil
}

func (f *dispatchSN) QueryOnViewStream(_ context.Context, target types.PChannelInfoAssigned, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	f.pchannel = target.Channel
	return f.queryStream, nil
}

type dispatchQN struct {
	QueryNodeTransport
	nodeID       int64
	queryResp    *viewpb.QueryOnViewResponse
	searchStream searchreducestream.ReduceStream
	queryStream  queryreducestream.ReduceStream
}

func (f *dispatchQN) SearchOnView(context.Context, int64, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return &viewpb.SearchOnViewResponse{}, nil
}

func (f *dispatchQN) SearchOnViewStream(_ context.Context, nodeID int64, _ *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	f.nodeID = nodeID
	return f.searchStream, nil
}

func (f *dispatchQN) QueryOnView(_ context.Context, nodeID int64, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	f.nodeID = nodeID
	return f.queryResp, nil
}

func (f *dispatchQN) QueryOnViewStream(_ context.Context, nodeID int64, _ *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	f.nodeID = nodeID
	return f.queryStream, nil
}

func TestDispatcherReadHitsPinnedToWorker(t *testing.T) {
	route := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 42}}
	sn := &fakeSNTransport{route: route, service: &fakeReadHitsViewService{resp: &viewpb.ReadHitsOnViewResponse{}}}
	qn := &dispatchQN{}
	executor := newShardExecutor(Config{}, sn, qn)
	defer executor.Close()
	client := executor.dispatch(dispatchOptions{})
	fromQN := &viewpb.ReadHitsOnViewResponse{}
	patch := mockey.Mock((*dispatchQN).ReadHitsOnView).Return(fromQN, nil).Build()
	defer patch.UnPatch()
	req := &viewpb.ReadHitsOnViewRequest{}
	got, err := client.ReadHitsOnView(t.Context(), qviews.NewQueryNode(11), req)
	require.NoError(t, err)
	require.Same(t, fromQN, got)
	got, err = client.ReadHitsOnView(t.Context(), &wal.Target{StreamingNode: qviews.StreamingNode{PChannel: "p0"}, Source: route}, req)
	require.NoError(t, err)
	require.NotSame(t, fromQN, got)
	_, err = client.ReadHitsOnView(t.Context(), nil, req)
	require.Error(t, err)
}
