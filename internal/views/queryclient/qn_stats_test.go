package queryclient

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQNSingleHopAttribution(t *testing.T) {
	const decay = 10 * time.Second
	key := breakerTestKey("p_1v0", 1, 1, 1)
	node := qviews.NewQueryNode(5)
	k := routing.QNKey{CollectionID: 9, NodeID: 5}
	inner := &fakeReadHitsViewService{}
	client := newTestShard(2, nil, inner)
	defer client.Close()
	read := func(id int64) error {
		_, err := client.dispatch(dispatchOptions{}).ReadHitsOnView(t.Context(), node, &viewpb.ReadHitsOnViewRequest{
			ShardId: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto(), CollectionId: id,
		})
		return err
	}
	require.Equal(t, queryTerminal, classifyQueryError(merr.ErrServiceUnavailable))
	inner.err = merr.ErrServiceUnavailable
	require.Equal(t, queryTransient, classifyQueryError(read(9)))
	inner.err = viewerror.NewGRPCStatusFromError(merr.ErrServiceUnavailable).Err()
	require.Equal(t, queryTransient, classifyQueryError(read(9)))
	inner.err = nil
	inner.resp = &viewpb.ReadHitsOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Status(merr.ErrServiceUnavailable)}}
	require.Equal(t, queryTransient, classifyQueryError(read(9)))
	est := client.qnStats.Estimate(k, time.Now(), decay)
	require.False(t, est.Known)
	require.Zero(t, est.Inflight)
	require.Greater(t, est.Penalty, 50*time.Second)
	inner.resp.LegacyResults.Status = merr.Status(merr.ErrServiceTooManyRequests)
	require.Equal(t, queryQNOverload, classifyQueryError(read(9)))
	require.Greater(t, client.qnStats.Estimate(k, time.Now(), decay).Penalty, 50*time.Second)
	require.Empty(t, client.breaker.Snapshot("").GoneNodes)
	inner.resp.LegacyResults.Status = merr.Success()
	require.NoError(t, read(0))
	require.True(t, client.qnStats.Estimate(routing.QNKey{CollectionID: 0, NodeID: 5}, time.Now(), decay).Known)
	_, ok := client.qnStats.ReadFine(routing.QNKey{CollectionID: 0, NodeID: 5}, time.Now(), decay)
	require.False(t, ok)
	require.NoError(t, read(9))
	require.True(t, client.qnStats.Estimate(k, time.Now(), decay).Known)
}

func TestQNStreamLifecycle(t *testing.T) {
	for _, scenario := range []string{"cancel", "close", "eof", "chunk", "failedStatus", "nil", "openError", "concurrent", "sn"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client := newTestShard(2, nil, nil)
			defer client.Close()
			var node qviews.WorkNode = qviews.NewQueryNode(7)
			if scenario == "sn" {
				node = qviews.NewStreamingNodeFromVChannel("p_1v0")
			}
			key := breakerTestKey("p_1v0", 1, 1, 1)
			state := func() ha.NodeEstimate {
				return client.qnStats.Estimate(routing.QNKey{CollectionID: 1, NodeID: 7}, time.Now(), 10*time.Second)
			}
			stream, err := observeViewStream(ctx, client.dispatch(dispatchOptions{}), node, 1, key.ShardID.IntoProto(), key.QueryViewVersion.IntoProto(), func() (searchstream.ReduceStream, error) {
				if scenario != "sn" {
					require.Equal(t, 1, state().Inflight)
				}
				switch scenario {
				case "nil":
					return nil, nil
				case "openError":
					return nil, merr.ErrServiceTooManyRequests
				case "failedStatus":
					return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: &internalpb.SearchResults{Status: merr.Status(merr.ErrServiceTooManyRequests)}}}}, nil
				case "chunk":
					return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: &internalpb.SearchResults{}}, {err: merr.ErrServiceTooManyRequests}}}, nil
				default:
					return &fakeSearchStream{}, nil
				}
			})
			if scenario == "nil" || scenario == "openError" {
				require.Error(t, err)
				require.Equal(t, ha.NodeEstimate{}, state())
				return
			}
			require.NoError(t, err)
			switch scenario {
			case "cancel":
				cancel()
			case "close":
				require.NoError(t, stream.Close())
			case "concurrent":
				var wg sync.WaitGroup
				wg.Go(cancel)
				wg.Go(func() { _, _ = stream.Recv() })
				wg.Go(func() { _ = stream.Close() })
				wg.Wait()
			case "chunk":
				_, err = stream.Recv()
				require.NoError(t, err)
				require.True(t, state().Known)
				require.Equal(t, 1, state().Inflight)
				_, err = stream.Recv()
				require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				require.Zero(t, state().Penalty)
			case "failedStatus":
				_, err = stream.Recv()
				require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				require.Zero(t, state().Penalty)
			default:
				_, err = stream.Recv()
				require.ErrorIs(t, err, io.EOF)
				require.NoError(t, stream.Close())
			}
			require.Eventually(t, func() bool { return state().Inflight == 0 }, time.Second, time.Millisecond)
			if scenario != "concurrent" {
				require.Equal(t, scenario == "chunk" || scenario == "eof", state().Known)
			}
		})
	}
}

func TestQNStatsIgnoreOverload(t *testing.T) {
	now := time.Now()
	const decay = 10 * time.Second
	s := routing.NewQNStats()
	k := routing.QNKey{CollectionID: 1, NodeID: 1}
	record := func(class queryErrorClass, elapsed time.Duration) {
		recordQN(t.Context(), s, k, now.Add(-elapsed), now, decay, class)
	}
	record(queryQNOverload, time.Millisecond)
	_, nodeExists := s.ReadNode(1, now, decay)
	_, fineExists := s.ReadFine(k, now, decay)
	require.False(t, nodeExists)
	require.False(t, fineExists)
	record(queryOK, 2*time.Millisecond)
	record(queryNodeFailure, 0)
	beforeNode, _ := s.ReadNode(1, now, decay)
	beforeFine, _ := s.ReadFine(k, now, decay)
	record(queryQNOverload, time.Second)
	node, _ := s.ReadNode(1, now, decay)
	fine, _ := s.ReadFine(k, now, decay)
	require.Equal(t, beforeNode, node)
	require.Equal(t, beforeFine, fine)
	record(queryTransient, 0)
	require.Equal(t, ha.NodeEstimate{Known: true, Mean: 2 * time.Millisecond}, s.Estimate(k, now, decay))
	record(queryNodeFailure, 0)
	node, _ = s.ReadNode(1, now, decay)
	fine, _ = s.ReadFine(k, now, decay)
	require.Equal(t, time.Minute, node.Penalty)
	require.Equal(t, time.Minute, fine.Penalty)
}
