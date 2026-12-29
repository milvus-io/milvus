package queryclient

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/lbstats"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQNStoreBoundsAndLifetime(t *testing.T) {
	const decay = 10 * time.Second
	now := time.Now()
	s := newQNStatsStore()
	end := s.BeginNode(7, now, decay)
	const finePerShard, qnShardCount = 256, 64
	for i := int64(1); i <= finePerShard+10; i++ {
		id := i * qnShardCount
		s.record(t.Context(), qnKey{id, 7}, now.Add(-time.Second), now, decay, queryOK)
		s.recordShard(id, now, time.Second, decay)
	}
	checkSizes := func(fine, samples int) {
		t.Helper()
		var f, n int
		for i := int64(1); i <= finePerShard+10; i++ {
			id := i * qnShardCount
			if _, ok := s.ReadFine(qnKey{id, 7}, now, decay); ok {
				f++
			}
			if _, ok := s.P99(id, now); ok {
				n++
			}
		}
		require.Equal(t, fine, f)
		require.Equal(t, samples, n)
	}
	checkSizes(finePerShard, 16)
	id := int64((finePerShard + 10) * qnShardCount)
	require.True(t, s.AllowHedge(id, now, 0.9))
	for range 10 {
		s.RecordHedge(id, now, false, decay)
	}
	require.False(t, s.AllowHedge(id, now, 0.9))
	require.True(t, s.AllowHedge(id, now, 0.01))
	require.True(t, s.AllowHedge(id, now.Add(time.Minute), 0.9))
	require.True(t, s.estimate(qnKey{1, 7}, now, decay).Known)
	s.MaybeCleanup(now.Add(4*time.Minute), decay)
	checkSizes(0, 0)
	require.Equal(t, 1, s.estimate(qnKey{1, 7}, now, decay).Inflight)
	end()
	s.MaybeCleanup(now.Add(4*time.Minute+time.Second), decay)
	_, ok := s.ReadNode(7, now, decay)
	require.True(t, ok)
	s.MaybeCleanup(now.Add(5*time.Minute), decay)
	_, ok = s.ReadNode(7, now, decay)
	require.False(t, ok)
	require.Equal(t, 6*time.Minute, lbstats.IdleTTL(time.Minute))
	ctx, cancel := context.WithDeadline(t.Context(), now.Add(time.Second))
	defer cancel()
	require.Equal(t, time.Second, lbstats.AttemptPenalty(ctx, now, now))
}

func TestQNConcurrentCleanup(t *testing.T) {
	s := newQNStatsStore()
	now := time.Now()
	const decay = time.Second
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 100 {
				id := int64((i*100 + j + 1) * 64)
				k := qnKey{id, 1}
				end := s.BeginNode(1, now, decay)
				s.record(t.Context(), k, now, now, decay, queryOK)
				s.recordShard(id, now, time.Millisecond, decay)
				s.RecordHedge(id, now, true, decay)
				s.P99(id, now)
				s.AllowHedge(id, now, 0.3)
				s.MaybeCleanup(now.Add(time.Duration(j+1)*4*time.Minute), decay)
				assert.Positive(t, s.estimate(k, now, decay).Inflight)
				end()
			}
		})
	}
	wg.Wait()
	require.Zero(t, s.estimate(qnKey{1, 1}, now, decay).Inflight)
}

func TestQNSingleHopAttribution(t *testing.T) {
	const decay = 10 * time.Second
	key := breakerTestKey("p_1v0", 1, 1, 1)
	node := qviews.NewQueryNode(5)
	k := qnKey{9, 5}
	inner := &fakeReadHitsViewService{}
	client := newShardViewQueryClient(2, nil, inner)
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
	est := client.stats.estimate(k, time.Now(), decay)
	require.False(t, est.Known)
	require.Zero(t, est.Inflight)
	require.Greater(t, est.Penalty, 50*time.Second)
	inner.resp.LegacyResults.Status = merr.Status(merr.ErrServiceTooManyRequests)
	require.Equal(t, queryQNOverload, classifyQueryError(read(9)))
	require.Greater(t, client.stats.estimate(k, time.Now(), decay).Penalty, 50*time.Second)
	require.Empty(t, client.breaker.nodes)
	inner.resp.LegacyResults.Status = merr.Success()
	require.NoError(t, read(0))
	require.True(t, client.stats.estimate(qnKey{0, 5}, time.Now(), decay).Known)
	_, ok := client.stats.ReadFine(qnKey{0, 5}, time.Now(), decay)
	require.False(t, ok)
	require.NoError(t, read(9))
	require.True(t, client.stats.estimate(k, time.Now(), decay).Known)
}

func TestQNStreamLifecycle(t *testing.T) {
	for _, scenario := range []string{"cancel", "close", "eof", "chunk", "failedStatus", "nil", "openError", "concurrent", "sn"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client := newShardViewQueryClient(2, nil, nil)
			defer client.Close()
			var node qviews.WorkNode = qviews.NewQueryNode(7)
			if scenario == "sn" {
				node = qviews.NewStreamingNodeFromVChannel("p_1v0")
			}
			key := breakerTestKey("p_1v0", 1, 1, 1)
			state := func() lbstats.NodeEstimate { return client.stats.estimate(qnKey{1, 7}, time.Now(), 10*time.Second) }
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
				require.Equal(t, lbstats.NodeEstimate{}, state())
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
	s := newQNStatsStore()
	k := qnKey{1, 1}
	record := func(class queryErrorClass, elapsed time.Duration) {
		s.record(t.Context(), k, now.Add(-elapsed), now, decay, class)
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
	require.Equal(t, lbstats.NodeEstimate{Known: true, Mean: 2 * time.Millisecond}, s.estimate(k, now, decay))
	record(queryNodeFailure, 0)
	node, _ = s.ReadNode(1, now, decay)
	fine, _ = s.ReadFine(k, now, decay)
	require.Equal(t, time.Minute, node.Penalty)
	require.Equal(t, time.Minute, fine.Penalty)
}
