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
	s := &qnStatsStore{}
	end := s.BeginNode(7, now, decay)
	for i := int64(1); i <= finePerShard+10; i++ {
		id := i * qnShardCount
		s.record(t.Context(), qnKey{id, 7}, now.Add(-time.Second), now, decay, queryOK)
		s.recordShard(id, now, time.Second, decay)
	}
	require.Len(t, s.fine[7].Entries, finePerShard)
	require.Len(t, s.collections[0].Entries, collectionsPerShard)
	id := int64((finePerShard + 10) * qnShardCount)
	require.Nil(t, s.collections[0].Entries[id].Value.Outcomes)
	require.True(t, s.AllowHedge(id, now, 0.9))
	for range 10 {
		s.RecordHedge(id, now, false, decay)
	}
	require.False(t, s.AllowHedge(id, now, 0.9))
	require.True(t, s.AllowHedge(id, now, 0.01))
	require.True(t, s.AllowHedge(id, now.Add(time.Minute), 0.9))
	require.True(t, s.estimate(qnKey{1, 7}, now, decay).known)
	s.maybeCleanup(now.Add(4*time.Minute), decay)
	require.Empty(t, s.fine[7].Entries)
	require.Empty(t, s.collections[0].Entries)
	require.Equal(t, 1, s.estimate(qnKey{1, 7}, now, decay).inflight)
	end()
	s.maybeCleanup(now.Add(4*time.Minute+time.Second), decay)
	require.Contains(t, s.nodes[7].Entries, int64(7))
	s.maybeCleanup(now.Add(5*time.Minute), decay)
	require.Empty(t, s.nodes[7].Entries)
	require.Equal(t, 6*time.Minute, lbstats.IdleTTL(time.Minute))
	ctx, cancel := context.WithDeadline(t.Context(), now.Add(time.Second))
	defer cancel()
	require.Equal(t, time.Second, lbstats.AttemptPenalty(ctx, now, now))
}

func TestQNConcurrentCleanup(t *testing.T) {
	s := &qnStatsStore{}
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
				s.maybeCleanup(now.Add(time.Duration(j+1)*4*time.Minute), decay)
				assert.Positive(t, s.estimate(k, now, decay).inflight)
				end()
			}
		})
	}
	wg.Wait()
	require.Zero(t, s.estimate(qnKey{1, 1}, now, decay).inflight)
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
		_, err := client.queryServiceClient.ReadHitsOnView(t.Context(), node, &viewpb.ReadHitsOnViewRequest{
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
	require.False(t, est.known)
	require.Zero(t, est.inflight)
	require.Greater(t, est.penalty, 50*time.Second)
	inner.resp.LegacyResults.Status = merr.Status(merr.ErrServiceTooManyRequests)
	require.Equal(t, queryQNOverload, classifyQueryError(read(9)))
	require.Greater(t, client.stats.estimate(k, time.Now(), decay).penalty, 50*time.Second)
	require.Empty(t, client.breaker.nodes)
	inner.resp.LegacyResults.Status = merr.Success()
	require.NoError(t, read(0))
	require.True(t, client.stats.estimate(qnKey{0, 5}, time.Now(), decay).known)
	require.Empty(t, client.stats.fineShard(qnKey{0, 5}).Entries)
	require.NoError(t, read(9))
	require.True(t, client.stats.estimate(k, time.Now(), decay).known)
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
			state := func() nodeEstimate { return client.stats.estimate(qnKey{1, 7}, time.Now(), 10*time.Second) }
			stream, err := observeViewStream(ctx, client.queryServiceClient.(*circuitBreakingViewClient), node, 1, key.ShardID.IntoProto(), key.QueryViewVersion.IntoProto(), func() (searchstream.ReduceStream, error) {
				if scenario != "sn" {
					require.Equal(t, 1, state().inflight)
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
				require.Equal(t, nodeEstimate{}, state())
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
				require.True(t, state().known)
				require.Equal(t, 1, state().inflight)
				_, err = stream.Recv()
				require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				require.Zero(t, state().penalty)
			case "failedStatus":
				_, err = stream.Recv()
				require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				require.Zero(t, state().penalty)
			default:
				_, err = stream.Recv()
				require.ErrorIs(t, err, io.EOF)
				require.NoError(t, stream.Close())
			}
			require.Eventually(t, func() bool { return state().inflight == 0 }, time.Second, time.Millisecond)
			if scenario != "concurrent" {
				require.Equal(t, scenario == "chunk" || scenario == "eof", state().known)
			}
		})
	}
}

func TestQNStatsIgnoreOverload(t *testing.T) {
	now := time.Now()
	const decay = 10 * time.Second
	s := &qnStatsStore{}
	k := qnKey{1, 1}
	record := func(class queryErrorClass, elapsed time.Duration) {
		s.record(t.Context(), k, now.Add(-elapsed), now, decay, class)
	}
	record(queryQNOverload, time.Millisecond)
	require.Empty(t, s.nodes[1].Entries)
	require.Empty(t, s.fineShard(k).Entries)

	record(queryOK, 2*time.Millisecond)
	record(queryNodeFailure, 0)
	// Check both tiers independently because estimate merges their penalties.
	node := &s.nodes[1].Entries[1].Value.latency
	fine := &s.fineShard(k).Entries[k].Value
	beforeNode, beforeFine := *node, *fine
	record(queryQNOverload, time.Second)
	require.Equal(t, beforeNode, *node)
	require.Equal(t, beforeFine, *fine)
	record(queryTransient, 0)
	require.Equal(t, nodeEstimate{known: true, mean: 2 * time.Millisecond}, s.estimate(k, now, decay))
	record(queryNodeFailure, 0)
	require.Equal(t, time.Minute, node.CurrentPenalty(now, decay))
	require.Equal(t, time.Minute, fine.CurrentPenalty(now, decay))
}
