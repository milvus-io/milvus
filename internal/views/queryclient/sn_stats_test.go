package queryclient

import (
	"context"
	"io"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/lbstats"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const snTestDecay = 10 * time.Second

func TestSNStatsLagScopeAndRecovery(t *testing.T) {
	ro := queryTestRoutes()[1]
	now := time.Now()
	for _, err := range []error{viewerror.NewNotPrimaryError("lag"), viewerror.NewViewNotFound("missing"), viewerror.NewViewInvalidated("gone"), viewerror.NewAllCandidatesExcluded()} {
		s := &snStatsStore{}
		s.RecordRPC(t.Context(), "p0", ro, now, now, err, snTestDecay)
		require.Equal(t, 2*time.Second, s.estimate("p0", 2, now, snTestDecay).penalty)
		require.Equal(t, snEstimate{}, s.estimate("p1", 2, now, snTestDecay))
		require.Equal(t, snEstimate{}, s.estimate("p0", 3, now, snTestDecay))
	}
	s := &snStatsStore{}
	record := func(at time.Time, err error) {
		s.RecordRPC(t.Context(), "p0", ro, at.Add(-time.Millisecond), at, err, snTestDecay)
	}
	record(now, viewerror.NewNotPrimaryError("lag"))
	record(now, merr.ErrServiceTooManyRequests)
	require.Equal(t, snEstimate{}, s.estimate("p1", 2, now, snTestDecay))
	require.InDelta(t, 736, s.estimate("p0", 2, now.Add(snTestDecay), snTestDecay).penalty.Milliseconds(), 1)
	record(now.Add(-time.Millisecond), nil)
	require.Equal(t, 2*time.Second, s.estimate("p0", 2, now, snTestDecay).penalty)
	record(now, nil)
	require.Equal(t, snEstimate{mean: time.Millisecond, known: true}, s.estimate("p0", 2, now, snTestDecay))
	require.Empty(t, s.lagShard(lagKey{"p0", 2}).Entries)
}

func TestSNStatsRPCClassification(t *testing.T) {
	now := time.Now()
	route := queryTestRoutes()[0]
	s := &snStatsStore{}
	record := func(ctx context.Context, err error, elapsed time.Duration) {
		s.RecordRPC(ctx, "p0", route, now.Add(-elapsed), now, err, snTestDecay)
	}
	estimate := func() snEstimate { return s.estimate("p0", 1, now, snTestDecay) }
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for range 3 {
		record(canceled, io.EOF, 0)
		for _, err := range []error{merr.WrapErrAsInputError(io.EOF), viewerror.NewSchemaMismatch("stale"), viewerror.NewViewNotFound("missing")} {
			record(ctx, err, 0)
		}
	}
	require.Equal(t, snEstimate{}, estimate())
	record(ctx, merr.ErrServiceTooManyRequests, time.Millisecond)
	require.Equal(t, snEstimate{}, estimate())
	record(ctx, nil, 2*time.Millisecond)
	healthy := snEstimate{known: true, mean: 2 * time.Millisecond}
	// A refusal between hard failures must neither advance nor reset the streak.
	record(ctx, io.EOF, 0)
	record(ctx, merr.Wrap(merr.ErrServiceTooManyRequests, "queue full"), time.Second)
	require.Equal(t, healthy, estimate())
	record(ctx, status.Error(codes.Unavailable, "offline"), 0)
	require.Equal(t, healthy, estimate())
	record(ctx, viewerror.NewNotPrimaryError("sealed"), 0)
	failed := snEstimate{known: true, mean: 2 * time.Millisecond, penalty: time.Minute}
	require.Equal(t, failed, estimate())
	record(ctx, merr.ErrServiceTooManyRequests, time.Second)
	require.Equal(t, failed, estimate())
	deadline, stop := context.WithDeadline(ctx, now.Add(5*time.Second))
	defer stop()
	require.Equal(t, 5*time.Second, lbstats.AttemptPenalty(deadline, now, now))
	require.Equal(t, 9*time.Second, lbstats.AttemptPenalty(deadline, now, now.Add(9*time.Second)))
	require.Equal(t, time.Hour, lbstats.AttemptPenalty(ctx, now, now.Add(2*time.Hour)))
}

func TestSNStatsBoundedTables(t *testing.T) {
	now := time.Now()
	s := &snStatsStore{}
	ro := queryTestRoutes()[1]
	lag := viewerror.NewAllCandidatesExcluded()
	// Fill every shard beyond its limit regardless of the randomized seed.
	for i := range 16384 {
		channel := strconv.Itoa(i)
		s.RecordRPC(t.Context(), channel, ro, now, now, lag, snTestDecay)
		s.recordPlan(channel, now, time.Millisecond, snTestDecay)
	}
	for i := range snShardCount {
		require.Len(t, s.lag[i].Entries, lagPerShard)
		require.Len(t, s.channels[i].Entries, channelsPerShard)
	}
	s.maybeCleanup(now.Add(4*time.Minute), time.Minute)
	for i := range snShardCount {
		require.Len(t, s.lag[i].Entries, lagPerShard)
		require.Len(t, s.channels[i].Entries, channelsPerShard)
	}
	s.maybeCleanup(now.Add(7*time.Minute), time.Minute)
	for i := range snShardCount {
		require.Empty(t, s.lag[i].Entries)
		require.Empty(t, s.channels[i].Entries)
	}
}

func TestSNStatsPlanSamples(t *testing.T) {
	now := time.Now()
	s := &snStatsStore{}
	_, ok := s.P99("p0", now)
	require.False(t, ok)
	s.recordPlan("p0", now, time.Millisecond, snTestDecay)
	s.recordPlan("p0", now, 5*time.Millisecond, snTestDecay)
	p99, ok := s.P99("p0", now)
	require.True(t, ok)
	require.Equal(t, 5*time.Millisecond, p99)
	require.True(t, s.AllowHedge("p0", now, 0.5))
	require.Nil(t, s.channelShard("p0").Entries["p0"].Value.Outcomes)
	for range 10 {
		s.RecordHedge("p0", now, false, snTestDecay)
	}
	require.False(t, s.AllowHedge("p0", now, 0.5))
	require.True(t, s.AllowHedge("p0", now, 0))
}

func TestSNStatsConcurrentCleanup(t *testing.T) {
	s := &snStatsStore{}
	now := time.Now()
	route := queryTestRoutes()[0]
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 150 {
				end := s.BeginNode(1, now, snTestDecay)
				s.maybeCleanup(now.Add(time.Duration(10+j*8+i)*time.Minute), snTestDecay)
				if s.estimate("p0", 1, now, snTestDecay).inflight < 1 {
					t.Error("cleanup removed a live node")
				}
				s.RecordRPC(t.Context(), "p0", route, now, now, nil, snTestDecay)
				s.recordPlan("p0", now, time.Millisecond, snTestDecay)
				s.P99("p0", now)
				end()
			}
		})
	}
	wg.Wait()
	require.Zero(t, s.estimate("p0", 1, now, snTestDecay).inflight)
	s.maybeCleanup(now.Add(24*time.Hour), snTestDecay)
	require.Empty(t, s.nodes[1].Entries)
}

func queryTestRoutes() []types.PChannelInfoAssigned {
	return []types.PChannelInfoAssigned{
		{Node: types.StreamingNodeInfo{ServerID: 1}, Channel: types.PChannelInfo{Name: "p0", Term: 9, AccessMode: types.AccessModeRW, WALReplicaID: 11}},
		{Node: types.StreamingNodeInfo{ServerID: 2}, Channel: types.PChannelInfo{Name: "p0", AccessMode: types.AccessModeRO, WALReplicaID: 12}},
		{Node: types.StreamingNodeInfo{ServerID: 3}, Channel: types.PChannelInfo{Name: "p0", AccessMode: types.AccessModeRO, WALReplicaID: 13}},
	}
}
