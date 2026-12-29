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
		s := newSNStatsStore()
		s.RecordRPC(t.Context(), "p0", ro, now, now, err, snTestDecay)
		require.Equal(t, 2*time.Second, s.estimate("p0", 2, now, snTestDecay).Penalty)
		require.Equal(t, lbstats.NodeEstimate{}, s.estimate("p1", 2, now, snTestDecay))
		require.Equal(t, lbstats.NodeEstimate{}, s.estimate("p0", 3, now, snTestDecay))
	}
	s := newSNStatsStore()
	record := func(at time.Time, err error) {
		s.RecordRPC(t.Context(), "p0", ro, at.Add(-time.Millisecond), at, err, snTestDecay)
	}
	record(now, viewerror.NewNotPrimaryError("lag"))
	record(now, merr.ErrServiceTooManyRequests)
	require.Equal(t, lbstats.NodeEstimate{}, s.estimate("p1", 2, now, snTestDecay))
	require.InDelta(t, 736, s.estimate("p0", 2, now.Add(snTestDecay), snTestDecay).Penalty.Milliseconds(), 1)
	record(now.Add(-time.Millisecond), nil)
	require.Equal(t, 2*time.Second, s.estimate("p0", 2, now, snTestDecay).Penalty)
	record(now, nil)
	require.Equal(t, lbstats.NodeEstimate{Mean: time.Millisecond, Known: true}, s.estimate("p0", 2, now, snTestDecay))
	_, ok := s.ReadFine(lagKey{"p0", 2}, now, snTestDecay)
	require.False(t, ok)
}

func TestSNStatsRPCClassification(t *testing.T) {
	now := time.Now()
	route := queryTestRoutes()[0]
	s := newSNStatsStore()
	record := func(ctx context.Context, err error, elapsed time.Duration) {
		s.RecordRPC(ctx, "p0", route, now.Add(-elapsed), now, err, snTestDecay)
	}
	estimate := func() lbstats.NodeEstimate { return s.estimate("p0", 1, now, snTestDecay) }
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for range 3 {
		record(canceled, io.EOF, 0)
		for _, err := range []error{merr.WrapErrAsInputError(io.EOF), viewerror.NewSchemaMismatch("stale"), viewerror.NewViewNotFound("missing")} {
			record(ctx, err, 0)
		}
	}
	require.Equal(t, lbstats.NodeEstimate{}, estimate())
	record(ctx, merr.ErrServiceTooManyRequests, time.Millisecond)
	require.Equal(t, lbstats.NodeEstimate{}, estimate())
	record(ctx, nil, 2*time.Millisecond)
	healthy := lbstats.NodeEstimate{Known: true, Mean: 2 * time.Millisecond}
	// A refusal between hard failures must neither advance nor reset the streak.
	record(ctx, io.EOF, 0)
	record(ctx, merr.Wrap(merr.ErrServiceTooManyRequests, "queue full"), time.Second)
	require.Equal(t, healthy, estimate())
	record(ctx, status.Error(codes.Unavailable, "offline"), 0)
	require.Equal(t, healthy, estimate())
	record(ctx, viewerror.NewNotPrimaryError("sealed"), 0)
	failed := lbstats.NodeEstimate{Known: true, Mean: 2 * time.Millisecond, Penalty: time.Minute}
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
	s := newSNStatsStore()
	ro := queryTestRoutes()[1]
	lag := viewerror.NewAllCandidatesExcluded()
	// Fill every shard beyond its limit regardless of the randomized seed.
	for i := range 16384 {
		channel := strconv.Itoa(i)
		s.RecordRPC(t.Context(), channel, ro, now, now, lag, snTestDecay)
		s.AddSample(channel, now, time.Millisecond, snTestDecay)
	}
	checkSizes := func(wantLag, wantSamples int) {
		t.Helper()
		var fine, samples int
		for i := range 16384 {
			channel := strconv.Itoa(i)
			if _, ok := s.ReadFine(lagKey{channel, ro.Node.ServerID}, now, snTestDecay); ok {
				fine++
			}
			if _, ok := s.P99(channel, now); ok {
				samples++
			}
		}
		require.Equal(t, wantLag, fine)
		require.Equal(t, wantSamples, samples)
	}
	checkSizes(4096, 512)
	s.MaybeCleanup(now.Add(4*time.Minute), time.Minute)
	checkSizes(4096, 512)
	s.MaybeCleanup(now.Add(7*time.Minute), time.Minute)
	checkSizes(0, 0)
}

func TestSNStatsPlanSamples(t *testing.T) {
	now := time.Now()
	s := newSNStatsStore()
	_, ok := s.P99("p0", now)
	require.False(t, ok)
	s.AddSample("p0", now, time.Millisecond, snTestDecay)
	s.AddSample("p0", now, 5*time.Millisecond, snTestDecay)
	p99, ok := s.P99("p0", now)
	require.True(t, ok)
	require.Equal(t, 5*time.Millisecond, p99)
	require.True(t, s.AllowHedge("p0", now, 0.5))
	for range 10 {
		s.RecordHedge("p0", now, false, snTestDecay)
	}
	require.False(t, s.AllowHedge("p0", now, 0.5))
	require.True(t, s.AllowHedge("p0", now, 0))
}

func TestSNStatsConcurrentCleanup(t *testing.T) {
	s := newSNStatsStore()
	now := time.Now()
	route := queryTestRoutes()[0]
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 150 {
				end := s.BeginNode(1, now, snTestDecay)
				s.MaybeCleanup(now.Add(time.Duration(10+j*8+i)*time.Minute), snTestDecay)
				if s.estimate("p0", 1, now, snTestDecay).Inflight < 1 {
					t.Error("cleanup removed a live node")
				}
				s.RecordRPC(t.Context(), "p0", route, now, now, nil, snTestDecay)
				s.AddSample("p0", now, time.Millisecond, snTestDecay)
				s.P99("p0", now)
				end()
			}
		})
	}
	wg.Wait()
	require.Zero(t, s.estimate("p0", 1, now, snTestDecay).Inflight)
	s.MaybeCleanup(now.Add(24*time.Hour), snTestDecay)
	_, ok := s.ReadNode(1, now, snTestDecay)
	require.False(t, ok)
}

func queryTestRoutes() []types.PChannelInfoAssigned {
	return []types.PChannelInfoAssigned{
		{Node: types.StreamingNodeInfo{ServerID: 1}, Channel: types.PChannelInfo{Name: "p0", Term: 9, AccessMode: types.AccessModeRW, WALReplicaID: 11}},
		{Node: types.StreamingNodeInfo{ServerID: 2}, Channel: types.PChannelInfo{Name: "p0", AccessMode: types.AccessModeRO, WALReplicaID: 12}},
		{Node: types.StreamingNodeInfo{ServerID: 3}, Channel: types.PChannelInfo{Name: "p0", AccessMode: types.AccessModeRO, WALReplicaID: 13}},
	}
}
