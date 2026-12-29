package queryclient

import (
	"context"
	"hash/maphash"
	"io"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/lbstats"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type lagKey struct {
	channel string
	nodeID  int64
}

type snStatsStore struct{ *lbstats.Store[lagKey, string] }

func newSNStatsStore() *snStatsStore {
	seed := maphash.MakeSeed()
	return &snStatsStore{lbstats.NewStore(4096, 512,
		func(k lagKey) uint64 { return maphash.Comparable(seed, k) },
		func(channel string) uint64 { return maphash.String(seed, channel) })}
}

func (s *snStatsStore) RecordRPC(ctx context.Context, channel string, route types.PChannelInfoAssigned, start, now time.Time, err error, decay time.Duration) {
	k := lagKey{channel, route.Node.ServerID}
	if err != nil {
		ve := viewerror.AsViewError(err)
		switch {
		case ctx.Err() != nil || merr.GetErrorType(err) == merr.InputError || ve.IsSchemaMismatch():
			return
		case merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests):
			// Admission refusals can trigger failover without changing node health.
			return
		case route.Channel.AccessMode == types.AccessModeRO && (isWALReplicaLagError(ve) || ve.IsAllCandidatesExcluded()):
			s.UpdateFine(k, now, decay, func(lat *lbstats.DecayedLatency) {
				lat.RecordOverload(now, 2*time.Second, decay)
			})
			return
		case !queryViewRPCNeedsWaitForReady(err) && !assignmentFailure(err) && !errors.Is(err, io.EOF):
			return
		}
	} else {
		s.DeleteFineIfOlder(k, now)
	}
	s.UpdateNode(k.nodeID, now, func(lat *lbstats.DecayedLatency) {
		if err == nil {
			lat.RecordSuccess(now, now.Sub(start), decay)
		} else {
			lat.RecordFailure(now, lbstats.AttemptPenalty(ctx, start, now), decay)
		}
	})
}

func (s *snStatsStore) estimate(channel string, id int64, now time.Time, decay time.Duration) lbstats.NodeEstimate {
	if s == nil {
		return lbstats.NodeEstimate{}
	}
	est, _ := s.ReadNode(id, now, decay)
	lag, _ := s.ReadFine(lagKey{channel, id}, now, decay)
	est.Penalty = max(est.Penalty, lag.Penalty)
	return est
}

// The streaming call includes firstWALChunk, so the sample ends at first response.
func observeSNRPC[T any](ctx context.Context, stats *snStatsStore, channel string, route types.PChannelInfoAssigned, decay time.Duration, call func() (T, error)) (T, error) {
	if stats == nil {
		return call()
	}
	end := stats.BeginNode(route.Node.ServerID, time.Now(), decay)
	defer end()
	start := time.Now()
	resp, err := call()
	stats.RecordRPC(ctx, channel, route, start, time.Now(), err, decay)
	return resp, err
}

// RecordOvertaken accounts for a pending primary before the coordinator cancels it.
func (s *snStatsStore) RecordOvertaken(ctx context.Context, id int64, start, now time.Time, decay time.Duration) {
	if s == nil {
		return
	}
	s.UpdateNode(id, now, func(lat *lbstats.DecayedLatency) {
		lat.RecordFailure(now, lbstats.AttemptPenalty(ctx, start, now), decay)
	})
}
