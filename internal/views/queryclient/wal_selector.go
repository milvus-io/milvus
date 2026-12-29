package queryclient

import (
	"cmp"
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/views/lbstats"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// WALReplicaSelector orders eligible replicas. The caller enforces pinning,
// exclusions and writer/source precedence independently of the policy.
type WALReplicaSelector interface {
	Order(ctx context.Context, pchannel string, routes []types.PChannelInfoAssigned) []types.PChannelInfoAssigned
}

type roundRobinWALSelector struct {
	rounds *sync.Map
}

func (s roundRobinWALSelector) Order(_ context.Context, channel string, routes []types.PChannelInfoAssigned) []types.PChannelInfoAssigned {
	return rotateReadyRoutes(s.rounds, channel, slices.Clip(routes))
}

type latencyWeightedWALSelector struct {
	client   *SNClient
	fallback roundRobinWALSelector
}

func (qvc *SNClient) walSelector(rounds *sync.Map) WALReplicaSelector {
	return latencyWeightedWALSelector{client: qvc, fallback: roundRobinWALSelector{rounds}}
}

func (s latencyWeightedWALSelector) Order(ctx context.Context, channel string, routes []types.PChannelInfoAssigned) []types.PChannelInfoAssigned {
	if len(routes) < 2 {
		return routes
	}
	cfg := s.client.selectionConfig()
	if !cfg.LatencyWeighted {
		return s.fallback.Order(ctx, channel, routes)
	}
	return s.weightedOrder(channel, routes, cfg, time.Now(), rand.Float64())
}

const minSNCost = 100 * time.Microsecond

func (s latencyWeightedWALSelector) weightedOrder(channel string, routes []types.PChannelInfoAssigned, cfg SelectionConfig, now time.Time, draw float64) []types.PChannelInfoAssigned {
	type candidate struct {
		index    int
		estimate snEstimate
		cost     float64
	}
	pool := make([]candidate, len(routes))
	var total float64
	var known int
	for i, r := range routes {
		est := s.client.stats.estimate(channel, r.Node.ServerID, now, cfg.Decay)
		pool[i] = candidate{index: i, estimate: est}
		if est.known {
			total += float64(est.mean)
			known++
		}
	}
	fallback := minSNCost
	if known > 0 {
		fallback = time.Duration(total / float64(known))
	}

	for i, c := range pool {
		est := c.estimate
		if !est.known {
			est.mean = fallback
		}
		pool[i].cost = float64(max(est.mean, est.penalty, minSNCost)) * float64(est.inflight+1)
	}
	first := lbstats.PickCost(pool, func(c candidate) float64 { return c.cost }, cfg.MinShare, draw)
	// Only the primary is sampled. Ties on failover retain the watcher's order.
	ordered := make([]types.PChannelInfoAssigned, 1, len(routes))
	ordered[0] = routes[first]
	pool = slices.Delete(pool, first, first+1)
	slices.SortStableFunc(pool, func(a, b candidate) int { return cmp.Compare(a.cost, b.cost) })
	for _, c := range pool {
		ordered = append(ordered, routes[c.index])
	}
	return ordered
}
