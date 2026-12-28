package handler

import (
	"cmp"
	"context"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// WALReplicaSelector orders eligible replicas. The caller enforces pinning,
// exclusions and writer/source precedence independently of the policy.
type WALReplicaSelector interface {
	Order(ctx context.Context, pchannel string, routes []types.PChannelInfoAssigned) []types.PChannelInfoAssigned
}

type snSelectionConfig struct {
	LatencyWeighted bool
	Decay           time.Duration
	MinShare        float64
	HedgeEnabled    bool
	HedgeMinDelay   time.Duration
}

func proxySNSelectionConfig() snSelectionConfig {
	params := paramtable.GetIfInitialized()
	if params == nil {
		return snSelectionConfig{}
	}
	p := &params.ProxyCfg
	return snSelectionConfig{
		LatencyWeighted: p.ReplicaSelectionPolicy.GetValue() == "latency_weighted",
		Decay:           p.LatencyWeightedDecay.GetAsDurationByParse(),
		MinShare:        p.LatencyWeightedMinShare.GetAsFloat(),
		HedgeEnabled:    p.HedgingEnabled.GetAsBool(),
		HedgeMinDelay:   p.HedgingMinDelay.GetAsDurationByParse(),
	}
}

func (qvc *queryViewClient) selectionConfig() snSelectionConfig {
	var cfg snSelectionConfig
	if qvc.config != nil {
		cfg = qvc.config()
	}
	if cfg.Decay <= 0 {
		cfg.Decay = 10 * time.Second
	}
	if math.IsNaN(cfg.MinShare) || cfg.MinShare <= 0 || cfg.MinShare >= 1 {
		cfg.MinShare = 0.001
	}
	if cfg.HedgeMinDelay <= 0 {
		cfg.HedgeMinDelay = 200 * time.Millisecond
	}
	return cfg
}

type roundRobinWALSelector struct {
	rounds *sync.Map
}

func (s roundRobinWALSelector) Order(_ context.Context, channel string, routes []types.PChannelInfoAssigned) []types.PChannelInfoAssigned {
	return rotateReadyRoutes(s.rounds, channel, slices.Clip(routes))
}

type latencyWeightedWALSelector struct {
	client   *queryViewClient
	fallback roundRobinWALSelector
}

func (qvc *queryViewClient) walSelector(rounds *sync.Map) WALReplicaSelector {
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

func (s latencyWeightedWALSelector) weightedOrder(channel string, routes []types.PChannelInfoAssigned, cfg snSelectionConfig, now time.Time, draw float64) []types.PChannelInfoAssigned {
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
	var sum float64
	for i, c := range pool {
		est := c.estimate
		if !est.known {
			est.mean = fallback
		}
		pool[i].cost = float64(max(est.mean, est.penalty, minSNCost)) * float64(est.inflight+1)
		sum += 1 / pool[i].cost
	}
	n := float64(len(pool))
	floor := min(cfg.MinShare, 1/n)
	first := len(pool) - 1
	for i, c := range pool[:first] {
		draw -= floor + (1-floor*n)/c.cost/sum
		if draw < 0 {
			first = i
			break
		}
	}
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
