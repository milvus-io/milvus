package wal

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSNSelectionConfig(t *testing.T) {
	client := NewRouter(nil, nil)
	require.NotNil(t, client.stats)
	require.NotNil(t, client.retryBudget)
	defaults := ha.SelectionConfig{Decay: snTestDecay, MinShare: 0.001, HedgeMinDelay: 200 * time.Millisecond}
	require.Equal(t, defaults, client.selectionConfig())
	client.config = func() ha.SelectionConfig { return ha.SelectionConfig{MinShare: math.NaN(), Decay: -1} }
	require.Equal(t, defaults, client.selectionConfig())
}

func TestSNWeightedOrder(t *testing.T) {
	routes := queryTestRoutes()
	original := slices.Clone(routes)
	client := &Router{}
	sel := latencyWeightedWALSelector{client: client}
	cfg := ha.SelectionConfig{LatencyWeighted: true, Decay: snTestDecay}
	now := time.Now()
	order := func(draw float64) []types.PChannelInfoAssigned {
		return sel.weightedOrder("p0", routes, cfg, now, draw)
	}
	// No samples: uniform primary, stable tie order on failover.
	require.Equal(t, []types.PChannelInfoAssigned{routes[1], routes[0], routes[2]}, order(0.4))
	s := newSNStatsStore()
	client.stats = s
	s.RecordRPC(t.Context(), "p0", routes[0], now.Add(-9*time.Millisecond), now, nil, snTestDecay)
	s.RecordRPC(t.Context(), "p0", routes[1], now.Add(-time.Millisecond), now, nil, snTestDecay)
	// Costs 9, 1, 5 ms. Inverse weights give CDF boundaries 5/59 and 50/59.
	require.Equal(t, routes, order(0.08))
	require.Equal(t, []types.PChannelInfoAssigned{routes[1], routes[2], routes[0]}, order(0.09))
	require.Equal(t, routes[1], order(0.84)[0])
	require.Equal(t, []types.PChannelInfoAssigned{routes[2], routes[1], routes[0]}, order(0.85))
	cfg.MinShare = 0.2
	require.Equal(t, routes[0], order(0.23)[0])
	require.Equal(t, routes[1], order(0.24)[0])
	cfg.MinShare = 0.8
	require.Equal(t, routes[0], order(0.32)[0])
	require.Equal(t, routes[2], order(0.67)[0])
	cfg.MinShare = 0
	end := s.BeginNode(2, now, snTestDecay)
	require.Equal(t, routes[0], order(0.12)[0])
	end()
	require.Equal(t, routes[1], order(0.12)[0])
	s.RecordRPC(t.Context(), "p0", routes[1], now, now, viewerror.NewNotPrimaryError("lag"), snTestDecay)
	require.Equal(t, []types.PChannelInfoAssigned{routes[2], routes[0], routes[1]}, order(0.5))
	require.Equal(t, original, routes)
}

func TestSNWeightedOrderIgnoresOverload(t *testing.T) {
	routes := queryTestRoutes()[:2]
	s := newSNStatsStore()
	sel := latencyWeightedWALSelector{client: &Router{stats: s}}
	cfg := ha.SelectionConfig{LatencyWeighted: true, Decay: snTestDecay, MinShare: 0.001}
	now := time.Now()
	for _, route := range routes {
		s.RecordRPC(t.Context(), "p0", route, now.Add(-2*time.Millisecond), now, nil, snTestDecay)
	}
	s.RecordRPC(t.Context(), "p0", routes[0], now, now, merr.ErrServiceTooManyRequests, snTestDecay)
	// Equal-cost replicas still split traffic at the same draw boundary.
	require.Equal(t, routes[0], sel.weightedOrder("p0", routes, cfg, now, 0.49)[0])
	require.Equal(t, routes[1], sel.weightedOrder("p0", routes, cfg, now, 0.51)[0])
}

func TestSNSelectorPolicyAndConstraints(t *testing.T) {
	routes := queryTestRoutes()
	owner := newSNFixture(nil, nil)
	owner.watcher = snRoutes{replicas: routes}
	client := NewRouter(owner, nil)
	client.stats = newSNStatsStore()
	weighted := true
	reads := 0
	client.config = func() ha.SelectionConfig {
		reads++
		return ha.SelectionConfig{LatencyWeighted: weighted}
	}
	ctx := t.Context()
	sel := client.walSelector(&client.rounds)
	require.Same(t, &routes[0], &sel.Order(ctx, "p0", routes[:1])[0])
	require.Zero(t, reads)
	for range 10 {
		ordered, _, _ := client.candidates(ctx, "p0", PlanOptions{WriterFirst: true, PreviousReplica: &routes[1]})
		require.Equal(t, []types.PChannelInfoAssigned{routes[0], routes[2], routes[1]}, ordered)

		ordered, _, _ = client.candidates(ctx, "p0", PlanOptions{ExcludedReplica: &routes[1], PreviousReplica: &routes[0]})
		require.Equal(t, []types.PChannelInfoAssigned{routes[2], routes[0]}, ordered)
		phase2 := client.phase2Candidates(ctx, "p0", &routes[2])
		require.Contains(t, phase2[:2], routes[2])
	}
	weighted = false
	for i := range 6 {
		ordered, _, _ := client.candidates(ctx, "p0", PlanOptions{})
		require.Equal(t, routes[i%3], ordered[0])
		require.Equal(t, routes[i%3], client.phase2Candidates(ctx, "p0", nil)[0])
	}
}

func TestHasAlternativeWALReplica(t *testing.T) {
	ctx := t.Context()
	routes := queryTestRoutes()
	owner := newSNFixture(nil, nil)
	owner.watcher = snRoutes{replicas: routes}

	client := NewRouter(owner, nil)
	var unavailable []int64
	defer mockey.Mock((*snFixture).UnavailableNodes).To(func(*snFixture) ([]int64, <-chan struct{}) {
		return unavailable, nil
	}).Build().UnPatch()
	for _, n := range []int{0, 1, 2, 3} {
		unavailable = []int64{1, 2, 3}[:n]
		require.Equal(t, n < 2, client.HasAlternativeReplica(ctx, "p0_100v0"))
	}
	_, advanced := client.rounds.Load("p0")
	require.False(t, advanced)
	candidates := func(opts PlanOptions) []types.PChannelInfoAssigned {
		remaining, _, _ := client.candidates(ctx, "p0", opts)
		return remaining
	}
	excluding := PlanOptions{ExcludedReplica: &routes[0]}
	require.Empty(t, candidates(excluding))
	require.Equal(t, routes, candidates(PlanOptions{}))
	unavailable = []int64{2, 3}
	require.Empty(t, candidates(excluding))
	unavailable = nil
	for _, id := range []int64{3, 2, 3, 2} {
		remaining := candidates(excluding)
		require.Len(t, remaining, 2)
		require.Equal(t, id, remaining[0].Node.ServerID)
	}
	previous := excluding
	previous.PreviousReplica = &routes[2]
	require.Equal(t, routes[1:], candidates(previous))
	owner.watcher = snRoutes{assignment: &routes[0]}
	require.False(t, client.HasAlternativeReplica(ctx, "p0_100v0"))
	for _, other := range []types.PChannelInfoAssigned{
		{Node: routes[0].Node, Channel: routes[1].Channel},
		{Node: routes[1].Node, Channel: routes[0].Channel},
	} {
		require.Equal(t, routes[:1], candidates(PlanOptions{ExcludedReplica: &other}))
	}
}
