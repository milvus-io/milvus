package handler

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSNSelectionConfig(t *testing.T) {
	client := newQueryViewClient(nil, nil).(*queryViewClient)
	require.NotNil(t, client.stats)
	require.NotNil(t, client.retryBudget)
	params := paramtable.Get()
	cfg := client.selectionConfig()
	require.Equal(t, params.ProxyCfg.ReplicaSelectionPolicy.GetValue() == "latency_weighted", cfg.LatencyWeighted)
	require.Equal(t, params.ProxyCfg.HedgingEnabled.GetAsBool(), cfg.HedgeEnabled)
	require.Equal(t, params.ProxyCfg.HedgingMinDelay.GetAsDurationByParse(), cfg.HedgeMinDelay)
	require.Equal(t, params.ProxyCfg.LatencyWeightedDecay.GetAsDurationByParse(), cfg.Decay)
	require.Equal(t, params.ProxyCfg.LatencyWeightedMinShare.GetAsFloat(), cfg.MinShare)
	defer mockey.Mock(paramtable.GetIfInitialized).Return(nil).Build().UnPatch()
	defaults := snSelectionConfig{Decay: snTestDecay, MinShare: 0.001, HedgeMinDelay: 200 * time.Millisecond}
	require.Equal(t, defaults, client.selectionConfig())
	client.config = func() snSelectionConfig { return snSelectionConfig{MinShare: math.NaN(), Decay: -1} }
	require.Equal(t, defaults, client.selectionConfig())
}

func TestSNWeightedOrder(t *testing.T) {
	routes := queryTestRoutes()
	original := slices.Clone(routes)
	client := &queryViewClient{}
	sel := latencyWeightedWALSelector{client: client}
	cfg := snSelectionConfig{LatencyWeighted: true, Decay: snTestDecay}
	now := time.Now()
	order := func(draw float64) []types.PChannelInfoAssigned {
		return sel.weightedOrder("p0", routes, cfg, now, draw)
	}
	// No samples: uniform primary, stable tie order on failover.
	require.Equal(t, []types.PChannelInfoAssigned{routes[1], routes[0], routes[2]}, order(0.4))
	s := &snStatsStore{}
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
	s := &snStatsStore{}
	sel := latencyWeightedWALSelector{client: &queryViewClient{stats: s}}
	cfg := snSelectionConfig{LatencyWeighted: true, Decay: snTestDecay, MinShare: 0.001}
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
	owner := newTestHandlerClient(nil, nil, nil)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	client := owner.QueryViewClient().(*queryViewClient)
	client.stats = &snStatsStore{}
	weighted := true
	reads := 0
	client.config = func() snSelectionConfig {
		reads++
		return snSelectionConfig{LatencyWeighted: weighted}
	}
	ctx := t.Context()
	sel := client.walSelector(&client.rounds)
	require.Same(t, &routes[0], &sel.Order(ctx, "p0", routes[:1])[0])
	require.Zero(t, reads)
	for range 10 {
		ordered, _, _ := client.candidates(contextutil.WithWriterFirstQueryPlan(ctx, &routes[1]), "p0")
		require.Equal(t, []types.PChannelInfoAssigned{routes[0], routes[2], routes[1]}, ordered)
		excluded := contextutil.WithExcludedQueryWALReplica(ctx, &routes[1])
		ordered, _, _ = client.candidates(contextutil.WithPreviousQueryWALReplica(excluded, &routes[0]), "p0")
		require.Equal(t, []types.PChannelInfoAssigned{routes[2], routes[0]}, ordered)
		phase2 := client.phase2Candidates(ctx, "p0", &routes[2])
		require.Contains(t, phase2[:2], routes[2])
	}
	weighted = false
	for i := range 6 {
		ordered, _, _ := client.candidates(ctx, "p0")
		require.Equal(t, routes[i%3], ordered[0])
		require.Equal(t, routes[i%3], client.phase2Candidates(ctx, "p0", nil)[0])
	}
}
