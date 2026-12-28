package balancer

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMustPlacementSmallCollections(t *testing.T) {
	for _, mode := range []string{"same batch", "sequential batches"} {
		t.Run(mode, func(t *testing.T) {
			s := newBalanceSimulation(t, 3)
			t.Cleanup(s.cache.Close)
			require.EqualValues(t, 100_000, s.cache.GetBalanceConfig().ResourceGroupAbsoluteTolerance)
			for id := int64(1); id <= 12; id++ {
				s.addCollection(id, []string{"rg1"}, [][]int64{{100, 200, 300}})
				if mode == "sequential batches" {
					s.step([]int64{id}, -1, true)
				}
			}
			if mode == "same batch" {
				s.step(s.collections, -1, true)
			}
			require.Len(t, s.views, 12)
			for _, view := range s.views {
				require.Len(t, distinctAssignmentNodes(view.up.assignments), 1)
			}
			require.Equal(t, map[int64]int64{1: 2400, 2: 2400, 3: 2400}, s.sample(true).Groups["rg1"].Rows)
		})
	}
}

func TestMustPlacementZeroSizeVChannels(t *testing.T) {
	place := func(nodes ...int64) map[string]int64 {
		s := newBalanceSimulation(t, 0)
		defer s.cache.Close()
		for _, node := range nodes {
			s.node(node, "rg1", true, false)
		}
		simulationPopulate(s, 1, 1, 24, 2, "zero", 1)
		s.step(s.collections, -1, true)
		byChannel := make(map[string]int64)
		used := make(map[int64]bool)
		for id, v := range s.views {
			require.EqualValues(t, 10, id.ReplicaID)
			require.Len(t, distinctAssignmentNodes(v.up.assignments), 1)
			for _, node := range v.up.assignments {
				byChannel[id.VChannel] = node
				used[node] = true
			}
		}
		require.Len(t, byChannel, 24)
		require.Len(t, used, 3)
		return byChannel
	}
	require.Equal(t, place(1, 2, 3), place(3, 1, 2))
}

func TestMustDestinationEpsilonBand(t *testing.T) {
	ctx := &allocationContext{
		config: DefaultBalanceConfig(),
		nodes:  []int64{1, 2, 3},
		base:   map[int64]int64{1: 10, 2: 20},
		rows:   map[int64]int64{1: 20},
	}
	// The lightest node is close to the runner-up but outside the maximum's band.
	gains := []float64{0, -0.75e-9, -1.5e-9}
	require.EqualValues(t, 2, ctx.mustDestination(nil, gains, 0, 1, 10, 0))
	ctx.nodes = []int64{3, 2, 1}
	require.EqualValues(t, 2, ctx.mustDestination(nil, []float64{-1.5e-9, -0.75e-9, 0}, 2, 1, 10, 0))

	// Within tolerance, post-placement marginal physical load prefers the co-located
	// split counterpart node (0 marginal physical rows) over an empty node (+80k rows).
	seg := &SegmentDataView{SegmentID: 101, PartitionID: 1, LogicalSize: 80_000}
	for _, weight := range []float64{1, 0} {
		cfg := DefaultBalanceConfig()
		cfg.ResourceGroupWeight = weight
		sharedCtx := &allocationContext{
			config:       cfg,
			nodes:        []int64{1, 2},
			base:         map[int64]int64{1: 80_000, 2: 0},
			rows:         map[int64]int64{},
			sharedOnNode: map[int64]map[int64]bool{101: {1: true}},
		}
		require.EqualValues(t, 1, sharedCtx.mustDestination(seg, []float64{0, 0}, 1, 1, 10, 0))
		require.EqualValues(t, 1, sharedCtx.mustDestination(seg, []float64{0, 0}, 0, 1, 10, 0))
	}
}

func TestMustPlacementResourceGroupWeight(t *testing.T) {
	id := cacheShard(1, 10)
	requirePrefersNodeTwo(t, 1, id)
	s := newBalanceSimulation(t, 2)
	defer s.cache.Close()
	s.addCollection(1, []string{"rg1"}, [][]int64{{100}})
	for _, weight := range []float64{0, 1} {
		cfg := DefaultBalanceConfig()
		cfg.ResourceGroupWeight = weight
		s.cache.UpdateBalanceConfig(cfg)
		p := newPlanningContext(s.cache)
		p.targets[id.ReplicaID] = []int64{1, 2}
		result := allocate(p, id, map[int64]int64{2: 1000}, false)
		require.NotNil(t, result)
		want := int64(2)
		if weight > 0 {
			want = 1
		}
		require.Equal(t, map[int64]int64{1_000_000_000: want}, result.assignments)
	}
}
