package balancer

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
)

// quotaContext places count unit segments per node on top of the base loads.
func quotaContext(mean float64, fanout int, base map[int64]int64, counts ...int) (*allocationContext, []*SegmentDataView) {
	ctx := &allocationContext{
		config: DefaultBalanceConfig(), mean: mean, fanout: fanout, base: base,
		rows: map[int64]int64{}, counts: map[int64]int{}, assignments: map[int64]int64{},
	}
	var entries []*SegmentDataView
	for i, count := range counts {
		ctx.nodes = append(ctx.nodes, int64(i+1))
		for range count {
			segment := &SegmentDataView{SegmentID: int64(len(entries) + 1), LogicalSize: 1}
			entries = append(entries, segment)
			ctx.assign([]*SegmentDataView{segment}, int64(i+1))
		}
	}
	return ctx, entries
}

func TestMoveQuotaDisabled(t *testing.T) {
	for name, change := range map[string]func(*allocationContext){
		"config":              func(c *allocationContext) { c.config.MoveShareLimitEnabled = false },
		"single-node shard":   func(c *allocationContext) { c.fanout = 1 },
		"empty ResourceGroup": func(c *allocationContext) { c.mean = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, entries := quotaContext(10, 3, nil, 6, 6, 0)
			change(ctx)
			quota := newMoveQuota(ctx, maps.Clone(ctx.assignments))
			require.Nil(t, quota)
			require.True(t, quota.take(ctx, entries, 3))
		})
	}
}

func TestMoveQuotaLimitsBothSides(t *testing.T) {
	// Loads 26/22/0 with mean 16. The shard owns 12 of 48 rows, a quarter.
	ctx, entries := quotaContext(16, 3, map[int64]int64{1: 20, 2: 16}, 6, 6, 0)
	quota := newMoveQuota(ctx, maps.Clone(ctx.assignments))
	require.InDelta(t, 16*.25, quota.inLimit[3], 1e-9)
	require.Zero(t, quota.inLimit[1], "a node above the mean has no gap")
	require.InDelta(t, 10*6./26, quota.outLimit[1], 1e-9)
	require.InDelta(t, 6*6./22, quota.outLimit[2], 1e-9)

	move := func(index int, destination int64) bool {
		if !quota.take(ctx, entries[index:index+1], destination) {
			return false
		}
		ctx.assign(entries[index:index+1], destination)
		return true
	}
	require.False(t, quota.take(ctx, entries[:6], 3), "a source group above the share is rejected")
	require.True(t, move(0, 3))
	require.True(t, move(1, 3))
	require.False(t, move(2, 3), "node 1 already gave its surplus")
	require.True(t, move(6, 3))
	require.False(t, move(7, 3), "node 2 already gave its surplus")
	require.True(t, move(0, 1), "returning to the origin is always allowed")
	require.True(t, move(2, 3), "and gives its quota back")
}

func TestMoveQuotaAllowsOneOversizedSegment(t *testing.T) {
	ctx, entries := quotaContext(100, 3, map[int64]int64{1: 98, 2: 98, 3: 94}, 3, 3, 0)
	quota := newMoveQuota(ctx, maps.Clone(ctx.assignments))
	require.Less(t, quota.inLimit[3], 1.)
	require.True(t, quota.take(ctx, entries[:1], 3))
	ctx.assign(entries[:1], 3)
	require.False(t, quota.take(ctx, entries[3:4], 3))
}

// The greedy search can pass through a node before it reaches the final one.
// Charging the stop would strand the segment there and cause a real extra move.
func TestMoveQuotaIgnoresIntermediateNodes(t *testing.T) {
	ctx, entries := quotaContext(16, 3, map[int64]int64{1: 20, 2: 11}, 6, 6, 0)
	quota := newMoveQuota(ctx, maps.Clone(ctx.assignments))
	for _, destination := range []int64{2, 3} {
		require.True(t, quota.take(ctx, entries[:1], destination))
		ctx.assign(entries[:1], destination)
	}
	require.Equal(t, 1., quota.movedOutOf[1])
	require.Zero(t, quota.movedOutOf[2])
	require.Zero(t, quota.movedInto[2])
	require.Equal(t, 1., quota.movedInto[3])
}

func TestMoveQuotaAllowsClosingExcessNode(t *testing.T) {
	// Every node is at the mean, so neither side has any quota.
	base := map[int64]int64{1: 5, 2: 5, 3: 7}
	ctx, entries := quotaContext(10, 2, base, 5, 5, 3)
	require.True(t, newMoveQuota(ctx, maps.Clone(ctx.assignments)).take(ctx, entries[10:], 1))
	require.False(t, newMoveQuota(ctx, maps.Clone(ctx.assignments)).take(ctx, entries[10:12], 1), "a partial move closes nothing")

	ctx, entries = quotaContext(10, 3, base, 5, 5, 3)
	require.False(t, newMoveQuota(ctx, maps.Clone(ctx.assignments)).take(ctx, entries[10:], 1), "the fanout is already within the preference")
}

// Doubling the nodes must neither overfill the new ones nor move segments back.
func TestBalanceSimulationScaleOutMoves(t *testing.T) {
	run := func(t *testing.T, limited bool) (moves, returns int, result simulationResult) {
		s := newBalanceSimulation(t, 6)
		cfg := DefaultBalanceConfig()
		cfg.MoveShareLimitEnabled = limited
		s.cache.UpdateBalanceConfig(cfg)
		simulationPopulate(s, 40, 1, 2, 20, "uniform", 1)
		s.settle("initial", nil, 0, 40)

		type key struct {
			shard   qviews.ShardID
			segment int64
		}
		last, left := map[key]int64{}, map[key]map[int64]bool{}
		record := func(first bool) {
			for id, shard := range s.views {
				for segment, node := range shard.up.assignments {
					k := key{id, segment}
					if previous := last[k]; !first && previous != node {
						moves++
						if left[k][node] {
							returns++
						}
						if left[k] == nil {
							left[k] = map[int64]bool{}
						}
						left[k][previous] = true
					}
					last[k] = node
				}
			}
		}
		record(true)
		for n := int64(7); n <= 12; n++ {
			s.node(n, "rg1", true, false)
		}
		for range 40 {
			s.step(s.collections, -1, true)
			record(false)
		}
		return moves, returns, s.settle("expanded", nil, 0, 10)
	}
	freeMoves, freeReturns, _ := run(t, false)
	moves, returns, result := run(t, true)
	t.Logf("unlimited: %d moves, %d returns; limited: %d moves, %d returns", freeMoves, freeReturns, moves, returns)
	require.Equal(t, "stable_in_band", result.Outcome)
	require.Zero(t, result.Counters.MovedRows, "placement is stable after the expansion")
	require.Less(t, moves, freeMoves)
	require.Zero(t, returns, "no segment goes back to a node it left")
}

// Node totals are even, so only the shard's or collection's own skew asks for moves.
func TestMoveQuotaFollowsConcentration(t *testing.T) {
	for _, test := range []struct {
		name                        string
		shardLimit, collectionLimit float64
		collectionBase              map[int64]int64
		out, in                     float64
	}{
		{name: "within both limits", shardLimit: 20, collectionLimit: 20},
		{name: "shard", shardLimit: 4.4, collectionLimit: 20, out: 8, in: 4},
		// The collection holds 24/0/0 rows and the shard owns half of them.
		{name: "collection", shardLimit: 20, collectionLimit: 8.8, collectionBase: map[int64]int64{1: 12}, out: 8, in: 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, _ := quotaContext(100, 3, map[int64]int64{1: 88, 2: 100, 3: 100}, 12, 0, 0)
			ctx.shardLimit, ctx.collectionLimit, ctx.collectionBase = test.shardLimit, test.collectionLimit, test.collectionBase
			quota := newMoveQuota(ctx, maps.Clone(ctx.assignments))
			require.InDelta(t, test.out, quota.outLimit[1], 1e-9)
			require.Zero(t, quota.inLimit[1])
			for _, node := range []int64{2, 3} {
				require.Zero(t, quota.outLimit[node])
				require.InDelta(t, test.in, quota.inLimit[node], 1e-9)
			}
		})
	}
}

// Spreading a concentrated shard over evenly loaded nodes must not take one
// view change per segment.
func TestBalanceSimulationSpreadsConcentratedShard(t *testing.T) {
	s := newBalanceSimulation(t, 6)
	cfg := DefaultBalanceConfig()
	cfg.TargetLogicalSizePerNode = 2_000_000
	s.cache.UpdateBalanceConfig(cfg)
	even, small := make([]int64, 600), make([]int64, 20)
	for i := range even {
		even[i] = 1_000_000
	}
	for i := range small {
		small[i] = 90_000
	}
	s.addCollection(1, []string{"rg1"}, [][]int64{even})
	s.addCollection(2, []string{"rg1"}, [][]int64{small})
	s.settle("concentrated", nil, 0, 20)

	spread := *cfg
	spread.TargetLogicalSizePerNode = 1
	s.cache.UpdateBalanceConfig(&spread)
	result := s.settle("spread", nil, 0, 40)
	require.Positive(t, result.Counters.MovedRows)
	require.LessOrEqual(t, result.Counters.Prepares, 2)
}

// Shards at their preferred fanout can only reach a new node by moving a whole
// node's group: a single segment would open an excess node.
func TestBalanceSimulationScaleOutAtPreferredFanout(t *testing.T) {
	for _, test := range []struct {
		name             string
		before, after    int64
		collections      int64
		segments         int
		size, maxPerNode int64
	}{
		{"2 to 4", 2, 4, 10, 4, 40_000, 520_000},
		{"6 to 12", 6, 12, 30, 4, 50_000, 700_000},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newBalanceSimulation(t, int(test.before))
			for c := int64(1); c <= test.collections; c++ {
				sizes := make([]int64, test.segments)
				for i := range sizes {
					sizes[i] = test.size
				}
				s.addCollection(c, []string{"rg1"}, [][]int64{sizes})
			}
			s.settle("initial", nil, 0, 20)
			for n := test.before + 1; n <= test.after; n++ {
				s.node(n, "rg1", true, false)
			}
			s.settle("expanded", nil, 0, 40)
			loads := map[int64]int64{}
			for _, view := range s.views {
				for _, node := range view.up.assignments {
					loads[node] += test.size
				}
			}
			for n := int64(1); n <= test.after; n++ {
				require.Positive(t, loads[n], "node %d is idle: %v", n, loads)
				require.LessOrEqual(t, loads[n], test.maxPerNode, "%v", loads)
			}
		})
	}
}

// An exempt move still counts, so a later hop in the pass cannot create quota.
func TestMoveQuotaCountsExemptMoves(t *testing.T) {
	ctx, entries := quotaContext(10, 2, map[int64]int64{1: 5, 2: 5, 3: 7}, 5, 5, 3)
	quota := newMoveQuota(ctx, maps.Clone(ctx.assignments))
	require.True(t, quota.take(ctx, entries[10:], 1))
	ctx.assign(entries[10:], 1)
	require.Equal(t, 3., quota.movedOutOf[3])
	require.Equal(t, 3., quota.movedInto[1])
	require.True(t, quota.take(ctx, entries[10:11], 3))
	ctx.assign(entries[10:11], 3)
	require.Equal(t, 2., quota.movedOutOf[3])
	require.Equal(t, 2., quota.movedInto[1])
	require.False(t, quota.take(ctx, entries[5:6], 1), "node 1 has no quota left")
}
