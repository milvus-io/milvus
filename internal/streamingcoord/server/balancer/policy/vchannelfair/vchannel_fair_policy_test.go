package vchannelfair

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestVChannelFairPolicy(t *testing.T) {
	paramtable.Init()

	policy := &policy{}
	assert.Equal(t, policy.Name(), "vchannelFair")
	_, err := policy.Balance(balancer.CurrentLayout{})
	assert.Error(t, err)
	expected, err := policy.Balance(newLayout(map[string]int{
		"c1":  2,
		"c3":  2,
		"c4":  2,
		"c2":  3,
		"c5":  3,
		"c6":  3,
		"c7":  3,
		"c8":  -1,
		"c9":  -1,
		"c10": -1,
	}, map[string]map[string]int64{
		"c1": {
			"vc1": 1,
			"vc2": 2,
		},
		"c3": {
			"vc3": 1,
			"vc4": 2,
			"vc5": 3,
		},
		"c5": {
			"vc6": 4,
			"vc7": 5,
			"vc8": 6,
		},
	}, []int64{2, 3}))
	assert.NoError(t, err)
	assert.Equal(t, 10, len(expected.ChannelAssignment))
	assert.NotEqual(t, expected.ChannelAssignment[newChannelID("c3")].Node.ServerID, expected.ChannelAssignment[newChannelID("c1")].Node.ServerID)

	expected, err = policy.Balance(newLayout(map[string]int{
		"c1":  2,
		"c3":  2,
		"c4":  2,
		"c2":  3,
		"c5":  3,
		"c6":  3,
		"c7":  3,
		"c8":  -1,
		"c9":  -1,
		"c10": -1,
	}, map[string]map[string]int64{
		"c1": {
			"vc1": 1,
			"vc2": 2,
		},
		"c3": {
			"vc3": 1,
			"vc4": 2,
			"vc5": 3,
		},
		"c5": {
			"vc6": 4,
			"vc7": 5,
			"vc8": 6,
		},
	}, []int64{1, 2, 3}))
	assert.NoError(t, err)
	assert.Equal(t, 10, len(expected.ChannelAssignment))
	assert.NotEqual(t, expected.ChannelAssignment[newChannelID("c3")].Node.ServerID, expected.ChannelAssignment[newChannelID("c1")].Node.ServerID)
	assert.NotEqual(t, expected.ChannelAssignment[newChannelID("c3")].Node.ServerID, expected.ChannelAssignment[newChannelID("c5")].Node.ServerID)
	assert.NotEqual(t, expected.ChannelAssignment[newChannelID("c5")].Node.ServerID, expected.ChannelAssignment[newChannelID("c1")].Node.ServerID)

	expected, err = policy.Balance(newLayout(map[string]int{
		"c1":  -1,
		"c3":  -1,
		"c4":  -1,
		"c2":  -1,
		"c5":  -1,
		"c6":  -1,
		"c7":  -1,
		"c8":  -1,
		"c9":  -1,
		"c10": -1,
	}, map[string]map[string]int64{
		"c1": {
			"vc1": 1,
			"vc2": 2,
		},
		"c3": {
			"vc3": 1,
			"vc4": 2,
			"vc5": 3,
		},
		"c5": {
			"vc6": 4,
			"vc7": 5,
			"vc8": 6,
		},
	}, []int64{1, 2, 3}))
	assert.NoError(t, err)
	assert.Equal(t, 10, len(expected.ChannelAssignment))
	assert.NotEqual(t, expected.ChannelAssignment[newChannelID("c3")].Node.ServerID, expected.ChannelAssignment[newChannelID("c1")].Node.ServerID)
	assert.NotEqual(t, expected.ChannelAssignment[newChannelID("c3")].Node.ServerID, expected.ChannelAssignment[newChannelID("c5")].Node.ServerID)
	assert.NotEqual(t, expected.ChannelAssignment[newChannelID("c5")].Node.ServerID, expected.ChannelAssignment[newChannelID("c1")].Node.ServerID)
}

func configureSwapTest(t *testing.T, maxStep int, tolerance, antiAffinity string) {
	t.Helper()
	paramtable.Init()
	cfg := &paramtable.Get().StreamingCfg
	for item, value := range map[*paramtable.ParamItem]string{
		&cfg.WALBalancerPolicyVChannelFairPChannelWeight:     "0.4",
		&cfg.WALBalancerPolicyVChannelFairVChannelWeight:     "0.3",
		&cfg.WALBalancerPolicyVChannelFairAntiAffinityWeight: antiAffinity,
		&cfg.WALBalancerPolicyVChannelFairRebalanceTolerance: tolerance,
		&cfg.WALBalancerPolicyVChannelFairRebalanceMaxStep:   fmt.Sprint(maxStep),
	} {
		old := item.SwapTempValue(value)
		t.Cleanup(func() { item.SwapTempValue(old) })
	}
}

func newSwapTestLayout() balancer.CurrentLayout {
	channels := make(map[string]int)
	for i := 0; i < 16; i++ {
		channels[fmt.Sprintf("p%02d", i)] = i/8 + 1
	}
	layout := newLayout(channels, map[string]map[string]int64{
		"p00": {"v0": 1},
		"p01": {"v1": 1},
		"p08": {"v2": 2},
		"p09": {"v3": 2},
	}, []int64{1, 2})
	for i, id := range layout.GetAllPChannelsSortedByVChannelCountDesc() {
		info := layout.Channels[id]
		info.Term = int64(i + 5)
		info.WALReplicaID = int64(i + 100)
		layout.Channels[id] = info
	}
	// Include a nondefault access mode to verify that only ownership changes.
	layout.ExpectedAccessMode[newChannelID("p08")] = types.AccessModeRO
	return layout
}

func requireSwapOwners(t *testing.T, layout balancer.CurrentLayout, expected balancer.ExpectedLayout, changed ...string) {
	t.Helper()
	require.Len(t, expected.ChannelAssignment, len(layout.Channels))
	changedIDs := make(map[string]bool, len(changed))
	for _, id := range changed {
		changedIDs[id] = true
	}
	for id, info := range layout.Channels {
		assignment, ok := expected.ChannelAssignment[id]
		require.True(t, ok, id.String())
		info.Term++
		info.AccessMode = layout.ExpectedAccessMode[id]
		require.Equal(t, info, assignment.Channel)
		if changedIDs[id.Name] {
			require.NotEqual(t, layout.ChannelsToNodes[id], assignment.Node.ServerID, id.String())
		} else {
			require.Equal(t, layout.ChannelsToNodes[id], assignment.Node.ServerID, id.String())
		}
	}
}

func TestRebalanceWithEmptyPChannels(t *testing.T) {
	configureSwapTest(t, 2, "0.01", "0.01")
	layout := newSwapTestLayout()
	expected, err := (&policy{}).Balance(layout)
	require.NoError(t, err)
	requireSwapOwners(t, layout, expected, "p00", "p08")
	require.Equal(t, map[int64]int{1: 8, 2: 8}, countByServerID(expected))

	vchannels := make(map[int64]int)
	collections := make(map[int64]map[int64]int)
	for id, assignment := range expected.ChannelAssignment {
		node := assignment.Node.ServerID
		if collections[node] == nil {
			collections[node] = make(map[int64]int)
		}
		for _, collection := range layout.Stats[id].VChannels {
			vchannels[node]++
			collections[node][collection]++
		}
	}
	require.Equal(t, map[int64]int{1: 2, 2: 2}, vchannels)
	for _, counts := range collections {
		require.Equal(t, map[int64]int{1: 1, 2: 1}, counts)
	}
}

func TestRebalanceSwapStable(t *testing.T) {
	configureSwapTest(t, 2, "0.01", "0.01")
	layout := newSwapTestLayout()
	p := &policy{}
	first, err := p.Balance(layout)
	require.NoError(t, err)
	requireSwapOwners(t, layout, first, "p00", "p08")
	for id, assignment := range first.ChannelAssignment {
		layout.ChannelsToNodes[id] = assignment.Node.ServerID
	}
	second, err := p.Balance(layout)
	require.NoError(t, err)
	require.Equal(t, first, second)
}

func TestRebalanceSwapDeterministic(t *testing.T) {
	configureSwapTest(t, 2, "0.01", "0.01")
	p := &policy{}
	for range 30 {
		layout := newSwapTestLayout()
		expected, err := p.Balance(layout)
		require.NoError(t, err)
		requireSwapOwners(t, layout, expected, "p00", "p08")
	}
}

func TestRebalanceSwapMaxStep(t *testing.T) {
	for _, step := range []int{0, 1, 2, 3} {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			configureSwapTest(t, step, "0.01", "0.01")
			layout := newSwapTestLayout()
			expected, err := (&policy{}).Balance(layout)
			require.NoError(t, err)
			if step >= 2 {
				requireSwapOwners(t, layout, expected, "p00", "p08")
			} else {
				requireSwapOwners(t, layout, expected)
			}
		})
	}
}

func TestRebalanceSwapTolerance(t *testing.T) {
	for _, tc := range []struct {
		tolerance string
		swap      bool
	}{
		{tolerance: "0.039", swap: true},
		{tolerance: "0.04"},
		{tolerance: "0.041"},
	} {
		t.Run(tc.tolerance, func(t *testing.T) {
			configureSwapTest(t, 2, tc.tolerance, "0.01")
			layout := newSwapTestLayout()
			expected, err := (&policy{}).Balance(layout)
			require.NoError(t, err)
			if tc.swap {
				requireSwapOwners(t, layout, expected, "p00", "p08")
			} else {
				requireSwapOwners(t, layout, expected)
			}
		})
	}
}

func TestRebalanceSwapToleranceRounding(t *testing.T) {
	layout := newLayout(map[string]int{
		"a": 1, "a1": 1, "ae": 1,
		"b": 2, "b1": 2, "be": 2,
	}, map[string]map[string]int64{
		"a":  {"v0": 1, "v1": 2, "v2": 3},
		"a1": {"v3": 1, "v4": 3, "v5": 4},
		"b":  {"v6": 3, "v7": 4, "v8": 5},
		"b1": {"v9": 4, "v10": 5, "v11": 6},
	}, []int64{1, 2})
	layout.PendingWriters = typeutil.NewSet(newChannelID("a1"), newChannelID("b1"))

	symmetric := newLayout(map[string]int{
		"a": 1, "a1": 1,
		"b": 2, "b1": 2,
	}, map[string]map[string]int64{
		"a":  {"v0": 0, "v1": 1},
		"a1": {"v2": 0, "v3": 1, "v4": 2},
		"b":  {"v5": 0, "v6": 1},
		"b1": {"v7": 0, "v8": 1, "v9": 2},
	}, []int64{1, 2})

	for _, tc := range []struct {
		name      string
		layout    balancer.CurrentLayout
		tolerance string
		weight    string
		swap      bool
	}{
		{name: "equal tolerance", layout: layout, tolerance: "0.01", weight: "0.01"},
		{name: "above tolerance by 1e-6", layout: layout, tolerance: "0.01", weight: "0.010001", swap: true},
		{name: "symmetric zero tolerance", layout: symmetric, tolerance: "0", weight: "0.01"},
		{name: "small weight", layout: layout, tolerance: "0", weight: "0.00000000000001", swap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configureSwapTest(t, 2, tc.tolerance, tc.weight)
			p := newExpectedLayoutForVChannelFairPolicy(tc.layout, newVChannelFairPolicyConfig())
			sorted := tc.layout.GetAllPChannelsSortedByVChannelCountDesc()
			for _, id := range sorted {
				p.Assign(id, tc.layout.ChannelsToNodes[id])
			}
			swapped, ok := p.findBestChannelSwap(p.AssignmentSnapshot(), sorted)
			require.Equal(t, tc.swap, ok)
			if ok {
				requireSwapOwners(t, tc.layout, balancer.ExpectedLayout{ChannelAssignment: swapped.Assignments}, "a", "b")
			}
		})
	}
}

func TestRebalanceSwapEligibility(t *testing.T) {
	configureSwapTest(t, 2, "0.01", "0.01")
	for _, tc := range []struct {
		name  string
		block func(*balancer.CurrentLayout)
	}{
		{
			name: "disabled",
			block: func(l *balancer.CurrentLayout) {
				l.Config.AllowRebalance = false
			},
		},
		{
			name: "pending writers",
			block: func(l *balancer.CurrentLayout) {
				l.PendingWriters = typeutil.NewSet(newChannelID("p00"), newChannelID("p01"))
			},
		},
		{
			name: "recent assignment",
			block: func(l *balancer.CurrentLayout) {
				l.Config.MinRebalanceIntervalThreshold = time.Hour
				for _, name := range []string{"p00", "p01"} {
					id := newChannelID(name)
					stats := l.Stats[id]
					stats.LastAssignTimestamp = time.Now()
					l.Stats[id] = stats
				}
			},
		},
		{
			name: "recovery lag",
			block: func(l *balancer.CurrentLayout) {
				node := l.AllNodesInfo[1]
				node.Metrics.WALMetrics = make(map[types.ChannelID]types.WALMetrics)
				for _, name := range []string{"p00", "p01"} {
					node.Metrics.WALMetrics[newChannelID(name)] = types.RWWALMetrics{
						MVCCTimeTick:     tsoutil.ComposeTS(3000, 0),
						RecoveryTimeTick: tsoutil.ComposeTS(1000, 0),
					}
				}
				l.AllNodesInfo[1] = node
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := newSwapTestLayout()
			tc.block(&layout)
			require.False(t, layout.AllowRebalance(newChannelID("p00")))
			require.False(t, layout.AllowRebalance(newChannelID("p01")))
			expected, err := (&policy{}).Balance(layout)
			require.NoError(t, err)
			requireSwapOwners(t, layout, expected)
		})
	}

	// An eligible alternative remains when only the first choice is pending.
	layout := newSwapTestLayout()
	layout.PendingWriters = typeutil.NewSet(newChannelID("p00"))
	expected, err := (&policy{}).Balance(layout)
	require.NoError(t, err)
	requireSwapOwners(t, layout, expected, "p01", "p08")
}

func TestRebalanceSwapOddChannels(t *testing.T) {
	configureSwapTest(t, 2, "0.01", "0.01")
	layout := newSwapTestLayout()
	id := newChannelID("p15")
	delete(layout.Channels, id)
	delete(layout.ChannelsToNodes, id)
	delete(layout.Stats, id)
	delete(layout.ExpectedAccessMode, id)
	expected, err := (&policy{}).Balance(layout)
	require.NoError(t, err)
	requireSwapOwners(t, layout, expected, "p00", "p08")
	require.Equal(t, map[int64]int{1: 8, 2: 7}, countByServerID(expected))
}

func TestRebalanceSwapMultipleCollections(t *testing.T) {
	configureSwapTest(t, 2, "0.01", "0.01")
	layout := newLayout(map[string]int{
		"a": 1, "a1": 1, "a2": 1,
		"b": 2, "b1": 2, "b2": 2,
	}, map[string]map[string]int64{
		"a":  {"v0": 1, "v1": 2},
		"a1": {"v2": 1, "v3": 2},
		"a2": {"v4": 5, "v5": 6},
		"b":  {"v6": 3, "v7": 4},
		"b1": {"v8": 1, "v9": 2},
		"b2": {"v10": 1, "v11": 2},
	}, []int64{1, 2})
	layout.PendingWriters = typeutil.NewSet(newChannelID("a1"), newChannelID("a2"), newChannelID("b1"), newChannelID("b2"))
	affinity := newPChannelAffinity(layout.Stats)
	a, b := newChannelID("a"), newChannelID("b")
	gainOnA := affinity.MustGetAffinity(b, newChannelID("a1")) - affinity.MustGetAffinity(a, newChannelID("a1"))
	lossOnB := affinity.MustGetAffinity(b, newChannelID("b1")) - affinity.MustGetAffinity(a, newChannelID("b1")) +
		affinity.MustGetAffinity(b, newChannelID("b2")) - affinity.MustGetAffinity(a, newChannelID("b2"))
	require.Equal(t, 2.0, gainOnA)
	require.Equal(t, 4.0, lossOnB)
	expected, err := (&policy{}).Balance(layout)
	require.NoError(t, err)
	requireSwapOwners(t, layout, expected)
}

func TestRebalanceSwapNoImprovement(t *testing.T) {
	for _, name := range []string{"already separated", "empty only", "single node", "zero anti-affinity"} {
		t.Run(name, func(t *testing.T) {
			weight := "0.01"
			layout := newSwapTestLayout()
			switch name {
			case "already separated":
				layout.ChannelsToNodes[newChannelID("p00")] = 2
				layout.ChannelsToNodes[newChannelID("p08")] = 1
			case "empty only":
				for id, stats := range layout.Stats {
					stats.VChannels = nil
					layout.Stats[id] = stats
				}
			case "single node":
				delete(layout.AllNodesInfo, 2)
				for id := range layout.ChannelsToNodes {
					layout.ChannelsToNodes[id] = 1
				}
			case "zero anti-affinity":
				weight = "0"
			}
			configureSwapTest(t, 2, "0.01", weight)
			expected, err := (&policy{}).Balance(layout)
			require.NoError(t, err)
			requireSwapOwners(t, layout, expected)
		})
	}
}
