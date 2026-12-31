package balancer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSlowStartRecovery(t *testing.T) {
	const size int64 = 100_000
	id := cacheShard(1, 10)
	v := qviews.DataVersion{StreamingVersion: 1}
	start := time.Unix(100, 0)
	original := map[int64]int64{}
	data := map[int64]*SegmentDataView{}
	rows := map[int64]int64{}
	var ids []int64
	for i := int64(1); i <= 360; i++ {
		ids = append(ids, i)
		original[i] = (i-1)/120 + 1
		data[i] = &SegmentDataView{SegmentID: i, PartitionID: 1, LogicalSize: size}
		rows[i] = size
	}
	runBatch := func(t *testing.T, dirty qviews.ShardID, policy *DefaultBalancePolicy, tick int, first, last int64, owners map[int64]int64) map[int64]int64 {
		t.Helper()
		c := newTestCache(cfgFor(1, 10, []int64{1}, nil))
		defer c.Close()
		for n := first; n <= last; n++ {
			publishTestNodes(c, &NodeInfo{NodeID: n, Alive: true, ResourceGroup: "rg1"})
		}
		publishTestData(c, 1, v, data, shardDataView(id.VChannel, 1, ids...))
		var ps []testSegmentPlacement
		for _, i := range ids {
			ps = append(ps, placement(i, 1, owners[i], coordview.SegmentStateUp))
		}
		c.PublishShard(id, withSegmentRows(upStats(v, ps...), rows))
		snap := newPlanningContext(c)
		snap.config = DefaultBalanceConfig()
		snap.config.SlowStartWindow = 10 * time.Second
		snap.priorityNow = start.Add(time.Duration(tick) * time.Second)
		snap.boundedBatch = true
		result := policy.Plan(snap, []qviews.ShardID{dirty})
		require.Empty(t, result.Retries)
		require.Empty(t, result.Releases)
		if b := result.Prepares[id]; b != nil {
			return assignmentsFromBuilder(b)
		}
		return owners
	}
	plan := func(t *testing.T, policy *DefaultBalancePolicy, tick int, first, last int64, owners map[int64]int64) map[int64]int64 {
		t.Helper()
		return runBatch(t, id, policy, tick, first, last, owners)
	}
	p := NewDefaultBalancePolicy()
	plan(t, p, -1, 1, 3, original)
	countNew := func(owners map[int64]int64) int {
		count := 0
		for _, node := range owners {
			if node == 4 {
				count++
			}
		}
		return count
	}
	first := countNew(plan(t, p, 0, 1, 4, original))
	baseline := countNew(plan(t, NewDefaultBalancePolicy(), 0, 1, 4, original))
	require.Less(t, first, baseline)
	require.Equal(t, float64(120*size), p.slow.ramps[4].load)
	require.Equal(t, baseline, countNew(plan(t, p, 10, 1, 4, original)))
	require.Empty(t, p.slow.ramps)

	// Simultaneous join and loss. A fresh policy has no ramp and serves as
	// the control for every mandatory destination, not just the total count.
	p = NewDefaultBalancePolicy()
	plan(t, p, -1, 1, 3, original)
	recovered := plan(t, p, 0, 2, 4, original)
	require.Equal(t, plan(t, NewDefaultBalancePolicy(), 0, 2, 4, original), recovered)
	require.Len(t, recovered, len(ids))
	for _, i := range ids {
		require.Contains(t, []int64{2, 3, 4}, recovered[i])
	}
	require.Equal(t, recovered, plan(t, p, 1, 2, 4, recovered))
	require.Less(t, p.slow.ramps[4].load, float64(120*size))

	t.Run("discarded prepare", func(t *testing.T) {
		policy := NewDefaultBalancePolicy()
		plan(t, policy, -1, 1, 3, original)
		// Drop the proposal, as when EnsureIf rejects a stale load.
		plan(t, policy, 0, 2, 4, original)
		require.Equal(t, float64(120*size), policy.slow.ramps[4].load)
		retry := plan(t, policy, 1, 2, 4, original)
		require.Equal(t, recovered, retry)
		require.Equal(t, float64(120*size), policy.slow.ramps[4].load)
		require.Equal(t, retry, plan(t, policy, 2, 2, 4, retry))
	})
	t.Run("loss seen by earlier batch", func(t *testing.T) {
		policy := NewDefaultBalancePolicy()
		plan(t, policy, -1, 1, 3, original)
		// A different dirty shard consumes the topology event.
		runBatch(t, cacheShard(999, 9990), policy, 0, 2, 4, original)
		next := plan(t, policy, 1, 2, 4, original)
		require.Equal(t, recovered, next)
		after := plan(t, policy, 2, 2, 4, next)
		require.Equal(t, next, after, "recovery must not cause reverse migration")
		require.Less(t, policy.slow.ramps[4].load, float64(120*size))
	})
}

func TestSlowStartRebasePreservesDeadline(t *testing.T) {
	now := time.Unix(100, 0)
	end := now.Add(10 * time.Second)
	s := slowStart{members: map[int64]string{1: "a", 2: "a", 3: "a", 4: "b"}, ramps: map[int64]loadRamp{
		2: {now, end, 100}, 3: {now, end, 100}, 4: {now, end, 100},
	}}
	rows := map[int64]int64{1: 100, 2: 80, 3: 10, 4: 40}
	preview := s.project(now.Add(2*time.Second), rows, map[string]bool{"a": true, "b": true}, false)
	require.Equal(t, float64(20), preview.byNode[2])
	require.NotContains(t, preview.byNode, int64(4))
	require.Equal(t, float64(100), s.ramps[2].load)
	require.Contains(t, s.ramps, int64(4))
	loads := s.project(now.Add(2*time.Second), rows, map[string]bool{"a": true}, true)
	require.Equal(t, map[int64]float64{2: 20, 3: 80, 4: 80}, loads.byNode)
	require.Equal(t, float64(100), loads.byGroup["a"])
	require.Equal(t, float64(10), s.ramps[2].at(now.Add(6*time.Second)))
	require.Zero(t, s.ramps[2].at(end))
	s.project(now.Add(3*time.Second), rows, map[string]bool{"b": true}, true)
	require.NotContains(t, s.ramps, int64(4))
}

func TestSlowStartConfig(t *testing.T) {
	params := &paramtable.ComponentParam{}
	base := paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{}))
	require.NoError(t, base.Save("localStorage.path", t.TempDir()))
	params.Init(base)
	cache := newTestCache(cfgFor(1, 10, []int64{1}, nil))
	defer cache.Close()
	b := NewDefaultBalancer(cache, nil, nil, nil)
	stop := b.watchBalanceConfig(t.Context(), params)
	defer stop()
	key := params.QueryViewCfg.BalancerSlowStartWindow.Key
	require.Zero(t, cache.GetBalanceConfig().SlowStartWindow)
	for _, value := range []string{"1m", "-1s", "invalid"} {
		require.NoError(t, params.Save(key, value))
		require.Equal(t, time.Minute, cache.GetBalanceConfig().SlowStartWindow)
	}
	require.NoError(t, params.Reset(key))
	require.Zero(t, cache.GetBalanceConfig().SlowStartWindow)
}
