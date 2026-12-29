package routing

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
)

func TestQNStoreBoundsAndLifetime(t *testing.T) {
	const decay = 10 * time.Second
	now := time.Now()
	s := NewQNStats()
	end := s.BeginNode(7, now, decay)
	const finePerShard, qnShardCount = 256, 64
	for i := int64(1); i <= finePerShard+10; i++ {
		id := i * qnShardCount
		s.RecordSuccess(QNKey{id, 7}, now.Add(-time.Second), now, decay)
		s.RecordShard(id, now, time.Second, decay)
	}
	checkSizes := func(fine, samples int) {
		t.Helper()
		var f, n int
		for i := int64(1); i <= finePerShard+10; i++ {
			id := i * qnShardCount
			if _, ok := s.ReadFine(QNKey{id, 7}, now, decay); ok {
				f++
			}
			if _, ok := s.P99(id, now); ok {
				n++
			}
		}
		require.Equal(t, fine, f)
		require.Equal(t, samples, n)
	}
	checkSizes(finePerShard, 16)
	id := int64((finePerShard + 10) * qnShardCount)
	require.True(t, s.AllowHedge(id, now, 0.9))
	for range 10 {
		s.RecordHedge(id, now, false, decay)
	}
	require.False(t, s.AllowHedge(id, now, 0.9))
	require.True(t, s.AllowHedge(id, now, 0.01))
	require.True(t, s.AllowHedge(id, now.Add(time.Minute), 0.9))
	require.True(t, s.Estimate(QNKey{1, 7}, now, decay).Known)
	s.MaybeCleanup(now.Add(4*time.Minute), decay)
	checkSizes(0, 0)
	require.Equal(t, 1, s.Estimate(QNKey{1, 7}, now, decay).Inflight)
	end()
	s.MaybeCleanup(now.Add(4*time.Minute+time.Second), decay)
	_, ok := s.ReadNode(7, now, decay)
	require.True(t, ok)
	s.MaybeCleanup(now.Add(5*time.Minute), decay)
	_, ok = s.ReadNode(7, now, decay)
	require.False(t, ok)
	require.Equal(t, 6*time.Minute, ha.IdleTTL(time.Minute))
	ctx, cancel := context.WithDeadline(t.Context(), now.Add(time.Second))
	defer cancel()
	require.Equal(t, time.Second, ha.AttemptPenalty(ctx, now, now))
}

func TestQNConcurrentCleanup(t *testing.T) {
	s := NewQNStats()
	now := time.Now()
	const decay = time.Second
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 100 {
				id := int64((i*100 + j + 1) * 64)
				k := QNKey{id, 1}
				end := s.BeginNode(1, now, decay)
				s.RecordSuccess(k, now, now, decay)
				s.RecordShard(id, now, time.Millisecond, decay)
				s.RecordHedge(id, now, true, decay)
				s.P99(id, now)
				s.AllowHedge(id, now, 0.3)
				s.MaybeCleanup(now.Add(time.Duration(j+1)*4*time.Minute), decay)
				assert.Positive(t, s.Estimate(k, now, decay).Inflight)
				end()
			}
		})
	}
	wg.Wait()
	require.Zero(t, s.Estimate(QNKey{1, 1}, now, decay).Inflight)
}
