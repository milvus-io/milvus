package routing

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
)

func TestBreakerSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewCircuitBreaker(CircuitBreakerConfig{MaxNodes: 1, MaxViews: 1})
		require.Equal(t, DefaultRoutingWait, b.Config().MaxRoutingWait)
		start := time.Now()
		a := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "a"}}
		other := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "other"}}
		expires, ok := b.ExcludeView(a, start)
		require.True(t, ok)
		require.Equal(t, start.Add(time.Minute), expires)
		require.True(t, b.HasChangedSince("a", 0))
		require.False(t, b.HasChangedSince("other", 0))
		time.Sleep(time.Second)
		duplicate, ok := b.ExcludeView(a, time.Now())
		require.True(t, ok)
		require.Equal(t, expires, duplicate)
		b.ExcludeView(other, time.Now())
		require.Empty(t, b.Snapshot("a").ExcludedViews)
		removal, restore := context.WithCancel(t.Context())
		defer restore()
		gone, ok := b.ExcludeGoneNode(1, removal, time.Now())
		require.True(t, ok)
		local, ok := b.ExcludeGoneNode(2, nil, time.Now())
		require.True(t, ok)
		require.False(t, local.Expired(time.Now()))
		snapshot := b.Snapshot("other")
		require.Equal(t, time.Now(), snapshot.AsOf)
		require.Equal(t, []int64{1}, snapshot.GoneNodes)
		require.Equal(t, []qviews.QueryViewKey{other}, snapshot.ExcludedViews)
		require.Equal(t, time.Now().Add(time.Minute), snapshot.NextExpiry)
		b.ExcludeGoneNode(1, nil, time.Now())
		require.False(t, b.HasChangedSince("other", snapshot.Seq))
		restore()
		synctest.Wait()
		require.True(t, gone.Expired(time.Now()))
		require.Empty(t, b.Snapshot("a").GoneNodes)
		time.Sleep(time.Minute)
		_, ok = b.ExcludeView(a, start)
		require.False(t, ok)
		b.ExcludeView(other, time.Now())
		b.ExcludeGoneNode(3, nil, time.Now())
		time.Sleep(5 * time.Minute)
		_, ok = b.ExcludeGoneNode(3, nil, start)
		require.False(t, ok)
		snapshot = b.Snapshot("other")
		require.Empty(t, snapshot.GoneNodes)
		require.Empty(t, snapshot.ExcludedViews)
		require.Zero(t, snapshot.NextExpiry)
	})
}
