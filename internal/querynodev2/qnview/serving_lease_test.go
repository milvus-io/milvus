//go:build test && dynamic

package qnview

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
)

// captureTimers mocks time.AfterFunc on the current goroutine so lease timers
// can be fired deterministically instead of waiting for wall-clock expiry.
func captureTimers(t *testing.T) *[]func() {
	t.Helper()
	var callbacks []func()
	patch := mockey.Mock(time.AfterFunc).IncludeCurrentGoRoutine().To(func(_ time.Duration, fn func()) *time.Timer {
		callbacks = append(callbacks, fn)
		timer := time.NewTimer(time.Hour)
		t.Cleanup(func() { timer.Stop() })
		return timer
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return &callbacks
}

func readyQNView(t *testing.T, mgr *mockSegmentManager, h *QNQueryViewHandler) (qviews.QueryViewKey, *reportCollector) {
	t.Helper()
	rc := &reportCollector{}
	view := newPreparingQNView(1, 1)
	key := view.QueryViewKey()
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
	req, ok := mgr.getAcquired(key)
	require.True(t, ok)
	req.OnReady(map[int64][]int64{10: {1000, 1001}, 20: {2000}})
	return key, rc
}

// A Coord Dropped push must not tear the view down while the serving lease
// protects the search→requery window: the view stays Ready and acquirable, and
// a requery renews the lease. Only lease expiry delivers the drop and releases.
func TestQNServingLeaseDefersDropUntilExpiry(t *testing.T) {
	mgr := newMockSegmentManager()
	h := NewQNQueryViewHandler(mgr)
	h.leaseDuration = time.Minute

	key, rc := readyQNView(t, mgr, h)
	lease, err := h.AcquireReadyView(context.Background(), key.ShardID, key.QueryViewVersion)
	require.NoError(t, err)
	lease.Release()

	shard := h.shards[key.ShardID]
	entry := shard.views[key.QueryViewVersion]
	deadline := entry.leaseExpireAt
	require.True(t, deadline.After(time.Now()))

	callbacks := captureTimers(t)

	// Dropped push: deferred, the view keeps serving.
	h.ApplyViews([]handler.ApplyView{{View: newDroppedQNView(1, 1), OnReport: rc.onReport}})
	require.True(t, entry.dropPending)
	require.Equal(t, qviews.QueryViewStateReady, entry.sm.State())
	require.Equal(t, 0, mgr.releasedCount())
	require.Len(t, *callbacks, 1)

	// A requery within the window re-acquires the same Ready view and renews.
	requery, err := h.AcquireReadyView(context.Background(), key.ShardID, key.QueryViewVersion)
	require.NoError(t, err)
	require.True(t, entry.leaseExpireAt.After(deadline))
	requery.Release()

	// Original deadline fires: renewal must keep the view serving.
	(*callbacks)[0]()
	require.Equal(t, qviews.QueryViewStateReady, entry.sm.State())
	require.Equal(t, 0, mgr.releasedCount())
	require.Len(t, *callbacks, 2)

	// Expire the lease: the pending drop is delivered and segments released.
	shard.mu.Lock()
	entry.leaseExpireAt = time.Now().Add(-time.Second)
	shard.mu.Unlock()
	(*callbacks)[1]()
	require.Equal(t, qviews.QueryViewStateDropping, entry.sm.State())
	require.Equal(t, 1, mgr.releasedCount())
	mgr.invokeReleaseCallback(key)
	require.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
}

// Without another request, the deferred drop completes once the lease expires.
func TestQNServingLeaseExpiryWithoutAnotherRequest(t *testing.T) {
	mgr := newMockSegmentManager()
	h := NewQNQueryViewHandler(mgr)
	h.leaseDuration = 40 * time.Millisecond

	key, rc := readyQNView(t, mgr, h)
	lease, err := h.AcquireReadyView(context.Background(), key.ShardID, key.QueryViewVersion)
	require.NoError(t, err)
	lease.Release()

	h.ApplyViews([]handler.ApplyView{{View: newDroppedQNView(1, 1), OnReport: rc.onReport}})
	require.Equal(t, 0, mgr.releasedCount())
	require.Eventually(t, func() bool { return mgr.releasedCount() == 1 }, 3*time.Second, time.Millisecond)
	mgr.invokeReleaseCallback(key)
	require.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
}

// A disabled lease never defers: an active call still gates the drop, but the
// last release delivers it immediately.
func TestQNServingLeaseDisabledReleasesImmediately(t *testing.T) {
	mgr := newMockSegmentManager()
	h := NewQNQueryViewHandler(mgr)
	h.leaseDuration = 0

	key, rc := readyQNView(t, mgr, h)
	lease, err := h.AcquireReadyView(context.Background(), key.ShardID, key.QueryViewVersion)
	require.NoError(t, err)

	h.ApplyViews([]handler.ApplyView{{View: newDroppedQNView(1, 1), OnReport: rc.onReport}})
	require.Equal(t, qviews.QueryViewStateReady, entryFor(t, h, key).sm.State())
	require.Equal(t, 0, mgr.releasedCount(), "an active call still gates the drop")

	lease.Release()
	require.Equal(t, qviews.QueryViewStateDropping, entryFor(t, h, key).sm.State())
	require.Equal(t, 1, mgr.releasedCount(), "no timed retention when the lease is disabled")
	mgr.invokeReleaseCallback(key)
	require.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
}

// Shutdown bypasses the serving lease: a deferred drop completes immediately.
func TestQNServingLeaseStoppingReleasesDeferredDrop(t *testing.T) {
	mgr := newMockSegmentManager()
	h := NewQNQueryViewHandler(mgr)
	h.leaseDuration = time.Minute

	key, rc := readyQNView(t, mgr, h)
	lease, err := h.AcquireReadyView(context.Background(), key.ShardID, key.QueryViewVersion)
	require.NoError(t, err)
	lease.Release()

	h.ApplyViews([]handler.ApplyView{{View: newDroppedQNView(1, 1), OnReport: rc.onReport}})
	require.Equal(t, 0, mgr.releasedCount(), "deferred by the serving lease")

	h.beginStopping()
	require.Equal(t, 1, mgr.releasedCount(), "shutdown must not wait for the lease")
	mgr.invokeReleaseCallback(key)
	require.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
}

func entryFor(t *testing.T, h *QNQueryViewHandler, key qviews.QueryViewKey) *qnViewEntry {
	t.Helper()
	shard := h.shards[key.ShardID]
	require.NotNil(t, shard)
	entry := shard.views[key.QueryViewVersion]
	require.NotNil(t, entry)
	return entry
}
