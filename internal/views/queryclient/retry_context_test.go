package queryclient

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryRetryContextWholeAndShardBudgets(t *testing.T) {
	retry := NewQueryRetryContext()
	require.Nil(t, QueryRetryContextFromContext(t.Context()))
	ctx := WithQueryRetryContext(t.Context(), retry)
	require.Same(t, retry, QueryRetryContextFromContext(ctx))
	key := logicalShard{1, "p_1v0"}
	channels := []string{"p_1v1", key.vchannel}
	require.False(t, retry.bypassHandoff(key))
	require.True(t, retry.consumeShard(key, false))
	require.True(t, retry.consumeShard(key, true))
	require.True(t, retry.TryBeginWholeRetry(1, channels))
	require.True(t, retry.bypassHandoff(logicalShard{1, "p_1v1"}))
	require.False(t, retry.consumeShard(key, true), "a whole retry cannot buy a second switch")
	require.True(t, retry.consumeShard(key, false))
	require.True(t, retry.consumeShard(key, false))
	require.Equal(t, 4, retry.ShardAttempts(1, key.vchannel))
	require.False(t, retry.consumeShard(key, false))
	require.False(t, retry.CanRetryWhole(channels))
	require.False(t, retry.TryBeginWholeRetry(1, channels))
	require.True(t, retry.CanRetryWhole(channels[:1]))
	require.True(t, retry.consumeShard(logicalShard{2, key.vchannel}, false), "equal channel strings do not share collection budgets")
	require.True(t, retry.TryBeginWholeRetry(2, channels))
	require.False(t, retry.CanRetryWhole(channels))
}

func TestConcurrentShardBudget(t *testing.T) {
	retry := NewQueryRetryContext()
	key := logicalShard{1, "p_1v0"}
	var workers sync.WaitGroup
	var accepted atomic.Int32
	for range 32 {
		workers.Go(func() {
			if retry.consumeShard(key, false) {
				accepted.Add(1)
			}
		})
	}
	workers.Wait()
	require.EqualValues(t, 4, accepted.Load())
	require.False(t, retry.CanRetryWhole([]string{key.vchannel}))
}

func TestRoutingWaitBudgetAcrossConcurrentShardsAndRounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewQueryRetryContext()
		ctx := WithQueryRetryContext(t.Context(), r)
		b := NewCircuitBreaker(CircuitBreakerConfig{})
		a := beginRoutingAttempt(ctx, b, "a", nil, nil)
		other := beginRoutingAttempt(ctx, b, "b", nil, nil)
		excluded := viewerror.NewAllCandidatesExcluded()
		done := make(chan error, 2)
		start := time.Now()
		for _, route := range []*routingAttempt{a, other} {
			go func() { done <- route.waitForAdmission(ctx, excluded, 1) }()
		}
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		require.Equal(t, time.Second, time.Since(start))
		require.Equal(t, 4*time.Second, r.routingWaitBudget)
		time.Sleep(10 * time.Second)
		require.True(t, r.TryBeginWholeRetry(1, []string{"a", "b"}))
		for range 3 {
			require.NoError(t, a.waitForAdmission(ctx, excluded, 1))
		}
		require.ErrorIs(t, other.waitForAdmission(ctx, excluded, 1), excluded)
		require.True(t, r.RoutingWaitExhausted())
		require.False(t, r.CanRetryWhole([]string{"a"}))
		require.Zero(t, r.ShardAttempts(1, "a"))
		require.True(t, IsAllCandidatesExcluded(ToMilvusError(excluded)))
		require.Zero(t, r.ShardAttempts(1, "b"))
	})
}

func TestTierTwoInvalidatesConcurrentPlanUntilPickerChange(t *testing.T) {
	for _, err := range []error{status.Error(codes.Unavailable, "lost"), picker.ErrSubConnNotReady, viewerror.NewOnShutdownError("draining"), viewerror.NewNotPrimaryError("new node")} {
		t.Run(err.Error(), func(t *testing.T) {
			b := NewCircuitBreaker(CircuitBreakerConfig{})
			r := NewQueryRetryContext()
			ctx := WithQueryRetryContext(t.Context(), r)
			revision := make(chan struct{})
			first := beginRoutingAttempt(ctx, b, "a", nil, revision)
			other := beginRoutingAttempt(ctx, b, "b", nil, revision)
			require.False(t, other.stale())
			observeWorkerFailure(ctx, b, first.newObservation(0, false), qviews.NewQueryNode(11), breakerTestKey("a", 1, 1, 1), time.Now(), err)
			require.True(t, other.stale())
			require.True(t, r.WorkerAttributedFailure())
			require.Empty(t, b.Snapshot("").GoneNodes)
			require.Empty(t, b.Snapshot("a").ExcludedViews)
			_, isolated := beginBreakerTest(t, b, "a")
			require.Empty(t, isolated.constraints.GetExcludedQueryNodeIds())
			require.True(t, r.TryBeginWholeRetry(1, []string{"a", "b"}))
			require.False(t, r.WorkerAttributedFailure())
			next := beginRoutingAttempt(ctx, b, "b", nil, revision)
			require.Equal(t, []int64{11}, next.constraints.GetExcludedQueryNodeIds())
			observeWorkerFailure(ctx, b, first.newObservation(0, false), qviews.NewQueryNode(11), qviews.QueryViewKey{}, time.Now(), err)
			require.False(t, next.stale(), "duplicate failures cannot invalidate an identical plan")
			close(revision)
			fresh := beginRoutingAttempt(ctx, b, "b", nil, nil)
			require.Empty(t, fresh.constraints.GetExcludedQueryNodeIds())
			observeWorkerFailure(ctx, b, first.newObservation(0, false), qviews.NewQueryNode(11), qviews.QueryViewKey{}, time.Now(), err)
			require.Empty(t, r.failedNodes, "a late observation carries the old revision")
		})
	}
}

func TestGoneSessionReappearanceInvalidatesLateFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewCircuitBreaker(CircuitBreakerConfig{MaxNodes: 1})
		ctx, a := beginBreakerTest(t, b, "a")
		node := qviews.NewQueryNode(11)
		removed, reappear := context.WithCancel(t.Context())
		failure := &viewerror.NodeSessionUnavailable{NodeID: 11, Cause: picker.ErrSubConnNotExist, Gone: true, Removal: removed}
		started := time.Now()
		observeWorkerFailure(ctx, b, a.newObservation(0, false), node, qviews.QueryViewKey{}, started, failure)
		observeWorkerFailure(ctx, b, a.newObservation(0, false), node, qviews.QueryViewKey{}, started, &viewerror.NodeSessionUnavailable{Cause: picker.ErrSubConnNotReady})
		_, next := beginBreakerTest(t, b, "b")
		require.Equal(t, []int64{11}, next.constraints.GetExcludedQueryNodeIds())
		time.Sleep(time.Second)
		reappear()
		synctest.Wait()
		require.Empty(t, b.Snapshot("").GoneNodes)
		observeWorkerFailure(ctx, b, a.newObservation(0, false), node, qviews.QueryViewKey{}, started, failure)
		fresh := beginRoutingAttempt(ctx, b, "b", nil, nil)
		require.Empty(t, fresh.constraints.GetExcludedQueryNodeIds())
		require.Empty(t, b.Snapshot("").GoneNodes)
		removedAgain, cancel := context.WithCancel(t.Context())
		defer cancel()
		observeWorkerFailure(ctx, b, a.newObservation(0, false), node, qviews.QueryViewKey{}, time.Now(), &viewerror.NodeSessionUnavailable{Cause: picker.ErrSubConnNotExist, Gone: true, Removal: removedAgain})
		observeWorkerFailure(ctx, b, a.newObservation(0, false), node, qviews.QueryViewKey{}, started, failure)
		latest := beginRoutingAttempt(ctx, b, "a", nil, nil)
		require.Equal(t, []int64{11}, latest.constraints.GetExcludedQueryNodeIds())
	})
}

func TestFanOutIndependentEvidenceSurvivesCancellation(t *testing.T) {
	b := NewCircuitBreaker(CircuitBreakerConfig{})
	ctx, a := beginBreakerTest(t, b, "a")
	client := (&shardExecutor{breaker: b}).dispatch(dispatchOptions{observation: a.newObservation(0, false)})
	key := breakerTestKey("a", 3, 5, 8)
	q1 := merr.WrapErrParameterInvalidMsg("bad dimension")
	err := fanOut(ctx, 4, func(child context.Context, i int) error {
		if i != 0 {
			<-child.Done()
		}
		err := []error{q1, viewerror.NewViewInvalidated("stale"), picker.ErrSubConnNotReady, context.Canceled}[i]
		return client.workerError(child, qviews.NewQueryNode(int64(i+1)), 0, key.ShardID.IntoProto(), key.QueryViewVersion.IntoProto(), time.Now(), err)
	})
	require.ErrorIs(t, err, q1)
	require.Contains(t, b.Snapshot("a").ExcludedViews, key)
	require.Contains(t, a.retry.failedNodes, int64(3))
	require.Len(t, a.retry.failedNodes, 1)
	var worker *workNodeFailure
	require.ErrorAs(t, err, &worker)
	require.Equal(t, key.ShardID, worker.shardID)
	require.Equal(t, key.QueryViewVersion, worker.version)
	require.EqualValues(t, 1, worker.nodeID)
}

func TestRoutingWaitRevisionChurnAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewCircuitBreaker(CircuitBreakerConfig{})
		r := NewQueryRetryContext()
		ctx, cancel := context.WithCancel(WithQueryRetryContext(t.Context(), r))
		defer cancel()
		changed := make(chan struct{})
		a := beginRoutingAttempt(ctx, b, "a", nil, changed)
		close(changed)
		start := time.Now()
		excluded := viewerror.NewAllCandidatesExcluded()
		require.NoError(t, a.waitForAdmission(ctx, excluded, 1))
		require.Zero(t, time.Since(start))
		require.NoError(t, a.waitForAdmission(ctx, excluded, 2))
		require.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond)
		require.LessOrEqual(t, time.Since(start), 80*time.Millisecond)
		next := beginRoutingAttempt(ctx, b, "a", nil, nil)
		time.AfterFunc(5*time.Millisecond, cancel)
		require.ErrorIs(t, next.waitForAdmission(ctx, excluded, 3), context.Canceled)
		require.Equal(t, defaultRoutingWait-time.Since(start), r.routingWaitBudget)
		require.False(t, r.RoutingWaitExhausted())
		require.Zero(t, r.waiters)
	})
}

func TestWholeRetryUnresolvedShards(t *testing.T) {
	r := NewQueryRetryContext()
	for range defaultMaxRetries {
		require.True(t, r.consumeShard(logicalShard{1, "v0"}, false))
	}
	require.False(t, r.CanRetryWhole(nil))
	require.False(t, r.TryBeginWholeRetry(1, []string{}))
	require.False(t, r.TryBeginWholeRetry(0, nil))
	r.MarkRetainedFailure()
	require.True(t, r.RetainedFailure())
	require.True(t, r.TryBeginWholeRetry(2, nil))
	require.False(t, r.RetainedFailure())
}

func TestReceiveRetryRequiresTerminalWorkerAttribution(t *testing.T) {
	for _, result := range []*LegacySearchResult{nil, {}} {
		r := NewQueryRetryContext()
		worker := r.publicStreamError(&workNodeFailure{collectionID: 100, node: qviews.NewQueryNode(11), err: viewerror.NewViewInvalidated("old view")})
		require.True(t, r.WorkerAttributedFailure())
		coord := r.publicStreamError(status.Error(codes.Unavailable, "coordinator"))
		require.False(t, r.AdmitStreamReceiveRetry(100, result, coord))
		require.True(t, r.AdmitStreamReceiveRetry(100, result, worker))
	}
}

func TestConfiguredRetryContextAndBoundedFallback(t *testing.T) {
	r := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), r)
	s := newTestShard(1, nil, nil)
	defer s.Close()
	s.breaker = NewCircuitBreaker(CircuitBreakerConfig{MaxRoutingWait: time.Second})
	s.withRetryContext(ctx)
	require.Equal(t, 1, r.maxShardAttempts)
	require.Equal(t, time.Second, r.routingWaitBudget)
	r.routingWaitBudget = 0
	r.routingWaitExhausted = true
	s.withRetryContext(ctx)
	require.Zero(t, r.routingWaitBudget)
	key := logicalShard{100, "p_100v0"}
	view := breakerTestKey(key.vchannel, 3, 7, 9)
	r.failedViews[view] = time.Now()
	r.failedNodes[11] = routing.LocalNodeExclusion{}
	require.True(t, r.consumeShard(key, true))
	require.True(t, r.exhausted(key))
	end := r.BeginCorrectnessFallback()
	require.False(t, r.exhausted(key))
	require.False(t, r.CanClaimPlanHedge(key))
	require.False(t, r.TryClaimPlanHedge(key))
	require.False(t, r.CanClaimExecHedge(key))
	require.False(t, r.TryClaimExecHedge(key))
	require.False(t, r.consumeShard(key, true))
	require.True(t, r.consumeShard(key, false))
	require.False(t, r.consumeShard(key, false))
	end()
	require.True(t, r.exhausted(key))
	require.False(t, r.TryBeginWholeRetry(0, nil))
	require.True(t, r.RoutingWaitExhausted())
	require.Contains(t, r.failedNodes, int64(11))
	require.Contains(t, r.failedViews, view)
	require.True(t, r.shards[key].overloadSwitched)
}

func TestRetryExclusionSnapshotOwnership(t *testing.T) {
	r := NewQueryRetryContext()
	now := time.Now()
	revision := make(chan struct{})
	r.excludeNode(11, routing.LocalNodeExclusion{Changed: revision})
	key := breakerTestKey("a", 1, 1, 1)
	r.rememberView(key, now.Add(time.Second))
	r.rememberView(breakerTestKey("b", 2, 1, 1), now.Add(time.Minute))

	first := r.snapshotExclusions("a", now)
	require.Equal(t, now.Add(time.Second), first.nextExpiry)
	require.Len(t, first.views, 1)
	require.Contains(t, first.views, key)
	require.Contains(t, first.nodes, int64(11))
	delete(first.nodes, 11)
	delete(first.views, key)
	next := r.snapshotExclusions("a", now)
	require.Contains(t, next.nodes, int64(11))
	require.Contains(t, next.views, key)
	require.False(t, r.changedSince(first.version))

	close(revision)
	expired := r.snapshotExclusions("a", now.Add(time.Second))
	require.Empty(t, expired.nodes)
	require.Empty(t, expired.views)
	require.True(t, r.changedSince(first.version))
	require.Len(t, r.snapshotExclusions("b", now.Add(time.Second)).views, 1)
}

func TestDispatchObservationDetachesFailedWorkers(t *testing.T) {
	observation := &dispatchObservation{}
	var wg sync.WaitGroup
	for id := range int64(16) {
		wg.Go(func() { observation.record(id) })
	}
	wg.Wait()
	failed := observation.takeFailedWorkers()
	require.Len(t, failed, 16)
	require.Nil(t, observation.takeFailedWorkers())
	// A late callback cannot mutate the map now owned by the selector.
	observation.record(42)
	require.NotContains(t, failed, int64(42))
}
