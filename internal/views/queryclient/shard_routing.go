package queryclient

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type routingAttempt struct {
	gone          []int64
	constraints   *viewpb.QueryRoutingConstraints
	pickerChanged <-chan struct{}
	breaker       *CircuitBreaker
	vchannel      string
	breakerSeq    uint64
	nextExpiry    time.Time
	retry         *QueryRetryContext
	retryVersion  uint64
}

// Dispatch callbacks can outlive planning. Fixed-plan reads only need this
// observation and never participate in routing admission.
type dispatchObservation struct {
	collectionID        int64
	hasDifferentReplica bool
	pickerChanged       <-chan struct{}

	mu            sync.Mutex
	failedWorkers map[int64]struct{}
}

func (a *routingAttempt) newObservation(collectionID int64, alternative bool) *dispatchObservation {
	return &dispatchObservation{collectionID: collectionID, hasDifferentReplica: alternative, pickerChanged: a.pickerChanged}
}

func (o *dispatchObservation) record(id int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failedWorkers == nil {
		o.failedWorkers = make(map[int64]struct{})
	}
	o.failedWorkers[id] = struct{}{}
}

func (o *dispatchObservation) takeFailedWorkers() map[int64]struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	failed := o.failedWorkers
	o.failedWorkers = nil
	return failed
}

func beginRoutingAttempt(ctx context.Context, b *CircuitBreaker, vchannel string, unavailable []int64, pickerChanged <-chan struct{}) *routingAttempt {
	retry := QueryRetryContextFromContext(ctx)
	shared := b.Snapshot(vchannel)
	local := retry.snapshotExclusions(vchannel, shared.AsOf)
	local.includeExpiry(shared.NextExpiry)
	if pickerChanged == nil {
		pickerChanged = local.pickerChanged
	}
	a := &routingAttempt{
		breaker: b, vchannel: vchannel, constraints: &viewpb.QueryRoutingConstraints{},
		pickerChanged: pickerChanged, retry: retry, retryVersion: local.version,
		breakerSeq: shared.Seq, gone: shared.GoneNodes, nextExpiry: local.nextExpiry,
	}
	for _, id := range unavailable {
		local.nodes[id] = struct{}{}
	}
	for _, id := range a.gone {
		local.nodes[id] = struct{}{}
	}
	for _, key := range shared.ExcludedViews {
		local.views[key] = struct{}{}
	}
	for id := range local.nodes {
		a.constraints.ExcludedQueryNodeIds = append(a.constraints.ExcludedQueryNodeIds, id)
	}
	for key := range local.views {
		a.constraints.ExcludedQueryViews = append(a.constraints.ExcludedQueryViews, &viewpb.QueryViewIdentity{ReplicaId: key.ShardID.ReplicaID, Version: key.QueryViewVersion.IntoProto()})
	}
	return a
}

func (s *shardExecutor) selectLocal(ctx context.Context, r *shardRetryState, attempt *routingAttempt, params *shardExecParams, bypass bool) (routing.SelectionResult, bool) {
	var failed map[int64]struct{}
	if r.previous != nil {
		failed = r.previous.takeFailedWorkers()
		r.previous = nil
	}
	return s.selector.Select(ctx, r.resolved, routing.RouteFilter{
		Selection:        params.selection,
		FailedQueryNodes: failed,
		Exclusions:       qviews.NewQueryRoutingExclusions(r.key.vchannel, attempt.constraints),
		TriedRoutes:      r.tried, TriedReplicas: r.replicas,
		AllowMirror: params.mode == execBatch, BypassHandoff: bypass,
		RequireNewReplica: r.overload != nil,
	})
}

// observeWorkerFailure accepts independent worker outcomes even if a sibling has already
// canceled the fanout. Only the error itself establishes failure evidence.
func observeWorkerFailure(ctx context.Context, b *CircuitBreaker, a *dispatchObservation, node qviews.WorkNode, key qviews.QueryViewKey, started time.Time, err error) {
	class := classifyQueryError(err)
	if class == queryOK || class == queryCanceled || class == queryLocalClient {
		return
	}
	qn, isQN := node.(qviews.QueryNode)
	r := QueryRetryContextFromContext(ctx)
	if r != nil {
		if isQN && a != nil {
			a.record(qn.ID)
		}
		r.recordWorkerFailure(key.ShardID.VChannel, qn.ID, a, isQN && class == queryTransient)
	}
	if !isQN {
		// WAL ownership changes do not invalidate a QN View.
		return
	}
	switch class {
	case queryViewFailure:
		until, ok := b.ExcludeView(key, started)
		if !ok {
			return
		}
		if r != nil {
			r.rememberView(key, until)
		}
	case queryNodeFailure:
		var missing *viewerror.NodeSessionUnavailable
		var record routing.LocalNodeExclusion
		if errors.As(err, &missing) {
			record.Changed = missing.Changed
		}
		if missing != nil && missing.Gone {
			var ok bool
			record, ok = b.ExcludeGoneNode(qn.ID, missing.Removal, started)
			if !ok {
				return
			}
		} else if a != nil && record.Changed == nil {
			record.Changed = a.pickerChanged
		}
		if r != nil {
			r.excludeNode(qn.ID, record)
		}
	}
}

// Periodic replanning also discovers newly published Views on the SN.
func (a *routingAttempt) wait(ctx context.Context) error {
	delay := time.Second
	if !a.nextExpiry.IsZero() {
		// If an exclusion expired during the RPC, rebuild immediately.
		delay = min(delay, time.Until(a.nextExpiry))
	}
	return waitForRetry(ctx, delay, a.pickerChanged)
}

func (a *routingAttempt) waitForAdmission(ctx context.Context, failure error, stalls int) error {
	budget := a.retry.beginWait()
	waitCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if stalls > 1 && a.stale() {
		// Repeated already-closed revisions must not create a busy loop.
		_ = waitForRetry(waitCtx, retryJitter(), nil)
	} else {
		_ = a.wait(waitCtx)
	}
	exhausted := a.retry.endWait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if exhausted {
		return failure
	}
	return nil
}

func (a *routingAttempt) stale() bool {
	select {
	case <-a.pickerChanged:
		return true
	default:
	}
	return a.retry.changedSince(a.retryVersion) || a.breaker.HasChangedSince(a.vchannel, a.breakerSeq)
}
