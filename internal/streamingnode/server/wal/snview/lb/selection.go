package lb

import (
	"context"
	"math/rand/v2"
	"reflect"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// CandidateStore owns all synchronization and lease state. Inspection grants
// no references. PinView rechecks serving eligibility under the shard lock.
type CandidateStore interface {
	ListCandidates(qviews.ShardID) (Candidates, error)
	InspectCandidate(ctx context.Context, id qviews.ShardID, req RouteRequest) (Candidate, error)
	PinView(ctx context.Context, id qviews.ShardID, version qviews.QueryViewVersion, renewOnAcquire bool) (*QueryViewLease, error)
}

// Candidate describes the eligible generation of one replica. A nil Target
// means that no View can serve yet. Changed covers preparation as well as recovery.
type Candidate struct {
	ShardID         qviews.ShardID
	Target          *qviews.QueryViewVersion
	SchemaVersion   int32
	LoadInfoVersion uint64
	HandoffSource   *qviews.QueryViewVersion
	TargetWeight    float64
	Mirror          bool
	Recovering      bool
	NewerSchemaUp   bool
	Changed         <-chan struct{}
}

// QueryViewLease is an owned topology snapshot with callbacks into the store.
type QueryViewLease struct {
	Mirror  *QueryViewLease
	Version qviews.QueryViewVersion
	Meta    *viewpb.QueryViewMeta
	View    *viewpb.QueryViewOfShard
	Renew   func()
	Release func()
}

type QueryViewLB struct {
	store  CandidateStore
	policy Policy
}

func New(store CandidateStore, policy Policy) *QueryViewLB {
	if policy == nil {
		policy = RoundRobinPolicy{}
	}
	return &QueryViewLB{store: store, policy: policy}
}

var planLease = stage.New("streamingNode", "query_plan", "lease")

// Select lends one lease at a time to admit. Only worker rejection allows
// another replica to be tried. Each attempt takes a fresh membership snapshot.
func (b *QueryViewLB) Select(ctx context.Context, req RouteRequest, admit func(*QueryViewLease) (*viewpb.GetQueryPlanResponse, error)) (*viewpb.GetQueryPlanResponse, bool, error) {
	var skipped map[int64]struct{}
	for {
		timer := planLease.Begin()
		lease, err := b.Acquire(ctx, req, skipped)
		timer.End(err)
		if err != nil {
			return nil, false, err
		}
		replica := lease.Meta.GetReplicaId()
		resp, err := func() (*viewpb.GetQueryPlanResponse, error) {
			defer lease.Release()
			return admit(lease)
		}()
		if err == nil {
			return resp, b.hasAlternative(ctx, req, replica, skipped), nil
		}
		if !viewerror.AsViewError(err).IsAllCandidatesExcluded() {
			return resp, false, err
		}
		if skipped == nil {
			skipped = make(map[int64]struct{})
		}
		skipped[replica] = struct{}{}
	}
}

// Acquire transfers the serving reference to the caller. A recovering replica
// cannot hide a healthy one. Check all candidates before deciding to wait.
func (b *QueryViewLB) Acquire(ctx context.Context, req RouteRequest, skipped map[int64]struct{}) (*QueryViewLease, error) {
	shard := req.shard()
	waitCtx := ctx
	var cancel context.CancelFunc
	for {
		if waitCtx.Err() != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, viewerror.NewNotPrimaryError("query replica is still recovering for %s", shard.String())
		}
		candidates, err := b.store.ListCandidates(shard)
		if err != nil {
			return nil, err
		}
		var waits []reflect.SelectCase
		var recovering, excluded, retired bool
		var staleSchema error
		for _, id := range b.policy.Order(req, candidates) {
			if _, rejected := skipped[id.ReplicaID]; rejected || req.Exclusions.ExcludesReplica(id.ReplicaID) {
				excluded = true
				continue
			}
			c, err := b.store.InspectCandidate(ctx, id, req)
			if err != nil {
				return nil, err
			}
			if c.Target == nil {
				switch {
				case c.Recovering:
					recovering = true
				case c.NewerSchemaUp:
					staleSchema = viewerror.NewSchemaMismatch("no serving view for schema %d on %s; a newer schema is serving", *req.SchemaVersion, id.String())
				}
				if c.Changed != nil {
					waits = append(waits, receive(c.Changed))
				}
				continue
			}
			version := c.selectView(req)
			if c.excluded(req, version) {
				excluded = true
				continue
			}
			lease, err := b.store.PinView(ctx, id, version, !req.Exclusions.HasExcludedNodes())
			if err == nil {
				if c.Mirror && version != *c.Target {
					// The target can retire between inspection and pinning.
					// Losing an optional warmup must leave the source usable.
					mirror, pinErr := b.store.PinView(ctx, id, *c.Target, !req.Exclusions.HasExcludedNodes())
					if pinErr == nil {
						lease.Mirror = mirror
						release := lease.Release
						lease.Release = func() { release(); mirror.Release() }
					} else if ctx.Err() != nil {
						lease.Release()
						return nil, ctx.Err()
					}
				}
				return lease, nil
			}
			if ve := viewerror.AsViewError(err); !ve.IsViewNotFound() && !ve.IsViewInvalidated() {
				return nil, err
			}
			// A concurrent retirement may already have published a replacement.
			retired = true
		}
		if retired {
			continue
		}
		if excluded {
			return nil, viewerror.NewAllCandidatesExcluded()
		}
		if !recovering {
			if staleSchema != nil {
				return nil, staleSchema
			}
			return nil, viewerror.NewViewNotFound("latest up query view %s is not found", shard.String())
		}
		if candidates.Changed != nil {
			waits = append(waits, receive(candidates.Changed))
		}
		// Start the budget only on the first recovery wait. Membership or
		// candidate changes must not restart it.
		if req.RecoveryWaitBudget > 0 && cancel == nil {
			waitCtx, cancel = context.WithTimeout(ctx, req.RecoveryWaitBudget)
			defer cancel()
		}
		reflect.Select(append(waits, receive(waitCtx.Done())))
	}
}

func receive(ch <-chan struct{}) reflect.SelectCase {
	return reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)}
}

func (c Candidate) excluded(req RouteRequest, version qviews.QueryViewVersion) bool {
	return req.Exclusions.ExcludesView(qviews.QueryViewKey{ShardID: c.ShardID, QueryViewVersion: version})
}

func (c Candidate) selectView(req RouteRequest) qviews.QueryViewVersion {
	if !req.BypassHandoff && c.HandoffSource != nil {
		if !c.excluded(req, *c.HandoffSource) && (c.TargetWeight == 0 || rand.Float64() >= c.TargetWeight) {
			metrics.QVHandoffPlans.WithLabelValues("source").Inc()
			return *c.HandoffSource
		}
		metrics.QVHandoffPlans.WithLabelValues("target").Inc()
	}
	return *c.Target
}

// Retries bypass handoff, so check the other replicas' targets without
// sampling or pinning. Actual worker admission depends on the next plan's pruning.
func (b *QueryViewLB) hasAlternative(ctx context.Context, req RouteRequest, selected int64, skipped map[int64]struct{}) bool {
	candidates, err := b.store.ListCandidates(req.shard())
	if err != nil {
		return false
	}
	for _, id := range candidates.Shards {
		if _, rejected := skipped[id.ReplicaID]; rejected || id.ReplicaID == selected || req.Exclusions.ExcludesReplica(id.ReplicaID) {
			continue
		}
		c, err := b.store.InspectCandidate(ctx, id, RouteRequest{SchemaVersion: req.SchemaVersion, BypassHandoff: true})
		if err == nil && c.Target != nil && !c.excluded(req, *c.Target) {
			return true
		}
	}
	return false
}
