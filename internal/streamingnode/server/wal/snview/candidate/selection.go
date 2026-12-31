package candidate

import (
	"context"
	"math/rand/v2"
	"reflect"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// PinLeaseMode controls when a planning pin extends timed retention.
type PinLeaseMode int

const (
	RenewOnCommit PinLeaseMode = iota // The caller renews only published routes.
	RenewOnAcquire
)

// CandidateStore owns all synchronization and lease state. Inspection grants
// no references. PinView rechecks serving eligibility under the shard lock.
type CandidateStore interface {
	ListCandidates(qviews.ShardID) (Candidates, error)
	InspectCandidate(ctx context.Context, id qviews.ShardID, req RouteRequest) (Candidate, error)
	PinView(ctx context.Context, id qviews.ShardID, version qviews.QueryViewVersion, mode PinLeaseMode) (*QueryViewLease, error)
}

// Candidate describes the eligible generation of one replica. A nil Target
// means that no View can serve yet. Changed covers preparation as well as recovery.
type Candidate struct {
	ShardID         qviews.ShardID
	Target          *qviews.QueryViewVersion
	HandoffSource   *qviews.QueryViewVersion
	TargetWeight    float64
	AdvanceMirror   func() bool
	Generation      *GenerationSnapshot
	RecoveryVersion *qviews.QueryViewVersion
	Recovering      bool
	Ready           bool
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

// GenerationSnapshot survives temporary withdrawal of the serving topology.
type GenerationSnapshot struct {
	SchemaVersion               int32
	LoadInfoVersion             uint64
	DataVersion, EffectiveMinDV qviews.DataVersion
}

func (g GenerationSnapshot) newer(b GenerationSnapshot) bool {
	if g.SchemaVersion != b.SchemaVersion {
		return g.SchemaVersion > b.SchemaVersion
	}
	if g.LoadInfoVersion != b.LoadInfoVersion {
		return g.LoadInfoVersion > b.LoadInfoVersion
	}
	if g.DataVersion != b.DataVersion {
		return g.DataVersion.GT(b.DataVersion)
	}
	return g.EffectiveMinDV.GT(b.EffectiveMinDV)
}

type Snapshot struct {
	Replicas                 []Candidate
	Generation               GenerationSnapshot
	changed                  []<-chan struct{}
	recovering, ready, stale bool
}

func (s *Snapshot) Changed() bool {
	for _, ch := range s.changed {
		select {
		case <-ch:
			return true
		default:
		}
	}
	return false
}

// Scan establishes the committed fence before considering any exclusions.
func Scan(ctx context.Context, store CandidateStore, req RouteRequest, rotate bool) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	members, err := store.ListCandidates(req.shard())
	if err != nil {
		return nil, err
	}
	snap := &Snapshot{changed: []<-chan struct{}{members.Changed}}
	var all []Candidate
	var newest *GenerationSnapshot
	for _, id := range members.Shards {
		c, err := store.InspectCandidate(ctx, id, req)
		if err != nil {
			return nil, err
		}
		snap.changed = append(snap.changed, c.Changed)
		snap.ready = snap.ready || c.Ready
		snap.stale = snap.stale || c.NewerSchemaUp
		if g := c.Generation; g != nil && (newest == nil || g.newer(*newest)) {
			newest = g
		}
		all = append(all, c)
	}
	if newest == nil {
		return snap, nil
	}
	snap.Generation = *newest
	eligible := func(v *qviews.QueryViewVersion) bool {
		return v != nil && v.DataVersion.GTE(newest.EffectiveMinDV) && (!req.TargetOnly || v.DataVersion.StreamingVersion == newest.DataVersion.StreamingVersion)
	}
	for _, c := range all {
		g := c.Generation
		if g == nil || g.SchemaVersion != newest.SchemaVersion || g.LoadInfoVersion != newest.LoadInfoVersion {
			continue
		}
		if c.Recovering && eligible(c.RecoveryVersion) {
			snap.recovering = true
		}
		if !eligible(c.Target) {
			continue
		}
		if req.TargetOnly || !eligible(c.HandoffSource) {
			c.HandoffSource = nil
			c.AdvanceMirror = nil
		}
		snap.Replicas = append(snap.Replicas, c)
	}
	if rotate && members.Rotation != nil && len(snap.Replicas) > 1 {
		start := int((members.Rotation.next.Add(1) - 1) % uint64(len(snap.Replicas)))
		snap.Replicas = append(snap.Replicas[start:], snap.Replicas[:start]...)
	}
	return snap, nil
}

// Wait never holds a lease. An already closed notification triggers a rescan.
func (s *Snapshot) Wait(ctx context.Context, readyDeadline, recoveryDeadline time.Time, req RouteRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.recovering && !s.ready {
		if s.stale && req.SchemaVersion != nil {
			return viewerror.NewSchemaMismatch("no serving view for schema %d on %s; a newer schema is serving", *req.SchemaVersion, req.VChannel)
		}
		return viewerror.NewViewNotFound("latest up query view %s is not found", req.shard().String())
	}
	// An eligible recovery takes precedence over Ready, including for
	// requests that can use any logical replica of the VChannel.
	deadline := readyDeadline
	if s.recovering {
		deadline = recoveryDeadline
	}
	waits := make([]reflect.SelectCase, 0, len(s.changed)+2)
	waits = append(waits, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())})
	for _, ch := range s.changed {
		if ch != nil {
			waits = append(waits, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)})
		}
	}
	if deadline.IsZero() {
		reflect.Select(waits)
		return ctx.Err()
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.DeadlineExceeded
	}
	timer := time.NewTimer(remaining)
	waits = append(waits, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(timer.C)})
	chosen, _, _ := reflect.Select(waits)
	timer.Stop()
	if err := ctx.Err(); err != nil {
		return err
	}
	if chosen == len(waits)-1 {
		return context.DeadlineExceeded
	}
	return nil
}

// AcquireSnapshot supports explicit snapshot readers. Phase 1 uses Scan and
// stages all of its own pins until route admission has completed.
func AcquireSnapshot(ctx context.Context, readyDeadline, recoveryDeadline time.Time, store CandidateStore, req RouteRequest, skipped map[int64]struct{}) (*QueryViewLease, error) {
	mode := RenewOnAcquire
	if req.Exclusions.HasExcludedNodes() {
		mode = RenewOnCommit
	}
	for {
		snap, err := Scan(ctx, store, req, true)
		if err != nil {
			return nil, err
		}
		for _, c := range snap.Replicas {
			id := c.ShardID
			if _, ok := skipped[id.ReplicaID]; ok || req.Exclusions.ExcludesReplica(id.ReplicaID) {
				continue
			}
			allowed := func(v *qviews.QueryViewVersion) bool {
				return v != nil && !req.Exclusions.ExcludesView(qviews.QueryViewKey{ShardID: id, QueryViewVersion: *v})
			}
			v := c.Target
			if allowed(c.HandoffSource) && (!allowed(v) || !req.BypassHandoff && (c.TargetWeight == 0 || rand.Float64() >= c.TargetWeight)) {
				v = c.HandoffSource
			}
			if !allowed(v) {
				continue
			}
			lease, err := store.PinView(ctx, id, *v, mode)
			if err != nil {
				if ve := viewerror.AsViewError(err); ve.IsViewNotFound() || ve.IsViewInvalidated() {
					break
				}
				return nil, err
			}
			if v == c.HandoffSource && allowed(c.Target) && !req.PrimaryOnly && !req.BypassHandoff && c.AdvanceMirror != nil && c.AdvanceMirror() {
				if peer, err := store.PinView(ctx, id, *c.Target, mode); err == nil {
					release := lease.Release
					lease.Mirror = peer
					lease.Release = func() { peer.Release(); release() }
				}
			}
			return lease, nil
		}
		if snap.Changed() {
			continue
		}
		if len(snap.Replicas) > 0 {
			return nil, viewerror.NewAllCandidatesExcluded()
		}
		if err := snap.Wait(ctx, readyDeadline, recoveryDeadline, req); err != nil {
			return nil, err
		}
	}
}
