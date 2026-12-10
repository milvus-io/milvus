package snview

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var _ handler.QueryViewHandler = (*SNQueryViewHandler)(nil)

// SNQueryViewHandler implements QueryViewHandler for StreamingNode.
//
// It manages query view state machines across multiple shards using a
// two-level locking scheme:
//   - Outer sync.Mutex: protects the shard map
//   - Per-shard sync.Mutex: serializes SM operations within a shard
//
// SN supports crash recovery via persistence. Recovered views start in
// UpRecovering state and transition to Up once WAL catch-up completes.
//
// Resource management is delegated to the StreamingNodeResourceManager.
// When a new Preparing view arrives, the handler acquires resources via
// ResourceManager. The ResourceManager drives SM progress by invoking
// OnReady callbacks asynchronously.
//
// # Response Guarantee
//
// Every view pushed via ApplyViews is guaranteed to eventually produce a
// response (via OnReport callback), provided the StreamingNodeResourceManager
// fulfills its liveness contracts (see StreamingNodeResourceManager doc) and
// queries eventually stop renewing a view requested Down.
// The response paths are:
//
// View does not exist in handler:
//
//   - Preparing: creates SM + calls Acquire. No immediate response.
//     Response depends on ResourceManager calling OnReady.
//   - Down or Dropped: responds immediately with Dropped (teardown already
//     complete locally after SN restart or handoff).
//   - Other states: responds immediately with Unrecoverable (state lost after restart).
//
// View already exists in handler:
//
//   - Preparing, SM in Preparing/UpRecovering/Dropping: no immediate response.
//     Response depends on ResourceManager callbacks when a resource operation is pending.
//   - Preparing, SM past Preparing/UpRecovering/Dropping: responds immediately with
//     current state (Ready/Up/Down/Unrecoverable/Dropped) for Coord fast-forward.
//   - Dropped, SM in Preparing/Ready/Up/Down/Unrecoverable: transitions to Dropping,
//     calls Release. No immediate response.
//     Response depends on ResourceManager calling OnDropped.
//   - Dropped, SM in Dropping: ignored (Release already in progress).
//     Response depends on prior Release's OnDropped callback.
//   - Dropped, SM in Dropped: responds immediately with Dropped re-report.
//     (In practice unreachable — entry is deleted upon reaching Dropped.)
//   - Down while Up: response waits for the serving lease and active calls.
//     Repeated Down pushes update the callback without renewing the lease.
//   - Other states: SM handles coord push and responds accordingly.
type SNQueryViewHandler struct {
	feedback      viewFeedback
	mu            sync.Mutex
	closed        bool
	ctx           context.Context
	pchannel      string
	shards        map[qviews.ShardID]*snShardView
	vchannels     map[string]*replicaGroup
	catalog       metastore.StreamingNodeCataLog
	resMgr        StreamingNodeResourceManager
	leaseDuration time.Duration
	// queriesStopped fails new acquisitions once WAL shutdown starts.
	queriesStopped bool
}

// replicaGroup bounds VChannel routing work to its own replicas. It owns no
// View copies or resource references; h.mu protects membership and rotation.
type replicaGroup struct {
	shards  []*snShardView
	next    uint64
	changed chan struct{}
}

// recoverSNQueryViewHandler reconstructs the handler from persisted views
// during SN startup. Pass nil or empty views for a fresh handler.
func recoverSNQueryViewHandler(
	ctx context.Context,
	pchannel string,
	catalog metastore.StreamingNodeCataLog,
	resMgr StreamingNodeResourceManager,
	views []*viewpb.QueryViewOfShard,
) *SNQueryViewHandler {
	h := &SNQueryViewHandler{
		ctx:           ctx,
		pchannel:      pchannel,
		shards:        make(map[qviews.ShardID]*snShardView),
		vchannels:     make(map[string]*replicaGroup),
		catalog:       catalog,
		resMgr:        resMgr,
		leaseDuration: max(0, paramtable.Get().QueryViewCfg.LeaseDuration.GetAsDurationByParse()),
	}

	grouped := make(map[qviews.ShardID]map[qviews.QueryViewVersion]*snQueryViewStateMachine)

	for _, view := range views {
		meta := view.Meta
		snView := view.StreamingNode
		shardID := qviews.NewShardIDFromQVMeta(meta)
		version := qviews.FromProtoQueryViewVersion(meta.Version)

		shardViews, ok := grouped[shardID]
		if !ok {
			shardViews = make(map[qviews.QueryViewVersion]*snQueryViewStateMachine)
			grouped[shardID] = shardViews
		}
		shardViews[version] = recoverSNQueryViewStateMachine(meta, snView, view.GetQueryNode())
	}

	for shardID, shardViews := range grouped {
		shard := recoverSnShardView(ctx, pchannel, shardID, shardViews, catalog, resMgr)
		shard.leaseDuration = h.leaseDuration
		shard.onEmpty = h.makeOnEmpty(shardID)
		h.shards[shardID] = shard
		h.addReplicaLocked(shard)
	}
	views = slices.Clone(views)
	// A vchannel runtime is shared by replicas. Register the oldest recovered
	// view first across all replicas, not just within each shard.
	slices.SortFunc(views, func(a, b *viewpb.QueryViewOfShard) int {
		av := qviews.FromProtoQueryViewVersion(a.GetMeta().GetVersion())
		bv := qviews.FromProtoQueryViewVersion(b.GetMeta().GetVersion())
		if av.GT(bv) {
			return 1
		}
		if bv.GT(av) {
			return -1
		}
		return 0
	})
	for _, view := range views {
		shard := h.shards[qviews.NewShardIDFromQVMeta(view.GetMeta())]
		shard.startRecoveryVersions([]qviews.QueryViewVersion{qviews.FromProtoQueryViewVersion(view.GetMeta().GetVersion())})
	}

	return h
}

func RecoverPChannelSNQueryViewHandler(
	ctx context.Context,
	pchannel string,
	catalog metastore.StreamingNodeCataLog,
	resMgr StreamingNodeResourceManager,
	views []*viewpb.QueryViewOfShard,
) *SNQueryViewHandler {
	return recoverSNQueryViewHandler(ctx, pchannel, catalog, resMgr, views)
}

func OldestUpDataVersions(views []*viewpb.QueryViewOfShard) map[string]qviews.DataVersion {
	result := make(map[string]qviews.DataVersion)
	for _, view := range views {
		meta := view.GetMeta()
		if qviews.QueryViewState(meta.GetState()) != qviews.QueryViewStateUp || meta.GetVersion() == nil {
			continue
		}
		version := qviews.FromProtoQueryViewVersion(meta.GetVersion())
		current, ok := result[meta.GetVchannel()]
		if !ok || current.GT(version.DataVersion) {
			result[meta.GetVchannel()] = version.DataVersion
		}
	}
	return result
}

// ApplyViews applies a batch of coord-pushed views.
// Views are grouped by ShardID and applied atomically per shard.
// All state reports are delivered through the OnReport callback.
func (h *SNQueryViewHandler) ApplyViews(views []handler.ApplyView) {
	// Group views by ShardID.
	grouped := make(map[qviews.ShardID][]handler.ApplyView)
	for i := range views {
		shardID := views[i].View.QueryViewKey().ShardID
		grouped[shardID] = append(grouped[shardID], views[i])
	}

	// Apply each group atomically under the shard lock.
	for shardID, shardViews := range grouped {
		for {
			shard := h.getOrCreateShard(shardID)
			if shard == nil || shard.ApplyViews(shardViews) {
				break
			}
		}
	}
}

func (h *SNQueryViewHandler) CloseForHandoff() {
	h.mu.Lock()
	h.closed = true
	shards := make([]*snShardView, 0, len(h.shards))
	for _, shard := range h.shards {
		shards = append(shards, shard)
	}
	h.shards = make(map[qviews.ShardID]*snShardView)
	h.vchannels = make(map[string]*replicaGroup)
	h.mu.Unlock()

	for _, shard := range shards {
		shard.CloseForHandoff()
	}
}

func (h *SNQueryViewHandler) getOrCreateShard(shardID qviews.ShardID) *snShardView {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	shard, ok := h.shards[shardID]
	if !ok {
		shard = &snShardView{
			ctx:           h.ctx,
			pchannel:      h.pchannel,
			shardID:       shardID,
			views:         make(map[qviews.QueryViewVersion]*snViewEntry),
			catalog:       h.catalog,
			resMgr:        h.resMgr,
			onEmpty:       h.makeOnEmpty(shardID),
			leaseDuration: h.leaseDuration,
		}
		shard.queriesStopped = h.queriesStopped
		h.shards[shardID] = shard
		h.addReplicaLocked(shard)
	}
	return shard
}

func (h *SNQueryViewHandler) makeOnEmpty(shardID qviews.ShardID) func(*snShardView) {
	return func(emptyShard *snShardView) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.shards[shardID] == emptyShard {
			delete(h.shards, shardID)
			group := h.vchannels[shardID.VChannel]
			close(group.changed)
			group.changed = make(chan struct{})
			group.shards = slices.DeleteFunc(group.shards, func(shard *snShardView) bool { return shard == emptyShard })
			if len(group.shards) == 0 {
				delete(h.vchannels, shardID.VChannel)
			}
		}
	}
}

func (h *SNQueryViewHandler) addReplicaLocked(shard *snShardView) {
	group := h.vchannels[shard.shardID.VChannel]
	if group == nil {
		group = &replicaGroup{changed: make(chan struct{})}
		h.vchannels[shard.shardID.VChannel] = group
	}
	group.shards = append(group.shards, shard)
	close(group.changed)
	group.changed = make(chan struct{})
}

type QueryViewLease struct {
	Mirror  *QueryViewLease
	Version qviews.QueryViewVersion
	Meta    *viewpb.QueryViewMeta
	View    *viewpb.QueryViewOfShard
	// Renew extends timed Up retention while this call still owns its reference.
	Renew   func()
	Release func()
}

func (h *SNQueryViewHandler) AcquireLatestUpView(ctx context.Context, shardID qviews.ShardID) (*QueryViewLease, error) {
	return h.AcquireUpViewForPlanning(ctx, shardID, nil, PlanningOptions{})
}

// AcquireUpViewAtSchema selects the newest Up view of one exact read schema.
// Version zero is an exact version, not a latest selector.
func (h *SNQueryViewHandler) AcquireUpViewAtSchema(ctx context.Context, shardID qviews.ShardID, schema int32) (*QueryViewLease, error) {
	return h.AcquireUpViewForPlanning(ctx, shardID, &schema, PlanningOptions{})
}

// PlanningOptions controls one plan without changing the shard's handoff window.
type PlanningOptions struct {
	BypassHandoff bool // Use the newest eligible View.
	PrimaryOnly   bool // Keep the selected primary without advancing the mirror rotation.
}

// AcquireUpViewForPlanning keeps schema/load eligibility on retries while
// bypassing traffic sampling. It does not terminate the shard's handoff window.
func (h *SNQueryViewHandler) AcquireUpViewForPlanning(ctx context.Context, shardID qviews.ShardID, schema *int32, opts PlanningOptions) (*QueryViewLease, error) {
	return h.acquireUpViewWithExclusions(ctx, shardID, schema, opts, nil, nil)
}

// AcquireUpViewForRouting skips excluded Views and replicas whose plans already
// selected an excluded worker. Node admission uses the resulting plan. A nil schema is used only for statistics.
func (h *SNQueryViewHandler) AcquireUpViewForRouting(ctx context.Context, vchannel string, schema *int32, opts PlanningOptions, exclusions *qviews.QueryRoutingExclusions, skipped map[int64]struct{}) (*QueryViewLease, error) {
	return h.acquireUpViewWithExclusions(ctx, qviews.ShardID{VChannel: vchannel, ReplicaID: qviews.UnknownReplicaID}, schema, opts, exclusions, skipped)
}

func (h *SNQueryViewHandler) acquireUpViewWithExclusions(ctx context.Context, shardID qviews.ShardID, schema *int32, opts PlanningOptions, exclusions *qviews.QueryRoutingExclusions, skipped map[int64]struct{}) (*QueryViewLease, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		h.mu.Lock()
		if h.queriesStopped {
			h.mu.Unlock()
			return nil, viewerror.NewOnShutdownError("query view handler is shutting down")
		}
		var candidates []*snShardView
		var membershipChanged <-chan struct{}
		if shard := h.shards[shardID]; shard != nil {
			candidates = append(candidates, shard)
		} else if group := h.vchannels[shardID.VChannel]; shardID.ReplicaID == qviews.UnknownReplicaID && group != nil {
			membershipChanged = group.changed
			for i := range group.shards {
				candidates = append(candidates, group.shards[(group.next+uint64(i))%uint64(len(group.shards))])
			}
			group.next++
		}
		h.mu.Unlock()
		// Check every replica before waiting: a recovering replica must not
		// hide an already servable one. Never nest shard locks under h.mu.
		waits := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())}}
		recovering := false
		excluded := false
		var staleSchema error
		for _, candidate := range candidates {
			if _, rejected := skipped[candidate.shardID.ReplicaID]; rejected {
				excluded = true
				continue
			}
			lease, changed, err := candidate.tryAcquireUpViewWithExclusions(ctx, schema, opts, exclusions)
			if lease != nil {
				return lease, nil
			}
			switch ve := viewerror.AsViewError(err); {
			case ve == nil:
				recovering = true
			case ve.IsAllCandidatesExcluded():
				excluded = true
			case ve.IsSchemaMismatch():
				staleSchema = err
			case !ve.IsViewNotFound():
				return nil, err
			}
			if changed != nil {
				waits = append(waits, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(changed)})
			}
		}
		if excluded {
			return nil, viewerror.NewAllCandidatesExcluded()
		}
		if !recovering {
			if staleSchema != nil {
				return nil, staleSchema
			}
			return nil, viewerror.NewViewNotFound("latest up query view %s is not found", shardID.String())
		}
		if membershipChanged != nil {
			waits = append(waits, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(membershipChanged)})
		}
		// Wake on any replica's progress, without polling or waiter goroutines.
		if chosen, _, _ := reflect.Select(waits); chosen == 0 {
			return nil, ctx.Err()
		}
	}
}
