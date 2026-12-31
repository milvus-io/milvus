package snview

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var (
	_ handler.QueryViewHandler = (*SNQueryViewHandler)(nil)
	_ candidate.CandidateStore = (*SNQueryViewHandler)(nil)
)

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
// View copies or resource references; h.mu protects membership.
type replicaGroup struct {
	shards   []*snShardView
	rotation candidate.Rotation
	changed  chan struct{}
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
	for _, group := range h.vchannels {
		close(group.changed)
	}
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

// FenceCommittedUpViews preserves the committed planning generation even
// while a previous local instance of the same version is being released.
func (h *SNQueryViewHandler) FenceCommittedUpViews(views []*viewpb.QueryViewOfShard) {
	for _, view := range views {
		if view.GetMeta().GetVersion() == nil {
			continue
		}
		id := qviews.NewShardIDFromQVMeta(view.Meta)
		for {
			shard := h.getOrCreateShard(id)
			if shard == nil || shard.fenceCommittedUp(view) {
				break
			}
		}
	}
}

// ClearCommittedUpFence withdraws a target retired by the authoritative source.
func (h *SNQueryViewHandler) ClearCommittedUpFence(key qviews.QueryViewKey) {
	h.mu.Lock()
	shard := h.shards[key.ShardID]
	h.mu.Unlock()
	if shard == nil {
		return
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if _, ok := shard.committedUpFences[key.QueryViewVersion]; ok {
		delete(shard.committedUpFences, key.QueryViewVersion)
		if entry := shard.views[key.QueryViewVersion]; entry != nil {
			entry.recovered = false
		}
		shard.notifyRecoveryChangedLocked()
		shard.detachIfEmptyLocked()
	}
}

// IsNonEquivalentReplacement reports whether candidate replaces an older Up or
// recovering committed Up view on the same shard across schema, load info, or
// minimum_handoff_data_version boundaries.
func (h *SNQueryViewHandler) IsNonEquivalentReplacement(candidate *viewpb.QueryViewOfShard) bool {
	meta := candidate.GetMeta()
	if meta == nil || meta.GetVersion() == nil {
		return false
	}
	shardID := qviews.NewShardIDFromQVMeta(meta)
	h.mu.Lock()
	shard := h.shards[shardID]
	h.mu.Unlock()
	if shard == nil {
		return false
	}
	return shard.isNonEquivalentReplacement(candidate)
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

// QueryViewLease exposes the call-scoped reference created by the shard.
type QueryViewLease = candidate.QueryViewLease

func (h *SNQueryViewHandler) AcquireLatestUpView(ctx context.Context, shardID qviews.ShardID) (*QueryViewLease, error) {
	return h.AcquireUpViewForPlanning(ctx, time.Time{}, time.Time{}, shardID, nil, PlanningOptions{})
}

// AcquireUpViewAtSchema selects the newest Up view of one exact read schema.
// Version zero is an exact version, not a latest selector.
func (h *SNQueryViewHandler) AcquireUpViewAtSchema(ctx context.Context, shardID qviews.ShardID, schema int32) (*QueryViewLease, error) {
	return h.AcquireUpViewForPlanning(ctx, time.Time{}, time.Time{}, shardID, &schema, PlanningOptions{})
}

// PlanningOptions controls one plan without changing the shard's handoff window.
type PlanningOptions struct {
	WaitForReady  bool
	BypassHandoff bool // Prefer the target without sampling.
	TargetOnly    bool // Disallow the handoff source even if the target is excluded.
	PrimaryOnly   bool // Keep the selected primary without advancing the mirror rotation.
}

// AcquireUpViewForPlanning keeps schema/load eligibility on retries while
// bypassing traffic sampling. It does not terminate the shard's handoff window.
func (h *SNQueryViewHandler) AcquireUpViewForPlanning(ctx context.Context, readyDeadline, recoveryDeadline time.Time, shardID qviews.ShardID, schema *int32, opts PlanningOptions) (*QueryViewLease, error) {
	return candidate.AcquireSnapshot(ctx, readyDeadline, recoveryDeadline, h, candidate.RouteRequest{
		WaitForReady: opts.WaitForReady,
		VChannel:     shardID.VChannel, ShardID: &shardID, SchemaVersion: schema,
		BypassHandoff: opts.BypassHandoff, TargetOnly: opts.TargetOnly, PrimaryOnly: opts.PrimaryOnly,
	}, nil)
}

// AcquireUpViewForRouting acquires an explicit single snapshot.
func (h *SNQueryViewHandler) AcquireUpViewForRouting(ctx context.Context, vchannel string, schema *int32, opts PlanningOptions, exclusions *qviews.QueryRoutingExclusions, skipped map[int64]struct{}) (*QueryViewLease, error) {
	return candidate.AcquireSnapshot(ctx, time.Time{}, time.Time{}, h, candidate.RouteRequest{
		WaitForReady: opts.WaitForReady,
		VChannel:     vchannel, SchemaVersion: schema, Exclusions: exclusions,
		BypassHandoff: opts.BypassHandoff, TargetOnly: opts.TargetOnly, PrimaryOnly: opts.PrimaryOnly,
	}, skipped)
}

// ListCandidates copies only identities under h.mu. Shard locking always
// happens after h.mu is released because onEmpty takes the locks in reverse.
func (h *SNQueryViewHandler) ListCandidates(id qviews.ShardID) (candidate.Candidates, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.queriesStopped {
		return candidate.Candidates{}, viewerror.NewOnShutdownError("query view handler is shutting down")
	}
	if h.shards[id] != nil {
		return candidate.Candidates{Shards: []qviews.ShardID{id}}, nil
	}
	group := h.vchannels[id.VChannel]
	if id.ReplicaID != qviews.UnknownReplicaID || group == nil {
		return candidate.Candidates{}, nil
	}
	ids := make([]qviews.ShardID, len(group.shards))
	for i, shard := range group.shards {
		ids[i] = shard.shardID
	}
	return candidate.Candidates{Shards: ids, Changed: group.changed, Rotation: &group.rotation}, nil
}
