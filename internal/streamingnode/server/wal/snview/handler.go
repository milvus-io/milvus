package snview

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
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
	replicas      *replicaDirectory
	mu            sync.Mutex
	closed        bool
	ctx           context.Context
	pchannel      string
	shards        map[qviews.ShardID]*snShardView
	shardsChanged chan struct{}
	catalog       metastore.StreamingNodeCataLog
	resMgr        StreamingNodeResourceManager
	leaseDuration time.Duration
	// queriesStopped fails new acquisitions once WAL shutdown starts.
	queriesStopped bool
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
		replicas:      newReplicaDirectory(),
		ctx:           ctx,
		pchannel:      pchannel,
		shards:        make(map[qviews.ShardID]*snShardView),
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
		shard.replicas = h.replicas
		for _, entry := range shard.views {
			shard.publishReplicaLocked(entry)
		}
		shard.leaseDuration = h.leaseDuration
		shard.onEmpty = h.makeOnEmpty(shardID)
		h.shards[shardID] = shard
		h.notifyShardsChangedLocked()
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
	if h.replicas != nil {
		h.replicas.Close()
	}
	h.mu.Lock()
	h.closed = true
	shards := make([]*snShardView, 0, len(h.shards))
	for _, shard := range h.shards {
		shards = append(shards, shard)
	}
	h.shards = make(map[qviews.ShardID]*snShardView)
	h.notifyShardsChangedLocked()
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
			replicas:      h.replicas,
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
		h.notifyShardsChangedLocked()
	}
	return shard
}

func (h *SNQueryViewHandler) notifyShardsChangedLocked() {
	if h.shardsChanged != nil {
		close(h.shardsChanged)
		h.shardsChanged = nil
	}
}

func (h *SNQueryViewHandler) makeOnEmpty(shardID qviews.ShardID) func(*snShardView) {
	return func(emptyShard *snShardView) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.shards[shardID] == emptyShard {
			delete(h.shards, shardID)
			h.notifyShardsChangedLocked()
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

// IsReleasing reports whether the local instance of a view is still being
// released. On a WAL replica this handler outlives the writer, so the answer
// stays valid across role changes.
func (h *SNQueryViewHandler) IsReleasing(key qviews.QueryViewKey) bool {
	h.mu.Lock()
	shard := h.shards[key.ShardID]
	h.mu.Unlock()
	if shard == nil {
		return false
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	entry := shard.views[key.QueryViewVersion]
	return entry != nil && entry.sm.State() == qviews.QueryViewStateDropping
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
	BypassHandoff bool // Use the newest eligible View.
	PrimaryOnly   bool // Keep the selected primary without advancing the mirror rotation.
}

// AcquireUpViewForPlanning applies handoff routing within the eligible schema and load generation.
func (h *SNQueryViewHandler) AcquireUpViewForPlanning(ctx context.Context, readyDeadline, recoveryDeadline time.Time, shardID qviews.ShardID, schema *int32, opts PlanningOptions) (*QueryViewLease, error) {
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
		var shardsChanged <-chan struct{}
		if shardID.ReplicaID == qviews.UnknownReplicaID {
			if h.shardsChanged == nil {
				h.shardsChanged = make(chan struct{})
			}
			shardsChanged = h.shardsChanged
			for id, candidate := range h.shards {
				if id.VChannel == shardID.VChannel {
					candidates = append(candidates, candidate)
				}
			}
		} else if shard := h.shards[shardID]; shard != nil {
			candidates = append(candidates, shard)
		}
		h.mu.Unlock()
		// Check every replica before waiting: a recovering replica must not
		// hide an already servable one. Never nest shard locks under h.mu.
		hasWait, recovering := false, false
		var changes []<-chan struct{}
		for _, candidate := range candidates {
			// Subscribe before scanning so a Preparing sibling cannot reach
			// Up between the failed lookup and notification registration.
			var changed <-chan struct{}
			if len(candidates) > 1 {
				changed = candidate.watchRecovery()
			}
			lease, wait, err := candidate.tryAcquireUpViewForSchema(ctx, schema, opts)
			if lease != nil {
				return lease, nil
			}
			if wait != nil {
				hasWait = true
				recovering = recovering || wait.recovering
				changed = wait.changed
			} else if !viewerror.AsViewError(err).IsViewNotFound() {
				return nil, err
			}
			if changed != nil {
				changes = append(changes, changed)
			}
		}
		if !hasWait {
			return nil, viewerror.NewViewNotFound("latest up query view %s is not found", shardID.String())
		}
		// An eligible recovery takes precedence over Ready across replicas.
		deadline := readyDeadline
		if recovering {
			deadline = recoveryDeadline
		}
		if shardsChanged != nil {
			changes = append(changes, shardsChanged)
		}
		if err := waitForPlanningChange(ctx, deadline, changes); err != nil {
			return nil, err
		}
	}
}

func waitForPlanningChange(ctx context.Context, deadline time.Time, changes []<-chan struct{}) error {
	waits := make([]reflect.SelectCase, 0, len(changes)+2)
	waits = append(waits, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())})
	for _, changed := range changes {
		waits = append(waits, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(changed)})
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

// AcquireReplicaWatchStream observes local eligibility without a View lease.
func (h *SNQueryViewHandler) AcquireReplicaWatchStream(ctx context.Context, pchannel string, unavailable <-chan struct{}) wal.ReplicaWatchStream {
	return h.replicas.AcquireStream(ctx, pchannel, unavailable)
}
