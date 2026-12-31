package adaptor

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func viewKey(v *viewpb.QueryViewOfShard) qviews.QueryViewKey {
	return qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(v.Meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(v.Meta.Version)}
}

// Restore this channel's committed views and retire any uncommitted reader
// preparations. Coord replays outstanding commands when ViewSync reconnects.
// Durable Up records are fenced in readViews so warm promotion enforces the
// same MinimumHandoffDataVersion and LoadInfoVersion isolation as cold recovery.
func (h *writerViewControl) seed(pchannel string, durable []*viewpb.QueryViewOfShard) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil {
		return
	}
	var commands []handler.ApplyView
	known := make(map[qviews.QueryViewKey]bool, len(durable))
	for _, v := range durable {
		known[viewKey(v)] = true
		local := proto.CloneOf(v)
		local.Meta.State = viewpb.QueryViewState_QueryViewStateUp
		commands = append(commands, handler.ApplyView{View: qviews.NewQueryViewAtWorkNodeFromProto(local)})
	}
	f := h.readSide.follower
	f.mu.Lock()
	for key, previous := range f.current {
		if !known[key] {
			local := proto.CloneOf(previous.definition)
			local.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
			commands = append(commands, handler.ApplyView{View: qviews.NewQueryViewAtWorkNodeFromProto(local)})
		}
	}
	f.mu.Unlock()
	sort.SliceStable(commands, func(i, j int) bool { return commands[j].View.Version().GT(commands[i].View.Version()) })
	// Install the new generation before removing stale fences or dispatching
	// any local command. Every previous watch target is tracked in f.current.
	h.readSide.readViews.FenceCommittedUpViews(durable)
	for _, cmd := range commands {
		if cmd.View.State() == qviews.QueryViewStateDropped {
			h.readSide.readViews.ClearCommittedUpFence(cmd.View.QueryViewKey())
		}
	}
	h.applyViewsLocked(commands, true)
}

type viewOperation struct {
	ctx               context.Context
	cancel            context.CancelFunc
	command           handler.ApplyView
	isSeedUp          bool
	isSeedCleanup     bool
	cleanupDone       atomic.Bool
	observeMu         sync.Mutex
	local             chan qviews.QueryViewAtWorkNode
	publication       <-chan struct{}
	publicationErr    error // protected by writerViewControl.mu
	cancelPublication context.CancelFunc
}

// Both the shard and the assignment waiter can report. Replacing the queued
// result must never block a shard callback on the coordinator.
func (op *viewOperation) observe(result qviews.QueryViewAtWorkNode) {
	// A replay can arrive after OnDropped but before coordinate runs.
	// Publish completion here without acquiring h.mu under the shard lock.
	if op.isSeedCleanup && result.State() == qviews.QueryViewStateDropped {
		op.cleanupDone.Store(true)
	}
	op.observeMu.Lock()
	defer op.observeMu.Unlock()
	select {
	case <-op.local:
	default:
	}
	op.local <- result
}

func (op *viewOperation) unrecoverableResult() qviews.QueryViewAtWorkNode {
	view := op.command.View.IntoProto()
	view.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
	return qviews.NewQueryViewAtWorkNodeFromProto(view)
}

// writerViewControl coordinates physical replicas on behalf of the logical SN.
// Shard locks only cover the local machine. Waiting for votes and catalog I/O
// runs independently so existing leases can keep serving while another RO loads.
type writerViewControl struct {
	catalog metastore.StreamingNodeCataLog
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	wg      sync.WaitGroup

	persistence *replica.PersistenceAdmission
	publisher   *replica.Publisher
	operations  map[qviews.QueryViewKey]*viewOperation
	// An entry tracks a published or in-flight Up until its fenced deletion.
	// A failed RPC can leave the catalog outcome unknown.
	up                   map[qviews.QueryViewKey]bool
	seedCleanups         map[qviews.QueryViewKey]bool
	authoritativeRetired map[qviews.QueryViewKey]bool
	readSide             *roWALAdaptorImpl
}

func newWriterViewControl(ctx context.Context, r *roWALAdaptorImpl, p *replica.Publisher, durable []*viewpb.QueryViewOfShard, catalog metastore.StreamingNodeCataLog) *writerViewControl {
	ctx, cancel := context.WithCancel(ctx)
	h := &writerViewControl{
		catalog: catalog, ctx: ctx, cancel: cancel, publisher: p, readSide: r,
		operations:           make(map[qviews.QueryViewKey]*viewOperation),
		up:                   make(map[qviews.QueryViewKey]bool),
		seedCleanups:         make(map[qviews.QueryViewKey]bool),
		authoritativeRetired: make(map[qviews.QueryViewKey]bool),
	}
	for _, v := range durable {
		h.up[viewKey(v)] = true
	}
	return h
}

func (h *writerViewControl) Stop() {
	h.mu.Lock()
	h.cancel()
	h.mu.Unlock()
	h.wg.Wait()
}

func (h *writerViewControl) TakeViewFeedback() qviews.ViewFeedbackWindow {
	return h.readSide.readViews.TakeViewFeedback()
}

func (h *writerViewControl) ViewFeedbackReady() <-chan struct{} {
	return h.readSide.readViews.ViewFeedbackReady()
}

func (h *writerViewControl) ApplyViews(batch []handler.ApplyView) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() == nil {
		h.applyViewsLocked(batch, false)
	}
}

func (h *writerViewControl) applyViewsLocked(batch []handler.ApplyView, seed bool) {
	for _, cmd := range batch {
		key := cmd.View.QueryViewKey()
		def := cmd.View.IntoProto()
		target := def.Meta.State
		committed, mayBeUp := h.up[key]
		activate := target == viewpb.QueryViewState_QueryViewStatePreparing || target == viewpb.QueryViewState_QueryViewStateUp
		previous := h.operations[key]
		if !seed && activate && h.seedCleanups[key] && !h.authoritativeRetired[key] && !mayBeUp && previous != nil && !previous.cleanupDone.Load() {
			// The orphan release still owns its callback. Reject the conflicting
			// replay immediately, before publishing or starting an assignment wait.
			if cmd.OnReport != nil {
				def.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
				cmd.OnReport(qviews.NewQueryViewAtWorkNodeFromProto(def))
			}
			continue
		}
		if previous != nil {
			previous.cancel()
		}
		ctx, cancel := context.WithCancel(h.ctx)
		op := &viewOperation{
			ctx: ctx, cancel: cancel, command: cmd, local: make(chan qviews.QueryViewAtWorkNode, 1),
			isSeedUp:      seed && target == viewpb.QueryViewState_QueryViewStateUp,
			isSeedCleanup: seed && target == viewpb.QueryViewState_QueryViewStateDropped,
		}
		h.operations[key] = op
		if op.isSeedCleanup {
			h.seedCleanups[key] = true
		} else {
			delete(h.seedCleanups, key)
		}
		if !seed && (target == viewpb.QueryViewState_QueryViewStateDown || target == viewpb.QueryViewState_QueryViewStateDropped) {
			h.authoritativeRetired[key] = true
			h.readSide.readViews.ClearCommittedUpFence(key)
		}
		if target == viewpb.QueryViewState_QueryViewStateUp && !mayBeUp {
			h.up[key] = false
		}
		initial, signal := target, target
		if target == viewpb.QueryViewState_QueryViewStateUp {
			initial = viewpb.QueryViewState_QueryViewStatePreparing
			if !committed {
				signal = initial
			}
		} else if target == viewpb.QueryViewState_QueryViewStatePreparing && committed {
			// A recovered Coord may replay Preparing after this writer already
			// committed Up. Keep Publisher at Up so lagging/reconnecting ROs
			// still activate Up instead of stalling at Ready.
			signal = viewpb.QueryViewState_QueryViewStateUp
		}
		// A rejected activation while a lease drains is not a drain
		// acknowledgement. Reattach the actual Down callback on replay.
		retired := activate && h.authoritativeRetired[key]
		if retired {
			initial = viewpb.QueryViewState_QueryViewStateDown
		}
		retireUp := target == viewpb.QueryViewState_QueryViewStateDropped && mayBeUp
		if retireUp {
			signal = viewpb.QueryViewState_QueryViewStateDown
		}
		gate := !retired && signal == viewpb.QueryViewState_QueryViewStatePreparing && def.Meta.RequiredStreamingVersion > 0
		if !gate && !retired {
			published := def
			if retireUp {
				published = viewWithPreemptServingLease(def)
			}
			h.publisher.PublishView(published, signal)
		}
		// A demoted reader retires keys omitted from its new writer's snapshot.
		f := h.readSide.follower
		f.mu.Lock()
		if target == viewpb.QueryViewState_QueryViewStateDropped {
			delete(f.current, key)
		} else {
			f.current[key] = &followerView{definition: def, target: target}
		}
		f.mu.Unlock()
		h.applyLocalLocked(op, initial)
		if gate {
			published := make(chan struct{})
			op.publication = published
			publicationCtx, cancelPublication := context.WithCancel(ctx) //nolint:gosec // Local retirement cancels this wait early. Operation completion cancels the parent.
			op.cancelPublication = cancelPublication
			h.wg.Go(func() {
				err := h.readSide.readQueries.WaitForAssignments(publicationCtx, def.Meta.Vchannel, def.Meta.RequiredStreamingVersion)
				h.mu.Lock()
				defer h.mu.Unlock()
				if publicationCtx.Err() != nil || errors.Is(err, context.Canceled) {
					return
				}
				if err != nil {
					op.publicationErr = err
					h.publishDownLocked(op)
					op.observe(op.unrecoverableResult())
				} else {
					h.publisher.PublishView(def, signal)
				}
				close(published)
			})
		}
		h.wg.Go(func() {
			defer cancel()
			h.coordinate(op, committed && !retired, retireUp)
		})
	}
}

// One operation owns coordination for this command. Replacing the command
// cancels its waits. Only the current operation may publish, apply or report.
func (h *writerViewControl) coordinate(op *viewOperation, committed, retireUp bool) {
	key := op.command.View.QueryViewKey()
	target := op.command.View.State()
	// Preparing has its own Ready wait. One Up command shares a deadline
	// across pre-commit Ready reports, commit retries and activation,
	// starting once local preparation and publication have finished.
	var upDeadline time.Time
	defer func() {
		h.mu.Lock()
		if h.operations[key] == op {
			delete(h.operations, key)
		}
		h.mu.Unlock()
	}()
	// A replay can supersede seed while its old instance is still draining.
	// Complete that same durable activation, including for a Preparing replay.
	restore := committed && (target == qviews.QueryViewStatePreparing || target == qviews.QueryViewStateUp)
	if restore {
		target = qviews.QueryViewStateUp
	}
	appliedUp, rebuiltLocal := false, false
	for {
		var result qviews.QueryViewAtWorkNode
		select {
		case <-op.ctx.Done():
			return
		case result = <-op.local:
		}
		state := result.State()
		// A reused runtime may already be Ready. Retirements and failure
		// reports must remain independent of a slow assignment save.
		if op.publication != nil && (state == qviews.QueryViewStateReady || state == qviews.QueryViewStateUp) {
			select {
			case <-op.ctx.Done():
				return
			case <-op.publication:
			}
			h.mu.Lock()
			if op.publicationErr != nil {
				result = op.unrecoverableResult()
				state = result.State()
			}
			h.mu.Unlock()
		}
		if restore && (state == qviews.QueryViewStateDown || state == qviews.QueryViewStateDropped) {
			if rebuiltLocal {
				return
			}
			next := viewpb.QueryViewState_QueryViewStateDropped
			if state == qviews.QueryViewStateDropped {
				next = viewpb.QueryViewState_QueryViewStatePreparing
				rebuiltLocal = true
			}
			h.mu.Lock()
			if op.ctx.Err() == nil {
				h.applyLocalLocked(op, next)
			}
			h.mu.Unlock()
			continue
		}
		switch {
		case target == qviews.QueryViewStateUp && !appliedUp && (state == qviews.QueryViewStateReady || state == qviews.QueryViewStateUp):
			upDeadline = h.syncDeadline(op.command.View.IntoProto())
			if !committed && !h.confirm(op.ctx, key, viewpb.QueryViewState_QueryViewStateReady, upDeadline, op.command.View.IntoProto()) {
				return
			}
			// Serialize the last publication and local dispatch with the next
			// command. The local callback only enqueues a result.
			h.mu.Lock()
			if op.ctx.Err() == nil {
				h.publisher.PublishView(op.command.View.IntoProto(), viewpb.QueryViewState_QueryViewStateUp)
				h.applyLocalLocked(op, viewpb.QueryViewState_QueryViewStateUp)
			}
			h.mu.Unlock()
			appliedUp = true
			continue
		case target == qviews.QueryViewStateUp && appliedUp && state == qviews.QueryViewStateUp:
			if h.publisher.WaitReports(op.ctx, key, viewpb.QueryViewState_QueryViewStateUp, upDeadline) != nil {
				return
			}
		case target == qviews.QueryViewStatePreparing && state == qviews.QueryViewStateReady:
			if h.publisher.WaitReports(op.ctx, key, viewpb.QueryViewState_QueryViewStateReady, h.syncDeadline(op.command.View.IntoProto())) != nil {
				return
			}
		case state == qviews.QueryViewStateUnrecoverable && (target == qviews.QueryViewStatePreparing || target == qviews.QueryViewStateUp):
			if op.isSeedUp {
				return
			}
			// Readers drain the failed view, including in a new writer's first
			// snapshot. Coord still receives the local failure and owns retirement.
			h.publishDown(op)
		case state == qviews.QueryViewStateDown || state == qviews.QueryViewStateDropped:
			// A lagging Coord can re-push Preparing/Up after local retirement.
			// Fast-forward its report through the same group Down barrier.
			if target != qviews.QueryViewStateDropped || retireUp {
				if target != qviews.QueryViewStateDown && !retireUp {
					h.publishDown(op)
				}
				if !h.confirm(op.ctx, key, viewpb.QueryViewState_QueryViewStateDown, replicaSyncDeadline(), result.IntoProto()) {
					return
				}
			}
		}

		h.mu.Lock()
		if op.ctx.Err() == nil {
			if state == qviews.QueryViewStateDropped {
				delete(h.seedCleanups, key)
				delete(h.authoritativeRetired, key)
			}
			if retireUp && state == qviews.QueryViewStateDropped {
				h.publisher.PublishView(op.command.View.IntoProto(), viewpb.QueryViewState_QueryViewStateDropped)
			}
			if op.command.OnReport != nil {
				op.command.OnReport(result)
			}
		}
		h.mu.Unlock()
		if state != qviews.QueryViewStatePreparing {
			return
		}
	}
}

func (h *writerViewControl) applyLocalLocked(op *viewOperation, state viewpb.QueryViewState) {
	local := op.command.View.IntoProto()
	local.Meta.State = state
	h.readSide.readViews.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(local), OnReport: op.observe}})
}

func (h *writerViewControl) publishDown(op *viewOperation) {
	h.mu.Lock()
	defer h.mu.Unlock()
	// An assignment failure already published Down before waking coordinate.
	if op.ctx.Err() == nil && op.publicationErr == nil {
		h.publishDownLocked(op)
	}
}

func (h *writerViewControl) publishDownLocked(op *viewOperation) {
	if op.cancelPublication != nil {
		op.cancelPublication()
	}
	h.publisher.PublishView(viewWithPreemptServingLease(op.command.View.IntoProto()), viewpb.QueryViewState_QueryViewStateDown)
}

func viewWithPreemptServingLease(view *viewpb.QueryViewOfShard) *viewpb.QueryViewOfShard {
	next := proto.CloneOf(view)
	if next.Meta.Control == nil {
		next.Meta.Control = &viewpb.QueryViewControl{}
	}
	next.Meta.Control.PreemptServingLease = true
	return next
}

func replicaSyncDeadline() time.Time {
	return time.Now().Add(paramtable.Get().QueryViewCfg.ReplicaSyncTimeout.GetAsDurationByParse())
}

func (h *writerViewControl) syncDeadline(view *viewpb.QueryViewOfShard) time.Time {
	cfg := &paramtable.Get().QueryViewCfg
	timeout := cfg.ReplicaSyncTimeout.GetAsDurationByParse()
	if h.readSide != nil && h.readSide.readViews != nil && h.readSide.readViews.IsNonEquivalentReplacement(view) {
		timeout = cfg.NonEquivalentReplicaSyncTimeout.GetAsDurationByParse()
	}
	return time.Now().Add(timeout)
}

func (h *writerViewControl) confirm(ctx context.Context, key qviews.QueryViewKey, want viewpb.QueryViewState, deadline time.Time, v *viewpb.QueryViewOfShard) bool {
	catalog := h.catalog.(interface {
		CommitReplicaQueryView(context.Context, *streamingpb.WALReplicaTopology, *viewpb.QueryViewOfShard) error
	})
	for ctx.Err() == nil {
		err := h.publisher.WithReports(ctx, key, want, deadline, func(t *streamingpb.WALReplicaTopology) error {
			// A superseding command must wait for this bounded attempt. Canceling
			// the RPC early could let its PUT reach the catalog after a DELETE.
			writerCtx, done, admitted := h.persistence.Begin(h.ctx)
			if !admitted {
				return context.Canceled
			}
			defer done()
			attempt, cancel := context.WithTimeout(writerCtx, 3*time.Second)
			defer cancel()
			return catalog.CommitReplicaQueryView(attempt, t, v)
		})
		if err == nil {
			h.mu.Lock()
			if ctx.Err() != nil {
				h.mu.Unlock()
				return false
			}
			if v.Meta.State == viewpb.QueryViewState_QueryViewStateUp {
				h.up[key] = true
			} else {
				delete(h.up, key)
			}
			h.mu.Unlock()
			return true
		}
		if ctx.Err() != nil || errors.Is(err, metastore.ErrRecoveryWriterFenced) {
			return false
		}
		mlog.RatedWarn(ctx, 5, "retrying WAL replica QueryView commit", mlog.String("view", key.String()), mlog.Err(err))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(100 * time.Millisecond):
		}
	}
	return false
}
