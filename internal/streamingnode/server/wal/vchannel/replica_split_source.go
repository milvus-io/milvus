// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package vchannel

import (
	"context"
	"maps"
	"math"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type splitSourceCloser interface {
	Close()
}

type splitSourceScannerStatus interface {
	Done() <-chan struct{}
	Error() error
}

type splitSourceScannerFunc func(
	ctx context.Context,
	parentPC, parentVC string,
	startAfter uint64,
	handle func(message.ImmutableMessage) bool,
) (splitSourceCloser, error)

func openDefaultSplitSourceScanner(
	ctx context.Context,
	parentPC, parentVC string,
	startAfter uint64,
	handle func(message.ImmutableMessage) bool,
	onClose func(),
) (splitSourceCloser, error) {
	w := streaming.WAL()
	if w == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("streaming WAL client is not initialized")
	}
	var filters []options.DeliverFilter
	if startAfter > 0 {
		filters = append(filters, options.DeliverFilterTimeTickGT(startAfter))
	}
	handler := &splitScannerHandler{handle: handle, onClose: onClose}
	return w.Read(ctx, streaming.ReadOption{
		PChannel:               parentPC,
		VChannel:               parentVC,
		DeliverPolicy:          options.DeliverPolicyAll(),
		DeliverFilters:         filters,
		MessageHandler:         handler,
		IgnorePauseConsumption: true,
	}), nil
}

type splitScannerHandler struct {
	handle  func(message.ImmutableMessage) bool
	onClose func()
	done    bool
}

func (h *splitScannerHandler) Handle(param message.HandleParam) message.HandleResult {
	if param.Message != nil {
		if param.Ctx != nil {
			if err := param.Ctx.Err(); err != nil {
				return message.HandleResult{Error: err}
			}
		}
		if !h.done && !h.handle(param.Message) {
			h.done = true
		}
		return message.HandleResult{MessageHandled: true}
	}
	var doneCh <-chan struct{}
	if param.Ctx != nil {
		doneCh = param.Ctx.Done()
	}
	select {
	case <-doneCh:
		return message.HandleResult{Error: param.Ctx.Err()}
	case msg, ok := <-param.Upstream:
		if !ok {
			if param.Ctx != nil && param.Ctx.Err() != nil {
				return message.HandleResult{Error: param.Ctx.Err()}
			}
			return message.HandleResult{Error: context.Canceled}
		}
		return message.HandleResult{Incoming: msg}
	}
}

func (h *splitScannerHandler) Close() {
	if h.onClose != nil {
		h.onClose()
	}
}

// splitSourceFollower tails a parent source shard S's WAL across PChannels
// during Prewarming (switchTick == 0) and Draining (switchTick > 0), forwarding
// only target-pure messages matching _st.vchannel == targetVC (plus deletes and
// flushes for tracked segments) into the target shard's QueryRuntime.
type splitSourceFollower struct {
	parentPC   string
	parentVC   string
	targetVC   string
	startAfter uint64
	observe    func(context.Context, walview.VChannelResourceEvent)
	openScan   splitSourceScannerFunc

	parentCtx context.Context
	ctx       context.Context
	cancel    context.CancelFunc

	mu               sync.Mutex
	switchTick       uint64
	reached          uint64
	reachedSwitch    bool
	pendingFlushTick uint64
	trackedSegments  map[int64]struct{}
	doneCh           chan struct{}
	done             bool
	err              error
	scanner          splitSourceCloser
}

func newSplitSourceFollower(
	parentCtx context.Context,
	parentVC, targetVC string,
	startAfter, switchTick uint64,
	observe func(context.Context, walview.VChannelResourceEvent),
	openScan splitSourceScannerFunc,
) *splitSourceFollower {
	ctx, cancel := context.WithCancel(parentCtx) //nolint:gosec // canceled by Close() or upon reaching SwitchTimeTick
	f := &splitSourceFollower{
		parentPC:        funcutil.ToPhysicalChannel(parentVC),
		parentVC:        parentVC,
		targetVC:        targetVC,
		startAfter:      startAfter,
		observe:         observe,
		openScan:        openScan,
		parentCtx:       parentCtx,
		ctx:             ctx,
		cancel:          cancel,
		switchTick:      switchTick,
		trackedSegments: make(map[int64]struct{}),
		doneCh:          make(chan struct{}),
	}
	if switchTick > 0 && startAfter >= switchTick {
		f.reachedSwitch = true
		f.done = true
		close(f.doneCh)
		cancel()
		return f
	}
	go f.run()
	return f
}

func (f *splitSourceFollower) fail(err error) {
	if err == nil {
		return
	}
	var toClose splitSourceCloser
	f.mu.Lock()
	if !f.done {
		f.err = err
		f.done = true
		close(f.doneCh)
		toClose = f.scanner
		f.scanner = nil
		f.cancel()
	}
	f.mu.Unlock()
	if toClose != nil {
		go toClose.Close()
	}
}

func (f *splitSourceFollower) run() {
	var scanner splitSourceCloser
	var err error
	if f.openScan != nil {
		scanner, err = f.openScan(f.ctx, f.parentPC, f.parentVC, f.startAfter, f.handleMessage)
	} else {
		scanner, err = openDefaultSplitSourceScanner(f.ctx, f.parentPC, f.parentVC, f.startAfter, f.handleMessage, func() {
			f.fail(merr.WrapErrServiceUnavailableMsg("split source scanner for %s closed before reaching switch tick", f.parentVC))
		})
	}
	if err != nil {
		f.fail(err)
		return
	}
	f.mu.Lock()
	if f.done {
		f.mu.Unlock()
		scanner.Close()
		return
	}
	f.scanner = scanner
	f.mu.Unlock()
	if st, ok := scanner.(splitSourceScannerStatus); ok {
		select {
		case <-f.doneCh:
		case <-st.Done():
			scanErr := st.Error()
			if scanErr == nil {
				scanErr = merr.WrapErrServiceUnavailableMsg("split source scanner for %s terminated before reaching switch tick", f.parentVC)
			}
			f.fail(scanErr)
		}
	}
}

func (f *splitSourceFollower) SetSwitchTimeTick(switchTick uint64) {
	if switchTick == 0 {
		return
	}
	var toClose splitSourceCloser
	var emitBarrier uint64
	f.mu.Lock()
	if f.switchTick == 0 {
		f.switchTick = switchTick
	}
	if !f.done && f.reached >= f.switchTick {
		emitBarrier = f.switchTick
		toClose = f.scanner
		f.scanner = nil
		f.reachedSwitch = true
		f.done = true
	}
	f.mu.Unlock()
	if emitBarrier > 0 {
		if f.observe != nil {
			f.observe(f.parentCtx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: emitBarrier},
				FromSplitSource: true,
			})
		}
		f.cancel()
		close(f.doneCh)
	}
	if toClose != nil {
		toClose.Close()
	}
}

func (f *splitSourceFollower) WaitSwitch(ctx context.Context) error {
	select {
	case <-f.doneCh:
		f.mu.Lock()
		err := f.err
		f.mu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *splitSourceFollower) Close() {
	var toClose splitSourceCloser
	f.mu.Lock()
	if !f.done {
		if !f.reachedSwitch && f.err == nil {
			f.err = merr.WrapErrServiceUnavailableMsg("split source follower for %s closed before reaching switch tick", f.parentVC)
		}
		f.done = true
		close(f.doneCh)
	}
	toClose = f.scanner
	f.scanner = nil
	f.cancel()
	f.mu.Unlock()
	if toClose != nil {
		toClose.Close()
	}
}

func (f *splitSourceFollower) handleMessage(msg message.ImmutableMessage) bool {
	ts := msg.TimeTick()
	f.mu.Lock()
	if f.done {
		f.mu.Unlock()
		return false
	}
	switchTick := f.switchTick
	if switchTick > 0 && ts > switchTick {
		if ts > f.reached {
			f.reached = ts
		}
		f.pendingFlushTick = 0
		f.reachedSwitch = true
		f.done = true
		toClose := f.scanner
		f.scanner = nil
		f.mu.Unlock()
		// Emit terminal QueryBarrier using uncanceled parentCtx BEFORE canceling
		// f.ctx or closing doneCh so ObserveEvent never drops the barrier.
		if f.observe != nil {
			f.observe(f.parentCtx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: switchTick},
				FromSplitSource: true,
			})
		}
		f.cancel()
		close(f.doneCh)
		if toClose != nil {
			go toClose.Close()
		}
		return false
	}
	filteredMsg, forward := filterSplitSourceMessage(f.ctx, msg, f.targetVC, f.trackedSegments)
	emitFlushBarrier := false
	if forward {
		if filteredMsg.MessageType() == message.MessageTypeFlush && ts > f.pendingFlushTick {
			f.pendingFlushTick = ts
		} else if f.pendingFlushTick > 0 && ts > f.pendingFlushTick {
			f.pendingFlushTick = 0
		}
	} else if f.pendingFlushTick > 0 && ts > f.pendingFlushTick {
		f.pendingFlushTick = 0
		emitFlushBarrier = true
	}
	f.mu.Unlock()

	if f.observe != nil {
		if forward {
			f.observe(f.parentCtx, walview.VChannelResourceEvent{Message: filteredMsg, FromSplitSource: true})
		} else if emitFlushBarrier {
			f.observe(f.parentCtx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: ts},
				FromSplitSource: true,
			})
		}
	}

	var toClose splitSourceCloser
	stop := false
	var finalBarrierTick uint64
	f.mu.Lock()
	if ts > f.reached {
		f.reached = ts
	}
	if f.switchTick > 0 && f.reached >= f.switchTick && !f.done {
		f.pendingFlushTick = 0
		f.reachedSwitch = true
		f.done = true
		toClose = f.scanner
		f.scanner = nil
		stop = true
		if !forward && !emitFlushBarrier {
			finalBarrierTick = f.reached
		}
	}
	f.mu.Unlock()
	if stop {
		if finalBarrierTick > 0 && f.observe != nil {
			f.observe(f.parentCtx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: finalBarrierTick},
				FromSplitSource: true,
			})
		}
		f.cancel()
		close(f.doneCh)
	}
	if toClose != nil {
		go toClose.Close()
	}
	return !stop
}

func matchSingleSplitSourceMessage(ctx context.Context, msg message.ImmutableMessage, targetVC string, tracked map[int64]struct{}) bool {
	st := message.SplitTargetOf(msg).GetVchannel()
	switch msg.MessageType() {
	case message.MessageTypeCreateSegment:
		if st != targetVC {
			return false
		}
		segID := message.MustAsImmutableCreateSegmentMessageV2(msg).Header().GetSegmentId()
		tracked[segID] = struct{}{}
		return true
	case message.MessageTypeInsert, message.MessageTypeUpsert:
		if st != targetVC {
			return false
		}
		_ = walview.ForEachSegmentInsertMessage(ctx, msg, 0, func(i walview.SegmentInsertMessage) error {
			if id := i.Assignment.GetSegmentAssignment().GetSegmentId(); id != 0 {
				tracked[id] = struct{}{}
			}
			return nil
		})
		return true
	case message.MessageTypeDelete:
		return st == "" || st == targetVC
	case message.MessageTypeFlush:
		segID := message.MustAsImmutableFlushMessageV2(msg).Header().GetSegmentId()
		if _, ok := tracked[segID]; ok || st == targetVC {
			return true
		}
		return false
	default:
		return false
	}
}

// filterSplitSourceMessage filters a message from parent source S for targetVC.
// Multi-message appends on S (including mixed-target batches split into _st=T1
// and _st=T2 sub-messages) are committed as a MessageTypeTxn whose outer message
// carries no _st; each inner message carries commit.TimeTick() and its own _st.
// When >= 2 inner messages match targetVC, they are reassembled into a single
// filtered ImmutableTxnMessage so all matching operations at commit.TimeTick()
// apply atomically before advancing splitSourceGrowingTimeTick.
func filterSplitSourceMessage(ctx context.Context, msg message.ImmutableMessage, targetVC string, tracked map[int64]struct{}) (message.ImmutableMessage, bool) {
	if msg.MessageType() != message.MessageTypeTxn {
		if matchSingleSplitSourceMessage(ctx, msg, targetVC, tracked) {
			return msg, true
		}
		return nil, false
	}
	txn := message.AsImmutableTxnMessage(msg)
	matched := make([]message.ImmutableMessage, 0, txn.Size())
	_ = txn.RangeOver(func(inner message.ImmutableMessage) error {
		if matchSingleSplitSourceMessage(ctx, inner, targetVC, tracked) {
			matched = append(matched, inner)
		}
		return nil
	})
	switch len(matched) {
	case 0:
		return nil, false
	case 1:
		return matched[0], true
	default:
		if len(matched) == txn.Size() {
			return msg, true
		}
		b := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(txn.Begin()))
		for _, m := range matched {
			b.Add(m)
		}
		filtered, _ := b.Build(message.MustAsImmutableCommitTxnMessageV2(txn.Commit()))
		return filtered, filtered != nil
	}
}

func (q *ReplicaQueries) updateSplitSource(ch *queryChannel, req *snview.AcquireResource) {
	var toClose *splitSourceFollower
	var toUpdate *splitSourceFollower
	var switchTick uint64

	ch.splitMu.Lock()
	dv := req.Key.QueryViewVersion.DataVersion
	ss := req.Meta.GetSplitSource()
	hasSplitHistory := (ss != nil && ss.GetParentVchannel() != "") || ch.lastParentVC != ""
	if hasSplitHistory && len(req.SealedSegmentIDs) > 0 {
		if ch.sealedBySplitView == nil {
			ch.sealedBySplitView = make(map[int64]qviews.DataVersion, len(req.SealedSegmentIDs))
		}
		for _, id := range req.SealedSegmentIDs {
			if existing, ok := ch.sealedBySplitView[id]; !ok || existing.GT(dv) {
				ch.sealedBySplitView[id] = dv
			}
		}
	}
	if ss == nil || ss.GetParentVchannel() == "" {
		if ch.lastParentVC != "" && (!ch.hasPostDrain || ch.postDrainVersion.GT(dv)) {
			ch.hasPostDrain = true
			ch.postDrainVersion = dv
		}
		if ch.splitFollower != nil {
			ch.splitFollower.mu.Lock()
			followerSucceeded := ch.splitFollower.done && ch.splitFollower.reachedSwitch && ch.splitFollower.err == nil
			ch.splitFollower.mu.Unlock()
			if followerSucceeded {
				ch.switchReached = true
				ch.splitFollower = nil
			}
		}
	} else {
		if ch.lastParentVC != "" && ch.lastParentVC != ss.GetParentVchannel() {
			if ch.splitFollower != nil {
				toClose = ch.splitFollower
				ch.splitFollower = nil
			}
			ch.latestSwitchTick = 0
			ch.switchReached = false
			ch.hasPostDrain = false
			ch.postDrainVersion = qviews.DataVersion{}
			ch.sealedBySplitView = nil
		}
		ch.lastParentVC = ss.GetParentVchannel()
		merged := proto.CloneOf(ss)
		if ch.splitSource != nil && ch.splitSource.GetParentVchannel() == merged.GetParentVchannel() {
			if ch.splitSource.GetGrowingStartAfterTimetick() > 0 &&
				(merged.GetGrowingStartAfterTimetick() == 0 || ch.splitSource.GetGrowingStartAfterTimetick() < merged.GetGrowingStartAfterTimetick()) {
				merged.GrowingStartAfterTimetick = ch.splitSource.GetGrowingStartAfterTimetick()
			}
			if ch.splitSource.GetSwitchTimetick() > merged.GetSwitchTimetick() {
				merged.SwitchTimetick = ch.splitSource.GetSwitchTimetick()
			}
		}
		if ch.latestSwitchTick > merged.GetSwitchTimetick() {
			merged.SwitchTimetick = ch.latestSwitchTick
		}
		ch.splitSource = merged
		if merged.GetSwitchTimetick() > ch.latestSwitchTick {
			ch.latestSwitchTick = merged.GetSwitchTimetick()
		}
		if ch.splitFollower != nil && ch.latestSwitchTick > 0 {
			toUpdate = ch.splitFollower
			switchTick = ch.latestSwitchTick
		}
	}
	ch.splitMu.Unlock()

	if toClose != nil {
		go toClose.Close()
	}
	if toUpdate != nil {
		toUpdate.SetSwitchTimeTick(switchTick)
	}
}

// startSplitSourceFollower launches (or restarts after a failed runtime
// Initialize attempt) the cross-PChannel source WAL follower right after
// install(view) installs the QueryRuntime in queryRuntimePreparing state, so
// startup events emitted before Initialize finishes are buffered in
// QueryRuntime.pending rather than dropped while m.runtime is nil.
func (q *ReplicaQueries) startSplitSourceFollower(meta *viewpb.QueryViewMeta) {
	q.startSplitSourceFollowerFrom(meta, 0)
}

func (q *ReplicaQueries) startSplitSourceFollowerFrom(meta *viewpb.QueryViewMeta, alreadyThrough uint64) {
	ch, _ := q.active.Get(meta.GetVchannel())
	if ch == nil {
		return
	}
	var observe func(context.Context, walview.VChannelResourceEvent)
	if ch.resources != nil {
		var ok bool
		observe, ok = ch.resources.CurrentObserver()
		if !ok {
			ch.splitMu.Lock()
			old := ch.splitFollower
			ch.splitFollower = nil
			ch.splitMu.Unlock()
			if old != nil {
				old.Close()
			}
			return
		}
	}
	ss := meta.GetSplitSource()
	ch.splitMu.Lock()
	old := ch.splitFollower
	ch.splitFollower = nil
	if ss != nil && ss.GetParentVchannel() != "" {
		switchTick := max(ss.GetSwitchTimetick(), ch.latestSwitchTick)
		startAfter := max(ss.GetGrowingStartAfterTimetick(), alreadyThrough)
		ch.splitFollower = newSplitSourceFollower(
			q.ctx,
			ss.GetParentVchannel(),
			meta.GetVchannel(),
			startAfter,
			switchTick,
			observe,
			q.splitSourceScanner,
		)
	}
	ch.splitMu.Unlock()
	if old != nil {
		old.Close()
	}
}

func (q *ReplicaQueries) waitSplitSourceSwitch(ctx context.Context, vc string) error {
	ch, _ := q.active.Get(vc)
	if ch == nil {
		return nil
	}
	ch.splitMu.Lock()
	if ch.switchReached {
		ch.splitMu.Unlock()
		return nil
	}
	follower := ch.splitFollower
	switchTick := max(ch.splitSource.GetSwitchTimetick(), ch.latestSwitchTick)
	parentVC := ch.lastParentVC
	hasPostDrain := ch.hasPostDrain
	ch.splitMu.Unlock()

	if follower == nil {
		return nil
	}
	// On a direct V1 -> V3 jump (hasPostDrain && switchTick == 0), resolve the
	// authoritative T_switch from the parent shard's persisted VChannelBase so
	// neither V1/V2 retries nor V3 can skip replaying parent tail through T_switch.
	if switchTick == 0 && hasPostDrain {
		if r := resource.Resource(); r != nil && r.StreamingNodeCatalog() != nil && parentVC != "" {
			base, err := r.StreamingNodeCatalog().GetVChannelBase(ctx, funcutil.ToPhysicalChannel(parentVC), parentVC)
			if err != nil {
				return err
			}
			if persisted := base.GetSplit().GetSwitchTimeTick(); persisted > 0 {
				ch.splitMu.Lock()
				if ch.lastParentVC == parentVC {
					if persisted > ch.latestSwitchTick {
						ch.latestSwitchTick = persisted
					}
					if ch.splitSource != nil && persisted > ch.splitSource.GetSwitchTimetick() {
						ch.splitSource.SwitchTimetick = persisted
					}
				}
				switchTick = max(persisted, ch.latestSwitchTick)
				ch.splitMu.Unlock()
				follower.SetSwitchTimeTick(switchTick)
			}
		}
		if switchTick == 0 {
			return merr.WrapErrServiceNotReadyMsg("split source %s switch timetick is not yet available", parentVC)
		}
	}
	if switchTick == 0 {
		return nil
	}
	if err := follower.WaitSwitch(ctx); err != nil {
		// If the follower failed (e.g., transient scanner error), recreate it
		// from the retained splitSource metadata on the next retry instead of
		// returning a permanently cached error.
		if ctx.Err() == nil {
			ch.splitMu.Lock()
			if ch.splitFollower == follower && ch.splitSource != nil && ch.splitSource.GetParentVchannel() != "" {
				var observe func(context.Context, walview.VChannelResourceEvent)
				if ch.resources != nil {
					observe, _ = ch.resources.CurrentObserver()
				}
				rebuildSwitch := max(ch.splitSource.GetSwitchTimetick(), ch.latestSwitchTick)
				ch.splitFollower = newSplitSourceFollower(
					q.ctx,
					ch.splitSource.GetParentVchannel(),
					vc,
					ch.splitSource.GetGrowingStartAfterTimetick(),
					rebuildSwitch,
					observe,
					q.splitSourceScanner,
				)
			}
			ch.splitMu.Unlock()
		}
		return err
	}
	ch.splitMu.Lock()
	if ch.splitFollower == follower {
		ch.switchReached = true
	}
	ch.splitMu.Unlock()
	return nil
}

func (q *ReplicaQueries) syncSplitSource(
	ctx context.Context,
	vc, parentVC string,
	target qviews.DataVersion,
	mu *sync.Mutex,
	emitted map[int64]qviews.DataVersion,
	drainCompleted *bool,
	knownLocal func(int64) bool,
	enqueue func(walview.VChannelResourceEvent) bool,
) error {
	ch, _ := q.active.Get(vc)
	postDrain := false
	if ch != nil {
		ch.splitMu.Lock()
		// Scope post-drain completion to views whose DataVersion has actually
		// reached the post-drain DataView (>= postDrainVersion). When multiple
		// replicas share one queryChannel, replica 2 acquiring V3 must not mark
		// replica 1's older V2 (< postDrainVersion) as post-drain.
		postDrain = ch.hasPostDrain && !ch.postDrainVersion.GT(target)
		ch.splitMu.Unlock()
	}
	mu.Lock()
	done := *drainCompleted
	mu.Unlock()
	if done && postDrain {
		return nil
	}
	if err := q.waitSplitSourceSwitch(ctx, vc); err != nil {
		return err
	}
	if err := q.syncSplitSourceSealsForTarget(ctx, vc, parentVC, target, mu, emitted, knownLocal, enqueue); err != nil {
		return err
	}
	if postDrain {
		mu.Lock()
		already := *drainCompleted
		if !already {
			if !enqueue(walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: math.MaxUint64 - 1},
				FromSplitSource: true,
			}) {
				mu.Unlock()
				return context.Canceled
			}
			*drainCompleted = true
		}
		mu.Unlock()
		if ch != nil {
			ch.splitMu.Lock()
			if ch.hasPostDrain && ch.switchReached {
				ch.splitFollower = nil
			}
			ch.splitMu.Unlock()
		}
	}
	return nil
}

func (q *ReplicaQueries) syncSplitSourceSeals(
	ctx context.Context,
	vc string,
	target qviews.DataVersion,
	enqueue func(walview.VChannelResourceEvent) bool,
) error {
	var mu sync.Mutex
	emitted := make(map[int64]qviews.DataVersion)
	return q.syncSplitSourceSealsForTarget(ctx, vc, "", target, &mu, emitted, nil, enqueue)
}

func (q *ReplicaQueries) syncSplitSourceSealsForTarget(
	ctx context.Context,
	vc, fallbackParentVC string,
	target qviews.DataVersion,
	mu *sync.Mutex,
	emitted map[int64]qviews.DataVersion,
	knownLocal func(int64) bool,
	enqueue func(walview.VChannelResourceEvent) bool,
) error {
	ch, _ := q.active.Get(vc)
	parentVC := fallbackParentVC
	var sealedByView map[int64]qviews.DataVersion
	if ch != nil {
		ch.splitMu.Lock()
		if p := ch.splitSource.GetParentVchannel(); p != "" {
			parentVC = p
		} else if parentVC == "" {
			parentVC = ch.lastParentVC
		}
		if len(ch.sealedBySplitView) > 0 {
			sealedByView = maps.Clone(ch.sealedBySplitView)
		}
		ch.splitMu.Unlock()
	}

	if (target == qviews.DataVersion{}) || (parentVC == "" && len(sealedByView) == 0) {
		return nil
	}
	emitOnce := func(segID int64, sealedDV qviews.DataVersion) bool {
		mu.Lock()
		_, already := emitted[segID]
		if !already {
			if !enqueue(walview.VChannelResourceEvent{
				SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID:           segID,
					VChannel:            vc,
					SealedAtDataVersion: sealedDV,
				},
			}) {
				mu.Unlock()
				return false
			}
			emitted[segID] = sealedDV
		}
		mu.Unlock()
		return true
	}

	inParentCatalog := make(map[int64]struct{})
	if parentVC != "" {
		parentPC := funcutil.ToPhysicalChannel(parentVC)
		assignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, parentPC)
		if err != nil {
			return err
		}
		for _, s := range assignments {
			if s.Vchannel != parentVC || s.GetSplitTargetVchannel() != vc {
				continue
			}
			inParentCatalog[s.SegmentId] = struct{}{}
			if s.SealedAtDataVersion == nil {
				if viewDV, listed := sealedByView[s.SegmentId]; listed && !viewDV.GT(target) {
					return merr.WrapErrServiceNotReadyMsg("split source segment %d sealed version is not yet persisted", s.SegmentId)
				}
				continue
			}
			actualDV := qviews.FromProtoDataVersion(s.SealedAtDataVersion)
			if ch != nil {
				ch.splitMu.Lock()
				if ch.sealedBySplitView != nil {
					ch.sealedBySplitView[s.SegmentId] = actualDV
				}
				ch.splitMu.Unlock()
			}
			if !actualDV.GT(target) {
				if !emitOnce(s.SegmentId, actualDV) {
					return context.Canceled
				}
			}
		}
	}

	var localCatalog map[int64]struct{}
	isLocal := func(segID int64) (bool, error) {
		if knownLocal != nil && knownLocal(segID) {
			return true, nil
		}
		if recovery := q.writerRecovery(); recovery != nil {
			if mod := recovery.Module(vc); mod != nil {
				mod.mu.Lock()
				_, exists := mod.segments[segID]
				mod.mu.Unlock()
				if exists {
					return true, nil
				}
			}
		}
		if localCatalog == nil {
			localCatalog = make(map[int64]struct{})
			if q.channel != "" {
				localAssignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, q.channel)
				if err != nil {
					return false, err
				}
				for _, s := range localAssignments {
					if s.Vchannel == vc {
						localCatalog[s.SegmentId] = struct{}{}
					}
				}
			}
		}
		_, exists := localCatalog[segID]
		return exists, nil
	}

	for segID, dv := range sealedByView {
		if _, ok := inParentCatalog[segID]; ok {
			continue
		}
		if !dv.GT(target) {
			mu.Lock()
			_, already := emitted[segID]
			mu.Unlock()
			if already {
				continue
			}
			local, err := isLocal(segID)
			if err != nil {
				return err
			}
			if local {
				continue
			}
			if !emitOnce(segID, dv) {
				return context.Canceled
			}
		}
	}
	return nil
}

type splitParentCapture struct {
	parentVC          string
	parentStartAfter  uint64
	parentEnd         uint64
	switchTick        uint64
	summary           *walsummary.QuerySnapshot
	parentTail        []message.ImmutableMessage
	parentTailThrough uint64
}

func (p *splitParentCapture) wrapStream(ctx context.Context, target wal.TransformLogStream) wal.TransformLogStream {
	if p == nil {
		return target
	}
	var parentStream wal.TransformLogStream
	if p.summary != nil && p.parentEnd > p.parentStartAfter {
		parentStream = p.summary.NewStream(ctx, p.parentTail, p.parentEnd)
	}
	return newChainedTransformLogStream(p.parentVC, p.parentStartAfter, p.parentEnd, p.switchTick, parentStream, target)
}

func (p *splitParentCapture) applyParentTailToView(ctx context.Context, view *walview.VChannelWALView) error {
	if p == nil || len(p.parentTail) == 0 {
		return nil
	}
	byID := make(map[int64]*walview.VisibleSegment, len(view.SegmentSnapshot.Segments))
	for i := range view.SegmentSnapshot.Segments {
		seg := &view.SegmentSnapshot.Segments[i]
		byID[seg.SegmentID] = seg
	}
	for _, msg := range p.parentTail {
		switch msg.MessageType() {
		case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeTxn:
			seen := make(map[int64]bool)
			err := walview.ForEachSegmentInsertMessage(ctx, msg, 0, func(i walview.SegmentInsertMessage) error {
				id := i.Assignment.GetSegmentAssignment().GetSegmentId()
				if seg := byID[id]; seg != nil && i.TimeTick > seg.Assignment.GetCheckpointTimeTick() && !seen[id] {
					seg.Data.InsertMessages = append(seg.Data.InsertMessages, msg)
					seen[id] = true
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// readSplitParentTail synchronously materializes parent source S's bounded WAL
// tail (startAfter, switchTick] during Draining recovery so uncheckpointed S
// inserts and CreateSegment records are loaded BEFORE Stage 2 (T_i > switchTick)
// delete replay runs.
func (q *ReplicaQueries) readSplitParentTail(
	ctx context.Context,
	parentPC, parentVC, targetVC string,
	startAfter, switchTick uint64,
) ([]message.ImmutableMessage, error) {
	if switchTick == 0 || startAfter >= switchTick {
		return nil, nil
	}
	if q.splitSourceScanner == nil && streaming.WAL() == nil {
		return nil, nil
	}
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	var collected []message.ImmutableMessage
	var scanErr error
	var reachedEnd bool
	tracked := make(map[int64]struct{})
	done := make(chan struct{})
	var doneOnce sync.Once
	finish := func(err error) {
		mu.Lock()
		if !reachedEnd && err != nil && scanErr == nil {
			scanErr = err
		}
		if err == nil {
			reachedEnd = true
		}
		mu.Unlock()
		doneOnce.Do(func() {
			close(done)
			cancel()
		})
	}
	handle := func(msg message.ImmutableMessage) bool {
		ts := msg.TimeTick()
		if ts > switchTick {
			finish(nil)
			return false
		}
		mu.Lock()
		filteredMsg, forward := filterSplitSourceMessage(scanCtx, msg, targetVC, tracked)
		if forward {
			collected = append(collected, filteredMsg)
		}
		mu.Unlock()
		if ts >= switchTick {
			finish(nil)
			return false
		}
		return true
	}
	var scanner splitSourceCloser
	var err error
	if q.splitSourceScanner != nil {
		scanner, err = q.splitSourceScanner(scanCtx, parentPC, parentVC, startAfter, handle)
	} else {
		scanner, err = openDefaultSplitSourceScanner(scanCtx, parentPC, parentVC, startAfter, handle, func() {
			finish(merr.WrapErrServiceUnavailableMsg("split parent tail scanner for %s closed before reaching switch tick", parentVC))
		})
	}
	if err != nil {
		return nil, err
	}
	defer scanner.Close()
	var scannerDone <-chan struct{}
	st, hasStatus := scanner.(splitSourceScannerStatus)
	if hasStatus {
		scannerDone = st.Done()
	}
	select {
	case <-done:
	case <-scannerDone:
		serr := st.Error()
		if serr == nil {
			serr = merr.WrapErrServiceUnavailableMsg("split parent tail scanner for %s terminated before reaching switch tick", parentVC)
		}
		finish(serr)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	mu.Lock()
	out, ferr := collected, scanErr
	mu.Unlock()
	if ferr != nil {
		return nil, ferr
	}
	return out, nil
}

// captureSplitParent merges residual target-pure segments from parent source S
// into the capture segment map (filtering out segments already sealed in
// target T_i's DataView) and loads parent S's WALSummary for S-side delete
// replay when unsealed residual segments exist.
func (q *ReplicaQueries) captureSplitParent(
	ctx context.Context,
	meta *viewpb.QueryViewMeta,
	scope captureScope,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
) (*splitParentCapture, error) {
	ss := meta.GetSplitSource()
	parentVC := ss.GetParentVchannel()
	if parentVC == "" {
		return nil, nil
	}
	parentPC := funcutil.ToPhysicalChannel(parentVC)
	assignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, parentPC)
	if err != nil {
		return nil, err
	}
	ch, _ := q.active.Get(meta.GetVchannel())
	var sealedByView map[int64]qviews.DataVersion
	if ch != nil {
		ch.splitMu.Lock()
		if len(ch.sealedBySplitView) > 0 {
			sealedByView = maps.Clone(ch.sealedBySplitView)
		}
		ch.splitMu.Unlock()
	}

	version := qviews.FromProtoDataVersion(meta.GetVersion().GetDataVersion())
	hasUnsealedParent := false
	minParentStartAfter := uint64(math.MaxUint64)
	minParentCheckpoint := uint64(math.MaxUint64)
	for _, s := range assignments {
		if s.Vchannel != parentVC || s.GetSplitTargetVchannel() != meta.GetVchannel() {
			continue
		}
		if _, exists := segments[s.SegmentId]; exists {
			continue
		}
		cloned := proto.CloneOf(s)
		cloned.Vchannel = meta.GetVchannel()
		if cloned.SealedAtDataVersion != nil {
			if ch != nil {
				actualDV := qviews.FromProtoDataVersion(cloned.SealedAtDataVersion)
				ch.splitMu.Lock()
				if ch.sealedBySplitView != nil {
					ch.sealedBySplitView[cloned.SegmentId] = actualDV
				}
				ch.splitMu.Unlock()
			}
		} else if dv, ok := sealedByView[s.SegmentId]; ok && !dv.GT(version) {
			return nil, merr.WrapErrServiceNotReadyMsg("split source segment %d sealed version is not yet persisted", s.SegmentId)
		}
		if cloned.SealedAtDataVersion == nil || qviews.FromProtoDataVersion(cloned.SealedAtDataVersion).GT(version) {
			if cloned.State != streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED {
				hasUnsealedParent = true
				startAfter := cloned.GetStat().GetCreateSegmentTimeTick()
				if startAfter > 0 {
					startAfter--
				}
				if startAfter < minParentStartAfter {
					minParentStartAfter = startAfter
				}
				if cloned.GetCheckpointTimeTick() < minParentCheckpoint {
					minParentCheckpoint = cloned.GetCheckpointTimeTick()
				}
			}
		}
		segments[cloned.SegmentId] = cloned
	}

	switchTick := ss.GetSwitchTimetick()
	var parentTail []message.ImmutableMessage
	var parentTailThrough uint64
	if scope == captureGrowing && switchTick > 0 {
		// GrowingTransformStartAfterTimeTick caps W_S at min(queryObservedTimeTick,
		// createSegmentTimeTick) over pending L1 segments, so an unpersisted
		// pending L1 segment's CreateSegment record can sit at TimeTick ==
		// GrowingStartAfterTimetick. Start the WAL scan one tick earlier (matching
		// CreateSegmentTimeTick - 1 above) so DeliverFilterTimeTickGT includes any
		// CreateSegment at TimeTick == GrowingStartAfterTimetick, while filtering
		// non-CreateSegment records at <= dataStartAfter to avoid replaying
		// already-persisted data or deletes.
		dataStartAfter := ss.GetGrowingStartAfterTimetick()
		if minParentCheckpoint < math.MaxUint64 && (dataStartAfter == 0 || minParentCheckpoint < dataStartAfter) {
			dataStartAfter = minParentCheckpoint
		}
		tailStart := dataStartAfter
		if gs := ss.GetGrowingStartAfterTimetick(); gs > 0 && tailStart == gs {
			tailStart = gs - 1
		}
		if tailStart < switchTick {
			tail, err := q.readSplitParentTail(ctx, parentPC, parentVC, meta.GetVchannel(), tailStart, switchTick)
			if err != nil {
				return nil, err
			}
			if tail != nil || q.splitSourceScanner != nil || streaming.WAL() != nil {
				if tailStart < dataStartAfter && len(tail) > 0 {
					filtered := tail[:0]
					for _, msg := range tail {
						if msg.TimeTick() <= dataStartAfter && msg.MessageType() != message.MessageTypeCreateSegment {
							continue
						}
						filtered = append(filtered, msg)
					}
					tail = filtered
				}
				parentTail = tail
				parentTailThrough = switchTick
				for _, msg := range parentTail {
					if msg.MessageType() == message.MessageTypeCreateSegment {
						create := message.MustAsImmutableCreateSegmentMessageV2(msg)
						id := create.Header().GetSegmentId()
						if segments[id] == nil {
							if dv, ok := sealedByView[id]; ok && !dv.GT(version) {
								return nil, merr.WrapErrServiceNotReadyMsg("split source segment %d sealed version is not yet persisted", id)
							}
							segMeta := segment.NewSegmentAssignmentMetaFromCreateSegmentMessage(create)
							segMeta.Vchannel = meta.GetVchannel()
							segMeta.SplitTargetVchannel = meta.GetVchannel()
							segments[id] = segMeta
							hasUnsealedParent = true
							if ts := msg.TimeTick(); ts > 0 && ts-1 < minParentStartAfter {
								minParentStartAfter = ts - 1
							}
						}
					}
				}
			}
		}
	}

	if scope != captureGrowing || (!hasUnsealedParent && parentTailThrough == 0) {
		return nil, nil
	}
	if minParentStartAfter == math.MaxUint64 {
		minParentStartAfter = 0
	}
	parentStartAfter := max(minParentStartAfter, ss.GetGrowingStartAfterTimetick(), meta.GetTransformStartAfterTimetick())
	var parentSummary *walsummary.QuerySnapshot
	var parentEnd uint64
	if cm := resource.Resource().ChunkManager(); cm != nil {
		store := walsummary.NewStore(cm, parentPC, 0)
		snap, err := walsummary.ReadSnapshot(ctx, store, math.MaxInt64)
		if err != nil {
			return nil, err
		}
		parentSummary = snap.QuerySnapshots(store, []string{parentVC})[parentVC]
		parentEnd = parentSummary.EndTimeTick()
		if switchTick > 0 {
			if parentTailThrough >= switchTick {
				parentEnd = switchTick
			} else if switchTick < parentEnd {
				parentEnd = switchTick
			}
		}
	}
	return &splitParentCapture{
		parentVC:          parentVC,
		parentStartAfter:  parentStartAfter,
		parentEnd:         parentEnd,
		switchTick:        switchTick,
		summary:           parentSummary,
		parentTail:        parentTail,
		parentTailThrough: parentTailThrough,
	}, nil
}

// chainedTransformLogStream keeps parent S's TransformLog replay strictly in
// P_source's TimeTick space (parentStartAfter, parentEnd] before chaining into
// target T_i's TransformLog in P_target's post-switch TimeTick space
// (max(opt.StartAfterTimeTick, switchTick), opt.EndTimeTick].
type chainedTransformLogStream struct {
	parentVC         string
	parentStartAfter uint64
	parentEnd        uint64
	switchTick       uint64
	parent           wal.TransformLogStream
	target           wal.TransformLogStream
	errMu            sync.Mutex
	err              error
	done             chan struct{}
	closeOnce        sync.Once
}

func newChainedTransformLogStream(
	parentVC string,
	parentStartAfter, parentEnd, switchTick uint64,
	parent, target wal.TransformLogStream,
) wal.TransformLogStream {
	if target == nil && parent == nil {
		return nil
	}
	return &chainedTransformLogStream{
		parentVC:         parentVC,
		parentStartAfter: parentStartAfter,
		parentEnd:        parentEnd,
		switchTick:       switchTick,
		parent:           parent,
		target:           target,
		done:             make(chan struct{}),
	}
}

func (c *chainedTransformLogStream) setErr(err error) {
	if err == nil {
		return
	}
	c.errMu.Lock()
	if c.err == nil {
		c.err = err
	}
	c.errMu.Unlock()
}

func (c *chainedTransformLogStream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// If there is no parent replay range, go directly to Stage 2.
	if c.parent == nil || c.parentEnd <= c.parentStartAfter {
		return c.subscribeTarget(ctx, opt)
	}
	// Non-blocking Stage 1 -> Stage 2 handoff so bounded handler channels (e.g.
	// drainDeleteReplay's 16-entry buffer) can drain concurrently without
	// deadlocking Subscribe.
	subCtx, cancel := context.WithCancel(ctx) //nolint:gosec // canceled by chainedTransformLogSubscription.Close()
	synced := make(chan struct{})
	var syncOnce sync.Once
	parentHandler := &chainedParentHandler{
		delegate: opt.Handler,
		endTick:  c.parentEnd,
		onDone:   func() { syncOnce.Do(func() { close(synced) }) },
	}
	parentSub, err := c.parent.Subscribe(subCtx, wal.TransformLogSubscriptionOption{
		VChannel:           c.parentVC,
		StartAfterTimeTick: c.parentStartAfter,
		EndTimeTick:        c.parentEnd,
		Handler:            parentHandler,
	})
	if err != nil {
		cancel()
		return nil, err
	}
	sub := &chainedTransformLogSubscription{
		stream:    c,
		vc:        opt.VChannel,
		ctx:       subCtx,
		cancel:    cancel,
		parentSub: parentSub,
	}
	sub.wg.Add(1)
	go sub.driveStage2(opt, synced)
	return sub, nil
}

func (c *chainedTransformLogStream) subscribeTarget(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	// During Prewarming (switchTick == 0) or before P_target observes switchTick,
	// T_i has zero post-switch transforms to replay.
	if c.target == nil || c.switchTick == 0 || (opt.EndTimeTick > 0 && opt.EndTimeTick <= c.switchTick) {
		if opt.Handler != nil {
			go opt.Handler.Handle(wal.TransformLogStreamEvent{
				SyncUp: &wal.TransformLogSyncUp{TimeTick: opt.EndTimeTick},
			})
		}
		return noopTransformLogSubscription{vc: opt.VChannel}, nil
	}
	targetOpt := opt
	if opt.StartAfterTimeTick > c.switchTick && (opt.EndTimeTick == 0 || opt.StartAfterTimeTick <= opt.EndTimeTick) {
		targetOpt.StartAfterTimeTick = opt.StartAfterTimeTick
	} else {
		targetOpt.StartAfterTimeTick = c.switchTick
	}
	return c.target.Subscribe(ctx, targetOpt)
}

func (c *chainedTransformLogStream) Done() <-chan struct{} {
	if c.target != nil {
		return c.target.Done()
	}
	return c.done
}

func (c *chainedTransformLogStream) Error() error {
	c.errMu.Lock()
	err := c.err
	c.errMu.Unlock()
	if err != nil {
		return err
	}
	if c.target != nil {
		return c.target.Error()
	}
	if c.parent != nil {
		return c.parent.Error()
	}
	return nil
}

type chainedTransformLogSubscription struct {
	stream    *chainedTransformLogStream
	vc        string
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	closed    bool
	parentSub wal.TransformLogSubscription
	targetSub wal.TransformLogSubscription
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func (s *chainedTransformLogSubscription) ID() int64        { return 0 }
func (s *chainedTransformLogSubscription) VChannel() string { return s.vc }

func (s *chainedTransformLogSubscription) driveStage2(opt wal.TransformLogSubscriptionOption, synced <-chan struct{}) {
	defer s.wg.Done()
	c := s.stream
	select {
	case <-synced:
	case <-c.parent.Done():
	case <-s.ctx.Done():
		return
	}
	s.mu.Lock()
	pSub := s.parentSub
	s.parentSub = nil
	closed := s.closed
	s.mu.Unlock()
	if pSub != nil {
		_ = pSub.Close()
	}
	if closed || s.ctx.Err() != nil {
		return
	}
	if err := c.parent.Error(); err != nil {
		c.setErr(err)
		if opt.Handler != nil {
			opt.Handler.Close()
		}
		return
	}
	tSub, err := c.subscribeTarget(s.ctx, opt)
	if err != nil {
		c.setErr(err)
		if opt.Handler != nil {
			opt.Handler.Close()
		}
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = tSub.Close()
		return
	}
	s.targetSub = tSub
	s.mu.Unlock()
}

func (s *chainedTransformLogSubscription) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.mu.Lock()
		s.closed = true
		pSub := s.parentSub
		tSub := s.targetSub
		s.parentSub = nil
		s.targetSub = nil
		s.mu.Unlock()
		if pSub != nil {
			_ = pSub.Close()
		}
		if tSub != nil {
			_ = tSub.Close()
		}
		s.wg.Wait()
	})
	return nil
}

func (c *chainedTransformLogStream) Close() error {
	c.closeOnce.Do(func() {
		if c.parent != nil {
			_ = c.parent.Close()
		}
		if c.target != nil {
			_ = c.target.Close()
		}
		close(c.done)
	})
	return nil
}

type noopTransformLogSubscription struct{ vc string }

func (s noopTransformLogSubscription) ID() int64        { return 0 }
func (s noopTransformLogSubscription) VChannel() string { return s.vc }
func (s noopTransformLogSubscription) Close() error     { return nil }

type chainedParentHandler struct {
	delegate wal.TransformLogEventHandler
	endTick  uint64
	onDone   func()
}

func (h *chainedParentHandler) Handle(ev wal.TransformLogStreamEvent) {
	if ev.Entry != nil && (h.endTick == 0 || ev.Entry.GetTimeTick() <= h.endTick) {
		h.delegate.Handle(wal.TransformLogStreamEvent{Entry: ev.Entry})
	}
	if ev.SyncUp != nil && (h.endTick == 0 || ev.SyncUp.TimeTick >= h.endTick) {
		h.onDone()
	}
}

func (h *chainedParentHandler) Close() {
	h.onDone()
}
