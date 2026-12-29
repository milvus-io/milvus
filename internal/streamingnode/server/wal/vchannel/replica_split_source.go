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
	"slices"
	"sync"

	"github.com/cockroachdb/errors"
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
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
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
	startFrom message.MessageID,
	startAfter uint64,
	handle func(message.ImmutableMessage) bool,
	onClose func(),
) (splitSourceCloser, error) {
	w := streaming.WAL()
	if w == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("streaming WAL client is not initialized")
	}
	policy := options.DeliverPolicyAll()
	if startFrom != nil {
		policy = options.DeliverPolicyStartFrom(startFrom)
	}
	var filters []options.DeliverFilter
	if startAfter > 0 {
		filters = append(filters, options.DeliverFilterTimeTickGT(startAfter))
	}
	handler := &splitScannerHandler{handle: handle, onClose: onClose}
	return w.Read(ctx, streaming.ReadOption{
		PChannel:               parentPC,
		VChannel:               parentVC,
		DeliverPolicy:          policy,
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
	parentPC       string
	parentVC       string
	targetVC       string
	startFrom      message.MessageID
	startAfter     uint64
	dataStartAfter uint64
	observe        func(context.Context, walview.VChannelResourceEvent)
	openScan       splitSourceScannerFunc

	parentCtx context.Context
	ctx       context.Context
	cancel    context.CancelFunc

	mu               sync.Mutex
	switchTick       uint64
	reached          uint64
	reachedSwitch    bool
	pendingFlushTick uint64
	trackedSegments  map[int64]struct{}
	openedCh         chan struct{}
	openedOnce       sync.Once
	progressCh       chan struct{}
	doneCh           chan struct{}
	done             bool
	err              error
	scanner          splitSourceCloser
}

type splitSourceFollowerConfig struct {
	startFrom      message.MessageID
	dataStartAfter uint64
	hasDataFilter  bool
	initialTracked map[int64]struct{}
}

func newSplitSourceFollower(
	parentCtx context.Context,
	parentVC, targetVC string,
	startAfter, switchTick uint64,
	observe func(context.Context, walview.VChannelResourceEvent),
	openScan splitSourceScannerFunc,
) *splitSourceFollower {
	f := newSplitSourceFollowerInactive(parentCtx, parentVC, targetVC, startAfter, switchTick, observe, openScan, splitSourceFollowerConfig{})
	f.start()
	return f
}

func newSplitSourceFollowerInactive(
	parentCtx context.Context,
	parentVC, targetVC string,
	startAfter, switchTick uint64,
	observe func(context.Context, walview.VChannelResourceEvent),
	openScan splitSourceScannerFunc,
	cfg splitSourceFollowerConfig,
) *splitSourceFollower {
	dataStartAfter := startAfter
	if cfg.hasDataFilter {
		dataStartAfter = cfg.dataStartAfter
	}
	tracked := make(map[int64]struct{}, len(cfg.initialTracked))
	for id := range cfg.initialTracked {
		tracked[id] = struct{}{}
	}
	ctx, cancel := context.WithCancel(parentCtx) //nolint:gosec // canceled by Close() or upon reaching SwitchTimeTick
	return &splitSourceFollower{
		parentPC:        funcutil.ToPhysicalChannel(parentVC),
		parentVC:        parentVC,
		targetVC:        targetVC,
		startFrom:       cfg.startFrom,
		startAfter:      startAfter,
		dataStartAfter:  dataStartAfter,
		observe:         observe,
		openScan:        openScan,
		parentCtx:       parentCtx,
		ctx:             ctx,
		cancel:          cancel,
		switchTick:      switchTick,
		trackedSegments: tracked,
		openedCh:        make(chan struct{}),
		progressCh:      make(chan struct{}),
		doneCh:          make(chan struct{}),
	}
}

func (f *splitSourceFollower) markOpened() {
	f.openedOnce.Do(func() {
		close(f.openedCh)
	})
}

func (f *splitSourceFollower) notifyProgressLocked() {
	close(f.progressCh)
	f.progressCh = make(chan struct{})
}

func (f *splitSourceFollower) DataStartAfter() uint64 {
	return f.dataStartAfter
}

func (f *splitSourceFollower) start() {
	f.mu.Lock()
	if f.done {
		f.mu.Unlock()
		return
	}
	switchTick := f.switchTick
	dataStartAfter := f.dataStartAfter
	if switchTick > 0 && dataStartAfter >= switchTick {
		f.reached = max(dataStartAfter, switchTick)
		f.reachedSwitch = true
		f.done = true
		f.notifyProgressLocked()
		f.mu.Unlock()
		f.markOpened()
		if f.observe != nil {
			f.observe(f.parentCtx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: switchTick + 1},
				FromSplitSource: true,
			})
		}
		f.cancel()
		close(f.doneCh)
		return
	}
	f.mu.Unlock()
	go f.run()
}

func (f *splitSourceFollower) trackedSnapshot() map[int64]struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.trackedSegments)
}

func (f *splitSourceFollower) Reached() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reached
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
		scanner, err = openDefaultSplitSourceScanner(f.ctx, f.parentPC, f.parentVC, f.startFrom, f.startAfter, f.handleMessage, func() {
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
	f.markOpened()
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

func (f *splitSourceFollower) WaitReached(ctx context.Context, targetTick uint64) error {
	select {
	case <-f.openedCh:
	case <-f.doneCh:
	case <-ctx.Done():
		return ctx.Err()
	}
	for {
		f.mu.Lock()
		if f.err != nil {
			err := f.err
			f.mu.Unlock()
			return err
		}
		if f.done || f.reachedSwitch || targetTick <= f.dataStartAfter || f.reached >= targetTick {
			f.mu.Unlock()
			return nil
		}
		ch := f.progressCh
		f.mu.Unlock()
		select {
		case <-ch:
		case <-f.doneCh:
		case <-ctx.Done():
			return ctx.Err()
		}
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
			f.notifyProgressLocked()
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
	var filteredMsg message.ImmutableMessage
	var forward bool
	if ts > f.dataStartAfter || msg.MessageType() == message.MessageTypeCreateSegment {
		filteredMsg, forward = filterSplitSourceMessage(f.ctx, msg, f.targetVC, f.trackedSegments)
	}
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
		f.notifyProgressLocked()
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

type splitSourceTap struct {
	messages []message.ImmutableMessage
}

func (q *ReplicaQueries) updateSplitSource(ch *queryChannel, req *snview.AcquireResource) {
	if post := q.updateSplitSourceDeferred(ch, req); post != nil {
		post()
	}
}

func (q *ReplicaQueries) updateSplitSourceDeferred(ch *queryChannel, req *snview.AcquireResource) func() {
	var toClose *splitSourceFollower
	var toUpdate *splitSourceFollower
	var switchTick uint64

	ch.splitMu.Lock()
	dv := req.Key.QueryViewVersion.DataVersion
	ss := req.Meta.GetSplitSource()
	if ss == nil || ss.GetParentVchannel() == "" {
		if (ch.lastParentVC != "" || ch.hasPostDrain) && (!ch.hasPostDrain || ch.postDrainVersion.GT(dv)) {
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
		if (!ch.hasPostDrain || dv.GT(ch.postDrainVersion)) &&
			((ch.lastParentVC != "" && ch.lastParentVC != ss.GetParentVchannel()) ||
				(ch.lastParentVC == "" && (ch.hasPostDrain || ch.latestSwitchTick > 0 || ch.switchReached || ch.hasDrainedEmit))) {
			if ch.splitFollower != nil {
				toClose = ch.splitFollower
				ch.splitFollower = nil
			}
			ch.latestSwitchTick = 0
			ch.switchReached = false
			ch.hasPostDrain = false
			ch.postDrainVersion = qviews.DataVersion{}
			ch.hasDrainedEmit = false
			ch.minDrainedEmitVersion = qviews.DataVersion{}
			ch.splitThrough = 0
			ch.preDrainSealedAt = nil
			ch.splitTrackedSegments = nil
			ch.clearSplitHistoryLocked()
		}
		if len(req.SealedSegmentIDs) > 0 {
			if ch.preDrainSealedAt == nil {
				ch.preDrainSealedAt = make(map[int64]qviews.DataVersion, len(req.SealedSegmentIDs))
			}
			for _, id := range req.SealedSegmentIDs {
				if existing, ok := ch.preDrainSealedAt[id]; !ok || existing.GT(dv) {
					ch.preDrainSealedAt[id] = dv
				}
			}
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

	if toClose == nil && toUpdate == nil {
		return nil
	}
	return func() {
		if toClose != nil {
			go toClose.Close()
		}
		if toUpdate != nil {
			toUpdate.SetSwitchTimeTick(switchTick)
		}
	}
}

func (q *ReplicaQueries) hasQueuedSplitRefLocked(ch *queryChannel) bool {
	for _, req := range ch.refs {
		if req != nil && req.Meta.GetSplitSource() != nil {
			return true
		}
	}
	return false
}

func (ch *queryChannel) clearSplitHistoryLocked() {
	ch.splitStartFrom = nil
	ch.splitStartFromTick = 0
	ch.splitStartFromIsPrepare = false
	ch.knownParentFrontier = 0
	ch.splitHistory = nil
	ch.splitHistoryStart = 0
	ch.hasSplitHistory = false
}

func (q *ReplicaQueries) takeDrainedSplitFollowerLocked(ch *queryChannel) *splitSourceFollower {
	if ch == nil {
		return nil
	}
	hasQueuedSplitRef := q.hasQueuedSplitRefLocked(ch)
	ch.splitMu.Lock()
	defer ch.splitMu.Unlock()
	if hasQueuedSplitRef || len(ch.splitRefs) > 0 || !ch.hasPostDrain || !ch.switchReached {
		return nil
	}
	toClose := ch.splitFollower
	ch.splitFollower = nil
	ch.splitSource = nil
	ch.lastParentVC = ""
	ch.preDrainSealedAt = nil
	ch.splitTrackedSegments = nil
	ch.clearSplitHistoryLocked()
	return toClose
}

func (q *ReplicaQueries) tryClearDrainedSplitSource(ch *queryChannel) {
	if ch == nil {
		return
	}
	q.mu.Lock()
	toClose := q.takeDrainedSplitFollowerLocked(ch)
	q.mu.Unlock()
	if toClose != nil {
		toClose.Close()
	}
}

func (q *ReplicaQueries) resetRuntimeSplitTrackingLocked(vc string, baseSplitTick uint64) {
	ch, _ := q.active.Get(vc)
	if ch == nil {
		return
	}
	ch.splitMu.Lock()
	ch.hasDrainedEmit = false
	ch.minDrainedEmitVersion = qviews.DataVersion{}
	ch.splitThrough = baseSplitTick
	ch.splitMu.Unlock()
}

func (q *ReplicaQueries) currentSplitThroughLocked(ch *queryChannel) uint64 {
	if ch == nil {
		return 0
	}
	ch.splitMu.Lock()
	defer ch.splitMu.Unlock()
	return ch.splitThrough
}

func (q *ReplicaQueries) channelHadSplitHistoryLocked(vc string) bool {
	ch, _ := q.active.Get(vc)
	if ch == nil {
		return false
	}
	ch.splitMu.Lock()
	defer ch.splitMu.Unlock()
	return ch.hasPostDrain || ch.lastParentVC != "" || ch.splitThrough > 0 || ch.hasDrainedEmit
}

func (q *ReplicaQueries) installSplitTapLocked(ch *queryChannel) (uint64, *splitSourceTap) {
	_, _, snapThrough, tap := q.installSplitTapWithHistoryLocked(ch, 0, math.MaxUint64, 0)
	return snapThrough, tap
}

func (q *ReplicaQueries) installSplitTapWithHistoryLocked(
	ch *queryChannel,
	tailStart, dataStartAfter, switchTick uint64,
) ([]message.ImmutableMessage, bool, uint64, *splitSourceTap) {
	ch.splitMu.Lock()
	defer ch.splitMu.Unlock()
	effSwitch := max(switchTick, ch.latestSwitchTick)
	snapThrough := ch.splitThrough
	if effSwitch > 0 && snapThrough > effSwitch {
		snapThrough = effSwitch
	}
	tap := &splitSourceTap{}
	if ch.splitTaps == nil {
		ch.splitTaps = make(map[*splitSourceTap]struct{})
	}
	ch.splitTaps[tap] = struct{}{}
	if dataStartAfter == math.MaxUint64 || !ch.hasSplitHistory || dataStartAfter < ch.splitHistoryStart {
		return nil, false, snapThrough, tap
	}
	var bounded []message.ImmutableMessage
	for _, m := range ch.splitHistory {
		ts := m.TimeTick()
		if ts > tailStart && ts <= snapThrough {
			bounded = append(bounded, m)
		}
	}
	return bounded, true, snapThrough, tap
}

func (q *ReplicaQueries) removeSplitTap(vc string, tap *splitSourceTap) {
	if tap == nil {
		return
	}
	if ch, ok := q.active.Get(vc); ok {
		ch.splitMu.Lock()
		delete(ch.splitTaps, tap)
		ch.splitMu.Unlock()
	}
}

func (q *ReplicaQueries) drainSplitTapLocked(vc string, tap *splitSourceTap) ([]message.ImmutableMessage, uint64) {
	ch, _ := q.active.Get(vc)
	if ch == nil || tap == nil {
		return nil, 0
	}
	ch.splitMu.Lock()
	defer ch.splitMu.Unlock()
	msgs := tap.messages
	tap.messages = nil
	delete(ch.splitTaps, tap)
	return msgs, ch.splitThrough
}

func (q *ReplicaQueries) tapHasCreateSegmentLocked(vc string, tap *splitSourceTap) bool {
	if tap == nil {
		return false
	}
	ch, _ := q.active.Get(vc)
	if ch == nil {
		return false
	}
	ch.splitMu.Lock()
	defer ch.splitMu.Unlock()
	return hasCreateSegmentMessage(tap.messages)
}

func hasCreateSegmentMessage(msgs []message.ImmutableMessage) bool {
	for _, m := range msgs {
		if m != nil && m.MessageType() == message.MessageTypeCreateSegment {
			return true
		}
	}
	return false
}

func collectSplitSourceSegmentsFromView(view walview.VChannelWALView) map[int64]struct{} {
	var seeded map[int64]struct{}
	for _, seg := range view.SegmentSnapshot.Segments {
		if seg.FromSplitSource {
			if seeded == nil {
				seeded = make(map[int64]struct{})
			}
			seeded[seg.SegmentID] = struct{}{}
		}
	}
	for _, seg := range view.SegmentSnapshot.FlushedSegments {
		if seg.FromSplitSource {
			if seeded == nil {
				seeded = make(map[int64]struct{})
			}
			seeded[seg.SegmentID] = struct{}{}
		}
	}
	return seeded
}

func (q *ReplicaQueries) recordSplitFollowerEventLocked(
	ctx context.Context,
	ch *queryChannel,
	follower *splitSourceFollower,
	rawObserve func(context.Context, walview.VChannelResourceEvent) bool,
	ev walview.VChannelResourceEvent,
) {
	ch.splitMu.Lock()
	stale := follower != nil && ch.splitFollower != follower
	ch.splitMu.Unlock()
	if stale || rawObserve == nil || !rawObserve(ctx, ev) {
		return
	}
	ch.splitMu.Lock()
	var tick uint64
	if ev.Message != nil {
		tick = ev.Message.TimeTick()
		if ch.hasSplitHistory && (len(ch.splitHistory) == 0 || tick > ch.splitHistory[len(ch.splitHistory)-1].TimeTick()) {
			ch.splitHistory = append(ch.splitHistory, ev.Message)
		}
		for tap := range ch.splitTaps {
			tap.messages = append(tap.messages, ev.Message)
		}
	} else if ev.QueryBarrier != nil {
		tick = ev.QueryBarrier.TimeTick
	}
	if tick > ch.splitThrough {
		ch.splitThrough = tick
	}
	ch.splitMu.Unlock()
}

func (ch *queryChannel) selectStartFromLocked(scanStartAfter, dataStartAfter uint64) message.MessageID {
	if ch.splitStartFrom == nil {
		return nil
	}
	if ch.splitStartFromIsPrepare {
		if ch.splitStartFromTick <= dataStartAfter {
			return ch.splitStartFrom
		}
		return nil
	}
	if ch.splitStartFromTick <= scanStartAfter {
		return ch.splitStartFrom
	}
	return nil
}

func (q *ReplicaQueries) newManagedSplitFollowerLocked(
	ch *queryChannel,
	parentVC, targetVC string,
	startFrom message.MessageID,
	scanStartAfter, dataStartAfter, switchTick uint64,
	seeded map[int64]struct{},
	rawObserve func(context.Context, walview.VChannelResourceEvent) bool,
	eventsHeld bool,
) *splitSourceFollower {
	direct := eventsHeld && switchTick > 0 && dataStartAfter >= switchTick
	var f *splitSourceFollower
	obs := func(ctx context.Context, ev walview.VChannelResourceEvent) {
		if !direct {
			if !q.events.LockContext(f.ctx) {
				return
			}
			defer q.events.Unlock()
		}
		q.recordSplitFollowerEventLocked(ctx, ch, f, rawObserve, ev)
	}
	f = newSplitSourceFollowerInactive(
		q.ctx,
		parentVC,
		targetVC,
		scanStartAfter,
		switchTick,
		obs,
		q.splitSourceScanner,
		splitSourceFollowerConfig{
			startFrom:      startFrom,
			dataStartAfter: dataStartAfter,
			hasDataFilter:  true,
			initialTracked: seeded,
		},
	)
	return f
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
	q.startSplitSourceFollowerInternal(meta, alreadyThrough, nil, nil, 0, false, false)
}

func (q *ReplicaQueries) startSplitSourceFollowerLocked(meta *viewpb.QueryViewMeta, alreadyThrough uint64, initialTracked map[int64]struct{}) {
	q.startSplitSourceFollowerInternal(meta, alreadyThrough, initialTracked, nil, 0, false, true)
}

func (q *ReplicaQueries) startSplitSourceFollowerWithHistoryLocked(
	meta *viewpb.QueryViewMeta,
	alreadyThrough uint64,
	initialTracked map[int64]struct{},
	seededHistory []message.ImmutableMessage,
	seededHistoryStart uint64,
	hasSeededStart bool,
) {
	q.startSplitSourceFollowerInternal(meta, alreadyThrough, initialTracked, seededHistory, seededHistoryStart, hasSeededStart, true)
}

func (q *ReplicaQueries) startSplitSourceFollowerInternal(
	meta *viewpb.QueryViewMeta,
	alreadyThrough uint64,
	initialTracked map[int64]struct{},
	seededHistory []message.ImmutableMessage,
	seededHistoryStart uint64,
	hasSeededStart bool,
	eventsHeld bool,
) {
	ch, _ := q.active.Get(meta.GetVchannel())
	if ch == nil {
		return
	}
	var rawObserve func(context.Context, walview.VChannelResourceEvent) bool
	if ch.resources != nil {
		var ok bool
		rawObserve, ok = ch.resources.CurrentObserver()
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
	if len(initialTracked) > 0 {
		if ch.splitTrackedSegments == nil {
			ch.splitTrackedSegments = make(map[int64]struct{}, len(initialTracked))
		}
		for id := range initialTracked {
			ch.splitTrackedSegments[id] = struct{}{}
		}
	}
	var toStart *splitSourceFollower
	if ss != nil && ss.GetParentVchannel() != "" {
		switchTick := max(ss.GetSwitchTimetick(), ch.latestSwitchTick)
		gs := ss.GetGrowingStartAfterTimetick()
		dataStartAfter := max(gs, alreadyThrough)
		scanStartAfter := dataStartAfter
		if alreadyThrough < gs && gs > 0 {
			scanStartAfter = gs - 1
		}
		histStart := dataStartAfter
		if hasSeededStart {
			histStart = seededHistoryStart
		}
		ch.splitHistory = slices.Clone(seededHistory)
		ch.splitHistoryStart = histStart
		ch.hasSplitHistory = true
		if alreadyThrough > ch.splitThrough {
			ch.splitThrough = alreadyThrough
		}
		startFrom := ch.selectStartFromLocked(scanStartAfter, dataStartAfter)
		seeded := maps.Clone(ch.splitTrackedSegments)
		toStart = q.newManagedSplitFollowerLocked(
			ch,
			ss.GetParentVchannel(),
			meta.GetVchannel(),
			startFrom,
			scanStartAfter,
			dataStartAfter,
			switchTick,
			seeded,
			rawObserve,
			eventsHeld,
		)
		ch.splitFollower = toStart
	}
	ch.splitMu.Unlock()
	if old != nil {
		old.Close()
	}
	if toStart != nil {
		toStart.start()
	}
}

func (q *ReplicaQueries) rebuildFailedSplitFollower(ctx context.Context, ch *queryChannel, follower *splitSourceFollower, vc string) {
	alreadyThrough := follower.Reached()
	prevTracked := follower.trackedSnapshot()
	var parentVC string
	var gs uint64
	ch.splitMu.Lock()
	if ch.splitFollower == follower && ch.splitSource != nil {
		parentVC = ch.splitSource.GetParentVchannel()
		gs = ch.splitSource.GetGrowingStartAfterTimetick()
	}
	ch.splitMu.Unlock()
	if parentVC != "" && q.splitSourceScanner == nil && streaming.WAL() != nil {
		if anchor, err := q.resolveParentSplitAnchor(ctx, funcutil.ToPhysicalChannel(parentVC), parentVC, gs, resource.Resource().ChunkManager() != nil); err == nil {
			ch.splitMu.Lock()
			ch.applyParentSplitAnchorLocked(parentVC, anchor)
			ch.splitMu.Unlock()
		}
	}
	var toStart *splitSourceFollower
	ch.splitMu.Lock()
	if ch.splitFollower == follower && ch.splitSource != nil && ch.splitSource.GetParentVchannel() != "" {
		var rawObserve func(context.Context, walview.VChannelResourceEvent) bool
		if ch.resources != nil {
			rawObserve, _ = ch.resources.CurrentObserver()
		}
		if len(prevTracked) > 0 {
			if ch.splitTrackedSegments == nil {
				ch.splitTrackedSegments = make(map[int64]struct{}, len(prevTracked))
			}
			for id := range prevTracked {
				ch.splitTrackedSegments[id] = struct{}{}
			}
		}
		seeded := maps.Clone(ch.splitTrackedSegments)
		rebuildSwitch := max(ch.splitSource.GetSwitchTimetick(), ch.latestSwitchTick)
		gs = ch.splitSource.GetGrowingStartAfterTimetick()
		coveredThrough := max(alreadyThrough, ch.splitThrough)
		dataStartAfter := max(gs, coveredThrough)
		scanStartAfter := dataStartAfter
		if coveredThrough < gs && gs > 0 {
			scanStartAfter = gs - 1
		}
		startFrom := ch.selectStartFromLocked(scanStartAfter, dataStartAfter)
		toStart = q.newManagedSplitFollowerLocked(
			ch,
			ch.splitSource.GetParentVchannel(),
			vc,
			startFrom,
			scanStartAfter,
			dataStartAfter,
			rebuildSwitch,
			seeded,
			rawObserve,
			false,
		)
		ch.splitFollower = toStart
	}
	ch.splitMu.Unlock()
	if toStart != nil {
		toStart.start()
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
	knownFrontier := ch.knownParentFrontier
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
		// Gate Prewarming readiness on the follower opening cleanly and catching up
		// to parentPC's known/live frontier so DataCoord enters Switching only once
		// T1/T2 followers are tailing parentPC's WAB.
		targetTick := knownFrontier
		if q.splitSourceScanner == nil && streaming.WAL() != nil {
			if ds := follower.DataStartAfter(); ds < math.MaxUint64 && ds+1 > targetTick {
				targetTick = ds + 1
			}
		}
		if err := follower.WaitReached(ctx, targetTick); err != nil {
			if ctx.Err() == nil {
				q.rebuildFailedSplitFollower(ctx, ch, follower, vc)
				return errors.Mark(err, nodescheduler.ErrDelay)
			}
			return err
		}
		return nil
	}
	if err := follower.WaitSwitch(ctx); err != nil {
		// If the follower failed (e.g., transient scanner error), recreate it
		// from the retained splitSource metadata on the next retry instead of
		// returning a permanently cached error.
		if ctx.Err() == nil {
			q.rebuildFailedSplitFollower(ctx, ch, follower, vc)
			return errors.Mark(err, nodescheduler.ErrDelay)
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
	enqueue func(walview.VChannelResourceEvent) bool,
) error {
	ch, _ := q.active.Get(vc)
	postDrain := false
	alreadyCovered := false
	if ch != nil {
		ch.splitMu.Lock()
		// Scope post-drain completion to views whose DataVersion has actually
		// reached the post-drain DataView (>= postDrainVersion). When multiple
		// replicas share one queryChannel, replica 2 acquiring V3 must not mark
		// replica 1's older V2 (< postDrainVersion) as post-drain.
		postDrain = ch.hasPostDrain && !ch.postDrainVersion.GT(target)
		alreadyCovered = postDrain && ch.hasDrainedEmit && target.GTE(ch.minDrainedEmitVersion)
		ch.splitMu.Unlock()
	}
	if alreadyCovered {
		return nil
	}
	if err := q.waitSplitSourceSwitch(ctx, vc); err != nil {
		return err
	}
	if err := q.syncSplitSourceSealsForTarget(ctx, vc, parentVC, target, mu, emitted, enqueue); err != nil {
		return err
	}
	if postDrain {
		needEmit := true
		if ch != nil {
			ch.splitMu.Lock()
			needEmit = !ch.hasDrainedEmit || ch.minDrainedEmitVersion.GT(target)
			ch.splitMu.Unlock()
		}
		if needEmit {
			mu.Lock()
			if ch != nil {
				ch.splitMu.Lock()
				needEmit = !ch.hasDrainedEmit || ch.minDrainedEmitVersion.GT(target)
				ch.splitMu.Unlock()
			}
			if needEmit {
				if !enqueue(walview.VChannelResourceEvent{
					SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: target},
					FromSplitSource:    true,
				}) {
					mu.Unlock()
					return context.Canceled
				}
				if ch != nil {
					ch.splitMu.Lock()
					if !ch.hasDrainedEmit || ch.minDrainedEmitVersion.GT(target) {
						ch.hasDrainedEmit = true
						ch.minDrainedEmitVersion = target
					}
					ch.splitMu.Unlock()
				}
			}
			mu.Unlock()
		}
		q.tryClearDrainedSplitSource(ch)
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
	return q.syncSplitSourceSealsForTarget(ctx, vc, "", target, &mu, emitted, enqueue)
}

func (q *ReplicaQueries) syncSplitSourceSealsForTarget(
	ctx context.Context,
	vc, fallbackParentVC string,
	target qviews.DataVersion,
	mu *sync.Mutex,
	emitted map[int64]qviews.DataVersion,
	enqueue func(walview.VChannelResourceEvent) bool,
) error {
	ch, _ := q.active.Get(vc)
	parentVC := fallbackParentVC
	var preDrainSealedAt map[int64]qviews.DataVersion
	if ch != nil {
		ch.splitMu.Lock()
		if p := ch.splitSource.GetParentVchannel(); p != "" {
			parentVC = p
		} else if parentVC == "" {
			parentVC = ch.lastParentVC
		}
		if len(ch.preDrainSealedAt) > 0 {
			preDrainSealedAt = maps.Clone(ch.preDrainSealedAt)
		}
		ch.splitMu.Unlock()
	}

	if (target == qviews.DataVersion{}) || parentVC == "" {
		return nil
	}
	emitOnce := func(segID int64, sealedDV qviews.DataVersion, flushTimeTick uint64) bool {
		mu.Lock()
		_, already := emitted[segID]
		if !already {
			if !enqueue(walview.VChannelResourceEvent{
				SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID:           segID,
					VChannel:            vc,
					SealedAtDataVersion: sealedDV,
					FlushTimeTick:       flushTimeTick,
					FromSplitSource:     true,
				},
				FromSplitSource: true,
			}) {
				mu.Unlock()
				return false
			}
			emitted[segID] = sealedDV
		}
		mu.Unlock()
		return true
	}

	parentPC := funcutil.ToPhysicalChannel(parentVC)
	assignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, parentPC)
	if err != nil {
		return err
	}
	for _, s := range assignments {
		if s.Vchannel != parentVC || s.GetSplitTargetVchannel() != vc {
			continue
		}
		if s.SealedAtDataVersion == nil {
			if viewDV, listed := preDrainSealedAt[s.SegmentId]; listed && !viewDV.GT(target) {
				return merr.WrapErrServiceNotReadyMsg("split source segment %d sealed version is not yet persisted", s.SegmentId)
			}
			continue
		}
		actualDV := qviews.FromProtoDataVersion(s.SealedAtDataVersion)
		if !actualDV.GT(target) {
			if !emitOnce(s.SegmentId, actualDV, s.GetCheckpointTimeTick()) {
				return context.Canceled
			}
		}
	}
	return nil
}

type splitSourceAnchor struct {
	startFrom       message.MessageID
	startFromTick   uint64
	isPrepare       bool
	checkpointTick  uint64
	knownParentTick uint64
}

func (ch *queryChannel) applyParentSplitAnchorLocked(parentVC string, anchor splitSourceAnchor) {
	if ch.lastParentVC != "" && ch.lastParentVC != parentVC {
		return
	}
	if anchor.knownParentTick > ch.knownParentFrontier {
		ch.knownParentFrontier = anchor.knownParentTick
	}
	if anchor.startFrom != nil && (ch.splitStartFrom == nil || anchor.startFromTick >= ch.splitStartFromTick) {
		ch.splitStartFrom = anchor.startFrom
		ch.splitStartFromTick = anchor.startFromTick
		ch.splitStartFromIsPrepare = anchor.isPrepare
	}
}

func (q *ReplicaQueries) resolveParentSplitAnchor(
	ctx context.Context,
	parentPC, parentVC string,
	gs uint64,
	canAdvanceToCP bool,
) (splitSourceAnchor, error) {
	var anchor splitSourceAnchor
	anchor.knownParentTick = gs
	r := resource.Resource()
	if r == nil || r.StreamingNodeCatalog() == nil {
		return anchor, nil
	}
	cat := r.StreamingNodeCatalog()
	// Read ConsumeCheckpoint and VChannelBase strictly BEFORE ListSegmentAssignment
	// and WALSummary so every CreateSegment, Insert L1 pack, Flush, and Delete at
	// <= parentCP.TimeTick is guaranteed to be present in the subsequent catalog
	// and summary snapshots.
	parentCP, err := cat.GetConsumeCheckpoint(ctx, parentPC)
	if err != nil {
		return anchor, err
	}
	parentBase, err := cat.GetVChannelBase(ctx, parentPC, parentVC)
	if err != nil {
		return anchor, err
	}

	prepareTick := parentBase.GetSplit().GetPrepareTimeTick()
	anchor.knownParentTick = max(anchor.knownParentTick, parentBase.GetCheckpointTimeTick(), prepareTick)
	var prepareMsgID message.MessageID
	if raw := parentBase.GetSplit().GetPrepareLastConfirmedMessageId(); raw != nil {
		if id, uerr := message.UnmarshalMessageID(raw); uerr == nil {
			prepareMsgID = id
		}
	}

	var cpMsgID message.MessageID
	var cpTick uint64
	if parentCP != nil &&
		parentCP.GetRecoveryMagic() == streamingpb.RecoveryMagicRecoveryStorageV2 &&
		parentCP.GetTimeTick() > 0 &&
		parentCP.GetMessageId() != nil {
		if id, uerr := message.UnmarshalMessageID(parentCP.GetMessageId()); uerr == nil && id != nil {
			cpMsgID = id
			cpTick = parentCP.GetTimeTick()
			anchor.knownParentTick = max(anchor.knownParentTick, cpTick)
		}
	}

	if canAdvanceToCP && cpMsgID != nil && cpTick >= prepareTick {
		anchor.startFrom = cpMsgID
		anchor.startFromTick = cpTick
		anchor.isPrepare = false
		anchor.checkpointTick = cpTick
	} else if prepareMsgID != nil && (gs == 0 || prepareTick <= gs) {
		anchor.startFrom = prepareMsgID
		anchor.startFromTick = prepareTick
		anchor.isPrepare = true
	}
	return anchor, nil
}

type splitParentCapture struct {
	parentPC          string
	parentVC          string
	startFrom         message.MessageID
	checkpointTick    uint64
	parentStartAfter  uint64
	parentEnd         uint64
	switchTick        uint64
	summary           *walsummary.QuerySnapshot
	parentTail        []message.ImmutableMessage
	parentTailThrough uint64

	needLiveParentTail  bool
	hasUnsealedParent   bool
	minParentStartAfter uint64
	growingStartAfter   uint64
	dataStartAfter      uint64
	tailStart           uint64
	version             qviews.DataVersion
	preDrainSealedAt    map[int64]qviews.DataVersion
	trackedSegments     map[int64]struct{}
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
				if seg := byID[id]; seg != nil {
					segCheckpoint := max(seg.Assignment.GetCheckpointTimeTick(), seg.Assignment.GetStat().GetCreateSegmentTimeTick())
					if i.TimeTick > segCheckpoint && !seen[id] {
						seg.Data.InsertMessages = append(seg.Data.InsertMessages, msg)
						seen[id] = true
					}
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

func (p *splitParentCapture) finalizeLiveParentTail(
	meta *viewpb.QueryViewMeta,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
	bounded []message.ImmutableMessage,
	tapped []message.ImmutableMessage,
	snapSplitThrough uint64,
	liveSplitThrough uint64,
) error {
	merged := make([]message.ImmutableMessage, 0, len(bounded)+len(tapped))
	appendFiltered := func(msg message.ImmutableMessage) {
		if msg == nil {
			return
		}
		if msg.TimeTick() <= p.dataStartAfter && msg.MessageType() != message.MessageTypeCreateSegment {
			return
		}
		if msg.TimeTick() <= p.growingStartAfter &&
			(msg.MessageType() == message.MessageTypeDelete || msg.MessageType() == message.MessageTypeFlush) {
			return
		}
		merged = append(merged, msg)
	}
	for _, msg := range bounded {
		if msg != nil && msg.TimeTick() <= snapSplitThrough {
			appendFiltered(msg)
		}
	}
	for _, msg := range tapped {
		if msg != nil && msg.TimeTick() > snapSplitThrough {
			appendFiltered(msg)
		}
	}
	for _, msg := range merged {
		if msg.MessageType() == message.MessageTypeCreateSegment {
			create := message.MustAsImmutableCreateSegmentMessageV2(msg)
			id := create.Header().GetSegmentId()
			if p.trackedSegments == nil {
				p.trackedSegments = make(map[int64]struct{})
			}
			p.trackedSegments[id] = struct{}{}
			if segments[id] == nil {
				if dv, ok := p.preDrainSealedAt[id]; ok && !dv.GT(p.version) {
					return merr.WrapErrServiceNotReadyMsg("split source segment %d sealed version is not yet persisted", id)
				}
				segMeta := segment.NewSegmentAssignmentMetaFromCreateSegmentMessage(create)
				segMeta.Vchannel = meta.GetVchannel()
				segMeta.SplitTargetVchannel = meta.GetVchannel()
				segments[id] = segMeta
				p.hasUnsealedParent = true
				if ts := msg.TimeTick(); ts > 0 && ts-1 < p.minParentStartAfter {
					p.minParentStartAfter = ts - 1
				}
			}
		}
	}
	p.parentTail = merged
	p.parentTailThrough = liveSplitThrough
	minStart := p.minParentStartAfter
	if minStart == math.MaxUint64 {
		minStart = 0
	}
	p.parentStartAfter = max(minStart, p.growingStartAfter)
	if !p.hasUnsealedParent {
		p.summary = nil
		p.parentEnd = 0
	} else if p.summary != nil {
		end := max(liveSplitThrough, p.checkpointTick)
		if end > 0 {
			p.parentEnd = max(p.parentEnd, end)
			if p.switchTick > 0 && p.parentEnd > p.switchTick {
				p.parentEnd = p.switchTick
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
	return q.readSplitParentTailWithAnchor(ctx, parentPC, parentVC, targetVC, nil, startAfter, switchTick, nil)
}

func (q *ReplicaQueries) readSplitParentTailWithTracked(
	ctx context.Context,
	parentPC, parentVC, targetVC string,
	startAfter, switchTick uint64,
	initialTracked map[int64]struct{},
) ([]message.ImmutableMessage, error) {
	return q.readSplitParentTailWithAnchor(ctx, parentPC, parentVC, targetVC, nil, startAfter, switchTick, initialTracked)
}

func (q *ReplicaQueries) readSplitParentTailWithAnchor(
	ctx context.Context,
	parentPC, parentVC, targetVC string,
	startFrom message.MessageID,
	startAfter, switchTick uint64,
	initialTracked map[int64]struct{},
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
	tracked := make(map[int64]struct{}, len(initialTracked))
	for id := range initialTracked {
		tracked[id] = struct{}{}
	}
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
		scanner, err = openDefaultSplitSourceScanner(scanCtx, parentPC, parentVC, startFrom, startAfter, handle, func() {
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

func (q *ReplicaQueries) readParentSummary(
	ctx context.Context,
	parentPC, parentVC string,
	switchTick, parentTailThrough uint64,
) (*walsummary.QuerySnapshot, uint64, error) {
	cm := resource.Resource().ChunkManager()
	if cm == nil {
		return nil, 0, nil
	}
	store := walsummary.NewStore(cm, parentPC, 0)
	snap, err := walsummary.ReadSnapshot(ctx, store, math.MaxInt64)
	if err != nil {
		return nil, 0, err
	}
	parentSummary := snap.QuerySnapshots(store, []string{parentVC})[parentVC]
	parentEnd := parentSummary.EndTimeTick()
	if parentTailThrough > parentEnd {
		parentEnd = parentTailThrough
	}
	if switchTick > 0 {
		if parentTailThrough >= switchTick || parentEnd > switchTick {
			parentEnd = switchTick
		}
	}
	return parentSummary, parentEnd, nil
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
	return q.captureSplitParentForMode(ctx, meta, scope, scope == captureGrowing, segments)
}

func (q *ReplicaQueries) captureSplitParentForMode(
	ctx context.Context,
	meta *viewpb.QueryViewMeta,
	scope captureScope,
	startFollower bool,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
) (*splitParentCapture, error) {
	ss := meta.GetSplitSource()
	parentVC := ss.GetParentVchannel()
	if parentVC == "" {
		return nil, nil
	}
	parentPC := funcutil.ToPhysicalChannel(parentVC)
	gs := ss.GetGrowingStartAfterTimetick()
	canAdvanceToCP := scope != captureGrowing || resource.Resource().ChunkManager() != nil
	anchor, err := q.resolveParentSplitAnchor(ctx, parentPC, parentVC, gs, canAdvanceToCP)
	if err != nil {
		return nil, err
	}
	assignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, parentPC)
	if err != nil {
		return nil, err
	}
	ch, _ := q.active.Get(meta.GetVchannel())
	var preDrainSealedAt map[int64]qviews.DataVersion
	var knownSwitchTick uint64
	var followerBeforeSwitch bool
	var hasHistory bool
	var historyStart uint64
	var historyThrough uint64
	var historyReachedSwitch bool
	var cachedHistory []message.ImmutableMessage
	if ch != nil {
		ch.splitMu.Lock()
		if len(ch.preDrainSealedAt) > 0 {
			preDrainSealedAt = maps.Clone(ch.preDrainSealedAt)
		}
		if ch.lastParentVC == parentVC {
			knownSwitchTick = ch.latestSwitchTick
		}
		effSwitch := max(ss.GetSwitchTimetick(), knownSwitchTick)
		if effSwitch > 0 && ch.splitFollower != nil && ch.splitThrough < effSwitch {
			followerBeforeSwitch = true
		}
		if ch.lastParentVC == "" || ch.lastParentVC == parentVC {
			hasHistory = ch.hasSplitHistory
			historyStart = ch.splitHistoryStart
			historyThrough = ch.splitThrough
			historyReachedSwitch = ch.switchReached
			if hasHistory && !startFollower {
				cachedHistory = slices.Clone(ch.splitHistory)
			}
		}
		ch.splitMu.Unlock()
	}

	version := qviews.FromProtoDataVersion(meta.GetVersion().GetDataVersion())
	hasUnsealedParent := false
	minParentStartAfter := uint64(math.MaxUint64)
	minParentCheckpoint := uint64(math.MaxUint64)
	trackedSegments := make(map[int64]struct{})
	for _, s := range assignments {
		if s.Vchannel == parentVC {
			anchor.knownParentTick = max(anchor.knownParentTick, s.GetCheckpointTimeTick(), s.GetStat().GetCreateSegmentTimeTick())
		}
		if s.Vchannel != parentVC || s.GetSplitTargetVchannel() != meta.GetVchannel() {
			continue
		}
		trackedSegments[s.SegmentId] = struct{}{}
		if _, exists := segments[s.SegmentId]; exists {
			continue
		}
		cloned := proto.CloneOf(s)
		cloned.Vchannel = meta.GetVchannel()
		if cloned.SealedAtDataVersion == nil {
			if dv, ok := preDrainSealedAt[s.SegmentId]; ok && !dv.GT(version) {
				return nil, merr.WrapErrServiceNotReadyMsg("split source segment %d sealed version is not yet persisted", s.SegmentId)
			}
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
				segCheckpoint := max(cloned.GetCheckpointTimeTick(), cloned.GetStat().GetCreateSegmentTimeTick())
				if segCheckpoint < minParentCheckpoint {
					minParentCheckpoint = segCheckpoint
				}
			}
		}
		segments[cloned.SegmentId] = cloned
	}

	dataStartAfter := gs
	if minParentCheckpoint < math.MaxUint64 && (dataStartAfter == 0 || minParentCheckpoint < dataStartAfter) {
		dataStartAfter = minParentCheckpoint
	}
	if anchor.checkpointTick > dataStartAfter {
		dataStartAfter = anchor.checkpointTick
	}
	tailStart := dataStartAfter
	if gs > 0 && tailStart == gs && anchor.checkpointTick < gs {
		tailStart = gs - 1
	}
	var scanAnchor message.MessageID
	if anchor.startFrom != nil {
		if anchor.isPrepare && anchor.startFromTick <= dataStartAfter {
			scanAnchor = anchor.startFrom
		} else if !anchor.isPrepare && anchor.startFromTick <= tailStart {
			scanAnchor = anchor.startFrom
		}
	}

	if ch != nil {
		ch.splitMu.Lock()
		ch.applyParentSplitAnchorLocked(parentVC, anchor)
		ch.splitMu.Unlock()
	}

	switchTick := max(ss.GetSwitchTimetick(), knownSwitchTick)
	followerCoveredSwitch := hasHistory && dataStartAfter >= historyStart && switchTick > 0 && (historyThrough >= switchTick || historyReachedSwitch)
	useLiveParentTap := !startFollower && (switchTick == 0 || followerCoveredSwitch || (scope == captureGrowing && (followerBeforeSwitch || (hasHistory && dataStartAfter >= historyStart))))
	var parentTail []message.ImmutableMessage
	var parentTailThrough uint64
	if switchTick == 0 && anchor.checkpointTick > 0 {
		parentTailThrough = anchor.checkpointTick
	}
	if switchTick > 0 && !useLiveParentTap {
		// GrowingTransformStartAfterTimeTick caps W_S at min(queryObservedTimeTick,
		// createSegmentTimeTick) over pending L1 segments, so an unpersisted
		// pending L1 segment's CreateSegment record can sit at TimeTick ==
		// GrowingStartAfterTimetick. Start the WAL scan one tick earlier (matching
		// CreateSegmentTimeTick - 1 above) so DeliverFilterTimeTickGT includes any
		// CreateSegment at TimeTick == GrowingStartAfterTimetick, while filtering
		// non-CreateSegment records at <= dataStartAfter to avoid replaying
		// already-persisted data or deletes.
		scanStart := tailStart
		var histPrefix []message.ImmutableMessage
		if !startFollower && hasHistory && dataStartAfter >= historyStart && historyThrough > scanStart {
			cappedThrough := min(historyThrough, switchTick)
			for _, m := range cachedHistory {
				ts := m.TimeTick()
				if ts > scanStart && ts <= cappedThrough {
					histPrefix = append(histPrefix, m)
					if m.MessageType() == message.MessageTypeCreateSegment {
						trackedSegments[message.MustAsImmutableCreateSegmentMessageV2(m).Header().GetSegmentId()] = struct{}{}
					}
				}
			}
			scanStart = cappedThrough
		}
		if scanStart < switchTick {
			tail, err := q.readSplitParentTailWithAnchor(ctx, parentPC, parentVC, meta.GetVchannel(), scanAnchor, scanStart, switchTick, trackedSegments)
			if err != nil {
				return nil, err
			}
			if len(histPrefix) > 0 || tail != nil || q.splitSourceScanner != nil || streaming.WAL() != nil {
				combined := append(histPrefix, tail...)
				if len(combined) > 0 && (tailStart < dataStartAfter || tailStart < gs) {
					filtered := combined[:0]
					for _, msg := range combined {
						if msg.TimeTick() <= dataStartAfter && msg.MessageType() != message.MessageTypeCreateSegment {
							continue
						}
						if msg.TimeTick() <= gs &&
							(msg.MessageType() == message.MessageTypeDelete || msg.MessageType() == message.MessageTypeFlush) {
							continue
						}
						filtered = append(filtered, msg)
					}
					combined = filtered
				}
				parentTail = combined
				parentTailThrough = switchTick
				for _, msg := range parentTail {
					if msg.MessageType() == message.MessageTypeCreateSegment {
						create := message.MustAsImmutableCreateSegmentMessageV2(msg)
						id := create.Header().GetSegmentId()
						trackedSegments[id] = struct{}{}
						if segments[id] == nil {
							if dv, ok := preDrainSealedAt[id]; ok && !dv.GT(version) {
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
		} else {
			parentTailThrough = switchTick
		}
	}

	if ch != nil && len(trackedSegments) > 0 {
		ch.splitMu.Lock()
		if ch.lastParentVC == "" || ch.lastParentVC == parentVC {
			if ch.splitTrackedSegments == nil {
				ch.splitTrackedSegments = make(map[int64]struct{}, len(trackedSegments))
			}
			for id := range trackedSegments {
				ch.splitTrackedSegments[id] = struct{}{}
			}
		}
		ch.splitMu.Unlock()
	}

	if useLiveParentTap {
		return &splitParentCapture{
			parentPC:            parentPC,
			parentVC:            parentVC,
			startFrom:           scanAnchor,
			checkpointTick:      anchor.checkpointTick,
			switchTick:          switchTick,
			needLiveParentTail:  true,
			hasUnsealedParent:   hasUnsealedParent,
			minParentStartAfter: minParentStartAfter,
			growingStartAfter:   gs,
			dataStartAfter:      dataStartAfter,
			tailStart:           tailStart,
			version:             version,
			preDrainSealedAt:    preDrainSealedAt,
			trackedSegments:     trackedSegments,
		}, nil
	}

	if scope == captureMetadata {
		if len(parentTail) == 0 && parentTailThrough == 0 {
			return nil, nil
		}
		return &splitParentCapture{
			parentPC:          parentPC,
			parentVC:          parentVC,
			startFrom:         scanAnchor,
			checkpointTick:    anchor.checkpointTick,
			switchTick:        switchTick,
			parentTail:        parentTail,
			parentTailThrough: parentTailThrough,
			trackedSegments:   trackedSegments,
		}, nil
	}

	if scope != captureGrowing || (!hasUnsealedParent && parentTailThrough == 0) {
		return nil, nil
	}
	if minParentStartAfter == math.MaxUint64 {
		minParentStartAfter = 0
	}
	parentStartAfter := max(minParentStartAfter, gs)
	var parentSummary *walsummary.QuerySnapshot
	var parentEnd uint64
	if hasUnsealedParent {
		parentSummary, parentEnd, err = q.readParentSummary(ctx, parentPC, parentVC, switchTick, max(parentTailThrough, anchor.checkpointTick))
		if err != nil {
			return nil, err
		}
	}
	return &splitParentCapture{
		parentPC:          parentPC,
		parentVC:          parentVC,
		startFrom:         scanAnchor,
		checkpointTick:    anchor.checkpointTick,
		dataStartAfter:    dataStartAfter,
		parentStartAfter:  parentStartAfter,
		parentEnd:         parentEnd,
		switchTick:        switchTick,
		summary:           parentSummary,
		parentTail:        parentTail,
		parentTailThrough: parentTailThrough,
		trackedSegments:   trackedSegments,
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
