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

type splitChannelPhase uint8

const (
	splitPhaseIdle splitChannelPhase = iota
	splitPhasePrewarming
	splitPhaseDraining
	splitPhasePostDrain
)

// splitChannelState groups all per-vchannel cross-PChannel split-source
// tracking state under a single leaf mutex (never held across follower Close()
// or manager locks).
type splitChannelState struct {
	mu                    sync.Mutex
	phase                 splitChannelPhase
	refs                  map[qviews.QueryViewKey]struct{}
	source                *viewpb.SplitSource
	lastParentVC          string
	latestSwitchTick      uint64
	switchReached         bool
	postDrainVersion      qviews.DataVersion
	hasDrainedEmit        bool
	minDrainedEmitVersion qviews.DataVersion
	through               uint64
	taps                  map[*splitSourceTap]struct{}
	follower              *splitSourceFollower
	preDrainSealedAt      map[int64]qviews.DataVersion
	trackedSegments       map[int64]struct{}
	startFrom             message.MessageID
	startFromTick         uint64
	startFromIsPrepare    bool
	knownParentFrontier   uint64
	history               []message.ImmutableMessage
	historyStart          uint64
	hasHistory            bool
}

func (s *splitChannelState) clearHistoryLocked() {
	s.startFrom = nil
	s.startFromTick = 0
	s.startFromIsPrepare = false
	s.knownParentFrontier = 0
	s.history = nil
	s.historyStart = 0
	s.hasHistory = false
}

func (s *splitChannelState) selectStartFromLocked(scanStartAfter, dataStartAfter uint64) message.MessageID {
	if s.startFrom == nil {
		return nil
	}
	if s.startFromIsPrepare {
		if s.startFromTick <= dataStartAfter {
			return s.startFrom
		}
		return nil
	}
	if s.startFromTick <= scanStartAfter {
		return s.startFrom
	}
	return nil
}

func (s *splitChannelState) applyParentSplitAnchorLocked(parentVC string, anchor splitSourceAnchor) {
	if s.lastParentVC != "" && s.lastParentVC != parentVC {
		return
	}
	if anchor.knownParentTick > s.knownParentFrontier {
		s.knownParentFrontier = anchor.knownParentTick
	}
	if anchor.startFrom != nil && (s.startFrom == nil || anchor.startFromTick >= s.startFromTick) {
		s.startFrom = anchor.startFrom
		s.startFromTick = anchor.startFromTick
		s.startFromIsPrepare = anchor.isPrepare
	}
}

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

func openSplitSourceScanner(
	ctx context.Context,
	openScan splitSourceScannerFunc,
	parentPC, parentVC string,
	startFrom message.MessageID,
	startAfter uint64,
	handle func(message.ImmutableMessage) bool,
	onClose func(),
) (splitSourceCloser, error) {
	if openScan != nil {
		return openScan(ctx, parentPC, parentVC, startAfter, handle)
	}
	return openDefaultSplitSourceScanner(ctx, parentPC, parentVC, startFrom, startAfter, handle, onClose)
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
	observe        func(context.Context, walview.VChannelResourceEvent, bool)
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

func newSplitSourceFollowerInactive(
	parentCtx context.Context,
	parentVC, targetVC string,
	startAfter, switchTick uint64,
	observe func(context.Context, walview.VChannelResourceEvent, bool),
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

func (f *splitSourceFollower) start(eventsHeld bool) {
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
			}, eventsHeld)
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
	scanner, err := openSplitSourceScanner(f.ctx, f.openScan, f.parentPC, f.parentVC, f.startFrom, f.startAfter, f.handleMessage, func() {
		f.fail(merr.WrapErrServiceUnavailableMsg("split source scanner for %s closed before reaching switch tick", f.parentVC))
	})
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
			}, false)
		}
		f.cancel()
		close(f.doneCh)
	}
	if toClose != nil {
		go toClose.Close()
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
			}, false)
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
			f.observe(f.parentCtx, walview.VChannelResourceEvent{Message: filteredMsg, FromSplitSource: true}, false)
		} else if emitFlushBarrier {
			f.observe(f.parentCtx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: ts},
				FromSplitSource: true,
			}, false)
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
			}, false)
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

func (q *ReplicaQueries) updateSplitSourceDeferred(ch *queryChannel, req *snview.AcquireResource) func() {
	var toClose *splitSourceFollower
	var toUpdate *splitSourceFollower
	var switchTick uint64

	s := &ch.split
	s.mu.Lock()
	dv := req.Key.QueryViewVersion.DataVersion
	ss := req.Meta.GetSplitSource()
	if ss == nil || ss.GetParentVchannel() == "" {
		if (s.lastParentVC != "" || s.phase == splitPhasePostDrain) &&
			(s.phase != splitPhasePostDrain || s.postDrainVersion.GT(dv)) {
			s.phase = splitPhasePostDrain
			s.postDrainVersion = dv
		}
		if s.follower != nil {
			// Gate clearing follower on doneCh so terminal f.observe(QueryBarrier)
			// has strictly completed before follower becomes stale.
			select {
			case <-s.follower.doneCh:
				s.follower.mu.Lock()
				followerSucceeded := s.follower.reachedSwitch && s.follower.err == nil
				s.follower.mu.Unlock()
				if followerSucceeded {
					s.switchReached = true
					s.follower = nil
				}
			default:
			}
		}
	} else {
		if (s.phase != splitPhasePostDrain || dv.GT(s.postDrainVersion)) &&
			((s.lastParentVC != "" && s.lastParentVC != ss.GetParentVchannel()) ||
				(s.lastParentVC == "" && (s.phase == splitPhasePostDrain || s.latestSwitchTick > 0 || s.switchReached || s.hasDrainedEmit))) {
			if s.follower != nil {
				toClose = s.follower
				s.follower = nil
			}
			s.phase = splitPhaseIdle
			s.latestSwitchTick = 0
			s.switchReached = false
			s.postDrainVersion = qviews.DataVersion{}
			s.hasDrainedEmit = false
			s.minDrainedEmitVersion = qviews.DataVersion{}
			s.through = 0
			s.preDrainSealedAt = nil
			s.trackedSegments = nil
			s.clearHistoryLocked()
		}
		if len(req.SealedSegmentIDs) > 0 {
			if s.preDrainSealedAt == nil {
				s.preDrainSealedAt = make(map[int64]qviews.DataVersion, len(req.SealedSegmentIDs))
			}
			for _, id := range req.SealedSegmentIDs {
				if existing, ok := s.preDrainSealedAt[id]; !ok || existing.GT(dv) {
					s.preDrainSealedAt[id] = dv
				}
			}
		}
		s.lastParentVC = ss.GetParentVchannel()
		merged := proto.CloneOf(ss)
		if s.source != nil && s.source.GetParentVchannel() == merged.GetParentVchannel() {
			if s.source.GetGrowingStartAfterTimetick() > 0 &&
				(merged.GetGrowingStartAfterTimetick() == 0 || s.source.GetGrowingStartAfterTimetick() < merged.GetGrowingStartAfterTimetick()) {
				merged.GrowingStartAfterTimetick = s.source.GetGrowingStartAfterTimetick()
			}
			if s.source.GetSwitchTimetick() > merged.GetSwitchTimetick() {
				merged.SwitchTimetick = s.source.GetSwitchTimetick()
			}
		}
		if s.latestSwitchTick > merged.GetSwitchTimetick() {
			merged.SwitchTimetick = s.latestSwitchTick
		}
		s.source = merged
		if merged.GetSwitchTimetick() > s.latestSwitchTick {
			s.latestSwitchTick = merged.GetSwitchTimetick()
		}
		if s.phase != splitPhasePostDrain {
			if s.latestSwitchTick > 0 {
				s.phase = splitPhaseDraining
			} else {
				s.phase = splitPhasePrewarming
			}
		}
		if s.follower != nil && s.latestSwitchTick > 0 {
			toUpdate = s.follower
			switchTick = s.latestSwitchTick
		}
	}
	s.mu.Unlock()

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

func (q *ReplicaQueries) takeDrainedSplitFollowerLocked(ch *queryChannel) *splitSourceFollower {
	if ch == nil {
		return nil
	}
	hasQueuedSplitRef := q.hasQueuedSplitRefLocked(ch)
	s := &ch.split
	s.mu.Lock()
	defer s.mu.Unlock()
	if hasQueuedSplitRef || len(s.refs) > 0 || s.phase != splitPhasePostDrain || !s.switchReached {
		return nil
	}
	toClose := s.follower
	s.follower = nil
	s.source = nil
	s.lastParentVC = ""
	s.preDrainSealedAt = nil
	s.trackedSegments = nil
	s.clearHistoryLocked()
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
	ch.split.mu.Lock()
	ch.split.hasDrainedEmit = false
	ch.split.minDrainedEmitVersion = qviews.DataVersion{}
	ch.split.through = baseSplitTick
	ch.split.mu.Unlock()
}

func (q *ReplicaQueries) currentSplitThroughLocked(ch *queryChannel) uint64 {
	if ch == nil {
		return 0
	}
	ch.split.mu.Lock()
	defer ch.split.mu.Unlock()
	return ch.split.through
}

func (q *ReplicaQueries) channelHadSplitHistoryLocked(vc string) bool {
	ch, _ := q.active.Get(vc)
	if ch == nil {
		return false
	}
	s := &ch.split
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.phase == splitPhasePostDrain || s.lastParentVC != "" || s.through > 0 || s.hasDrainedEmit
}

func (q *ReplicaQueries) installSplitTapWithHistoryLocked(
	ch *queryChannel,
	tailStart, dataStartAfter, switchTick uint64,
) ([]message.ImmutableMessage, bool, uint64, *splitSourceTap) {
	s := &ch.split
	s.mu.Lock()
	defer s.mu.Unlock()
	effSwitch := max(switchTick, s.latestSwitchTick)
	snapThrough := s.through
	if effSwitch > 0 && snapThrough > effSwitch {
		snapThrough = effSwitch
	}
	tap := &splitSourceTap{}
	if s.taps == nil {
		s.taps = make(map[*splitSourceTap]struct{})
	}
	s.taps[tap] = struct{}{}
	if dataStartAfter == math.MaxUint64 || !s.hasHistory || dataStartAfter < s.historyStart {
		return nil, false, snapThrough, tap
	}
	var bounded []message.ImmutableMessage
	for _, m := range s.history {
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
		ch.split.mu.Lock()
		delete(ch.split.taps, tap)
		ch.split.mu.Unlock()
	}
}

func (q *ReplicaQueries) drainSplitTapLocked(vc string, tap *splitSourceTap) ([]message.ImmutableMessage, uint64) {
	ch, _ := q.active.Get(vc)
	if ch == nil || tap == nil {
		return nil, 0
	}
	ch.split.mu.Lock()
	defer ch.split.mu.Unlock()
	msgs := tap.messages
	tap.messages = nil
	delete(ch.split.taps, tap)
	return msgs, ch.split.through
}

func (q *ReplicaQueries) tapHasCreateSegmentLocked(vc string, tap *splitSourceTap) bool {
	if tap == nil {
		return false
	}
	ch, _ := q.active.Get(vc)
	if ch == nil {
		return false
	}
	ch.split.mu.Lock()
	defer ch.split.mu.Unlock()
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
	s := &ch.split
	s.mu.Lock()
	stale := follower != nil && s.follower != follower
	s.mu.Unlock()
	if stale || rawObserve == nil || !rawObserve(ctx, ev) {
		return
	}
	s.mu.Lock()
	var tick uint64
	if ev.Message != nil {
		tick = ev.Message.TimeTick()
		if s.hasHistory && (len(s.history) == 0 || tick > s.history[len(s.history)-1].TimeTick()) {
			s.history = append(s.history, ev.Message)
		}
		for tap := range s.taps {
			tap.messages = append(tap.messages, ev.Message)
		}
	} else if ev.QueryBarrier != nil {
		tick = ev.QueryBarrier.TimeTick
	}
	if tick > s.through {
		s.through = tick
	}
	s.mu.Unlock()
}

func (q *ReplicaQueries) newManagedSplitFollowerLocked(
	ch *queryChannel,
	parentVC, targetVC string,
	startFrom message.MessageID,
	scanStartAfter, dataStartAfter, switchTick uint64,
	seeded map[int64]struct{},
	rawObserve func(context.Context, walview.VChannelResourceEvent) bool,
) *splitSourceFollower {
	var f *splitSourceFollower
	obs := func(ctx context.Context, ev walview.VChannelResourceEvent, eventsHeld bool) {
		if !eventsHeld {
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
	s := &ch.split
	var rawObserve func(context.Context, walview.VChannelResourceEvent) bool
	if ch.resources != nil {
		var ok bool
		rawObserve, ok = ch.resources.CurrentObserver()
		if !ok {
			s.mu.Lock()
			old := s.follower
			s.follower = nil
			s.mu.Unlock()
			if old != nil {
				go old.Close()
			}
			return
		}
	}
	ss := meta.GetSplitSource()
	s.mu.Lock()
	old := s.follower
	s.follower = nil
	if len(initialTracked) > 0 {
		if s.trackedSegments == nil {
			s.trackedSegments = make(map[int64]struct{}, len(initialTracked))
		}
		for id := range initialTracked {
			s.trackedSegments[id] = struct{}{}
		}
	}
	var toStart *splitSourceFollower
	if ss != nil && ss.GetParentVchannel() != "" {
		switchTick := max(ss.GetSwitchTimetick(), s.latestSwitchTick)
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
		s.history = slices.Clone(seededHistory)
		s.historyStart = histStart
		s.hasHistory = true
		if alreadyThrough > s.through {
			s.through = alreadyThrough
		}
		startFrom := s.selectStartFromLocked(scanStartAfter, dataStartAfter)
		seeded := maps.Clone(s.trackedSegments)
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
		)
		s.follower = toStart
	}
	s.mu.Unlock()
	if old != nil {
		go old.Close()
	}
	if toStart != nil {
		toStart.start(eventsHeld)
	}
}

func (q *ReplicaQueries) rebuildFailedSplitFollower(ctx context.Context, ch *queryChannel, follower *splitSourceFollower, vc string) {
	alreadyThrough := follower.Reached()
	prevTracked := follower.trackedSnapshot()
	s := &ch.split
	var parentVC string
	var gs uint64
	s.mu.Lock()
	if s.follower == follower && s.source != nil {
		parentVC = s.source.GetParentVchannel()
		gs = s.source.GetGrowingStartAfterTimetick()
	}
	s.mu.Unlock()
	if parentVC != "" && q.splitSourceScanner == nil && streaming.WAL() != nil {
		if anchor, err := q.resolveParentSplitAnchor(ctx, funcutil.ToPhysicalChannel(parentVC), parentVC, gs, resource.Resource().ChunkManager() != nil); err == nil {
			s.mu.Lock()
			s.applyParentSplitAnchorLocked(parentVC, anchor)
			s.mu.Unlock()
		}
	}
	var toStart *splitSourceFollower
	s.mu.Lock()
	if s.follower == follower && s.source != nil && s.source.GetParentVchannel() != "" {
		var rawObserve func(context.Context, walview.VChannelResourceEvent) bool
		if ch.resources != nil {
			rawObserve, _ = ch.resources.CurrentObserver()
		}
		if len(prevTracked) > 0 {
			if s.trackedSegments == nil {
				s.trackedSegments = make(map[int64]struct{}, len(prevTracked))
			}
			for id := range prevTracked {
				s.trackedSegments[id] = struct{}{}
			}
		}
		seeded := maps.Clone(s.trackedSegments)
		rebuildSwitch := max(s.source.GetSwitchTimetick(), s.latestSwitchTick)
		gs = s.source.GetGrowingStartAfterTimetick()
		coveredThrough := max(alreadyThrough, s.through)
		dataStartAfter := max(gs, coveredThrough)
		scanStartAfter := dataStartAfter
		if coveredThrough < gs && gs > 0 {
			scanStartAfter = gs - 1
		}
		startFrom := s.selectStartFromLocked(scanStartAfter, dataStartAfter)
		toStart = q.newManagedSplitFollowerLocked(
			ch,
			s.source.GetParentVchannel(),
			vc,
			startFrom,
			scanStartAfter,
			dataStartAfter,
			rebuildSwitch,
			seeded,
			rawObserve,
		)
		s.follower = toStart
	}
	s.mu.Unlock()
	if toStart != nil {
		toStart.start(false)
	}
}

func (q *ReplicaQueries) waitSplitSourceSwitch(ctx context.Context, vc string) error {
	ch, _ := q.active.Get(vc)
	if ch == nil {
		return nil
	}
	s := &ch.split
	s.mu.Lock()
	if s.switchReached {
		s.mu.Unlock()
		return nil
	}
	follower := s.follower
	switchTick := max(s.source.GetSwitchTimetick(), s.latestSwitchTick)
	parentVC := s.lastParentVC
	hasPostDrain := s.phase == splitPhasePostDrain
	knownFrontier := s.knownParentFrontier
	s.mu.Unlock()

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
				s.mu.Lock()
				if s.lastParentVC == parentVC {
					if persisted > s.latestSwitchTick {
						s.latestSwitchTick = persisted
					}
					if s.source != nil && persisted > s.source.GetSwitchTimetick() {
						s.source.SwitchTimetick = persisted
					}
				}
				switchTick = max(persisted, s.latestSwitchTick)
				s.mu.Unlock()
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
	s.mu.Lock()
	if s.follower == follower {
		s.switchReached = true
	}
	s.mu.Unlock()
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
		s := &ch.split
		s.mu.Lock()
		// Scope post-drain completion to views whose DataVersion has actually
		// reached the post-drain DataView (>= postDrainVersion). When multiple
		// replicas share one queryChannel, replica 2 acquiring V3 must not mark
		// replica 1's older V2 (< postDrainVersion) as post-drain.
		postDrain = s.phase == splitPhasePostDrain && !s.postDrainVersion.GT(target)
		alreadyCovered = postDrain && s.hasDrainedEmit && target.GTE(s.minDrainedEmitVersion)
		s.mu.Unlock()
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
			ch.split.mu.Lock()
			needEmit = !ch.split.hasDrainedEmit || ch.split.minDrainedEmitVersion.GT(target)
			ch.split.mu.Unlock()
		}
		if needEmit {
			mu.Lock()
			if ch != nil {
				ch.split.mu.Lock()
				needEmit = !ch.split.hasDrainedEmit || ch.split.minDrainedEmitVersion.GT(target)
				ch.split.mu.Unlock()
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
					ch.split.mu.Lock()
					if !ch.split.hasDrainedEmit || ch.split.minDrainedEmitVersion.GT(target) {
						ch.split.hasDrainedEmit = true
						ch.split.minDrainedEmitVersion = target
					}
					ch.split.mu.Unlock()
				}
			}
			mu.Unlock()
		}
		q.tryClearDrainedSplitSource(ch)
	}
	return nil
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
	var follower *splitSourceFollower
	if ch != nil {
		s := &ch.split
		s.mu.Lock()
		if p := s.source.GetParentVchannel(); p != "" {
			parentVC = p
		} else if parentVC == "" {
			parentVC = s.lastParentVC
		}
		if len(s.preDrainSealedAt) > 0 {
			preDrainSealedAt = maps.Clone(s.preDrainSealedAt)
		}
		follower = s.follower
		s.mu.Unlock()
	}

	if (target == qviews.DataVersion{}) || parentVC == "" {
		return nil
	}

	parentPC := funcutil.ToPhysicalChannel(parentVC)
	assignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, parentPC)
	if err != nil {
		return err
	}

	type pendingSeal struct {
		segID     int64
		dv        qviews.DataVersion
		flushTick uint64
	}
	var pending []pendingSeal
	var maxFlushTick uint64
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
		if actualDV.GT(target) {
			continue
		}
		mu.Lock()
		_, already := emitted[s.SegmentId]
		mu.Unlock()
		if already {
			continue
		}
		flushTick := s.GetCheckpointTimeTick()
		if flushTick > maxFlushTick {
			maxFlushTick = flushTick
		}
		pending = append(pending, pendingSeal{segID: s.SegmentId, dv: actualDV, flushTick: flushTick})
	}
	if len(pending) == 0 {
		return nil
	}
	// Ensure the cross-PChannel follower has observed through maxFlushTick
	// before emitting SegmentSealed (mirroring local syncAssignments's
	// waitForWALLocked), preventing out-of-order seal/replay races.
	if follower != nil && maxFlushTick > 0 {
		if err := follower.WaitReached(ctx, maxFlushTick); err != nil {
			if ctx.Err() == nil && ch != nil {
				q.rebuildFailedSplitFollower(ctx, ch, follower, vc)
				return errors.Mark(err, nodescheduler.ErrDelay)
			}
			return err
		}
	}
	for _, p := range pending {
		mu.Lock()
		_, already := emitted[p.segID]
		if !already {
			if !enqueue(walview.VChannelResourceEvent{
				SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID:           p.segID,
					VChannel:            vc,
					SealedAtDataVersion: p.dv,
					FlushTimeTick:       p.flushTick,
					FromSplitSource:     true,
				},
				FromSplitSource: true,
			}) {
				mu.Unlock()
				return context.Canceled
			}
			emitted[p.segID] = p.dv
		}
		mu.Unlock()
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

func (p *splitParentCapture) parentTransformReplay(ctx context.Context) *walview.ParentTransformReplay {
	if p == nil || p.summary == nil || p.parentEnd <= p.parentStartAfter {
		return nil
	}
	return &walview.ParentTransformReplay{
		Stream:             p.summary.NewStream(ctx, p.parentTail, p.parentEnd),
		VChannel:           p.parentVC,
		StartAfterTimeTick: p.parentStartAfter,
		EndTimeTick:        p.parentEnd,
	}
}

func (p *splitParentCapture) applyParentTailToView(_ context.Context, view *walview.VChannelWALView) error {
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
			tick := msg.TimeTick()
			seen := make(map[int64]bool)
			err := forEachInsertAssignment(msg, func(id int64) {
				if seg := byID[id]; seg != nil {
					segCheckpoint := max(seg.Assignment.GetCheckpointTimeTick(), seg.Assignment.GetStat().GetCreateSegmentTimeTick())
					if tick > segCheckpoint && !seen[id] {
						seg.Data.InsertMessages = append(seg.Data.InsertMessages, msg)
						seen[id] = true
					}
				}
			})
			if err != nil {
				return err
			}
		case message.MessageTypeFlush:
			flush := message.MustAsImmutableFlushMessageV2(msg)
			if seg := byID[flush.Header().GetSegmentId()]; seg != nil {
				seg.Flushed = true
				if ts := msg.TimeTick(); ts > seg.FlushTimeTick {
					seg.FlushTimeTick = ts
				}
			}
		}
	}
	return nil
}

func includeParentTailMessage(msg message.ImmutableMessage, dataStartAfter, gs uint64) bool {
	if msg == nil {
		return false
	}
	if msg.TimeTick() <= dataStartAfter && msg.MessageType() != message.MessageTypeCreateSegment {
		return false
	}
	if msg.TimeTick() <= gs &&
		(msg.MessageType() == message.MessageTypeDelete || msg.MessageType() == message.MessageTypeFlush) {
		return false
	}
	return true
}

func registerParentTailCreateSegments(
	targetVC string,
	version qviews.DataVersion,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
	preDrainSealedAt map[int64]qviews.DataVersion,
	trackedSegments *map[int64]struct{},
	parentTail []message.ImmutableMessage,
	hasUnsealedParent *bool,
	minParentStartAfter *uint64,
) error {
	for _, msg := range parentTail {
		if msg.MessageType() != message.MessageTypeCreateSegment {
			continue
		}
		create := message.MustAsImmutableCreateSegmentMessageV2(msg)
		id := create.Header().GetSegmentId()
		if *trackedSegments == nil {
			*trackedSegments = make(map[int64]struct{})
		}
		(*trackedSegments)[id] = struct{}{}
		if segments[id] != nil {
			continue
		}
		if dv, ok := preDrainSealedAt[id]; ok && !dv.GT(version) {
			return merr.WrapErrServiceNotReadyMsg("split source segment %d sealed version is not yet persisted", id)
		}
		segMeta := segment.NewSegmentAssignmentMetaFromCreateSegmentMessage(create)
		segMeta.Vchannel = targetVC
		segMeta.SplitTargetVchannel = targetVC
		segments[id] = segMeta
		*hasUnsealedParent = true
		if ts := msg.TimeTick(); ts > 0 && ts-1 < *minParentStartAfter {
			*minParentStartAfter = ts - 1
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
	for _, msg := range bounded {
		if msg != nil && msg.TimeTick() <= snapSplitThrough && includeParentTailMessage(msg, p.dataStartAfter, p.growingStartAfter) {
			merged = append(merged, msg)
		}
	}
	for _, msg := range tapped {
		if msg != nil && msg.TimeTick() > snapSplitThrough && includeParentTailMessage(msg, p.dataStartAfter, p.growingStartAfter) {
			merged = append(merged, msg)
		}
	}
	if err := registerParentTailCreateSegments(
		meta.GetVchannel(), p.version, segments, p.preDrainSealedAt,
		&p.trackedSegments, merged, &p.hasUnsealedParent, &p.minParentStartAfter,
	); err != nil {
		return err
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

// readSplitParentTailWithAnchor synchronously materializes parent source S's
// bounded WAL tail (startAfter, switchTick] during Draining recovery so
// uncheckpointed S inserts and CreateSegment records are loaded BEFORE Stage 2
// (T_i > switchTick) delete replay runs.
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
	scanner, err := openSplitSourceScanner(scanCtx, q.splitSourceScanner, parentPC, parentVC, startFrom, startAfter, handle, func() {
		finish(merr.WrapErrServiceUnavailableMsg("split parent tail scanner for %s closed before reaching switch tick", parentVC))
	})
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

// captureSplitParentForMode merges residual target-pure segments from parent
// source S into the capture segment map (filtering out segments already sealed
// in target T_i's DataView) and loads parent S's WALSummary for S-side delete
// replay when unsealed residual segments exist.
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
		s := &ch.split
		s.mu.Lock()
		if len(s.preDrainSealedAt) > 0 {
			preDrainSealedAt = maps.Clone(s.preDrainSealedAt)
		}
		if s.lastParentVC == parentVC {
			knownSwitchTick = s.latestSwitchTick
		}
		effSwitch := max(ss.GetSwitchTimetick(), knownSwitchTick)
		if effSwitch > 0 && s.follower != nil && s.through < effSwitch {
			followerBeforeSwitch = true
		}
		if s.lastParentVC == "" || s.lastParentVC == parentVC {
			hasHistory = s.hasHistory
			historyStart = s.historyStart
			historyThrough = s.through
			historyReachedSwitch = s.switchReached
			if hasHistory && !startFollower {
				cachedHistory = slices.Clone(s.history)
			}
		}
		s.mu.Unlock()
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
		ch.split.mu.Lock()
		ch.split.applyParentSplitAnchorLocked(parentVC, anchor)
		ch.split.mu.Unlock()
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
						if includeParentTailMessage(msg, dataStartAfter, gs) {
							filtered = append(filtered, msg)
						}
					}
					combined = filtered
				}
				parentTail = combined
				parentTailThrough = switchTick
				if err := registerParentTailCreateSegments(
					meta.GetVchannel(), version, segments, preDrainSealedAt,
					&trackedSegments, parentTail, &hasUnsealedParent, &minParentStartAfter,
				); err != nil {
					return nil, err
				}
			}
		} else {
			parentTailThrough = switchTick
		}
	}

	if ch != nil && len(trackedSegments) > 0 {
		s := &ch.split
		s.mu.Lock()
		if s.lastParentVC == "" || s.lastParentVC == parentVC {
			if s.trackedSegments == nil {
				s.trackedSegments = make(map[int64]struct{}, len(trackedSegments))
			}
			for id := range trackedSegments {
				s.trackedSegments[id] = struct{}{}
			}
		}
		s.mu.Unlock()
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
