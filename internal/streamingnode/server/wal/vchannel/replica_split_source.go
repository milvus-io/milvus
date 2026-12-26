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

type splitSourceScannerFunc func(
	ctx context.Context,
	parentPC, parentVC string,
	startAfter uint64,
	handle func(message.ImmutableMessage) bool,
) (splitSourceCloser, error)

func defaultSplitSourceScanner(
	ctx context.Context,
	parentPC, parentVC string,
	startAfter uint64,
	handle func(message.ImmutableMessage) bool,
) (splitSourceCloser, error) {
	w := streaming.WAL()
	if w == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("streaming WAL client is not initialized")
	}
	var filters []options.DeliverFilter
	if startAfter > 0 {
		filters = append(filters, options.DeliverFilterTimeTickGT(startAfter))
	}
	handler := &splitScannerHandler{handle: handle}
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
	handle func(message.ImmutableMessage) bool
	done   bool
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

func (h *splitScannerHandler) Close() {}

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

	ctx    context.Context
	cancel context.CancelFunc

	mu               sync.Mutex
	switchTick       uint64
	reached          uint64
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
	if openScan == nil {
		openScan = defaultSplitSourceScanner
	}
	ctx, cancel := context.WithCancel(parentCtx) //nolint:gosec // canceled by Close() or upon reaching SwitchTimeTick
	f := &splitSourceFollower{
		parentPC:        funcutil.ToPhysicalChannel(parentVC),
		parentVC:        parentVC,
		targetVC:        targetVC,
		startAfter:      startAfter,
		observe:         observe,
		openScan:        openScan,
		ctx:             ctx,
		cancel:          cancel,
		switchTick:      switchTick,
		trackedSegments: make(map[int64]struct{}),
		doneCh:          make(chan struct{}),
	}
	if switchTick > 0 && startAfter >= switchTick {
		f.done = true
		close(f.doneCh)
		cancel()
		return f
	}
	go f.run()
	return f
}

func (f *splitSourceFollower) run() {
	scanner, err := f.openScan(f.ctx, f.parentPC, f.parentVC, f.startAfter, f.handleMessage)
	if err != nil {
		f.mu.Lock()
		if !f.done {
			f.err = err
			f.done = true
			close(f.doneCh)
		}
		f.mu.Unlock()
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
}

func (f *splitSourceFollower) SetSwitchTimeTick(switchTick uint64) {
	if switchTick == 0 {
		return
	}
	var toClose splitSourceCloser
	f.mu.Lock()
	if f.switchTick == 0 {
		f.switchTick = switchTick
	}
	if !f.done && f.reached >= f.switchTick {
		f.done = true
		close(f.doneCh)
		toClose = f.scanner
		f.scanner = nil
		f.cancel()
	}
	f.mu.Unlock()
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
		f.done = true
		close(f.doneCh)
		toClose := f.scanner
		f.scanner = nil
		f.cancel()
		f.mu.Unlock()
		if f.observe != nil {
			f.observe(f.ctx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: switchTick},
				FromSplitSource: true,
			})
		}
		if toClose != nil {
			go toClose.Close()
		}
		return false
	}
	forward := f.shouldForwardLocked(msg)
	emitFlushBarrier := false
	if forward {
		if msg.MessageType() == message.MessageTypeFlush && ts > f.pendingFlushTick {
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
			f.observe(f.ctx, walview.VChannelResourceEvent{Message: msg, FromSplitSource: true})
		} else if emitFlushBarrier {
			f.observe(f.ctx, walview.VChannelResourceEvent{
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
		f.done = true
		close(f.doneCh)
		toClose = f.scanner
		f.scanner = nil
		f.cancel()
		stop = true
		if !forward && !emitFlushBarrier {
			finalBarrierTick = f.reached
		}
	}
	f.mu.Unlock()
	if finalBarrierTick > 0 && f.observe != nil {
		f.observe(f.ctx, walview.VChannelResourceEvent{
			QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: finalBarrierTick},
			FromSplitSource: true,
		})
	}
	if toClose != nil {
		go toClose.Close()
	}
	return !stop
}

func (f *splitSourceFollower) shouldForwardLocked(msg message.ImmutableMessage) bool {
	st := message.SplitTargetOf(msg).GetVchannel()
	switch msg.MessageType() {
	case message.MessageTypeCreateSegment:
		if st != f.targetVC {
			return false
		}
		segID := message.MustAsImmutableCreateSegmentMessageV2(msg).Header().GetSegmentId()
		f.trackedSegments[segID] = struct{}{}
		return true
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeTxn:
		if st != f.targetVC {
			return false
		}
		_ = walview.ForEachSegmentInsertMessage(f.ctx, msg, 0, func(i walview.SegmentInsertMessage) error {
			if id := i.Assignment.GetSegmentAssignment().GetSegmentId(); id != 0 {
				f.trackedSegments[id] = struct{}{}
			}
			return nil
		})
		return true
	case message.MessageTypeDelete:
		return st == "" || st == f.targetVC
	case message.MessageTypeFlush:
		segID := message.MustAsImmutableFlushMessageV2(msg).Header().GetSegmentId()
		if _, ok := f.trackedSegments[segID]; ok || st == f.targetVC {
			return true
		}
		return false
	default:
		return false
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
		ch.splitSource = nil
		if ch.splitFollower != nil {
			toClose = ch.splitFollower
			ch.splitFollower = nil
		}
	} else {
		if ch.lastParentVC != "" && ch.lastParentVC != ss.GetParentVchannel() {
			ch.latestSwitchTick = 0
			ch.sealedBySplitView = nil
		}
		ch.lastParentVC = ss.GetParentVchannel()
		ch.splitSource = proto.CloneOf(ss)
		if ss.GetSwitchTimetick() > ch.latestSwitchTick {
			ch.latestSwitchTick = ss.GetSwitchTimetick()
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
		ch.splitFollower = newSplitSourceFollower(
			q.ctx,
			ss.GetParentVchannel(),
			meta.GetVchannel(),
			ss.GetGrowingStartAfterTimetick(),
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
	var follower *splitSourceFollower
	var shouldWait bool
	if ch != nil {
		ch.splitMu.Lock()
		follower = ch.splitFollower
		switchTick := max(ch.splitSource.GetSwitchTimetick(), ch.latestSwitchTick)
		shouldWait = follower != nil && (switchTick > 0 || ch.splitSource == nil)
		ch.splitMu.Unlock()
	}
	if shouldWait {
		return follower.WaitSwitch(ctx)
	}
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
	mu.Lock()
	done := *drainCompleted
	mu.Unlock()
	if done {
		return nil
	}
	if err := q.waitSplitSourceSwitch(ctx, vc); err != nil {
		return err
	}
	ch, _ := q.active.Get(vc)
	postDrain := false
	if ch != nil {
		ch.splitMu.Lock()
		postDrain = ch.splitSource == nil
		ch.splitMu.Unlock()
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
			if ch.splitSource == nil {
				ch.sealedBySplitView = nil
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
	parentVC         string
	parentStartAfter uint64
	parentEnd        uint64
	switchTick       uint64
	summary          *walsummary.QuerySnapshot
}

func (p *splitParentCapture) wrapStream(ctx context.Context, target wal.TransformLogStream) wal.TransformLogStream {
	if p == nil {
		return target
	}
	var parentStream wal.TransformLogStream
	if p.summary != nil && p.parentEnd > p.parentStartAfter {
		parentStream = p.summary.NewStream(ctx, nil, p.parentEnd)
	}
	return newChainedTransformLogStream(p.parentVC, p.parentStartAfter, p.parentEnd, p.switchTick, parentStream, target)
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
			}
		}
		segments[cloned.SegmentId] = cloned
	}

	if scope != captureGrowing || !hasUnsealedParent {
		return nil, nil
	}
	if minParentStartAfter == math.MaxUint64 {
		minParentStartAfter = 0
	}
	parentStartAfter := max(minParentStartAfter, ss.GetGrowingStartAfterTimetick(), meta.GetTransformStartAfterTimetick())
	switchTick := ss.GetSwitchTimetick()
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
		if switchTick > 0 && switchTick < parentEnd {
			parentEnd = switchTick
		}
	}
	return &splitParentCapture{
		parentVC:         parentVC,
		parentStartAfter: parentStartAfter,
		parentEnd:        parentEnd,
		switchTick:       switchTick,
		summary:          parentSummary,
	}, nil
}

// chainedTransformLogStream keeps parent S's TransformLog replay strictly in
// P_source's TimeTick space (parentStartAfter, parentEnd] before chaining into
// target T_i's TransformLog in P_target's post-switch TimeTick space
// (switchTick, opt.EndTimeTick].
type chainedTransformLogStream struct {
	parentVC         string
	parentStartAfter uint64
	parentEnd        uint64
	switchTick       uint64
	parent           wal.TransformLogStream
	target           wal.TransformLogStream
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

func (c *chainedTransformLogStream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	// Stage 1: synchronously drain parent S entries in P_source's TimeTick space.
	if c.parent != nil && c.parentEnd > c.parentStartAfter {
		synced := make(chan struct{})
		var syncOnce sync.Once
		parentHandler := &chainedParentHandler{
			delegate: opt.Handler,
			endTick:  c.parentEnd,
			onDone:   func() { syncOnce.Do(func() { close(synced) }) },
		}
		sub, err := c.parent.Subscribe(ctx, wal.TransformLogSubscriptionOption{
			VChannel:           c.parentVC,
			StartAfterTimeTick: c.parentStartAfter,
			EndTimeTick:        c.parentEnd,
			Handler:            parentHandler,
		})
		if err != nil {
			return nil, err
		}
		select {
		case <-synced:
		case <-c.parent.Done():
		case <-ctx.Done():
			_ = sub.Close()
			return nil, ctx.Err()
		}
		_ = sub.Close()
		if err := c.parent.Error(); err != nil {
			return nil, err
		}
	}
	// Stage 2: subscribe to target T_i in P_target's post-switch TimeTick space.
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
	targetOpt.StartAfterTimeTick = c.switchTick
	return c.target.Subscribe(ctx, targetOpt)
}

func (c *chainedTransformLogStream) Done() <-chan struct{} {
	if c.target != nil {
		return c.target.Done()
	}
	return c.done
}

func (c *chainedTransformLogStream) Error() error {
	if c.target != nil {
		return c.target.Error()
	}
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
