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
	if h.done {
		return message.HandleResult{MessageHandled: true}
	}
	if param.Message != nil && !h.handle(param.Message) {
		h.done = true
	}
	return message.HandleResult{MessageHandled: true}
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

	mu              sync.Mutex
	switchTick      uint64
	reached         uint64
	trackedSegments map[int64]struct{}
	doneCh          chan struct{}
	done            bool
	err             error
	scanner         splitSourceCloser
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
		f.done = true
		close(f.doneCh)
		toClose := f.scanner
		f.scanner = nil
		f.cancel()
		f.mu.Unlock()
		if toClose != nil {
			go toClose.Close()
		}
		return false
	}
	forward := f.shouldForwardLocked(msg)
	f.mu.Unlock()

	if forward && f.observe != nil {
		f.observe(f.ctx, walview.VChannelResourceEvent{Message: msg})
	}

	var toClose splitSourceCloser
	stop := false
	f.mu.Lock()
	if ts > f.reached {
		f.reached = ts
	}
	if f.switchTick > 0 && f.reached >= f.switchTick && !f.done {
		f.done = true
		close(f.doneCh)
		toClose = f.scanner
		f.scanner = nil
		f.cancel()
		stop = true
	}
	f.mu.Unlock()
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
	if len(req.SealedSegmentIDs) > 0 {
		if ch.sealedBySplitView == nil {
			ch.sealedBySplitView = make(map[int64]qviews.DataVersion, len(req.SealedSegmentIDs))
		}
		for _, id := range req.SealedSegmentIDs {
			if existing, ok := ch.sealedBySplitView[id]; !ok || existing.GT(dv) {
				ch.sealedBySplitView[id] = dv
			}
		}
	}
	ss := req.Meta.GetSplitSource()
	if ss == nil || ss.GetParentVchannel() == "" {
		ch.splitSource = nil
		if ch.splitFollower != nil && ch.latestSwitchTick == 0 {
			toClose = ch.splitFollower
			ch.splitFollower = nil
		}
	} else {
		if ch.splitSource != nil && ch.splitSource.GetParentVchannel() != ss.GetParentVchannel() {
			ch.latestSwitchTick = 0
		}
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
	var switchTick uint64
	if ch != nil {
		ch.splitMu.Lock()
		follower = ch.splitFollower
		switchTick = max(ch.splitSource.GetSwitchTimetick(), ch.latestSwitchTick)
		ch.splitMu.Unlock()
	}
	if follower != nil && switchTick > 0 {
		return follower.WaitSwitch(ctx)
	}
	return nil
}

func (q *ReplicaQueries) syncSplitSourceSeals(
	ctx context.Context,
	vc string,
	after, required int64,
	enqueue func(walview.VChannelResourceEvent) bool,
) error {
	ch, _ := q.active.Get(vc)
	var parentVC string
	var sealedByView map[int64]qviews.DataVersion
	if ch != nil {
		ch.splitMu.Lock()
		parentVC = ch.splitSource.GetParentVchannel()
		if len(ch.sealedBySplitView) > 0 {
			sealedByView = maps.Clone(ch.sealedBySplitView)
		}
		ch.splitMu.Unlock()
	}

	if parentVC == "" && len(sealedByView) == 0 {
		return nil
	}
	emitted := make(map[int64]struct{})
	for segID, dv := range sealedByView {
		if dv.StreamingVersion > after && (required == 0 || dv.StreamingVersion <= required) {
			if !enqueue(walview.VChannelResourceEvent{
				SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID:           segID,
					VChannel:            vc,
					SealedAtDataVersion: dv,
				},
			}) {
				return context.Canceled
			}
			emitted[segID] = struct{}{}
		}
	}
	if parentVC == "" || required <= after {
		return nil
	}
	parentPC := funcutil.ToPhysicalChannel(parentVC)
	assignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, parentPC)
	if err != nil {
		return err
	}
	for _, s := range assignments {
		version := s.GetSealedAtDataVersion().GetStreamingVersion()
		if s.Vchannel == parentVC && s.GetSplitTargetVchannel() == vc && version > after && version <= required {
			if _, ok := emitted[s.SegmentId]; ok {
				continue
			}
			if !enqueue(walview.VChannelResourceEvent{
				SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID:           s.SegmentId,
					VChannel:            vc,
					SealedAtDataVersion: qviews.FromProtoDataVersion(s.SealedAtDataVersion),
				},
			}) {
				return context.Canceled
			}
		}
	}
	return nil
}

type splitParentCapture struct {
	parentVC   string
	switchTick uint64
	through    uint64
	summary    *walsummary.QuerySnapshot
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
	for _, s := range assignments {
		if s.Vchannel != parentVC || s.GetSplitTargetVchannel() != meta.GetVchannel() {
			continue
		}
		if _, exists := segments[s.SegmentId]; exists {
			continue
		}
		cloned := proto.CloneOf(s)
		cloned.Vchannel = meta.GetVchannel()
		if dv, ok := sealedByView[s.SegmentId]; ok && !dv.GT(version) && cloned.SealedAtDataVersion == nil {
			cloned.SealedAtDataVersion = dv.IntoProto()
		}
		if cloned.SealedAtDataVersion == nil || qviews.FromProtoDataVersion(cloned.SealedAtDataVersion).GT(version) {
			if cloned.State != streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED {
				hasUnsealedParent = true
			}
		}
		segments[cloned.SegmentId] = cloned
	}

	if scope != captureGrowing || !hasUnsealedParent {
		return nil, nil
	}
	cm := resource.Resource().ChunkManager()
	if cm == nil {
		return nil, nil
	}
	store := walsummary.NewStore(cm, parentPC, 0)
	snap, err := walsummary.ReadSnapshot(ctx, store, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	summaries := snap.QuerySnapshots(store, []string{parentVC})
	through := ss.GetSwitchTimetick()
	if through == 0 {
		through = math.MaxUint64
	}
	return &splitParentCapture{
		parentVC:   parentVC,
		switchTick: ss.GetSwitchTimetick(),
		through:    through,
		summary:    summaries[parentVC],
	}, nil
}

// chainedTransformLogStream replays parent S's TransformLog up to switchTick
// before chaining into target T_i's TransformLog for delete replay during
// mid-draining snapshot capture.
type chainedTransformLogStream struct {
	parentVC   string
	switchTick uint64
	parent     wal.TransformLogStream
	target     wal.TransformLogStream
	done       chan struct{}
	closeOnce  sync.Once
}

func newChainedTransformLogStream(parentVC string, switchTick uint64, parent, target wal.TransformLogStream) wal.TransformLogStream {
	if parent == nil {
		return target
	}
	if target == nil {
		return parent
	}
	return &chainedTransformLogStream{
		parentVC:   parentVC,
		switchTick: switchTick,
		parent:     parent,
		target:     target,
		done:       make(chan struct{}),
	}
}

func (c *chainedTransformLogStream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	// Stage 1: synchronously drain parent S entries <= switchTick when needed.
	if c.switchTick == 0 || opt.StartAfterTimeTick < c.switchTick {
		parentEnd := opt.EndTimeTick
		if c.switchTick > 0 && (parentEnd == 0 || c.switchTick < parentEnd) {
			parentEnd = c.switchTick
		}
		synced := make(chan struct{})
		var syncOnce sync.Once
		parentHandler := &chainedParentHandler{
			delegate: opt.Handler,
			endTick:  parentEnd,
			onDone:   func() { syncOnce.Do(func() { close(synced) }) },
		}
		sub, err := c.parent.Subscribe(ctx, wal.TransformLogSubscriptionOption{
			VChannel:           c.parentVC,
			StartAfterTimeTick: opt.StartAfterTimeTick,
			EndTimeTick:        parentEnd,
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
	// Stage 2: subscribe to target T_i after switchTick.
	targetOpt := opt
	if c.switchTick > 0 && targetOpt.StartAfterTimeTick < c.switchTick {
		targetOpt.StartAfterTimeTick = c.switchTick
	}
	return c.target.Subscribe(ctx, targetOpt)
}

func (c *chainedTransformLogStream) Done() <-chan struct{} { return c.target.Done() }
func (c *chainedTransformLogStream) Error() error          { return c.target.Error() }
func (c *chainedTransformLogStream) Close() error {
	c.closeOnce.Do(func() {
		_ = c.parent.Close()
		_ = c.target.Close()
		close(c.done)
	})
	return nil
}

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
