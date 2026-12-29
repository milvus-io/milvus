package vchannel

import (
	"context"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/idf"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ReplicaQueries owns live read resources for the lifetime of the physical
// replica. Only an actual View capture reads writer metadata and summary chunks.
type ReplicaQueries struct {
	writer   atomic.Bool
	ctx      context.Context
	cancel   context.CancelFunc
	channel  string
	buffer   *replica.Buffer
	dispatch *queryresource.Dispatcher
	mu       sync.Mutex
	// Cleanup only needs the resource manager. Its lookup must not take mu
	// while holding the recovery module lock used to serialize admission.
	active        *typeutil.ConcurrentMap[string, *queryChannel]
	writerContext context.Context
	recovery      *PChannelRecoveryManager // bound while this replica has writer recovery
	// events serializes snapshot installation, live delivery and readiness barriers.
	// Releasing a view must remain possible while delivery waits for queue space.
	events  eventLock
	through uint64
	changed chan struct{}

	growingCaptures    captureQueue
	metadataCaptures   captureQueue
	splitSourceScanner splitSourceScannerFunc
}

type eventLock struct {
	once sync.Once
	ch   chan struct{}
}

func (l *eventLock) token() chan struct{} {
	l.once.Do(func() { l.ch = make(chan struct{}, 1) })
	return l.ch
}

func (l *eventLock) Lock() {
	l.token() <- struct{}{}
}

func (l *eventLock) LockContext(ctx context.Context) bool {
	select {
	case l.token() <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (l *eventLock) Unlock() {
	select {
	case <-l.token():
	default:
		panic("unlock of unlocked eventLock")
	}
}

type queryChannel struct {
	resources *queryresource.Manager
	// A non-nil request is waiting for an admissible DataVersion.
	refs map[qviews.QueryViewKey]*snview.AcquireResource

	// SplitSource cross-PChannel shadow growing state (guarded by splitMu;
	// leaf lock never held across follower Close() or manager locks).
	splitMu                 sync.Mutex
	splitRefs               map[qviews.QueryViewKey]struct{}
	splitSource             *viewpb.SplitSource
	lastParentVC            string
	latestSwitchTick        uint64
	switchReached           bool
	hasPostDrain            bool
	postDrainVersion        qviews.DataVersion
	hasDrainedEmit          bool
	minDrainedEmitVersion   qviews.DataVersion
	splitThrough            uint64
	splitTaps               map[*splitSourceTap]struct{}
	splitFollower           *splitSourceFollower
	preDrainSealedAt        map[int64]qviews.DataVersion
	splitTrackedSegments    map[int64]struct{}
	splitStartFrom          message.MessageID
	splitStartFromTick      uint64
	splitStartFromIsPrepare bool
	knownParentFrontier     uint64
	splitHistory            []message.ImmutableMessage
	splitHistoryStart       uint64
	hasSplitHistory         bool
}

func NewReplicaQueries(ctx context.Context, channel string, b *replica.Buffer, through uint64) *ReplicaQueries {
	q := &ReplicaQueries{
		channel:  channel,
		buffer:   b,
		through:  through,
		dispatch: queryresource.NewConfiguredDispatcher(),
		active:   typeutil.NewConcurrentMap[string, *queryChannel](),
		changed:  make(chan struct{}),
	}
	q.ctx, q.cancel = context.WithCancel(ctx) //nolint:gosec // ReplicaQueries.Close cancels blocked observers before draining resources.
	return q
}

// RetryFailedPreparation reports whether local failures should be retried for
// the writer that supplied the current target.
func (q *ReplicaQueries) RetryFailedPreparation() bool { return !q.writer.Load() }

// BindWriter attaches the admission check before writer cleanup starts. A
// demotion or failed open detaches recovery without releasing any query views.
func (q *ReplicaQueries) BindWriter(m *PChannelRecoveryManager) func() {
	q.mu.Lock()
	defer q.mu.Unlock()
	ctx, cancel := context.WithCancel(q.ctx)
	q.writerContext = ctx
	q.recovery = m
	return func() {
		q.mu.Lock()
		cancel()
		q.recovery = nil
		q.mu.Unlock()
	}
}

func (q *ReplicaQueries) OldestDataVersion(vchannel string) (qviews.DataVersion, bool) {
	if ch, ok := q.active.Get(vchannel); ok {
		return ch.resources.OldestDataVersion()
	}
	return qviews.DataVersion{}, false
}

// SetWriter changes failure ownership without interrupting a running build.
func (q *ReplicaQueries) SetWriter(writer bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.writer.Store(writer)
	q.active.Range(func(_ string, ch *queryChannel) bool {
		q.retryAdmissionLocked(ch)
		return true
	})
}

func (q *ReplicaQueries) Acquire(req snview.AcquireResource) {
	var postUnlock func()
	var closeDrained *splitSourceFollower
	defer func() {
		if closeDrained != nil {
			closeDrained.Close()
		}
		if postUnlock != nil {
			postUnlock()
		}
	}()
	q.mu.Lock()
	defer q.mu.Unlock()
	vc := req.Key.ShardID.VChannel
	if onReady := req.OnReady; onReady != nil {
		req.OnReady = func() {
			q.mu.Lock()
			q.notifySegmentCleanupLocked(vc)
			q.mu.Unlock()
			onReady()
		}
	}
	ch, _ := q.active.Get(vc)
	if ch == nil {
		r := resource.Resource()
		cfg := queryresource.Config{
			RetryFailedPreparation: q.RetryFailedPreparation,
			NewAssignmentCheck:     q.newAssignmentCheck,
			CaptureView:            q.capture, Dispatcher: q.dispatch, ChunkManager: r.ChunkManager(),
			LoadInfoProvider: queryresource.NewFutureLoadInfoProvider(r.MixCoordClient()),
			Builders: []queryresource.QueryRuntimeModuleBuilder{
				queryresource.NewGrowingRuntimeModuleBuilder(nil),
				queryresource.NewReadSchemaModuleBuilder(),
				idf.NewFutureProvider(r.MixCoordClient(), idf.WithChunkManager(r.ChunkManager())),
			},
		}
		ch = &queryChannel{
			resources: queryresource.NewManager(cfg),
			refs:      make(map[qviews.QueryViewKey]*snview.AcquireResource),
		}
		q.active.Insert(vc, ch)
	}
	admittedOrQueued := q.admitWithHookLocked(ch, &req, func() {
		postUnlock = q.updateSplitSourceDeferred(ch, &req)
		if req.Meta.GetSplitSource() != nil {
			ch.splitMu.Lock()
			if ch.splitRefs == nil {
				ch.splitRefs = make(map[qviews.QueryViewKey]struct{})
			}
			ch.splitRefs[req.Key] = struct{}{}
			ch.splitMu.Unlock()
		}
	})
	_ = admittedOrQueued
	closeDrained = q.takeDrainedSplitFollowerLocked(ch)
}

func (q *ReplicaQueries) admitLocked(ch *queryChannel, req *snview.AcquireResource) bool {
	return q.admitWithHookLocked(ch, req, nil)
}

func (q *ReplicaQueries) admitWithHookLocked(ch *queryChannel, req *snview.AcquireResource, onAdmit func()) bool {
	if !q.tryAcquireWithHookLocked(ch, req, onAdmit) {
		if !q.writer.Load() {
			ch.refs[req.Key] = req
			if onAdmit != nil {
				onAdmit()
			}
			return true
		}
		ch.splitMu.Lock()
		delete(ch.splitRefs, req.Key)
		ch.splitMu.Unlock()
		ch.resources.Reject(*req)
		ch.refs[req.Key] = nil
		return false
	}
	ch.refs[req.Key] = nil
	return true
}

// Both a new reference and a cleanup decision are made under module.mu. The
// writer checks the in-memory floor, including a pending catalog write.
func (q *ReplicaQueries) tryAcquireLocked(ch *queryChannel, req *snview.AcquireResource) bool {
	return q.tryAcquireWithHookLocked(ch, req, nil)
}

func (q *ReplicaQueries) tryAcquireWithHookLocked(ch *queryChannel, req *snview.AcquireResource, onAdmit func()) bool {
	if q.recovery != nil {
		module := q.recovery.Module(req.Key.ShardID.VChannel)
		if module == nil {
			return false
		}
		module.mu.Lock()
		defer module.mu.Unlock()
		if !module.acceptsQueryVersionLocked(req.Key.QueryViewVersion.DataVersion) {
			return false
		}
	}
	return ch.resources.TryAcquireWithHookLocked(*req, nil, onAdmit)
}

func (q *ReplicaQueries) retryAdmissionLocked(ch *queryChannel) {
	var pending []*snview.AcquireResource
	for _, req := range ch.refs {
		if req != nil {
			pending = append(pending, req)
		}
	}
	// A fresh runtime must retain the oldest requested base before a newer
	// admission advances its watermark.
	sort.Slice(pending, func(i, j int) bool {
		return pending[j].Key.QueryViewVersion.GT(pending[i].Key.QueryViewVersion)
	})
	for _, req := range pending {
		q.admitLocked(ch, req)
	}
}

func (q *ReplicaQueries) Release(req snview.ReleaseResource) {
	q.mu.Lock()
	ch, _ := q.active.Get(req.Key.ShardID.VChannel)
	if ch == nil {
		q.mu.Unlock()
		if req.OnDropped != nil {
			go req.OnDropped()
		}
		return
	}
	delete(ch.refs, req.Key)
	ch.splitMu.Lock()
	delete(ch.splitRefs, req.Key)
	ch.splitMu.Unlock()
	closeDrained := q.takeDrainedSplitFollowerLocked(ch)
	onDropped := req.OnDropped
	req.OnDropped = func() {
		var closeFollower *splitSourceFollower
		q.mu.Lock()
		if current, _ := q.active.Get(req.Key.ShardID.VChannel); current == ch && len(ch.refs) == 0 {
			ch.splitMu.Lock()
			closeFollower = ch.splitFollower
			ch.splitFollower = nil
			ch.clearSplitHistoryLocked()
			ch.splitMu.Unlock()
			q.active.Remove(req.Key.ShardID.VChannel)
		}
		q.mu.Unlock()
		if closeFollower != nil {
			closeFollower.Close()
		}
		if onDropped != nil {
			onDropped()
		}
	}
	// Serialize unregister/register of the same key. Release schedules cleanup
	// and the callback outside the manager lock.
	ch.resources.Release(req)
	q.notifySegmentCleanupLocked(req.Key.ShardID.VChannel)
	q.retryAdmissionLocked(ch)
	q.mu.Unlock()
	if closeDrained != nil {
		closeDrained.Close()
	}
}

func (q *ReplicaQueries) notifySegmentCleanupLocked(vc string) {
	if q.recovery != nil {
		if module := q.recovery.Module(vc); module != nil {
			module.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameSegment)
		}
	}
}

func (q *ReplicaQueries) Close() {
	q.cancel()
	q.growingCaptures.wait()
	q.metadataCaptures.wait()
	q.mu.Lock()
	var active []*queryChannel
	q.active.Range(func(name string, ch *queryChannel) bool {
		active = append(active, ch)
		q.active.Remove(name)
		return true
	})
	q.mu.Unlock()
	for _, ch := range active {
		ch.splitMu.Lock()
		closeFollower := ch.splitFollower
		ch.splitFollower = nil
		ch.clearSplitHistoryLocked()
		ch.splitMu.Unlock()
		if closeFollower != nil {
			closeFollower.Close()
		}
		ch.resources.Close()
	}
	q.dispatch.Close()
}

func (q *ReplicaQueries) GetQueryReadRuntime(key qviews.QueryViewKey) (*queryresource.ReadRuntime, bool) {
	ch, _ := q.active.Get(key.ShardID.VChannel)
	if ch == nil {
		return nil, false
	}
	return ch.resources.ReadRuntime(key)
}

func (q *ReplicaQueries) QueryRuntime(key qviews.QueryViewKey) (snview.QueryRuntime, bool) {
	v, ok := q.GetQueryReadRuntime(key)
	if !ok {
		return nil, false
	}
	return v, true
}

func (q *ReplicaQueries) Observe(batch []message.ImmutableMessage, through uint64) {
	q.events.Lock()
	defer q.events.Unlock()
	if through <= q.through {
		return
	}
	for _, msg := range batch {
		if msg.TimeTick() <= q.through {
			continue
		}
		if ch, ok := q.active.Get(msg.VChannel()); ok {
			ch.resources.ObserveEvent(q.ctx, walview.VChannelResourceEvent{Message: msg})
		}
	}
	// A physical confirmation covers every vchannel on this PChannel.
	q.active.Range(func(_ string, ch *queryChannel) bool {
		ch.resources.ObserveEvent(q.ctx, walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: through}})
		return true
	})
	q.through = through
	close(q.changed)
	q.changed = make(chan struct{})
}

type captureScope int

const (
	captureGrowing captureScope = iota
	captureMetadata
	captureSchema
)

func (q *ReplicaQueries) capture(ctx context.Context, meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
	return q.captureViewWithMode(ctx, meta, captureGrowing, true, install)
}

func (q *ReplicaQueries) captureRecapture(ctx context.Context, meta *viewpb.QueryViewMeta, scope captureScope, install func(walview.VChannelWALView)) error {
	return q.captureViewWithMode(ctx, meta, scope, false, install)
}

func (q *ReplicaQueries) captureReadSchema(ctx context.Context, meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
	ctx, cancel := contextutil.MergeContext(ctx, q.ctx)
	defer cancel()
	return q.captureViewWithMode(ctx, meta, captureSchema, false, install)
}

func (q *ReplicaQueries) captureView(ctx context.Context, meta *viewpb.QueryViewMeta, scope captureScope, install func(walview.VChannelWALView)) error {
	return q.captureViewWithMode(ctx, meta, scope, scope == captureGrowing, install)
}

func (q *ReplicaQueries) captureViewWithMode(ctx context.Context, meta *viewpb.QueryViewMeta, scope captureScope, startFollower bool, install func(walview.VChannelWALView)) error {
	if handled, err := q.tryCaptureFromWriterWithMode(ctx, meta, scope, startFollower, install); handled {
		return err
	}
	// Each caller protects its own WAL suffix before joining a catalog read.
	// No other request's cancellation or frontier can release this pin.
	cursor, floor, err := q.buffer.Pin(false)
	if err != nil {
		return err
	}
	defer cursor.Close()
	var base captureBaseline
	if scope == captureSchema {
		base.meta, err = q.readSchemaMeta(ctx, meta.Vchannel)
		base.frontier = base.meta.GetCheckpointTimeTick()
	} else {
		base, err = q.captureBaseline(ctx, meta.Vchannel, scope)
	}
	// A canceled waiter may have raced a result, including a shared read
	// failure. Do not report that failure for a retired registration.
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if q.ctx.Err() != nil {
		return q.ctx.Err()
	}
	if err != nil {
		return err
	}
	var vc *VChannelView
	if base.meta != nil {
		vc = NewVChannelViewFromMeta(base.meta)
	}
	var segments map[int64]*streamingpb.SegmentAssignmentMeta
	var splitParentSummary *splitParentCapture
	if scope != captureSchema {
		segments = make(map[int64]*streamingpb.SegmentAssignmentMeta, len(base.segments))
		for _, s := range base.segments {
			segments[s.SegmentId] = proto.CloneOf(s)
		}
		if meta.GetSplitSource() != nil {
			splitParentSummary, err = q.captureSplitParentForMode(ctx, meta, scope, startFollower, segments)
			if err != nil {
				return err
			}
		}
	}
	var splitTap *splitSourceTap
	var snapSplitThrough uint64
	var boundedParentTail []message.ImmutableMessage
	var historyCovered bool
	q.events.Lock()
	if err := q.waitForWALLocked(ctx, max(floor, base.frontier)); err != nil {
		q.events.Unlock()
		return err
	}
	target := q.through
	if splitParentSummary != nil && splitParentSummary.needLiveParentTail {
		if ch, ok := q.active.Get(meta.Vchannel); ok {
			boundedParentTail, historyCovered, snapSplitThrough, splitTap = q.installSplitTapWithHistoryLocked(
				ch,
				splitParentSummary.tailStart,
				splitParentSummary.dataStartAfter,
				splitParentSummary.switchTick,
			)
		}
	}
	q.events.Unlock()
	if splitTap != nil {
		defer q.removeSplitTap(meta.Vchannel, splitTap)
	}
	// Run potentially slow L2 disk or L3 durable WAL reads outside q.events so
	// concurrent Observe delivery for other VChannels on this PChannel never stalls.
	tail, err := readCaptureTail(ctx, cursor, meta, scope, base, segments, floor, target)
	if err != nil {
		return err
	}
	if splitParentSummary != nil && splitParentSummary.needLiveParentTail && !historyCovered && snapSplitThrough > splitParentSummary.tailStart {
		boundedParentTail, err = q.readSplitParentTailWithAnchor(
			ctx,
			splitParentSummary.parentPC,
			splitParentSummary.parentVC,
			meta.Vchannel,
			splitParentSummary.startFrom,
			splitParentSummary.tailStart,
			snapSplitThrough,
			splitParentSummary.trackedSegments,
		)
		if err != nil {
			return err
		}
	}
	if scope == captureGrowing && splitParentSummary != nil && splitParentSummary.needLiveParentTail &&
		(splitParentSummary.hasUnsealedParent || hasCreateSegmentMessage(boundedParentTail)) {
		parentSummary, parentEnd, sumErr := q.readParentSummary(
			ctx,
			splitParentSummary.parentPC,
			splitParentSummary.parentVC,
			splitParentSummary.switchTick,
			max(snapSplitThrough, splitParentSummary.checkpointTick),
		)
		if sumErr != nil {
			return sumErr
		}
		splitParentSummary.summary = parentSummary
		splitParentSummary.parentEnd = parentEnd
	}
	q.events.Lock()
	for {
		tail, err = q.catchUpDeltaLocked(ctx, cursor, target, scopeFilter(scope, meta.Vchannel), tail)
		if err != nil {
			return err
		}
		target = q.through
		if scope == captureGrowing && splitParentSummary != nil && splitParentSummary.needLiveParentTail &&
			splitParentSummary.summary == nil && resource.Resource().ChunkManager() != nil &&
			q.tapHasCreateSegmentLocked(meta.Vchannel, splitTap) {
			q.events.Unlock()
			parentSummary, parentEnd, sumErr := q.readParentSummary(
				ctx,
				splitParentSummary.parentPC,
				splitParentSummary.parentVC,
				splitParentSummary.switchTick,
				max(snapSplitThrough, splitParentSummary.checkpointTick),
			)
			if sumErr != nil {
				return sumErr
			}
			splitParentSummary.summary = parentSummary
			splitParentSummary.parentEnd = parentEnd
			q.events.Lock()
			continue
		}
		break
	}
	defer q.events.Unlock()
	var liveSplitThrough uint64
	if ch, ok := q.active.Get(meta.Vchannel); ok {
		liveSplitThrough = q.currentSplitThroughLocked(ch)
	}
	if splitParentSummary != nil && splitParentSummary.needLiveParentTail {
		var tapped []message.ImmutableMessage
		if splitTap != nil {
			tapped, liveSplitThrough = q.drainSplitTapLocked(meta.Vchannel, splitTap)
		}
		if err := splitParentSummary.finalizeLiveParentTail(meta, segments, boundedParentTail, tapped, snapSplitThrough, liveSplitThrough); err != nil {
			return err
		}
	}
	view, err := buildReplicaView(ctx, meta, vc, segments, tail, q.through)
	if err != nil {
		return err
	}
	var parentTailThrough uint64
	if scope != captureSchema && splitParentSummary != nil {
		if err := splitParentSummary.applyParentTailToView(ctx, &view); err != nil {
			return err
		}
		parentTailThrough = splitParentSummary.parentTailThrough
	}
	if scope != captureSchema {
		if ss := meta.GetSplitSource(); ss != nil && ss.GetParentVchannel() != "" {
			switchTick := ss.GetSwitchTimetick()
			if splitParentSummary != nil && splitParentSummary.switchTick > switchTick {
				switchTick = splitParentSummary.switchTick
			}
			if !startFollower && scope == captureGrowing &&
				((splitParentSummary != nil && splitParentSummary.needLiveParentTail) || (liveSplitThrough > 0 && liveSplitThrough <= switchTick)) {
				view.BaseSplitSourceTimeTick = liveSplitThrough
			} else if switchTick > 0 && (parentTailThrough >= switchTick || ss.GetGrowingStartAfterTimetick() >= switchTick) {
				view.BaseSplitSourceTimeTick = switchTick + 1
			} else if !startFollower {
				view.BaseSplitSourceTimeTick = liveSplitThrough
			} else if startFollower && scope == captureGrowing && switchTick == 0 && parentTailThrough > 0 {
				view.BaseSplitSourceTimeTick = parentTailThrough
			}
		} else if !startFollower && q.channelHadSplitHistoryLocked(meta.Vchannel) {
			view.BaseSplitSourceTimeTick = math.MaxUint64 - 1
		}
	}
	if scope == captureGrowing {
		view.TransformLogStream = splitParentSummary.wrapStream(ctx, base.summary.NewStream(ctx, tail, q.through))
	}
	return q.installReplicaViewWithSplitParentLocked(ctx, meta, scope, startFollower, view, parentTailThrough, splitParentSummary, install)
}

func scopeFilter(scope captureScope, vc string) replica.WindowFilter {
	classes := replica.MessageClassVChannelDDL
	if scope != captureSchema {
		classes |= replica.MessageClassCreateSegment | replica.MessageClassInsert
	}
	if scope == captureGrowing {
		classes |= replica.MessageClassDelete
	}
	return replica.WindowFilter{VChannel: vc, ExactVChannel: true, Classes: classes}
}

// A VChannel checkpoint covers schema history, but not segment creation or
// pending rows. Check the control prefix before excluding any inserts.
func readCaptureTail(
	ctx context.Context, cursor *replica.RecoveryCursor, meta *viewpb.QueryViewMeta,
	scope captureScope, base captureBaseline, segments map[int64]*streamingpb.SegmentAssignmentMeta,
	floor, target uint64,
) ([]message.ImmutableMessage, error) {
	filter := scopeFilter(scope, meta.Vchannel)
	checkpoint := base.meta.GetCheckpointTimeTick()
	if scope == captureSchema {
		return cursor.WindowAfterWithFilter(ctx, min(max(floor, checkpoint), target), target, filter)
	}
	insertAfter := target
	for _, s := range base.segments {
		if s.State != streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED {
			insertAfter = min(insertAfter, max(floor, s.CheckpointTimeTick))
		}
	}
	if base.meta == nil || insertAfter == floor {
		return cursor.WindowAfterWithFilter(ctx, floor, target, filter)
	}

	control := filter
	control.Classes = replica.MessageClassCreateSegment
	if checkpoint < insertAfter {
		control.Classes |= replica.MessageClassVChannelDDL
	}
	deleteAfter := insertAfter
	if scope == captureGrowing {
		deleteAfter = min(insertAfter, max(floor, base.summary.CoverageEndTimeTick(), meta.GetTransformStartAfterTimetick()))
	}
	var prefix []message.ImmutableMessage
	if deleteAfter > floor {
		var err error
		prefix, err = cursor.WindowAfterWithFilter(ctx, floor, deleteAfter, control)
		if err != nil {
			return nil, err
		}
	}
	if deleteAfter < insertAfter {
		control.Classes |= replica.MessageClassDelete
		deletes, err := cursor.WindowAfterWithFilter(ctx, deleteAfter, insertAfter, control)
		if err != nil {
			return nil, err
		}
		prefix = append(prefix, deletes...)
	}

	// Cursor order makes the first missing assignment the earliest. Re-read
	// its entire tick, including any other records sharing the same tick.
	for _, msg := range prefix {
		if msg.MessageType() == message.MessageTypeCreateSegment &&
			segments[message.MustAsImmutableCreateSegmentMessageV2(msg).Header().GetSegmentId()] == nil {
			insertAfter = max(floor, msg.TimeTick()-1)
			n := sort.Search(len(prefix), func(i int) bool { return prefix[i].TimeTick() > insertAfter })
			prefix = prefix[:n]
			break
		}
	}
	if insertAfter == target {
		return prefix, nil
	}
	tail, err := cursor.WindowAfterWithFilter(ctx, insertAfter, target, filter)
	if err != nil {
		return nil, err
	}
	return append(prefix, tail...), nil
}

// catchUpDeltaLocked appends (target, q.through] to tail without holding
// q.events across L2 disk or L3 durable WAL reads. The caller must hold
// q.events on entry; on success it remains locked, and on error it is unlocked.
func (q *ReplicaQueries) catchUpDeltaLocked(
	ctx context.Context,
	cursor *replica.RecoveryCursor,
	target uint64,
	filter replica.WindowFilter,
	tail []message.ImmutableMessage,
) ([]message.ImmutableMessage, error) {
	for q.through > target {
		delta, ok, err := cursor.TryWindowRangeL1WithFilter(target, q.through, filter)
		if err != nil {
			q.events.Unlock()
			return nil, err
		}
		if ok {
			return append(tail, delta...), nil
		}
		// Delta spilled past L1; catch up unlocked so q.events is never held
		// across L2 disk I/O or L3 durable WAL replay.
		next := q.through
		q.events.Unlock()
		delta, err = cursor.WindowAfterWithFilter(ctx, target, next, filter)
		if err != nil {
			return nil, err
		}
		tail = append(tail, delta...)
		target = next
		q.events.Lock()
	}
	return tail, nil
}

func (q *ReplicaQueries) installReplicaViewLocked(ctx context.Context, meta *viewpb.QueryViewMeta, scope captureScope, view walview.VChannelWALView, install func(walview.VChannelWALView)) error {
	return q.installReplicaViewWithModeLocked(ctx, meta, scope, scope == captureGrowing, view, 0, install)
}

func (q *ReplicaQueries) installReplicaViewWithModeLocked(ctx context.Context, meta *viewpb.QueryViewMeta, scope captureScope, startFollower bool, view walview.VChannelWALView, parentTailThrough uint64, install func(walview.VChannelWALView)) error {
	return q.installReplicaViewWithSplitParentLocked(ctx, meta, scope, startFollower, view, parentTailThrough, nil, install)
}

func (q *ReplicaQueries) installReplicaViewWithSplitParentLocked(
	ctx context.Context,
	meta *viewpb.QueryViewMeta,
	scope captureScope,
	startFollower bool,
	view walview.VChannelWALView,
	parentTailThrough uint64,
	splitParentSummary *splitParentCapture,
	install func(walview.VChannelWALView),
) error {
	view.PChannel = q.channel
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := q.ctx.Err(); err != nil {
		return err
	}
	if scope == captureSchema {
		install(view)
		return nil
	}
	vchannel := meta.Vchannel
	view.RequiredStreamingVersion = meta.RequiredStreamingVersion
	var covered atomic.Int64
	covered.Store(meta.RequiredStreamingVersion)
	view.SyncShardAssignments = func(ctx context.Context, required int64, enqueue func(walview.VChannelResourceEvent) bool) error {
		return q.syncAssignments(ctx, vchannel, &covered, required, enqueue)
	}
	parentVC := meta.GetSplitSource().GetParentVchannel()
	if parentVC == "" {
		if ch, ok := q.active.Get(vchannel); ok {
			ch.splitMu.Lock()
			if p := ch.splitSource.GetParentVchannel(); p != "" {
				parentVC = p
			} else {
				parentVC = ch.lastParentVC
			}
			ch.splitMu.Unlock()
		}
	}
	if parentVC != "" {
		var splitSyncMu sync.Mutex
		emitted := make(map[int64]qviews.DataVersion)
		for _, seg := range view.SegmentSnapshot.Segments {
			if seg.FromSplitSource && seg.SealedAtDataVersion != nil {
				emitted[seg.SegmentID] = qviews.FromProtoDataVersion(seg.SealedAtDataVersion)
			}
		}
		for _, seg := range view.SegmentSnapshot.FlushedSegments {
			if seg.FromSplitSource {
				emitted[seg.SegmentID] = seg.SealedAtDataVersion
			}
		}
		view.SyncSplitSource = func(ctx context.Context, target qviews.DataVersion, enqueue func(walview.VChannelResourceEvent) bool) error {
			return q.syncSplitSource(ctx, vchannel, parentVC, target, &splitSyncMu, emitted, enqueue)
		}
	}
	view.WithResourceEventLock = func(work func()) { q.events.Lock(); defer q.events.Unlock(); work() }
	view.CaptureQueryViewWithContext = func(ctx context.Context, m *viewpb.QueryViewMeta, cb func(walview.VChannelWALView)) bool {
		return q.captureRecapture(ctx, m, captureGrowing, cb) == nil
	}
	view.CaptureQueryMetadata = func(ctx context.Context, m *viewpb.QueryViewMeta, cb func(walview.VChannelWALView)) bool {
		return q.captureRecapture(ctx, m, captureMetadata, cb) == nil
	}
	view.CaptureReadSchema = func(ctx context.Context, m *viewpb.QueryViewMeta, cb func(walview.VChannelWALView)) bool {
		return q.captureReadSchema(ctx, m, cb) == nil
	}
	if startFollower && scope == captureGrowing {
		q.resetRuntimeSplitTrackingLocked(vchannel, max(view.BaseSplitSourceTimeTick, parentTailThrough))
	}
	install(view)
	if startFollower && scope == captureGrowing {
		var seededHistory []message.ImmutableMessage
		var seededHistoryStart uint64
		var hasSeededStart bool
		if splitParentSummary != nil {
			seededHistory = splitParentSummary.parentTail
			seededHistoryStart = splitParentSummary.dataStartAfter
			hasSeededStart = true
		}
		q.startSplitSourceFollowerWithHistoryLocked(meta, parentTailThrough, collectSplitSourceSegmentsFromView(view), seededHistory, seededHistoryStart, hasSeededStart)
	}
	return nil
}

// The cursor belongs to this runtime. Under events, WAL delivery precedes
// seal events and the Ready barrier follows the entire batch.
func (q *ReplicaQueries) syncAssignments(ctx context.Context, vc string, covered *atomic.Int64, required int64, enqueue func(walview.VChannelResourceEvent) bool) error {
	if required <= covered.Load() {
		return nil
	}
	if handled, err := q.trySyncAssignmentsFromWriter(ctx, vc, covered, required, enqueue); handled {
		return err
	}
	assignments, err := resource.Resource().StreamingNodeCatalog().ListSegmentAssignment(ctx, q.channel)
	if err != nil {
		return err
	}
	var frontier uint64
	for _, s := range assignments {
		if s.Vchannel == vc && s.SealedAtDataVersion != nil && s.SealedAtDataVersion.StreamingVersion <= required {
			frontier = max(frontier, s.CheckpointTimeTick)
		}
	}
	q.events.Lock()
	defer q.events.Unlock()
	if err := q.waitForWALLocked(ctx, frontier); err != nil {
		return err
	}
	after := covered.Load()
	if required <= after {
		return nil
	}
	for _, s := range assignments {
		version := s.GetSealedAtDataVersion().GetStreamingVersion()
		if s.Vchannel == vc && version > after && version <= required {
			if !enqueue(walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{
				SegmentID:           s.SegmentId,
				VChannel:            s.Vchannel,
				SealedAtDataVersion: qviews.FromProtoDataVersion(s.SealedAtDataVersion),
				FlushTimeTick:       s.GetCheckpointTimeTick(),
			}}) {
				return context.Canceled
			}
		}
	}
	covered.Store(required)
	return nil
}

func (q *ReplicaQueries) waitForWALLocked(ctx context.Context, frontier uint64) error {
	for q.through < frontier {
		changed := q.changed
		q.events.Unlock()
		select {
		case <-ctx.Done():
		case <-q.ctx.Done():
		case <-changed:
		}
		q.events.Lock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if q.ctx.Err() != nil {
			return q.ctx.Err()
		}
	}
	return ctx.Err()
}

type pendingPublication struct {
	seg  *segment.SegmentView
	wait <-chan struct{}
}

// pendingAssignmentsLocked takes a finite cut. A flush that starts later cannot
// contribute to a DataVersion already allocated by DataCoord.
func (m *VChannelRecoveryModule) pendingAssignmentsLocked(required int64) ([]pendingPublication, error) {
	var pending []pendingPublication
	for _, s := range m.segments {
		wait, err := s.PublicationWait(required)
		if err != nil {
			return nil, err
		}
		if wait != nil {
			pending = append(pending, pendingPublication{seg: s, wait: wait})
		}
	}
	return pending, nil
}

// newAssignmentCheck belongs to one QueryView registration. Both scheduler
// tasks may poll it. A new writer lifetime takes its own cut.
func (q *ReplicaQueries) newAssignmentCheck(meta *viewpb.QueryViewMeta) func(context.Context) error {
	vc, required := meta.Vchannel, meta.RequiredStreamingVersion
	if required == 0 {
		return nil
	}
	var owner context.Context
	var pending []pendingPublication
	return func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.recovery == nil {
			owner, pending = nil, nil
			return nil // RO receives Preparing after writer confirmation.
		}
		m := q.recovery.Module(vc)
		if m == nil {
			return nil // Admission handles a retired shard.
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if required <= m.confirmedQueryStreamingVersion {
			pending = nil
			return nil
		}
		if owner != q.writerContext {
			var err error
			pending, err = m.pendingAssignmentsLocked(required)
			if err != nil {
				return err
			}
			owner = q.writerContext
		}
		for _, p := range pending {
			select {
			case <-p.wait:
				if _, err := p.seg.PublicationWait(required); err != nil {
					return err
				}
			default:
				return nodescheduler.ErrDelay
			}
		}
		pending = nil
		m.confirmedQueryStreamingVersion = required
		return nil
	}
}

// WaitForAssignments takes a finite cut of this writer's outstanding commits.
// DataCoord allocated the target before the command arrived. Every local commit
// that could have produced it has therefore already started or been recovered.
func (q *ReplicaQueries) WaitForAssignments(ctx context.Context, vc string, required int64) error {
	if required == 0 {
		return nil
	}
	q.mu.Lock()
	recovery, owner := q.recovery, q.writerContext
	q.mu.Unlock()
	if recovery == nil {
		return nil
	} // RO receives Preparing after writer confirmation.
	m := recovery.Module(vc)
	if m == nil {
		return nil
	} // Admission handles a retired shard.
	m.mu.Lock()
	if required <= m.confirmedQueryStreamingVersion {
		m.mu.Unlock()
		return nil
	}
	pending, err := m.pendingAssignmentsLocked(required)
	m.mu.Unlock()
	if err != nil {
		return err
	}
	for _, p := range pending {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-owner.Done():
			return owner.Err()
		case <-p.wait:
			if _, err := p.seg.PublicationWait(required); err != nil {
				return err
			}
		}
	}
	m.mu.Lock()
	m.confirmedQueryStreamingVersion = max(m.confirmedQueryStreamingVersion, required)
	m.mu.Unlock()
	return nil
}

// Route by header while holding the event lock. Growing and IDF readers
// select rows from the retained outer message when they consume the snapshot.
func forEachInsertAssignment(msg message.ImmutableMessage, visit func(segmentID int64)) error {
	visitMessage := func(inner message.ImmutableMessage) error {
		_, assignments, ok := messageutil.AsInsertRowsReader(inner)
		if !ok {
			return nil
		}
		for _, assignment := range assignments {
			visit(assignment.GetSegmentAssignment().GetSegmentId())
		}
		return nil
	}
	if msg.MessageType() != message.MessageTypeTxn {
		return visitMessage(msg)
	}
	txn := message.AsImmutableTxnMessage(msg)
	if txn == nil {
		return merr.WrapErrServiceInternalMsg("invalid txn WAL message")
	}
	return txn.RangeOver(visitMessage)
}

// Keep message types handled here in sync with replica.classifyMessage.
// Loaded-shard readSchema and IDF hits skip this catalog replay. They rely on
// the active runtime's latestDataVersion floor, CheckWriteSchemaVersion,
// and Coordinator teardown on DropLoadConfig.
//
// A nil segment map requests only schema history. Replay the same lifecycle
// and schema DDL and enforce the same admission floor as a full capture.
func buildReplicaView(_ context.Context, meta *viewpb.QueryViewMeta, vc *VChannelView, segments map[int64]*streamingpb.SegmentAssignmentMeta, tail []message.ImmutableMessage, through uint64) (walview.VChannelWALView, error) {
	var empty walview.VChannelWALView
	version := qviews.FromProtoDataVersion(meta.Version.DataVersion)
	inserts := make(map[int64][]message.ImmutableMessage)
	for _, msg := range tail {
		if msg.VChannel() != meta.Vchannel {
			continue
		}
		switch msg.MessageType() {
		case message.MessageTypePrepareShardSplit, message.MessageTypeSwitchShardSplit, message.MessageTypeRetireSplitSource:
			control := splitstate.Immutable(msg)
			if vc == nil && msg.MessageType() == message.MessageTypePrepareShardSplit && msg.VChannel() != control.GetSourceVchannel() {
				vc = NewVChannelViewFromCreateCollectionMessage(splitstate.TargetGenesis(msg))
			}
			if vc != nil {
				vc.observeSplit(msg, control)
			}
		case message.MessageTypeRestoreSnapshot:
			msg = messageutil.RestoreCollectionMessage(msg)
			if msg == nil {
				continue // Restore into an existing collection.
			}
			fallthrough
		case message.MessageTypeCreateCollection:
			create := message.MustAsImmutableCreateCollectionMessageV1(msg)
			if vc == nil {
				vc = NewVChannelViewFromCreateCollectionMessage(create)
			} else if next, _ := vc.ObserveCreateCollectionMessageV1(create); next != nil {
				vc = next
			}
		case message.MessageTypeAlterCollection:
			if vc != nil {
				vc.ObserveAlterCollectionMessageV2(message.MustAsImmutableAlterCollectionMessageV2(msg))
			}
		case message.MessageTypeSchemaChange:
			if vc != nil {
				vc.ObserveSchemaChangeMessageV2(message.MustAsImmutableSchemaChangeMessageV2(msg))
			}
		case message.MessageTypeDropCollection:
			if vc != nil {
				vc.ObserveDropCollectionMessageV1(message.MustAsImmutableDropCollectionMessageV1(msg))
			}
		case message.MessageTypeCreatePartition:
			if vc != nil {
				vc.ObserveCreatePartitionMessageV1(message.MustAsImmutableCreatePartitionMessageV1(msg))
			}
		case message.MessageTypeDropPartition:
			if vc != nil {
				vc.ObserveDropPartitionMessageV1(message.MustAsImmutableDropPartitionMessageV1(msg))
			}
		case message.MessageTypeCreateSegment:
			if segments == nil {
				continue
			}
			create := message.MustAsImmutableCreateSegmentMessageV2(msg)
			if id := create.Header().GetSegmentId(); segments[id] == nil {
				segments[id] = segment.NewSegmentAssignmentMetaFromCreateSegmentMessage(create)
			}
		case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeTxn:
			if segments == nil {
				continue
			}
			tick := msg.TimeTick() // All transaction bodies become visible at commit.
			seen := make(map[int64]bool)
			err := forEachInsertAssignment(msg, func(id int64) {
				if s := segments[id]; s != nil && tick > s.CheckpointTimeTick && !seen[id] {
					inserts[id] = append(inserts[id], msg)
					seen[id] = true
				}
			})
			if err != nil {
				return empty, err
			}
		}
	}
	if vc == nil || !vc.IsActive() || !version.GTE(vc.SegmentDataVersionSummary()) {
		return empty, merr.WrapErrServiceNotReadyMsg("query replica vchannel %s is unavailable at requested version", meta.Vchannel)
	}
	schema, err := vc.GetSchemaVersion(meta.CollectionId, meta.SchemaVersion)
	if err != nil {
		return empty, err
	}
	state, ok := vc.WritePathRecoveryState()
	if !ok {
		return empty, merr.WrapErrServiceNotReadyMsg("missing replica schema for %s", meta.Vchannel)
	}
	if segments == nil {
		return walview.VChannelWALView{VChannel: meta.Vchannel, CollectionID: meta.CollectionId, LoadInfoVersion: meta.LoadInfoVersion, Schema: schema.Schema}, nil
	}
	snapshot := walview.VisibleSegmentSnapshot{VChannel: meta.Vchannel, CollectionID: meta.CollectionId, DataVersion: version, BaseGrowingTimeTick: through}
	partitions := typeutil.NewSet(state.PartitionIDs...)
	for _, s := range segments {
		if !partitions.Contain(s.PartitionId) {
			continue
		}
		fromSplitSource := s.GetSplitTargetVchannel() != ""
		if s.SealedAtDataVersion != nil && !qviews.FromProtoDataVersion(s.SealedAtDataVersion).GT(version) {
			snapshot.FlushedSegments = append(snapshot.FlushedSegments, walview.FlushedSegment{SegmentID: s.SegmentId, PartitionID: s.PartitionId, FlushTimeTick: s.CheckpointTimeTick, SealedAtDataVersion: qviews.FromProtoDataVersion(s.SealedAtDataVersion), FromSplitSource: fromSplitSource})
			continue
		}
		if s.State == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED && s.SealedAtDataVersion == nil {
			continue
		}
		snapshot.Segments = append(snapshot.Segments, walview.VisibleSegment{SegmentID: s.SegmentId, PartitionID: s.PartitionId, Schema: vc.restoreSegmentSchema(s.PartitionId, s.GetStat().GetCreateSegmentTimeTick(), s.SchemaVersion), Assignment: s, SealedAtDataVersion: s.SealedAtDataVersion, FromSplitSource: fromSplitSource, Data: walview.SegmentSnapshotData{PersistedStorage: s.PersistedStorage, InsertMessages: inserts[s.SegmentId]}})
	}
	after := max(deleteReplayStartAfter(snapshot), meta.TransformStartAfterTimetick)
	if len(snapshot.Segments) == 0 {
		after = through
	}
	return walview.VChannelWALView{VChannel: meta.Vchannel, CollectionID: meta.CollectionId, BaseGrowingTimeTick: through, BaseTransformTimeTick: through, LoadInfoVersion: meta.LoadInfoVersion, Schema: schema.Schema, WriteSchema: state.Schema, SegmentSnapshot: snapshot, DeleteReplayStartAfterTimeTick: after}, nil
}
