package transformlogbuffer

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type Buffer struct {
	closeOnce sync.Once
	unwatch   func()
	streamMu  sync.Mutex
	streams   wal.TransformLogStreamManager

	mu                sync.Mutex
	streamsByPChannel map[string]*streamState
	channels          map[string]*vchannelBuffer

	drainMu          sync.Mutex
	drainReady       *sync.Cond
	drainTasks       []*registration
	drainWorkers     int
	drainConcurrency int
	drainClosed      bool
	drainWG          sync.WaitGroup
}

func New(streams wal.TransformLogStreamManager, drainConcurrency int) *Buffer {
	if drainConcurrency <= 0 {
		panic("query view transform log drain concurrency must be positive")
	}
	b := &Buffer{
		streams:           streams,
		streamsByPChannel: make(map[string]*streamState),
		channels:          make(map[string]*vchannelBuffer),
	}
	b.drainReady = sync.NewCond(&b.drainMu)
	b.drainMu.Lock()
	b.resizeDrainLocked(drainConcurrency)
	b.drainMu.Unlock()
	return b
}

// NewConfigured creates the node-wide catchup pool, watching config until the
// owning QueryNode context ends. Cancellation retires workers after their page.
func NewConfigured(ctx context.Context, streams wal.TransformLogStreamManager) *Buffer {
	params := paramtable.Get()
	b := New(streams, params.QueryNodeCfg.QueryViewTransformLogDrainConcurrency.GetAsInt())
	refresh := func(*config.Event) {
		b.drainMu.Lock()
		defer b.drainMu.Unlock()
		if !b.drainClosed {
			b.resizeDrainLocked(params.QueryNodeCfg.QueryViewTransformLogDrainConcurrency.GetAsInt())
		}
	}
	watcher := config.NewHandler(fmt.Sprintf("query-transform-drain-%p", b), refresh)
	params.Watch(params.QueryNodeCfg.QueryViewTransformLogDrainConcurrency.Key, watcher)
	refresh(nil)
	b.unwatch = func() {
		params.Unwatch(params.QueryNodeCfg.QueryViewTransformLogDrainConcurrency.Key, watcher)
	}
	context.AfterFunc(ctx, b.Close)
	return b
}

func (b *Buffer) resizeDrainLocked(concurrency int) {
	b.drainConcurrency = concurrency
	for b.drainWorkers < concurrency {
		b.drainWorkers++
		b.drainWG.Add(1)
		go b.drainWorker()
	}
	b.drainReady.Broadcast()
}

// Close retires the pool and its config watcher. The owner must first release
// all view guards and segment registrations, which stop transport and application.
func (b *Buffer) Close() {
	b.closeOnce.Do(func() {
		if b.unwatch != nil {
			b.unwatch()
		}
		b.closeDrain()
	})
}

func (b *Buffer) closeDrain() {
	b.drainMu.Lock()
	b.drainClosed = true
	b.drainTasks = nil
	b.drainReady.Broadcast()
	b.drainMu.Unlock()
	b.drainWG.Wait()
}

// Bind records a range reference without dialing a new stream; if an active
// Stage-2 subscription must rewind for an earlier cursor, it triggers an
// asynchronous resubscribe on the already-acquired target stream.
func (b *Buffer) Bind(view *qviews.QueryViewAtQueryNode) (qnview.TransformLogGuard, error) {
	if view == nil {
		return nil, wal.ErrTransformLogInvalidReadOption
	}
	meta := view.IntoProto().GetMeta()
	channel, start := meta.GetVchannel(), meta.GetTransformStartAfterTimetick()
	if channel == "" {
		return nil, wal.ErrTransformLogInvalidReadOption
	}
	ss := meta.GetSplitSource()
	parentVC, switchTick := ss.GetParentVchannel(), ss.GetSwitchTimetick()
	var cleanup func()
	b.mu.Lock()
	buf := b.channels[channel]
	if buf == nil {
		buf = newVChannelBuffer(b, funcutil.ToPhysicalChannel(channel), channel, start)
		if parentVC != "" {
			buf.initSplitSource(parentVC, switchTick, start)
		}
		b.channels[channel] = buf
	}
	if err := buf.acquireLocked(start); err != nil {
		b.mu.Unlock()
		return nil, err
	}
	var targetStream wal.TransformLogStream
	if state := b.streamsByPChannel[buf.pchannel]; state != nil {
		if _, ok := state.refs[buf]; ok {
			targetStream = state.stream
		}
	}
	cleanup = buf.configureSplitSourceLocked(parentVC, switchTick, start, targetStream)
	b.mu.Unlock()
	if cleanup != nil {
		cleanup()
	}
	return &guard{buffer: buf, startFrom: start, postDrain: parentVC == ""}, nil
}

func (b *Buffer) Acquire(ctx context.Context, view *qviews.QueryViewAtQueryNode) (qnview.TransformLogGuard, error) {
	g, err := b.Bind(view)
	if err != nil {
		return nil, err
	}
	if _, err := g.Prepare(ctx); err != nil {
		g.Release()
		return nil, err
	}
	return g, nil
}

func (b *Buffer) RegisterSegment(ctx context.Context, vchannel string, segment qnview.TransformSegment) (qnview.TransformRegistration, error) {
	if segment == nil || vchannel == "" {
		return nil, wal.ErrTransformLogInvalidReadOption
	}
	b.mu.Lock()
	buf := b.channels[vchannel]
	b.mu.Unlock()
	if buf == nil {
		return nil, merr.WrapErrServiceInternalMsg("transform log buffer for vchannel %q is not acquired", vchannel)
	}
	return buf.registerSegment(ctx, segment)
}

// scheduleDrainLocked coalesces runnable registrations. Caller holds the
// VChannel lock; a worker never holds drainMu while acquiring that lock.
// The queue contains at most one task per registration and never blocks dispatch.
func (b *vchannelBuffer) scheduleDrainLocked(reg *registration) {
	if reg.scheduled || b.pending[reg] != reg || b.err != nil || (reg.inSource && b.sourceErr != nil) || reg.ctx.Err() != nil {
		return
	}
	reg.scheduled = true
	owner := b.owner
	owner.drainMu.Lock()
	if owner.drainClosed {
		reg.scheduled = false
		owner.drainMu.Unlock()
		return
	}
	owner.drainTasks = append(owner.drainTasks, reg)
	owner.drainReady.Signal()
	owner.drainMu.Unlock()
}

func (b *Buffer) drainWorker() {
	defer b.drainWG.Done()
	for {
		b.drainMu.Lock()
		for len(b.drainTasks) == 0 && !b.drainClosed && b.drainWorkers <= b.drainConcurrency {
			b.drainReady.Wait()
		}
		if b.drainClosed || b.drainWorkers > b.drainConcurrency {
			b.drainWorkers--
			b.drainMu.Unlock()
			return
		}
		reg := b.drainTasks[0]
		b.drainTasks[0] = nil
		b.drainTasks = b.drainTasks[1:]
		b.drainMu.Unlock()
		more, done, drainCleanup, err := reg.buffer.drainRegistration(reg.ctx, reg)
		var finishCleanup func()
		reg.buffer.mu.Lock()
		// A parked pass already cleared its bit under the producer lock. An
		// arrival may now have scheduled a successor; do not clear that bit.
		if more || done || err != nil {
			reg.scheduled = false
		}
		if err != nil {
			delete(reg.buffer.pending, reg)
			reg.buffer.trimLocked()
			finishCleanup = chainCleanups(drainCleanup, reg.buffer.maybeFinishAndClearSplitSourceLocked())
		} else if more {
			finishCleanup = drainCleanup
			reg.buffer.scheduleDrainLocked(reg)
		} else if done {
			finishCleanup = chainCleanups(drainCleanup, reg.buffer.maybeFinishAndClearSplitSourceLocked())
		} else {
			finishCleanup = drainCleanup
		}
		reg.buffer.mu.Unlock()
		if finishCleanup != nil {
			finishCleanup()
		}
		if err != nil || done {
			reg.finish(err)
		}
	}
}

func (b *Buffer) getOrCreateStreamLocked(ctx context.Context, pchannel string) (*streamState, error) {
	if state := b.streamsByPChannel[pchannel]; state != nil {
		select {
		case <-state.stream.Done():
			if len(state.refs) == 0 {
				delete(b.streamsByPChannel, pchannel)
				b.mu.Unlock()
				_ = state.stream.Close()
				b.mu.Lock()
			} else {
				return state, nil
			}
		default:
			return state, nil
		}
	}
	if b.streams == nil {
		return nil, wal.ErrTransformLogInvalidReadOption
	}
	b.mu.Unlock()
	stream, err := b.streams.AcquireStream(ctx, pchannel)
	b.mu.Lock()
	if err != nil {
		return nil, err
	}
	mlog.Debug(ctx, "querynode transform log buffer acquired pchannel stream",
		mlog.FieldPChannel(pchannel),
	)
	state := &streamState{
		pchannel: pchannel,
		stream:   stream,
		refs:     make(map[*vchannelBuffer]struct{}),
	}
	b.streamsByPChannel[pchannel] = state
	return state, nil
}

func (b *Buffer) detachStreamRefLocked(pchannel string, buf *vchannelBuffer) wal.TransformLogStream {
	if pchannel == "" {
		return nil
	}
	if state := b.streamsByPChannel[pchannel]; state != nil {
		delete(state.refs, buf)
		if len(state.refs) == 0 {
			delete(b.streamsByPChannel, pchannel)
			return state.stream
		}
	}
	return nil
}

func (b *Buffer) removeLocked(vchannel string, buf *vchannelBuffer) []wal.TransformLogStream {
	if b.channels[vchannel] == buf {
		delete(b.channels, vchannel)
	}
	var toClose []wal.TransformLogStream
	if s := b.detachStreamRefLocked(buf.pchannel, buf); s != nil {
		toClose = append(toClose, s)
	}
	if buf.sourcePChannel != "" && buf.sourcePChannel != buf.pchannel {
		if s := b.detachStreamRefLocked(buf.sourcePChannel, buf); s != nil {
			toClose = append(toClose, s)
		}
	}
	return toClose
}

type streamState struct {
	pchannel string
	stream   wal.TransformLogStream
	refs     map[*vchannelBuffer]struct{}
}

type bufEventHandler struct {
	buffer *vchannelBuffer
	stream wal.TransformLogStream
	source bool
	gen    uint64
}

func (h bufEventHandler) Handle(event wal.TransformLogStreamEvent) {
	if event.Entry != nil {
		mlog.Debug(context.TODO(), "querynode transform log buffer received entry",
			mlog.FieldPChannel(h.buffer.pchannel),
			mlog.FieldVChannel(h.buffer.vchannel),
			mlog.Int64("subscriptionID", event.SubscriptionID),
			mlog.Uint64("timeTick", event.Entry.GetTimeTick()),
		)
		if h.source {
			h.buffer.onSourceEntry(event.Entry)
		} else {
			h.buffer.onStreamEntry(h.gen, event.Entry)
		}
	}
	if event.SyncUp != nil {
		mlog.Debug(context.TODO(), "querynode transform log buffer received sync-up",
			mlog.FieldPChannel(h.buffer.pchannel),
			mlog.FieldVChannel(h.buffer.vchannel),
			mlog.Int64("subscriptionID", event.SubscriptionID),
			mlog.Uint64("timeTick", event.SyncUp.TimeTick),
		)
		if h.source {
			h.buffer.onSourceSyncUp(event.SyncUp.TimeTick)
		} else {
			h.buffer.onStreamSyncUp(h.gen, event.SyncUp.TimeTick)
		}
	}
}

func (h bufEventHandler) Close() {
	// Once stage-1 split source replay finishes cleanly, tearing down the source
	// subscription/stream must not poison the healthy target buffer.
	if h.source {
		if err := h.stream.Error(); err != nil {
			h.buffer.failSource(err)
		}
		return
	}
	// Logical termination publishes its error before closing handlers. Physical
	// reconnects preserve this handler; canceling one subscription does not set
	// a stream error.
	if err := h.stream.Error(); err != nil {
		h.buffer.fail(err)
	}
}

type guard struct {
	once      sync.Once
	buffer    *vchannelBuffer
	startFrom uint64
	postDrain bool
}

func (g *guard) acquireStream(ctx context.Context, pchannel string) (*streamState, error) {
	b := g.buffer.owner
	b.streamMu.Lock()
	b.mu.Lock()
	stream, err := b.getOrCreateStreamLocked(ctx, pchannel)
	if err == nil {
		stream.refs[g.buffer] = struct{}{}
	}
	b.mu.Unlock()
	b.streamMu.Unlock()
	return stream, err
}

func (g *guard) Prepare(ctx context.Context) (bool, error) {
	buf := g.buffer
	buf.mu.Lock()
	sourceVC := buf.sourceVChannel
	sourcePC := buf.sourcePChannel
	sourceDone := buf.sourceDone
	bufErr := buf.err
	if !g.postDrain && bufErr == nil && buf.sourceErr != nil {
		bufErr = buf.sourceErr
	}
	buf.mu.Unlock()
	if bufErr != nil {
		return false, bufErr
	}

	// Stage 1: while SplitSource is active and not yet past switchTick, subscribe
	// to parent source S's TransformLog. A post-drain view (SplitSource == nil)
	// skips Stage 1 completely even while a prewarm guard remains retained.
	if !g.postDrain && sourceVC != "" && !sourceDone {
		sourceStream, err := g.acquireStream(ctx, sourcePC)
		if err != nil {
			return true, err
		}
		// Re-check sourceDone after acquiring sourceStream: if another goroutine
		// already finished stage 1 while we dialed sourcePC, detach immediately.
		buf.mu.Lock()
		alreadyDone := buf.sourceDone
		samePC := sourcePC == buf.pchannel
		switchTick := buf.switchTimeTick
		bufErr = buf.err
		if bufErr == nil {
			bufErr = buf.sourceErr
		}
		buf.mu.Unlock()
		if alreadyDone {
			if !samePC && sourcePC != "" {
				buf.owner.mu.Lock()
				toClose := buf.owner.detachStreamRefLocked(sourcePC, buf)
				buf.owner.mu.Unlock()
				if toClose != nil {
					_ = toClose.Close()
				}
			}
			if bufErr != nil {
				return false, bufErr
			}
			if switchTick == 0 {
				return true, nil
			}
		} else {
			if streamErr := sourceStream.stream.Error(); streamErr != nil {
				buf.mu.Lock()
				done := buf.sourceDone
				buf.mu.Unlock()
				if !done {
					buf.failSource(streamErr)
					return false, streamErr
				}
			} else {
				err = buf.ensureSourceSubscribed(ctx, sourceStream.stream)
				if terminalErr := sourceStream.stream.Error(); terminalErr != nil {
					buf.mu.Lock()
					done := buf.sourceDone
					buf.mu.Unlock()
					if !done {
						buf.failSource(terminalErr)
					}
				}
				buf.mu.Lock()
				termErr := buf.err
				if termErr == nil {
					termErr = buf.sourceErr
				}
				if termErr != nil {
					err = termErr
				}
				retryable := termErr == nil
				// Re-check current switch mode in case cutover arrived during subscribe.
				switchTick = buf.switchTimeTick
				sourceDone = buf.sourceDone
				sourceDoneCh := buf.sourceDoneCh
				buf.mu.Unlock()
				if err != nil {
					return retryable, err
				}
				// Standby prewarm (switchTick == 0): stay live on source S until cutover.
				if switchTick == 0 {
					return true, nil
				}
				if !sourceDone {
					// Post-cutover draining: wait for source S to reach switchTick before
					// transitioning the tail subscription to target T_i.
					select {
					case <-sourceDoneCh:
					case <-ctx.Done():
						return true, ctx.Err()
					}
					buf.mu.Lock()
					bufErr = buf.err
					if bufErr == nil {
						bufErr = buf.sourceErr
					}
					buf.mu.Unlock()
					if bufErr != nil {
						return false, bufErr
					}
				}
			}
		}
	}

	// Stage 2 (or normal non-split view): subscribe to target T_i's TransformLog.
	stream, err := g.acquireStream(ctx, buf.pchannel)
	if err != nil {
		return true, err
	}
	// A later reference must observe terminal failure even without a subscription.
	if err := stream.stream.Error(); err != nil {
		buf.fail(err)
		return false, err
	}
	err = buf.ensureSubscribed(ctx, stream.stream)
	// An already terminated stream can reject Subscribe without creating a
	// subscription or invoking its handler Close callback.
	if terminalErr := stream.stream.Error(); terminalErr != nil {
		buf.fail(terminalErr)
	}
	buf.mu.Lock()
	if buf.err != nil {
		err = buf.err
	}
	retryable := buf.err == nil
	buf.mu.Unlock()
	return retryable, err
}

func (g *guard) Release() {
	g.once.Do(func() {
		g.buffer.releaseGuard(g.startFrom)
	})
}

func (g *guard) WaitTransformVisible(ctx context.Context, timetick uint64) error {
	if !g.postDrain {
		if gapVis := g.buffer.gapVisibility.Load(); gapVis != nil && timetick > 0 && gapVis.Current() < timetick {
			if _, err := gapVis.Wait(ctx, timetick); err != nil {
				if gapVis.Current() < timetick {
					return err
				}
			}
		}
	}
	return g.buffer.waitTransformVisible(ctx, timetick)
}

type vchannelBuffer struct {
	owner         *Buffer
	pchannel      string
	vchannel      string
	sub           wal.TransformLogSubscription
	subStartAfter uint64
	subGen        uint64

	subscribeAttempt *subscribeAttempt
	stage2GapUntil   uint64
	stage2ReplayedTo uint64
	gapVisibility    atomic.Pointer[syncutil.WatermarkNotifier]

	// SplitSource stage-1 state (parent source S -> target T_i handoff).
	// Stage-1 (P_source) and Stage-2 (P_target) slices/frontiers stay separated
	// so two PChannel clock domains are never interleaved in a single slice.
	sourceVChannel   string
	sourcePChannel   string
	switchTimeTick   uint64
	postDrainStart   uint64
	switchTickAtomic atomic.Uint64
	postDrainAtomic  atomic.Uint64
	sourceEntries    []*streamingpb.TransformLogEntry
	sourceReached    uint64
	sourceSyncUp     bool
	sourceErr        error
	sourceLive       map[*registration]*registration
	sourceDone       bool
	sourceDoneCh     chan struct{}
	sourceSub        wal.TransformLogSubscription
	sourceAttempt    *subscribeAttempt

	mu              sync.Mutex
	retentionStart  atomic.Uint64
	visibleTimeTick atomic.Uint64
	visibility      syncutil.WatermarkNotifier
	guards          map[uint64]int
	entries         []*streamingpb.TransformLogEntry
	live            map[*registration]*registration
	pending         map[*registration]*registration
	syncUp          atomic.Bool
	err             error
}

func newVChannelBuffer(owner *Buffer, pchannel string, vchannel string, startFrom uint64) *vchannelBuffer {
	b := &vchannelBuffer{
		owner:        owner,
		pchannel:     pchannel,
		vchannel:     vchannel,
		sourceLive:   make(map[*registration]*registration),
		sourceDone:   true,
		sourceDoneCh: make(chan struct{}),
		guards:       make(map[uint64]int),
		live:         make(map[*registration]*registration),
		pending:      make(map[*registration]*registration),
	}
	close(b.sourceDoneCh)
	b.retentionStart.Store(startFrom)
	b.visibleTimeTick.Store(startFrom)
	b.visibility.Advance(startFrom)
	return b
}

func (b *vchannelBuffer) setSwitchTimeTickLocked(tick uint64) {
	b.switchTimeTick = tick
	b.switchTickAtomic.Store(tick)
}

func (b *vchannelBuffer) setPostDrainStartLocked(tick uint64) {
	b.postDrainStart = tick
	b.postDrainAtomic.Store(tick)
}

func (b *vchannelBuffer) trimSourceAfterLocked(maxInclusive uint64) {
	cut := sort.Search(len(b.sourceEntries), func(i int) bool {
		return b.sourceEntries[i].GetTimeTick() > maxInclusive
	})
	if cut < len(b.sourceEntries) {
		clear(b.sourceEntries[cut:])
		b.sourceEntries = b.sourceEntries[:cut]
	}
}

func (b *vchannelBuffer) initSplitSource(sourceVChannel string, switchTimeTick uint64, startFrom uint64) {
	b.sourceVChannel = sourceVChannel
	b.sourcePChannel = funcutil.ToPhysicalChannel(sourceVChannel)
	b.setSwitchTimeTickLocked(switchTimeTick)
	if switchTimeTick == 0 || startFrom < switchTimeTick {
		b.sourceDone = false
		b.sourceDoneCh = make(chan struct{})
	}
}

func chainCleanups(first, second func()) func() {
	if first == nil {
		return second
	}
	if second == nil {
		return first
	}
	return func() {
		first()
		second()
	}
}

func (b *vchannelBuffer) stage2StartAfterLocked() uint64 {
	startAfter := max(b.retentionStart.Load(), b.switchTimeTick)
	if b.switchTimeTick == 0 && b.postDrainStart > startAfter {
		startAfter = b.postDrainStart
	}
	return startAfter
}

func (b *vchannelBuffer) resubscribeStage2IfAheadLocked(neededStart, capped uint64, targetStream wal.TransformLogStream) func() {
	var oldSub wal.TransformLogSubscription
	var oldAttempt *subscribeAttempt
	var gapEnd uint64
	if b.sub != nil && b.subStartAfter > neededStart {
		gapEnd = b.subStartAfter
		oldSub = b.sub
		b.sub = nil
		b.subStartAfter = 0
	}
	if b.subscribeAttempt != nil && b.subscribeAttempt.startAfter > neededStart {
		if b.subscribeAttempt.startAfter > gapEnd {
			gapEnd = b.subscribeAttempt.startAfter
		}
		oldAttempt = b.subscribeAttempt
		oldAttempt.superseded = true
		b.subscribeAttempt = nil
	}
	if oldSub != nil || oldAttempt != nil {
		b.subGen++
		b.syncUp.Store(false)
		if gapEnd > b.stage2GapUntil {
			b.stage2GapUntil = gapEnd
		}
		b.stage2ReplayedTo = neededStart
		if gapVis := b.gapVisibility.Load(); gapVis == nil {
			b.gapVisibility.Store(syncutil.NewWatermarkNotifier(capped))
		} else {
			gapVis.Advance(capped)
		}
		var (
			newAttempt   *subscribeAttempt
			subscribeCtx context.Context
			gen          uint64
		)
		if targetStream != nil && b.err == nil && len(b.guards) > 0 {
			var cancel context.CancelFunc
			subscribeCtx, cancel = context.WithCancel(context.Background()) //nolint:gosec // canceled on attempt completion or final guard release
			gen = b.subGen
			newAttempt = &subscribeAttempt{startAfter: neededStart, done: make(chan struct{}), cancel: cancel}
			b.subscribeAttempt = newAttempt
		}
		return func() {
			if oldAttempt != nil {
				oldAttempt.cancel()
			}
			if oldSub != nil {
				_ = oldSub.Close()
			}
			if newAttempt != nil {
				go func() { //nolint:gosec // shared work must outlive individual request contexts
					if oldAttempt != nil {
						<-oldAttempt.done
					}
					b.subscribe(subscribeCtx, targetStream, newAttempt, neededStart, gen)
				}()
			}
		}
	}
	if gapVis := b.gapVisibility.Load(); gapVis != nil {
		gapVis.Advance(capped)
	}
	return nil
}

func (b *vchannelBuffer) hasSourcePendingLocked() bool {
	for _, reg := range b.pending {
		if reg.inSource {
			return true
		}
	}
	return false
}

func (b *vchannelBuffer) maybeClearSplitSourceLocked() {
	if b.sourceVChannel == "" || !b.sourceDone || b.stage2GapUntil > 0 || len(b.sourceLive) > 0 || b.hasSourcePendingLocked() {
		return
	}
	cutoff := b.switchTimeTick
	if cutoff == 0 {
		cutoff = b.postDrainStart
	}
	if cutoff == 0 || b.retentionStart.Load() < cutoff {
		return
	}
	b.sourceVChannel = ""
	b.setSwitchTimeTickLocked(0)
	b.setPostDrainStartLocked(0)
	b.sourceEntries = nil
	b.sourceReached = 0
	b.sourceSyncUp = false
	b.sourceErr = nil
}

func (b *vchannelBuffer) maybeFinishAndClearSplitSourceLocked() func() {
	var cleanup func()
	if !b.sourceDone {
		if b.switchTimeTick > 0 {
			if b.retentionStart.Load() >= b.switchTimeTick || b.sourceReached >= b.switchTimeTick {
				cleanup = b.finishSourceLocked()
			}
		} else if b.postDrainStart > 0 && b.retentionStart.Load() >= b.postDrainStart {
			cleanup = b.finishSourceLocked()
		}
	}
	b.maybeClearSplitSourceLocked()
	return cleanup
}

// configureSplitSourceLocked updates stage-1 split-source cutover state when a
// newer QueryView binds to the same vchannelBuffer. Caller holds b.owner.mu;
// any returned cleanup closure must run after releasing locks.
func (b *vchannelBuffer) configureSplitSourceLocked(parentVC string, switchTick, viewStart uint64, targetStream wal.TransformLogStream) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sourceVChannel == "" {
		return nil
	}
	if parentVC == "" {
		var stage2Cleanup func()
		// Pin postDrainStart to the earliest cursor still needed by any retained
		// post-drain view; later views (V4+) must never raise it above V3.start.
		if b.postDrainStart == 0 || viewStart < b.postDrainStart {
			b.setPostDrainStartLocked(viewStart)
			if b.switchTimeTick == 0 {
				b.trimSourceAfterLocked(b.postDrainStart)
				neededStart := b.stage2StartAfterLocked()
				stage2Cleanup = b.resubscribeStage2IfAheadLocked(neededStart, b.visibleTimeTick.Load(), targetStream)
			}
		}
		sourceCleanup := b.maybeFinishAndClearSplitSourceLocked()
		return chainCleanups(stage2Cleanup, sourceCleanup)
	}
	if switchTick > 0 && b.switchTimeTick == 0 {
		b.setSwitchTimeTickLocked(switchTick)
		b.trimSourceAfterLocked(switchTick)
		capped := min(b.sourceReached, switchTick)
		if b.retentionStart.Load() >= switchTick {
			capped = switchTick
		}
		if capped > b.visibleTimeTick.Load() {
			b.visibleTimeTick.Store(capped)
		}
		b.visibility.Advance(capped)

		neededStart := b.stage2StartAfterLocked()
		stage2Cleanup := b.resubscribeStage2IfAheadLocked(neededStart, capped, targetStream)
		sourceCleanup := b.maybeFinishAndClearSplitSourceLocked()
		return chainCleanups(stage2Cleanup, sourceCleanup)
	}
	return nil
}

// finishSourceLocked marks stage-1 source S replay complete, bridges any
// caught-up Stage-1 registrations when switchTimeTick > 0, and detaches its
// subscription so the caller can close it outside locks.
func (b *vchannelBuffer) finishSourceLocked() func() {
	if b.sourceDone {
		return nil
	}
	b.sourceDone = true
	close(b.sourceDoneCh)
	if b.sourceErr == nil && b.err == nil && b.switchTimeTick > 0 {
		b.sourceSyncUp = true
		if gapVis := b.gapVisibility.Load(); gapVis != nil {
			if b.stage2GapUntil == 0 {
				gapVis.Advance(max(b.switchTimeTick, b.visibleTimeTick.Load()))
			} else {
				gapVis.Advance(max(b.switchTimeTick, b.stage2ReplayedTo))
			}
		}
		var lastSourceTick uint64
		if len(b.sourceEntries) > 0 {
			lastSourceTick = b.sourceEntries[len(b.sourceEntries)-1].GetTimeTick()
		}
		for _, reg := range b.sourceLive {
			delete(b.sourceLive, reg)
			if reg.drainedTo.Load() >= lastSourceTick && len(b.entries) == 0 && b.stage2GapUntil == 0 {
				reg.setInSource(false)
				reg.publishProgress(b.switchTimeTick)
				b.live[reg] = reg
			} else {
				if reg.drainedTo.Load() >= lastSourceTick {
					reg.setInSource(false)
					reg.publishProgress(b.switchTimeTick)
				}
				b.pending[reg] = reg
				b.scheduleDrainLocked(reg)
			}
		}
		for _, reg := range b.pending {
			if reg.inSource {
				b.scheduleDrainLocked(reg)
			}
		}
	}
	sub := b.sourceSub
	b.sourceSub = nil
	attempt := b.sourceAttempt
	sourcePC := b.sourcePChannel
	samePC := sourcePC == b.pchannel
	b.maybeClearSplitSourceLocked()
	return func() {
		if attempt != nil {
			attempt.cancel()
		}
		if sub != nil {
			_ = sub.Close()
		}
		if !samePC && sourcePC != "" {
			b.owner.mu.Lock()
			stream := b.owner.detachStreamRefLocked(sourcePC, b)
			b.owner.mu.Unlock()
			if stream != nil {
				_ = stream.Close()
			}
		}
	}
}

func (b *vchannelBuffer) ensureSourceSubscribed(ctx context.Context, stream wal.TransformLogStream) error {
	b.mu.Lock()
	if b.sourceSub != nil || b.sourceDone {
		b.mu.Unlock()
		return nil
	}
	if b.err != nil {
		err := b.err
		b.mu.Unlock()
		return err
	}
	if b.sourceErr != nil {
		err := b.sourceErr
		b.mu.Unlock()
		return err
	}
	if b.sourceAttempt != nil {
		attempt := b.sourceAttempt
		b.mu.Unlock()
		return b.waitSubscribe(ctx, attempt)
	}
	subscribeCtx, cancel := context.WithCancel(context.WithoutCancel(ctx)) //nolint:gosec // canceled on attempt completion or final guard release
	attempt := &subscribeAttempt{done: make(chan struct{}), cancel: cancel}
	b.sourceAttempt = attempt
	startAfter := b.retentionStart.Load()
	sourceVC := b.sourceVChannel
	b.mu.Unlock()
	go b.subscribeSource(subscribeCtx, stream, attempt, sourceVC, startAfter) //nolint:gosec // shared work must outlive individual request contexts
	return b.waitSubscribe(ctx, attempt)
}

func (b *vchannelBuffer) subscribeSource(ctx context.Context, stream wal.TransformLogStream, attempt *subscribeAttempt, sourceVC string, startAfter uint64) {
	defer attempt.cancel()
	sub, err := stream.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel:           sourceVC,
		StartAfterTimeTick: startAfter,
		Handler:            bufEventHandler{buffer: b, stream: stream, source: true},
	})
	b.mu.Lock()
	alreadyDone := b.sourceDone
	b.mu.Unlock()
	if !alreadyDone {
		if streamErr := stream.Error(); streamErr != nil {
			b.failSource(streamErr)
			if err != nil {
				err = streamErr
			}
		}
		if err != nil && isUnrecoverableSubscribeError(err) {
			b.failSource(err)
		}
	}
	if err != nil {
		b.mu.Lock()
		if b.sourceDone && b.sourceErr == nil && b.err == nil && len(b.guards) > 0 {
			err = nil
		}
		b.completeSourceSubscribeLocked(attempt, err)
		b.mu.Unlock()
		return
	}

	closeSub := false
	b.mu.Lock()
	err = b.err
	if err == nil {
		err = b.sourceErr
	}
	if len(b.guards) == 0 {
		err = context.Canceled
	}
	if err != nil || b.sourceDone {
		closeSub = true
		b.completeSourceSubscribeLocked(attempt, err)
	} else {
		b.sourceSub = sub
		b.completeSourceSubscribeLocked(attempt, nil)
	}
	b.mu.Unlock()
	if closeSub {
		_ = sub.Close()
	}
}

func (b *vchannelBuffer) completeSourceSubscribeLocked(attempt *subscribeAttempt, err error) {
	if b.sourceAttempt == attempt {
		attempt.err = err
		b.sourceAttempt = nil
		close(attempt.done)
	}
}

func (b *vchannelBuffer) sourceFrontierLocked(limit int) uint64 {
	if b.switchTimeTick > 0 {
		if b.sourceDone {
			return b.switchTimeTick
		}
		return min(b.sourceReached, b.switchTimeTick)
	}
	frontier := b.retentionStart.Load()
	if limit > 0 {
		frontier = max(frontier, b.sourceEntries[limit-1].GetTimeTick())
	}
	return frontier
}

func (b *vchannelBuffer) onSourceEntry(entry *streamingpb.TransformLogEntry) {
	ts := entry.GetTimeTick()
	b.mu.Lock()
	if b.sourceDone || b.sourceErr != nil || b.err != nil {
		b.mu.Unlock()
		return
	}
	if ts > b.sourceReached {
		b.sourceReached = ts
	}
	switchTick := b.switchTimeTick
	if switchTick > 0 && ts > switchTick {
		if switchTick > b.visibleTimeTick.Load() {
			b.visibleTimeTick.Store(switchTick)
		}
		b.visibility.Advance(switchTick)
		if gapVis := b.gapVisibility.Load(); gapVis != nil {
			gapVis.Advance(switchTick)
		}
		cleanup := b.finishSourceLocked()
		b.mu.Unlock()
		if cleanup != nil {
			go cleanup()
		}
		return
	}
	if switchTick == 0 && b.postDrainStart > 0 && ts > b.postDrainStart {
		b.mu.Unlock()
		return
	}
	if ts > b.retentionStart.Load() {
		b.sourceEntries = append(b.sourceEntries, entry)
	}
	applies := make([]*registration, 0, len(b.sourceLive))
	for _, reg := range b.sourceLive {
		applies = append(applies, reg)
	}
	b.mu.Unlock()

	for _, reg := range applies {
		mlog.Debug(context.TODO(), "querynode transform log buffer applies source entry to stage-1 live segment",
			mlog.FieldPChannel(b.sourcePChannel),
			mlog.FieldVChannel(b.vchannel),
			mlog.FieldSegmentID(reg.segment.ID()),
			mlog.Uint64("timeTick", ts),
		)
		if err := reg.apply(reg.ctx, entry); err != nil {
			b.removeRegistration(reg, true)
		}
	}

	b.mu.Lock()
	var cleanup func()
	if !b.sourceDone && b.sourceErr == nil && b.err == nil {
		if b.switchTimeTick > 0 {
			capped := min(ts, b.switchTimeTick)
			if capped > b.visibleTimeTick.Load() {
				b.visibleTimeTick.Store(capped)
			}
			b.visibility.Advance(capped)
			if gapVis := b.gapVisibility.Load(); gapVis != nil {
				gapVis.Advance(capped)
			}
		}
		for _, reg := range b.pending {
			if reg.inSource {
				b.scheduleDrainLocked(reg)
			}
		}
		if b.switchTimeTick > 0 && ts >= b.switchTimeTick {
			cleanup = b.finishSourceLocked()
		}
	}
	b.mu.Unlock()
	if cleanup != nil {
		go cleanup()
	}
}

func (b *vchannelBuffer) onSourceSyncUp(timeTick uint64) {
	b.mu.Lock()
	if b.sourceDone || b.sourceErr != nil || b.err != nil {
		b.mu.Unlock()
		return
	}
	if timeTick > b.sourceReached {
		b.sourceReached = timeTick
	}
	b.sourceSyncUp = true
	switchTick := b.switchTimeTick
	if switchTick == 0 {
		// During Prewarming (switchTimeTick == 0), keep P_source's SyncUp tick
		// isolated in sourceReached without touching Stage-2 visibleTimeTick/syncUp.
		frontier := b.sourceFrontierLocked(len(b.sourceEntries))
		for _, reg := range b.sourceLive {
			reg.publishProgress(frontier)
		}
		for _, reg := range b.pending {
			if reg.inSource {
				b.scheduleDrainLocked(reg)
			}
		}
		b.mu.Unlock()
		return
	}
	capped := min(timeTick, switchTick)
	if capped > b.visibleTimeTick.Load() {
		b.visibleTimeTick.Store(capped)
	}
	for _, reg := range b.sourceLive {
		reg.publishProgress(capped)
	}
	for _, reg := range b.pending {
		if reg.inSource {
			b.scheduleDrainLocked(reg)
		}
	}
	b.visibility.Advance(capped)
	if gapVis := b.gapVisibility.Load(); gapVis != nil {
		gapVis.Advance(capped)
	}
	var cleanup func()
	if timeTick >= switchTick {
		cleanup = b.finishSourceLocked()
	}
	b.mu.Unlock()
	if cleanup != nil {
		go cleanup()
	}
}

type subscribeAttempt struct {
	startAfter uint64
	superseded bool
	done       chan struct{}
	cancel     context.CancelFunc
	err        error
}

func (b *vchannelBuffer) ensureSubscribed(ctx context.Context, stream wal.TransformLogStream) error {
	for {
		b.mu.Lock()
		if b.sub != nil {
			b.mu.Unlock()
			return nil
		}
		if b.err != nil {
			err := b.err
			b.mu.Unlock()
			return err
		}
		if b.subscribeAttempt != nil {
			attempt := b.subscribeAttempt
			b.mu.Unlock()
			err := b.waitSubscribe(ctx, attempt)
			if err == nil && attempt.superseded {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				continue
			}
			return err
		}

		// The VChannel's references own this work; each caller only owns its wait.
		subscribeCtx, cancel := context.WithCancel(context.WithoutCancel(ctx)) //nolint:gosec // canceled on attempt completion or final guard release
		startAfter := b.stage2StartAfterLocked()
		gen := b.subGen
		attempt := &subscribeAttempt{startAfter: startAfter, done: make(chan struct{}), cancel: cancel}
		b.subscribeAttempt = attempt
		b.mu.Unlock()
		go b.subscribe(subscribeCtx, stream, attempt, startAfter, gen) //nolint:gosec // shared work must outlive individual request contexts
		err := b.waitSubscribe(ctx, attempt)
		if err == nil && attempt.superseded {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			continue
		}
		return err
	}
}

func (b *vchannelBuffer) waitSubscribe(ctx context.Context, attempt *subscribeAttempt) error {
	select {
	case <-attempt.done:
		return attempt.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *vchannelBuffer) subscribe(ctx context.Context, stream wal.TransformLogStream, attempt *subscribeAttempt, startAfter, gen uint64) {
	defer attempt.cancel()
	sub, err := stream.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel:           b.vchannel,
		StartAfterTimeTick: startAfter,
		Handler:            bufEventHandler{buffer: b, stream: stream, gen: gen},
	})
	if streamErr := stream.Error(); streamErr != nil {
		b.fail(streamErr)
		if err != nil {
			err = streamErr
		}
	}
	if err != nil {
		b.mu.Lock()
		superseded := attempt.superseded || gen != b.subGen
		b.mu.Unlock()
		if !superseded && isUnrecoverableSubscribeError(err) {
			b.fail(err)
		}
		b.mu.Lock()
		if (attempt.superseded || gen != b.subGen) && b.err == nil {
			attempt.superseded = true
			err = nil
		}
		b.completeSubscribeLocked(attempt, err)
		b.mu.Unlock()
		return
	}

	closeSub := false
	b.mu.Lock()
	err = b.err
	if len(b.guards) == 0 {
		// Subscribe can succeed concurrently with the final reference release.
		err = context.Canceled
	}
	if err != nil {
		closeSub = true
		b.completeSubscribeLocked(attempt, err)
	} else if attempt.superseded || gen != b.subGen {
		attempt.superseded = true
		closeSub = true
		b.completeSubscribeLocked(attempt, nil)
	} else {
		b.sub = sub
		b.subStartAfter = startAfter
		b.completeSubscribeLocked(attempt, nil)
	}
	b.mu.Unlock()
	if closeSub {
		_ = sub.Close()
		return
	}
	mlog.Debug(context.TODO(), "querynode transform log buffer subscribed vchannel",
		mlog.FieldPChannel(b.pchannel),
		mlog.FieldVChannel(b.vchannel),
		mlog.Uint64("startAfterTimeTick", startAfter),
		mlog.Int64("subscriptionID", sub.ID()),
	)
}

func (b *vchannelBuffer) completeSubscribeLocked(attempt *subscribeAttempt, err error) {
	attempt.err = err
	if b.subscribeAttempt == attempt {
		b.subscribeAttempt = nil
	}
	close(attempt.done)
}

func isUnrecoverableSubscribeError(err error) bool {
	return errors.Is(err, wal.ErrTransformLogInvalidReadOption) ||
		errors.Is(err, wal.ErrTransformLogVChannelUnavailable) ||
		errors.Is(err, wal.ErrTransformLogStartPointTruncated)
}

func (b *vchannelBuffer) acquireLocked(startFrom uint64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	if startFrom < b.retentionStart.Load() {
		return merr.WrapErrServiceInternalMsg("transform log buffer range starts from %d, cannot serve %d", b.retentionStart.Load(), startFrom)
	}
	b.guards[startFrom]++
	return nil
}

func (b *vchannelBuffer) shouldStartInSourceLocked(startFrom uint64) bool {
	if b.sourceVChannel == "" {
		return false
	}
	if b.switchTimeTick > 0 {
		return startFrom < b.switchTimeTick
	}
	if b.sourceDone && b.sourceErr == nil {
		return false
	}
	return b.postDrainStart == 0 || startFrom < b.postDrainStart
}

func (b *vchannelBuffer) registerSegment(ctx context.Context, segment qnview.TransformSegment) (qnview.TransformRegistration, error) {
	b.mu.Lock()
	if b.err != nil {
		b.mu.Unlock()
		return nil, b.err
	}
	startFrom := segment.TransformStartAfterTimeTick()
	if startFrom < b.retentionStart.Load() {
		b.mu.Unlock()
		return nil, merr.WrapErrServiceInternalMsg("transform log buffer range starts from %d, cannot serve segment %d from %d", b.retentionStart.Load(), segment.ID(), startFrom)
	}
	inSource := b.shouldStartInSourceLocked(startFrom)
	if inSource && b.sourceErr != nil {
		err := b.sourceErr
		b.mu.Unlock()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, err
	}
	reg := newRegistration(b, segment)
	reg.setInSource(inSource)
	b.pending[reg] = reg
	mlog.Debug(ctx, "querynode transform log buffer registered segment",
		mlog.FieldPChannel(b.pchannel),
		mlog.FieldVChannel(b.vchannel),
		mlog.FieldSegmentID(segment.ID()),
		mlog.Uint64("startAfterTimeTick", startFrom),
		mlog.Bool("inSource", inSource),
		mlog.Int("pendingSegments", len(b.pending)),
		mlog.Int("liveSegments", len(b.live)),
	)
	b.scheduleDrainLocked(reg)
	b.mu.Unlock()
	return reg, nil
}

// A pass applies a bounded page, then yields to other registrations. Waiting
// for transport coverage retains state, not a worker. Dispatch and the empty
// check/live attachment share b.mu, so no arriving entry can fall between them.
func (b *vchannelBuffer) drainRegistration(ctx context.Context, reg *registration) (more, done bool, finishCleanup func(), err error) {
	b.mu.Lock()
	if b.err != nil {
		err = b.err
	} else if reg.inSource && b.sourceErr != nil {
		err = b.sourceErr
	} else if b.pending[reg] != reg || ctx.Err() != nil {
		err = context.Canceled
	}
	if err != nil {
		b.mu.Unlock()
		return false, false, nil, err
	}
	if reg.inSource {
		sourceLimit := len(b.sourceEntries)
		if b.switchTimeTick > 0 {
			sourceLimit = sort.Search(len(b.sourceEntries), func(i int) bool {
				return b.sourceEntries[i].GetTimeTick() > b.switchTimeTick
			})
		} else if b.postDrainStart > 0 {
			sourceLimit = sort.Search(len(b.sourceEntries), func(i int) bool {
				return b.sourceEntries[i].GetTimeTick() > b.postDrainStart
			})
		}
		sourceFrontier := b.sourceFrontierLocked(sourceLimit)
		if b.switchTimeTick == 0 && b.sourceSyncUp {
			reg.setCatchupFrontier(sourceFrontier)
		}
		first := sort.Search(sourceLimit, func(i int) bool {
			return b.sourceEntries[i].GetTimeTick() > reg.drainedTo.Load()
		})
		end := min(first+256, sourceLimit)
		batch := append([]*streamingpb.TransformLogEntry(nil), b.sourceEntries[first:end]...)
		if len(batch) > 0 {
			frontier := sourceFrontier
			if end < sourceLimit {
				frontier = batch[len(batch)-1].GetTimeTick()
			}
			b.mu.Unlock()
			for _, entry := range batch {
				if err := reg.apply(ctx, entry); err != nil {
					return false, false, nil, err
				}
			}
			reg.publishProgress(frontier)
			return true, false, nil, nil
		}
		if b.switchTimeTick == 0 {
			if !b.sourceSyncUp {
				reg.scheduled = false
				b.mu.Unlock()
				return false, false, nil, nil
			}
			delete(b.pending, reg)
			b.sourceLive[reg] = reg
			b.trimLocked()
			finishCleanup = b.maybeFinishAndClearSplitSourceLocked()
			reg.publishProgress(sourceFrontier)
			b.mu.Unlock()
			return false, true, finishCleanup, nil
		}
		if !b.sourceDone {
			reg.scheduled = false
			b.mu.Unlock()
			return false, false, nil, nil
		}
		reg.setInSource(false)
		reg.publishProgress(b.switchTimeTick)
		b.trimLocked()
		b.maybeClearSplitSourceLocked()
	}
	if b.syncUp.Load() {
		reg.setCatchupFrontier(b.visibleTimeTick.Load())
	}
	drainLimit := len(b.entries)
	gapBounded := false
	if b.stage2GapUntil > 0 && reg.drainedTo.Load() < b.stage2GapUntil {
		gapBounded = true
		drainLimit = sort.Search(len(b.entries), func(i int) bool {
			return b.entries[i].GetTimeTick() > b.stage2GapUntil
		})
	}
	first := sort.Search(drainLimit, func(i int) bool {
		return b.entries[i].GetTimeTick() > reg.drainedTo.Load()
	})
	end := min(first+256, drainLimit)
	batch := append([]*streamingpb.TransformLogEntry(nil), b.entries[first:end]...)
	frontier := b.visibleTimeTick.Load()
	if end < len(b.entries) || gapBounded {
		if len(batch) > 0 {
			frontier = batch[len(batch)-1].GetTimeTick()
		}
	}
	if len(batch) == 0 {
		if gapBounded || !b.syncUp.Load() {
			// Clear before dropping the producer lock. An arrival now either
			// schedules a successor or was included in this pass's observation.
			reg.scheduled = false
			b.mu.Unlock()
			return false, false, nil, nil
		}
		delete(b.pending, reg)
		b.live[reg] = reg
		b.trimLocked()
		finishCleanup = b.maybeFinishAndClearSplitSourceLocked()
		reg.publishProgress(frontier)
		b.mu.Unlock()
		return false, true, finishCleanup, nil
	}
	b.mu.Unlock()
	for _, entry := range batch {
		if err := reg.apply(ctx, entry); err != nil {
			return false, false, nil, err
		}
	}
	reg.publishProgress(frontier)
	return true, false, nil, nil
}

func (b *vchannelBuffer) waitTransformVisible(ctx context.Context, timetick uint64) error {
	if timetick == 0 || b.visibility.Current() >= timetick {
		return nil
	}
	if err := b.visibility.Err(); err != nil {
		if b.visibility.Current() >= timetick {
			return nil
		}
		return err
	}
	mlog.Debug(ctx, "querynode transform log buffer wait visible",
		mlog.FieldPChannel(b.pchannel),
		mlog.FieldVChannel(b.vchannel),
		mlog.Uint64("targetTimeTick", timetick),
		mlog.Uint64("visibleTimeTick", b.visibleTimeTick.Load()),
		mlog.Uint64("retentionStart", b.retentionStart.Load()),
		mlog.Bool("syncUp", b.syncUp.Load()),
	)
	_, err := b.visibility.Wait(ctx, timetick)
	if err == nil {
		mlog.Debug(ctx, "querynode transform log buffer wait visible done",
			mlog.FieldPChannel(b.pchannel), mlog.FieldVChannel(b.vchannel),
			mlog.Uint64("targetTimeTick", timetick), mlog.Uint64("visibleTimeTick", b.visibleTimeTick.Load()),
			mlog.Uint64("retentionStart", b.retentionStart.Load()))
	} else if ctx.Err() != nil {
		mlog.Debug(ctx, "querynode transform log buffer wait visible canceled",
			mlog.FieldPChannel(b.pchannel), mlog.FieldVChannel(b.vchannel),
			mlog.Uint64("targetTimeTick", timetick), mlog.Uint64("visibleTimeTick", b.visibleTimeTick.Load()),
			mlog.Uint64("retentionStart", b.retentionStart.Load()), mlog.Bool("syncUp", b.syncUp.Load()), mlog.Err(err))
	}
	return err
}

func (b *vchannelBuffer) unregister(reg *registration) {
	b.removeRegistration(reg, false)
}

func (b *vchannelBuffer) removeRegistration(reg *registration, asyncCleanup bool) {
	b.mu.Lock()
	delete(b.pending, reg)
	if b.sourceLive[reg] == reg {
		delete(b.sourceLive, reg)
	}
	if b.live[reg] == reg {
		delete(b.live, reg)
	}
	b.trimLocked()
	finishCleanup := b.maybeFinishAndClearSplitSourceLocked()
	b.mu.Unlock()
	if finishCleanup != nil {
		if asyncCleanup {
			go finishCleanup()
		} else {
			finishCleanup()
		}
	}
}

func (b *vchannelBuffer) releaseGuard(startFrom uint64) {
	b.owner.mu.Lock()
	b.mu.Lock()
	if count := b.guards[startFrom]; count > 1 {
		b.guards[startFrom] = count - 1
		b.trimLocked()
		b.mu.Unlock()
		b.owner.mu.Unlock()
		return
	}
	delete(b.guards, startFrom)
	if len(b.guards) == 0 {
		sub := b.sub
		attempt := b.subscribeAttempt
		sourceSub := b.sourceSub
		sourceAttempt := b.sourceAttempt
		if !b.sourceDone {
			b.sourceDone = true
			close(b.sourceDoneCh)
		}
		streams := b.owner.removeLocked(b.vchannel, b)
		b.mu.Unlock()
		b.owner.mu.Unlock()
		if attempt != nil {
			attempt.cancel()
		}
		if sourceAttempt != nil {
			sourceAttempt.cancel()
		}
		if sub != nil {
			_ = sub.Close()
		}
		if sourceSub != nil {
			_ = sourceSub.Close()
		}
		for _, stream := range streams {
			_ = stream.Close()
		}
		return
	}
	b.trimLocked()
	finishCleanup := b.maybeFinishAndClearSplitSourceLocked()
	b.mu.Unlock()
	b.owner.mu.Unlock()
	if finishCleanup != nil {
		finishCleanup()
	}
}

func (b *vchannelBuffer) trimLocked() {
	minStart := uint64(0)
	first := true
	for startFrom := range b.guards {
		if first || startFrom < minStart {
			minStart = startFrom
			first = false
		}
	}
	for _, reg := range b.pending {
		if first || reg.startFrom < minStart {
			minStart = reg.startFrom
			first = false
		}
	}
	if first || minStart <= b.retentionStart.Load() {
		return
	}
	kept := b.entries[:0]
	for _, entry := range b.entries {
		if entry.GetTimeTick() > minStart {
			kept = append(kept, entry)
		}
	}
	// Release payloads in the unused backing-array tail as well. The frontier
	// above remains determined by retained Views and pending replay pins.
	clear(b.entries[len(kept):])
	b.entries = kept
	if len(b.sourceEntries) > 0 {
		keptSource := b.sourceEntries[:0]
		for _, entry := range b.sourceEntries {
			if entry.GetTimeTick() > minStart {
				keptSource = append(keptSource, entry)
			}
		}
		clear(b.sourceEntries[len(keptSource):])
		b.sourceEntries = keptSource
	}
	b.retentionStart.Store(minStart)
	b.visibility.Advance(minStart)
	if gapVis := b.gapVisibility.Load(); gapVis != nil {
		gapVis.Advance(minStart)
	}
}

func (b *vchannelBuffer) insertEntryLocked(entry *streamingpb.TransformLogEntry) bool {
	ts := entry.GetTimeTick()
	n := len(b.entries)
	if n == 0 || ts > b.entries[n-1].GetTimeTick() {
		b.entries = append(b.entries, entry)
		return true
	}
	idx := sort.Search(n, func(i int) bool {
		return b.entries[i].GetTimeTick() >= ts
	})
	if idx < n && b.entries[idx].GetTimeTick() == ts {
		return false
	}
	b.entries = append(b.entries, nil)
	copy(b.entries[idx+1:], b.entries[idx:n])
	b.entries[idx] = entry
	return true
}

func (b *vchannelBuffer) onEntry(entry *streamingpb.TransformLogEntry) {
	b.onStreamEntry(0, entry)
}

func (b *vchannelBuffer) onStreamEntry(gen uint64, entry *streamingpb.TransformLogEntry) {
	ts := entry.GetTimeTick()
	b.mu.Lock()
	if b.err != nil || gen != b.subGen {
		b.mu.Unlock()
		return
	}
	minAfter := b.retentionStart.Load()
	if b.switchTimeTick > minAfter {
		minAfter = b.switchTimeTick
	}
	if b.switchTimeTick == 0 && b.postDrainStart > minAfter {
		minAfter = b.postDrainStart
	}
	if (b.switchTimeTick > 0 && ts <= b.switchTimeTick) || (b.switchTimeTick == 0 && b.postDrainStart > 0 && ts <= b.postDrainStart) {
		b.mu.Unlock()
		return
	}
	inserted := true
	if ts > minAfter {
		inserted = b.insertEntryLocked(entry)
	}
	if ts > b.stage2ReplayedTo {
		b.stage2ReplayedTo = ts
	}
	if b.stage2GapUntil > 0 && ts >= b.stage2GapUntil {
		b.stage2GapUntil = 0
	}
	var applies []*registration
	if inserted {
		applies = make([]*registration, 0, len(b.live))
		for _, reg := range b.live {
			applies = append(applies, reg)
		}
	}
	b.mu.Unlock()

	for _, reg := range applies {
		mlog.Debug(context.TODO(), "querynode transform log buffer applies entry to live segment",
			mlog.FieldPChannel(b.pchannel),
			mlog.FieldVChannel(b.vchannel),
			mlog.FieldSegmentID(reg.segment.ID()),
			mlog.Uint64("timeTick", ts),
		)
		if err := reg.apply(reg.ctx, entry); err != nil {
			// Apply has failed this concrete registration, not the shared log.
			// Other instances must still consume this entry and future entries.
			b.removeRegistration(reg, true)
		}
	}

	b.mu.Lock()
	if gen == b.subGen {
		if ts > b.visibleTimeTick.Load() {
			b.visibleTimeTick.Store(ts)
			mlog.Debug(context.TODO(), "querynode transform log buffer advanced visible timetick",
				mlog.FieldPChannel(b.pchannel),
				mlog.FieldVChannel(b.vchannel),
				mlog.Uint64("visibleTimeTick", b.visibleTimeTick.Load()),
			)
			b.visibility.Advance(ts)
		}
		if gapVis := b.gapVisibility.Load(); gapVis != nil && (b.switchTimeTick == 0 || b.sourceDone) {
			if b.stage2GapUntil == 0 {
				gapVis.Advance(max(ts, b.visibleTimeTick.Load()))
			} else {
				gapVis.Advance(ts)
			}
		}
	}
	for _, reg := range b.pending {
		if !reg.inSource {
			b.scheduleDrainLocked(reg)
		}
	}
	b.maybeClearSplitSourceLocked()
	b.mu.Unlock()
}

func (b *vchannelBuffer) onSyncUp(timeTick uint64) {
	b.onStreamSyncUp(0, timeTick)
}

func (b *vchannelBuffer) onStreamSyncUp(gen uint64, timeTick uint64) {
	b.mu.Lock()
	if b.err != nil || gen != b.subGen {
		b.mu.Unlock()
		return
	}
	b.stage2GapUntil = 0
	if timeTick > b.stage2ReplayedTo {
		b.stage2ReplayedTo = timeTick
	}
	if timeTick > b.visibleTimeTick.Load() {
		b.visibleTimeTick.Store(timeTick)
	}
	b.syncUp.Store(true)
	mlog.Debug(context.TODO(), "querynode transform log buffer marked sync-up",
		mlog.FieldPChannel(b.pchannel),
		mlog.FieldVChannel(b.vchannel),
		mlog.Uint64("visibleTimeTick", b.visibleTimeTick.Load()),
	)
	for _, reg := range b.live {
		reg.publishProgress(timeTick)
	}
	for _, reg := range b.pending {
		if !reg.inSource {
			b.scheduleDrainLocked(reg)
		}
	}
	b.visibility.Advance(timeTick)
	if gapVis := b.gapVisibility.Load(); gapVis != nil && (b.switchTimeTick == 0 || b.sourceDone) {
		gapVis.Advance(max(timeTick, b.visibleTimeTick.Load()))
	}
	b.maybeClearSplitSourceLocked()
	b.mu.Unlock()
}

func (b *vchannelBuffer) failSource(err error) {
	if err == nil {
		return
	}
	b.mu.Lock()
	if b.sourceDone || b.sourceErr != nil || b.err != nil {
		b.mu.Unlock()
		return
	}
	b.sourceErr = err
	failWholeBuffer := b.postDrainStart == 0 || b.switchTimeTick > 0
	cleanup := b.finishSourceLocked()
	var regs []*registration
	if !failWholeBuffer {
		for _, reg := range b.sourceLive {
			delete(b.sourceLive, reg)
			regs = append(regs, reg)
		}
		for _, reg := range b.pending {
			if reg.inSource {
				delete(b.pending, reg)
				regs = append(regs, reg)
			}
		}
		b.trimLocked()
	}
	b.mu.Unlock()

	if cleanup != nil {
		go cleanup()
	}
	if failWholeBuffer {
		b.fail(err)
		return
	}
	for _, reg := range regs {
		reg.finish(err)
	}
}

func (b *vchannelBuffer) fail(err error) {
	b.mu.Lock()
	if b.err != nil {
		b.mu.Unlock()
		return
	}
	b.err = err
	if !b.sourceDone {
		b.sourceDone = true
		close(b.sourceDoneCh)
	}
	b.visibility.Close(err)
	if gapVis := b.gapVisibility.Load(); gapVis != nil {
		gapVis.Close(err)
	}
	regs := make([]*registration, 0, len(b.sourceLive)+len(b.live)+len(b.pending))
	for _, reg := range b.sourceLive {
		regs = append(regs, reg)
	}
	for _, reg := range b.live {
		regs = append(regs, reg)
	}
	for _, reg := range b.pending {
		regs = append(regs, reg)
	}
	b.mu.Unlock()

	for _, reg := range regs {
		reg.finish(err)
	}
}

type registration struct {
	scheduled       bool        // protected by buffer.mu; queued or executing catchup
	inSource        bool        // protected by buffer.mu; true while draining/live on Stage-1 source S
	inSourceAtomic  atomic.Bool // lock-free mirror of inSource for AppliedTimeTick
	onFailure       func(error) // protected by errMu
	applyMu         sync.Mutex
	buffer          *vchannelBuffer
	segment         qnview.TransformSegment
	startFrom       uint64
	drainedTo       atomic.Uint64
	ctx             context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	err             error
	errMu           sync.Mutex
	once            sync.Once
	finishOnce      sync.Once
	catchupFrontier uint64
	hasFrontier     bool
	progress        syncutil.WatermarkNotifier
	errAtomic       atomic.Pointer[error]
}

func newRegistration(buffer *vchannelBuffer, segment qnview.TransformSegment) *registration {
	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // cancel ownership transfers to registration.Unregister.
	reg := &registration{
		buffer:    buffer,
		segment:   segment,
		startFrom: segment.TransformStartAfterTimeTick(),
		ctx:       ctx,
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	reg.drainedTo.Store(reg.startFrom)
	reg.progress.Advance(reg.startFrom)
	return reg
}

func (r *registration) setInSource(inSource bool) {
	r.inSource = inSource
	r.inSourceAtomic.Store(inSource)
}

func (r *registration) WaitCatchup(ctx context.Context) error {
	select {
	case <-r.done:
		r.errMu.Lock()
		defer r.errMu.Unlock()
		if r.err != nil {
			mlog.Debug(ctx, "querynode transform log buffer segment catchup failed",
				mlog.FieldPChannel(r.buffer.pchannel),
				mlog.FieldVChannel(r.buffer.vchannel),
				mlog.FieldSegmentID(r.segment.ID()),
				mlog.Uint64("startAfterTimeTick", r.startFrom),
				mlog.Uint64("drainedTo", r.drainedTo.Load()),
				mlog.Err(r.err),
			)
		}
		return r.err
	case <-ctx.Done():
		mlog.Debug(ctx, "querynode transform log buffer segment catchup canceled",
			mlog.FieldPChannel(r.buffer.pchannel),
			mlog.FieldVChannel(r.buffer.vchannel),
			mlog.FieldSegmentID(r.segment.ID()),
			mlog.Uint64("startAfterTimeTick", r.startFrom),
			mlog.Uint64("drainedTo", r.drainedTo.Load()),
			mlog.Err(ctx.Err()),
		)
		return ctx.Err()
	}
}

func (r *registration) Unregister() {
	r.once.Do(func() {
		r.cancel()
		r.progress.Close(context.Canceled)
		r.buffer.unregister(r)
		// Drain/application may already hold a reference copied from the live set.
		r.applyMu.Lock()
		r.applyMu.Unlock() //nolint:staticcheck // Wait for the last in-flight application before freeing the physical segment.
		r.finish(context.Canceled)
	})
}

func (r *registration) finish(err error) {
	r.errMu.Lock()
	var callback func(error)
	if err != nil && r.err == nil {
		r.err = err
		callback = r.onFailure
		r.errAtomic.Store(&err)
		r.progress.Close(err)
	}
	r.finishOnce.Do(func() { close(r.done) })
	r.errMu.Unlock()
	if callback != nil {
		callback(err)
	}
}

func (r *registration) OnFailure(callback func(error)) {
	r.errMu.Lock()
	r.onFailure = callback
	err := r.err
	r.errMu.Unlock()
	if err != nil {
		callback(err)
	}
}

func (r *registration) setCatchupFrontier(tick uint64) {
	r.errMu.Lock()
	if !r.hasFrontier {
		r.catchupFrontier, r.hasFrontier = tick, true
	}
	if r.drainedTo.Load() >= r.catchupFrontier {
		r.finishOnce.Do(func() { close(r.done) })
	}
	r.errMu.Unlock()
}

func (r *registration) publishProgress(tick uint64) {
	r.errMu.Lock()
	if r.err != nil {
		r.errMu.Unlock()
		return
	}
	if tick > r.drainedTo.Load() {
		r.drainedTo.Store(tick)
		r.progress.Advance(tick)
	}
	if r.hasFrontier && r.drainedTo.Load() >= r.catchupFrontier {
		r.finishOnce.Do(func() { close(r.done) })
	}
	r.errMu.Unlock()
}

func (r *registration) loadErr() error {
	if p := r.errAtomic.Load(); p != nil {
		return *p
	}
	return nil
}

func (r *registration) AppliedTimeTick() uint64 {
	if r.loadErr() != nil {
		return 0
	}
	drained := r.drainedTo.Load()
	if r.inSourceAtomic.Load() && r.buffer != nil && r.buffer.switchTickAtomic.Load() == 0 {
		if pd := r.buffer.postDrainAtomic.Load(); pd > 0 {
			return min(drained, pd-1)
		}
	}
	return drained
}

func (r *registration) WaitTransformVisible(ctx context.Context, tick uint64) error {
	if err := r.loadErr(); err != nil {
		return err
	}
	_, err := r.progress.Wait(ctx, tick)
	if err != nil {
		if failure := r.loadErr(); failure != nil {
			return failure
		}
	}
	return err
}

func (r *registration) apply(ctx context.Context, entry *streamingpb.TransformLogEntry) error {
	r.applyMu.Lock()
	defer r.applyMu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return err
	}
	r.errMu.Lock()
	err := r.err
	r.errMu.Unlock()
	if err != nil {
		return err
	}
	if entry.GetTimeTick() <= r.drainedTo.Load() {
		return nil
	}
	if err := r.segment.ApplyTransform(ctx, entry); err != nil {
		// A partially applied entry cannot be retried on this physical base.
		// Publish failure before shared delivery advances; instance MVCC waits
		// then reject every timestamp, including previously applied history.
		// Release cancellation only retires this registration.
		if r.ctx.Err() == nil {
			r.finish(err)
		}
		return err
	}
	r.publishProgress(entry.GetTimeTick())
	return nil
}
