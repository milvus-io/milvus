package transformlogbuffer

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type splitParentKey struct {
	targetVC   string
	parentVC   string
	switchTick uint64
}

func newBoundedVChannelBuffer(owner *Buffer, pchannel, vchannel string, startFrom, endTimeTick uint64, key splitParentKey) *vchannelBuffer {
	b := newVChannelBuffer(owner, pchannel, vchannel, startFrom)
	b.endTimeTick = endTimeTick
	b.splitKey = key
	return b
}

func (b *vchannelBuffer) rollbackGuardLocked(startFrom uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if count := b.guards[startFrom]; count > 1 {
		b.guards[startFrom] = count - 1
	} else {
		delete(b.guards, startFrom)
	}
	b.trimLocked()
}

func (b *Buffer) bindSplitSource(channel string, start uint64, ss *viewpb.SplitSource) (qnview.TransformLogGuard, error) {
	parentVC, switchTick := ss.GetParentVchannel(), ss.GetSwitchTimetick()
	if parentVC == "" || switchTick == 0 || parentVC == channel {
		return nil, wal.ErrTransformLogInvalidReadOption
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	targetBuf := b.channels[channel]
	if targetBuf != nil && targetBuf.splitRefs > 0 &&
		(targetBuf.splitParent.vchannel != parentVC || targetBuf.splitSwitchTick != switchTick) {
		return nil, merr.WrapErrServiceInternalMsg(
			"transform log buffer for vchannel %q already bound to split parent %q@%d, cannot bind %q@%d",
			channel, targetBuf.splitParent.vchannel, targetBuf.splitSwitchTick, parentVC, switchTick,
		)
	}

	targetCreated := false
	if targetBuf == nil {
		targetBuf = newVChannelBuffer(b, funcutil.ToPhysicalChannel(channel), channel, switchTick)
		b.channels[channel] = targetBuf
		targetCreated = true
	}
	if err := targetBuf.acquireLocked(switchTick); err != nil {
		if targetCreated {
			delete(b.channels, channel)
		}
		return nil, err
	}

	key := splitParentKey{targetVC: channel, parentVC: parentVC, switchTick: switchTick}
	parentStart := min(start, switchTick)
	parentCreated := false
	parentBuf := b.splitParents[key]
	if parentBuf == nil {
		parentBuf = newBoundedVChannelBuffer(b, funcutil.ToPhysicalChannel(parentVC), parentVC, parentStart, switchTick, key)
		b.splitParents[key] = parentBuf
		parentCreated = true
	}
	if err := parentBuf.acquireLocked(parentStart); err != nil {
		if parentCreated {
			delete(b.splitParents, key)
		}
		if targetCreated {
			delete(b.channels, channel)
		} else {
			targetBuf.rollbackGuardLocked(switchTick)
		}
		return nil, err
	}

	targetBuf.splitParent = parentBuf
	targetBuf.splitSwitchTick = switchTick
	targetBuf.splitRefs++

	return &splitGuard{
		owner:      b,
		targetBuf:  targetBuf,
		switchTick: switchTick,
		parent:     &guard{buffer: parentBuf, startFrom: parentStart},
		target:     &guard{buffer: targetBuf, startFrom: switchTick},
	}, nil
}

type splitGuard struct {
	once       sync.Once
	owner      *Buffer
	targetBuf  *vchannelBuffer
	switchTick uint64
	parent     *guard
	target     *guard
}

func (g *splitGuard) Prepare(ctx context.Context) (bool, error) {
	if retryable, err := g.parent.Prepare(ctx); err != nil {
		return retryable, err
	}
	return g.target.Prepare(ctx)
}

func (g *splitGuard) WaitTransformVisible(ctx context.Context, timetick uint64) error {
	if timetick == 0 {
		return nil
	}
	if err := g.parent.WaitTransformVisible(ctx, g.switchTick); err != nil {
		return err
	}
	return g.target.WaitTransformVisible(ctx, timetick)
}

func (g *splitGuard) Release() {
	g.once.Do(func() {
		g.owner.mu.Lock()
		if g.targetBuf.splitParent == g.parent.buffer && g.targetBuf.splitRefs > 0 {
			g.targetBuf.splitRefs--
			if g.targetBuf.splitRefs == 0 {
				g.targetBuf.splitParent = nil
				g.targetBuf.splitSwitchTick = 0
			}
		}
		g.owner.mu.Unlock()
		g.parent.Release()
		g.target.Release()
	})
}

func (b *Buffer) registerSplitSegmentLocked(
	ctx context.Context,
	parentBuf, targetBuf *vchannelBuffer,
	switchTick uint64,
	segment qnview.TransformSegment,
) (qnview.TransformRegistration, error) {
	segStart := segment.TransformStartAfterTimeTick()
	if err := parentBuf.acquireLocked(segStart); err != nil {
		b.mu.Unlock()
		return nil, err
	}
	if err := targetBuf.acquireLocked(switchTick); err != nil {
		b.mu.Unlock()
		parentBuf.releaseGuard(segStart)
		return nil, err
	}
	b.mu.Unlock()

	reg, err := parentBuf.registerSegment(ctx, segment)
	if err != nil {
		parentBuf.releaseGuard(segStart)
		targetBuf.releaseGuard(switchTick)
		return nil, err
	}
	parentReg := reg.(*registration)

	handoffCtx, cancel := context.WithCancel(context.Background()) //nolint:gosec // cancel ownership transfers to splitRegistration.Unregister
	s := &splitRegistration{
		parentBuf:   parentBuf,
		targetBuf:   targetBuf,
		segment:     segment,
		parentFrom:  segStart,
		switchTick:  switchTick,
		parentReg:   parentReg,
		ctx:         handoffCtx,
		cancel:      cancel,
		handoffDone: make(chan struct{}),
		failedCh:    make(chan struct{}),
	}
	parentReg.OnFailure(s.fail)
	go s.runHandoff()
	return s, nil
}

type postSwitchTransformSegment struct {
	qnview.TransformSegment
	startAfter uint64
}

func (s postSwitchTransformSegment) TransformStartAfterTimeTick() uint64 { return s.startAfter }
func (s postSwitchTransformSegment) UnwrapTransformSegment() qnview.TransformSegment {
	return s.TransformSegment
}

type splitRegistration struct {
	parentBuf  *vchannelBuffer
	targetBuf  *vchannelBuffer
	segment    qnview.TransformSegment
	parentFrom uint64
	switchTick uint64
	parentReg  *registration

	ctx            context.Context
	cancel         context.CancelFunc
	handoffDone    chan struct{}
	failedCh       chan struct{}
	parentPinOnce  sync.Once
	targetPinOnce  sync.Once
	unregisterOnce sync.Once
	failOnce       sync.Once

	mu        sync.Mutex
	err       error
	onFailure func(error)
	targetReg atomic.Pointer[registration]
	errAtomic atomic.Pointer[error]
}

func (s *splitRegistration) releaseParentPin() {
	s.parentPinOnce.Do(func() { s.parentBuf.releaseGuard(s.parentFrom) })
}

func (s *splitRegistration) releaseTargetPin() {
	s.targetPinOnce.Do(func() { s.targetBuf.releaseGuard(s.switchTick) })
}

func (s *splitRegistration) runHandoff() {
	defer close(s.handoffDone)
	defer s.releaseTargetPin()
	defer s.releaseParentPin()

	if err := s.parentReg.WaitCatchup(s.ctx); err != nil {
		s.fail(err)
		return
	}
	s.releaseParentPin()

	reg, err := s.targetBuf.registerSegment(s.ctx, postSwitchTransformSegment{
		TransformSegment: s.segment,
		startAfter:       s.switchTick,
	})
	s.releaseTargetPin()
	if err != nil {
		s.fail(err)
		return
	}
	targetReg := reg.(*registration)

	s.mu.Lock()
	failed := s.err != nil
	if !failed {
		s.targetReg.Store(targetReg)
	}
	s.mu.Unlock()
	if failed {
		targetReg.Unregister()
		return
	}
	targetReg.OnFailure(s.fail)
}

func (s *splitRegistration) fail(err error) {
	var callback func(error)
	s.mu.Lock()
	if s.err == nil {
		s.err = err
		s.errAtomic.Store(&err)
		callback = s.onFailure
		s.failOnce.Do(func() { close(s.failedCh) })
	}
	s.mu.Unlock()
	if callback != nil {
		callback(err)
	}
}

func (s *splitRegistration) loadErr() error {
	if p := s.errAtomic.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *splitRegistration) awaitTarget(ctx context.Context) (*registration, error) {
	if err := s.loadErr(); err != nil {
		return nil, err
	}
	select {
	case <-s.handoffDone:
	case <-s.failedCh:
		return nil, s.loadErr()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := s.loadErr(); err != nil {
		return nil, err
	}
	return s.targetReg.Load(), nil
}

func (s *splitRegistration) WaitCatchup(ctx context.Context) error {
	targetReg, err := s.awaitTarget(ctx)
	if err != nil {
		return err
	}
	return targetReg.WaitCatchup(ctx)
}

func (s *splitRegistration) AppliedTimeTick() uint64 {
	if s.loadErr() != nil {
		return 0
	}
	if tr := s.targetReg.Load(); tr != nil {
		if tick := tr.AppliedTimeTick(); tick > 0 {
			return max(s.switchTick, tick)
		}
		return 0
	}
	return min(s.parentReg.AppliedTimeTick(), s.switchTick)
}

func (s *splitRegistration) OnFailure(callback func(error)) {
	s.mu.Lock()
	s.onFailure = callback
	err := s.err
	s.mu.Unlock()
	if err != nil && callback != nil {
		callback(err)
	}
}

func (s *splitRegistration) WaitTransformVisible(ctx context.Context, timetick uint64) error {
	targetReg, err := s.awaitTarget(ctx)
	if err != nil {
		return err
	}
	return targetReg.WaitTransformVisible(ctx, timetick)
}

func (s *splitRegistration) Unregister() {
	s.unregisterOnce.Do(func() {
		s.fail(context.Canceled)
		s.cancel()
		s.parentReg.Unregister()
		<-s.handoffDone
		if targetReg := s.targetReg.Load(); targetReg != nil {
			targetReg.Unregister()
		}
	})
}
