//go:build test && dynamic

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

package transformlogbuffer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func splitQueryView(vc string, start uint64, ss *viewpb.SplitSource) *qviews.QueryViewAtQueryNode {
	meta := &viewpb.QueryViewMeta{
		CollectionId:                1,
		ReplicaId:                   1,
		Vchannel:                    vc,
		TransformStartAfterTimetick: start,
		SplitSource:                 ss,
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
			QueryVersion: 1,
		},
	}
	return qviews.NewQueryViewAtQueryNode(meta, &viewpb.QueryViewOfQueryNode{}).(*qviews.QueryViewAtQueryNode)
}

func TestSplitSourceBindValidationAndRollback(t *testing.T) {
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	// V1 prewarm (SwitchTimetick == 0), empty parent, and self-parent are rejected.
	for _, ss := range []*viewpb.SplitSource{
		{ParentVchannel: "p0_1v0", SwitchTimetick: 0},
		{ParentVchannel: "", SwitchTimetick: 50},
		{ParentVchannel: "p1_1v1", SwitchTimetick: 50},
	} {
		g, err := buf.Bind(splitQueryView("p1_1v1", 10, ss))
		require.Nil(t, g)
		require.ErrorIs(t, err, wal.ErrTransformLogInvalidReadOption)
	}
	require.Empty(t, buf.channels)
	require.Empty(t, buf.splitParents)

	// Active split rejects conflicting (parentVC, switchTick) while V2 guard is held.
	g1, err := buf.Bind(splitQueryView("p1_1v1", 30, &viewpb.SplitSource{
		ParentVchannel: "p0_1v0",
		SwitchTimetick: 50,
	}))
	require.NoError(t, err)
	require.Zero(t, mgr.callCount("p0"), "Bind must perform zero stream I/O")
	require.Zero(t, mgr.callCount("p1"), "Bind must perform zero stream I/O")

	for _, conflict := range []*viewpb.SplitSource{
		{ParentVchannel: "p0_other", SwitchTimetick: 50},
		{ParentVchannel: "p0_1v0", SwitchTimetick: 60},
	} {
		gConflict, err := buf.Bind(splitQueryView("p1_1v1", 30, conflict))
		require.Nil(t, gConflict)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}

	// Rewind on parentBuf (parentStart 10 < retentionStart 30) rolls back targetBuf acquire cleanly.
	gLagParent, err := buf.Bind(splitQueryView("p1_1v1", 10, &viewpb.SplitSource{
		ParentVchannel: "p0_1v0",
		SwitchTimetick: 50,
	}))
	require.Nil(t, gLagParent)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Segment below parentBuf.retentionStart (30) is rejected cleanly by registerSplitSegmentLocked.
	_, err = buf.RegisterSegment(t.Context(), "p1_1v1", &fakeSegment{id: 101, vchannel: "p1_1v1", startAfter: 10})
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	g1.Release()
	buf.mu.Lock()
	require.Empty(t, buf.channels, "rolled-back target guard must not leak targetBuf after g1 release")
	require.Empty(t, buf.splitParents)
	buf.mu.Unlock()
}

func TestSplitSourceTwoStageReplayCrossDomainClockAndSkipStage1(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC, tgtVC := "p0_2v0", "p1_2v1"
	const switchTick = uint64(100)

	g, err := buf.Acquire(ctx, splitQueryView(tgtVC, 20, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 20,
		SwitchTimetick:            switchTick,
	}))
	require.NoError(t, err)
	defer g.Release()

	srcStream, tgtStream := mgr.stream("p0"), mgr.stream("p1")
	srcStream.mu.Lock()
	require.Len(t, srcStream.subscriptions, 1)
	require.Equal(t, srcVC, srcStream.subscriptions[0].VChannel)
	require.EqualValues(t, 20, srcStream.subscriptions[0].StartAfterTimeTick)
	require.EqualValues(t, switchTick, srcStream.subscriptions[0].EndTimeTick)
	srcStream.mu.Unlock()
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 1)
	require.Equal(t, tgtVC, tgtStream.subscriptions[0].VChannel)
	require.EqualValues(t, switchTick, tgtStream.subscriptions[0].StartAfterTimeTick)
	require.Zero(t, tgtStream.subscriptions[0].EndTimeTick)
	tgtStream.mu.Unlock()

	preSeg := &fakeSegment{id: 201, vchannel: tgtVC, partitionID: 1, startAfter: 20}
	postSeg := &fakeSegment{id: 202, vchannel: tgtVC, partitionID: 1, startAfter: switchTick}
	preReg, err := buf.RegisterSegment(ctx, tgtVC, preSeg)
	require.NoError(t, err)
	defer preReg.Unregister()
	postReg, err := buf.RegisterSegment(ctx, tgtVC, postSeg)
	require.NoError(t, err)
	defer postReg.Unregister()
	require.EqualValues(t, 20, preReg.AppliedTimeTick(), "Stage-1 AppliedTimeTick starts at segStart")

	// P_source emits intermediate SyncUp (< switchTick), pre-switch entries (<= 100),
	// an entry > switchTick (ignored), and cross-domain SyncUp at 5000 (>> P_target's 120).
	srcStream.emit(wal.TransformLogStreamEvent{VChannel: srcVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 40}})
	srcStream.emit(wal.TransformLogStreamEvent{VChannel: srcVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 60}})

	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	require.ErrorIs(t, preReg.WaitCatchup(shortCtx), context.DeadlineExceeded, "SyncUp < T_switch must not finish Stage 1")
	require.ErrorIs(t, preReg.WaitTransformVisible(shortCtx, 120), context.DeadlineExceeded)
	cancel()

	srcStream.emit(wal.TransformLogStreamEvent{VChannel: srcVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 100}})
	srcStream.emit(wal.TransformLogStreamEvent{VChannel: srcVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 150}})
	srcStream.emit(wal.TransformLogStreamEvent{VChannel: srcVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 5000}})

	// P_target clock is at 120..130 (lower than P_source's 5000, > switchTick=100).
	tgtStream.emit(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 120}})
	tgtStream.emit(wal.TransformLogStreamEvent{VChannel: tgtVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 130}})

	require.NoError(t, preReg.WaitCatchup(ctx))
	require.NoError(t, postReg.WaitCatchup(ctx))
	require.NoError(t, g.WaitTransformVisible(ctx, 0))
	require.NoError(t, g.WaitTransformVisible(ctx, 130))
	require.NoError(t, preReg.WaitTransformVisible(ctx, 130))
	require.Equal(t, []uint64{40, 100, 120}, preSeg.appliedTicks())
	require.Equal(t, []uint64{120}, postSeg.appliedTicks())
	require.EqualValues(t, 130, preReg.AppliedTimeTick())

	tgtStream.emit(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 140}})
	require.NoError(t, g.WaitTransformVisible(ctx, 140))
	require.NoError(t, preReg.WaitTransformVisible(ctx, 140))
	require.Equal(t, []uint64{40, 100, 120, 140}, preSeg.appliedTicks())
	require.Equal(t, []uint64{120, 140}, postSeg.appliedTicks())

	wrapped := postSwitchTransformSegment{TransformSegment: preSeg, startAfter: switchTick}
	require.Same(t, preSeg, qnview.UnwrapTransformSegment(wrapped))
}

func TestSplitSourceViewAtSwitchSkipsParentSubscriptionAndHandlesPrepareFailure(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 1)
	defer buf.Close()

	// 1. When V2's TransformStartAfterTimetick >= SwitchTimetick, parentBuf needs no subscription on P_source.
	g, err := buf.Acquire(ctx, splitQueryView("p1_3v1", 80, &viewpb.SplitSource{
		ParentVchannel: "p0_3v0",
		SwitchTimetick: 50,
	}))
	require.NoError(t, err)
	defer g.Release()
	require.Zero(t, mgr.callCount("p0"), "parentStart >= switchTick must not dial P_source")
	require.Equal(t, 1, mgr.callCount("p1"))

	mgr.stream("p1").emit(wal.TransformLogStreamEvent{VChannel: "p1_3v1", SyncUp: &wal.TransformLogSyncUp{TimeTick: 85}})
	require.NoError(t, g.WaitTransformVisible(ctx, 85))

	// 2. Unrecoverable parent Prepare failure returns non-retryable error before dialing target.
	sFail := newFakeStream()
	sFail.subscribeErr = wal.ErrTransformLogVChannelUnavailable
	mgr.streams["pFail"] = sFail
	gFail, err := buf.Bind(splitQueryView("pTgt_3v2", 10, &viewpb.SplitSource{
		ParentVchannel: "pFail_3v0",
		SwitchTimetick: 50,
	}))
	require.NoError(t, err)
	defer gFail.Release()
	retryable, err := gFail.Prepare(ctx)
	require.False(t, retryable)
	require.ErrorIs(t, err, wal.ErrTransformLogVChannelUnavailable)
	require.Zero(t, mgr.callCount("pTgt"))
}

func TestSplitSourceSharedSourceStreamAndPostDrainV2ToV3Transition(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	// S ("p0_4v0"), T1 ("p0_4v1", same PChannel as S), and T2 ("p2_4v2") share P_source ("p0").
	srcVC, t1VC, t2VC := "p0_4v0", "p0_4v1", "p2_4v2"
	const switchTick = uint64(50)

	sGuard, err := buf.Acquire(ctx, newTestQueryView(srcVC, 10))
	require.NoError(t, err)
	t1V2, err := buf.Acquire(ctx, splitQueryView(t1VC, 15, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: switchTick}))
	require.NoError(t, err)
	t2V2, err := buf.Acquire(ctx, splitQueryView(t2VC, 20, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: switchTick}))
	require.NoError(t, err)

	require.Equal(t, 1, mgr.callCount("p0"))
	require.Equal(t, 1, mgr.callCount("p2"))
	p0Stream, p2Stream := mgr.stream("p0"), mgr.stream("p2")

	segT1 := &fakeSegment{id: 401, vchannel: t1VC, startAfter: 15}
	regT1, err := buf.RegisterSegment(ctx, t1VC, segT1)
	require.NoError(t, err)
	defer regT1.Unregister()
	segT2 := &fakeSegment{id: 402, vchannel: t2VC, startAfter: 20}
	regT2, err := buf.RegisterSegment(ctx, t2VC, segT2)
	require.NoError(t, err)
	defer regT2.Unregister()

	// Releasing S while T1 and T2 are still in Stage 1 must NOT close p0 stream.
	sGuard.Release()
	select {
	case <-p0Stream.Done():
		t.Fatal("releasing source S must not close shared P_source stream while T1/T2 split parents remain")
	default:
	}

	p0Stream.emit(wal.TransformLogStreamEvent{VChannel: srcVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 30}})
	p0Stream.emit(wal.TransformLogStreamEvent{VChannel: srcVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: switchTick}})
	p0Stream.emit(wal.TransformLogStreamEvent{VChannel: t1VC, SyncUp: &wal.TransformLogSyncUp{TimeTick: switchTick}})
	p2Stream.emit(wal.TransformLogStreamEvent{VChannel: t2VC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 60}})

	require.NoError(t, regT1.WaitCatchup(ctx))
	require.NoError(t, regT2.WaitCatchup(ctx))
	require.EqualValues(t, switchTick, regT1.AppliedTimeTick())
	require.EqualValues(t, 60, regT2.AppliedTimeTick())

	// Transition T1 and T2 to post-drain V3 (SplitSource == nil, start >= switchTick).
	t1V3, err := buf.Acquire(ctx, splitQueryView(t1VC, 50, nil))
	require.NoError(t, err)
	defer t1V3.Release()
	t2V3, err := buf.Acquire(ctx, splitQueryView(t2VC, 60, nil))
	require.NoError(t, err)
	defer t2V3.Release()

	t1V2.Release()
	t2V2.Release()
	buf.mu.Lock()
	require.Empty(t, buf.splitParents)
	buf.mu.Unlock()

	p0Stream.emit(wal.TransformLogStreamEvent{VChannel: t1VC, Entry: &streamingpb.TransformLogEntry{TimeTick: 75}})
	p2Stream.emit(wal.TransformLogStreamEvent{VChannel: t2VC, Entry: &streamingpb.TransformLogEntry{TimeTick: 85}})
	require.NoError(t, t1V3.WaitTransformVisible(ctx, 75))
	require.NoError(t, regT1.WaitTransformVisible(ctx, 75))
	require.NoError(t, t2V3.WaitTransformVisible(ctx, 85))
	require.NoError(t, regT2.WaitTransformVisible(ctx, 85))
	require.Equal(t, []uint64{30, 75}, segT1.appliedTicks())
	require.Equal(t, []uint64{30, 85}, segT2.appliedTicks())
	require.EqualValues(t, 75, regT1.AppliedTimeTick())
}

func TestSplitSourceOutOfOrderV3ThenStaleV2RejectedWithoutRewind(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC, tgtVC := "p0_5v0", "p1_5v1"
	v3Guard, err := buf.Acquire(ctx, splitQueryView(tgtVC, 200, nil))
	require.NoError(t, err)
	defer v3Guard.Release()

	tgtStream := mgr.stream("p1")
	seg3 := &fakeSegment{id: 503, vchannel: tgtVC, startAfter: 200}
	reg3, err := buf.RegisterSegment(ctx, tgtVC, seg3)
	require.NoError(t, err)
	defer reg3.Unregister()
	tgtStream.emit(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 210}})
	tgtStream.emit(wal.TransformLogStreamEvent{VChannel: tgtVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 220}})
	require.NoError(t, reg3.WaitCatchup(ctx))

	// Stale replica binds V2 (switch=100 < retentionStart=200): rejected without disturbing V3!
	v2Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 100}))
	require.Nil(t, v2Guard)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Zero(t, mgr.callCount("p0"))
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 1)
	tgtStream.mu.Unlock()

	tgtStream.emit(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 230}})
	require.NoError(t, v3Guard.WaitTransformVisible(ctx, 230))
	require.NoError(t, reg3.WaitTransformVisible(ctx, 230))
	require.Equal(t, []uint64{210, 230}, seg3.appliedTicks())
}

// callbackLockedStream models DispatchStream's handleMu: Handle holds callbackMu,
// and Subscription.Close acquires callbackMu, catching any [C1] AB-BA deadlock.
type callbackLockedStream struct {
	*fakeStream
	callbackMu sync.Mutex
}

type callbackLockedSub struct {
	wal.TransformLogSubscription
	stream *callbackLockedStream
}

func (s *callbackLockedSub) Close() error {
	s.stream.callbackMu.Lock()
	defer s.stream.callbackMu.Unlock()
	return s.TransformLogSubscription.Close()
}

func (s *callbackLockedStream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	raw, err := s.fakeStream.Subscribe(ctx, opt)
	if err != nil {
		return nil, err
	}
	return &callbackLockedSub{TransformLogSubscription: raw, stream: s}, nil
}

func (s *callbackLockedStream) deliverLocked(event wal.TransformLogStreamEvent) {
	s.callbackMu.Lock()
	defer s.callbackMu.Unlock()
	s.emit(event)
}

type callbackLockedManager struct {
	mu      sync.Mutex
	streams map[string]*callbackLockedStream
}

func (m *callbackLockedManager) AcquireStream(_ context.Context, pchannel string) (wal.TransformLogStream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.streams[pchannel]
	if st == nil {
		st = &callbackLockedStream{fakeStream: newFakeStream()}
		m.streams[pchannel] = st
	}
	return st, nil
}

func TestSplitSourceCallbackApplyFailureAndConcurrentBindNoDeadlock(t *testing.T) {
	ctx := t.Context()
	mgr := &callbackLockedManager{streams: make(map[string]*callbackLockedStream)}
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC, tgtVC := "p0_6v0", "p0_6v1"
	v2Guard, err := buf.Acquire(ctx, splitQueryView(tgtVC, 10, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 50}))
	require.NoError(t, err)

	st := mgr.streams["p0"]
	st.deliverLocked(wal.TransformLogStreamEvent{VChannel: srcVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 50}})
	st.deliverLocked(wal.TransformLogStreamEvent{VChannel: tgtVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 55}})

	applyEntered, resumeApply := make(chan struct{}), make(chan struct{})
	seg := &fakeSegment{id: 601, vchannel: tgtVC, startAfter: 10}
	reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
	require.NoError(t, err)
	defer reg.Unregister()
	require.NoError(t, reg.WaitCatchup(ctx))

	var failureRecorded atomic.Pointer[error]
	reg.OnFailure(func(err error) { failureRecorded.Store(&err) })

	seg.applyStarted, seg.applyBlock = applyEntered, resumeApply
	delivered := make(chan struct{})
	go func() {
		st.deliverLocked(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 60}})
		close(delivered)
	}()
	<-applyEntered

	v2Dup, err := buf.Bind(splitQueryView(tgtVC, 20, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 50}))
	require.NoError(t, err)
	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
	require.NoError(t, err)
	defer v3Guard.Release()

	close(resumeApply)
	<-delivered

	applyErr := errors.New("apply failed in callback")
	seg.applyStarted, seg.applyBlock, seg.err = nil, nil, applyErr
	st.deliverLocked(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})

	require.NotNil(t, failureRecorded.Load())
	require.ErrorIs(t, *failureRecorded.Load(), applyErr)
	require.Zero(t, reg.AppliedTimeTick())
	require.ErrorIs(t, reg.WaitTransformVisible(ctx, 70), applyErr)

	v2Dup.Release()
	v2Guard.Release()
}

func TestSplitSourceFailuresEarlyV2ReleaseAndUnregisterDuringHandoff(t *testing.T) {
	ctx := t.Context()

	t.Run("early_v2_release_during_stage1_preserves_handoff_for_v3", func(t *testing.T) {
		mgr := newFakeStreamManager()
		buf := New(mgr, 2)
		defer buf.Close()

		srcVC, tgtVC := "p0_7v0", "p1_7v1"
		v2Guard, err := buf.Acquire(ctx, splitQueryView(tgtVC, 10, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 50}))
		require.NoError(t, err)

		seg := &fakeSegment{id: 701, vchannel: tgtVC, startAfter: 10}
		reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
		require.NoError(t, err)
		defer reg.Unregister()

		v3Guard, err := buf.Acquire(ctx, splitQueryView(tgtVC, 60, nil))
		require.NoError(t, err)
		defer v3Guard.Release()
		v2Guard.Release()

		mgr.stream("p0").emit(wal.TransformLogStreamEvent{VChannel: srcVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 35}})
		mgr.stream("p0").emit(wal.TransformLogStreamEvent{VChannel: srcVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 50}})
		mgr.stream("p1").emit(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 55}})
		mgr.stream("p1").emit(wal.TransformLogStreamEvent{VChannel: tgtVC, SyncUp: &wal.TransformLogSyncUp{TimeTick: 65}})

		require.NoError(t, reg.WaitCatchup(ctx))
		require.Equal(t, []uint64{35, 55}, seg.appliedTicks())

		// Late P_source failure after Stage 1 completed must not poison target buffer or registration.
		mgr.stream("p0").failStream(wal.ErrTransformLogStartPointTruncated)
		mgr.stream("p1").emit(wal.TransformLogStreamEvent{VChannel: tgtVC, Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})
		require.NoError(t, reg.WaitTransformVisible(ctx, 70))
		require.Equal(t, []uint64{35, 55, 70}, seg.appliedTicks())
	})

	t.Run("stage1_stream_failure_and_unregister_during_stage1", func(t *testing.T) {
		mgr := newFakeStreamManager()
		buf := New(mgr, 2)
		defer buf.Close()

		srcVC, tgtVC := "p0_8v0", "p1_8v1"
		g, err := buf.Acquire(ctx, splitQueryView(tgtVC, 10, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 50}))
		require.NoError(t, err)
		defer g.Release()

		regCancel, err := buf.RegisterSegment(ctx, tgtVC, &fakeSegment{id: 801, vchannel: tgtVC, startAfter: 10})
		require.NoError(t, err)
		regCancel.Unregister()
		require.ErrorIs(t, regCancel.WaitCatchup(ctx), context.Canceled)
		require.ErrorIs(t, regCancel.WaitTransformVisible(ctx, 50), context.Canceled)
		require.Zero(t, regCancel.AppliedTimeTick())

		regFail, err := buf.RegisterSegment(ctx, tgtVC, &fakeSegment{id: 802, vchannel: tgtVC, startAfter: 10})
		require.NoError(t, err)
		defer regFail.Unregister()

		mgr.stream("p0").failStream(wal.ErrTransformLogStartPointTruncated)
		require.ErrorIs(t, regFail.WaitCatchup(ctx), wal.ErrTransformLogStartPointTruncated)
		require.ErrorIs(t, g.WaitTransformVisible(ctx, 60), wal.ErrTransformLogStartPointTruncated)
		var gotErr error
		regFail.OnFailure(func(err error) { gotErr = err })
		require.ErrorIs(t, gotErr, wal.ErrTransformLogStartPointTruncated)
		require.Zero(t, regFail.AppliedTimeTick())
	})
}

func TestSplitSourceBindRollbackAndEdgeGuards(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC, tgtVC := "p0_9v0", "p1_9v1"
	// Bind initial V2(start=40, switch=50) and keep an extra V3 guard at 50 on targetBuf,
	// so parentBuf has retentionStart=40 while targetBuf already exists.
	v2, err := buf.Acquire(ctx, splitQueryView(tgtVC, 40, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 50}))
	require.NoError(t, err)
	defer v2.Release()

	// WaitTransformVisible(ctx, 0) is a no-op.
	require.NoError(t, v2.WaitTransformVisible(ctx, 0))

	// Re-binding V2 with lagging parent start (10 < parentBuf retentionStart=40) fails
	// and rolls back targetBuf's acquired guard cleanly.
	badLag, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 50}))
	require.Nil(t, badLag)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Re-binding with a mismatched parent or switchTick is rejected.
	badParent, err := buf.Bind(splitQueryView(tgtVC, 40, &viewpb.SplitSource{ParentVchannel: "p0_9v99", SwitchTimetick: 50}))
	require.Nil(t, badParent)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Parent Prepare error propagates directly out of splitGuard.Prepare.
	buf2 := New(errStreamManager{err: errors.New("parent stream unavailable")}, 2)
	defer buf2.Close()
	g2, err := buf2.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{ParentVchannel: srcVC, SwitchTimetick: 50}))
	require.NoError(t, err)
	defer g2.Release()
	_, err = g2.Prepare(ctx)
	require.ErrorContains(t, err, "parent stream unavailable")
}

type errStreamManager struct{ err error }

func (m errStreamManager) AcquireStream(context.Context, string) (wal.TransformLogStream, error) {
	return nil, m.err
}
