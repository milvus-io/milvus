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

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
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

func TestBufferSplitSourcePrewarmCutoverAndDrain(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_1v0"
	tgtVC := "p1_1v1"

	// 1. Prewarm (SwitchTimeTick == 0): subscribes to parent S on p0.
	prewarmGuard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = prewarmGuard.Prepare(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, mgr.callCount("p0"))
	require.Equal(t, 0, mgr.callCount("p1"))

	srcStream := mgr.stream("p0")
	require.NotNil(t, srcStream)
	srcStream.mu.Lock()
	require.Len(t, srcStream.subscriptions, 1)
	require.Equal(t, srcVC, srcStream.subscriptions[0].VChannel)
	require.EqualValues(t, 10, srcStream.subscriptions[0].StartAfterTimeTick)
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	seg := &fakeSegment{id: 101, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
	require.NoError(t, err)

	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 20}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 30}})
	require.NoError(t, reg.WaitCatchup(ctx))
	require.Equal(t, []uint64{20}, seg.appliedTicks())

	// 2. Cutover (SwitchTimeTick == 50): Prepare waits for S to reach 50,
	// ignores S entries > 50, closes p0 stream, and opens target T1 on p1 from 50.
	cutoverGuard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            50,
	}))
	require.NoError(t, err)

	prepDone := make(chan error, 1)
	go func() {
		_, err := cutoverGuard.Prepare(ctx)
		prepDone <- err
	}()

	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 40}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 50}})
	// Entries > 50 on S must be ignored once source finishes at SwitchTimeTick.
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 55}})

	require.NoError(t, <-prepDone)
	require.Equal(t, 1, mgr.callCount("p1"))
	// p0 stream must be closed once S finished (no other buffer holds p0).
	select {
	case <-srcStream.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected parent p0 stream to close after reaching SwitchTimeTick")
	}

	tgtStream := mgr.stream("p1")
	require.NotNil(t, tgtStream)
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 1)
	require.Equal(t, tgtVC, tgtStream.subscriptions[0].VChannel)
	require.EqualValues(t, 50, tgtStream.subscriptions[0].StartAfterTimeTick)
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 65}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 70}})
	require.NoError(t, cutoverGuard.WaitTransformVisible(ctx, 70))
	require.Equal(t, []uint64{20, 40, 65}, seg.appliedTicks())

	// 3. Post-drain steady-state view (SplitSource == nil): reuses target stream.
	steadyGuard, err := buf.Bind(splitQueryView(tgtVC, 50, nil))
	require.NoError(t, err)
	_, err = steadyGuard.Prepare(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, mgr.callCount("p1"))

	reg.Unregister()
	prewarmGuard.Release()
	cutoverGuard.Release()
	steadyGuard.Release()
}

func TestBufferSplitSourceFreshRestartMidDraining(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_2v0"
	tgtVC := "p1_2v1"

	// Fresh QN starts directly in Draining (never saw Prewarm): replays S <= 50, then T1 > 50.
	g, err := buf.Bind(splitQueryView(tgtVC, 15, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 15,
		SwitchTimetick:            50,
	}))
	require.NoError(t, err)

	prepDone := make(chan error, 1)
	go func() {
		_, err := g.Prepare(ctx)
		prepDone <- err
	}()

	require.Eventually(t, func() bool {
		s := mgr.stream("p0")
		if s == nil {
			return false
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.subscriptions) == 1
	}, 2*time.Second, time.Millisecond)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 25}})
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 50}})
	require.NoError(t, <-prepDone)

	tgtStream := mgr.stream("p1")
	require.NotNil(t, tgtStream)
	tgtStream.mu.Lock()
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	seg := &fakeSegment{id: 201, vchannel: tgtVC, partitionID: 1, startAfter: 15}
	reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
	require.NoError(t, err)
	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 80}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 80}})
	require.NoError(t, reg.WaitCatchup(ctx))
	require.Equal(t, []uint64{25, 50, 80}, seg.appliedTicks())

	reg.Unregister()
	g.Release()
}

func TestBufferSplitSourcePrewarmClockIsolationAndLateSourceCloseIgnored(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_3v0"
	tgtVC := "p1_3v1"

	// 1. Prewarm receives P_source SyncUp(1000) far ahead of future T_switch=50.
	// visibleTimeTick / reg.drainedTo must stay isolated from raw P_source SyncUp.
	prewarmGuard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = prewarmGuard.Prepare(ctx)
	require.NoError(t, err)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	seg := &fakeSegment{id: 301, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
	require.NoError(t, err)

	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 20}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 1000}})
	require.NoError(t, reg.WaitCatchup(ctx))
	require.Equal(t, []uint64{20}, seg.appliedTicks())

	// 2. Cutover arrives with SwitchTimetick = 50 (< 1000). Post-switch T1 delete at 65 MUST apply.
	cutoverGuard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            50,
	}))
	require.NoError(t, err)
	_, err = cutoverGuard.Prepare(ctx)
	require.NoError(t, err)

	// Simulate a late source stream error on Close() after sourceDone == true:
	// it must NOT poison the healthy target buffer.
	srcStream.failStream(context.DeadlineExceeded)
	srcHandler.Close()

	tgtStream := mgr.stream("p1")
	require.NotNil(t, tgtStream)
	tgtStream.mu.Lock()
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 65}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 70}})
	require.NoError(t, cutoverGuard.WaitTransformVisible(ctx, 70))
	require.Equal(t, []uint64{20, 65}, seg.appliedTicks())

	reg.Unregister()
	prewarmGuard.Release()
	cutoverGuard.Release()
}

func TestBufferSplitSourceV1ToV3DirectSkipPreservesStage1UntilPrewarmRelease(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_4v0"
	tgtVC := "p1_4v1"

	// 1. Node binds V1 prewarm view (start=10, switch=0) and replays S up to 20.
	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	seg := &fakeSegment{id: 401, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
	require.NoError(t, err)
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 20}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 20}})
	require.NoError(t, reg.WaitCatchup(ctx))
	require.Equal(t, []uint64{20}, seg.appliedTicks())

	// 2. Node receives post-drain V3 (start=60, SplitSource=nil) directly without V2.
	// While V1 (retentionStart=10 < 60) is still held, Stage 1 must NOT finish early,
	// so late S deletes in (20, T_switch=50] continue to apply to V1's segment.
	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
	require.NoError(t, err)

	vb := buf.channels[tgtVC]
	vb.mu.Lock()
	stillStage1 := !vb.sourceDone
	vb.mu.Unlock()
	require.True(t, stillStage1, "V1 -> V3 direct jump must not finish Stage 1 while V1 guard is still retained")

	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 35}})
	require.Equal(t, []uint64{20, 35}, seg.appliedTicks())

	// 3. Releasing V1 advances retentionStart to 60 >= postDrainStart, finishing Stage 1 cleanly.
	reg.Unregister()
	v1Guard.Release()

	vb.mu.Lock()
	finishedAfterRelease := vb.sourceDone
	vb.mu.Unlock()
	require.True(t, finishedAfterRelease, "Stage 1 must finish once all pre-drain guards are released")

	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)
	v3Guard.Release()
}

func TestBufferSplitSourceV1ToV3PrepareBeforeV1ReleaseSubscribesTarget(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_5v0"
	tgtVC := "p1_5v1"

	// 1. V1 prewarm view binds, prepares on P_source ("p0"), and catches up seg1.
	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	seg1 := &fakeSegment{id: 501, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg1, err := buf.RegisterSegment(ctx, tgtVC, seg1)
	require.NoError(t, err)
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 20}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 20}})
	require.NoError(t, reg1.WaitCatchup(ctx))

	// 2. Real SegmentResourceManager order: Bind(V3) -> Prepare(V3) -> RegisterSegment(V3)
	// runs WHILE V1 is still retained! V3.Prepare must subscribe Stage 2 on P_target ("p1")
	// without tearing down V1's Stage 1 source subscription on "p0".
	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
	require.NoError(t, err)
	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)

	tgtStream := mgr.stream("p1")
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 1, "V3.Prepare must subscribe to target TransformLog even while V1 is held")
	require.EqualValues(t, 60, tgtStream.subscriptions[0].StartAfterTimeTick)
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	// Late pre-switch S delete and SyncUp still reach V1's prewarm segment while V1 is held,
	// without falsely marking V3's target subscription synced up before P_target SyncUp arrives.
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 35}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 40}})
	require.Equal(t, []uint64{20, 35}, seg1.appliedTicks())

	// V3 registers its post-drain segment (startAfter=60) and waits for P_target SyncUp.
	seg3 := &fakeSegment{id: 502, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3, err := buf.RegisterSegment(ctx, tgtVC, seg3)
	require.NoError(t, err)
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 45}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 45}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 75}})
	require.NoError(t, reg3.WaitCatchup(ctx))
	require.Equal(t, []uint64{70}, seg3.appliedTicks())
	// V1's uncertified prewarm registration must not advance its AppliedTimeTick to 75.
	require.Less(t, reg1.AppliedTimeTick(), uint64(60))

	// 3. Releasing V1 closes Stage 1 ("p0") while leaving V3's target subscription ("p1") live.
	reg1.Unregister()
	v1Guard.Release()

	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 85}})
	require.Equal(t, []uint64{70, 85}, seg3.appliedTicks())
	require.NoError(t, v3Guard.WaitTransformVisible(ctx, 85))

	reg3.Unregister()
	v3Guard.Release()
}

func TestBufferSplitSourceStageSeparationCrossDomainClockAndInclusiveBoundary(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_6v0"
	tgtVC := "p1_6v1"

	// 1. V1 prewarm binds with start=10, switch=0. P_source clock is at 200..500,
	// ahead of P_target's post-drain V3 start=60.
	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	seg1 := &fakeSegment{id: 601, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg1, err := buf.RegisterSegment(ctx, tgtVC, seg1)
	require.NoError(t, err)

	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 50}})
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 200}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 500}})
	require.NoError(t, reg1.WaitCatchup(ctx))
	require.Equal(t, []uint64{50, 200}, seg1.appliedTicks())

	// 2. Direct V3 (postDrainStart=60) binds while V1 is still retained.
	// sourceEntries is trimmed to <= 60; reg1.AppliedTimeTick() is capped at 59 (< 60);
	// V3 skips Stage 1 completely and subscribes Stage 2 on p1.
	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
	require.NoError(t, err)
	require.EqualValues(t, 59, reg1.AppliedTimeTick(), "unbridged Stage-1 registration must cap AppliedTimeTick at postDrainStart-1")

	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, mgr.callCount("p0"), "post-drain Prepare must skip Stage 1 completely")
	require.Equal(t, 1, mgr.callCount("p1"))

	tgtStream := mgr.stream("p1")
	tgtStream.mu.Lock()
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	// Inclusive ts == postDrainStart (60) on S still applies to Stage-1 seg1, while ts > 60 on S is ignored.
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 60}})
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 61}})

	// On Stage-2 target T1, ts <= 60 is ignored while ts > 60 buffers only in b.entries.
	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 60}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 75}})

	seg3 := &fakeSegment{id: 602, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3, err := buf.RegisterSegment(ctx, tgtVC, seg3)
	require.NoError(t, err)
	require.NoError(t, reg3.WaitCatchup(ctx))
	require.Equal(t, []uint64{70}, seg3.appliedTicks(), "Stage-2 registration must drain only Stage-2 entries")
	require.EqualValues(t, 75, reg3.AppliedTimeTick())
	require.EqualValues(t, 59, reg1.AppliedTimeTick())

	vb := buf.channels[tgtVC]
	vb.mu.Lock()
	require.Equal(t, 2, len(vb.sourceEntries), "sourceEntries must hold only S entries <= postDrainStart (50, 60)")
	require.Equal(t, 1, len(vb.entries), "entries must hold only T_i entries > postDrainStart (70)")
	vb.mu.Unlock()

	reg1.Unregister()
	reg3.Unregister()
	v1Guard.Release()
	v3Guard.Release()
}

func TestBufferSplitSourceStage1FailureDoesNotPoisonPostDrainV3(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_7v0"
	tgtVC := "p1_7v1"

	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)

	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
	require.NoError(t, err)
	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)

	seg1 := &fakeSegment{id: 701, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg1, err := buf.RegisterSegment(ctx, tgtVC, seg1)
	require.NoError(t, err)

	seg3 := &fakeSegment{id: 702, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3, err := buf.RegisterSegment(ctx, tgtVC, seg3)
	require.NoError(t, err)

	// Fail Stage-1 source stream while both V1 and post-drain V3 are active.
	srcErr := wal.ErrTransformLogStartPointTruncated
	mgr.stream("p0").failStream(srcErr)

	require.ErrorIs(t, reg1.WaitCatchup(ctx), srcErr)
	retryable, prepErr := v1Guard.Prepare(ctx)
	require.False(t, retryable)
	require.ErrorIs(t, prepErr, srcErr)
	_, regErr := buf.RegisterSegment(ctx, tgtVC, &fakeSegment{id: 703, vchannel: tgtVC, partitionID: 1, startAfter: 15})
	require.ErrorIs(t, regErr, srcErr)

	// Post-drain V3 remains healthy and keeps serving Stage-2 events and registrations.
	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)
	tgtStream := mgr.stream("p1")
	tgtStream.mu.Lock()
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()
	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 75}})
	require.NoError(t, reg3.WaitCatchup(ctx))
	require.Equal(t, []uint64{70}, seg3.appliedTicks())
	require.NoError(t, v3Guard.WaitTransformVisible(ctx, 75))

	seg3Late := &fakeSegment{id: 704, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3Late, err := buf.RegisterSegment(ctx, tgtVC, seg3Late)
	require.NoError(t, err)
	require.NoError(t, reg3Late.WaitCatchup(ctx))
	require.Equal(t, []uint64{70}, seg3Late.appliedTicks())

	reg1.Unregister()
	reg3.Unregister()
	reg3Late.Unregister()
	v1Guard.Release()
	v3Guard.Release()
}

func TestBufferSplitSourceBridgingViaEntryPastSwitchAndPostSwitchSegment(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_8v0"
	tgtVC := "p1_8v1"

	cutoverGuard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            50,
	}))
	require.NoError(t, err)

	prepDone := make(chan error, 1)
	go func() {
		_, err := cutoverGuard.Prepare(ctx)
		prepDone <- err
	}()

	require.Eventually(t, func() bool {
		s := mgr.stream("p0")
		return s != nil && len(s.subscriptionVChannels()) == 1
	}, 2*time.Second, time.Millisecond)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	// Pre-switch segment starts in Stage 1; post-switch segment starts directly in Stage 2.
	preSeg := &fakeSegment{id: 801, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	preReg, err := buf.RegisterSegment(ctx, tgtVC, preSeg)
	require.NoError(t, err)
	postSeg := &fakeSegment{id: 802, vchannel: tgtVC, partitionID: 1, startAfter: 50}
	postReg, err := buf.RegisterSegment(ctx, tgtVC, postSeg)
	require.NoError(t, err)

	// S emits 30, then an entry at 55 > switchTick (50), finishing Stage 1 and advancing visibility to 50.
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 30}})
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 55}})
	require.NoError(t, <-prepDone)
	require.NoError(t, cutoverGuard.WaitTransformVisible(ctx, 50))

	tgtStream := mgr.stream("p1")
	tgtStream.mu.Lock()
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 65}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 70}})

	require.NoError(t, preReg.WaitCatchup(ctx))
	require.NoError(t, postReg.WaitCatchup(ctx))
	require.Equal(t, []uint64{30, 65}, preSeg.appliedTicks())
	require.Equal(t, []uint64{65}, postSeg.appliedTicks())

	preReg.Unregister()
	postReg.Unregister()
	cutoverGuard.Release()
}

func TestBufferSplitSourcePaginatedDrainRetentionTrimAndQueuedTargetHandoff(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_9v0"
	tgtVC := "p1_9v1"

	// 1. Bind two prewarm guards (start=10 and start=300) and pre-buffer >256 entries on S
	// so late registration exercises multi-page Stage-1 catchup and guard release trims sourceEntries.
	g10, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = g10.Prepare(ctx)
	require.NoError(t, err)

	g300, err := buf.Bind(splitQueryView(tgtVC, 300, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 300,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	for tick := uint64(11); tick <= 320; tick++ {
		srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: tick}})
	}
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 320}})

	seg := &fakeSegment{id: 901, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
	require.NoError(t, err)
	require.NoError(t, reg.WaitCatchup(ctx))
	require.Len(t, seg.appliedTicks(), 310)

	// Releasing g10 trims sourceEntries <= 300 while keeping 301..320.
	g10.Release()
	vb := buf.channels[tgtVC]
	vb.mu.Lock()
	require.Len(t, vb.sourceEntries, 20)
	// Pre-seed a Stage-2 target entry (> switchTick 350) so finishSourceLocked promotes
	// reg from sourceLive into pending to drain b.entries before entering Stage-2 live.
	vb.entries = append(vb.entries, &streamingpb.TransformLogEntry{TimeTick: 360})
	vb.mu.Unlock()

	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 350}})
	cutoverGuard, err := buf.Bind(splitQueryView(tgtVC, 300, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 300,
		SwitchTimetick:            350,
	}))
	require.NoError(t, err)
	_, err = cutoverGuard.Prepare(ctx)
	require.NoError(t, err)

	tgtStream := mgr.stream("p1")
	tgtStream.mu.Lock()
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 370}})
	require.Eventually(t, func() bool {
		ticks := seg.appliedTicks()
		return len(ticks) == 311 && ticks[len(ticks)-1] == 360 && reg.AppliedTimeTick() >= 370
	}, 2*time.Second, time.Millisecond)

	reg.Unregister()
	g300.Release()
	cutoverGuard.Release()
}

func TestBufferSplitSourceDrainingFailuresAndSubscribeErrors(t *testing.T) {
	ctx := t.Context()

	// Case 1: Unrecoverable Subscribe error on Stage-1 source stream fails non-post-drain buffer.
	t.Run("unrecoverable_source_subscribe_error", func(t *testing.T) {
		mgr := newFakeStreamManager()
		s0 := newFakeStream()
		s0.subscribeErr = wal.ErrTransformLogVChannelUnavailable
		mgr.streams["p0"] = s0

		buf := New(mgr, 1)
		defer buf.Close()

		g, err := buf.Bind(splitQueryView("p1_10v1", 10, &viewpb.SplitSource{
			ParentVchannel: "p0_10v0",
			SwitchTimetick: 0,
		}))
		require.NoError(t, err)
		defer g.Release()

		retryable, prepErr := g.Prepare(ctx)
		require.False(t, retryable)
		require.ErrorIs(t, prepErr, wal.ErrTransformLogVChannelUnavailable)
	})

	// Case 2: Already-terminated source stream observed at Prepare fails non-post-drain buffer.
	t.Run("already_failed_source_stream_on_prepare", func(t *testing.T) {
		mgr := newFakeStreamManager()
		s0 := newFakeStream()
		s0.failStream(wal.ErrTransformLogStartPointTruncated)
		mgr.streams["p0"] = s0

		buf := New(mgr, 1)
		defer buf.Close()

		g, err := buf.Bind(splitQueryView("p1_11v1", 10, &viewpb.SplitSource{
			ParentVchannel: "p0_11v0",
			SwitchTimetick: 0,
		}))
		require.NoError(t, err)
		defer g.Release()

		retryable, prepErr := g.Prepare(ctx)
		require.False(t, retryable)
		require.ErrorIs(t, prepErr, wal.ErrTransformLogStartPointTruncated)
	})

	// Case 3: During Draining (switchTimeTick > 0), Prepare context timeout is retryable,
	// whereas Stage-1 source stream failure fails the whole buffer and unblocks Prepare.
	t.Run("draining_prepare_timeout_and_source_failure", func(t *testing.T) {
		mgr := newFakeStreamManager()
		buf := New(mgr, 1)
		defer buf.Close()

		g, err := buf.Bind(splitQueryView("p1_12v1", 10, &viewpb.SplitSource{
			ParentVchannel: "p0_12v0",
			SwitchTimetick: 50,
		}))
		require.NoError(t, err)
		defer g.Release()

		shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		retryable, prepErr := g.Prepare(shortCtx)
		require.True(t, retryable)
		require.ErrorIs(t, prepErr, context.DeadlineExceeded)

		seg := &fakeSegment{id: 1201, vchannel: "p1_12v1", partitionID: 1, startAfter: 10}
		reg, err := buf.RegisterSegment(ctx, "p1_12v1", seg)
		require.NoError(t, err)
		defer reg.Unregister()

		prepDone := make(chan error, 1)
		go func() {
			_, err := g.Prepare(ctx)
			prepDone <- err
		}()

		time.Sleep(15 * time.Millisecond)
		mgr.stream("p0").failStream(wal.ErrTransformLogStartPointTruncated)

		require.ErrorIs(t, <-prepDone, wal.ErrTransformLogStartPointTruncated)
		require.ErrorIs(t, reg.WaitCatchup(ctx), wal.ErrTransformLogStartPointTruncated)
	})
}

func TestBufferSplitSourceMultiReplicaPostDrainThenCutoverGapResubscribe(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_13v0"
	tgtVC := "p1_13v1"

	// 1. Replica 1 binds and prepares V1 prewarm view (startFrom = 10, switchTick = 0).
	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            0,
	}))
	require.NoError(t, err)
	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()

	seg1 := &fakeSegment{id: 1301, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg1, err := buf.RegisterSegment(ctx, tgtVC, seg1)
	require.NoError(t, err)
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 30}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 40}})
	require.NoError(t, reg1.WaitCatchup(ctx))
	require.Equal(t, []uint64{30}, seg1.appliedTicks())

	// 2. Replica 2 binds and prepares post-drain V3 (parentVC = "", postDrainStart = 200),
	// opening Stage-2 subscription #1 on p1 at StartAfterTimeTick = 200.
	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 200, nil))
	require.NoError(t, err)
	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)

	tgtStream := mgr.stream("p1")
	require.NotNil(t, tgtStream)
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 1)
	require.EqualValues(t, 200, tgtStream.subscriptions[0].StartAfterTimeTick)
	oldTgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	seg3 := &fakeSegment{id: 1303, vchannel: tgtVC, partitionID: 1, startAfter: 200}
	reg3, err := buf.RegisterSegment(ctx, tgtVC, seg3)
	require.NoError(t, err)

	oldTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 210}})
	oldTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 220}})
	oldTgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 230}})
	require.NoError(t, reg3.WaitCatchup(ctx))
	require.Equal(t, []uint64{210, 220}, seg3.appliedTicks())
	require.NoError(t, v3Guard.WaitTransformVisible(ctx, 230))

	// 3. Replica 1 binds V2 cutover view (parentVC = srcVC, switchTick = 100, startFrom = 10).
	// Because Stage-2 was opened at 200 > 100, Bind(V2) must invalidate the partial subscription
	// so Prepare(V2) re-subscribes from switchTick = 100 and delivers (100, 200] target deletes!
	v2Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel:            srcVC,
		GrowingStartAfterTimetick: 10,
		SwitchTimetick:            100,
	}))
	require.NoError(t, err)

	// Stale events / SyncUp from the superseded Stage-2 handler must be ignored.
	oldTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 225}})
	oldTgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 240}})

	// V3 remains completely unaffected at 230, while V2 visibility at 150 must wait for (100, 200] replay!
	require.NoError(t, v3Guard.WaitTransformVisible(ctx, 230))
	shortVisCtx, cancelShort := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancelShort()
	require.ErrorIs(t, v2Guard.WaitTransformVisible(shortVisCtx, 150), context.DeadlineExceeded)

	prepDone := make(chan error, 1)
	go func() {
		_, err := v2Guard.Prepare(ctx)
		prepDone <- err
	}()

	// Complete Stage-1 source S up to switchTick = 100.
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 80}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 100}})
	require.NoError(t, <-prepDone)

	// Verify Stage-2 re-subscribed on p1 from StartAfterTimeTick = 100!
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 2)
	require.EqualValues(t, 100, tgtStream.subscriptions[1].StartAfterTimeTick)
	newTgtHandler := tgtStream.subscriptions[1].Handler
	tgtStream.mu.Unlock()

	// Also register a fresh V2 segment (startAfter = 10) during the replay to verify pending catchup order.
	seg2 := &fakeSegment{id: 1302, vchannel: tgtVC, partitionID: 1, startAfter: 10}
	reg2, err := buf.RegisterSegment(ctx, tgtVC, seg2)
	require.NoError(t, err)

	// Deliver (100, 200] deletes (120, 180), re-deliver (210, 220) from WAL replay, then new delete 240 + SyncUp(250).
	newTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 120}})
	newTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 180}})
	require.NoError(t, v2Guard.WaitTransformVisible(ctx, 180))
	newTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 210}})
	newTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 220}})
	newTgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 240}})
	newTgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 250}})

	require.NoError(t, reg2.WaitCatchup(ctx))
	require.NoError(t, v2Guard.WaitTransformVisible(ctx, 250))
	require.NoError(t, v3Guard.WaitTransformVisible(ctx, 250))
	require.NoError(t, reg1.WaitTransformVisible(ctx, 250))

	// Both V1/V2 segments received every Stage-1 and Stage-2 delete in strictly ascending order without duplicates.
	require.Equal(t, []uint64{30, 80, 120, 180, 210, 220, 240}, seg1.appliedTicks())
	require.Equal(t, []uint64{30, 80, 120, 180, 210, 220, 240}, seg2.appliedTicks())
	// Replica 2's post-drain V3 segment ignored <= 200 and never re-applied 210/220.
	require.Equal(t, []uint64{210, 220, 240}, seg3.appliedTicks())

	// Verify b.entries remained strictly sorted without duplicates.
	vb := buf.channels[tgtVC]
	vb.mu.Lock()
	gotTicks := make([]uint64, len(vb.entries))
	for i, e := range vb.entries {
		gotTicks[i] = e.GetTimeTick()
	}
	vb.mu.Unlock()
	require.Equal(t, []uint64{120, 180, 210, 220, 240}, gotTicks)

	reg1.Unregister()
	reg2.Unregister()
	reg3.Unregister()
	v1Guard.Release()
	v2Guard.Release()
	v3Guard.Release()
}

func TestBufferSplitSourceInFlightPostDrainSubscribeSupersededByCutover(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	p1 := newFakeStream()
	p1.subscribeStarted = make(chan struct{}, 1)
	p1.subscribeRelease = make(chan struct{})
	mgr.streams["p1"] = p1

	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_14v0"
	tgtVC := "p1_14v1"

	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel: srcVC,
		SwitchTimetick: 0,
	}))
	require.NoError(t, err)
	defer v1Guard.Release()
	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)
	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 120}})

	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 200, nil))
	require.NoError(t, err)
	defer v3Guard.Release()

	v3Done := make(chan error, 1)
	go func() {
		_, prepErr := v3Guard.Prepare(ctx)
		v3Done <- prepErr
	}()
	<-p1.subscribeStarted

	// While V3's Subscribe(startAfter=200) is in-flight, V2 binds with switchTick=100 < 200.
	v2Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
		ParentVchannel: srcVC,
		SwitchTimetick: 100,
	}))
	require.NoError(t, err)
	defer v2Guard.Release()

	// Unblock p1.Subscribe: V3.Prepare must transparently retry at startAfter=100 without failing!
	close(p1.subscribeRelease)
	require.NoError(t, <-v3Done)
	_, err = v2Guard.Prepare(ctx)
	require.NoError(t, err)

	p1.mu.Lock()
	require.Len(t, p1.subscriptions, 2)
	require.EqualValues(t, 200, p1.subscriptions[0].StartAfterTimeTick)
	require.EqualValues(t, 100, p1.subscriptions[1].StartAfterTimeTick)
	p1.mu.Unlock()
}

func TestBufferSplitSourceLaterPostDrainViewsNeverRaisePostDrainBoundary(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_15v0"
	tgtVC := "p1_15v1"

	// 1. V1 prewarm view (start=50, switch=0) subscribes Stage 1 on p0.
	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 50, &viewpb.SplitSource{
		ParentVchannel: srcVC,
		SwitchTimetick: 0,
	}))
	require.NoError(t, err)
	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)

	srcStream := mgr.stream("p0")
	srcStream.mu.Lock()
	srcHandler := srcStream.subscriptions[0].Handler
	srcStream.mu.Unlock()
	seg1 := &fakeSegment{id: 1501, vchannel: tgtVC, partitionID: 1, startAfter: 50}
	reg1, err := buf.RegisterSegment(ctx, tgtVC, seg1)
	require.NoError(t, err)
	srcHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 55}})
	srcHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 55}})
	require.NoError(t, reg1.WaitCatchup(ctx))

	// 2. V3 post-drain view (start=60) binds, prepares Stage 2 on p1, and catches up seg3a to 75.
	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
	require.NoError(t, err)
	defer v3Guard.Release()
	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)

	tgtStream := mgr.stream("p1")
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 1)
	require.EqualValues(t, 60, tgtStream.subscriptions[0].StartAfterTimeTick)
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	seg3a := &fakeSegment{id: 1502, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3a, err := buf.RegisterSegment(ctx, tgtVC, seg3a)
	require.NoError(t, err)
	defer reg3a.Unregister()
	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 75}})
	require.NoError(t, reg3a.WaitCatchup(ctx))
	require.Equal(t, []uint64{70}, seg3a.appliedTicks())

	// 3. V4 later regular view (start=90) binds while V1 (50) and V3 (60) still coexist.
	// V4 MUST NOT raise postDrainStart above 60!
	v4Guard, err := buf.Bind(splitQueryView(tgtVC, 90, nil))
	require.NoError(t, err)
	defer v4Guard.Release()

	// A target delete at ts=85 in (60, 90] followed by SyncUp(95) MUST be stored and
	// applied to V3's live segment seg3a before visibility advances to 95.
	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 85}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 95}})
	require.NoError(t, v3Guard.WaitTransformVisible(ctx, 95))
	require.Equal(t, []uint64{70, 85}, seg3a.appliedTicks())
	require.GreaterOrEqual(t, reg3a.AppliedTimeTick(), uint64(95))

	// 4. Late V3 segment seg3b (startAfter=60) registered while V1, V3, V4 coexist
	// MUST route to Stage 2 (target T), apply 70 and 85, and catch up without hanging.
	seg3b := &fakeSegment{id: 1503, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3b, err := buf.RegisterSegment(ctx, tgtVC, seg3b)
	require.NoError(t, err)
	defer reg3b.Unregister()
	require.NoError(t, reg3b.WaitCatchup(ctx))
	require.Equal(t, []uint64{70, 85}, seg3b.appliedTicks())

	// 5. Releasing V1 while V3 (60) and V4 (90) remain MUST finish Stage 1 immediately,
	// close p0 stream, and exit dual-stage mode once reg1 is unregistered.
	v1Guard.Release()
	select {
	case <-srcStream.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected parent p0 stream to close after V1 release while V3 and V4 remain")
	}
	reg1.Unregister()

	vb := buf.channels[tgtVC]
	vb.mu.Lock()
	leftDualStage := vb.sourceVChannel == "" && vb.postDrainStart == 0 && vb.sourceDone
	vb.mu.Unlock()
	require.True(t, leftDualStage, "buffer must exit dual-stage mode once Stage 1 finished and no pre-drain guard/registration remains")

	// 6. Another late V3 segment seg3c (startAfter=60) registered after Stage 1 finished
	// MUST also route to Stage 2 and apply 70 and 85 cleanly.
	seg3c := &fakeSegment{id: 1504, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3c, err := buf.RegisterSegment(ctx, tgtVC, seg3c)
	require.NoError(t, err)
	defer reg3c.Unregister()
	require.NoError(t, reg3c.WaitCatchup(ctx))
	require.Equal(t, []uint64{70, 85}, seg3c.appliedTicks())
}

func TestBufferSplitSourceV3AndV4BoundBeforeTargetPreparePreservesV3Range(t *testing.T) {
	ctx := t.Context()
	mgr := newFakeStreamManager()
	buf := New(mgr, 2)
	defer buf.Close()

	srcVC := "p0_16v0"
	tgtVC := "p1_16v1"

	// 1. V1 prewarm (start=50) binds and prepares on p0.
	v1Guard, err := buf.Bind(splitQueryView(tgtVC, 50, &viewpb.SplitSource{
		ParentVchannel: srcVC,
		SwitchTimetick: 0,
	}))
	require.NoError(t, err)

	_, err = v1Guard.Prepare(ctx)
	require.NoError(t, err)
	srcStream := mgr.stream("p0")
	require.NotNil(t, srcStream)

	// Register a pending Stage-1 segment (no SyncUp on p0 yet) to also test
	// v1Guard.Release() followed by reg1.Unregister() teardown ordering.
	seg1 := &fakeSegment{id: 1601, vchannel: tgtVC, partitionID: 1, startAfter: 50}
	reg1, err := buf.RegisterSegment(ctx, tgtVC, seg1)
	require.NoError(t, err)

	// 2. Both V3 (start=60) and V4 (start=90) bind BEFORE any target-T Prepare runs!
	v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
	require.NoError(t, err)
	defer v3Guard.Release()

	v4Guard, err := buf.Bind(splitQueryView(tgtVC, 90, nil))
	require.NoError(t, err)
	defer v4Guard.Release()

	// V4 prepares first: target subscription MUST still start at 60 (earliest post-drain cursor), NOT 90!
	_, err = v4Guard.Prepare(ctx)
	require.NoError(t, err)
	_, err = v3Guard.Prepare(ctx)
	require.NoError(t, err)

	tgtStream := mgr.stream("p1")
	require.NotNil(t, tgtStream)
	tgtStream.mu.Lock()
	require.Len(t, tgtStream.subscriptions, 1)
	require.EqualValues(t, 60, tgtStream.subscriptions[0].StartAfterTimeTick)
	tgtHandler := tgtStream.subscriptions[0].Handler
	tgtStream.mu.Unlock()

	seg3 := &fakeSegment{id: 1602, vchannel: tgtVC, partitionID: 1, startAfter: 60}
	reg3, err := buf.RegisterSegment(ctx, tgtVC, seg3)
	require.NoError(t, err)
	defer reg3.Unregister()

	tgtHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 75}})
	tgtHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 95}})
	require.NoError(t, reg3.WaitCatchup(ctx))
	require.Equal(t, []uint64{75}, seg3.appliedTicks())

	// Release V1 while reg1 is still pending, then Unregister reg1: Stage 1 must finish and close p0.
	v1Guard.Release()
	reg1.Unregister()
	select {
	case <-srcStream.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected parent p0 stream to close once V1 guard and pending reg1 are released")
	}
}

// callbackLockedStream models EventStream.recvLoop + checkpointEventHandler.mu:
// delivering any event holds streamLock across Handler.Handle, and closing any
// subscription on the same physical stream acquires streamLock (so synchronous
// sub.Close() from inside Handle deadlocks deterministically).
type callbackLockedStream struct {
	*fakeStream
	streamLock sync.Mutex
	subsMu     sync.Mutex
	subs       []*callbackLockedSub
}

type callbackLockedSub struct {
	stream   *callbackLockedStream
	id       int64
	vchannel string
	handler  wal.TransformLogEventHandler
	closed   atomic.Bool
}

func (s *callbackLockedSub) ID() int64        { return s.id }
func (s *callbackLockedSub) VChannel() string { return s.vchannel }
func (s *callbackLockedSub) Close() error {
	s.stream.streamLock.Lock()
	defer s.stream.streamLock.Unlock()
	s.closed.Store(true)
	return nil
}

func (s *callbackLockedSub) deliver(ev wal.TransformLogStreamEvent) {
	s.stream.streamLock.Lock()
	defer s.stream.streamLock.Unlock()
	if s.closed.Load() {
		return
	}
	s.handler.Handle(ev)
}

func (s *callbackLockedStream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	raw, err := s.fakeStream.Subscribe(ctx, opt)
	if err != nil {
		return nil, err
	}
	wrapped := &callbackLockedSub{
		stream:   s,
		id:       raw.ID(),
		vchannel: opt.VChannel,
		handler:  opt.Handler,
	}
	s.subsMu.Lock()
	s.subs = append(s.subs, wrapped)
	s.subsMu.Unlock()
	return wrapped, nil
}

func (s *callbackLockedStream) subAt(idx int) *callbackLockedSub {
	s.subsMu.Lock()
	defer s.subsMu.Unlock()
	return s.subs[idx]
}

type callbackLockStreamManager struct {
	mu      sync.Mutex
	streams map[string]*callbackLockedStream
}

func newCallbackLockStreamManager() *callbackLockStreamManager {
	return &callbackLockStreamManager{streams: make(map[string]*callbackLockedStream)}
}

func (m *callbackLockStreamManager) AcquireStream(_ context.Context, pchannel string) (wal.TransformLogStream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.streams[pchannel]
	if st == nil {
		st = &callbackLockedStream{fakeStream: newFakeStream()}
		m.streams[pchannel] = st
	}
	return st, nil
}

func (m *callbackLockStreamManager) stream(pchannel string) *callbackLockedStream {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.streams[pchannel]
}

func TestBufferSplitSourceApplyFailureInCallbackDoesNotDeadlockSubscriptionClose(t *testing.T) {
	ctx := t.Context()

	t.Run("source_entry_at_switch_timetick_with_failing_apply", func(t *testing.T) {
		mgr := newCallbackLockStreamManager()
		buf := New(mgr, 2)
		defer buf.Close()

		srcVC := "p0_17v0"
		tgtVC := "p1_17v1"

		prewarmGuard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
			ParentVchannel: srcVC,
			SwitchTimetick: 0,
		}))
		require.NoError(t, err)
		defer prewarmGuard.Release()
		_, err = prewarmGuard.Prepare(ctx)
		require.NoError(t, err)

		srcSub := mgr.stream("p0").subAt(0)
		seg := &fakeSegment{id: 1701, vchannel: tgtVC, partitionID: 1, startAfter: 10}
		reg, err := buf.RegisterSegment(ctx, tgtVC, seg)
		require.NoError(t, err)
		defer reg.Unregister()

		// Move seg into sourceLive.
		srcSub.deliver(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 20}})
		require.NoError(t, reg.WaitCatchup(ctx))

		// Bind cutover with switchTick = 50 while seg is in sourceLive.
		cutoverGuard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
			ParentVchannel: srcVC,
			SwitchTimetick: 50,
		}))
		require.NoError(t, err)
		defer cutoverGuard.Release()

		// Inject apply error and deliver source entry at ts == switchTimeTick (50).
		seg.mu.Lock()
		seg.err = errors.New("apply failed at switch timetick")
		seg.mu.Unlock()

		delivered := make(chan struct{})
		go func() {
			srcSub.deliver(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 50}})
			close(delivered)
		}()

		select {
		case <-delivered:
		case <-time.After(2 * time.Second):
			t.Fatal("onSourceEntry deadlocked closing source subscription on stream callback goroutine")
		}

		require.Eventually(t, func() bool {
			return srcSub.closed.Load()
		}, 2*time.Second, time.Millisecond)
		select {
		case <-mgr.stream("p0").Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected parent p0 stream to close asynchronously after finishing Stage 1")
		}
	})

	t.Run("same_pchannel_stage2_apply_failure_finishes_source_asynchronously", func(t *testing.T) {
		mgr := newCallbackLockStreamManager()
		buf := New(mgr, 2)
		defer buf.Close()

		// Both source and target share physical stream "p0".
		srcVC := "p0_18v0"
		tgtVC := "p0_18v1"

		v1Guard, err := buf.Bind(splitQueryView(tgtVC, 10, &viewpb.SplitSource{
			ParentVchannel: srcVC,
			SwitchTimetick: 0,
		}))
		require.NoError(t, err)
		_, err = v1Guard.Prepare(ctx)
		require.NoError(t, err)
		srcSub := mgr.stream("p0").subAt(0)

		v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
		require.NoError(t, err)
		defer v3Guard.Release()
		_, err = v3Guard.Prepare(ctx)
		require.NoError(t, err)
		tgtSub := mgr.stream("p0").subAt(1)

		seg3 := &fakeSegment{id: 1801, vchannel: tgtVC, partitionID: 1, startAfter: 60}
		reg3, err := buf.RegisterSegment(ctx, tgtVC, seg3)
		require.NoError(t, err)
		defer reg3.Unregister()
		tgtSub.deliver(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 65}})
		require.NoError(t, reg3.WaitCatchup(ctx))

		// Keep retentionStart pinned below postDrainStart (60) via a Stage-2 pending
		// registration whose startFrom=20 (after forcing sourceDone=false with V1 released
		// by placing a pending pin at 20 before releasing V1).
		segPin := &fakeSegment{id: 1802, vchannel: tgtVC, partitionID: 1, startAfter: 20}
		regPin, err := buf.RegisterSegment(ctx, tgtVC, segPin)
		require.NoError(t, err)
		defer regPin.Unregister()
		v1Guard.Release()

		// Remove regPin under vb.mu just before delivering Stage-2 entry on p0 where seg3.apply fails,
		// so removeRegistration(reg3, true) inside onStreamEntry observes retentionStart >= 60 and
		// closes srcSub on the SAME p0 callbackLockedStream.
		vb := buf.channels[tgtVC]
		vb.mu.Lock()
		delete(vb.pending, regPin.(*registration))
		vb.mu.Unlock()

		seg3.mu.Lock()
		seg3.err = errors.New("stage-2 apply failed")
		seg3.mu.Unlock()

		delivered := make(chan struct{})
		go func() {
			tgtSub.deliver(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})
			close(delivered)
		}()

		select {
		case <-delivered:
		case <-time.After(2 * time.Second):
			t.Fatal("onStreamEntry deadlocked closing same-pchannel source subscription on callback goroutine")
		}
		require.Eventually(t, func() bool {
			return srcSub.closed.Load()
		}, 2*time.Second, time.Millisecond)
	})
}

func TestBufferSplitSourceBindEarlierViewWithoutPrepareAutoResubscribesStage2(t *testing.T) {
	ctx := t.Context()

	t.Run("earlier_post_drain_v3_released_without_prepare", func(t *testing.T) {
		mgr := newFakeStreamManager()
		buf := New(mgr, 2)
		defer buf.Close()

		srcVC := "p0_19v0"
		tgtVC := "p1_19v1"

		// 1. Retain V1 (start=30, switch=0) on Stage 1.
		v1Guard, err := buf.Bind(splitQueryView(tgtVC, 30, &viewpb.SplitSource{
			ParentVchannel: srcVC,
			SwitchTimetick: 0,
		}))
		require.NoError(t, err)
		defer v1Guard.Release()
		_, err = v1Guard.Prepare(ctx)
		require.NoError(t, err)

		// 2. V4 (start=90, post-drain) prepares Stage 2 at 90 and serves live deletes.
		v4Guard, err := buf.Bind(splitQueryView(tgtVC, 90, nil))
		require.NoError(t, err)
		defer v4Guard.Release()
		_, err = v4Guard.Prepare(ctx)
		require.NoError(t, err)

		tgtStream := mgr.stream("p1")
		require.NotNil(t, tgtStream)
		tgtStream.mu.Lock()
		require.Len(t, tgtStream.subscriptions, 1)
		require.EqualValues(t, 90, tgtStream.subscriptions[0].StartAfterTimeTick)
		oldHandler := tgtStream.subscriptions[0].Handler
		tgtStream.mu.Unlock()

		seg4 := &fakeSegment{id: 1904, vchannel: tgtVC, partitionID: 1, startAfter: 90}
		reg4, err := buf.RegisterSegment(ctx, tgtVC, seg4)
		require.NoError(t, err)
		defer reg4.Unregister()

		oldHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 95}})
		oldHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 100}})
		require.NoError(t, reg4.WaitCatchup(ctx))
		require.NoError(t, v4Guard.WaitTransformVisible(ctx, 100))
		require.Equal(t, []uint64{95}, seg4.appliedTicks())

		// 3. Earlier post-drain V3 (start=60) binds and immediately releases WITHOUT calling Prepare!
		v3Guard, err := buf.Bind(splitQueryView(tgtVC, 60, nil))
		require.NoError(t, err)
		v3Guard.Release()

		// Buffer must automatically resubscribe Stage 2 from 60 without waiting for V3.Prepare().
		require.Eventually(t, func() bool {
			tgtStream.mu.Lock()
			defer tgtStream.mu.Unlock()
			return len(tgtStream.subscriptions) == 2
		}, 2*time.Second, time.Millisecond)

		tgtStream.mu.Lock()
		require.EqualValues(t, 60, tgtStream.subscriptions[1].StartAfterTimeTick)
		newHandler := tgtStream.subscriptions[1].Handler
		tgtStream.mu.Unlock()

		// Deliver replay + new entry > 100 on replacement subscription; V4 keeps receiving deletes and advancing visibility.
		newHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 70}})
		newHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 95}})
		newHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 115}})
		newHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 120}})

		require.NoError(t, v4Guard.WaitTransformVisible(ctx, 120))
		require.Equal(t, []uint64{95, 115}, seg4.appliedTicks())
	})

	t.Run("cutover_v2_released_without_prepare_while_v4_serving", func(t *testing.T) {
		mgr := newFakeStreamManager()
		buf := New(mgr, 2)
		defer buf.Close()

		srcVC := "p0_20v0"
		tgtVC := "p1_20v1"

		v1Guard, err := buf.Bind(splitQueryView(tgtVC, 30, &viewpb.SplitSource{
			ParentVchannel: srcVC,
			SwitchTimetick: 0,
		}))
		require.NoError(t, err)
		defer v1Guard.Release()
		_, err = v1Guard.Prepare(ctx)
		require.NoError(t, err)

		v4Guard, err := buf.Bind(splitQueryView(tgtVC, 90, nil))
		require.NoError(t, err)
		defer v4Guard.Release()
		_, err = v4Guard.Prepare(ctx)
		require.NoError(t, err)

		tgtStream := mgr.stream("p1")
		tgtStream.mu.Lock()
		oldHandler := tgtStream.subscriptions[0].Handler
		tgtStream.mu.Unlock()

		seg4 := &fakeSegment{id: 2004, vchannel: tgtVC, partitionID: 1, startAfter: 90}
		reg4, err := buf.RegisterSegment(ctx, tgtVC, seg4)
		require.NoError(t, err)
		defer reg4.Unregister()
		oldHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 100}})
		require.NoError(t, reg4.WaitCatchup(ctx))

		// Cutover V2 (switchTick=50 < 90) binds and releases WITHOUT calling Prepare.
		v2Guard, err := buf.Bind(splitQueryView(tgtVC, 30, &viewpb.SplitSource{
			ParentVchannel: srcVC,
			SwitchTimetick: 50,
		}))
		require.NoError(t, err)
		v2Guard.Release()

		require.Eventually(t, func() bool {
			tgtStream.mu.Lock()
			defer tgtStream.mu.Unlock()
			return len(tgtStream.subscriptions) == 2
		}, 2*time.Second, time.Millisecond)

		tgtStream.mu.Lock()
		require.EqualValues(t, 50, tgtStream.subscriptions[1].StartAfterTimeTick)
		newHandler := tgtStream.subscriptions[1].Handler
		tgtStream.mu.Unlock()

		newHandler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: 115}})
		newHandler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: 120}})
		require.NoError(t, v4Guard.WaitTransformVisible(ctx, 120))
		require.Equal(t, []uint64{115}, seg4.appliedTicks())
	})
}
