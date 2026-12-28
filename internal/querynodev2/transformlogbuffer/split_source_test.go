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
	"testing"
	"time"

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
