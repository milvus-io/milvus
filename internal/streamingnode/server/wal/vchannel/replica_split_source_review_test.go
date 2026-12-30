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
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type boundedFakeTransformStream struct {
	entries  []uint64
	syncTick uint64
	done     chan struct{}
	lastOpt  wal.TransformLogSubscriptionOption
	mu       sync.Mutex
}

type testNoopTransformSub struct{ vc string }

func (s testNoopTransformSub) ID() int64        { return 0 }
func (s testNoopTransformSub) VChannel() string { return s.vc }
func (s testNoopTransformSub) Close() error     { return nil }

func (s *boundedFakeTransformStream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	s.mu.Lock()
	s.lastOpt = opt
	s.mu.Unlock()
	go func() {
		for _, ts := range s.entries {
			if ctx.Err() != nil {
				return
			}
			opt.Handler.Handle(wal.TransformLogStreamEvent{Entry: &streamingpb.TransformLogEntry{TimeTick: ts}})
		}
		opt.Handler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: s.syncTick}})
	}()
	return testNoopTransformSub{vc: opt.VChannel}, nil
}

func (s *boundedFakeTransformStream) Done() <-chan struct{} { return s.done }
func (s *boundedFakeTransformStream) Error() error          { return nil }
func (s *boundedFakeTransformStream) Close() error          { return nil }

func TestSplitSourceC4FollowerNotClearedBeforeTerminalBarrierAndH4NoDeadlock(t *testing.T) {
	ctx := t.Context()
	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	t1 := "p1_99v1"
	srcVC := "p0_99v0"

	// [C4] Gate clearing ch.split.follower on doneCh closed so concurrent V3 cannot
	// drop the terminal QueryBarrier while f.observe is still running.
	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)
	enteredObserve := make(chan struct{})
	releaseObserve := make(chan struct{})
	var barrierSeen atomic.Uint64
	f := newSplitSourceFollowerInactive(
		ctx, srcVC, t1, 50, 50,
		func(_ context.Context, ev walview.VChannelResourceEvent, _ bool) {
			close(enteredObserve)
			<-releaseObserve
			if ev.QueryBarrier != nil {
				q.recordSplitFollowerEventLocked(ctx, ch, nil, func(_ context.Context, got walview.VChannelResourceEvent) bool {
					if got.QueryBarrier != nil {
						barrierSeen.Store(got.QueryBarrier.TimeTick)
					}
					return true
				}, ev)
			}
		},
		nil,
		splitSourceFollowerConfig{dataStartAfter: 50, hasDataFilter: true},
	)
	ch.split.mu.Lock()
	ch.split.follower = f
	ch.split.lastParentVC = srcVC
	ch.split.latestSwitchTick = 50
	ch.split.mu.Unlock()

	go f.start(false)
	<-enteredObserve

	// f.done and f.reachedSwitch are already true, but f.doneCh is still open
	// while f.observe is executing. A concurrent post-drain V3 update must NOT
	// clear ch.split.follower yet.
	testUpdateSplitSource(q, ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 3}}},
		Meta: &viewpb.QueryViewMeta{Vchannel: t1},
	})
	ch.split.mu.Lock()
	require.Same(t, f, ch.split.follower, "follower must remain installed until doneCh closes after observe")
	ch.split.mu.Unlock()

	close(releaseObserve)
	require.NoError(t, f.WaitSwitch(ctx))
	require.EqualValues(t, 51, barrierSeen.Load())

	// Once doneCh is closed, post-drain update cleanly clears ch.split.follower.
	testUpdateSplitSource(q, ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 4}}},
		Meta: &viewpb.QueryViewMeta{Vchannel: t1},
	})
	ch.split.mu.Lock()
	require.Nil(t, ch.split.follower)
	require.True(t, ch.split.switchReached)
	ch.split.mu.Unlock()

	// [H4] Concurrent SetSwitchTimeTick between follower publication (switchTick=0)
	// and start(eventsHeld=true) must NOT self-deadlock on q.events.
	q.events.Lock()
	var h4Barrier atomic.Uint64
	fH4 := q.newManagedSplitFollowerLocked(
		ch, srcVC, t1, nil, 60, 60, 0, nil,
		func(_ context.Context, ev walview.VChannelResourceEvent) bool {
			if ev.QueryBarrier != nil {
				h4Barrier.Store(ev.QueryBarrier.TimeTick)
			}
			return true
		},
	)
	ch.split.mu.Lock()
	ch.split.follower = fH4
	ch.split.mu.Unlock()
	// Simulate concurrent Acquire raising SwitchTimetick to 60 before start(true).
	fH4.SetSwitchTimeTick(60)
	fH4.start(true)
	q.events.Unlock()
	require.NoError(t, fH4.WaitSwitch(ctx))
	require.EqualValues(t, 61, h4Barrier.Load())
}

func TestSplitParentCaptureForwardsFlushToVisibleSegment(t *testing.T) {
	ctx := t.Context()
	id := rmq.NewRmqID(1)
	flushMsg := message.NewFlushMessageBuilderV2().
		WithVChannel("p0_1v0").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 2, SegmentId: 901}).
		WithBody(&message.FlushMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(42).IntoImmutableMessage(id)
	cap := &splitParentCapture{parentTail: []message.ImmutableMessage{flushMsg}}
	view := walview.VChannelWALView{
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			Segments: []walview.VisibleSegment{{SegmentID: 901, FromSplitSource: true}},
		},
	}
	require.NoError(t, cap.applyParentTailToView(ctx, &view))
	require.True(t, view.SegmentSnapshot.Segments[0].Flushed)
	require.EqualValues(t, 42, view.SegmentSnapshot.Segments[0].FlushTimeTick)
}

func TestSplitSourceFollowerTerminalBarrierUsesUncanceledContextAndRetriesOnError(t *testing.T) {
	ctx := t.Context()
	var barrierTick atomic.Uint64
	var barrierCanceled atomic.Bool

	// Observer mirrors real queryresource/runtime.go:168 (drops events on canceled ctx).
	observe := func(evCtx context.Context, ev walview.VChannelResourceEvent) {
		if ev.QueryBarrier != nil {
			if evCtx.Err() != nil {
				barrierCanceled.Store(true)
				return
			}
			barrierTick.Store(ev.QueryBarrier.TimeTick)
		}
	}

	var handleFn func(message.ImmutableMessage) bool
	started := make(chan struct{})
	f := testNewSplitSourceFollower(ctx, "p0_1v0", "p1_1v1", 10, 0, observe, func(_ context.Context, _, _ string, _ uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		handleFn = h
		close(started)
		return &fakeSplitCloser{}, nil
	})
	<-started

	// Advance reached to 60 during Prewarm, then trigger cutover at 50 via SetSwitchTimeTick.
	tt := message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().WithTimeTick(60).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(1))
	require.True(t, handleFn(tt))
	f.SetSwitchTimeTick(50)
	require.NoError(t, f.WaitSwitch(ctx))
	require.False(t, barrierCanceled.Load())
	require.EqualValues(t, 50, barrierTick.Load())

	// Also verify handleMessage > switchTick emits terminal barrier with uncanceled ctx.
	barrierTick.Store(0)
	started2 := make(chan struct{})
	var handleFn2 func(message.ImmutableMessage) bool
	f2 := testNewSplitSourceFollower(ctx, "p0_1v0", "p1_1v1", 10, 50, observe, func(_ context.Context, _, _ string, _ uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		handleFn2 = h
		close(started2)
		return &fakeSplitCloser{}, nil
	})
	<-started2
	tt2 := message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().WithTimeTick(55).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(2))
	require.False(t, handleFn2(tt2))
	require.NoError(t, f2.WaitSwitch(ctx))
	require.False(t, barrierCanceled.Load())
	require.EqualValues(t, 50, barrierTick.Load())

	// Scanner startup error surfaces via WaitSwitch.
	fErr := testNewSplitSourceFollower(ctx, "p0_1v0", "p1_1v1", 10, 50, observe, func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		return nil, errors.New("scanner dial failed")
	})
	require.ErrorContains(t, fErr.WaitSwitch(ctx), "scanner dial failed")
}

func TestReadSplitParentTailMaterializesBoundedInserts(t *testing.T) {
	ctx := t.Context()
	q := &ReplicaQueries{
		splitSourceScanner: func(_ context.Context, _, _ string, _ uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
			go func() {
				create := message.NewCreateSegmentMessageBuilderV2().
					WithVChannel("p0_1v0").
					WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: "p1_1v1"}).
					WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 500}).
					WithBody(&message.CreateSegmentMessageBody{}).
					MustBuildMutable().WithTimeTick(20).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(1))
				ins := message.NewInsertMessageBuilderV1().
					WithVChannel("p0_1v0").
					WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: "p1_1v1"}).
					WithHeader(&message.InsertMessageHeader{
						CollectionId: 1,
						Partitions: []*messagespb.PartitionSegmentAssignment{{
							PartitionId:       10,
							SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 500},
						}},
					}).
					WithBody(&msgpb.InsertRequest{CollectionID: 1, PartitionID: 10}).
					MustBuildMutable().WithTimeTick(35).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(2))
				// Unrelated target t2 message must be skipped.
				other := message.NewCreateSegmentMessageBuilderV2().
					WithVChannel("p0_1v0").
					WithSplitTarget(&message.SplitTarget{Ordinal: 1, Vchannel: "p2_1v2"}).
					WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 501}).
					WithBody(&message.CreateSegmentMessageBody{}).
					MustBuildMutable().WithTimeTick(40).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(3))
				tt := message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().WithTimeTick(50).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(4))
				if h(create) && h(ins) && h(other) {
					h(tt)
				}
			}()
			return &fakeSplitCloser{}, nil
		},
	}

	tail, err := testReadSplitParentTail(q, ctx, "p0", "p0_1v0", "p1_1v1", 10, 50)
	require.NoError(t, err)
	require.Len(t, tail, 2)

	view := walview.VChannelWALView{
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			Segments: []walview.VisibleSegment{{
				SegmentID:  500,
				Assignment: &streamingpb.SegmentAssignmentMeta{SegmentId: 500, CheckpointTimeTick: 15},
			}},
		},
	}
	cap := &splitParentCapture{parentTail: tail, parentTailThrough: 50}
	require.NoError(t, cap.applyParentTailToView(ctx, &view))
	require.Len(t, view.SegmentSnapshot.Segments[0].Data.InsertMessages, 1)
	require.EqualValues(t, 35, view.SegmentSnapshot.Segments[0].Data.InsertMessages[0].TimeTick())
}

func TestH6CheckpointFloorTransformStartAfterIsolationAndSkipParentSummary(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_20v0"
	t1 := "p1_20v1"

	var assignments []*streamingpb.SegmentAssignmentMeta
	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").RunAndReturn(func(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		return assignments, nil
	})
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	parentStore := walsummary.NewStore(cm, "p0", 1)
	require.NoError(t, parentStore.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 150, Term: 1},
	}))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat), resource.OptChunkManager(cm))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()

	// [H6-1]: Unflushed parent segment 501 has CheckpointTimeTick == 0, CreateSegmentTimeTick == 120,
	// GrowingStartAfterTimetick == 100. Scan must start at 99 (gs - 1), NEVER 0!
	assignments = []*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           501,
		CollectionId:        20,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		CheckpointTimeTick:  0,
		Stat:                &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 120},
	}}

	var observedScanStart uint64
	q.splitSourceScanner = func(_ context.Context, _, _ string, startAfter uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		observedScanStart = startAfter
		go func() {
			if h(buildTestSplitInsertMsg(srcVC, t1, 501, 120, nil)) &&
				h(buildTestSplitInsertMsg(srcVC, t1, 501, 135, nil)) {
				tt := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
					WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
					MustBuildMutable().WithTimeTick(150).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(9))
				h(tt)
			}
		}()
		return &fakeSplitCloser{}, nil
	}

	dv2 := qviews.DataVersion{StreamingVersion: 2}
	meta := &viewpb.QueryViewMeta{
		CollectionId:                20,
		Vchannel:                    t1,
		Version:                     &viewpb.QueryViewVersion{DataVersion: dv2.IntoProto(), QueryVersion: 1},
		TransformStartAfterTimetick: 999999, // P_target space ahead of P_source: [H6-2] must NOT inflate parentStartAfter
		SplitSource:                 &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 150},
	}
	segs := map[int64]*streamingpb.SegmentAssignmentMeta{}
	cap1, err := testCaptureSplitParent(q, ctx, meta, captureGrowing, segs)
	require.NoError(t, err)
	require.NotNil(t, cap1)
	require.EqualValues(t, 99, observedScanStart, "CheckpointTimeTick==0 must floor at CreateSegmentTimeTick(120) so tailStart uses gs-1(99), never 0")
	require.EqualValues(t, 119, cap1.parentStartAfter, "P_target TransformStartAfterTimetick must not inflate P_source parentStartAfter")
	require.NotNil(t, cap1.summary)

	view := walview.VChannelWALView{
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			Segments: []walview.VisibleSegment{{
				SegmentID:       501,
				FromSplitSource: true,
				Assignment:      segs[501],
			}},
		},
	}
	require.NoError(t, cap1.applyParentTailToView(ctx, &view))
	require.Len(t, view.SegmentSnapshot.Segments[0].Data.InsertMessages, 1, "insert at <= CreateSegmentTimeTick(120) must be skipped while 135 is applied")
	require.EqualValues(t, 135, view.SegmentSnapshot.Segments[0].Data.InsertMessages[0].TimeTick())

	// [H6-2]: When all parent segments are already sealed (!hasUnsealedParent), captureSplitParent
	// skips reading P_source WALSummary (summary == nil) while keeping Stage-2 gate (switchTick == 150).
	assignments = []*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           501,
		CollectionId:        20,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
		CheckpointTimeTick:  140,
		SealedAtDataVersion: dv2.IntoProto(),
	}}
	// Corrupt P_source summary manifest on disk to prove captureSplitParent skips ReadSnapshot when !hasUnsealedParent!
	require.NoError(t, cm.Write(ctx, parentStore.ManifestKey(), []byte("corrupt-manifest")))
	segs2 := map[int64]*streamingpb.SegmentAssignmentMeta{}
	cap2, err := testCaptureSplitParent(q, ctx, meta, captureGrowing, segs2)
	require.NoError(t, err)
	require.NotNil(t, cap2, "must still return Stage-2 gate when parentTailThrough > 0")
	require.Nil(t, cap2.summary, "must skip P_source WALSummary read when !hasUnsealedParent")
	require.EqualValues(t, 150, cap2.switchTick)
	require.EqualValues(t, 150, cap2.parentTailThrough)
}

func TestH6PreSeededTrackedSegmentsGsMinusOneScanAndImmediateSwitchBarrier(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_21v0"
	t1 := "p1_21v1"

	// [H6-3c]: Direct newSplitSourceFollower with switchTick > 0 && startAfter >= switchTick
	// emits QueryBarrierEvent{TimeTick: switchTick + 1, FromSplitSource: true} when observe != nil.
	var syncBarrier uint64
	fDone := testNewSplitSourceFollower(ctx, srcVC, t1, 50, 50, func(_ context.Context, ev walview.VChannelResourceEvent) {
		if ev.QueryBarrier != nil && ev.FromSplitSource {
			syncBarrier = ev.QueryBarrier.TimeTick
		}
	}, nil)
	require.NoError(t, fDone.WaitSwitch(ctx))
	require.EqualValues(t, 51, syncBarrier)

	// [H6-3a] & [H6-3b]: Catalog segment 501 created at tick 100 (checkpoint 100 == gs) has no CreateSegment/Insert in tail,
	// only an untagged Flush(501) at tick 110; unpersisted segment 502 has CreateSegment at tick == gs(100),
	// plus a stale Delete at tick == gs(100) that must be filtered out when scanning from gs-1(99).
	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return([]*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           501,
		CollectionId:        21,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		CheckpointTimeTick:  100,
		Stat:                &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 100},
	}}, nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)

	id := rmq.NewRmqID(1)
	create502AtGs := message.NewCreateSegmentMessageBuilderV2().
		WithVChannel(srcVC).
		WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 21, PartitionId: 2, SegmentId: 502}).
		WithBody(&message.CreateSegmentMessageBody{}).
		MustBuildMutable().WithTimeTick(100).WithLastConfirmed(id).IntoImmutableMessage(id)
	staleDeleteAtGs := message.NewDeleteMessageBuilderV1().
		WithVChannel(srcVC).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 21}).
		WithBody(&message.DeleteRequest{}).
		MustBuildMutable().WithTimeTick(100).WithLastConfirmed(id).IntoImmutableMessage(id)
	untaggedFlush501 := message.NewFlushMessageBuilderV2().
		WithVChannel(srcVC).
		WithHeader(&message.FlushMessageHeader{CollectionId: 21, PartitionId: 2, SegmentId: 501}).
		WithBody(&message.FlushMessageBody{}).
		MustBuildMutable().WithTimeTick(110).WithLastConfirmed(id).IntoImmutableMessage(id)
	tt150 := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
		WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
		MustBuildMutable().WithTimeTick(150).WithLastConfirmed(id).IntoImmutableMessage(id)

	// 1. Verify captureSplitParent + readSplitParentTail scans from gs-1(99), filters staleDeleteAtGs(100),
	// and forwards untagged Flush(501) via pre-seeded trackedSegments.
	var tailScanStart uint64
	q.splitSourceScanner = func(_ context.Context, _, _ string, startAfter uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		tailScanStart = startAfter
		go func() {
			for _, m := range []message.ImmutableMessage{create502AtGs, staleDeleteAtGs, untaggedFlush501, tt150} {
				if m.TimeTick() > startAfter && !h(m) {
					return
				}
			}
		}()
		return &fakeSplitCloser{}, nil
	}
	dv1 := qviews.DataVersion{StreamingVersion: 1}
	drainingMeta := &viewpb.QueryViewMeta{
		CollectionId: 21,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 150},
	}
	segs := map[int64]*streamingpb.SegmentAssignmentMeta{}
	capDrain, err := testCaptureSplitParent(q, ctx, drainingMeta, captureMetadata, segs)
	require.NoError(t, err)
	require.NotNil(t, capDrain)
	require.EqualValues(t, 99, tailScanStart)
	var tailTypes []message.MessageType
	for _, m := range capDrain.parentTail {
		tailTypes = append(tailTypes, m.MessageType())
	}
	require.Equal(t, []message.MessageType{message.MessageTypeCreateSegment, message.MessageTypeFlush}, tailTypes)

	// 2. Verify startSplitSourceFollower + waitSplitSourceSwitch rebuild both scan from gs-1 (99),
	// filter non-CreateSegment at <= 100, and preserve pre-seeded trackedSegments for untagged Flush(501).
	sched := nodescheduler.New(1)
	defer sched.Close()
	var observedMu sync.Mutex
	var observedTypes []message.MessageType
	mgr := queryresource.NewManager(queryresource.Config{
		Scheduler:  sched,
		Dispatcher: q.dispatch,
		CaptureView: func(cctx context.Context, m *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			v := walview.VChannelWALView{
				CollectionID: m.GetCollectionId(),
				VChannel:     m.GetVchannel(),
				SegmentSnapshot: walview.VisibleSegmentSnapshot{
					Segments: []walview.VisibleSegment{{SegmentID: 501, PartitionID: 2, FromSplitSource: true}},
				},
			}
			q.events.Lock()
			defer q.events.Unlock()
			return q.installReplicaViewWithSplitParentLocked(cctx, m, captureGrowing, true, v, 0, nil, install)
		},
		Builders: []queryresource.QueryRuntimeModuleBuilder{
			splitTestRuntimeBuilder{build: func() queryresource.QueryRuntimeModule {
				return &splitTestRuntimeModule{
					prepare: func(context.Context, walview.VChannelWALView) error { return nil },
					apply: func(ev walview.VChannelResourceEvent) {
						if ev.Message != nil {
							observedMu.Lock()
							observedTypes = append(observedTypes, ev.Message.MessageType())
							observedMu.Unlock()
						}
					},
				}
			}},
		},
	})
	defer mgr.Close()
	ch.resources = mgr

	var followerAttempt atomic.Int32
	var scanStarts []uint64
	q.splitSourceScanner = func(_ context.Context, _, _ string, startAfter uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		observedMu.Lock()
		scanStarts = append(scanStarts, startAfter)
		observedMu.Unlock()
		if followerAttempt.Add(1) == 1 {
			return nil, merr.WrapErrServiceUnavailableMsg("transient follower error")
		}
		go func() {
			for _, m := range []message.ImmutableMessage{create502AtGs, staleDeleteAtGs, untaggedFlush501, tt150} {
				if m.TimeTick() > startAfter && !h(m) {
					return
				}
			}
		}()
		return &fakeSplitCloser{}, nil
	}

	ready := make(chan struct{})
	prewarmOnlyMeta := &viewpb.QueryViewMeta{
		CollectionId: 21,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 0},
	}
	req := snview.AcquireResource{
		Key:     qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}},
		Meta:    prewarmOnlyMeta,
		OnReady: func() { close(ready) },
	}
	testUpdateSplitSource(q, ch, &req)
	require.True(t, mgr.TryAcquireLocked(req, nil))
	<-ready
	require.EqualValues(t, 2, followerAttempt.Load(), "Prewarming readiness must detect attempt 1 failure and rebuild attempt 2 before Ready")

	// Cutover arrives (SwitchTimetick = 150); rebuilt attempt 2 already opened from gs-1 (99) and reaches 150 cleanly.
	testUpdateSplitSource(q, ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 2}},
		Meta: drainingMeta,
	})
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))

	require.Eventually(t, func() bool {
		observedMu.Lock()
		defer observedMu.Unlock()
		return len(observedTypes) == 2
	}, 2*time.Second, 5*time.Millisecond)
	observedMu.Lock()
	require.Equal(t, []uint64{99, 99}, scanStarts, "both initial follower and rebuild must scan from gs-1 (99)")
	require.Equal(t, []message.MessageType{message.MessageTypeCreateSegment, message.MessageTypeFlush}, observedTypes)
	observedMu.Unlock()
}

func TestH5SecondaryRecapturesPreserveFollowerAndMaterializeAtomicLiveParentTail(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_30v0"
	t1 := "p1_30v1"
	t2 := "p2_30v2"

	id := rmq.NewRmqID(1)
	prep := message.NewPrepareShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    30,
			SplitTaskId:     5,
			SourceVchannel:  srcVC,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       &schemapb.CollectionSchema{Name: "c", Version: 1},
			PartitionIds: []int64{2, 3},
		}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(50).IntoImmutableMessage(id)

	buf := replica.NewBuffer(0)
	defer buf.Close()
	buf.Observe([]message.ImmutableMessage{prep}, 50)

	baseCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	var injectDuringUnlockedRead atomic.Pointer[func()]
	cm := &readHookChunkManager{
		ChunkManager: baseCM,
		onRead: func() {
			if fn := injectDuringUnlockedRead.Load(); fn != nil && *fn != nil {
				(*fn)()
			}
		},
	}
	require.NoError(t, walsummary.NewStore(cm, "p1", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 50, Term: 1},
	}))
	require.NoError(t, walsummary.NewStore(cm, "p0", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 140, Term: 1},
	}))

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	cat.EXPECT().ListVChannel(mock.Anything, "p1").Return(nil, nil)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p1").Return(nil, nil)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return(nil, nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat), resource.OptChunkManager(cm))

	q := NewReplicaQueries(ctx, "p1", buf, 50)
	defer q.Close()

	sched := nodescheduler.New(2)
	defer sched.Close()
	var initialViewMu sync.Mutex
	var initialView walview.VChannelWALView
	mgr := queryresource.NewManager(queryresource.Config{
		Scheduler:  sched,
		Dispatcher: q.dispatch,
		CaptureView: func(cctx context.Context, m *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			return q.capture(cctx, m, func(v walview.VChannelWALView) {
				initialViewMu.Lock()
				initialView = v
				initialViewMu.Unlock()
				install(v)
			})
		},
		Builders: []queryresource.QueryRuntimeModuleBuilder{
			splitTestRuntimeBuilder{build: func() queryresource.QueryRuntimeModule {
				return &splitTestRuntimeModule{
					prepare: func(context.Context, walview.VChannelWALView) error { return nil },
				}
			}},
		},
	})
	defer mgr.Close()
	ch := &queryChannel{
		resources: mgr,
		refs:      make(map[qviews.QueryViewKey]*snview.AcquireResource),
	}
	q.active.Insert(t1, ch)

	mkParentCreate := func(segID, partID int64, ts uint64) message.ImmutableMessage {
		return message.NewCreateSegmentMessageBuilderV2().
			WithVChannel(srcVC).
			WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 30, PartitionId: partID, SegmentId: segID}).
			WithBody(&message.CreateSegmentMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}
	mkParentInsert := func(segID, partID int64, ts uint64) message.ImmutableMessage {
		version := int32(1)
		return message.NewInsertMessageBuilderV1().
			WithVChannel(srcVC).
			WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
			WithHeader(&message.InsertMessageHeader{
				CollectionId:  30,
				SchemaVersion: &version,
				Partitions: []*messagespb.PartitionSegmentAssignment{{
					PartitionId:       partID,
					Rows:              1,
					SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: segID},
				}},
			}).
			WithBody(&msgpb.InsertRequest{CollectionID: 30, PartitionID: partID}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}

	followerCloser := &fakeSplitCloser{}
	followerHandleCh := make(chan func(message.ImmutableMessage) bool, 1)
	var parentWALMu sync.Mutex
	var parentWAL []message.ImmutableMessage
	var injectDuringTailScan func()

	var scanCalls atomic.Int32
	q.splitSourceScanner = func(_ context.Context, _, _ string, startAfter uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		call := scanCalls.Add(1)
		if call == 1 {
			// Call #1 is the live splitSourceFollower.
			followerHandleCh <- h
			return followerCloser, nil
		}
		// Subsequent calls are bounded readSplitParentTail scans during secondary recaptures.
		go func() {
			if fn := injectDuringTailScan; fn != nil {
				fn()
			}
			parentWALMu.Lock()
			snapshot := append([]message.ImmutableMessage(nil), parentWAL...)
			parentWALMu.Unlock()
			for _, m := range snapshot {
				if m.TimeTick() > startAfter && !h(m) {
					return
				}
			}
		}()
		return &fakeSplitCloser{}, nil
	}

	dv1 := qviews.DataVersion{StreamingVersion: 1}
	prewarmMeta := &viewpb.QueryViewMeta{
		CollectionId:  30,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 0},
	}
	testUpdateSplitSource(q, ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}},
		Meta: prewarmMeta,
	})

	ready := make(chan struct{})
	require.True(t, mgr.TryAcquireLocked(snview.AcquireResource{
		Key:     qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}},
		Meta:    prewarmMeta,
		OnReady: func() { close(ready) },
	}, nil))
	<-ready
	initialViewMu.Lock()
	capturedInitial := initialView
	initialViewMu.Unlock()
	if capturedInitial.TransformLogStream != nil {
		defer capturedInitial.TransformLogStream.Close()
	}

	followerHandle := <-followerHandleCh
	ch.split.mu.Lock()
	origFollower := ch.split.follower
	ch.split.mu.Unlock()
	require.NotNil(t, origFollower)

	// Follower delivers segment 701 (partition 2) at ticks 110..120 before secondary recapture.
	c701 := mkParentCreate(701, 2, 110)
	i701 := mkParentInsert(701, 2, 120)
	parentWALMu.Lock()
	parentWAL = append(parentWAL, c701, i701)
	parentWALMu.Unlock()
	require.True(t, followerHandle(c701))
	require.True(t, followerHandle(i701))

	// Inject live CreateSegment(702, ts=130) + Insert(702, ts=135) on the running follower
	// WHILE secondary recapture has unlocked q.events to read WALSummary!
	var injectedOnce sync.Once
	injectFn := func() {
		injectedOnce.Do(func() {
			c702 := mkParentCreate(702, 3, 130)
			i702 := mkParentInsert(702, 3, 135)
			parentWALMu.Lock()
			parentWAL = append(parentWAL, c702, i702)
			parentWALMu.Unlock()
			require.True(t, followerHandle(c702))
			require.True(t, followerHandle(i702))
		})
	}
	injectDuringUnlockedRead.Store(&injectFn)

	// 1. Secondary CaptureQueryViewWithContext (PreparePartitions) during Prewarming (switchTick == 0):
	var recapturedGrowing walview.VChannelWALView
	require.True(t, initialView.CaptureQueryViewWithContext(ctx, prewarmMeta, func(v walview.VChannelWALView) {
		recapturedGrowing = v
	}))
	if recapturedGrowing.TransformLogStream != nil {
		defer recapturedGrowing.TransformLogStream.Close()
	}
	require.False(t, followerCloser.closed.Load(), "secondary recapture must NEVER close ch.split.follower")
	ch.split.mu.Lock()
	require.Same(t, origFollower, ch.split.follower, "secondary recapture must preserve the original splitSourceFollower")
	ch.split.mu.Unlock()
	require.EqualValues(t, 1, scanCalls.Load(), "secondary growing recapture must reuse ch.split.history + splitTap without opening a second WAL scanner")
	require.EqualValues(t, 135, recapturedGrowing.BaseSplitSourceTimeTick)
	require.Len(t, recapturedGrowing.SegmentSnapshot.Segments, 2, "must materialize both splitHistory (701) and atomic tap (702)")

	// 2. Secondary CaptureQueryMetadata (idf) during Prewarming (switchTick == 0):
	injectDuringUnlockedRead.Store(nil)
	var recapturedMeta walview.VChannelWALView
	require.True(t, initialView.CaptureQueryMetadata(ctx, prewarmMeta, func(v walview.VChannelWALView) {
		recapturedMeta = v
	}))
	require.EqualValues(t, 1, scanCalls.Load(), "secondary metadata recapture during prewarm must reuse ch.split.history without opening a second WAL scanner")
	require.EqualValues(t, 135, recapturedMeta.BaseSplitSourceTimeTick)
	require.Len(t, recapturedMeta.SegmentSnapshot.Segments, 2)

	// 3. Secondary CaptureQueryMetadata during Draining (SwitchTimetick = 150 > 0) sets BaseSplitSourceTimeTick = 151.
	tt150 := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
		WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
		MustBuildMutable().WithTimeTick(150).WithLastConfirmed(id).IntoImmutableMessage(id)
	parentWALMu.Lock()
	parentWAL = append(parentWAL, tt150)
	parentWALMu.Unlock()
	drainingMeta := &viewpb.QueryViewMeta{
		CollectionId:  30,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 2},
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 150},
	}
	var drainingCaptured walview.VChannelWALView
	require.True(t, initialView.CaptureQueryMetadata(ctx, drainingMeta, func(v walview.VChannelWALView) {
		drainingCaptured = v
	}))
	require.EqualValues(t, 151, drainingCaptured.BaseSplitSourceTimeTick)
	require.False(t, followerCloser.closed.Load())

	// 4. Secondary recapture on post-drain view (SplitSource == nil after split history) sets BaseSplitSourceTimeTick = MaxUint64 - 1.
	postDrainMeta := &viewpb.QueryViewMeta{
		CollectionId:  30,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 2}.IntoProto(), QueryVersion: 1},
	}
	var postDrainCaptured walview.VChannelWALView
	require.True(t, initialView.CaptureQueryMetadata(ctx, postDrainMeta, func(v walview.VChannelWALView) {
		postDrainCaptured = v
	}))
	require.Equal(t, uint64(math.MaxUint64-1), postDrainCaptured.BaseSplitSourceTimeTick)
}

func TestC3OutOfOrderPostDrainTighteningAndRefGatedSplitStateCleanup(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_40v0"
	t1 := "p1_40v1"

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return(nil, nil).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	q.SetWriter(false)

	sched := nodescheduler.New(1)
	defer sched.Close()
	mgr := queryresource.NewManager(queryresource.Config{
		RetryFailedPreparation: q.RetryFailedPreparation,
		Scheduler:              sched,
		Dispatcher:             q.dispatch,
		CaptureView: func(_ context.Context, m *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			install(walview.VChannelWALView{CollectionID: m.GetCollectionId(), VChannel: m.GetVchannel()})
			return nil
		},
		Builders: []queryresource.QueryRuntimeModuleBuilder{
			splitTestRuntimeBuilder{build: func() queryresource.QueryRuntimeModule {
				return &splitTestRuntimeModule{
					prepare: func(context.Context, walview.VChannelWALView) error { return nil },
				}
			}},
		},
	})
	defer mgr.Close()
	ch := &queryChannel{
		resources: mgr,
		refs:      make(map[qviews.QueryViewKey]*snview.AcquireResource),
	}
	q.active.Insert(t1, ch)

	dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
	dv52 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 2}
	dv53 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 3}
	dv54 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 4}

	// Replica 1 acquires pre-drain V2 (dv51, SwitchTimetick=50, startAfter=50 so switchReached immediately).
	key1 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv51, QueryVersion: 1}}
	ready1 := make(chan struct{})
	q.Acquire(snview.AcquireResource{
		Key:              key1,
		Meta:             &viewpb.QueryViewMeta{CollectionId: 40, Vchannel: t1, Version: key1.QueryViewVersion.IntoProto(), SplitSource: &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 50, SwitchTimetick: 50}},
		SealedSegmentIDs: []int64{801},
		OnReady:          func() { close(ready1) },
	})
	<-ready1
	testStartSplitSourceFollower(q, &viewpb.QueryViewMeta{CollectionId: 40, Vchannel: t1, SplitSource: &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 50, SwitchTimetick: 50}})
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))

	// Replica 2 acquires post-drain dv53 first!
	key2 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv53, QueryVersion: 1}}
	ready2 := make(chan struct{})
	q.Acquire(snview.AcquireResource{
		Key:     key2,
		Meta:    &viewpb.QueryViewMeta{CollectionId: 40, Vchannel: t1, Version: key2.QueryViewVersion.IntoProto()},
		OnReady: func() { close(ready2) },
	})
	<-ready2

	var mu sync.Mutex
	emitted := make(map[int64]qviews.DataVersion)
	var drained []qviews.DataVersion
	collect := func(ev walview.VChannelResourceEvent) bool {
		if ev.SplitSourceDrained != nil {
			drained = append(drained, ev.SplitSourceDrained.DataVersion)
		}
		return true
	}

	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv53, &mu, emitted, collect))
	require.Equal(t, []qviews.DataVersion{dv53}, drained)

	// Because Replica 1's pre-drain ref key1 is still active, splitSource/lastParentVC/preDrainSealedAt MUST remain intact.
	ch.split.mu.Lock()
	require.NotNil(t, ch.split.source)
	require.Equal(t, srcVC, ch.split.lastParentVC)
	require.Contains(t, ch.split.preDrainSealedAt, int64(801))
	ch.split.mu.Unlock()

	// Replica 3 acquires an EARLIER post-drain view dv52 (< dv53): syncSplitSource MUST emit a tightened SplitSourceDrainedEvent(dv52)!
	key3 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 3}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv52, QueryVersion: 1}}
	testUpdateSplitSource(q, ch, &snview.AcquireResource{
		Key:  key3,
		Meta: &viewpb.QueryViewMeta{CollectionId: 40, Vchannel: t1, Version: key3.QueryViewVersion.IntoProto()},
	})
	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv52, &mu, emitted, collect))
	require.Equal(t, []qviews.DataVersion{dv53, dv52}, drained)

	// Higher post-drain dv54 is already covered by minDrainedEmitVersion == dv52.
	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv54, &mu, emitted, collect))
	require.Equal(t, []qviews.DataVersion{dv53, dv52}, drained)

	// Releasing Replica 1's last pre-drain ref key1 immediately clears splitFollower, splitSource, lastParentVC, and preDrainSealedAt!
	dropped1 := make(chan struct{})
	q.Release(snview.ReleaseResource{Key: key1, OnDropped: func() { close(dropped1) }})
	<-dropped1
	ch.split.mu.Lock()
	require.Nil(t, ch.split.follower)
	require.Nil(t, ch.split.source)
	require.Empty(t, ch.split.lastParentVC)
	require.Empty(t, ch.split.preDrainSealedAt)
	require.Empty(t, ch.split.trackedSegments)
	ch.split.mu.Unlock()
}

func TestNewH2AcquireMutatesSplitStateOnlyOnAdmissionAndPreservesPostDrainEpoch(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_50v0"
	t1 := "p1_50v1"

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return(nil, nil).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))

	// Part 1: On a writer ReplicaQueries, a rejected stale Acquire carrying SplitSource MUST NOT mutate split state.
	qWriter := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer qWriter.Close()
	qWriter.SetWriter(true)
	sched := nodescheduler.New(1)
	defer sched.Close()
	mgrW := queryresource.NewManager(queryresource.Config{
		RetryFailedPreparation: qWriter.RetryFailedPreparation,
		Scheduler:              sched,
		Dispatcher:             qWriter.dispatch,
		CaptureView: func(_ context.Context, m *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			install(walview.VChannelWALView{CollectionID: m.GetCollectionId(), VChannel: m.GetVchannel()})
			return nil
		},
		Builders: []queryresource.QueryRuntimeModuleBuilder{
			splitTestRuntimeBuilder{build: func() queryresource.QueryRuntimeModule {
				return &splitTestRuntimeModule{prepare: func(context.Context, walview.VChannelWALView) error { return nil }}
			}},
		},
	})
	defer mgrW.Close()
	chW := &queryChannel{resources: mgrW, refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	qWriter.active.Insert(t1, chW)

	dv10 := qviews.DataVersion{StreamingVersion: 10}
	dv5 := qviews.DataVersion{StreamingVersion: 5}
	ready10 := make(chan struct{})
	key10 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv10, QueryVersion: 1}}
	qWriter.Acquire(snview.AcquireResource{
		Key:     key10,
		Meta:    &viewpb.QueryViewMeta{CollectionId: 50, Vchannel: t1, Version: key10.QueryViewVersion.IntoProto()},
		OnReady: func() { close(ready10) },
	})
	<-ready10

	rejected := make(chan struct{})
	key5 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv5, QueryVersion: 1}}
	qWriter.Acquire(snview.AcquireResource{
		Key: key5,
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 50,
			Vchannel:     t1,
			Version:      key5.QueryViewVersion.IntoProto(),
			SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 88},
		},
		SealedSegmentIDs: []int64{991},
		OnUnrecoverable:  func() { close(rejected) },
	})
	<-rejected
	chW.split.mu.Lock()
	require.Nil(t, chW.split.source, "rejected Acquire on writer must not install splitSource")
	require.Empty(t, chW.split.lastParentVC)
	require.Zero(t, chW.split.latestSwitchTick)
	require.Empty(t, chW.split.preDrainSealedAt)
	require.Empty(t, chW.split.refs)
	chW.split.mu.Unlock()

	// Part 2: On RO ReplicaQueries (where older dv is queued), a delayed pre-drain view dv <= postDrainVersion
	// after takeDrainedSplitFollowerLocked cleared lastParentVC MUST NOT reset post-drain state,
	// whereas a genuine future epoch dv > postDrainVersion DOES reset for the new split epoch.
	qRO := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer qRO.Close()
	qRO.SetWriter(false)
	mgrRO := queryresource.NewManager(queryresource.Config{
		RetryFailedPreparation: qRO.RetryFailedPreparation,
		Scheduler:              sched,
		Dispatcher:             qRO.dispatch,
		CaptureView: func(_ context.Context, m *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			install(walview.VChannelWALView{CollectionID: m.GetCollectionId(), VChannel: m.GetVchannel()})
			return nil
		},
		Builders: []queryresource.QueryRuntimeModuleBuilder{
			splitTestRuntimeBuilder{build: func() queryresource.QueryRuntimeModule {
				return &splitTestRuntimeModule{prepare: func(context.Context, walview.VChannelWALView) error { return nil }}
			}},
		},
	})
	defer mgrRO.Close()
	chRO := &queryChannel{resources: mgrRO, refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	qRO.active.Insert(t1, chRO)

	dv50 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 0}
	dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
	dv53 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 3}
	dv54 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 4}
	dv60 := qviews.DataVersion{StreamingVersion: 6, CompactVersion: 0}

	// Complete & drain split epoch 1 at dv53, then release pre-drain dv51 so lastParentVC is cleared to "".
	k51 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv51, QueryVersion: 1}}
	r51 := make(chan struct{})
	qRO.Acquire(snview.AcquireResource{
		Key:     k51,
		Meta:    &viewpb.QueryViewMeta{CollectionId: 50, Vchannel: t1, Version: k51.QueryViewVersion.IntoProto(), SplitSource: &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 50, SwitchTimetick: 50}},
		OnReady: func() { close(r51) },
	})
	<-r51
	testStartSplitSourceFollower(qRO, &viewpb.QueryViewMeta{CollectionId: 50, Vchannel: t1, SplitSource: &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 50, SwitchTimetick: 50}})
	require.NoError(t, qRO.waitSplitSourceSwitch(ctx, t1))

	k53 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv53, QueryVersion: 1}}
	r53 := make(chan struct{})
	qRO.Acquire(snview.AcquireResource{
		Key:     k53,
		Meta:    &viewpb.QueryViewMeta{CollectionId: 50, Vchannel: t1, Version: k53.QueryViewVersion.IntoProto()},
		OnReady: func() { close(r53) },
	})
	<-r53
	var mu sync.Mutex
	emitted := make(map[int64]qviews.DataVersion)
	require.NoError(t, qRO.syncSplitSource(ctx, t1, srcVC, dv53, &mu, emitted, func(walview.VChannelResourceEvent) bool { return true }))

	drop51 := make(chan struct{})
	qRO.Release(snview.ReleaseResource{Key: k51, OnDropped: func() { close(drop51) }})
	<-drop51
	chRO.split.mu.Lock()
	require.Empty(t, chRO.split.lastParentVC)
	require.True(t, (chRO.split.phase == splitPhasePostDrain))
	require.True(t, chRO.split.switchReached)
	require.True(t, chRO.split.hasDrainedEmit)
	chRO.split.mu.Unlock()

	// Delayed stale pre-drain Acquire at dv50 (<= dv53) is queued on RO: MUST NOT wipe hasPostDrain/switchReached/hasDrainedEmit!
	k50 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 3}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv50, QueryVersion: 1}}
	qRO.Acquire(snview.AcquireResource{
		Key:  k50,
		Meta: &viewpb.QueryViewMeta{CollectionId: 50, Vchannel: t1, Version: k50.QueryViewVersion.IntoProto(), SplitSource: &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 0}},
	})
	chRO.split.mu.Lock()
	require.True(t, (chRO.split.phase == splitPhasePostDrain))
	require.Equal(t, dv53, chRO.split.postDrainVersion)
	require.True(t, chRO.split.switchReached)
	require.True(t, chRO.split.hasDrainedEmit)
	require.EqualValues(t, 50, chRO.split.latestSwitchTick)
	chRO.split.mu.Unlock()

	// Post-drain dv54 sync remains an alreadyCovered O(1) no-op.
	var extraEvents []walview.VChannelResourceEvent
	require.NoError(t, qRO.syncSplitSource(ctx, t1, srcVC, dv54, &mu, emitted, func(ev walview.VChannelResourceEvent) bool {
		extraEvents = append(extraEvents, ev)
		return true
	}))
	require.Empty(t, extraEvents)

	// Genuine future split epoch at dv60 (> dv53) with new parent DOES reset post-drain state cleanly.
	k60 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 4}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv60, QueryVersion: 1}}
	testUpdateSplitSource(qRO, chRO, &snview.AcquireResource{
		Key:  k60,
		Meta: &viewpb.QueryViewMeta{CollectionId: 50, Vchannel: t1, Version: k60.QueryViewVersion.IntoProto(), SplitSource: &viewpb.SplitSource{ParentVchannel: "p2_50v2", GrowingStartAfterTimetick: 200}},
	})
	chRO.split.mu.Lock()
	require.False(t, (chRO.split.phase == splitPhasePostDrain))
	require.False(t, chRO.split.switchReached)
	require.False(t, chRO.split.hasDrainedEmit)
	require.Equal(t, "p2_50v2", chRO.split.lastParentVC)
	chRO.split.mu.Unlock()
}

func TestNewH3SplitSourceFollowerStartSynchronization(t *testing.T) {
	ctx := t.Context()

	// 1. Close() before start() on both normal (switchTick==0) and immediate-cutover (dataStartAfter>=switchTick) followers
	// returns immediately without spawning run(), double-closing doneCh, or emitting observe().
	for _, switchTick := range []uint64{0, 50} {
		var observed atomic.Int32
		var opened atomic.Int32
		f := newSplitSourceFollowerInactive(
			ctx, "p0_1v0", "p1_1v1", 60, switchTick,
			func(context.Context, walview.VChannelResourceEvent, bool) { observed.Add(1) },
			func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
				opened.Add(1)
				return &fakeSplitCloser{}, nil
			},
			splitSourceFollowerConfig{dataStartAfter: 60, hasDataFilter: true},
		)
		f.Close()
		f.start(false)
		require.Zero(t, observed.Load())
		require.Zero(t, opened.Load())
		require.ErrorIs(t, f.WaitSwitch(ctx), merr.ErrServiceUnavailable)
	}

	// 2. Race start() concurrently against Close() and SetSwitchTimeTick() under -race.
	for i := 0; i < 64; i++ {
		var barrierCount atomic.Int32
		f := newSplitSourceFollowerInactive(
			ctx, "p0_1v0", "p1_1v1", 60, 0,
			func(evCtx context.Context, ev walview.VChannelResourceEvent, _ bool) {
				if ev.QueryBarrier != nil && evCtx.Err() == nil {
					barrierCount.Add(1)
				}
			},
			func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
				return &fakeSplitCloser{}, nil
			},
			splitSourceFollowerConfig{dataStartAfter: 60, hasDataFilter: true},
		)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); f.start(false) }()
		go func() { defer wg.Done(); f.SetSwitchTimeTick(50) }()
		go func() { defer wg.Done(); f.Close() }()
		wg.Wait()
	}
}

func TestNewC1C2L34ReplicaSplitTapOrderingSealFlushTickAndSplitRefsLocking(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_60v0"
	t1 := "p1_60v1"
	dv2 := qviews.DataVersion{StreamingVersion: 2}

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return([]*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           601,
		CollectionId:        60,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
		CheckpointTimeTick:  88,
		SealedAtDataVersion: dv2.IntoProto(),
	}}, nil)
	cat.EXPECT().ListVChannel(mock.Anything, "p1").Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p1").Return(nil, nil).Maybe()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	require.NoError(t, walsummary.NewStore(cm, "p1", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 50, Term: 1},
	}))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat), resource.OptChunkManager(cm))

	id := rmq.NewRmqID(1)
	prep := message.NewPrepareShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    60,
			SplitTaskId:     9,
			SourceVchannel:  srcVC,
			TargetVchannels: []string{t1, "p2_60v2"},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       &schemapb.CollectionSchema{Name: "c", Version: 1},
			PartitionIds: []int64{2},
		}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(50).IntoImmutableMessage(id)
	buf := replica.NewBuffer(0)
	defer buf.Close()
	buf.Observe([]message.ImmutableMessage{prep}, 50)

	q := NewReplicaQueries(ctx, "p1", buf, 50)
	defer q.Close()
	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource), split: splitChannelState{lastParentVC: srcVC}}
	q.active.Insert(t1, ch)

	// 1. [NEW-C2]: syncSplitSourceSeals populates FlushTimeTick = CheckpointTimeTick(88) and FromSplitSource = true.
	var sealedEv *walview.SegmentSealedEvent
	require.NoError(t, testSyncSplitSourceSeals(q, ctx, t1, dv2, func(ev walview.VChannelResourceEvent) bool {
		if ev.SegmentSealed != nil {
			require.True(t, ev.FromSplitSource)
			sealedEv = ev.SegmentSealed
		}
		return true
	}))
	require.NotNil(t, sealedEv)
	require.EqualValues(t, 601, sealedEv.SegmentID)
	require.EqualValues(t, 88, sealedEv.FlushTimeTick)
	require.True(t, sealedEv.FromSplitSource)

	// 2. [NEW-C1]: recordSplitFollowerEventLocked MUST NOT advance ch.split.through or append to splitTaps when rawObserve returns false!
	_, tap := testInstallSplitTapLocked(q, ch)
	barrier95 := walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 95}, FromSplitSource: true}
	q.recordSplitFollowerEventLocked(ctx, ch, nil, func(context.Context, walview.VChannelResourceEvent) bool { return false }, barrier95)
	require.Zero(t, q.currentSplitThroughLocked(ch), "dropped observe event must never advance ch.split.through")
	q.recordSplitFollowerEventLocked(ctx, ch, nil, func(context.Context, walview.VChannelResourceEvent) bool { return true }, barrier95)
	_, splitThrough := q.drainSplitTapLocked(t1, tap)
	require.EqualValues(t, 95, splitThrough)

	// 3. [NEW-C1]: Secondary captureGrowing recapture during Draining (SwitchTimetick=150) while follower ended at
	// splitThrough == 150 (via SetSwitchTimeTick/handleMessage) sets BaseSplitSourceTimeTick == 150 (NOT 151!).
	ch.split.mu.Lock()
	ch.split.lastParentVC = srcVC
	ch.split.latestSwitchTick = 150
	ch.split.through = 150
	ch.split.switchReached = true
	ch.split.mu.Unlock()
	q.splitSourceScanner = func(_ context.Context, _, _ string, _ uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		go func() {
			tt := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
				WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
				MustBuildMutable().WithTimeTick(150).WithLastConfirmed(id).IntoImmutableMessage(id)
			h(tt)
		}()
		return &fakeSplitCloser{}, nil
	}
	var recaptured walview.VChannelWALView
	require.NoError(t, q.captureRecapture(ctx, &viewpb.QueryViewMeta{
		CollectionId:  60,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: dv2.IntoProto(), QueryVersion: 1},
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 90, SwitchTimetick: 150},
	}, captureGrowing, func(v walview.VChannelWALView) {
		recaptured = v
	}))
	if recaptured.TransformLogStream != nil {
		defer recaptured.TransformLogStream.Close()
	}
	require.EqualValues(t, 150, recaptured.BaseSplitSourceTimeTick, "BaseSplitSourceTimeTick must never exceed liveSplitThrough(150) passed to rawObserve")

	// 4. [NEW-L3.4]: Concurrent ch.split.refs mutation under ch.split.mu vs takeDrainedSplitFollowerLocked under q.mu is race-free.
	ch.split.mu.Lock()
	ch.split.phase = splitPhasePostDrain
	ch.split.switchReached = true
	ch.split.refs = make(map[qviews.QueryViewKey]struct{})
	k := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv2, QueryVersion: 1}}
	ch.split.refs[k] = struct{}{}
	ch.split.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 64; i++ {
			ch.split.mu.Lock()
			ch.split.refs[k] = struct{}{}
			ch.split.mu.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 64; i++ {
			q.mu.Lock()
			_ = q.takeDrainedSplitFollowerLocked(ch)
			q.mu.Unlock()
		}
	}()
	wg.Wait()
}

type readHookChunkManager struct {
	storage.ChunkManager
	onRead func()
}

func (m *readHookChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	if m.onRead != nil {
		m.onRead()
	}
	return m.ChunkManager.Read(ctx, filePath)
}

type fakeStreamingScanner struct {
	doneCh chan struct{}
	closed atomic.Bool
	err    error
}

func (s *fakeStreamingScanner) Done() <-chan struct{} { return s.doneCh }
func (s *fakeStreamingScanner) Error() error          { return s.err }
func (s *fakeStreamingScanner) Close()                { s.closed.Store(true) }

func TestSplitSourcePhysicalMessageIDSeekAndCheckpointAdvancement(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_70v0"
	t1 := "p1_70v1"
	t2 := "p2_70v2"

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	require.NoError(t, walsummary.NewStore(cm, "p1", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 50, Term: 1},
	}))
	// Parent summary manifest ends at 110 (no new deletes occurred in (110, 140]).
	require.NoError(t, walsummary.NewStore(cm, "p0", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 110, Term: 1},
	}))

	var cpPtr atomic.Pointer[streamingpb.WALCheckpoint]
	var cpErrPtr atomic.Pointer[error]
	var basePtr atomic.Pointer[streamingpb.VChannelMeta]
	var baseErrPtr atomic.Pointer[error]
	var parentSegs atomic.Pointer[[]*streamingpb.SegmentAssignmentMeta]
	var callOrderMu sync.Mutex
	var callOrder []string

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").RunAndReturn(func(context.Context, string) (*streamingpb.WALCheckpoint, error) {
		if ep := cpErrPtr.Load(); ep != nil {
			return nil, *ep
		}
		callOrderMu.Lock()
		callOrder = append(callOrder, "GetConsumeCheckpoint")
		callOrderMu.Unlock()
		return cpPtr.Load(), nil
	})
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).RunAndReturn(func(context.Context, string, string) (*streamingpb.VChannelMeta, error) {
		if ep := baseErrPtr.Load(); ep != nil {
			return nil, *ep
		}
		callOrderMu.Lock()
		callOrder = append(callOrder, "GetVChannelBase")
		callOrderMu.Unlock()
		return basePtr.Load(), nil
	})
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").RunAndReturn(func(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		callOrderMu.Lock()
		callOrder = append(callOrder, "ListSegmentAssignment")
		callOrderMu.Unlock()
		if p := parentSegs.Load(); p != nil {
			return *p, nil
		}
		return nil, nil
	})
	cat.EXPECT().ListVChannel(mock.Anything, "p1").Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p1").Return(nil, nil).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat), resource.OptChunkManager(cm))

	mockWAL := mock_streaming.NewMockWALAccesser(t)
	mockWALPatch := mockey.Mock(streaming.WAL).Return(mockWAL).Build()
	defer mockWALPatch.UnPatch()

	var readOptsMu sync.Mutex
	var readOpts []streaming.ReadOption
	var onRead func(streaming.ReadOption) streaming.Scanner
	mockWAL.EXPECT().Read(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, opts streaming.ReadOption) streaming.Scanner {
		readOptsMu.Lock()
		readOpts = append(readOpts, opts)
		fn := onRead
		readOptsMu.Unlock()
		if fn != nil {
			return fn(opts)
		}
		return &fakeStreamingScanner{doneCh: make(chan struct{})}
	}).Maybe()

	id := rmq.NewRmqID(1)
	prepTarget := message.NewPrepareShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    70,
			SplitTaskId:     11,
			SourceVchannel:  srcVC,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       &schemapb.CollectionSchema{Name: "c", Version: 1},
			PartitionIds: []int64{2},
		}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(50).IntoImmutableMessage(id)
	buf := replica.NewBuffer(0)
	defer buf.Close()
	buf.Observe([]message.ImmutableMessage{prepTarget}, 50)

	q := NewReplicaQueries(ctx, "p1", buf, 50)
	defer q.Close()

	// Case A: ConsumeCheckpoint on p0 is pinned at tick 20 (< PrepareTimeTick 80).
	// Both Draining tail capture and live follower must seek to PrepareLastConfirmedMessageId (rmq 80), NEVER DeliverPolicyAll().
	cp20 := &streamingpb.WALCheckpoint{
		MessageId:     rmq.NewRmqID(20).IntoProto(),
		TimeTick:      20,
		RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2,
	}
	prep80ID := rmq.NewRmqID(80)
	base80 := &streamingpb.VChannelMeta{
		Vchannel:           srcVC,
		CheckpointTimeTick: 80,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:                   11,
			SourceVchannel:                srcVC,
			TargetVchannels:               []string{t1, t2},
			PrepareLastConfirmedMessageId: prep80ID.IntoProto(),
			PrepareTimeTick:               80,
		},
	}
	cpPtr.Store(cp20)
	basePtr.Store(base80)

	onRead = func(opts streaming.ReadOption) streaming.Scanner {
		sc := &fakeStreamingScanner{doneCh: make(chan struct{})}
		go func() {
			tt150 := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
				WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
				MustBuildMutable().WithTimeTick(150).WithLastConfirmed(rmq.NewRmqID(150)).IntoImmutableMessage(rmq.NewRmqID(150))
			_ = opts.MessageHandler.Handle(message.HandleParam{Ctx: ctx, Message: tt150})
		}()
		return sc
	}

	dv1 := qviews.DataVersion{StreamingVersion: 1}
	drainingMetaA := &viewpb.QueryViewMeta{
		CollectionId:  70,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 150},
	}
	segsA := map[int64]*streamingpb.SegmentAssignmentMeta{}
	capA, err := testCaptureSplitParent(q, ctx, drainingMetaA, captureGrowing, segsA)
	require.NoError(t, err)
	require.NotNil(t, capA)

	callOrderMu.Lock()
	require.Equal(t, []string{"GetConsumeCheckpoint", "GetVChannelBase", "ListSegmentAssignment"}, callOrder)
	callOrder = nil
	callOrderMu.Unlock()

	readOptsMu.Lock()
	require.Len(t, readOpts, 1)
	require.NotNil(t, readOpts[0].DeliverPolicy.GetStartFrom(), "must use DeliverPolicyStartFrom(prepareLCMID), not DeliverPolicyAll")
	require.Equal(t, prep80ID.IntoProto().GetId(), readOpts[0].DeliverPolicy.GetStartFrom().GetId())
	require.Len(t, readOpts[0].DeliverFilters, 1)
	require.EqualValues(t, 99, readOpts[0].DeliverFilters[0].GetTimeTickGt().GetTimeTick())
	readOpts = nil
	readOptsMu.Unlock()

	// Also verify catalog read errors propagate from resolveParentSplitAnchor, and follower selectStartFromLocked uses prepare80ID.
	catErr := merr.WrapErrServiceUnavailableMsg("catalog unavailable")
	cpErrPtr.Store(&catErr)
	_, err = testCaptureSplitParent(q, ctx, drainingMetaA, captureGrowing, map[int64]*streamingpb.SegmentAssignmentMeta{})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	cpErrPtr.Store(nil)
	baseErrPtr.Store(&catErr)
	_, err = testCaptureSplitParent(q, ctx, drainingMetaA, captureGrowing, map[int64]*streamingpb.SegmentAssignmentMeta{})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	baseErrPtr.Store(nil)

	chPrep := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, chPrep)
	prewarmMetaA := &viewpb.QueryViewMeta{
		CollectionId:  70,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 0},
	}
	testUpdateSplitSource(q, chPrep, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}},
		Meta: prewarmMetaA,
	})
	_, err = testCaptureSplitParent(q, ctx, prewarmMetaA, captureGrowing, map[int64]*streamingpb.SegmentAssignmentMeta{})
	require.NoError(t, err)
	testStartSplitSourceFollower(q, prewarmMetaA)
	require.Eventually(t, func() bool {
		readOptsMu.Lock()
		defer readOptsMu.Unlock()
		return len(readOpts) == 1
	}, 2*time.Second, 5*time.Millisecond)
	readOptsMu.Lock()
	require.Equal(t, prep80ID.IntoProto().GetId(), readOpts[0].DeliverPolicy.GetStartFrom().GetId())
	readOpts = nil
	readOptsMu.Unlock()
	chPrep.split.follower.Close()
	q.active.Remove(t1)

	// Case B: ConsumeCheckpoint on p0 has advanced to tick 140 (>= PrepareTimeTick 80, >= gs 100) while an idle
	// unsealed segment 701 sits at CheckpointTimeTick=110. Prewarming capture advances startFrom to rmq(140),
	// sets DeliverFilterTimeTickGT(140), advances parentEnd to 140, and sets BaseSplitSourceTimeTick=140!
	readOptsMu.Lock()
	onRead = nil
	readOptsMu.Unlock()
	cp140ID := rmq.NewRmqID(140)
	cpPtr.Store(&streamingpb.WALCheckpoint{
		MessageId:     cp140ID.IntoProto(),
		TimeTick:      140,
		RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2,
	})
	segsSlice := []*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           701,
		CollectionId:        70,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		CheckpointTimeTick:  110,
		Stat:                &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 105},
	}}
	parentSegs.Store(&segsSlice)

	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)
	prewarmMetaB := &viewpb.QueryViewMeta{
		CollectionId:  70,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 0},
	}
	testUpdateSplitSource(q, ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}},
		Meta: prewarmMetaB,
	})

	var capturedB walview.VChannelWALView
	require.NoError(t, q.capture(ctx, prewarmMetaB, func(v walview.VChannelWALView) {
		capturedB = v
	}))
	if capturedB.TransformLogStream != nil {
		defer capturedB.TransformLogStream.Close()
	}
	require.EqualValues(t, 140, capturedB.BaseSplitSourceTimeTick)
	require.Eventually(t, func() bool {
		readOptsMu.Lock()
		defer readOptsMu.Unlock()
		return len(readOpts) == 1
	}, 2*time.Second, 5*time.Millisecond)
	readOptsMu.Lock()
	require.NotNil(t, readOpts[0].DeliverPolicy.GetStartFrom())
	require.Equal(t, cp140ID.IntoProto().GetId(), readOpts[0].DeliverPolicy.GetStartFrom().GetId())
	require.Len(t, readOpts[0].DeliverFilters, 1)
	require.EqualValues(t, 140, readOpts[0].DeliverFilters[0].GetTimeTickGt().GetTimeTick())
	liveHandler := readOpts[0].MessageHandler
	readOpts = nil
	readOptsMu.Unlock()

	// Real-WAL Prewarming waitSplitSourceSwitch gates on DataStartAfter()+1 (141), handles context cancel & rebuilds on scanner failure.
	shortCtx, cancelShort := context.WithTimeout(ctx, 25*time.Millisecond)
	require.ErrorIs(t, q.waitSplitSourceSwitch(shortCtx, t1), context.DeadlineExceeded)
	cancelShort()
	liveTT141 := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
		WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
		MustBuildMutable().WithTimeTick(141).WithLastConfirmed(rmq.NewRmqID(141)).IntoImmutableMessage(rmq.NewRmqID(141))
	_ = liveHandler.Handle(message.HandleParam{Ctx: ctx, Message: liveTT141})
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))

	// Trigger scanner close during Prewarming on real WAL -> waitSplitSourceSwitch refreshes parent anchor and rebuilds follower.
	liveHandler.Close()
	require.ErrorIs(t, q.waitSplitSourceSwitch(ctx, t1), merr.ErrServiceUnavailable)
	require.Eventually(t, func() bool {
		readOptsMu.Lock()
		defer readOptsMu.Unlock()
		return len(readOpts) == 1
	}, 2*time.Second, 5*time.Millisecond)
	readOptsMu.Lock()
	readOpts = nil
	readOptsMu.Unlock()

	// Case C: ConsumeCheckpoint on p0 has already passed SwitchTimetick (160 >= 150) -> ZERO WAL scans!
	cpPtr.Store(&streamingpb.WALCheckpoint{
		MessageId:     rmq.NewRmqID(160).IntoProto(),
		TimeTick:      160,
		RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2,
	})
	prepTarget2 := message.NewPrepareShardSplitMessageBuilderV2().
		WithVChannel(t2).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    70,
			SplitTaskId:     11,
			SourceVchannel:  srcVC,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       &schemapb.CollectionSchema{Name: "c", Version: 1},
			PartitionIds: []int64{2},
		}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(51).IntoImmutableMessage(id)
	buf.Observe([]message.ImmutableMessage{prepTarget2}, 51)
	q.through = 51
	t2Ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t2, t2Ch)

	drainingMetaC := &viewpb.QueryViewMeta{
		CollectionId:  70,
		Vchannel:      t2,
		SchemaVersion: 1,
		Version:       &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 150},
	}
	testUpdateSplitSource(q, t2Ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}},
		Meta: drainingMetaC,
	})
	var capturedC walview.VChannelWALView
	require.NoError(t, q.capture(ctx, drainingMetaC, func(v walview.VChannelWALView) {
		capturedC = v
	}))
	if capturedC.TransformLogStream != nil {
		defer capturedC.TransformLogStream.Close()
	}
	require.EqualValues(t, 151, capturedC.BaseSplitSourceTimeTick)
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t2))
	readOptsMu.Lock()
	require.Empty(t, readOpts, "when ConsumeCheckpoint >= SwitchTimetick, neither capture nor follower may open a WAL scanner")
	readOptsMu.Unlock()
}

func TestPrewarmingReadinessGatedOnFollowerCatchUpAndZeroDuplicateCutoverScans(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_80v0"
	t1 := "p1_80v1"
	t2 := "p2_80v2"

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	require.NoError(t, walsummary.NewStore(cm, "p1", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 50, Term: 1},
	}))
	require.NoError(t, walsummary.NewStore(cm, "p0", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 140, Term: 1},
	}))

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(&streamingpb.WALCheckpoint{
		MessageId:     rmq.NewRmqID(140).IntoProto(),
		TimeTick:      140,
		RecoveryMagic: streamingpb.RecoveryMagicRecoveryStorageV2,
	}, nil)
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(&streamingpb.VChannelMeta{
		Vchannel:           srcVC,
		CheckpointTimeTick: 180,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:                   12,
			SourceVchannel:                srcVC,
			TargetVchannels:               []string{t1, t2},
			PrepareLastConfirmedMessageId: rmq.NewRmqID(80).IntoProto(),
			PrepareTimeTick:               80,
		},
	}, nil)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return(nil, nil)
	cat.EXPECT().ListVChannel(mock.Anything, "p1").Return(nil, nil)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p1").Return(nil, nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat), resource.OptChunkManager(cm))

	id := rmq.NewRmqID(1)
	prep := message.NewPrepareShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    80,
			SplitTaskId:     12,
			SourceVchannel:  srcVC,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       &schemapb.CollectionSchema{Name: "c", Version: 1},
			PartitionIds: []int64{2},
		}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(50).IntoImmutableMessage(id)
	buf := replica.NewBuffer(0)
	defer buf.Close()
	buf.Observe([]message.ImmutableMessage{prep}, 50)

	q := NewReplicaQueries(ctx, "p1", buf, 50)
	defer q.Close()
	// Writer replica (!RetryFailedPreparation): transient prewarm follower errors must still retry, never fire OnUnrecoverable.
	q.SetWriter(true)

	sched := nodescheduler.New(2)
	defer sched.Close()
	var initialViewMu sync.Mutex
	var initialView walview.VChannelWALView
	mgr := queryresource.NewManager(queryresource.Config{
		RetryFailedPreparation: q.RetryFailedPreparation,
		Scheduler:              sched,
		Dispatcher:             q.dispatch,
		CaptureView: func(cctx context.Context, m *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			return q.capture(cctx, m, func(v walview.VChannelWALView) {
				initialViewMu.Lock()
				initialView = v
				initialViewMu.Unlock()
				install(v)
			})
		},
		Builders: []queryresource.QueryRuntimeModuleBuilder{
			splitTestRuntimeBuilder{build: func() queryresource.QueryRuntimeModule {
				return &splitTestRuntimeModule{prepare: func(context.Context, walview.VChannelWALView) error { return nil }}
			}},
		},
	})
	defer mgr.Close()
	ch := &queryChannel{resources: mgr, refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)

	var scanAttempts atomic.Int32
	handleCh := make(chan func(message.ImmutableMessage) bool, 1)
	q.splitSourceScanner = func(_ context.Context, _, _ string, startAfter uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		require.EqualValues(t, 140, startAfter)
		if scanAttempts.Add(1) == 1 {
			return nil, errors.New("transient prewarm dial failure")
		}
		handleCh <- h
		return &fakeSplitCloser{}, nil
	}

	dv1 := qviews.DataVersion{StreamingVersion: 1}
	prewarmKey := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}}
	prewarmMeta := &viewpb.QueryViewMeta{
		CollectionId:  80,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       prewarmKey.QueryViewVersion.IntoProto(),
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 0},
	}
	ready := make(chan struct{})
	unrecoverable := make(chan struct{})
	q.Acquire(snview.AcquireResource{
		Key:             prewarmKey,
		Meta:            prewarmMeta,
		OnReady:         func() { close(ready) },
		OnUnrecoverable: func() { close(unrecoverable) },
	})

	// Attempt 1 failed and waitSplitSourceSwitch rebuilt attempt 2; handleCh receives attempt 2's handler.
	var followerHandle func(message.ImmutableMessage) bool
	select {
	case followerHandle = <-handleCh:
	case <-unrecoverable:
		t.Fatal("transient prewarm follower failure on writer must retry, not fail unrecoverably")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for rebuilt prewarm follower")
	}

	// Deliver tick 160 (< knownParentFrontier 180): Prewarming OnReady MUST still be blocked!
	c801 := message.NewCreateSegmentMessageBuilderV2().
		WithVChannel(srcVC).
		WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 80, PartitionId: 2, SegmentId: 801}).
		WithBody(&message.CreateSegmentMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(160).IntoImmutableMessage(id)
	require.True(t, followerHandle(c801))
	select {
	case <-ready:
		t.Fatal("Prewarming view reported Ready before follower caught up to knownParentFrontier (180)")
	case <-time.After(40 * time.Millisecond):
	}

	// Deliver tick 180 (>= knownParentFrontier 180): Prewarming OnReady unblocks immediately!
	i801 := buildTestSplitInsertMsg(srcVC, t1, 801, 180, nil)
	require.True(t, followerHandle(i801))
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("Prewarming view did not report Ready after follower reached knownParentFrontier (180)")
	}
	require.EqualValues(t, 2, scanAttempts.Load())

	// Cutover at SwitchTimetick = 200: follower reaches 200, and BOTH growing & metadata Draining recaptures
	// materialize segment 801 directly from ch.split.history with ZERO additional scanner opens!
	dv2 := qviews.DataVersion{StreamingVersion: 1, CompactVersion: 1}
	drainingKey := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv2, QueryVersion: 1}}
	drainingMeta := &viewpb.QueryViewMeta{
		CollectionId:  80,
		Vchannel:      t1,
		SchemaVersion: 1,
		Version:       drainingKey.QueryViewVersion.IntoProto(),
		SplitSource:   &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 200},
	}
	testUpdateSplitSource(q, ch, &snview.AcquireResource{Key: drainingKey, Meta: drainingMeta})
	tt200 := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
		WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
		MustBuildMutable().WithTimeTick(200).WithLastConfirmed(id).IntoImmutableMessage(id)
	require.False(t, followerHandle(tt200))
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))

	initialViewMu.Lock()
	capturedInitial := initialView
	initialViewMu.Unlock()
	if capturedInitial.TransformLogStream != nil {
		defer capturedInitial.TransformLogStream.Close()
	}

	var drainingGrowing, drainingMetadata walview.VChannelWALView
	require.True(t, capturedInitial.CaptureQueryViewWithContext(ctx, drainingMeta, func(v walview.VChannelWALView) {
		drainingGrowing = v
	}))
	if drainingGrowing.TransformLogStream != nil {
		defer drainingGrowing.TransformLogStream.Close()
	}
	require.True(t, capturedInitial.CaptureQueryMetadata(ctx, drainingMeta, func(v walview.VChannelWALView) {
		drainingMetadata = v
	}))
	require.EqualValues(t, 2, scanAttempts.Load(), "Draining growing and metadata recaptures must not spawn any additional WAL scanners")
	require.Len(t, drainingGrowing.SegmentSnapshot.Segments, 1)
	require.EqualValues(t, 801, drainingGrowing.SegmentSnapshot.Segments[0].SegmentID)
	require.EqualValues(t, 200, drainingGrowing.BaseSplitSourceTimeTick)
	require.Len(t, drainingMetadata.SegmentSnapshot.Segments, 1)
	require.EqualValues(t, 201, drainingMetadata.BaseSplitSourceTimeTick)
}
