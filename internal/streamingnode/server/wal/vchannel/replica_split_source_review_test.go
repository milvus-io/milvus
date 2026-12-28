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

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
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
	return noopTransformLogSubscription{vc: opt.VChannel}, nil
}

func (s *boundedFakeTransformStream) Done() <-chan struct{} { return s.done }
func (s *boundedFakeTransformStream) Error() error          { return nil }
func (s *boundedFakeTransformStream) Close() error          { return nil }

type blockingChanHandler struct {
	ch chan wal.TransformLogStreamEvent
}

func (h *blockingChanHandler) Handle(ev wal.TransformLogStreamEvent) { h.ch <- ev }
func (h *blockingChanHandler) Close()                                {}

func TestChainedTransformLogStreamNonBlockingAndNoRewind(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Emit 40 parent entries into a small 16-slot handler channel: Subscribe MUST NOT deadlock.
	parentEntries := make([]uint64, 40)
	for i := range parentEntries {
		parentEntries[i] = uint64(11 + i)
	}
	parent := &boundedFakeTransformStream{entries: parentEntries, syncTick: 60, done: make(chan struct{})}
	target := &boundedFakeTransformStream{entries: []uint64{110, 120}, syncTick: 130, done: make(chan struct{})}

	chained := newChainedTransformLogStream("p0_1v0", 10, 60, 60, parent, target)
	defer chained.Close()

	evCh := make(chan wal.TransformLogStreamEvent, 16)
	sub, err := chained.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel:           "p1_1v1",
		StartAfterTimeTick: 100, // > switchTick=60: Stage 2 must NOT rewind below 100
		EndTimeTick:        130,
		Handler:            &blockingChanHandler{ch: evCh},
	})
	require.NoError(t, err)
	defer sub.Close()

	var got []uint64
	for {
		select {
		case ev := <-evCh:
			if ev.Entry != nil {
				got = append(got, ev.Entry.GetTimeTick())
			}
			if ev.SyncUp != nil && ev.SyncUp.TimeTick >= 130 {
				goto done
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for chained transform log stream")
		}
	}
done:
	require.Len(t, got, 42)
	require.Equal(t, uint64(11), got[0])
	require.Equal(t, uint64(120), got[len(got)-1])
	target.mu.Lock()
	require.Equal(t, uint64(100), target.lastOpt.StartAfterTimeTick)
	target.mu.Unlock()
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
	f := newSplitSourceFollower(ctx, "p0_1v0", "p1_1v1", 10, 0, observe, func(_ context.Context, _, _ string, _ uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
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
	f2 := newSplitSourceFollower(ctx, "p0_1v0", "p1_1v1", 10, 50, observe, func(_ context.Context, _, _ string, _ uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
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
	fErr := newSplitSourceFollower(ctx, "p0_1v0", "p1_1v1", 10, 50, observe, func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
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

	tail, err := q.readSplitParentTail(ctx, "p0", "p0_1v0", "p1_1v1", 10, 50)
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
	cap1, err := q.captureSplitParent(ctx, meta, captureGrowing, segs)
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
	cap2, err := q.captureSplitParent(ctx, meta, captureGrowing, segs2)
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
	fDone := newSplitSourceFollower(ctx, srcVC, t1, 50, 50, func(_ context.Context, ev walview.VChannelResourceEvent) {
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
	capDrain, err := q.captureSplitParent(ctx, drainingMeta, captureMetadata, segs)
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
			return q.installReplicaViewWithModeLocked(cctx, m, captureGrowing, true, v, 0, install)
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
	q.updateSplitSource(ch, &req)
	require.True(t, mgr.TryAcquireLocked(req, nil))
	<-ready

	// Cutover arrives (SwitchTimetick = 150); attempt 1 failed during prewarm and waitSplitSourceSwitch rebuilds on retry.
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 2}},
		Meta: drainingMeta,
	})

	// Attempt 1 fails and triggers rebuild; attempt 2 succeeds.
	require.ErrorIs(t, q.waitSplitSourceSwitch(ctx, t1), merr.ErrServiceUnavailable)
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

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	require.NoError(t, walsummary.NewStore(cm, "p1", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 50, Term: 1},
	}))
	require.NoError(t, walsummary.NewStore(cm, "p0", 1).WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 140, Term: 1},
	}))

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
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
	q.updateSplitSource(ch, &snview.AcquireResource{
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
	ch.splitMu.Lock()
	origFollower := ch.splitFollower
	ch.splitMu.Unlock()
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
	// WHILE secondary recapture has unlocked q.events to run readSplitParentTail!
	var injectedOnce sync.Once
	injectDuringTailScan = func() {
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

	// 1. Secondary CaptureQueryViewWithContext (PreparePartitions) during Prewarming (switchTick == 0):
	var recapturedGrowing walview.VChannelWALView
	require.True(t, initialView.CaptureQueryViewWithContext(ctx, prewarmMeta, func(v walview.VChannelWALView) {
		recapturedGrowing = v
	}))
	if recapturedGrowing.TransformLogStream != nil {
		defer recapturedGrowing.TransformLogStream.Close()
	}
	require.False(t, followerCloser.closed.Load(), "secondary recapture must NEVER close ch.splitFollower")
	ch.splitMu.Lock()
	require.Same(t, origFollower, ch.splitFollower, "secondary recapture must preserve the original splitSourceFollower")
	ch.splitMu.Unlock()
	require.EqualValues(t, 135, recapturedGrowing.BaseSplitSourceTimeTick)
	require.Len(t, recapturedGrowing.SegmentSnapshot.Segments, 2, "must materialize both bounded tail (701) and atomic tap (702)")

	// 2. Secondary CaptureQueryMetadata (idf) during Prewarming (switchTick == 0):
	injectDuringTailScan = nil
	var recapturedMeta walview.VChannelWALView
	require.True(t, initialView.CaptureQueryMetadata(ctx, prewarmMeta, func(v walview.VChannelWALView) {
		recapturedMeta = v
	}))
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
	q.startSplitSourceFollower(&viewpb.QueryViewMeta{CollectionId: 40, Vchannel: t1, SplitSource: &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 50, SwitchTimetick: 50}})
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
	ch.splitMu.Lock()
	require.NotNil(t, ch.splitSource)
	require.Equal(t, srcVC, ch.lastParentVC)
	require.Contains(t, ch.preDrainSealedAt, int64(801))
	ch.splitMu.Unlock()

	// Replica 3 acquires an EARLIER post-drain view dv52 (< dv53): syncSplitSource MUST emit a tightened SplitSourceDrainedEvent(dv52)!
	key3 := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 3}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv52, QueryVersion: 1}}
	q.updateSplitSource(ch, &snview.AcquireResource{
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
	ch.splitMu.Lock()
	require.Nil(t, ch.splitFollower)
	require.Nil(t, ch.splitSource)
	require.Empty(t, ch.lastParentVC)
	require.Empty(t, ch.preDrainSealedAt)
	require.Empty(t, ch.splitTrackedSegments)
	ch.splitMu.Unlock()
}
