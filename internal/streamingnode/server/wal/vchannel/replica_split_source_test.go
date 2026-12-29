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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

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

type fakeSplitCloser struct {
	closed atomic.Bool
}

func (c *fakeSplitCloser) Close() { c.closed.Store(true) }

func TestSplitSourceFollowerFilteringAndCutoverBarrier(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_1v0"
	t1 := "p1_1v1"
	t2 := "p2_1v2"

	var mu sync.Mutex
	var forwarded []message.ImmutableMessage
	var barriers []uint64
	closer := &fakeSplitCloser{}
	handleReady := make(chan func(message.ImmutableMessage) bool, 1)

	f := newSplitSourceFollower(ctx, srcVC, t1, 10, 0, func(_ context.Context, ev walview.VChannelResourceEvent) {
		require.True(t, ev.FromSplitSource)
		mu.Lock()
		if ev.Message != nil {
			forwarded = append(forwarded, ev.Message)
		}
		if ev.QueryBarrier != nil {
			barriers = append(barriers, ev.QueryBarrier.TimeTick)
		}
		mu.Unlock()
	}, func(_ context.Context, parentPC, parentVC string, startAfter uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		require.Equal(t, "p0", parentPC)
		require.Equal(t, srcVC, parentVC)
		require.EqualValues(t, 10, startAfter)
		handleReady <- handle
		return closer, nil
	})
	defer f.Close()

	handle := <-handleReady
	id := rmq.NewRmqID(1)
	mkCreate := func(segID int64, target string, ts uint64) message.ImmutableMessage {
		return message.NewCreateSegmentMessageBuilderV2().
			WithVChannel(srcVC).
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 2, SegmentId: segID}).
			WithBody(&message.CreateSegmentMessageBody{}).
			WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: target}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}
	mkInsert := func(segID int64, target string, ts uint64) message.ImmutableMessage {
		return message.NewInsertMessageBuilderV1().
			WithVChannel(srcVC).
			WithHeader(&message.InsertMessageHeader{
				CollectionId: 1,
				Partitions: []*messagespb.PartitionSegmentAssignment{{
					PartitionId:       2,
					SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: segID},
				}},
			}).
			WithBody(&message.InsertRequest{}).
			WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: target}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}
	mkDelete := func(target string, ts uint64) message.ImmutableMessage {
		b := message.NewDeleteMessageBuilderV1().
			WithVChannel(srcVC).
			WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).
			WithBody(&message.DeleteRequest{})
		if target != "" {
			b = b.WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: target})
		}
		return b.MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}
	mkFlush := func(segID int64, ts uint64) message.ImmutableMessage {
		return message.NewFlushMessageBuilderV2().
			WithVChannel(srcVC).
			WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 2, SegmentId: segID}).
			WithBody(&message.FlushMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}

	// Prewarm: T1 messages forwarded, T2 messages dropped, untagged delete forwarded,
	// Flush forwarded only for tracked T1 segment.
	require.True(t, handle(mkCreate(101, t1, 20)))
	require.True(t, handle(mkCreate(202, t2, 21)))
	require.True(t, handle(mkInsert(101, t1, 25)))
	require.True(t, handle(mkInsert(202, t2, 26)))
	require.True(t, handle(mkDelete(t1, 30)))
	require.True(t, handle(mkDelete(t2, 31)))
	require.True(t, handle(mkDelete("", 32)))
	require.True(t, handle(mkFlush(101, 35)))
	require.True(t, handle(mkFlush(202, 36)))

	// Cutover at SwitchTimeTick == 50: WaitSwitch blocks until S reaches >= 50.
	f.SetSwitchTimeTick(50)
	waitDone := make(chan error, 1)
	go func() { waitDone <- f.WaitSwitch(ctx) }()
	select {
	case <-waitDone:
		t.Fatal("WaitSwitch returned before S reached SwitchTimeTick")
	case <-time.After(20 * time.Millisecond):
	}

	// SwitchShardSplit on S at tick 50 finishes the follower and closes the scanner.
	act := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(srcVC).
		WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 7, SourceVchannel: srcVC, TargetVchannels: []string{t1, t2}, SwitchTimeTick: 50}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(50).IntoImmutableMessage(id)
	require.False(t, handle(act))
	require.NoError(t, <-waitDone)
	require.Eventually(t, closer.closed.Load, 2*time.Second, time.Millisecond)

	// Any further message > 50 is ignored.
	require.False(t, handle(mkInsert(101, t1, 60)))

	mu.Lock()
	require.Len(t, forwarded, 5) // create(101), insert(101), delete(t1), delete(""), flush(101)
	require.Equal(t, []uint64{36, 50}, barriers)
	mu.Unlock()
}

func TestReplicaQueriesSplitSourceCaptureAndSeals(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_10v0"
	t1 := "p1_10v1"
	t2 := "p2_10v2"

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(ctx, "p0").Return([]*streamingpb.SegmentAssignmentMeta{
		{
			SegmentId:           501,
			CollectionId:        10,
			PartitionId:         2,
			Vchannel:            srcVC,
			SplitTargetVchannel: t1,
			State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
			Stat:                &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 15},
		},
		{SegmentId: 502, CollectionId: 10, PartitionId: 2, Vchannel: srcVC, SplitTargetVchannel: t1, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 2}},
		{SegmentId: 503, CollectionId: 10, PartitionId: 2, Vchannel: srcVC, SplitTargetVchannel: t2, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING},
	}, nil)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	parentStore := walsummary.NewStore(cm, "p0", 1)
	require.NoError(t, parentStore.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 80, Term: 1},
	}))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat), resource.OptChunkManager(cm))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	q.splitSourceScanner = func(_ context.Context, _, _ string, _ uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		id := rmq.NewRmqID(1)
		act := message.NewSwitchShardSplitMessageBuilderV2().
			WithVChannel(srcVC).
			WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 10, SplitTaskId: 7, SourceVchannel: srcVC, TargetVchannels: []string{t1, t2}, SwitchTimeTick: 50}).
			WithBody(&message.SwitchShardSplitMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(50).IntoImmutableMessage(id)
		go func() { handle(act) }()
		return &fakeSplitCloser{}, nil
	}

	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)
	dv2 := qviews.DataVersion{StreamingVersion: 2}
	meta := &viewpb.QueryViewMeta{
		CollectionId: 10,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv2.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 50},
	}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:              qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv2, QueryVersion: 1}},
		Meta:             meta,
		SealedSegmentIDs: []int64{502},
	})
	require.Nil(t, ch.splitFollower, "follower must not start before runtime installation")
	q.startSplitSourceFollower(meta)
	require.NotNil(t, ch.splitFollower)

	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))

	// syncSplitSourceSeals emits SegmentSealedEvent for 502 from SealedSegmentIDs / parent catalog.
	var sealed []int64
	require.NoError(t, q.syncSplitSourceSeals(ctx, t1, dv2, func(ev walview.VChannelResourceEvent) bool {
		if ev.SegmentSealed != nil {
			sealed = append(sealed, ev.SegmentSealed.SegmentID)
		}
		return true
	}))
	require.Equal(t, []int64{502}, sealed)

	// captureSplitParent merges only T1-pure segments (501 unsealed, 502 sealed) and ignores T2 (503).
	segs := map[int64]*streamingpb.SegmentAssignmentMeta{}
	parentCap, err := q.captureSplitParent(ctx, meta, captureGrowing, segs)
	require.NoError(t, err)
	require.NotNil(t, parentCap)
	require.EqualValues(t, 14, parentCap.parentStartAfter)
	require.EqualValues(t, 50, parentCap.parentEnd, "parentEnd must clamp durable summary EndTimeTick(80) to switchTick(50)")
	var nilCap *splitParentCapture
	tgtStream := &fakeTLStream{done: make(chan struct{})}
	require.Equal(t, tgtStream, nilCap.wrapStream(ctx, tgtStream))
	wrapped := parentCap.wrapStream(ctx, tgtStream)
	require.NotNil(t, wrapped)
	require.NoError(t, wrapped.Close())
	require.Contains(t, segs, int64(501))
	require.Contains(t, segs, int64(502))
	require.NotContains(t, segs, int64(503))

	// buildReplicaView handles PrepareShardSplit in WAL tail so fresh target vchannels recover cleanly.
	id := rmq.NewRmqID(1)
	prep := message.NewPrepareShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 10, SplitTaskId: 7, SourceVchannel: srcVC, TargetVchannels: []string{t1, t2}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: &schemapb.CollectionSchema{Name: "c"}, PartitionIds: []int64{2}}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(15).IntoImmutableMessage(id)
	view, err := buildReplicaView(ctx, meta, nil, segs, []message.ImmutableMessage{prep}, 60)
	require.NoError(t, err)
	require.Len(t, view.SegmentSnapshot.Segments, 1)
	require.EqualValues(t, 501, view.SegmentSnapshot.Segments[0].SegmentID)
	require.Len(t, view.SegmentSnapshot.FlushedSegments, 1)
	require.EqualValues(t, 502, view.SegmentSnapshot.FlushedSegments[0].SegmentID)
}

func TestReplicaQueriesRestartPreservesAuthoritativeParentSealVersion(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_10v0"
	t1 := "p1_10v1"

	dv5 := qviews.DataVersion{StreamingVersion: 5}
	dv7 := qviews.DataVersion{StreamingVersion: 7}
	assignments := []*streamingpb.SegmentAssignmentMeta{
		{
			SegmentId:           502,
			CollectionId:        10,
			PartitionId:         2,
			Vchannel:            srcVC,
			SplitTargetVchannel: t1,
			State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			SealedAtDataVersion: dv5.IntoProto(),
		},
	}
	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(ctx, "p0").RunAndReturn(func(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		return assignments, nil
	})
	cat.EXPECT().ListSegmentAssignment(ctx, "p1").Return(nil, nil).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)
	meta := &viewpb.QueryViewMeta{
		CollectionId: 10,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv7.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 50},
	}
	// Simulate restart at DataVersion 7/1 where SealedSegmentIDs lists historical segment 502.
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:              qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv7, QueryVersion: 1}},
		Meta:             meta,
		SealedSegmentIDs: []int64{502, 599},
	})

	segs := map[int64]*streamingpb.SegmentAssignmentMeta{}
	_, err := q.captureSplitParent(ctx, meta, captureGrowing, segs)
	require.NoError(t, err)
	require.Equal(t, dv5, qviews.FromProtoDataVersion(segs[502].GetSealedAtDataVersion()))

	sealedEvents := map[int64]qviews.DataVersion{}
	require.NoError(t, q.syncSplitSourceSeals(ctx, t1, dv7, func(ev walview.VChannelResourceEvent) bool {
		if ev.SegmentSealed != nil {
			sealedEvents[ev.SegmentSealed.SegmentID] = ev.SegmentSealed.SealedAtDataVersion
		}
		return true
	}))
	// 502 uses persisted 5/0 from parent catalog; 599 (absent from parent catalog) must NOT synthesize a seal version from target view 7/1.
	require.Equal(t, dv5, sealedEvents[502])
	_, has599 := sealedEvents[599]
	require.False(t, has599)

	// If parent catalog still has SealedAtDataVersion == nil for a segment already in SealedSegmentIDs,
	// both captureSplitParent and syncSplitSourceSeals wait with ErrServiceNotReady rather than guessing 7/1.
	assignments = []*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           502,
		CollectionId:        10,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
	}}
	_, err = q.captureSplitParent(ctx, meta, captureGrowing, map[int64]*streamingpb.SegmentAssignmentMeta{})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	err = q.syncSplitSourceSeals(ctx, t1, dv7, func(walview.VChannelResourceEvent) bool { return true })
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

type fakeTLStream struct {
	entries    []*streamingpb.TransformLogEntry
	syncUp     uint64
	done       chan struct{}
	subscribes atomic.Int32
}

func (s *fakeTLStream) Subscribe(_ context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	s.subscribes.Add(1)
	if opt.EndTimeTick > 0 && opt.EndTimeTick < opt.StartAfterTimeTick {
		return nil, wal.ErrTransformLogInvalidReadOption
	}
	go func() {
		for _, e := range s.entries {
			if e.GetTimeTick() > opt.StartAfterTimeTick && (opt.EndTimeTick == 0 || e.GetTimeTick() <= opt.EndTimeTick) {
				opt.Handler.Handle(wal.TransformLogStreamEvent{Entry: e})
			}
		}
		opt.Handler.Handle(wal.TransformLogStreamEvent{SyncUp: &wal.TransformLogSyncUp{TimeTick: s.syncUp}})
	}()
	return fakeTLSub{vc: opt.VChannel}, nil
}

func (s *fakeTLStream) Done() <-chan struct{} { return s.done }
func (s *fakeTLStream) Error() error          { return nil }
func (s *fakeTLStream) Close() error          { return nil }

type fakeTLSub struct{ vc string }

func (s fakeTLSub) ID() int64        { return 1 }
func (s fakeTLSub) VChannel() string { return s.vc }
func (s fakeTLSub) Close() error     { return nil }

type collectTLHandler struct {
	mu    sync.Mutex
	ticks []uint64
	done  chan struct{}
	once  sync.Once
}

func (h *collectTLHandler) Handle(ev wal.TransformLogStreamEvent) {
	if ev.Entry != nil {
		h.mu.Lock()
		h.ticks = append(h.ticks, ev.Entry.GetTimeTick())
		h.mu.Unlock()
	}
	if ev.SyncUp != nil {
		h.once.Do(func() { close(h.done) })
	}
}
func (h *collectTLHandler) Close() {}

func TestChainedTransformLogStream(t *testing.T) {
	t.Run("draining chains parent P_source summary range into post-switch P_target range", func(t *testing.T) {
		parent := &fakeTLStream{
			entries: []*streamingpb.TransformLogEntry{{TimeTick: 20}, {TimeTick: 45}, {TimeTick: 55}},
			syncUp:  45,
			done:    make(chan struct{}),
		}
		target := &fakeTLStream{
			entries: []*streamingpb.TransformLogEntry{{TimeTick: 65}, {TimeTick: 80}},
			syncUp:  80,
			done:    make(chan struct{}),
		}
		chained := newChainedTransformLogStream("p0_1v0", 10, 45, 50, parent, target)
		defer func() { _ = chained.Close() }()

		h := &collectTLHandler{done: make(chan struct{})}
		sub, err := chained.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
			VChannel:           "p1_1v1",
			StartAfterTimeTick: 999999, // P_source segment start must never leak into P_target subscription
			EndTimeTick:        80,
			Handler:            h,
		})
		require.NoError(t, err)
		defer func() { _ = sub.Close() }()
		<-h.done
		h.mu.Lock()
		require.Equal(t, []uint64{20, 45, 65, 80}, h.ticks)
		h.mu.Unlock()
	})

	t.Run("prewarming skips P_target subscription even when P_source TimeTick exceeds P_target", func(t *testing.T) {
		target := &fakeTLStream{done: make(chan struct{})}
		chained := newChainedTransformLogStream("p0_1v0", 465878099999, 0, 0, nil, target)
		defer func() { _ = chained.Close() }()

		h := &collectTLHandler{done: make(chan struct{})}
		sub, err := chained.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
			VChannel:           "p1_1v1",
			StartAfterTimeTick: 465878099999,
			EndTimeTick:        465878050000,
			Handler:            h,
		})
		require.NoError(t, err)
		require.Zero(t, sub.ID())
		require.Equal(t, "p1_1v1", sub.VChannel())
		require.NoError(t, sub.Close())
		<-h.done
		require.Zero(t, target.subscribes.Load())
	})

	t.Run("draining before target reaches switchTick skips target subscription and handles stage1 cancellation", func(t *testing.T) {
		target := &fakeTLStream{done: make(chan struct{})}
		chained := newChainedTransformLogStream("p0_1v0", 10, 10, 50, nil, target)
		defer func() { _ = chained.Close() }()
		h := &collectTLHandler{done: make(chan struct{})}
		sub, err := chained.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
			VChannel:    "p1_1v1",
			EndTimeTick: 45,
			Handler:     h,
		})
		require.NoError(t, err)
		<-h.done
		_ = sub.Close()
		require.Zero(t, target.subscribes.Load())

		// Stage 1 invalid read option / subscription error propagates immediately.
		errParent := &fakeTLStream{done: make(chan struct{})}
		bad := newChainedTransformLogStream("p0_1v0", 60, 50, 50, errParent, target)
		defer func() { _ = bad.Close() }()
		// Force Stage 1 error via canceled context while parent never emits SyncUp.
		stalledParent := &stalledTLStream{done: make(chan struct{})}
		cancelCtx, cancel := context.WithCancel(t.Context())
		cancel()
		stalled := newChainedTransformLogStream("p0_1v0", 10, 40, 50, stalledParent, target)
		defer func() { _ = stalled.Close() }()
		_, err = stalled.Subscribe(cancelCtx, wal.TransformLogSubscriptionOption{VChannel: "p1_1v1", EndTimeTick: 80, Handler: h})
		require.ErrorIs(t, err, context.Canceled)
	})
}

type stalledTLStream struct{ done chan struct{} }

func (s *stalledTLStream) Subscribe(_ context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	return fakeTLSub{vc: opt.VChannel}, nil
}
func (s *stalledTLStream) Done() <-chan struct{} { return s.done }
func (s *stalledTLStream) Error() error          { return nil }
func (s *stalledTLStream) Close() error          { return nil }

func TestSplitSourceFollowerEdgePathsAndClear(t *testing.T) {
	ctx := t.Context()
	// 1. startAfter >= switchTick finishes immediately without opening scanner.
	opened := false
	f := newSplitSourceFollower(ctx, "p0_3v0", "p1_3v1", 50, 50, nil, func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		opened = true
		return &fakeSplitCloser{}, nil
	})
	require.NoError(t, f.WaitSwitch(ctx))
	require.False(t, opened)
	f.Close()

	// 2. openScan error surfaces through WaitSwitch.
	fErr := newSplitSourceFollower(ctx, "p0_3v0", "p1_3v1", 10, 50, nil, func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		return nil, context.DeadlineExceeded
	})
	require.ErrorIs(t, fErr.WaitSwitch(ctx), context.DeadlineExceeded)
	fErr.Close()

	// 3. SetSwitchTimeTick after already reaching >= switchTick closes scanner immediately.
	closer := &fakeSplitCloser{}
	handleCh := make(chan func(message.ImmutableMessage) bool, 1)
	fLate := newSplitSourceFollower(ctx, "p0_3v0", "p1_3v1", 10, 0, nil, func(_ context.Context, _, _ string, _ uint64, h func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		handleCh <- h
		return closer, nil
	})
	h := <-handleCh
	id := rmq.NewRmqID(1)
	del := message.NewDeleteMessageBuilderV1().WithVChannel("p0_3v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 3}).WithBody(&message.DeleteRequest{}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(60).IntoImmutableMessage(id)
	require.True(t, h(del))
	fLate.SetSwitchTimeTick(50)
	require.NoError(t, fLate.WaitSwitch(ctx))
	require.True(t, closer.closed.Load())

	// 4. splitScannerHandler obeys MessageHandler contract on nil and non-nil messages.
	calls := 0
	sh := &splitScannerHandler{handle: func(message.ImmutableMessage) bool { calls++; return false }}
	upstream := make(chan message.ImmutableMessage, 1)
	upstream <- del
	inRes := sh.Handle(message.HandleParam{Ctx: ctx, Upstream: upstream})
	require.False(t, inRes.MessageHandled, "must never advance PendingQueue when param.Message is nil")
	require.Equal(t, del, inRes.Incoming)
	require.NoError(t, inRes.Error)

	require.True(t, sh.Handle(message.HandleParam{Ctx: ctx, Message: del}).MessageHandled)
	require.True(t, sh.Handle(message.HandleParam{Ctx: ctx, Message: del}).MessageHandled)
	require.Equal(t, 1, calls)

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	cancelRes := sh.Handle(message.HandleParam{Ctx: canceledCtx, Upstream: make(chan message.ImmutableMessage)})
	require.False(t, cancelRes.MessageHandled)
	require.ErrorIs(t, cancelRes.Error, context.Canceled)

	closedUpstream := make(chan message.ImmutableMessage)
	close(closedUpstream)
	closedRes := sh.Handle(message.HandleParam{Ctx: ctx, Upstream: closedUpstream})
	require.False(t, closedRes.MessageHandled)
	require.ErrorIs(t, closedRes.Error, context.Canceled)
	msgCancelRes := sh.Handle(message.HandleParam{Ctx: canceledCtx, Message: del})
	require.False(t, msgCancelRes.MessageHandled)
	require.ErrorIs(t, msgCancelRes.Error, context.Canceled)
	sh.Close()

	// 5. updateSplitSource defers follower creation until startSplitSourceFollower,
	// propagates cutover SwitchTimetick, and closes prewarm follower when cleared.
	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	q.splitSourceScanner = func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		return &fakeSplitCloser{}, nil
	}
	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert("p1_3v1", ch)
	prewarmMeta := &viewpb.QueryViewMeta{Vchannel: "p1_3v1", SplitSource: &viewpb.SplitSource{ParentVchannel: "p0_3v0", GrowingStartAfterTimetick: 10}}
	q.updateSplitSource(ch, &snview.AcquireResource{Meta: prewarmMeta})
	require.Nil(t, ch.splitFollower)
	q.startSplitSourceFollower(prewarmMeta)
	require.NotNil(t, ch.splitFollower)
	// Clearing before any SwitchTimetick retains the prewarm follower until T_switch
	// is resolved and reached, rather than dropping parent replay prematurely.
	q.updateSplitSource(ch, &snview.AcquireResource{
		Meta: &viewpb.QueryViewMeta{Vchannel: "p1_3v1"},
	})
	require.NotNil(t, ch.splitFollower)
	ch.splitFollower.Close()
	ch.splitFollower = nil
	// Propagating SwitchTimetick onto an active follower sets its cutover tick.
	q.updateSplitSource(ch, &snview.AcquireResource{Meta: prewarmMeta})
	q.startSplitSourceFollower(prewarmMeta)
	require.NotNil(t, ch.splitFollower)
	q.updateSplitSource(ch, &snview.AcquireResource{
		Meta: &viewpb.QueryViewMeta{Vchannel: "p1_3v1", SplitSource: &viewpb.SplitSource{ParentVchannel: "p0_3v0", GrowingStartAfterTimetick: 10, SwitchTimetick: 50}},
	})
	ch.splitFollower.mu.Lock()
	require.EqualValues(t, 50, ch.splitFollower.switchTick)
	ch.splitFollower.mu.Unlock()

	// 6. chainedTransformLogStream nil edge cases and Done/Error delegation.
	tgt := &fakeTLStream{done: make(chan struct{})}
	require.Nil(t, newChainedTransformLogStream("s", 0, 0, 50, nil, nil))
	cParentOnly := newChainedTransformLogStream("s", 0, 0, 50, tgt, nil)
	require.NotNil(t, cParentOnly.Done())
	require.NoError(t, cParentOnly.Error())
	require.NoError(t, cParentOnly.Close())
	c := newChainedTransformLogStream("s", 0, 0, 50, tgt, tgt)
	require.Equal(t, tgt.Done(), c.Done())
	require.NoError(t, c.Error())
	ph := &chainedParentHandler{onDone: func() {}}
	ph.Close()

	// 7. tryCaptureFromWriter defers SplitSource growing/metadata captures to
	// the catalog path so parent segments and TransformLog chaining are preserved.
	handled, err := q.tryCaptureFromWriter(ctx, &viewpb.QueryViewMeta{
		Vchannel:    "p1_3v1",
		SplitSource: &viewpb.SplitSource{ParentVchannel: "p0_3v0", GrowingStartAfterTimetick: 10},
	}, captureGrowing, func(walview.VChannelWALView) {})
	require.NoError(t, err)
	require.False(t, handled)
}

type splitTestRuntimeBuilder struct {
	build func() queryresource.QueryRuntimeModule
}

func (b splitTestRuntimeBuilder) NewRuntime() (queryresource.QueryRuntimeModule, error) {
	return b.build(), nil
}

type splitTestRuntimeModule struct {
	prepare func(context.Context, walview.VChannelWALView) error
	apply   func(walview.VChannelResourceEvent)
}

func (m *splitTestRuntimeModule) Prepare(ctx context.Context, v walview.VChannelWALView) error {
	return m.prepare(ctx, v)
}

func (m *splitTestRuntimeModule) ApplyLiveEvent(_ context.Context, ev walview.VChannelResourceEvent) error {
	if m.apply != nil {
		m.apply(ev)
	}
	return nil
}

func (m *splitTestRuntimeModule) Advance(qviews.DataVersion) {}
func (m *splitTestRuntimeModule) Close()                     {}

func TestSplitSourceFollowerStartupBufferingAndRetryRescan(t *testing.T) {
	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p1").Return(nil, nil).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))
	ctx := t.Context()
	srcVC := "p0_77v0"
	t1 := "p1_77v1"
	id := rmq.NewRmqID(1)

	mkCreate := func(segID int64, ts uint64) message.ImmutableMessage {
		return message.NewCreateSegmentMessageBuilderV2().
			WithVChannel(srcVC).
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 77, PartitionId: 2, SegmentId: segID}).
			WithBody(&message.CreateSegmentMessageBody{}).
			WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}
	mkInsert := func(segID int64, ts uint64) message.ImmutableMessage {
		return message.NewInsertMessageBuilderV1().
			WithVChannel(srcVC).
			WithHeader(&message.InsertMessageHeader{
				CollectionId: 77,
				Partitions: []*messagespb.PartitionSegmentAssignment{{
					PartitionId:       2,
					SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: segID},
				}},
			}).
			WithBody(&message.InsertRequest{}).
			WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	q.SetWriter(false) // standby replica retries local preparation failures

	var scanAttempts atomic.Int32
	closer1 := &fakeSplitCloser{}
	closer2 := &fakeSplitCloser{}
	handle1Ch := make(chan func(message.ImmutableMessage) bool, 1)
	handle2Ch := make(chan func(message.ImmutableMessage) bool, 1)

	q.splitSourceScanner = func(_ context.Context, parentPC, parentVC string, startAfter uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		require.Equal(t, "p0", parentPC)
		require.Equal(t, srcVC, parentVC)
		require.EqualValues(t, 9, startAfter)
		if scanAttempts.Add(1) == 1 {
			handle1Ch <- handle
			return closer1, nil
		}
		handle2Ch <- handle
		return closer2, nil
	}

	sched := nodescheduler.New(2)
	defer sched.Close()

	var prepAttempts atomic.Int32
	prep1Entered := make(chan struct{})
	prep1Release := make(chan struct{})
	prep2Entered := make(chan struct{})
	prep2Release := make(chan struct{})

	var appliedMu sync.Mutex
	var appliedFrom2 []uint64

	var ch *queryChannel
	mgr := queryresource.NewManager(queryresource.Config{
		RetryFailedPreparation: q.RetryFailedPreparation,
		Scheduler:              sched,
		Dispatcher:             q.dispatch,
		CaptureView: func(cctx context.Context, m *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			q.events.Lock()
			defer q.events.Unlock()
			return q.installReplicaViewLocked(cctx, m, captureGrowing, walview.VChannelWALView{
				CollectionID: m.GetCollectionId(),
				VChannel:     m.GetVchannel(),
			}, install)
		},
		Builders: []queryresource.QueryRuntimeModuleBuilder{
			splitTestRuntimeBuilder{build: func() queryresource.QueryRuntimeModule {
				attempt := prepAttempts.Add(1)
				return &splitTestRuntimeModule{
					prepare: func(pctx context.Context, _ walview.VChannelWALView) error {
						if attempt == 1 {
							close(prep1Entered)
							select {
							case <-prep1Release:
							case <-pctx.Done():
								return pctx.Err()
							}
							return nodescheduler.ErrDelay
						}
						close(prep2Entered)
						select {
						case <-prep2Release:
							return nil
						case <-pctx.Done():
							return pctx.Err()
						}
					},
					apply: func(ev walview.VChannelResourceEvent) {
						if attempt == 2 && ev.Message != nil {
							appliedMu.Lock()
							appliedFrom2 = append(appliedFrom2, ev.Message.TimeTick())
							appliedMu.Unlock()
						}
					},
				}
			}},
		},
	})
	ch = &queryChannel{
		resources: mgr,
		refs:      make(map[qviews.QueryViewKey]*snview.AcquireResource),
	}
	defer mgr.Close()
	q.active.Insert(t1, ch)

	dv1 := qviews.DataVersion{StreamingVersion: 1}
	meta := &viewpb.QueryViewMeta{
		CollectionId: 77,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv1.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10},
	}
	ready := make(chan struct{})
	req := snview.AcquireResource{
		Key:     qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv1, QueryVersion: 1}},
		Meta:    meta,
		OnReady: func() { close(ready) },
	}

	// updateSplitSource alone must NOT launch a follower before runtime installation.
	q.updateSplitSource(ch, &req)
	require.Zero(t, scanAttempts.Load())

	// Acquire triggers build attempt #1 -> installReplicaViewLocked -> follower #1.
	require.True(t, mgr.TryAcquireLocked(req, nil))
	<-prep1Entered
	h1 := <-handle1Ch
	require.True(t, h1(mkCreate(101, 20)))
	close(prep1Release) // fail attempt #1 so QueryRuntime #1 closes and retries

	// Attempt #2 closes follower #1 and opens follower #2 rescanning from startAfter=10.
	<-prep2Entered
	h2 := <-handle2Ch
	require.True(t, closer1.closed.Load(), "failed runtime attempt must close stale follower before retry")

	// Even if a late/stale callback from attempt #1 had fired, CurrentObserver bound
	// follower #1 to closed runtime #1; meanwhile follower #2 emits startup messages
	// BEFORE Prepare #2 finishes, and QueryRuntime #2 buffers them without dropping.
	require.False(t, h1(mkInsert(101, 99)))
	require.True(t, h2(mkCreate(101, 20)))
	require.True(t, h2(mkInsert(101, 25)))
	close(prep2Release)

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for QueryRuntime readiness after retry")
	}
	require.Eventually(t, func() bool {
		appliedMu.Lock()
		defer appliedMu.Unlock()
		return len(appliedFrom2) == 2
	}, 2*time.Second, time.Millisecond)
	appliedMu.Lock()
	require.Equal(t, []uint64{20, 25}, appliedFrom2)
	appliedMu.Unlock()
}

func TestSplitSourceSyncAcrossCompactionVersionAndPostDrain(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_10v0"
	t1 := "p1_10v1"

	var parentAssignments []*streamingpb.SegmentAssignmentMeta
	localAssignments := []*streamingpb.SegmentAssignmentMeta{
		{
			SegmentId:           901,
			CollectionId:        10,
			PartitionId:         2,
			Vchannel:            t1,
			State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			SealedAtDataVersion: (&qviews.DataVersion{StreamingVersion: 6}).IntoProto(),
		},
	}
	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(ctx, "p0").RunAndReturn(func(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		return parentAssignments, nil
	})
	cat.EXPECT().ListSegmentAssignment(ctx, "p1").RunAndReturn(func(context.Context, string) ([]*streamingpb.SegmentAssignmentMeta, error) {
		return localAssignments, nil
	}).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))
	t.Cleanup(func() { resource.InitForTest(t) })

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)

	// Step 1: Prewarming at dv=5/0 (RequiredStreamingVersion=0) while parent segment 505 is still flushing.
	dv50 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 0}
	parentAssignments = []*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           505,
		CollectionId:        10,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
	}}
	meta50 := &viewpb.QueryViewMeta{
		CollectionId: 10,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv50.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10},
	}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv50, QueryVersion: 1}},
		Meta: meta50,
	})

	var mu sync.Mutex
	emitted := make(map[int64]qviews.DataVersion)
	var events []walview.VChannelResourceEvent
	record := func(ev walview.VChannelResourceEvent) bool {
		events = append(events, ev)
		return true
	}
	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv50, &mu, emitted, record))
	require.Empty(t, events)

	// Step 2: Parent segment 505 finishes flushing at 5/0, and SwitchShardSplitView publishes dv=5/1
	// (only CompactionVersion advances 0->1, RequiredStreamingVersion remains 0).
	parentAssignments = []*streamingpb.SegmentAssignmentMeta{{
		SegmentId:           505,
		CollectionId:        10,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
		SealedAtDataVersion: dv50.IntoProto(),
	}}
	dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
	meta51 := &viewpb.QueryViewMeta{
		CollectionId: 10,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv51.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 50},
	}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:              qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv51, QueryVersion: 1}},
		Meta:             meta51,
		SealedSegmentIDs: []int64{505, 901},
	})
	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv51, &mu, emitted, record))
	require.Len(t, events, 1, "must emit seal for 505 at 5/1 without touching local segment 901")
	require.EqualValues(t, 505, events[0].SegmentSealed.SegmentID)
	require.Equal(t, dv50, events[0].SegmentSealed.SealedAtDataVersion)

	// Step 3: Post-drain dv=5/2 clears SplitSource=nil while coalescing a last drained segment 506.
	events = nil
	dv52 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 2}
	parentAssignments = append(parentAssignments, &streamingpb.SegmentAssignmentMeta{
		SegmentId:           506,
		CollectionId:        10,
		PartitionId:         2,
		Vchannel:            srcVC,
		SplitTargetVchannel: t1,
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
		SealedAtDataVersion: dv51.IntoProto(),
	})
	meta52 := &viewpb.QueryViewMeta{
		CollectionId: 10,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv52.IntoProto(), QueryVersion: 1},
	}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:              qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv52, QueryVersion: 1}},
		Meta:             meta52,
		SealedSegmentIDs: []int64{505, 506, 901},
	})
	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv52, &mu, emitted, record))
	require.Len(t, events, 2, "must emit final seal 506 plus post-drain SplitSourceDrainedEvent")
	require.NotNil(t, events[0].SegmentSealed)
	require.EqualValues(t, 506, events[0].SegmentSealed.SegmentID)
	require.Equal(t, dv51, events[0].SegmentSealed.SealedAtDataVersion)
	require.NotNil(t, events[1].SplitSourceDrained)
	require.Equal(t, dv52, events[1].SplitSourceDrained.DataVersion)
	require.True(t, events[1].FromSplitSource)

	// Subsequent normal views after drain are O(1) no-ops.
	events = nil
	dv70 := qviews.DataVersion{StreamingVersion: 7}
	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv70, &mu, emitted, record))
	require.Empty(t, events)
}

type fakeStatusSplitScanner struct {
	fakeSplitCloser
	doneCh chan struct{}
	err    error
}

func (s *fakeStatusSplitScanner) Done() <-chan struct{} { return s.doneCh }
func (s *fakeStatusSplitScanner) Error() error          { return s.err }

func buildTestSplitInsertMsg(vchannel, splitTarget string, segID int64, tick uint64, txnCtx *message.TxnContext) message.ImmutableMessage {
	version := int32(1)
	b := message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeader{
			CollectionId:  10,
			SchemaVersion: &version,
			Partitions: []*messagespb.PartitionSegmentAssignment{{
				PartitionId:       2,
				Rows:              1,
				SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: segID},
			}},
		}).
		WithBody(&message.InsertRequest{})
	if splitTarget != "" {
		b.WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: splitTarget})
	}
	mut := b.MustBuildMutable().WithTimeTick(tick)
	if txnCtx != nil {
		mut = mut.WithTxnContext(*txnCtx)
	}
	id := rmq.NewRmqID(int64(tick))
	return mut.WithLastConfirmed(id).IntoImmutableMessage(id)
}

func buildTestSplitTxnMsg(vchannel string, commitTick uint64, inners ...message.ImmutableMessage) message.ImmutableTxnMessage {
	txnCtx := message.TxnContext{TxnID: message.TxnID(commitTick), Keepalive: time.Second}
	beginID := rmq.NewRmqID(int64(commitTick*10 + 1))
	begin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.BeginTxnMessageHeader{KeepaliveMilliseconds: 1000}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(commitTick - 1).
		WithTxnContext(txnCtx).
		WithLastConfirmed(beginID).
		IntoImmutableMessage(beginID)
	tb := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	for _, m := range inners {
		tb.Add(m)
	}
	commitID := rmq.NewRmqID(int64(commitTick*10 + 2))
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().
		WithTimeTick(commitTick).
		WithTxnContext(txnCtx).
		WithLastConfirmed(commitID).
		IntoImmutableMessage(commitID)
	txn, err := tb.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	if err != nil {
		panic(err)
	}
	return txn
}

func TestSplitSourceTxnUnpackingAndFiltering(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_10v0"
	t1 := "p1_10v1"
	t2 := "p2_10v2"

	txnCtx20 := &message.TxnContext{TxnID: 20, Keepalive: time.Second}
	mixedTxn := buildTestSplitTxnMsg(
		srcVC,
		20,
		buildTestSplitInsertMsg(srcVC, t1, 701, 18, txnCtx20),
		buildTestSplitInsertMsg(srcVC, t2, 702, 19, txnCtx20),
	)
	txnCtx30 := &message.TxnContext{TxnID: 30, Keepalive: time.Second}
	multiMatchTxn := buildTestSplitTxnMsg(
		srcVC,
		30,
		buildTestSplitInsertMsg(srcVC, t1, 703, 27, txnCtx30),
		buildTestSplitInsertMsg(srcVC, t2, 704, 28, txnCtx30),
		buildTestSplitInsertMsg(srcVC, t1, 705, 29, txnCtx30),
	)
	txnCtx40 := &message.TxnContext{TxnID: 40, Keepalive: time.Second}
	otherOnlyTxn := buildTestSplitTxnMsg(
		srcVC,
		40,
		buildTestSplitInsertMsg(srcVC, t2, 706, 38, txnCtx40),
		buildTestSplitInsertMsg(srcVC, t2, 707, 39, txnCtx40),
	)

	// 1. Verify live splitSourceFollower unpacks mixed Txns, reassembles multi-match
	// Txns at commitTick without leaking T2 segments, and emits final barrier on T2-only Txn.
	var observed []walview.VChannelResourceEvent
	follower := newSplitSourceFollower(
		ctx,
		srcVC,
		t1,
		10,
		40,
		func(_ context.Context, ev walview.VChannelResourceEvent) {
			observed = append(observed, ev)
		},
		func(_ context.Context, _, _ string, _ uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
			go func() {
				if handle(mixedTxn) && handle(multiMatchTxn) {
					handle(otherOnlyTxn)
				}
			}()
			return &fakeSplitCloser{}, nil
		},
	)
	require.NoError(t, follower.WaitSwitch(ctx))
	require.Len(t, observed, 3)

	// Event 0: single T1 match unpacked to standalone Insert at commit TimeTick=20.
	require.NotNil(t, observed[0].Message)
	require.Equal(t, message.MessageTypeInsert, observed[0].Message.MessageType())
	require.EqualValues(t, 20, observed[0].Message.TimeTick())
	require.Equal(t, t1, message.SplitTargetOf(observed[0].Message).GetVchannel())

	// Event 1: 2 T1 matches (out of 3) rebuilt into a filtered 2-message Txn at TimeTick=30.
	require.NotNil(t, observed[1].Message)
	require.Equal(t, message.MessageTypeTxn, observed[1].Message.MessageType())
	require.EqualValues(t, 30, observed[1].Message.TimeTick())
	rebuilt := message.AsImmutableTxnMessage(observed[1].Message)
	require.Equal(t, 2, rebuilt.Size())

	// Event 2: T2-only Txn at switchTick=40 dropped payload but emitted terminal QueryBarrier(40).
	require.Nil(t, observed[2].Message)
	require.NotNil(t, observed[2].QueryBarrier)
	require.EqualValues(t, 40, observed[2].QueryBarrier.TimeTick)

	follower.mu.Lock()
	_, has701 := follower.trackedSegments[701]
	_, has702 := follower.trackedSegments[702]
	_, has703 := follower.trackedSegments[703]
	_, has704 := follower.trackedSegments[704]
	_, has705 := follower.trackedSegments[705]
	follower.mu.Unlock()
	require.True(t, has701 && has703 && has705)
	require.False(t, has702 || has704)

	// 2. Verify readSplitParentTail applies identical Txn filtering (including full-match Txn).
	allMatchCtx := message.TxnContext{TxnID: 35, Keepalive: time.Second}
	allMatchTxn := buildTestSplitTxnMsg(srcVC, 35,
		buildTestSplitInsertMsg(srcVC, t1, 707, 34, &allMatchCtx),
		buildTestSplitInsertMsg(srcVC, t1, 708, 34, &allMatchCtx),
	)
	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(1024), 0)
	defer q.Close()
	q.splitSourceScanner = func(_ context.Context, _, _ string, _ uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		go func() {
			handle(mixedTxn)
			handle(multiMatchTxn)
			handle(allMatchTxn)
			handle(otherOnlyTxn)
		}()
		return &fakeSplitCloser{}, nil
	}
	tail, err := q.readSplitParentTail(ctx, "p0", srcVC, t1, 10, 40)
	require.NoError(t, err)
	require.Len(t, tail, 3)
	require.Equal(t, message.MessageTypeInsert, tail[0].MessageType())
	require.EqualValues(t, 20, tail[0].TimeTick())
	require.Equal(t, message.MessageTypeTxn, tail[1].MessageType())
	require.Equal(t, 2, message.AsImmutableTxnMessage(tail[1]).Size())
	require.Equal(t, message.MessageTypeTxn, tail[2].MessageType())
	require.Equal(t, 2, message.AsImmutableTxnMessage(tail[2]).Size())
}

func TestMultiReplicaPostDrainAndEarlyScannerTermination(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_11v0"
	t1 := "p1_11v1"

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p1").Return(nil, nil).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(1024), 0)
	defer q.Close()

	deliverSwitch := make(chan struct{})
	q.splitSourceScanner = func(_ context.Context, _, _ string, _ uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		go func() {
			<-deliverSwitch
			handle(buildTestSplitInsertMsg(srcVC, t1, 801, 50, nil))
		}()
		return &fakeSplitCloser{}, nil
	}

	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)

	// Replica 1 acquires V2 (dv=5/1, SwitchTimetick=50) and starts follower (blocked before 50).
	dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
	metaV2 := &viewpb.QueryViewMeta{
		CollectionId: 11,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv51.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 50},
	}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv51, QueryVersion: 1}},
		Meta: metaV2,
	})
	q.startSplitSourceFollower(metaV2)

	// Replica 2 acquires post-drain V3 (dv=5/2, SplitSource=nil) while follower has not reached 50.
	dv52 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 2}
	metaV3 := &viewpb.QueryViewMeta{
		CollectionId: 11,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv52.IntoProto(), QueryVersion: 1},
	}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv52, QueryVersion: 1}},
		Meta: metaV3,
	})

	// Replica 1's V2 syncSplitSource MUST remain blocked until follower reaches 50,
	// and once 50 arrives, V2 (dv51 < dv52) must NOT emit the post-drain barrier.
	var mu1 sync.Mutex
	emitted1 := make(map[int64]qviews.DataVersion)
	var evs1 []walview.VChannelResourceEvent
	v2Done := make(chan error, 1)
	go func() {
		v2Done <- q.syncSplitSource(ctx, t1, srcVC, dv51, &mu1, emitted1, func(ev walview.VChannelResourceEvent) bool {
			evs1 = append(evs1, ev)
			return true
		})
	}()
	select {
	case err := <-v2Done:
		t.Fatalf("replica 1 V2 unexpectedly finished before switch tick: %v", err)
	case <-time.After(40 * time.Millisecond):
	}

	close(deliverSwitch)
	require.NoError(t, <-v2Done)
	require.False(t, ch.hasDrainedEmit, "V2 (< postDrainVersion) must not mark post-drain complete")
	require.Empty(t, evs1)

	// Replica 2's V3 (dv52 >= postDrainVersion) now completes post-drain cleanly.
	var mu2 sync.Mutex
	emitted2 := make(map[int64]qviews.DataVersion)
	var evs2 []walview.VChannelResourceEvent
	require.NoError(t, q.syncSplitSource(ctx, t1, srcVC, dv52, &mu2, emitted2, func(ev walview.VChannelResourceEvent) bool {
		evs2 = append(evs2, ev)
		return true
	}))
	require.True(t, ch.hasDrainedEmit)
	require.Equal(t, dv52, ch.minDrainedEmitVersion)
	require.Len(t, evs2, 1)
	require.NotNil(t, evs2[0].SplitSourceDrained)
	require.Equal(t, dv52, evs2[0].SplitSourceDrained.DataVersion)

	// Re-acquiring post-drain V3 after follower finished clears ch.splitFollower & ch.splitSource,
	// and a subsequent cascading split from a new parent resets previous split state cleanly.
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv52, QueryVersion: 2}},
		Meta: metaV3,
	})
	require.Nil(t, ch.splitFollower)
	dv60 := qviews.DataVersion{StreamingVersion: 6}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv60, QueryVersion: 1}},
		Meta: &viewpb.QueryViewMeta{CollectionId: 11, Vchannel: t1, Version: &viewpb.QueryViewVersion{DataVersion: dv60.IntoProto(), QueryVersion: 1}, SplitSource: &viewpb.SplitSource{ParentVchannel: "p3_11v9", GrowingStartAfterTimetick: 60}},
	})
	require.False(t, ch.hasPostDrain)
	require.Zero(t, ch.latestSwitchTick)

	// Also verify early scanner termination via Done() (both non-nil and nil Error()) fails fast.
	for _, scanErr := range []error{merr.WrapErrServiceUnavailableMsg("wal closed"), nil} {
		earlyScanner := &fakeStatusSplitScanner{doneCh: make(chan struct{}), err: scanErr}
		close(earlyScanner.doneCh)
		earlyFollower := newSplitSourceFollower(ctx, srcVC, t1, 10, 80, nil, func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
			return earlyScanner, nil
		})
		require.ErrorIs(t, earlyFollower.WaitSwitch(ctx), merr.ErrServiceUnavailable)

		q.splitSourceScanner = func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
			return earlyScanner, nil
		}
		_, err := q.readSplitParentTail(ctx, "p0", srcVC, t1, 10, 80)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	}
	var closedCalled bool
	(&splitScannerHandler{onClose: func() { closedCalled = true }}).Close()
	require.True(t, closedCalled)
}

func TestCaptureSplitParentCreateSegmentAtGrowingStartAfter(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_12v0"
	t1 := "p1_12v1"
	t2 := "p2_12v2"

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().GetConsumeCheckpoint(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).Return(nil, nil).Maybe()
	// Unpersisted pending L1 segment 910 is not yet in etcd catalog when Draining capture runs.
	cat.EXPECT().ListSegmentAssignment(ctx, "p0").Return(nil, nil)
	cat.EXPECT().ListSegmentAssignment(ctx, "p1").Return(nil, nil).Maybe()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	parentStore := walsummary.NewStore(cm, "p0", 1)
	require.NoError(t, parentStore.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{StartTimeTick: 1, EndTimeTick: 80, Term: 1},
	}))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat), resource.OptChunkManager(cm))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()

	var observedStartAfter uint64
	id := rmq.NewRmqID(1)
	createAtFrontier := message.NewCreateSegmentMessageBuilderV2().
		WithVChannel(srcVC).
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 12, PartitionId: 2, SegmentId: 910}).
		WithBody(&message.CreateSegmentMessageBody{}).
		WithSplitTarget(&message.SplitTarget{Ordinal: 0, Vchannel: t1}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(100).IntoImmutableMessage(id)
	staleDeleteAtFrontier := message.NewDeleteMessageBuilderV1().
		WithVChannel(srcVC).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 12}).
		WithBody(&message.DeleteRequest{}).
		MustBuildMutable().WithLastConfirmed(rmq.NewRmqID(2)).WithTimeTick(100).IntoImmutableMessage(rmq.NewRmqID(2))
	insertAfterFrontier := buildTestSplitInsertMsg(srcVC, t1, 910, 120, nil)
	actMsg := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(srcVC).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    12,
			SplitTaskId:     9,
			SourceVchannel:  srcVC,
			TargetVchannels: []string{t1, t2},
			SwitchTimeTick:  150,
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().WithLastConfirmed(rmq.NewRmqID(4)).WithTimeTick(150).IntoImmutableMessage(rmq.NewRmqID(4))

	q.splitSourceScanner = func(_ context.Context, parentPC, parentVC string, startAfter uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		require.Equal(t, "p0", parentPC)
		require.Equal(t, srcVC, parentVC)
		observedStartAfter = startAfter
		go func() {
			// Emulate DeliverFilterTimeTickGT(startAfter): only ts > startAfter is delivered.
			for _, m := range []message.ImmutableMessage{createAtFrontier, staleDeleteAtFrontier, insertAfterFrontier, actMsg} {
				if m.TimeTick() > startAfter {
					if !handle(m) {
						return
					}
				}
			}
		}()
		return &fakeSplitCloser{}, nil
	}

	dv2 := qviews.DataVersion{StreamingVersion: 2}
	meta := &viewpb.QueryViewMeta{
		CollectionId: 12,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv2.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 100, SwitchTimetick: 150},
	}

	segs := map[int64]*streamingpb.SegmentAssignmentMeta{}
	parentCap, err := q.captureSplitParent(ctx, meta, captureGrowing, segs)
	require.NoError(t, err)
	require.NotNil(t, parentCap)
	require.EqualValues(t, 99, observedStartAfter, "tail scan must start at GrowingStartAfterTimetick - 1 so CreateSegment at W_S passes strict GT filter")
	require.Contains(t, segs, int64(910), "unpersisted segment created at GrowingStartAfterTimetick must be reconstructed")
	for _, m := range parentCap.parentTail {
		require.NotEqual(t, message.MessageTypeDelete, m.MessageType(), "non-CreateSegment message at <= GrowingStartAfterTimetick must not be replayed")
	}

	prep := message.NewPrepareShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 12, SplitTaskId: 9, SourceVchannel: srcVC, TargetVchannels: []string{t1, t2}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: &schemapb.CollectionSchema{Name: "c"}, PartitionIds: []int64{2}}).
		MustBuildMutable().WithLastConfirmed(rmq.NewRmqID(5)).WithTimeTick(155).IntoImmutableMessage(rmq.NewRmqID(5))
	view, err := buildReplicaView(ctx, meta, nil, segs, []message.ImmutableMessage{prep}, 160)
	require.NoError(t, err)
	require.NoError(t, parentCap.applyParentTailToView(ctx, &view))
	require.Len(t, view.SegmentSnapshot.Segments, 1)
	require.EqualValues(t, 910, view.SegmentSnapshot.Segments[0].SegmentID)
	require.Len(t, view.SegmentSnapshot.Segments[0].Data.InsertMessages, 1, "tail insert after W_S must not be dropped when CreateSegment sits at GrowingStartAfterTimetick")
	require.EqualValues(t, 120, view.SegmentSnapshot.Segments[0].Data.InsertMessages[0].TimeTick())
}

func TestReadSplitParentTailPreservesCollectedOnSimultaneousScannerDone(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_13v0"
	t1 := "p1_13v1"

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(1024), 0)
	defer q.Close()

	// Exercise Go's pseudo-random select choice when both done and scannerDone
	// become ready simultaneously upon reaching switchTick.
	for iter := 0; iter < 32; iter++ {
		stScanner := &fakeStatusSplitScanner{doneCh: make(chan struct{})}
		q.splitSourceScanner = func(_ context.Context, _, _ string, _ uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
			go func() {
				handle(buildTestSplitInsertMsg(srcVC, t1, 930, 30, nil))
				cont := handle(buildTestSplitInsertMsg(srcVC, t1, 930, 50, nil))
				require.False(t, cont)
				close(stScanner.doneCh)
			}()
			return stScanner, nil
		}
		tail, err := q.readSplitParentTail(ctx, "p0", srcVC, t1, 10, 50)
		require.NoError(t, err)
		require.Len(t, tail, 2, "iteration %d: parent tail must not be discarded when scannerDone races done", iter)
	}
}

func TestPostDrainAcquirePreservesFailedOrDelayedFollowerRebuildAndResolvesV1ToV3SwitchTick(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_14v0"
	t1 := "p1_14v1"

	var persistedBase atomic.Pointer[streamingpb.VChannelMeta]
	var baseErr atomic.Pointer[error]
	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p0").Return(nil, nil).Maybe()
	cat.EXPECT().ListSegmentAssignment(mock.Anything, "p1").Return(nil, nil).Maybe()
	cat.EXPECT().GetVChannelBase(mock.Anything, "p0", srcVC).RunAndReturn(func(context.Context, string, string) (*streamingpb.VChannelMeta, error) {
		if ep := baseErr.Load(); ep != nil {
			return nil, *ep
		}
		return persistedBase.Load(), nil
	}).Maybe()
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))

	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(1024), 0)
	defer q.Close()

	// 1. Replica 1 acquires V2 (SwitchTimetick=50), Replica 2 acquires post-drain V3
	// BEFORE V2's async captureView calls startSplitSourceFollower, and the first
	// follower scan hits a transient error -> V2 must retain splitSource, rebuild
	// the follower, and succeed on retry once switchTick=50 arrives.
	var attempts atomic.Int32
	q.splitSourceScanner = func(_ context.Context, _, _ string, _ uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		if attempts.Add(1) == 1 {
			return nil, merr.WrapErrServiceUnavailableMsg("transient wal error")
		}
		go func() {
			handle(buildTestSplitInsertMsg(srcVC, t1, 940, 50, nil))
		}()
		return &fakeSplitCloser{}, nil
	}

	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert(t1, ch)
	dv2 := qviews.DataVersion{StreamingVersion: 2, CompactVersion: 1}
	dv3 := qviews.DataVersion{StreamingVersion: 2, CompactVersion: 2}
	metaV2 := &viewpb.QueryViewMeta{
		CollectionId: 14,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv2.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 50},
	}
	metaV3 := &viewpb.QueryViewMeta{
		CollectionId: 14,
		Vchannel:     t1,
		Version:      &viewpb.QueryViewVersion{DataVersion: dv3.IntoProto(), QueryVersion: 1},
	}
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv2, QueryVersion: 1}},
		Meta: metaV2,
	})
	// V3 arrives before V2's startSplitSourceFollower!
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv3, QueryVersion: 1}},
		Meta: metaV3,
	})
	require.NotNil(t, ch.splitSource, "V3 acquire must not wipe splitSource needed by pending V2 follower rebuild")

	// Now V2's captureView starts the follower (attempt 1 fails); even if another V3
	// update arrives after failure, updateSplitSource must not detach the failed follower.
	q.startSplitSourceFollower(metaV2)
	require.Eventually(t, func() bool {
		ch.splitFollower.mu.Lock()
		defer ch.splitFollower.mu.Unlock()
		return ch.splitFollower.done && ch.splitFollower.err != nil
	}, time.Second, 5*time.Millisecond)
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 2}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv3, QueryVersion: 2}},
		Meta: metaV3,
	})
	require.NotNil(t, ch.splitFollower, "failed follower must remain attached so V2 observes error and rebuilds")

	// First waitSplitSourceSwitch returns transient error and rebuilds follower (attempt 2);
	// second waitSplitSourceSwitch reaches 50 cleanly, and subsequent call hits switchReached fast path.
	require.ErrorIs(t, q.waitSplitSourceSwitch(ctx, t1), merr.ErrServiceUnavailable)
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))
	// Merging an older prewarm view onto an already-switched splitSource preserves min StartAfter and max SwitchTimetick.
	q.updateSplitSource(ch, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1, ReplicaID: 3}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}},
		Meta: &viewpb.QueryViewMeta{CollectionId: 14, Vchannel: t1, SplitSource: &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 20, SwitchTimetick: 0}},
	})
	require.EqualValues(t, 10, ch.splitSource.GetGrowingStartAfterTimetick())
	require.EqualValues(t, 50, ch.splitSource.GetSwitchTimetick())

	// 2. Direct V1 -> V3 jump (latestSwitchTick == 0, hasPostDrain == true) resolves
	// SwitchTimeTick from parent VChannelBase and waits for parent tail up to T_switch.
	ch2 := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	t2 := "p1_14v2"
	q.active.Insert(t2, ch2)
	deliverV1ToV3 := make(chan struct{})
	q.splitSourceScanner = func(_ context.Context, _, _ string, _ uint64, handle func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		go func() {
			<-deliverV1ToV3
			handle(buildTestSplitInsertMsg(srcVC, t2, 941, 60, nil))
		}()
		return &fakeSplitCloser{}, nil
	}
	metaV1 := &viewpb.QueryViewMeta{
		CollectionId: 14,
		Vchannel:     t2,
		Version:      &viewpb.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}.IntoProto(), QueryVersion: 1},
		SplitSource:  &viewpb.SplitSource{ParentVchannel: srcVC, GrowingStartAfterTimetick: 10, SwitchTimetick: 0},
	}
	q.updateSplitSource(ch2, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t2, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}},
		Meta: metaV1,
	})
	q.startSplitSourceFollower(metaV1)
	q.updateSplitSource(ch2, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t2, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv3, QueryVersion: 1}},
		Meta: &viewpb.QueryViewMeta{CollectionId: 14, Vchannel: t2, Version: &viewpb.QueryViewVersion{DataVersion: dv3.IntoProto(), QueryVersion: 1}},
	})
	// Catalog error and missing SwitchTimeTick both block ready before VChannelBase persists SwitchTimeTick.
	e := merr.WrapErrServiceUnavailableMsg("etcd error")
	baseErr.Store(&e)
	require.ErrorIs(t, q.waitSplitSourceSwitch(ctx, t2), merr.ErrServiceUnavailable)
	baseErr.Store(nil)
	require.ErrorIs(t, q.waitSplitSourceSwitch(ctx, t2), merr.ErrServiceNotReady)
	persistedBase.Store(&streamingpb.VChannelMeta{
		Vchannel: srcVC,
		Split:    &streamingpb.VChannelSplitState{SplitTaskId: 1, SwitchTimeTick: 60},
	})
	close(deliverV1ToV3)
	require.NoError(t, q.waitSplitSourceSwitch(ctx, t2))
	// Cascading split from a new parent closes any running prewarm follower cleanly.
	q.startSplitSourceFollower(metaV1)
	q.updateSplitSource(ch2, &snview.AcquireResource{
		Key:  qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t2, ReplicaID: 1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 9}, QueryVersion: 1}},
		Meta: &viewpb.QueryViewMeta{CollectionId: 14, Vchannel: t2, SplitSource: &viewpb.SplitSource{ParentVchannel: "p9_14v9", GrowingStartAfterTimetick: 90}},
	})
	require.Nil(t, ch2.splitFollower)
}
