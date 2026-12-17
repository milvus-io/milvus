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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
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
	closer := &fakeSplitCloser{}
	handleReady := make(chan func(message.ImmutableMessage) bool, 1)

	f := newSplitSourceFollower(ctx, srcVC, t1, 10, 0, func(_ context.Context, ev walview.VChannelResourceEvent) {
		mu.Lock()
		forwarded = append(forwarded, ev.Message)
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
	mu.Unlock()
}

func TestReplicaQueriesSplitSourceCaptureAndSeals(t *testing.T) {
	ctx := t.Context()
	srcVC := "p0_10v0"
	t1 := "p1_10v1"
	t2 := "p2_10v2"

	cat := mock_metastore.NewMockStreamingNodeCataLog(t)
	cat.EXPECT().ListSegmentAssignment(ctx, "p0").Return([]*streamingpb.SegmentAssignmentMeta{
		{SegmentId: 501, CollectionId: 10, PartitionId: 2, Vchannel: srcVC, SplitTargetVchannel: t1, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING},
		{SegmentId: 502, CollectionId: 10, PartitionId: 2, Vchannel: srcVC, SplitTargetVchannel: t1, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED, SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 2}},
		{SegmentId: 503, CollectionId: 10, PartitionId: 2, Vchannel: srcVC, SplitTargetVchannel: t2, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING},
	}, nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(cat))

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
	q.mu.Lock()
	q.updateSplitSourceLocked(ch, &snview.AcquireResource{
		Key:              qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: t1}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: dv2, QueryVersion: 1}},
		Meta:             meta,
		SealedSegmentIDs: []int64{502},
	})
	q.mu.Unlock()

	require.NoError(t, q.waitSplitSourceSwitch(ctx, t1))

	// syncSplitSourceSeals emits SegmentSealedEvent for 502 from SealedSegmentIDs / parent catalog.
	var sealed []int64
	require.NoError(t, q.syncSplitSourceSeals(ctx, t1, 1, 2, func(ev walview.VChannelResourceEvent) bool {
		if ev.SegmentSealed != nil {
			sealed = append(sealed, ev.SegmentSealed.SegmentID)
		}
		return true
	}))
	require.Equal(t, []int64{502}, sealed)

	// captureSplitParent merges only T1-pure segments (501 unsealed, 502 sealed) and ignores T2 (503).
	segs := map[int64]*streamingpb.SegmentAssignmentMeta{}
	_, err := q.captureSplitParent(ctx, meta, captureMetadata, segs)
	require.NoError(t, err)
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

type fakeTLStream struct {
	entries []*streamingpb.TransformLogEntry
	syncUp  uint64
	done    chan struct{}
}

func (s *fakeTLStream) Subscribe(_ context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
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
	parent := &fakeTLStream{
		entries: []*streamingpb.TransformLogEntry{{TimeTick: 20}, {TimeTick: 50}, {TimeTick: 55}},
		syncUp:  50,
		done:    make(chan struct{}),
	}
	target := &fakeTLStream{
		entries: []*streamingpb.TransformLogEntry{{TimeTick: 65}, {TimeTick: 80}},
		syncUp:  80,
		done:    make(chan struct{}),
	}
	chained := newChainedTransformLogStream("p0_1v0", 50, parent, target)
	defer func() { _ = chained.Close() }()

	h := &collectTLHandler{done: make(chan struct{})}
	sub, err := chained.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
		VChannel:           "p1_1v1",
		StartAfterTimeTick: 10,
		EndTimeTick:        80,
		Handler:            h,
	})
	require.NoError(t, err)
	defer func() { _ = sub.Close() }()
	<-h.done
	h.mu.Lock()
	require.Equal(t, []uint64{20, 50, 65, 80}, h.ticks)
	h.mu.Unlock()
}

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

	// 4. splitScannerHandler stops forwarding after handle returns false.
	calls := 0
	sh := &splitScannerHandler{handle: func(message.ImmutableMessage) bool { calls++; return false }}
	sh.Handle(message.HandleParam{Message: del})
	sh.Handle(message.HandleParam{Message: del})
	sh.Close()
	require.Equal(t, 1, calls)

	// 5. updateSplitSourceLocked transitions prewarm -> cutover -> nil cleanly.
	q := NewReplicaQueries(ctx, "p1", replica.NewBuffer(0), 0)
	defer q.Close()
	q.splitSourceScanner = func(context.Context, string, string, uint64, func(message.ImmutableMessage) bool) (splitSourceCloser, error) {
		return &fakeSplitCloser{}, nil
	}
	ch := &queryChannel{refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)}
	q.active.Insert("p1_3v1", ch)
	q.mu.Lock()
	q.updateSplitSourceLocked(ch, &snview.AcquireResource{
		Meta: &viewpb.QueryViewMeta{Vchannel: "p1_3v1", SplitSource: &viewpb.SplitSource{ParentVchannel: "p0_3v0", GrowingStartAfterTimetick: 10}},
	})
	require.NotNil(t, ch.splitFollower)
	q.updateSplitSourceLocked(ch, &snview.AcquireResource{
		Meta: &viewpb.QueryViewMeta{Vchannel: "p1_3v1", SplitSource: &viewpb.SplitSource{ParentVchannel: "p0_3v0", GrowingStartAfterTimetick: 10, SwitchTimetick: 50}},
	})
	q.updateSplitSourceLocked(ch, &snview.AcquireResource{
		Meta: &viewpb.QueryViewMeta{Vchannel: "p1_3v1"},
	})
	require.Nil(t, ch.splitFollower)
	q.mu.Unlock()

	// 6. chainedTransformLogStream nil edge cases and Done/Error delegation.
	tgt := &fakeTLStream{done: make(chan struct{})}
	require.Equal(t, tgt, newChainedTransformLogStream("s", 50, nil, tgt))
	require.Equal(t, tgt, newChainedTransformLogStream("s", 50, tgt, nil))
	c := newChainedTransformLogStream("s", 50, tgt, tgt)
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
