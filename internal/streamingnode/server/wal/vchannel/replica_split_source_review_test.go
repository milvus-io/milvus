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

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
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
