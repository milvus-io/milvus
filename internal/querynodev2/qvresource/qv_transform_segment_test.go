//go:build test && dynamic

package qvresource

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/transformlogbuffer"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestQueryViewTransformSegment_ReleaseReleasesPhysicalSegment(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.Release(context.Background())
	require.NoError(t, err)
	assert.True(t, segment.released)
}

func TestQueryViewTransformSegment_ReleaseIsIdempotent(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	require.NoError(t, wrapped.Release(context.Background()))
	require.NoError(t, wrapped.Release(context.Background()))
	assert.Equal(t, 1, segment.releaseCount)
}

func TestQueryViewTransformSegment_AppliesDeleteForMatchingPartition(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.ApplyTransform(context.Background(), &streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{
					PartitionId: 101,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
				},
				{
					PartitionId: 100,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2, 3}}}},
				},
			},
		}},
	})
	require.NoError(t, err)

	assert.Equal(t, []uint64{99, 99}, segment.deletedTS)
	assert.Equal(t, "v1", wrapped.VChannel())
	assert.Equal(t, uint64(50), wrapped.TransformStartAfterTimeTick())
}

func TestQueryViewTransformSegment_AppliesAllPartitionsDelete(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.ApplyTransform(context.Background(), &streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{
					PartitionId: common.AllPartitionsID,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2, 3}}}},
				},
			},
		}},
	})
	require.NoError(t, err)

	require.NotNil(t, segment.deletedPKs)
	assert.Equal(t, 2, segment.deletedPKs.Len())
	assert.Equal(t, []uint64{99, 99}, segment.deletedTS)
}

func TestQueryViewTransformSegment_FiltersDeleteByPKCandidate(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100, candidateOK: true, hits: []bool{false, true, false}}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.ApplyTransform(context.Background(), &streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{
					PartitionId: 100,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
				},
			},
		}},
	})
	require.NoError(t, err)

	require.NotNil(t, segment.deletedPKs)
	require.Equal(t, 1, segment.deletedPKs.Len())
	assert.Equal(t, storage.NewInt64PrimaryKey(2), segment.deletedPKs.Get(0))
	assert.Equal(t, []uint64{99}, segment.deletedTS)
}

type transformSegmentWithLazyBloom struct {
	*fakeQVSegment
	bloom         *pkoracle.BloomFilterSet
	deleteStarted chan struct{}
	finishDelete  chan struct{}
}

func (s *transformSegmentWithLazyBloom) PkCandidateExist() bool {
	return s.bloom.PkCandidateExist()
}

func (s *transformSegmentWithLazyBloom) BatchPkExist(lc *storage.BatchLocationsCache) []bool {
	return s.bloom.BatchPkExist(lc)
}

func (s *transformSegmentWithLazyBloom) Delete(ctx context.Context, pks storage.PrimaryKeys, timestamps []uint64) error {
	err := s.fakeQVSegment.Delete(ctx, pks, timestamps)
	close(s.deleteStarted)
	select {
	case <-s.finishDelete:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type transformDeleteTestStream struct {
	ctx     context.Context
	cancel  context.CancelFunc
	handler wal.TransformLogEventHandler
}

func (s *transformDeleteTestStream) AcquireStream(context.Context, string) (wal.TransformLogStream, error) {
	return s, nil
}

func (s *transformDeleteTestStream) Subscribe(_ context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	s.handler = opt.Handler
	return transformDeleteTestSubscription{channel: opt.VChannel}, nil
}

func (s *transformDeleteTestStream) Done() <-chan struct{} { return s.ctx.Done() }
func (s *transformDeleteTestStream) Error() error          { return nil }
func (s *transformDeleteTestStream) Close() error {
	s.cancel()
	return nil
}

type transformDeleteTestSubscription struct{ channel string }

func (s transformDeleteTestSubscription) ID() int64        { return 1 }
func (s transformDeleteTestSubscription) VChannel() string { return s.channel }
func (s transformDeleteTestSubscription) Close() error     { return nil }

func TestQueryViewTransformSegment_AppliesDeleteWhileBloomIsLoading(t *testing.T) {
	const channel = "v1"
	const startTick, deleteTick = 50, 99
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	stream := &transformDeleteTestStream{ctx: streamCtx, cancel: stopStream}
	buffer := transformlogbuffer.New(stream, 1)
	defer buffer.Close()
	view := qviews.NewQueryViewAtQueryNode(
		&viewpb.QueryViewMeta{Vchannel: channel, TransformStartAfterTimetick: startTick},
		&viewpb.QueryViewOfQueryNode{NodeId: 1},
	).(*qviews.QueryViewAtQueryNode)
	guard, err := buffer.Acquire(ctx, view)
	require.NoError(t, err)
	defer guard.Release()

	readStarted := make(chan struct{})
	bloom := pkoracle.NewLazyBloomFilterSet(ctx, 10, 100, func(ctx context.Context, _ func([]*storage.PkStatistics)) error {
		close(readStarted)
		<-ctx.Done()
		return ctx.Err()
	})
	segment := &transformSegmentWithLazyBloom{
		fakeQVSegment: &fakeQVSegment{id: 10, partitionID: 100},
		bloom:         bloom,
		deleteStarted: make(chan struct{}),
		finishDelete:  make(chan struct{}),
	}
	reg, err := buffer.RegisterSegment(ctx, newQueryViewTransformSegment(segment, channel, startTick))
	require.NoError(t, err)
	defer reg.Unregister()
	defer bloom.Refund()

	stream.handler.Handle(wal.TransformLogStreamEvent{VChannel: channel, SyncUp: &wal.TransformLogSyncUp{TimeTick: startTick}})
	require.NoError(t, reg.WaitCatchup(ctx))
	entry := &streamingpb.TransformLogEntry{
		TimeTick: deleteTick,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{
				PartitionId: 100,
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42, 43}}}},
			}},
		}},
	}
	go stream.handler.Handle(wal.TransformLogStreamEvent{VChannel: channel, Entry: entry})

	select {
	case <-readStarted:
	case <-ctx.Done():
		t.Fatal("Bloom load did not start")
	}
	select {
	case <-segment.deleteStarted:
	case <-ctx.Done():
		t.Fatal("Delete waited for the blocked Bloom load")
	}

	require.NotNil(t, segment.deletedPKs)
	require.Equal(t, 2, segment.deletedPKs.Len())
	assert.Equal(t, storage.NewInt64PrimaryKey(42), segment.deletedPKs.Get(0))
	assert.Equal(t, storage.NewInt64PrimaryKey(43), segment.deletedPKs.Get(1))
	assert.Equal(t, []uint64{deleteTick, deleteTick}, segment.deletedTS)

	waitCtx, stopWait := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stopWait()
	require.ErrorIs(t, reg.WaitTransformVisible(waitCtx, deleteTick), context.DeadlineExceeded)
	require.ErrorIs(t, guard.WaitTransformVisible(waitCtx, deleteTick), context.DeadlineExceeded)
	close(segment.finishDelete)
	require.NoError(t, reg.WaitTransformVisible(ctx, deleteTick))
	require.NoError(t, guard.WaitTransformVisible(ctx, deleteTick))
}

func TestQueryViewTransformSegment_ReturnsErrorForMalformedDeletePrimaryKeys(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	var err error
	require.NotPanics(t, func() {
		err = wrapped.ApplyTransform(context.Background(), &streamingpb.TransformLogEntry{
			TimeTick: 99,
			Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
				Blocks: []*streamingpb.TransformDeleteBlock{
					{
						PartitionId: 100,
						PrimaryKeys: &schemapb.IDs{},
					},
				},
			}},
		})
	})
	require.Error(t, err)
	assert.Nil(t, segment.deletedPKs)
}

func TestQueryViewTransformSegment_UpdateProtocolAndScope(t *testing.T) {
	for _, scope := range []int64{100, common.AllPartitionsID, 101} {
		segment := &fakeQVSegment{id: 10, partitionID: 100, candidateOK: true, hits: []bool{false, true, false}}
		wrapped := newQueryViewTransformSegment(segment, "v1", 50)
		literal := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}
		body := &messagespb.UpdateMessageBody{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 102, Literal: literal}}}
		entry := &streamingpb.TransformLogEntry{TimeTick: 99, Entry: &streamingpb.TransformLogEntry_Update{Update: &streamingpb.TransformUpdateEntry{Blocks: []*streamingpb.TransformUpdateBlock{{PartitionId: scope, Update: body}}}}}
		require.NoError(t, wrapped.ApplyTransform(context.Background(), entry))
		if scope == 101 {
			require.Empty(t, segment.updatedBodies)
			continue
		}
		require.Equal(t, []uint64{99}, segment.updatedTS)
		require.Equal(t, []int64{2}, segment.updatedBodies[0].GetPrimaryKeys().GetIntId().GetData())
		require.Same(t, literal, segment.updatedBodies[0].GetAssignments()[0].GetLiteral())
		require.Equal(t, []int64{1, 2, 3}, body.GetPrimaryKeys().GetIntId().GetData())
	}
}
func TestQueryViewTransformSegment_UpdateFailureDoesNotContinue(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100, err: assert.AnError}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)
	body := &messagespb.UpdateMessageBody{PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 102}}}
	block := &streamingpb.TransformUpdateBlock{PartitionId: 100, Update: body}
	entry := &streamingpb.TransformLogEntry{TimeTick: 99, Entry: &streamingpb.TransformLogEntry_Update{Update: &streamingpb.TransformUpdateEntry{Blocks: []*streamingpb.TransformUpdateBlock{block, block}}}}
	require.ErrorIs(t, wrapped.ApplyTransform(context.Background(), entry), assert.AnError)
	require.Len(t, segment.updatedBodies, 1)
	body.PrimaryKeys = &schemapb.IDs{}
	require.NotPanics(t, func() { require.Error(t, wrapped.ApplyTransform(context.Background(), entry)) })
}

func TestQueryViewTransformSegment_SkipsUpdateWithoutPKCandidates(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100, candidateOK: true, hits: []bool{false}}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)
	body := &messagespb.UpdateMessageBody{
		PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"missing"}}}},
		Assignments: []*messagespb.UpdateAssignment{{FieldId: 102}},
	}
	entry := &streamingpb.TransformLogEntry{TimeTick: 99, Entry: &streamingpb.TransformLogEntry_Update{
		Update: &streamingpb.TransformUpdateEntry{Blocks: []*streamingpb.TransformUpdateBlock{{PartitionId: 100, Update: body}}},
	}}
	require.NoError(t, wrapped.ApplyTransform(context.Background(), entry))
	require.Empty(t, segment.updatedBodies)
}
