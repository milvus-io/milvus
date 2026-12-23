package replica

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestSnapshotChangesAndReplacement(t *testing.T) {
	p := NewPublisher(&streamingpb.WALCheckpoint{TimeTick: 5, Term: 7})
	topology := &streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}}}
	p.SetMembers(topology, false)
	_, _, err := p.Subscribe(3)
	require.ErrorIs(t, err, io.EOF)
	key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "p", ReplicaID: 20}, QueryViewVersion: qviews.QueryViewVersion{QueryVersion: 1}}
	view := &viewpb.QueryViewOfShard{
		Meta:          &viewpb.QueryViewMeta{Vchannel: key.ShardID.VChannel, ReplicaId: key.ShardID.ReplicaID, Version: key.QueryViewVersion.IntoProto(), RequiredStreamingVersion: 8, State: viewpb.QueryViewState_QueryViewStatePreparing},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{PartitionStats: []*viewpb.ClusteredPartitionStats{{PartitionId: 7, Version: 3}}},
		QueryNode:     []*viewpb.QueryViewOfQueryNode{{NodeId: 42}},
	}
	p.PublishView(view, viewpb.QueryViewState_QueryViewStatePreparing)
	first, snapshot, err := p.Subscribe(2)
	require.NoError(t, err)
	require.Len(t, snapshot.QueryViews, 1)
	require.True(t, proto.Equal(view, snapshot.QueryViews[0]))
	require.EqualValues(t, 5, snapshot.Checkpoint.TimeTick)
	require.Zero(t, snapshot.Checkpoint.Term)
	const ready = viewpb.QueryViewState_QueryViewStateReady
	report := &streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: ready}
	first.Report(report)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, p.WaitReports(ctx, key, ready), context.Canceled)
	p.SetMembers(topology, true)
	require.NoError(t, p.WaitReports(t.Context(), key, ready))
	second, snapshot, err := p.Subscribe(2)
	require.NoError(t, err)
	require.Len(t, snapshot.QueryViews, 1)
	require.True(t, proto.Equal(view, snapshot.QueryViews[0]))
	first.Report(report)
	require.ErrorIs(t, p.WaitReports(ctx, key, ready), context.Canceled)
	first.Close()
	_, err = first.Next(t.Context())
	require.ErrorIs(t, err, io.EOF)
	p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 10})
	p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 9})
	p.PublishView(view, viewpb.QueryViewState_QueryViewStateUp)
	p.PublishView(view, viewpb.QueryViewState_QueryViewStateDown)
	delta, err := second.Next(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 10, delta.Checkpoint.TimeTick)
	require.Len(t, delta.QueryViews, 1)
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, delta.QueryViews[0].Meta.State)
	// Control can change on a repeated Down. A follower that reconnects
	// receives the new control together with all original resource fields.
	view.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
	p.PublishView(view, viewpb.QueryViewState_QueryViewStateDown)
	update, err := second.Next(t.Context())
	require.NoError(t, err)
	require.True(t, update.QueryViews[0].Meta.Control.PreemptServingLease)
	require.Nil(t, delta.QueryViews[0].Meta.Control)
	second, snapshot, err = p.Subscribe(2)
	require.NoError(t, err)
	expected := proto.CloneOf(view)
	expected.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	require.Len(t, snapshot.QueryViews, 1)
	require.True(t, proto.Equal(expected, snapshot.QueryViews[0]))
	p.PublishView(view, viewpb.QueryViewState_QueryViewStateDropped)
	delta, err = second.Next(t.Context())
	require.NoError(t, err)
	require.Nil(t, delta.Checkpoint)
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDropped, delta.QueryViews[0].Meta.State)
	_, err = second.Next(ctx)
	require.ErrorIs(t, err, context.Canceled)
	wait := make(chan error, 1)
	go func() { _, err := second.Next(t.Context()); wait <- err }()
	p.SetMembers(nil, false)
	select {
	case err := <-wait:
		require.ErrorIs(t, err, io.EOF)
	case <-time.After(time.Second):
		t.Fatal("retired reader was not released")
	}
	p.SetMembers(topology, true)
	third, snapshot, err := p.Subscribe(2)
	require.NoError(t, err)
	require.Empty(t, snapshot.QueryViews)
	require.EqualValues(t, 10, snapshot.Checkpoint.TimeTick)
	third.Close()
	fourth, _, err := p.Subscribe(2)
	require.NoError(t, err)
	p.Close()
	_, err = fourth.Next(t.Context())
	require.ErrorIs(t, err, io.EOF)
	require.ErrorIs(t, p.WaitReports(t.Context(), key, ready), io.EOF)
	p.PublishView(view, ready)
	p.PublishCheckpoint(nil)
}

func TestCleanupFloorIncludesNewAndReconnectedMembers(t *testing.T) {
	p := NewPublisher(nil)
	topology := &streamingpb.WALReplicaTopology{Revision: 7, WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}}}
	check := func(revision int64, floor uint64) {
		t.Helper()
		r, f := p.CleanupFloor(130)
		require.Equal(t, revision, r)
		require.Equal(t, floor, f)
	}
	check(0, 0)
	p.SetMembers(topology, true)
	b, _, err := p.Subscribe(2)
	require.NoError(t, err)
	check(0, 0)
	b.ReportFloor(90)
	check(7, 90)
	b.ReportFloor(70)
	check(7, 90)
	b.ReportFloor(150)
	check(7, 130)
	next := proto.CloneOf(topology)
	next.Revision++
	next.Members = append(next.Members, &streamingpb.WALReplicaPlacement{WalReplicaId: 3})
	p.SetMembers(next, true)
	check(0, 0)
	c, _, err := p.Subscribe(3)
	require.NoError(t, err)
	c.ReportFloor(115)
	check(8, 115)
	replacement, _, err := p.Subscribe(3)
	require.NoError(t, err)
	c.ReportFloor(200)
	check(0, 0)
	replacement.ReportFloor(0)
	check(8, 0)
	replacement.Close()
	check(0, 0)
	p.SetMembers(topology, false)
	check(0, 0)
	p.Close()
	check(0, 0)
}

func TestPendingSealVersionAcrossSkippedVersions(t *testing.T) {
	p := NewPublisher(nil)
	key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "v1"}, QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 13}}}
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{Vchannel: "v1", Version: key.QueryViewVersion.IntoProto(), RequiredStreamingVersion: 13}}
	report := &streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: viewpb.QueryViewState_QueryViewStateReady}
	p.PublishView(view, viewpb.QueryViewState_QueryViewStatePreparing)
	topology := &streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}, {WalReplicaId: 3}}}
	check := func(pending bool) {
		t.Helper()
		floor, ok := p.PendingSealVersion("v1")
		require.Equal(t, pending, ok)
		if pending {
			// An RO covering 10 still needs the seal at 11 to prepare target 13.
			require.True(t, (qviews.DataVersion{StreamingVersion: 11}).GT(floor))
			require.Zero(t, floor)
		}
	}
	check(false)
	p.SetMembers(topology, true)
	<-p.CleanupChanged()
	check(true)
	_, ok := p.PendingSealVersion("other")
	require.False(t, ok)
	a, _, err := p.Subscribe(2)
	require.NoError(t, err)
	a.Report(report)
	require.Len(t, p.CleanupChanged(), 1)
	<-p.CleanupChanged()
	check(true)
	p.PublishView(view, viewpb.QueryViewState_QueryViewStateUp)
	b, _, err := p.Subscribe(3)
	require.NoError(t, err)
	check(true)
	report.LocalState = viewpb.QueryViewState_QueryViewStateUp
	b.Report(report)
	require.Len(t, p.CleanupChanged(), 1)
	check(false)
	p.SetMembers(topology, false)
	check(true)
	p.PublishView(view, viewpb.QueryViewState_QueryViewStateDown)
	check(false)
}

func TestPublisherEmptyRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p := NewPublisher(nil)
	defer p.Close()
	writer := mvcc.NewQueryMVCCManager(100)
	writer.ApplyRecoveryBarrier("v", 100)
	p.SetQueryMVCC(writer)
	p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
	publish := func(tick uint64, persisted bool) {
		writer.Publish(nil, tick, nil)
		writer.Confirm(tick, persisted)
	}
	changed := p.changed
	publish(200, false)
	p.PublishEmptyRange(100, 200)
	require.Equal(t, changed, p.changed)
	require.Zero(t, p.emptyThrough)

	sub, frame, err := p.Subscribe(2)
	require.NoError(t, err)
	require.EqualValues(t, 200, frame.MvccThrough)
	require.EqualValues(t, 100, frame.VchannelMvcc["v"].GrowingTimetick)
	require.EqualValues(t, 100, frame.EmptyAfter)
	require.EqualValues(t, 200, frame.EmptyThrough)
	publish(250, true)
	publish(300, false)
	delta, err := sub.Next(ctx)
	require.NoError(t, err)
	raw, err := proto.Marshal(delta)
	require.NoError(t, err)
	var decoded streamingpb.WALReplicaState
	require.NoError(t, proto.Unmarshal(raw, &decoded))
	require.EqualValues(t, 250, decoded.GetEmptyAfter())
	require.EqualValues(t, 300, decoded.GetEmptyThrough())
	require.Zero(t, decoded.GetMvccThrough())
	require.Empty(t, decoded.GetVchannelMvcc())
	require.Nil(t, decoded.GetCheckpoint())
	require.Empty(t, decoded.GetQueryViews())

	changed = p.changed
	p.PublishEmptyRange(250, 300)
	p.PublishEmptyRange(100, 200)
	require.Equal(t, changed, p.changed)
	p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 250})
	checkpoint, err := sub.Next(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 300, checkpoint.MvccThrough)
	require.Zero(t, checkpoint.EmptyThrough)
	require.Zero(t, checkpoint.EmptyAfter)

	sub.Close()
	changed = p.changed
	publish(400, false)
	require.Equal(t, changed, p.changed)
	_, frame, err = p.Subscribe(2)
	require.NoError(t, err)
	require.EqualValues(t, 250, frame.EmptyAfter)
	require.EqualValues(t, 400, frame.EmptyThrough)
	p.Close()
	publish(500, false)
	p.PublishEmptyRange(250, 500)
	require.EqualValues(t, 400, p.emptyThrough)
}

func TestPublisherEmptyRangeConcurrentSubscribe(t *testing.T) {
	p := NewPublisher(nil)
	writer := mvcc.NewQueryMVCCManager(100)
	p.SetQueryMVCC(writer)
	p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for tick := uint64(101); tick <= 120; tick++ {
		done := make(chan struct{})
		go func() {
			defer close(done)
			writer.Publish(nil, tick, nil)
			writer.Confirm(tick, false)
		}()
		sub, frame, err := p.Subscribe(2)
		require.NoError(t, err)
		if frame.EmptyThrough < tick {
			frame, err = sub.Next(ctx)
			require.NoError(t, err)
		}
		require.Equal(t, tick, frame.EmptyThrough)
		require.EqualValues(t, 100, frame.EmptyAfter)
		sub.Close()
		<-done
	}
	p.Close()
}

func TestReplicaQueryMVCCWatchWire(t *testing.T) {
	publisher := NewPublisher(&streamingpb.WALCheckpoint{TimeTick: 50})
	defer publisher.Close()
	publisher.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
	reader := NewBuffer(50).QueryMVCC()
	apply := func(frame *streamingpb.WALReplicaState) {
		raw, err := proto.Marshal(frame)
		require.NoError(t, err)
		var decoded streamingpb.WALReplicaState
		require.NoError(t, proto.Unmarshal(raw, &decoded))
		reader.SeedReplica(decoded.GetMvccThrough(), decoded.GetVchannelMvcc())
	}
	_, legacy, err := publisher.Subscribe(2)
	require.NoError(t, err)
	require.Equal(t, (*streamingpb.WALReplicaState)(nil).GetMvccThrough(), legacy.GetMvccThrough())
	require.Equal(t, (*streamingpb.WALReplicaState)(nil).GetVchannelMvcc(), legacy.GetVchannelMvcc())
	apply(legacy)
	_, ok := reader.ReplicaSnapshot("v", 0)
	require.False(t, ok)
	writer := mvcc.NewQueryMVCCManager(60)
	writer.ApplyRecoveryBarrier("v", 60)
	publisher.SetQueryMVCC(writer)
	sub, frame, err := publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	apply(frame)
	require.EqualValues(t, 60, frame.EmptyAfter)
	require.EqualValues(t, 60, frame.EmptyThrough)
	pair, ok := reader.ReplicaSnapshot("v", 0)
	require.True(t, ok)
	require.EqualValues(t, 50, pair.GrowingTimetick)
	require.EqualValues(t, 50, pair.TransformingTimetick)
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{Vchannel: "v", ReplicaId: 2, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}}}
	publisher.PublishView(view, viewpb.QueryViewState_QueryViewStateUp)
	delta, err := sub.Next(t.Context())
	require.NoError(t, err)
	require.Zero(t, delta.GetMvccThrough())
	require.Empty(t, delta.GetVchannelMvcc())
	apply(legacy)
	_, ok = reader.ReplicaSnapshot("v", 0)
	require.False(t, ok)
}

func TestEmptyRangeDoesNotWaitForCatalogCommit(t *testing.T) {
	p := NewPublisher(nil)
	defer p.Close()
	writer := mvcc.NewQueryMVCCManager(100)
	p.SetQueryMVCC(writer)
	p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
	key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "v", ReplicaID: 20}, QueryViewVersion: qviews.QueryViewVersion{QueryVersion: 1}}
	p.PublishView(&viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{Vchannel: key.ShardID.VChannel, ReplicaId: key.ShardID.ReplicaID, Version: key.QueryViewVersion.IntoProto()}}, viewpb.QueryViewState_QueryViewStatePreparing)
	sub, _, err := p.Subscribe(2)
	require.NoError(t, err)
	const ready = viewpb.QueryViewState_QueryViewStateReady
	sub.Report(&streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: ready})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	committed := make(chan error, 1)
	go func() {
		committed <- p.WithReports(ctx, key, ready, func(*streamingpb.WALReplicaTopology) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("commit did not start")
	}
	published := make(chan struct{})
	go func() {
		writer.Confirm(200, false)
		close(published)
	}()
	select {
	case <-published:
	case <-time.After(time.Second):
		t.Fatal("confirmation waited for catalog commit")
	}
	close(release)
	require.NoError(t, <-committed)
	frame, err := sub.Next(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 100, frame.EmptyAfter)
	require.EqualValues(t, 200, frame.EmptyThrough)
}

func TestEmptyRangeWakesSubscriberAndCloseReleasesWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPublisher(nil)
		p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
		sub, _, err := p.Subscribe(2)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		frames := make(chan *streamingpb.WALReplicaState, 1)
		go func() { frame, _ := sub.Next(ctx); frames <- frame }()
		synctest.Wait()
		p.PublishEmptyRange(100, 200)
		require.EqualValues(t, 200, (<-frames).GetEmptyThrough())
		waiters := make(chan error, 3)
		for range cap(waiters) {
			go func() { _, err := sub.Next(ctx); waiters <- err }()
		}
		synctest.Wait()
		p.Close()
		for range cap(waiters) {
			require.ErrorIs(t, <-waiters, io.EOF)
		}
	})
}

func TestPublisherIdleRequiresConfirmedMembership(t *testing.T) {
	p := NewPublisher(nil)
	defer p.Close()
	query := mvcc.NewQueryMVCCManager(100)
	p.SetQueryMVCC(query)
	topology := &streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}, {WalReplicaId: 3}}}
	p.SetMembers(topology, true)
	sub, first, err := p.Subscribe(2)
	require.NoError(t, err)
	require.EqualValues(t, 100, first.EmptyThrough)
	p.SetMembers(topology, false)
	query.Confirm(200, false)
	_, snapshot, err := p.Subscribe(3)
	require.NoError(t, err)
	require.Zero(t, snapshot.EmptyThrough)
	p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 100})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	change, err := sub.Next(ctx)
	require.NoError(t, err)
	require.Zero(t, change.EmptyThrough)
	p.SetMembers(topology, true)
	change, err = sub.Next(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 100, change.EmptyAfter)
	require.EqualValues(t, 200, change.EmptyThrough)
}
