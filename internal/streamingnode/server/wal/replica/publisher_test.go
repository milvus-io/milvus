package replica

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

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
	require.ErrorIs(t, p.WaitReports(ctx, key, ready, time.Now().Add(time.Second)), context.Canceled)
	p.SetMembers(topology, true)
	require.NoError(t, p.WaitReports(t.Context(), key, ready, time.Now().Add(time.Second)))
	second, snapshot, err := p.Subscribe(2)
	require.NoError(t, err)
	require.Len(t, snapshot.QueryViews, 1)
	require.True(t, proto.Equal(view, snapshot.QueryViews[0]))
	first.Report(report)
	require.ErrorIs(t, p.WaitReports(ctx, key, ready, time.Now().Add(time.Second)), context.Canceled)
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
	require.ErrorIs(t, p.WaitReports(t.Context(), key, ready, time.Now().Add(time.Second)), io.EOF)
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

func TestPublisherHandoffSuccessor(t *testing.T) {
	p := NewPublisher(&streamingpb.WALCheckpoint{TimeTick: 5}, WithSelfReplicaID(1))
	defer p.Close()
	topology := &streamingpb.WALReplicaTopology{Revision: 7, WriterReplicaId: 2, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}}}
	p.SetMembers(topology, false)
	key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "p", ReplicaID: 20}, QueryViewVersion: qviews.QueryViewVersion{QueryVersion: 1}}
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{Vchannel: "p", ReplicaId: 20, Version: key.QueryViewVersion.IntoProto()}}
	p.PublishView(view, viewpb.QueryViewState_QueryViewStateUp)
	_, _, err := p.Subscribe(1)
	require.ErrorIs(t, err, io.EOF)
	sub, snapshot, err := p.Subscribe(2)
	require.NoError(t, err)
	require.EqualValues(t, 5, snapshot.Checkpoint.TimeTick)
	require.Len(t, snapshot.QueryViews, 1)
	const ready = viewpb.QueryViewState_QueryViewStateReady
	sub.Report(&streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: ready})
	p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 8})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	update, err := sub.Next(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 8, update.Checkpoint.TimeTick)
	sub.ReportFloor(5)
	revision, floor := p.CleanupFloor(8)
	require.Zero(t, revision)
	require.Zero(t, floor)
	require.ErrorIs(t, p.WithReports(ctx, key, ready, time.Time{}, func(*streamingpb.WALReplicaTopology) error {
		t.Fatal("unconfirmed membership committed")
		return nil
	}), context.DeadlineExceeded)
}

func TestPublisherReplicaTimeTick(t *testing.T) {
	p := NewPublisher(nil)
	topology := &streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}
	check := func(want uint64) {
		t.Helper()
		tick, confirmed, ok := p.ReplicaTimeTick()
		require.Equal(t, want, confirmed)
		require.Equal(t, want, tick)
		require.Equal(t, want > 0, ok)
	}
	p.SetMembers(topology, true)
	check(0)
	var persisted uint64
	var count uint64
	p.SetReplicaHooks(func() (uint64, uint64) {
		// A callback can acquire the publisher lock without nesting it.
		p.CleanupFloor(0)
		return persisted, persisted
	}, func(_ qviews.ShardID, n uint64) { p.CleanupFloor(0); count += n })
	check(0)
	persisted = 100
	check(100)
	sub, _, err := p.Subscribe(2)
	require.NoError(t, err)
	report := &streamingpb.WALReplicaShardAccessReport{ShardAccess: []*streamingpb.WALReplicaShardAccess{{RequestCount: 4}}}
	sub.ReportShardAccess(report)
	sub.Close()
	sub.ReportShardAccess(report)
	require.EqualValues(t, 4, count)
	p.SetMembers(topology, false)
	check(0)
	p.SetMembers(topology, true)
	check(100)
	p.Close()
	check(0)
}

func TestWithReportsDoesNotBlockControlDuringCommit(t *testing.T) {
	p := NewPublisher(nil)
	initial := &streamingpb.WALReplicaTopology{Revision: 1}
	p.SetMembers(initial, true)
	entered := make(chan *streamingpb.WALReplicaTopology, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- p.WithReports(t.Context(), qviews.QueryViewKey{}, viewpb.QueryViewState_QueryViewStateReady, time.Time{}, func(snapshot *streamingpb.WALReplicaTopology) error {
			entered <- snapshot
			<-release
			return io.ErrUnexpectedEOF
		})
	}()
	require.Same(t, initial, <-entered)
	progress := make(chan struct{})
	go func() {
		p.SetMembers(&streamingpb.WALReplicaTopology{Revision: 2}, true)
		p.ReplicaTimeTick()
		p.PublishView(&viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{Version: (&qviews.QueryViewVersion{}).IntoProto()}}, viewpb.QueryViewState_QueryViewStateUp)
		close(progress)
	}()
	select {
	case <-progress:
	case <-time.After(time.Second):
		t.Error("publisher blocked on catalog I/O")
	}
	close(release)
	require.ErrorIs(t, <-done, io.ErrUnexpectedEOF)
}

func TestWithReportsSerializesCommits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPublisher(nil)
		defer p.Close()
		p.SetMembers(&streamingpb.WALReplicaTopology{Revision: 1}, true)
		p.SetReplicaHooks(func() (uint64, uint64) { return 10, 12 }, nil)
		key := qviews.QueryViewKey{}
		const ready = viewpb.QueryViewState_QueryViewStateReady
		started, release := make(chan struct{}), make(chan struct{})
		first := make(chan error, 1)
		go func() {
			first <- p.WithReports(t.Context(), key, ready, time.Time{}, func(*streamingpb.WALReplicaTopology) error {
				close(started)
				<-release
				return nil
			})
		}()
		<-started
		commits := make(chan int64, 2)
		enqueue := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() {
				done <- p.WithReports(ctx, key, ready, time.Time{}, func(snapshot *streamingpb.WALReplicaTopology) error {
					commits <- snapshot.Revision
					return nil
				})
			}()
			synctest.Wait()
			return done
		}
		second := enqueue(t.Context())
		ctx, cancel := context.WithCancel(t.Context())
		canceled := enqueue(ctx)
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)
		require.Empty(t, commits)

		next := &streamingpb.WALReplicaTopology{Revision: 2}
		p.SetMembers(next, true)
		_, confirmed, ok := p.ReplicaTimeTick()
		require.True(t, ok)
		require.EqualValues(t, 12, confirmed)
		revision, floor := p.CleanupFloor(10)
		require.EqualValues(t, 2, revision)
		require.EqualValues(t, 10, floor)
		require.NoError(t, p.WaitReports(t.Context(), key, ready, time.Time{}))
		close(release)
		require.NoError(t, <-first)
		require.NoError(t, <-second)
		require.EqualValues(t, 2, <-commits)
	})
}

func TestWithReportsRechecksMembershipAfterQueueing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPublisher(nil)
		topology := &streamingpb.WALReplicaTopology{Revision: 1}
		p.SetMembers(topology, true)
		queue := func(ctx context.Context) <-chan error {
			p.commitLock <- struct{}{}
			done := make(chan error, 1)
			go func() {
				done <- p.WithReports(ctx, qviews.QueryViewKey{}, viewpb.QueryViewState_QueryViewStateReady, time.Time{}, func(*streamingpb.WALReplicaTopology) error {
					return nil
				})
			}()
			synctest.Wait()
			return done
		}
		done := queue(t.Context())
		p.SetMembers(topology, false)
		<-p.commitLock
		synctest.Wait()
		require.Empty(t, done)
		require.Empty(t, p.commitLock)
		p.SetMembers(topology, true)
		require.NoError(t, <-done)

		// Transfer the commit slot, then supersede the operation before it
		// can recheck the topology under mu.
		ctx, cancel := context.WithCancel(t.Context())
		done = queue(ctx)
		p.mu.Lock()
		<-p.commitLock
		cancel()
		p.mu.Unlock()
		require.ErrorIs(t, <-done, context.Canceled)

		done = queue(t.Context())
		p.Close()
		<-p.commitLock
		require.ErrorIs(t, <-done, io.EOF)
	})
}

func TestWithReportsWaitsForMemberAddedWhileQueued(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reports bool
	}{
		{"ready before deadline", true},
		{"original deadline expires", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := NewPublisher(nil)
				defer p.Close()
				topology := &streamingpb.WALReplicaTopology{
					Revision:        1,
					WriterReplicaId: 1,
					Members:         []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}},
				}
				p.SetMembers(topology, true)
				key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "p", ReplicaID: 1}}
				p.PublishView(&viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{
					Vchannel: key.ShardID.VChannel, ReplicaId: key.ShardID.ReplicaID, Version: key.QueryViewVersion.IntoProto(),
				}}, viewpb.QueryViewState_QueryViewStatePreparing)
				const ready = viewpb.QueryViewState_QueryViewStateReady
				report := &streamingpb.WALQueryViewReport{
					View:       &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()},
					LocalState: ready,
				}
				second, _, err := p.Subscribe(2)
				require.NoError(t, err)
				second.Report(report)

				p.commitLock <- struct{}{}
				deadline := time.Now().Add(5 * time.Second)
				done := make(chan error, 1)
				committed := make(chan int64, 1)
				go func() {
					done <- p.WithReports(t.Context(), key, ready, deadline, func(snapshot *streamingpb.WALReplicaTopology) error {
						committed <- snapshot.Revision
						return nil
					})
				}()
				synctest.Wait()
				time.Sleep(time.Second) // Time queued for the commit counts against the deadline.
				next := proto.CloneOf(topology)
				next.Revision++
				next.Members = append(next.Members, &streamingpb.WALReplicaPlacement{WalReplicaId: 3})
				p.SetMembers(next, true)
				<-p.commitLock
				synctest.Wait()
				require.Empty(t, committed)
				require.Empty(t, done)
				require.Empty(t, p.commitLock)

				wantCommitTime := deadline
				if tc.reports {
					third, _, err := p.Subscribe(3)
					require.NoError(t, err)
					synctest.Wait()
					require.Empty(t, committed)
					wantCommitTime = time.Now()
					third.Report(report)
				}
				require.NoError(t, <-done)
				require.Equal(t, wantCommitTime, time.Now())
				require.Equal(t, next.Revision, <-committed)
				require.Empty(t, p.commitLock)
			})
		})
	}
}

func TestPublisherReportDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPublisher(nil)
		defer p.Close()
		ctx := t.Context()
		topology := &streamingpb.WALReplicaTopology{Revision: 7, WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}
		p.SetMembers(topology, false)
		key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "p", ReplicaID: 1}}
		const ready = viewpb.QueryViewState_QueryViewStateReady
		p.PublishView(&viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{Vchannel: "p", ReplicaId: 1, Version: key.QueryViewVersion.IntoProto()}}, viewpb.QueryViewState_QueryViewStatePreparing)
		start := time.Now()
		deadline := start.Add(time.Second)
		require.NoError(t, p.WaitReports(ctx, key, ready, deadline))
		require.Equal(t, deadline, time.Now())
		done := make(chan error, 1)
		go func() {
			done <- p.WithReports(ctx, key, ready, deadline, func(snapshot *streamingpb.WALReplicaTopology) error {
				p.CleanupFloor(1)
				if topology != snapshot {
					return io.ErrUnexpectedEOF
				}
				return nil
			})
		}()
		synctest.Wait()
		require.Empty(t, done)
		p.SetMembers(topology, true)
		require.NoError(t, <-done)
		require.NoError(t, p.WaitReports(ctx, key, ready, time.Time{}))
		require.Equal(t, deadline, time.Now())
		sub, _, err := p.Subscribe(2)
		require.NoError(t, err)
		defer sub.Close()
		time.AfterFunc(time.Millisecond, func() {
			sub.Report(&streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: viewpb.QueryViewState_QueryViewStateUp})
		})
		require.NoError(t, p.WaitReports(ctx, key, ready, time.Now().Add(time.Second)))
		require.Equal(t, time.Millisecond, time.Since(deadline))
		revision, floor := p.CleanupFloor(50)
		require.Zero(t, revision)
		require.Zero(t, floor)
		sub.ReportFloor(42)
		revision, floor = p.CleanupFloor(50)
		require.EqualValues(t, 7, revision)
		require.EqualValues(t, 42, floor)
	})
}
