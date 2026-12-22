package adaptor

import (
	"context"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func TestWriterViewReplicaPreparation(t *testing.T) {
	t.Run("reader recovers the same version", func(t *testing.T) {
		f := newReplicaPreparationTest(t)
		var attempts atomic.Int32
		retrying := make(chan struct{})
		resume := make(chan struct{})
		reader, sub := f.startReader(func(ctx context.Context) error {
			switch attempts.Add(1) {
			case 1:
				return merr.WrapErrIoFailedReason("failed to read sealed metadata")
			case 2:
				close(retrying)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-resume:
				}
			}
			return nil
		})

		f.local.OnReady()
		f.subscribe(3)(viewpb.QueryViewState_QueryViewStateReady)
		select {
		case <-retrying:
		case <-f.ctx.Done():
			t.Fatal("reader never retried the failed metadata read")
		}
		f.expectPending()
		f.checkDurableViews(f.v1)
		close(resume)
		for {
			report, err := reader.next(f.ctx)
			require.NoError(t, err)
			sub.Report(report)
			if report.LocalState == viewpb.QueryViewState_QueryViewStateReady {
				break
			}
			require.Equal(t, viewpb.QueryViewState_QueryViewStatePreparing, report.LocalState)
		}
		f.expectReport(qviews.QueryViewStateReady)
		f.checkDurableViews(f.v1)
		f.reports = f.push(qviews.QueryViewStateUp)
		f.expectReport(qviews.QueryViewStateUp)
		f.checkDurableViews(f.v1, f.key)

		delta, err := sub.Next(f.ctx)
		require.NoError(t, err)
		require.NoError(t, reader.apply(f.ctx, delta, false))
		for {
			report, err := reader.next(f.ctx)
			require.NoError(t, err)
			if report.LocalState == viewpb.QueryViewState_QueryViewStateUp {
				break
			}
			require.Equal(t, viewpb.QueryViewState_QueryViewStateReady, report.LocalState)
		}
		lease, err := reader.handler.AcquireUpView(f.ctx, f.key.ShardID, f.key.QueryViewVersion)
		require.NoError(t, err)
		lease.Release()
		require.EqualValues(t, 2, attempts.Load(), "Up must reuse the successful Ready preparation")
	})

	t.Run("rejoining reader prepares a committed Up once", func(t *testing.T) {
		f := newReplicaPreparationTest(t)
		f.local.OnReady()
		f.subscribe(2)(viewpb.QueryViewState_QueryViewStateReady)
		f.subscribe(3)(viewpb.QueryViewState_QueryViewStateReady)
		f.expectReport(qviews.QueryViewStateReady)
		f.reports = f.push(qviews.QueryViewStateUp)
		f.expectReport(qviews.QueryViewStateUp)

		resume := make(chan struct{})
		var attempts atomic.Int32
		reader, _ := f.startReader(func(ctx context.Context) error {
			attempts.Add(1)
			select {
			case <-resume:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		report, err := reader.next(f.ctx)
		require.NoError(t, err)
		require.Equal(t, viewpb.QueryViewState_QueryViewStatePreparing, report.LocalState)
		_, err = reader.handler.AcquireUpView(f.ctx, f.key.ShardID, f.key.QueryViewVersion)
		require.Error(t, err)
		close(resume)
		for {
			report, err = reader.next(f.ctx)
			require.NoError(t, err)
			if report.LocalState == viewpb.QueryViewState_QueryViewStateUp {
				break
			}
			require.Equal(t, viewpb.QueryViewState_QueryViewStateReady, report.LocalState)
		}
		require.EqualValues(t, 1, attempts.Load())
	})

	t.Run("writer fails while readers are preparing", func(t *testing.T) {
		f := newReplicaPreparationTest(t)
		f.subscribe(2)(viewpb.QueryViewState_QueryViewStatePreparing)
		f.local.OnUnrecoverable()
		f.expectReport(qviews.QueryViewStateUnrecoverable)
		f.checkDurableViews(f.v1)
	})

	t.Run("Down supersedes pending preparation", func(t *testing.T) {
		f := newReplicaPreparationTest(t)
		first, second := f.subscribe(2), f.subscribe(3)
		f.local.OnReady()
		first(viewpb.QueryViewState_QueryViewStateReady)
		obsolete := f.reports

		f.reports = f.push(qviews.QueryViewStateDown)
		second(viewpb.QueryViewState_QueryViewStateReady)
		first(viewpb.QueryViewState_QueryViewStateDown)
		f.expectPending()
		second(viewpb.QueryViewState_QueryViewStateDown)
		f.expectReport(qviews.QueryViewStateDown)
		require.Empty(t, f.releases)

		f.reports = f.push(qviews.QueryViewStateDropped)
		f.expectReport(qviews.QueryViewStateDropped)
		select {
		case released := <-f.releases:
			require.Equal(t, f.key, released)
		default:
			t.Fatal("reported Dropped without releasing resources")
		}
		f.control.Stop()
		require.Empty(t, obsolete)
		f.checkDurableViews(f.v1)
	})
}

type replicaPreparationTest struct {
	t        *testing.T
	ctx      context.Context
	control  *writerViewControl
	local    snview.AcquireResource
	views    *snview.SNQueryViewHandler
	catalog  metastore.StreamingNodeCataLog
	reports  <-chan qviews.QueryViewAtWorkNode
	releases <-chan qviews.QueryViewKey
	template *viewpb.QueryViewOfShard
	v1, key  qviews.QueryViewKey
}

func newReplicaPreparationTest(t *testing.T) *replicaPreparationTest {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	catalog := claimTestWriter(t, streamingnode.NewCataLog(store), "p", 8)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)

	v1 := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
	require.NoError(t, catalog.SaveQueryViews(ctx, "p", []*viewpb.QueryViewOfShard{v1}))
	durable, err := catalog.ListQueryViews(ctx, "p")
	require.NoError(t, err)
	topology := &streamingpb.WALReplicaTopology{
		Pchannel: "p", Revision: 2, WriterReplicaId: 1, WriterTerm: 8,
		Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}, {WalReplicaId: 3}},
	}
	require.NoError(t, streamingcoord.NewReplicaTopologyCatalog(store).Save(ctx, nil, topology))
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p", &metastore.WALRecoverySnapshot{
		ConsumeCheckpoint: &streamingpb.WALCheckpoint{Term: topology.WriterTerm},
	}))
	view := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStatePreparing)
	view.Meta.Version.QueryVersion++
	publisher := replica.NewPublisher(nil)
	t.Cleanup(publisher.Close)
	publisher.SetMembers(topology, true)
	releases := make(chan qviews.QueryViewKey, 3)
	resources := newQueryShutdownTestResMgr(func(req snview.ReleaseResource) { releases <- req.Key })
	local := &roWALAdaptorImpl{
		readQueries: vchannel.NewReplicaQueries(ctx, "p", replica.NewBuffer(0), 0),
		readViews:   snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, resources, durable),
	}
	t.Cleanup(local.readQueries.Close)
	t.Cleanup(local.readViews.CloseForHandoff)
	local.follower = newFollower("p", local.readViews, durable)
	recovered, ok := resources.getAcquired(viewKey(v1))
	require.True(t, ok)
	recovered.OnReady()
	control := newWriterViewControl(ctx, local, publisher, durable, catalog)
	t.Cleanup(control.Stop)
	f := &replicaPreparationTest{
		t: t, ctx: ctx, control: control, views: local.readViews, catalog: catalog,
		releases: releases, template: view, v1: viewKey(v1), key: viewKey(view),
	}
	f.reports = f.push(qviews.QueryViewStatePreparing)
	f.local, ok = resources.getAcquired(f.key)
	require.True(t, ok)
	return f
}

func (f *replicaPreparationTest) startReader(refresh func(context.Context) error) (*replicaFollower, *replica.Subscription) {
	f.t.Helper()
	// Isolate metadata reads and use an empty growing snapshot. Preserve the
	// normal ReplicaQueries configuration, including its retry policy.
	var original func(queryresource.Config) *queryresource.Manager
	patch := mockey.Mock(queryresource.NewManager).Origin(&original).To(func(cfg queryresource.Config) *queryresource.Manager {
		cfg.Builders = []queryresource.QueryRuntimeModuleBuilder{queryresource.NewGrowingRuntimeModuleBuilder(nil)}
		cfg.CaptureView = func(_ context.Context, meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
			install(walview.VChannelWALView{VChannel: meta.Vchannel, SyncShardAssignments: func(ctx context.Context, _ int64, _ func(walview.VChannelResourceEvent) bool) error {
				return refresh(ctx)
			}})
			return nil
		}
		return original(cfg)
	}).Build()
	f.t.Cleanup(func() { patch.UnPatch() })
	queries := vchannel.NewReplicaQueries(f.ctx, "p", replica.NewBuffer(0), 0)
	f.t.Cleanup(queries.Close)
	views := snview.RecoverPChannelSNQueryViewHandler(f.ctx, "p", nil, queries, nil)
	f.t.Cleanup(views.CloseForHandoff)
	reader := newFollower("p", views, nil)
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(f.t, err)
	f.t.Cleanup(sub.Close)
	require.NoError(f.t, reader.apply(f.ctx, snapshot, true))
	return reader, sub
}

func (f *replicaPreparationTest) push(state qviews.QueryViewState) <-chan qviews.QueryViewAtWorkNode {
	view := proto.CloneOf(f.template)
	view.Meta.State = viewpb.QueryViewState(state)
	reports := make(chan qviews.QueryViewAtWorkNode, 8)
	f.control.ApplyViews([]handler.ApplyView{{
		View: qviews.NewQueryViewAtWorkNodeFromProto(view),
		OnReport: func(v qviews.QueryViewAtWorkNode) {
			if v.State() != qviews.QueryViewStatePreparing {
				reports <- v
			}
		},
	}})
	return reports
}

func (f *replicaPreparationTest) subscribe(id int64) func(viewpb.QueryViewState) {
	f.t.Helper()
	sub, _, err := f.control.publisher.Subscribe(id)
	require.NoError(f.t, err)
	f.t.Cleanup(sub.Close)
	viewID := &viewpb.QueryViewKey{Shard: f.key.ShardID.IntoProto(), Version: f.key.QueryViewVersion.IntoProto()}
	return func(state viewpb.QueryViewState) {
		sub.Report(&streamingpb.WALQueryViewReport{View: viewID, LocalState: state})
	}
}

func (f *replicaPreparationTest) expectReport(expected qviews.QueryViewState) {
	f.t.Helper()
	select {
	case got := <-f.reports:
		require.Equal(f.t, f.key, got.QueryViewKey())
		require.Equal(f.t, expected, got.State())
	case <-f.ctx.Done():
		f.t.Fatalf("waiting for %v on %s: %v", expected, f.key, f.ctx.Err())
	}
}

func (f *replicaPreparationTest) expectPending() {
	f.t.Helper()
	select {
	case got := <-f.reports:
		f.t.Fatalf("reported %s before reader confirmation", got.State())
	case <-time.After(50 * time.Millisecond):
	}
}

func (f *replicaPreparationTest) checkDurableViews(expected ...qviews.QueryViewKey) {
	f.t.Helper()
	views, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(f.t, err)
	var actual []qviews.QueryViewKey
	for _, v := range views {
		require.Equal(f.t, viewpb.QueryViewState_QueryViewStateUp, v.GetMeta().GetState())
		actual = append(actual, viewKey(v))
	}
	require.ElementsMatch(f.t, expected, actual)
	lease, err := f.views.AcquireUpView(f.ctx, f.v1.ShardID, f.v1.QueryViewVersion)
	require.NoError(f.t, err)
	lease.Release()
}

func TestWriterViewDirectDropRetiresDurableUp(t *testing.T) {
	f := newReplicaPreparationTest(t)
	f.key = f.v1
	f.template = newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateDropped)
	f.reports = f.push(qviews.QueryViewStateDropped)
	// Readers joining during retirement must still see the Down intent.
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	var state viewpb.QueryViewState
	for _, signal := range snapshot.QueryViews {
		if viewKey(signal) == f.key {
			state = signal.Meta.State
		}
	}
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, state)
	two := f.subscribe(3)
	id := &viewpb.QueryViewKey{Shard: f.key.ShardID.IntoProto(), Version: f.key.QueryViewVersion.IntoProto()}
	sub.Report(&streamingpb.WALQueryViewReport{View: id, LocalState: viewpb.QueryViewState_QueryViewStateDown})
	f.expectPending()
	durable, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Len(t, durable, 1)
	require.Equal(t, f.key, viewKey(durable[0]))
	two(viewpb.QueryViewState_QueryViewStateDropped)
	f.expectReport(qviews.QueryViewStateDropped)
	durable, err = f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Empty(t, durable)
	f.reports = f.push(qviews.QueryViewStateDropped)
	f.expectReport(qviews.QueryViewStateDropped)
}

func TestWriterViewDownDuringUpPublication(t *testing.T) {
	f := newReplicaPreparationTest(t)
	f.key = f.v1
	f.template = newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
	publishing, resume := make(chan struct{}), make(chan struct{})
	var original func(*replica.Publisher, *viewpb.QueryViewOfShard, viewpb.QueryViewState)
	var upCalls atomic.Int32
	defer mockey.Mock((*replica.Publisher).PublishView).Origin(&original).To(func(p *replica.Publisher, view *viewpb.QueryViewOfShard, state viewpb.QueryViewState) {
		if viewKey(view) == f.key && state == viewpb.QueryViewState_QueryViewStateUp && upCalls.Add(1) == 2 {
			close(publishing)
			select {
			case <-resume:
			case <-f.ctx.Done():
				return
			}
		}
		original(p, view, state)
	}).Build().UnPatch()

	oldReports := f.push(qviews.QueryViewStateUp)
	select {
	case <-publishing:
	case <-f.ctx.Done():
		t.Fatal("writer did not reach final Up publication")
	}
	started, accepted := make(chan struct{}), make(chan struct{})
	go func() {
		close(started)
		f.reports = f.push(qviews.QueryViewStateDown)
		close(accepted)
	}()
	<-started
	select {
	case <-accepted:
		close(resume)
		t.Fatal("Down overtook the in-flight local Up dispatch")
	case <-time.After(50 * time.Millisecond):
	}
	close(resume)
	select {
	case <-accepted:
	case <-f.ctx.Done():
		t.Fatal("writer did not accept Down")
	}
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	var signal viewpb.QueryViewState
	for _, s := range snapshot.QueryViews {
		if viewKey(s) == f.key {
			signal = s.Meta.State
		}
	}
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, signal)
	f.expectPending()
	views, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.Equal(t, f.key, viewKey(views[0]))

	id := &viewpb.QueryViewKey{Shard: f.key.ShardID.IntoProto(), Version: f.key.QueryViewVersion.IntoProto()}
	sub.Report(&streamingpb.WALQueryViewReport{View: id, LocalState: viewpb.QueryViewState_QueryViewStateDown})
	f.expectPending()
	f.subscribe(3)(viewpb.QueryViewState_QueryViewStateDropped)
	f.expectReport(qviews.QueryViewStateDown)
	views, err = f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Empty(t, views)
	f.control.Stop()
	for len(oldReports) > 0 {
		require.Equal(t, qviews.QueryViewStateUp, (<-oldReports).State(), "old Up must never report a local Down to Coord")
	}
}

func TestWriterViewReplayedUpAfterLocalDown(t *testing.T) {
	f := newReplicaPreparationTest(t)
	f.key, f.template = f.v1, newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateDown)
	f.reports = f.push(qviews.QueryViewStateDown)
	obsolete := f.reports
	f.expectPending()
	// Simulate a reconnect replaying an older writer intent after local Down.
	// Its fast-forward report still requires retirement of the durable Up.
	f.reports = f.push(qviews.QueryViewStateUp)
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	down := func(views []*viewpb.QueryViewOfShard) bool {
		for _, v := range views {
			if viewKey(v) == f.key {
				return v.Meta.State == viewpb.QueryViewState_QueryViewStateDown
			}
		}
		return false
	}
	if !down(snapshot.QueryViews) {
		change, err := sub.Next(f.ctx)
		require.NoError(t, err)
		require.True(t, down(change.QueryViews))
	}
	viewID := &viewpb.QueryViewKey{Shard: f.key.ShardID.IntoProto(), Version: f.key.QueryViewVersion.IntoProto()}
	sub.Report(&streamingpb.WALQueryViewReport{View: viewID, LocalState: viewpb.QueryViewState_QueryViewStateDown})
	f.expectPending()
	f.subscribe(3)(viewpb.QueryViewState_QueryViewStateDown)
	f.expectReport(qviews.QueryViewStateDown)
	durable, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Empty(t, durable)
	f.control.Stop()
	require.Empty(t, obsolete)
}

func TestPromotedReaderAppliesCommittedUp(t *testing.T) {
	f := newReplicaPreparationTest(t)
	// Model a handoff with only the view under test still durable. The reader
	// never received the fixture's older Up, which would need its own load.
	retired := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateDown)
	require.NoError(t, f.catalog.SaveQueryViews(f.ctx, "p", []*viewpb.QueryViewOfShard{retired}))
	var loads atomic.Int32
	reader, sub := f.startReader(func(context.Context) error {
		loads.Add(1)
		return nil
	})
	f.local.OnReady()
	f.subscribe(3)(viewpb.QueryViewState_QueryViewStateReady)
	for {
		report, err := reader.next(f.ctx)
		require.NoError(t, err)
		sub.Report(report)
		if report.LocalState == viewpb.QueryViewState_QueryViewStateReady {
			break
		}
	}
	f.expectReport(qviews.QueryViewStateReady)
	f.reports = f.push(qviews.QueryViewStateUp)
	f.expectReport(qviews.QueryViewStateUp)
	// End the old subscription before it delivers the committed Up to the reader.
	sub.Close()
	f.control.Stop()
	_, err := reader.handler.AcquireUpView(f.ctx, f.key.ShardID, f.key.QueryViewVersion)
	require.Error(t, err)

	persisted, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	publisher := replica.NewPublisher(nil)
	defer publisher.Close()
	promoted := newWriterViewControl(f.ctx, &roWALAdaptorImpl{readViews: reader.handler, follower: reader}, publisher, persisted, f.catalog)
	defer promoted.Stop()
	promoted.seed("p", persisted)

	// The old writer already acknowledged Coord. No command or vote is replayed.
	require.Eventually(t, func() bool {
		lease, err := reader.handler.AcquireUpView(f.ctx, f.key.ShardID, f.key.QueryViewVersion)
		if err != nil {
			return false
		}
		lease.Release()
		return true
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 1, loads.Load())
}

func TestSeedPublishesDurableUpAndDropsStalePreparing(t *testing.T) {
	f := newReplicaPreparationTest(t)
	persisted, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	f.control.seed("p", persisted)
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	require.Len(t, snapshot.QueryViews, 1)
	require.Equal(t, f.v1, viewKey(snapshot.QueryViews[0]))
	require.Equal(t, viewpb.QueryViewState_QueryViewStateUp, snapshot.QueryViews[0].Meta.State)
	select {
	case key := <-f.releases:
		require.Equal(t, f.key, key)
	case <-f.ctx.Done():
		t.Fatal("stale Preparing resources were retained")
	}
}

func TestAssignmentFailureReportsUnrecoverable(t *testing.T) {
	for _, local := range []string{"Preparing", "Ready"} {
		t.Run(local, func(t *testing.T) {
			f := newReplicaPreparationTest(t)
			f.template.Meta.RequiredStreamingVersion = 10
			if local == "Ready" {
				f.local.OnReady()
			}
			entered, reject := make(chan struct{}), make(chan struct{})
			defer mockey.Mock((*vchannel.ReplicaQueries).WaitForAssignments).To(func(_ *vchannel.ReplicaQueries, ctx context.Context, _ string, _ int64) error {
				close(entered)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-reject:
					return retry.Unrecoverable(merr.ErrServiceInternal)
				}
			}).Build().UnPatch()
			f.reports = f.push(qviews.QueryViewStatePreparing)
			select {
			case <-entered:
			case <-f.ctx.Done():
				t.Fatal("assignment waiter did not register")
			}
			if local == "Ready" {
				// The local Ready report has left the queue and coordinate is
				// blocked on the assignment fence before waiting for RO votes.
				require.Eventually(t, func() bool {
					f.control.mu.Lock()
					defer f.control.mu.Unlock()
					op := f.control.operations[f.key]
					return op != nil && len(op.local) == 0
				}, time.Second, time.Millisecond)
			}
			close(reject)
			f.expectReport(qviews.QueryViewStateUnrecoverable)
			f.control.wg.Wait()
			sub, snapshot, err := f.control.publisher.Subscribe(2)
			require.NoError(t, err)
			defer sub.Close()
			require.Len(t, snapshot.QueryViews, 1)
			require.Equal(t, f.key, viewKey(snapshot.QueryViews[0]))
			require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, snapshot.QueryViews[0].Meta.State)
			f.checkDurableViews(f.v1)
		})
	}
}

func TestLivePreparingPublishesAfterAssignments(t *testing.T) {
	f := newReplicaPreparationTest(t)
	view := proto.CloneOf(f.template)
	view.Meta.Version.QueryVersion++
	view.Meta.RequiredStreamingVersion = 10
	entered, persisted := make(chan struct{}), make(chan struct{})
	defer mockey.Mock((*vchannel.ReplicaQueries).WaitForAssignments).To(func(_ *vchannel.ReplicaQueries, ctx context.Context, vc string, required int64) error {
		require.Equal(t, view.Meta.Vchannel, vc)
		require.Equal(t, view.Meta.RequiredStreamingVersion, required)
		close(entered)
		select {
		case <-persisted:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}).Build().UnPatch()
	f.control.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view)}})
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("assignment waiter did not register")
	}
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	require.Len(t, snapshot.QueryViews, 1)
	require.Equal(t, f.key, viewKey(snapshot.QueryViews[0]), "the new preparation is still waiting")
	close(persisted)
	change, err := sub.Next(f.ctx)
	require.NoError(t, err)
	require.Len(t, change.QueryViews, 1)
	require.True(t, proto.Equal(view, change.QueryViews[0]))
}

func TestDownCancelsPendingAssignmentPublication(t *testing.T) {
	f := newReplicaPreparationTest(t)
	view := proto.CloneOf(f.template)
	view.Meta.Version.QueryVersion += 10
	view.Meta.RequiredStreamingVersion = 10
	entered, stopped := make(chan struct{}), make(chan struct{})
	defer mockey.Mock((*vchannel.ReplicaQueries).WaitForAssignments).To(func(_ *vchannel.ReplicaQueries, ctx context.Context, _ string, _ int64) error {
		close(entered)
		<-ctx.Done()
		close(stopped)
		return ctx.Err()
	}).Build().UnPatch()
	f.control.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view)}})
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("writer did not start confirming assignments")
	}
	down := proto.CloneOf(view)
	down.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	f.control.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(down)}})
	select {
	case <-stopped:
	case <-f.ctx.Done():
		t.Fatal("Down left the prepare blocked")
	}
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	for _, s := range snapshot.QueryViews {
		if s.Meta.Version.QueryVersion == view.Meta.Version.QueryVersion {
			require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, s.Meta.State)
			return
		}
	}
	t.Fatal("reader did not receive the replacement Down")
}

func TestRetiredViewCancelsStalePreparingBeforeReaderVotes(t *testing.T) {
	f := newReplicaPreparationTest(t)
	f.reports = f.push(qviews.QueryViewStateDown)
	f.subscribe(2)(viewpb.QueryViewState_QueryViewStateDown)
	f.subscribe(3)(viewpb.QueryViewState_QueryViewStateDown)
	f.expectReport(qviews.QueryViewStateDown)

	// Reconnect a reader, withdrawing its earlier vote. Coord can re-send
	// Preparing for an already retired local view while its assignment is saving.
	sub, _, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	stopped := make(chan struct{})
	defer mockey.Mock((*vchannel.ReplicaQueries).WaitForAssignments).To(func(_ *vchannel.ReplicaQueries, ctx context.Context, _ string, _ int64) error {
		<-ctx.Done()
		close(stopped)
		return nil // A concurrent catalog completion can also return success.
	}).Build().UnPatch()
	f.template.Meta.RequiredStreamingVersion = 10
	f.reports = f.push(qviews.QueryViewStatePreparing)
	select {
	case <-stopped:
	case <-f.ctx.Done():
		t.Fatal("retired view waited for its reader vote before canceling Preparing")
	}
	sub.Report(&streamingpb.WALQueryViewReport{
		View:       &viewpb.QueryViewKey{Shard: f.key.ShardID.IntoProto(), Version: f.key.QueryViewVersion.IntoProto()},
		LocalState: viewpb.QueryViewState_QueryViewStateDown,
	})
	f.expectReport(qviews.QueryViewStateDown)
	f.control.Stop()
	latest, state, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer latest.Close()
	for _, v := range state.QueryViews {
		if v.Meta.Version.QueryVersion == f.key.QueryViewVersion.QueryVersion {
			require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, v.Meta.State)
			return
		}
	}
	t.Fatal("retired view missing from replica snapshot")
}

func TestWriterViewControlUpAtomicallyRemovesSupersededLoadInfo(t *testing.T) {
	f := newReplicaPreparationTest(t)
	// v1 (LoadInfoVersion=0) is durable Up; pin v1 with an active query so v1 stays Up while draining.
	v1Lease, err := f.views.AcquireUpView(f.ctx, f.v1.ShardID, f.v1.QueryViewVersion)
	require.NoError(t, err)
	defer v1Lease.Release()

	// Advance template (V2) to LoadInfoVersion=2 and drive it to Up through writerViewControl.
	f.template.Meta.LoadInfoVersion = 2
	f.local.OnReady()
	f.subscribe(2)(viewpb.QueryViewState_QueryViewStateReady)
	f.subscribe(3)(viewpb.QueryViewState_QueryViewStateReady)
	f.expectReport(qviews.QueryViewStateReady)
	f.reports = f.push(qviews.QueryViewStateUp)
	f.expectReport(qviews.QueryViewStateUp)

	// V2's Up commit must have atomically deleted superseded v1 from KV catalog.
	persisted, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.EqualValues(t, 2, persisted[0].GetMeta().GetLoadInfoVersion())

	// A stale confirm(Up) for LoadInfoVersion=1 must be skipped without writing back to KV.
	stale := proto.CloneOf(f.template)
	stale.Meta.Version.QueryVersion++
	stale.Meta.LoadInfoVersion = 1
	stale.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	staleKey := viewKey(stale)
	f.control.publisher.PublishView(stale, viewpb.QueryViewState_QueryViewStatePreparing)
	for _, rid := range []int64{2, 3} {
		sub, _, subErr := f.control.publisher.Subscribe(rid)
		require.NoError(t, subErr)
		sub.Report(&streamingpb.WALQueryViewReport{
			View:       &viewpb.QueryViewKey{Shard: staleKey.ShardID.IntoProto(), Version: staleKey.QueryViewVersion.IntoProto()},
			LocalState: viewpb.QueryViewState_QueryViewStateReady,
		})
		defer sub.Close()
	}
	require.True(t, f.control.confirm(f.ctx, staleKey, viewpb.QueryViewState_QueryViewStateReady, stale))
	persisted, err = f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Len(t, persisted, 1, "stale LoadInfoVersion must not write back to KV")
	require.EqualValues(t, 2, persisted[0].GetMeta().GetLoadInfoVersion())
}

type interceptingReplicaCatalog struct {
	metastore.StreamingNodeCataLog
	inner interface {
		CommitReplicaQueryView(context.Context, *streamingpb.WALReplicaTopology, ...*viewpb.QueryViewOfShard) error
	}
	onCommit func(ctx context.Context, t *streamingpb.WALReplicaTopology, views ...*viewpb.QueryViewOfShard) error
}

func (c *interceptingReplicaCatalog) CommitReplicaQueryView(ctx context.Context, t *streamingpb.WALReplicaTopology, views ...*viewpb.QueryViewOfShard) error {
	if c.onCommit != nil {
		return c.onCommit(ctx, t, views...)
	}
	return c.inner.CommitReplicaQueryView(ctx, t, views...)
}

func TestWriterViewControlConfirmAndConcurrentApplyViewsNoDeadlock(t *testing.T) {
	f := newReplicaPreparationTest(t)
	inner := f.catalog.(interface {
		CommitReplicaQueryView(context.Context, *streamingpb.WALReplicaTopology, ...*viewpb.QueryViewOfShard) error
	})
	entered, release := make(chan struct{}), make(chan struct{})
	var enteredOnce sync.Once
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)

	f.control.catalog = &interceptingReplicaCatalog{
		StreamingNodeCataLog: f.catalog,
		inner:                inner,
		onCommit: func(ctx context.Context, topo *streamingpb.WALReplicaTopology, views ...*viewpb.QueryViewOfShard) error {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return inner.CommitReplicaQueryView(ctx, topo, views...)
		},
	}

	// Goroutine A: drive f.key to Up so confirm holds publisher.mu across CommitReplicaQueryView.
	f.template.Meta.LoadInfoVersion = 2
	f.local.OnReady()
	f.subscribe(2)(viewpb.QueryViewState_QueryViewStateReady)
	f.subscribe(3)(viewpb.QueryViewState_QueryViewStateReady)
	f.expectReport(qviews.QueryViewStateReady)
	f.reports = f.push(qviews.QueryViewStateUp)

	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("timed out waiting for confirm to enter CommitReplicaQueryView while holding publisher.mu")
	}

	// Goroutine B: concurrently call ApplyViews with Down on another key (f.v1)
	// in the same pchannel, acquiring h.mu -> PublishView (waiting on publisher.mu).
	v1Down := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateDown)
	applyDone := make(chan struct{})
	go func() {
		defer close(applyDone)
		f.control.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v1Down)}})
	}()

	// Give Goroutine B time to acquire h.mu and contend on publisher.mu, then release A.
	// With p.mu -> h.mu removed, A finishes commit without touching h.mu, releases p.mu,
	// and both Goroutine A, Goroutine B, and Stop() complete cleanly without deadlock.
	time.Sleep(50 * time.Millisecond)
	releaseOnce()

	select {
	case <-applyDone:
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock detected between confirm (publisher.mu) and ApplyViews (h.mu -> publisher.mu)")
	}
	f.expectReport(qviews.QueryViewStateUp)
	f.control.Stop()
}

func TestWriterViewControlLegacyDualUpTakeoverV2DownRemovesV1(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	catalog := claimTestWriter(t, streamingnode.NewCataLog(store), "p", 8)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)

	// Seed etcd KV with legacy dual-Up: V1 (LoadInfoVersion=1) and V2 (LoadInfoVersion=2).
	v1 := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
	v1.Meta.LoadInfoVersion = 1
	v2 := proto.CloneOf(v1)
	v2.Meta.Version.QueryVersion++
	v2.Meta.LoadInfoVersion = 2
	require.NoError(t, catalog.SaveQueryViews(ctx, "p", []*viewpb.QueryViewOfShard{v1, v2}))
	durable, err := catalog.ListQueryViews(ctx, "p")
	require.NoError(t, err)
	require.Len(t, durable, 2)

	topology := &streamingpb.WALReplicaTopology{
		Pchannel: "p", Revision: 2, WriterReplicaId: 1, WriterTerm: 8,
		Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}, {WalReplicaId: 3}},
	}
	require.NoError(t, streamingcoord.NewReplicaTopologyCatalog(store).Save(ctx, nil, topology))
	publisher := replica.NewPublisher(nil)
	t.Cleanup(publisher.Close)
	publisher.SetMembers(topology, true)

	local := &roWALAdaptorImpl{
		readQueries: vchannel.NewReplicaQueries(ctx, "p", replica.NewBuffer(0), 0),
		readViews:   snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, newQueryShutdownTestResMgr(nil), durable),
	}
	t.Cleanup(local.readQueries.Close)
	t.Cleanup(local.readViews.CloseForHandoff)
	local.follower = newFollower("p", local.readViews, durable)

	control := newWriterViewControl(ctx, local, publisher, durable, catalog)
	t.Cleanup(control.Stop)

	// Confirm V2 Down before V1 finishes draining.
	v2Down := proto.CloneOf(v2)
	v2Down.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	v2Key := viewKey(v2Down)
	publisher.PublishView(v2Down, viewpb.QueryViewState_QueryViewStateDown)
	for _, rid := range []int64{2, 3} {
		sub, _, subErr := publisher.Subscribe(rid)
		require.NoError(t, subErr)
		sub.Report(&streamingpb.WALQueryViewReport{
			View:       &viewpb.QueryViewKey{Shard: v2Key.ShardID.IntoProto(), Version: v2Key.QueryViewVersion.IntoProto()},
			LocalState: viewpb.QueryViewState_QueryViewStateDown,
		})
		defer sub.Close()
	}
	require.True(t, control.confirm(ctx, v2Key, viewpb.QueryViewState_QueryViewStateDown, v2Down))

	// Both V2 and legacy V1 must be atomically deleted from etcd KV.
	persisted, err := catalog.ListQueryViews(ctx, "p")
	require.NoError(t, err)
	require.Empty(t, persisted, "V2 Down must atomically delete legacy V1 from etcd KV")

	// Next writer failover recovers 0 views — V1 never resurrects.
	nextControl := newWriterViewControl(ctx, local, publisher, persisted, catalog)
	t.Cleanup(nextControl.Stop)
	require.Empty(t, nextControl.up)
}

func TestWriterViewControlLostResponseV1CommitDeletedByV2Up(t *testing.T) {
	f := newReplicaPreparationTest(t)
	inner := f.catalog.(interface {
		CommitReplicaQueryView(context.Context, *streamingpb.WALReplicaTopology, ...*viewpb.QueryViewOfShard) error
	})
	// Clear initial fixture v1 so etcd starts empty for this test.
	v1Clear := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateDown)
	require.NoError(t, f.catalog.SaveQueryViews(f.ctx, "p", []*viewpb.QueryViewOfShard{v1Clear}))
	persisted, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Empty(t, persisted)

	// Inject a lost-response fault on V1 (LoadInfoVersion=1): writes to etcd AND returns DeadlineExceeded.
	var injectedOnce atomic.Bool
	f.control.catalog = &interceptingReplicaCatalog{
		StreamingNodeCataLog: f.catalog,
		inner:                inner,
		onCommit: func(ctx context.Context, topo *streamingpb.WALReplicaTopology, views ...*viewpb.QueryViewOfShard) error {
			err := inner.CommitReplicaQueryView(ctx, topo, views...)
			if err == nil && len(views) > 0 && views[0].Meta.GetLoadInfoVersion() == 1 && !injectedOnce.Swap(true) {
				return context.DeadlineExceeded
			}
			return err
		},
	}

	// Attempt V1 (LoadInfoVersion=1) Up commit with a short-lived context so confirm exits after lost response.
	v1Lost := proto.CloneOf(f.template)
	v1Lost.Meta.Version.QueryVersion = 50
	v1Lost.Meta.LoadInfoVersion = 1
	v1Lost.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	v1Key := viewKey(v1Lost)
	f.control.publisher.PublishView(v1Lost, viewpb.QueryViewState_QueryViewStatePreparing)
	for _, rid := range []int64{2, 3} {
		sub, _, subErr := f.control.publisher.Subscribe(rid)
		require.NoError(t, subErr)
		sub.Report(&streamingpb.WALQueryViewReport{
			View:       &viewpb.QueryViewKey{Shard: v1Key.ShardID.IntoProto(), Version: v1Key.QueryViewVersion.IntoProto()},
			LocalState: viewpb.QueryViewState_QueryViewStateReady,
		})
		defer sub.Close()
	}
	v1Ctx, cancelV1 := context.WithTimeout(f.ctx, 50*time.Millisecond)
	defer cancelV1()
	require.False(t, f.control.confirm(v1Ctx, v1Key, viewpb.QueryViewState_QueryViewStateReady, v1Lost))

	// V1 actually committed in etcd, yet f.control.up[v1Key] stayed false (lost response + preemption).
	persisted, err = f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.EqualValues(t, 1, persisted[0].GetMeta().GetLoadInfoVersion())
	f.control.mu.Lock()
	require.False(t, f.control.up[v1Key])
	f.control.mu.Unlock()

	// Now V2 (LoadInfoVersion=2) commits Up -> MUST still find tracked V1 and delete it atomically!
	v2Up := proto.CloneOf(f.template)
	v2Up.Meta.Version.QueryVersion = 51
	v2Up.Meta.LoadInfoVersion = 2
	v2Up.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	v2Key := viewKey(v2Up)
	f.control.publisher.PublishView(v2Up, viewpb.QueryViewState_QueryViewStatePreparing)
	for _, rid := range []int64{2, 3} {
		sub, _, subErr := f.control.publisher.Subscribe(rid)
		require.NoError(t, subErr)
		sub.Report(&streamingpb.WALQueryViewReport{
			View:       &viewpb.QueryViewKey{Shard: v2Key.ShardID.IntoProto(), Version: v2Key.QueryViewVersion.IntoProto()},
			LocalState: viewpb.QueryViewState_QueryViewStateReady,
		})
		defer sub.Close()
	}
	require.True(t, f.control.confirm(f.ctx, v2Key, viewpb.QueryViewState_QueryViewStateReady, v2Up))

	persisted, err = f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Len(t, persisted, 1, "V2 Up must atomically delete lost-response V1 from etcd")
	require.EqualValues(t, 2, persisted[0].GetMeta().GetLoadInfoVersion())
}
