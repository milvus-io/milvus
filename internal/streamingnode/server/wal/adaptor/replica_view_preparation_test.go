package adaptor

import (
	"context"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
		third := f.subscribe(3)
		third(viewpb.QueryViewState_QueryViewStateReady)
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

		delta := f.waitPublishedUp(sub)
		f.checkDurableViews(f.v1, f.key)
		third(viewpb.QueryViewState_QueryViewStateUp)
		f.expectPending()
		require.NoError(t, reader.apply(f.ctx, delta, false))
		for {
			report, err := reader.next(f.ctx)
			require.NoError(t, err)
			if report.LocalState == viewpb.QueryViewState_QueryViewStateUp {
				sub.Report(report)
				break
			}
			require.Equal(t, viewpb.QueryViewState_QueryViewStateReady, report.LocalState)
		}
		f.expectReport(qviews.QueryViewStateUp)
		lease, err := reader.handler.AcquireUpView(f.ctx, f.key.ShardID, f.key.QueryViewVersion)
		require.NoError(t, err)
		lease.Release()
		require.EqualValues(t, 2, attempts.Load(), "Up must reuse the successful Ready preparation")
	})

	t.Run("rejoining reader prepares a committed Up once", func(t *testing.T) {
		f := newReplicaPreparationTest(t)
		f.local.OnReady()
		second, third := f.subscribe(2), f.subscribe(3)
		second(viewpb.QueryViewState_QueryViewStateReady)
		third(viewpb.QueryViewState_QueryViewStateReady)
		f.expectReport(qviews.QueryViewStateReady)
		f.reports = f.push(qviews.QueryViewStateUp)
		second(viewpb.QueryViewState_QueryViewStateUp)
		third(viewpb.QueryViewState_QueryViewStateUp)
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
	view.Meta.Version.DataVersion.StreamingVersion++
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

func TestWriterViewDropWaitsForInFlightUp(t *testing.T) {
	f := newReplicaPreparationTest(t)
	two, three := f.subscribe(2), f.subscribe(3)
	f.local.OnReady()
	two(viewpb.QueryViewState_QueryViewStateReady)
	three(viewpb.QueryViewState_QueryViewStateReady)
	f.expectReport(qviews.QueryViewStateReady)

	started := make(chan (<-chan struct{}), 1)
	resume := make(chan struct{})
	var putComplete atomic.Bool
	deleteStarted := make(chan bool, 1)
	var commit func(context.Context, *streamingpb.WALReplicaTopology, *viewpb.QueryViewOfShard) error
	defer mockey.Mock(mockey.GetMethod(f.catalog, "CommitReplicaQueryView")).Origin(&commit).To(func(ctx context.Context, topology *streamingpb.WALReplicaTopology, view *viewpb.QueryViewOfShard) error {
		if view.Meta.State == viewpb.QueryViewState_QueryViewStateUp {
			started <- ctx.Done()
			select {
			case <-resume:
			case <-ctx.Done():
				return ctx.Err()
			}
			err := commit(ctx, topology, view)
			putComplete.Store(err == nil)
			return err
		}
		deleteStarted <- putComplete.Load()
		return commit(ctx, topology, view)
	}).Build().UnPatch()
	defer f.control.Stop()
	up := f.push(qviews.QueryViewStateUp)
	var canceled <-chan struct{}
	select {
	case canceled = <-started:
	case <-f.ctx.Done():
		t.Fatal("Up commit did not start")
	}
	f.reports = f.push(qviews.QueryViewStateDropped)
	two(viewpb.QueryViewState_QueryViewStateDown)
	three(viewpb.QueryViewState_QueryViewStateDown)
	select {
	case <-canceled:
		t.Fatal("Dropped canceled the in-flight Up commit")
	case <-deleteStarted:
		t.Fatal("DELETE overtook the in-flight PUT")
	case <-time.After(50 * time.Millisecond):
	}
	close(resume)
	f.expectReport(qviews.QueryViewStateDropped)
	require.True(t, <-deleteStarted, "DELETE must follow a successful PUT")
	require.Empty(t, up)
	f.checkDurableViews(f.v1)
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
	f.waitPublishedUp(sub)
	// Promotion can happen after the commit but before Coord learns Up.
	f.expectPending()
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

	// The durable Up survives promotion even before Coord replays its command.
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
	var waitCalls atomic.Int32
	defer mockey.Mock((*vchannel.ReplicaQueries).WaitForAssignments).To(func(_ *vchannel.ReplicaQueries, _ context.Context, _ string, _ int64) error {
		waitCalls.Add(1)
		return nil
	}).Build().UnPatch()
	f.template.Meta.RequiredStreamingVersion = 10
	f.reports = f.push(qviews.QueryViewStatePreparing)
	f.expectPending()
	sub.Report(&streamingpb.WALQueryViewReport{
		View:       &viewpb.QueryViewKey{Shard: f.key.ShardID.IntoProto(), Version: f.key.QueryViewVersion.IntoProto()},
		LocalState: viewpb.QueryViewState_QueryViewStateDown,
	})
	f.expectReport(qviews.QueryViewStateDown)
	f.control.Stop()
	require.Zero(t, waitCalls.Load(), "retired view must not spawn WaitForAssignments on stale Preparing")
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

func (f *replicaPreparationTest) waitPublishedUp(sub *replica.Subscription) *streamingpb.WALReplicaState {
	f.t.Helper()
	for {
		delta, err := sub.Next(f.ctx)
		require.NoError(f.t, err)
		for _, v := range delta.QueryViews {
			if viewKey(v) == f.key && v.Meta.State == viewpb.QueryViewState_QueryViewStateUp {
				return delta
			}
		}
	}
}

func TestWriterWaitsForReaderUpAfterTruncate(t *testing.T) {
	f := newReplicaPreparationTest(t)
	// Truncate advances the data version without changing the schema.
	old := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
	f.control.publisher.PublishView(old, old.Meta.State)
	reader, sub := f.startReader(func(context.Context) error { return nil })
	third := f.subscribe(3)
	third(viewpb.QueryViewState_QueryViewStateReady)
	f.local.OnReady()

	var oldUp, newReady bool
	for !oldUp || !newReady {
		report, err := reader.next(f.ctx)
		require.NoError(t, err)
		sub.Report(report)
		switch qviews.FromProtoQueryViewVersion(report.View.Version) {
		case f.v1.QueryViewVersion:
			oldUp = report.LocalState == viewpb.QueryViewState_QueryViewStateUp
		case f.key.QueryViewVersion:
			newReady = report.LocalState == viewpb.QueryViewState_QueryViewStateReady
		}
	}
	f.expectReport(qviews.QueryViewStateReady)
	f.reports = f.push(qviews.QueryViewStateUp)
	delta := f.waitPublishedUp(sub)
	third(viewpb.QueryViewState_QueryViewStateUp)
	checkPlan := func(want qviews.QueryViewKey) {
		t.Helper()
		lease, err := reader.handler.AcquireUpViewAtSchema(f.ctx, f.key.ShardID, old.Meta.SchemaVersion)
		require.NoError(t, err)
		defer lease.Release()
		require.Equal(t, want.QueryViewVersion, lease.Version)
		require.Nil(t, lease.Mirror)
	}
	checkPlan(f.v1)
	f.expectPending()
	require.NoError(t, reader.apply(f.ctx, delta, false))
	for {
		report, err := reader.next(f.ctx)
		require.NoError(t, err)
		sub.Report(report)
		if report.LocalState == viewpb.QueryViewState_QueryViewStateUp {
			break
		}
	}
	f.expectReport(qviews.QueryViewStateUp)
	for range 3 {
		checkPlan(f.key)
	}
}

func TestWriterUpReportBudget(t *testing.T) {
	timeout := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
	defer timeout.SwapTempValue(timeout.SwapTempValue("1s"))
	for _, outcome := range []string{"ack", "removed", "timeout"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				p := replica.NewPublisher(nil)
				defer p.Close()
				p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
				catalog := streamingnode.NewCataLog(nil)
				defer mockey.Mock(mockey.GetMethod(catalog, "CommitReplicaQueryView")).Return(nil).Build().UnPatch()
				res := newQueryShutdownTestResMgr(nil)
				views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, res, nil)
				defer views.CloseForHandoff()
				local := &roWALAdaptorImpl{readViews: views, follower: newFollower("p", views, nil)}
				h := newWriterViewControl(ctx, local, p, nil, catalog)
				defer h.Stop()
				view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
				f := &replicaPreparationTest{t: t, ctx: ctx, control: h, template: view, key: viewKey(view)}
				report := f.subscribe(2)
				start := time.Now()
				f.reports = f.push(qviews.QueryViewStateUp)
				load, ok := res.getAcquired(f.key)
				require.True(t, ok)
				load.OnReady()
				synctest.Wait()
				time.Sleep(600 * time.Millisecond)
				report(viewpb.QueryViewState_QueryViewStateReady)
				synctest.Wait()
				require.True(t, h.up[f.key])
				require.Empty(t, f.reports)
				want := 600 * time.Millisecond
				switch outcome {
				case "ack":
					report(viewpb.QueryViewState_QueryViewStateUp)
				case "removed":
					p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Revision: 2}, true)
				case "timeout":
					want = time.Second
				}
				f.expectReport(qviews.QueryViewStateUp)
				require.Equal(t, want, time.Since(start))
			})
		})
	}
}

func TestReplicaSyncTimeoutAdvancesWriter(t *testing.T) {
	for _, timeout := range []string{"30ms", "0", "-1s"} {
		t.Run(timeout, func(t *testing.T) {
			cfg := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
			defer cfg.SwapTempValue(cfg.SwapTempValue(timeout))
			nonEqCfg := &paramtable.Get().QueryViewCfg.NonEquivalentReplicaSyncTimeout
			defer nonEqCfg.SwapTempValue(nonEqCfg.SwapTempValue(timeout))
			f := newReplicaPreparationTest(t)
			// One member never connects. The other's report disappears on disconnect.
			sub, _, err := f.control.publisher.Subscribe(2)
			require.NoError(t, err)
			sub.ReportFloor(100)
			sub.Close()
			f.local.OnReady()
			f.expectReport(qviews.QueryViewStateReady)
			f.checkDurableViews(f.v1)
			f.reports = f.push(qviews.QueryViewStateUp)
			f.expectReport(qviews.QueryViewStateUp)
			f.checkDurableViews(f.v1, f.key)
			f.reports = f.push(qviews.QueryViewStateDown)
			f.expectReport(qviews.QueryViewStateDown)
			f.checkDurableViews(f.v1)
			revision, floor := f.control.publisher.CleanupFloor(100)
			require.Zero(t, revision)
			require.Zero(t, floor)
		})
	}
}

func TestReplicaSyncDeadlineSurvivesCommitRetry(t *testing.T) {
	timeout := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
	defer timeout.SwapTempValue(timeout.SwapTempValue("1s"))
	synctest.Test(t, func(t *testing.T) {
		p := replica.NewPublisher(nil)
		defer p.Close()
		p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
		catalog := streamingnode.NewCataLog(nil)
		h := newWriterViewControl(t.Context(), nil, p, nil, catalog)
		defer h.Stop()
		calls := 0
		defer mockey.Mock(mockey.GetMethod(catalog, "CommitReplicaQueryView")).To(func(context.Context, *streamingpb.WALReplicaTopology, *viewpb.QueryViewOfShard) error {
			calls++
			if calls == 1 {
				return context.DeadlineExceeded
			}
			return nil
		}).Build().UnPatch()
		view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
		start := time.Now()
		require.True(t, h.confirm(t.Context(), viewKey(view), viewpb.QueryViewState_QueryViewStateReady, replicaSyncDeadline(), view))
		require.Equal(t, 2, calls)
		require.Equal(t, time.Second+100*time.Millisecond, time.Since(start))
	})
}

func TestWriterUpReportBudgetStartsAfterLocalPreparation(t *testing.T) {
	timeout := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
	defer timeout.SwapTempValue(timeout.SwapTempValue("1s"))
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		p := replica.NewPublisher(nil)
		defer p.Close()
		p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
		catalog := streamingnode.NewCataLog(nil)
		defer mockey.Mock(mockey.GetMethod(catalog, "CommitReplicaQueryView")).Return(nil).Build().UnPatch()
		res := newQueryShutdownTestResMgr(nil)
		views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, res, nil)
		defer views.CloseForHandoff()
		local := &roWALAdaptorImpl{readViews: views, follower: newFollower("p", views, nil)}
		h := newWriterViewControl(ctx, local, p, nil, catalog)
		defer h.Stop()
		view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
		f := &replicaPreparationTest{t: t, ctx: ctx, control: h, template: view, key: viewKey(view)}
		report := f.subscribe(2)
		f.reports = f.push(qviews.QueryViewStateUp)
		load, ok := res.getAcquired(f.key)
		require.True(t, ok)

		// Local preparation exceeds ReplicaSyncTimeout; RO must still get a full budget afterward.
		time.Sleep(1500 * time.Millisecond)
		readyAt := time.Now()
		load.OnReady()
		synctest.Wait()
		require.False(t, h.up[f.key])

		time.Sleep(600 * time.Millisecond)
		report(viewpb.QueryViewState_QueryViewStateReady)
		synctest.Wait()
		require.True(t, h.up[f.key])
		require.Empty(t, f.reports)

		time.Sleep(200 * time.Millisecond)
		report(viewpb.QueryViewState_QueryViewStateUp)
		f.expectReport(qviews.QueryViewStateUp)
		require.Equal(t, 800*time.Millisecond, time.Since(readyAt))
	})
}

func TestWriterNonEquivalentReplicaSyncTimeout(t *testing.T) {
	eqCfg := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
	defer eqCfg.SwapTempValue(eqCfg.SwapTempValue("1s"))
	nonEqCfg := &paramtable.Get().QueryViewCfg.NonEquivalentReplicaSyncTimeout
	defer nonEqCfg.SwapTempValue(nonEqCfg.SwapTempValue("4s"))

	cases := []struct {
		name      string
		configure func(*viewpb.QueryViewMeta)
		want      time.Duration
	}{
		{
			name: "equivalent_flush",
			configure: func(meta *viewpb.QueryViewMeta) {
				meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 1}
			},
			want: time.Second,
		},
		{
			name: "non_equivalent_truncate",
			configure: func(meta *viewpb.QueryViewMeta) {
				meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 2}
			},
			want: 4 * time.Second,
		},
		{
			name: "non_equivalent_schema",
			configure: func(meta *viewpb.QueryViewMeta) {
				meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 1}
				meta.SchemaVersion = 2
			},
			want: 4 * time.Second,
		},
		{
			name: "non_equivalent_load_info",
			configure: func(meta *viewpb.QueryViewMeta) {
				meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 1}
				meta.LoadInfoVersion = 2
			},
			want: 4 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				p := replica.NewPublisher(nil)
				defer p.Close()
				p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
				catalog := streamingnode.NewCataLog(nil)
				defer mockey.Mock(mockey.GetMethod(catalog, "CommitReplicaQueryView")).Return(nil).Build().UnPatch()
				res := newQueryShutdownTestResMgr(nil)

				// Seed an existing Up V1 on this shard.
				v1 := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
				views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, res, []*viewpb.QueryViewOfShard{v1})
				defer views.CloseForHandoff()
				v1Acq, ok := res.getAcquired(viewKey(v1))
				require.True(t, ok)
				v1Acq.OnReady()
				synctest.Wait()

				local := &roWALAdaptorImpl{readViews: views, follower: newFollower("p", views, []*viewpb.QueryViewOfShard{v1})}
				h := newWriterViewControl(ctx, local, p, []*viewpb.QueryViewOfShard{v1}, catalog)
				defer h.Stop()

				v2 := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStatePreparing)
				v2.Meta.Version.QueryVersion = 2
				v2.Meta.Version.DataVersion.StreamingVersion = 2
				tc.configure(v2.Meta)
				f := &replicaPreparationTest{t: t, ctx: ctx, control: h, template: v2, key: viewKey(v2)}
				f.subscribe(2)

				// Preparing wait honors equivalent vs non-equivalent timeout.
				f.reports = f.push(qviews.QueryViewStatePreparing)
				load, ok := res.getAcquired(f.key)
				require.True(t, ok)
				prepStart := time.Now()
				load.OnReady()
				f.expectReport(qviews.QueryViewStateReady)
				require.Equal(t, tc.want, time.Since(prepStart))

				// Up wait also honors equivalent vs non-equivalent timeout.
				upStart := time.Now()
				f.reports = f.push(qviews.QueryViewStateUp)
				f.expectReport(qviews.QueryViewStateUp)
				require.Equal(t, tc.want, time.Since(upStart))
			})
		})
	}
}

func TestWarmPromotionFencesCommittedNonEquivalentView(t *testing.T) {
	eqCfg := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
	defer eqCfg.SwapTempValue(eqCfg.SwapTempValue("20ms"))
	nonEqCfg := &paramtable.Get().QueryViewCfg.NonEquivalentReplicaSyncTimeout
	defer nonEqCfg.SwapTempValue(nonEqCfg.SwapTempValue("20ms"))

	for _, tc := range []struct {
		name     string
		minDV    int64
		failV2   bool
		allowOld bool
	}{
		{name: "truncate_waits_for_v2", minDV: 2, failV2: false, allowOld: false},
		{name: "truncate_unrecoverable_fences_v1", minDV: 2, failV2: true, allowOld: false},
		{name: "flush_keeps_serving_v1", minDV: 1, failV2: false, allowOld: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReplicaPreparationTest(t)
			f.template.Meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: tc.minDV}

			// Start an RO that has V1 Up but lags behind on V2.
			roRes := newQueryShutdownTestResMgr(nil)
			roViews := snview.RecoverPChannelSNQueryViewHandler(f.ctx, "p", nil, roRes, nil)
			defer roViews.CloseForHandoff()
			roFollower := newFollower("p", roViews, nil)

			v1Proto := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
			require.NoError(t, roFollower.apply(f.ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{v1Proto}}, true))
			roV1Acq, ok := roRes.getAcquired(f.v1)
			require.True(t, ok)
			roV1Acq.OnReady()
			for {
				rep, err := roFollower.next(f.ctx)
				require.NoError(t, err)
				if rep.LocalState == viewpb.QueryViewState_QueryViewStateUp {
					break
				}
				require.Equal(t, viewpb.QueryViewState_QueryViewStateReady, rep.LocalState)
			}

			// Old RW times out waiting for the lagging RO and commits V2 Up to etcd while V1 is still durable.
			sub, _, err := f.control.publisher.Subscribe(2)
			require.NoError(t, err)
			sub.Close()
			f.local.OnReady()
			f.expectReport(qviews.QueryViewStateReady)
			f.reports = f.push(qviews.QueryViewStateUp)
			f.expectReport(qviews.QueryViewStateUp)
			f.checkDurableViews(f.v1, f.key)

			// Warm-promote the lagging RO before V1 is retired from etcd.
			durable, err := f.catalog.ListQueryViews(f.ctx, "p")
			require.NoError(t, err)
			promotedReadSide := &roWALAdaptorImpl{readViews: roViews, follower: roFollower}
			promotedPub := replica.NewPublisher(nil)
			defer promotedPub.Close()
			promotedCtrl := newWriterViewControl(f.ctx, promotedReadSide, promotedPub, durable, f.catalog)
			defer promotedCtrl.Stop()
			promotedCtrl.seed("p", durable)

			roV2Acq, ok := roRes.getAcquired(f.key)
			require.True(t, ok)

			schema := v1Proto.Meta.GetSchemaVersion()
			planCh := make(chan struct {
				lease *snview.QueryViewLease
				err   error
			}, 1)
			go func() {
				lease, err := roViews.AcquireUpViewForPlanning(f.ctx, time.Now().Add(20*time.Millisecond), time.Time{}, f.v1.ShardID, &schema, snview.PlanningOptions{WaitForReady: true})
				planCh <- struct {
					lease *snview.QueryViewLease
					err   error
				}{lease: lease, err: err}
			}()

			if tc.allowOld {
				res := <-planCh
				require.NoError(t, res.err)
				require.Equal(t, f.v1.QueryViewVersion, res.lease.Version)
				res.lease.Release()
				return
			}

			// Strong planning on the promoted RW must not return retired V1.
			select {
			case res := <-planCh:
				t.Fatalf("unexpected early plan result: lease=%v err=%v", res.lease, res.err)
			case <-time.After(60 * time.Millisecond):
			}

			if tc.failV2 {
				roV2Acq.OnUnrecoverable()
				res := <-planCh
				require.Nil(t, res.lease)
				require.Error(t, res.err)
				return
			}

			roV2Acq.OnReady()
			res := <-planCh
			require.NoError(t, res.err)
			require.Equal(t, f.key.QueryViewVersion, res.lease.Version)
			res.lease.Release()
		})
	}
}

func TestWriterRetireUpPreemptsROServingLease(t *testing.T) {
	leaseCfg := &paramtable.Get().QueryViewCfg.LeaseDuration
	defer leaseCfg.SwapTempValue(leaseCfg.SwapTempValue("30s"))
	syncCfg := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
	defer syncCfg.SwapTempValue(syncCfg.SwapTempValue("10s"))

	f := newReplicaPreparationTest(t)
	f.key = f.v1
	f.template = newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
	f.control.publisher.PublishView(f.template, viewpb.QueryViewState_QueryViewStateUp)

	roRes := newQueryShutdownTestResMgr(nil)
	roViews := snview.RecoverPChannelSNQueryViewHandler(f.ctx, "p", nil, roRes, nil)
	defer roViews.CloseForHandoff()
	roFollower := newFollower("p", roViews, nil)
	sub, snapshot, err := f.control.publisher.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	require.NoError(t, roFollower.apply(f.ctx, snapshot, true))
	roAcq, ok := roRes.getAcquired(f.v1)
	require.True(t, ok)
	roAcq.OnReady()
	for {
		rep, err := roFollower.next(f.ctx)
		require.NoError(t, err)
		sub.Report(rep)
		if qviews.FromProtoQueryViewVersion(rep.GetView().GetVersion()) == f.v1.QueryViewVersion && rep.LocalState == viewpb.QueryViewState_QueryViewStateUp {
			break
		}
	}

	// RO holds an active 30s serving lease when Coord sends Dropped directly (retireUp).
	report3 := f.subscribe(3)
	lease, err := roViews.AcquireUpView(f.ctx, f.v1.ShardID, f.v1.QueryViewVersion)
	require.NoError(t, err)

	f.template = newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateDropped)
	f.reports = f.push(qviews.QueryViewStateDropped)
	report3(viewpb.QueryViewState_QueryViewStateDown)

	delta, err := sub.Next(f.ctx)
	require.NoError(t, err)
	require.Len(t, delta.QueryViews, 1)
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, delta.QueryViews[0].GetMeta().GetState())
	require.True(t, delta.QueryViews[0].GetMeta().GetControl().GetPreemptServingLease())
	require.NoError(t, roFollower.apply(f.ctx, delta, false))

	// New RO queries must be rejected immediately rather than renewing the 30s lease.
	_, err = roViews.AcquireUpView(f.ctx, f.v1.ShardID, f.v1.QueryViewVersion)
	require.Error(t, err)

	// Releasing the active call drains RO -> Down -> RW confirms Dropped well below ReplicaSyncTimeout.
	start := time.Now()
	lease.Release()
	for {
		rep, err := roFollower.next(f.ctx)
		require.NoError(t, err)
		sub.Report(rep)
		if qviews.FromProtoQueryViewVersion(rep.GetView().GetVersion()) == f.v1.QueryViewVersion && rep.LocalState == viewpb.QueryViewState_QueryViewStateDown {
			break
		}
	}
	f.expectReport(qviews.QueryViewStateDropped)
	require.Less(t, time.Since(start), 2*time.Second)
	durable, err := f.catalog.ListQueryViews(f.ctx, "p")
	require.NoError(t, err)
	require.Empty(t, durable)
}

func TestROFencesNonEquivalentCommittedUpWhilePreparing(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	for _, tc := range []struct {
		name     string
		minDV    int64
		allowOld bool
	}{
		{name: "truncate_fences_v1", minDV: 2, allowOld: false},
		{name: "flush_allows_v1", minDV: 1, allowOld: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			roRes := newQueryShutdownTestResMgr(nil)
			roViews := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, roRes, nil)
			defer roViews.CloseForHandoff()
			roFollower := newFollower("p", roViews, nil)

			v1 := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
			v1Key := viewKey(v1)
			require.NoError(t, roFollower.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{v1}}, true))
			acq1, ok := roRes.getAcquired(v1Key)
			require.True(t, ok)
			acq1.OnReady()
			for {
				rep, err := roFollower.next(ctx)
				require.NoError(t, err)
				if rep.LocalState == viewpb.QueryViewState_QueryViewStateUp {
					break
				}
			}

			// RO receives committed V2 Up (after RW timed out waiting) while V2 is still loading.
			v2 := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
			v2.Meta.Version.QueryVersion = 2
			v2.Meta.Version.DataVersion.StreamingVersion = 2
			v2.Meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: tc.minDV}
			v2Key := viewKey(v2)
			require.NoError(t, roFollower.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{v2}}, false))
			acq2, ok := roRes.getAcquired(v2Key)
			require.True(t, ok)

			schema := v1.Meta.GetSchemaVersion()
			if tc.allowOld {
				lease, err := roViews.AcquireUpViewForPlanning(ctx, time.Now().Add(20*time.Millisecond), time.Now().Add(20*time.Millisecond), v1Key.ShardID, &schema, snview.PlanningOptions{WaitForReady: true})
				require.NoError(t, err)
				require.Equal(t, v1Key.QueryViewVersion, lease.Version)
				lease.Release()
				return
			}

			// Non-equivalent V2 Up fences V1 immediately on RO even before V2 finishes loading.
			_, err := roViews.AcquireUpViewForPlanning(ctx, time.Now().Add(30*time.Millisecond), time.Now().Add(30*time.Millisecond), v1Key.ShardID, &schema, snview.PlanningOptions{WaitForReady: true})
			require.ErrorIs(t, err, context.DeadlineExceeded)

			planCh := make(chan *snview.QueryViewLease, 1)
			go func() {
				lease, err := roViews.AcquireUpViewForPlanning(ctx, time.Now().Add(time.Second), time.Now().Add(time.Second), v1Key.ShardID, &schema, snview.PlanningOptions{WaitForReady: true})
				require.NoError(t, err)
				planCh <- lease
			}()
			acq2.OnReady()
			lease := <-planCh
			require.Equal(t, v2Key.QueryViewVersion, lease.Version)
			lease.Release()
		})
	}
}

func TestWriterReplayedPreparingKeepsCommittedUpPublished(t *testing.T) {
	eqCfg := &paramtable.Get().QueryViewCfg.ReplicaSyncTimeout
	defer eqCfg.SwapTempValue(eqCfg.SwapTempValue("1s"))
	nonEqCfg := &paramtable.Get().QueryViewCfg.NonEquivalentReplicaSyncTimeout
	defer nonEqCfg.SwapTempValue(nonEqCfg.SwapTempValue("1s"))

	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		p := replica.NewPublisher(nil)
		defer p.Close()
		p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
		catalog := streamingnode.NewCataLog(nil)
		commits := 0
		defer mockey.Mock(mockey.GetMethod(catalog, "CommitReplicaQueryView")).To(func(context.Context, *streamingpb.WALReplicaTopology, *viewpb.QueryViewOfShard) error {
			commits++
			return nil
		}).Build().UnPatch()
		res := newQueryShutdownTestResMgr(nil)
		views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, res, nil)
		defer views.CloseForHandoff()
		local := &roWALAdaptorImpl{readViews: views, follower: newFollower("p", views, nil)}
		h := newWriterViewControl(ctx, local, p, nil, catalog)
		defer h.Stop()

		view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
		f := &replicaPreparationTest{t: t, ctx: ctx, control: h, template: view, key: viewKey(view)}
		report := f.subscribe(2)
		f.reports = f.push(qviews.QueryViewStateUp)
		load, ok := res.getAcquired(f.key)
		require.True(t, ok)
		load.OnReady()
		synctest.Wait()
		report(viewpb.QueryViewState_QueryViewStateReady)
		synctest.Wait()
		require.True(t, h.up[f.key])
		require.Equal(t, 1, commits)

		// Coord restarts from persisted Preparing while RW is still waiting for RO Up.
		f.reports = f.push(qviews.QueryViewStatePreparing)
		synctest.Wait()
		require.Empty(t, f.reports)

		// Publisher must remain at Up for lagging/reconnecting ROs, never downgraded to Preparing.
		sub, snap, err := p.Subscribe(2)
		require.NoError(t, err)
		defer sub.Close()
		require.Len(t, snap.QueryViews, 1)
		require.Equal(t, viewpb.QueryViewState_QueryViewStateUp, snap.QueryViews[0].GetMeta().GetState())

		// Reporting Up unblocks the replayed Preparing fast-forward without a second catalog commit.
		sub.Report(&streamingpb.WALQueryViewReport{
			View:       &viewpb.QueryViewKey{Shard: f.key.ShardID.IntoProto(), Version: f.key.QueryViewVersion.IntoProto()},
			LocalState: viewpb.QueryViewState_QueryViewStateUp,
		})
		f.expectReport(qviews.QueryViewStateUp)
		require.Equal(t, 1, commits)
	})
}

// Exercise the real publisher and local handler with manually completed
// resource releases. synctest.Wait separates commands from their continuations.
func newSeedControl(t *testing.T, recovered, durable []*viewpb.QueryViewOfShard) (*writerViewControl, *queryShutdownTestResMgr, <-chan snview.ReleaseResource, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	res := newQueryShutdownTestResMgr(nil)
	views := snview.RecoverPChannelSNQueryViewHandler(t.Context(), "p", nil, res, recovered)
	t.Cleanup(views.CloseForHandoff)
	releases := holdReplicaRelease(t)
	local := &roWALAdaptorImpl{readViews: views, follower: newFollower("p", views, recovered)}
	p := replica.NewPublisher(nil)
	t.Cleanup(p.Close)
	p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1}, true)
	catalog := streamingnode.NewCataLog(nil)
	var deletes, downs atomic.Int32
	commit := mockey.Mock(mockey.GetMethod(catalog, "CommitReplicaQueryView")).To(func(_ context.Context, _ *streamingpb.WALReplicaTopology, v *viewpb.QueryViewOfShard) error {
		if v.Meta.State != viewpb.QueryViewState_QueryViewStateUp {
			deletes.Add(1)
		}
		return nil
	}).Build()
	t.Cleanup(func() { commit.UnPatch() })
	var publish func(*replica.Publisher, *viewpb.QueryViewOfShard, viewpb.QueryViewState)
	patch := mockey.Mock((*replica.Publisher).PublishView).Origin(&publish).To(func(p *replica.Publisher, v *viewpb.QueryViewOfShard, state viewpb.QueryViewState) {
		if state == viewpb.QueryViewState_QueryViewStateDown {
			downs.Add(1)
		}
		publish(p, v, state)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	h := newWriterViewControl(t.Context(), local, p, durable, catalog)
	t.Cleanup(h.Stop)
	return h, res, releases, &deletes, &downs
}

func TestSeedRebuildRetiringInstance(t *testing.T) {
	for _, scenario := range []string{"down", "dropping", "pendingDown", "coordDown", "coordDropped", "replayUp"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				old := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
				view := proto.CloneOf(old)
				view.Meta.Version.DataVersion.StreamingVersion++
				view.Meta.MinimumHandoffDataVersion = proto.CloneOf(view.Meta.Version.DataVersion)
				key := viewKey(view)
				durable := []*viewpb.QueryViewOfShard{old, view}
				h, res, releases, deletes, downs := newSeedControl(t, durable, durable)
				views := h.readSide.readViews
				for _, v := range durable {
					load, ok := res.getAcquired(viewKey(v))
					require.True(t, ok)
					load.OnReady()
				}
				var active *snview.QueryViewLease
				if scenario == "pendingDown" {
					var err error
					active, err = views.AcquireUpView(ctx, key.ShardID, key.QueryViewVersion)
					require.NoError(t, err)
				}
				retire := proto.CloneOf(view)
				retire.Meta.State = viewpb.QueryViewState_QueryViewStateDown
				if scenario == "dropping" {
					retire.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
				}
				views.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(retire)}})
				h.seed("p", durable)
				synctest.Wait()
				checkFence := func() {
					t.Helper()
					lease, err := views.AcquireUpViewForPlanning(ctx, time.Time{}, time.Now(), key.ShardID, nil, snview.PlanningOptions{})
					require.Nil(t, lease)
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Zero(t, deletes.Load())
					require.Zero(t, downs.Load())
				}
				checkFence()
				if active != nil {
					require.Empty(t, releases)
					active.Release()
				}
				require.Len(t, releases, 1)
				drop := <-releases
				require.Equal(t, key, drop.Key)
				f := &replicaPreparationTest{t: t, ctx: ctx, control: h, template: view, key: key}
				if scenario == "replayUp" {
					f.reports = f.push(qviews.QueryViewStateUp)
				}
				if scenario == "coordDropped" {
					f.reports = f.push(qviews.QueryViewStateDropped)
				}
				drop.OnDropped()
				synctest.Wait()
				if scenario == "coordDropped" {
					f.expectReport(qviews.QueryViewStateDropped)
					require.EqualValues(t, 1, deletes.Load())
					require.Empty(t, h.operations)
					return
				}
				checkFence()
				fresh, ok := res.getAcquired(key)
				require.True(t, ok)
				if scenario == "coordDown" {
					f.reports = f.push(qviews.QueryViewStateDown)
					synctest.Wait()
					f.expectReport(qviews.QueryViewStateDown)
					fresh.OnReady()
					synctest.Wait()
					require.EqualValues(t, 1, deletes.Load())
					require.Empty(t, h.operations)
					lease, err := views.AcquireLatestUpView(ctx, key.ShardID)
					require.NoError(t, err)
					require.Equal(t, viewKey(old).QueryViewVersion, lease.Version)
					lease.Release()
					return
				}
				fresh.OnReady()
				synctest.Wait()
				if scenario == "replayUp" {
					f.expectReport(qviews.QueryViewStateUp)
				}
				require.Empty(t, h.operations)
				require.True(t, h.up[key])
				require.Zero(t, deletes.Load())
				require.Zero(t, downs.Load())
				lease, err := views.AcquireLatestUpView(ctx, key.ShardID)
				require.NoError(t, err)
				require.Equal(t, key.QueryViewVersion, lease.Version)
				lease.Release()
			})
		})
	}
}

func TestSeedOrphanRejectsConflictingReplay(t *testing.T) {
	for _, command := range []qviews.QueryViewState{qviews.QueryViewStatePreparing, qviews.QueryViewStateUp} {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			h, res, releases, deletes, downs := newSeedControl(t, nil, nil)
			v := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStatePreparing)
			require.NoError(t, h.readSide.follower.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{v}}, true))
			h.seed("p", nil)
			require.Len(t, releases, 1)
			drop := <-releases
			f := &replicaPreparationTest{t: t, ctx: ctx, control: h, template: v, key: viewKey(v)}
			f.reports = f.push(command)
			require.Len(t, f.reports, 1)
			f.expectReport(qviews.QueryViewStateUnrecoverable)
			drop.OnDropped()
			// Replay immediately, even before the cleanup worker consumes Dropped.
			for range 2 {
				f.key = viewKey(v)
				f.reports = f.push(qviews.QueryViewStatePreparing)
				load, ok := res.getAcquired(f.key)
				require.True(t, ok)
				load.OnReady()
				synctest.Wait()
				f.expectReport(qviews.QueryViewStateReady)
				require.False(t, h.readSide.readViews.IsReleasing(f.key))
				require.Empty(t, h.authoritativeRetired)
				require.Empty(t, h.up)
				v.Meta.Version.QueryVersion++
			}
			require.Zero(t, deletes.Load())
			require.Zero(t, downs.Load())
		})
	}
}

// An orphan release can outlive the writer that started it. The next writer must
// reject a replay until the release is done.
func TestOrphanReleaseRejectsReplayToNextWriter(t *testing.T) {
	for _, command := range []qviews.QueryViewState{qviews.QueryViewStatePreparing, qviews.QueryViewStateUp} {
		t.Run(command.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				first, res, releases, deletes, downs := newSeedControl(t, nil, nil)
				v := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStatePreparing)
				require.NoError(t, first.readSide.follower.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{v}}, true))
				first.seed("p", nil)
				require.Len(t, releases, 1)
				finishRelease := sync.OnceFunc((<-releases).OnDropped)
				t.Cleanup(finishRelease)
				first.Stop()

				second := newWriterViewControl(ctx, first.readSide, first.publisher, nil, first.catalog)
				t.Cleanup(second.Stop)
				second.seed("p", nil)
				f := &replicaPreparationTest{t: t, ctx: ctx, control: second, template: v, key: viewKey(v)}
				f.reports = f.push(command)
				require.Len(t, f.reports, 1)
				f.expectReport(qviews.QueryViewStateUnrecoverable)
				require.Empty(t, releases)

				finishRelease()
				f.reports = f.push(qviews.QueryViewStatePreparing)
				load, ok := res.getAcquired(f.key)
				require.True(t, ok)
				load.OnReady()
				synctest.Wait()
				f.expectReport(qviews.QueryViewStateReady)
				require.Zero(t, deletes.Load())
				require.Zero(t, downs.Load())
			})
		})
	}
}

func TestSeedRecoveryFailureRetainsDurableUp(t *testing.T) {
	for _, failFirst := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			v := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
			durable := []*viewpb.QueryViewOfShard{v}
			h, res, _, deletes, downs := newSeedControl(t, durable, durable)
			load, ok := res.getAcquired(viewKey(v))
			require.True(t, ok)
			if failFirst {
				load.OnUnrecoverable()
			}
			h.seed("p", durable)
			if !failFirst {
				load.OnUnrecoverable()
			}
			synctest.Wait()
			require.Empty(t, h.operations)
			require.True(t, h.up[viewKey(v)])
			require.Zero(t, deletes.Load())
			require.Zero(t, downs.Load())
		})
	}
}

func TestWriterRetiredReplayWaitsForActiveLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
		durable := []*viewpb.QueryViewOfShard{v}
		h, res, releases, deletes, _ := newSeedControl(t, durable, durable)
		f := &replicaPreparationTest{t: t, ctx: t.Context(), control: h, template: v, key: viewKey(v)}
		load, ok := res.getAcquired(f.key)
		require.True(t, ok)
		load.OnReady()
		active, err := h.readSide.readViews.AcquireLatestUpView(t.Context(), f.key.ShardID)
		require.NoError(t, err)
		v.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
		obsolete := f.push(qviews.QueryViewStateDown)
		v.Meta.Control = nil
		f.reports = f.push(qviews.QueryViewStateUp)
		synctest.Wait()
		require.Empty(t, obsolete)
		require.Empty(t, f.reports)
		require.Zero(t, deletes.Load())
		require.Empty(t, releases)
		active.Release()
		synctest.Wait()
		f.expectReport(qviews.QueryViewStateDown)
		require.EqualValues(t, 1, deletes.Load())
		f.reports = f.push(qviews.QueryViewStateDropped)
		(<-releases).OnDropped()
		synctest.Wait()
		f.expectReport(qviews.QueryViewStateDropped)
		require.Empty(t, h.authoritativeRetired)
		require.EqualValues(t, 1, deletes.Load())
	})
}

func TestSeedClearsStaleReaderFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, releases, deletes, _ := newSeedControl(t, nil, nil)
		view := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
		require.NoError(t, h.readSide.follower.apply(t.Context(), &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{view}}, true))
		h.seed("p", nil)
		(<-releases).OnDropped()
		synctest.Wait()
		require.False(t, h.readSide.readViews.IsReleasing(viewKey(view)))
		require.Zero(t, deletes.Load())
		_, err := h.readSide.readViews.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Now(), viewKey(view).ShardID, nil, snview.PlanningOptions{})
		require.Error(t, err)
		require.NotErrorIs(t, err, context.DeadlineExceeded)
	})
}
