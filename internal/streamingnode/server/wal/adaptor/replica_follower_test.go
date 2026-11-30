package adaptor

import (
	"context"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
)

func TestReplicaFollowerConfirmsDownBeforeRelease(t *testing.T) {
	const (
		preparing = viewpb.QueryViewState_QueryViewStatePreparing
		ready     = viewpb.QueryViewState_QueryViewStateReady
		up        = viewpb.QueryViewState_QueryViewStateUp
		down      = viewpb.QueryViewState_QueryViewStateDown
		dropped   = viewpb.QueryViewState_QueryViewStateDropped
	)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	view := newQueryShutdownTestView("p_1v0", 10, preparing)
	key := viewKey(view)
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	snCatalog := streamingnode.NewCataLog(store)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(snCatalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)

	var releases atomic.Int32
	resources := newQueryShutdownTestResMgr(func(snview.ReleaseResource) { releases.Add(1) })
	readerViews := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, resources, nil)
	defer readerViews.CloseForHandoff()
	follower := newFollower("p", readerViews, nil)
	writer := replica.NewPublisher(nil)
	defer writer.Close()
	topology := &streamingpb.WALReplicaTopology{
		Pchannel: "p", Revision: 1, WriterReplicaId: 1, WriterTerm: 7,
		Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}},
	}
	require.NoError(t, streamingcoord.NewReplicaTopologyCatalog(store).Save(ctx, nil, topology))
	require.NoError(t, snCatalog.SaveRecoverySnapshot(ctx, "p", &metastore.WALRecoverySnapshot{
		ConsumeCheckpoint: &streamingpb.WALCheckpoint{Term: topology.WriterTerm},
	}))
	writer.SetMembers(topology, true)
	writer.PublishView(view, preparing)
	sub, snapshot, err := writer.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	require.NoError(t, follower.apply(ctx, snapshot, true))
	acquired, ok := resources.getAcquired(key)
	require.True(t, ok)
	acquired.OnReady()
	report, err := follower.next(ctx)
	require.NoError(t, err)
	require.Equal(t, ready, report.LocalState)
	sub.Report(report)
	require.NoError(t, writer.WaitReports(ctx, key, ready))

	// The subscription coalesces Up and Down while the follower is still Ready.
	durable := []*viewpb.QueryViewOfShard{newQueryShutdownTestView("p_1v0", 10, up)}
	require.NoError(t, snCatalog.SaveQueryViews(ctx, "p", durable))
	writer.PublishView(view, up)
	local := &roWALAdaptorImpl{readViews: snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, newQueryShutdownTestResMgr(nil), durable)}
	defer local.readViews.CloseForHandoff()
	local.follower = newFollower("p", local.readViews, durable)
	control := newWriterViewControl(ctx, local, writer, durable)
	defer control.Stop()
	view.Meta.State = down
	coordReport := make(chan qviews.QueryViewState, 1)
	control.ApplyViews([]handler.ApplyView{{
		View:     qviews.NewQueryViewAtWorkNodeFromProto(view),
		OnReport: func(v qviews.QueryViewAtWorkNode) { coordReport <- v.State() },
	}})
	delta, err := sub.Next(ctx)
	require.NoError(t, err)
	require.NoError(t, follower.apply(ctx, delta, false))
	report, err = follower.next(ctx)
	require.NoError(t, err)
	require.Equal(t, down, report.LocalState)
	persisted, err := snCatalog.ListQueryViews(ctx, "p")
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.Equal(t, up, persisted[0].GetMeta().GetState())
	select {
	case ack := <-coordReport:
		t.Fatalf("writer reported %s before receiving the reader's Down", ack)
	default:
	}
	sub.Report(report)
	select {
	case ack := <-coordReport:
		require.Equal(t, qviews.QueryViewStateDown, ack)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	persisted, err = snCatalog.ListQueryViews(ctx, "p")
	require.NoError(t, err)
	require.Empty(t, persisted)
	require.Zero(t, releases.Load())

	writer.PublishView(view, dropped)
	delta, err = sub.Next(ctx)
	require.NoError(t, err)
	require.NoError(t, follower.apply(ctx, delta, false))
	// A repeated Down report may precede the asynchronous release callback.
	for {
		report, err = follower.next(ctx)
		require.NoError(t, err)
		if report.LocalState == dropped {
			break
		}
		require.Equal(t, down, report.LocalState)
	}
	require.EqualValues(t, 1, releases.Load())
}

func TestReplicaFollowerRegistersOldestDataVersionAcrossShards(t *testing.T) {
	ctx := t.Context()
	var registrations []int64
	patch := mockey.Mock((*queryShutdownTestResMgr).Acquire).To(func(_ *queryShutdownTestResMgr, req snview.AcquireResource) {
		registrations = append(registrations, req.Key.QueryViewVersion.DataVersion.StreamingVersion)
	}).Build()
	defer patch.UnPatch()
	views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, newQueryShutdownTestResMgr(nil), nil)
	defer views.CloseForHandoff()
	reader := newFollower("p", views, nil)
	require.Error(t, reader.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{newQueryShutdownTestView("other_1v0", 1, viewpb.QueryViewState_QueryViewStatePreparing)}}, true))

	// Interleave data versions across two logical replicas. Applying a full
	// shard at a time cannot produce the required registration order.
	var state streamingpb.WALReplicaState
	for version := int64(4); version > 0; version-- {
		target := viewpb.QueryViewState_QueryViewStateUp
		if version == 4 {
			target = viewpb.QueryViewState_QueryViewStatePreparing
		}
		view := newQueryShutdownTestView("p_1v0", 10+version%2, target)
		view.Meta.Version.DataVersion.StreamingVersion = version
		state.QueryViews = append(state.QueryViews, view)
	}
	require.NoError(t, reader.apply(ctx, &state, true))
	require.Equal(t, []int64{1, 2, 3, 4}, registrations)
}

func TestReadReplicaRecoversWithoutCoordCatalog(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	catalog := streamingnode.NewCataLog(store)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog), resource.OptReplicaClient(client))
	t.Cleanup(resource.Resource().ReplicaClient().Close)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	channel := types.PChannelInfo{Name: t.Name(), AccessMode: types.AccessModeRO, WALReplicaID: 2}
	view := newQueryShutdownTestView(channel.Name+"_1v0", 1, viewpb.QueryViewState_QueryViewStateUp)
	require.NoError(t, catalog.SaveQueryViews(ctx, channel.Name, []*viewpb.QueryViewOfShard{view}))
	acquired := newQueryShutdownTestResMgr(nil)
	defer mockey.Mock((*vchannel.ReplicaQueries).Acquire).To(func(_ *vchannel.ReplicaQueries, req snview.AcquireResource) { acquired.Acquire(req) }).Build().UnPatch()

	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	opener := adaptImplsToOpener(backend, nil)
	defer opener.Close()
	raw, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	instance, err := opener.(*openerAdaptorImpl).openReadReplica(ctx, raw)
	require.NoError(t, err)
	defer instance.Close()
	ro := instance.(*roWALAdaptorImpl)
	ro.stopFollowing()
	_, ok := acquired.getAcquired(viewKey(view))
	require.True(t, ok)
	// A new writer has already retired the recovered Up. Its first complete
	// snapshot must retire that local reference without another catalog read.
	require.NoError(t, ro.follower.apply(ctx, &streamingpb.WALReplicaState{}, true))
	for {
		report, err := ro.follower.next(ctx)
		require.NoError(t, err)
		if report.LocalState == viewpb.QueryViewState_QueryViewStateDropped {
			break
		}
		require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, report.LocalState)
	}
	remaining, err := catalog.ListQueryViews(ctx, channel.Name)
	require.NoError(t, err)
	require.Len(t, remaining, 1)
}

func (f *replicaFollower) next(ctx context.Context) (*streamingpb.WALQueryViewReport, error) {
	buffer := replica.NewBuffer(0)
	defer buffer.Close()
	for {
		req, err := f.nextRequest(ctx, buffer)
		if report := req.GetViewReport(); report != nil || err != nil {
			return report, err
		}
	}
}

func TestReplicaWatchReportsPinnedFloorAndResendsOnReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newFollower("p", nil, nil)
	b := replica.NewBuffer(90)
	defer b.Close()
	pin, _, err := b.Pin(false)
	require.NoError(t, err)
	floor := func() uint64 {
		req, err := f.nextRequest(ctx, b)
		require.NoError(t, err)
		require.IsType(t, &streamingpb.WatchWALReplicaStateRequest_BufferFloor{}, req.Request)
		return req.GetBufferFloor()
	}
	require.EqualValues(t, 90, floor())
	b.Observe(nil, 130)
	b.Truncate(130)
	current, changed := b.Floor()
	require.EqualValues(t, 90, current)
	select {
	case <-changed:
		t.Fatal("active cursor still holds the suffix")
	default:
	}
	pin.Close()
	select {
	case <-changed:
	case <-ctx.Done():
		t.Fatal("missing floor notification")
	}
	require.EqualValues(t, 130, floor())
	// A full snapshot resets reports even with no new WAL observation.
	f.handler = snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, newQueryShutdownTestResMgr(nil), nil)
	defer f.handler.CloseForHandoff()
	require.NoError(t, f.apply(ctx, &streamingpb.WALReplicaState{}, true))
	require.EqualValues(t, 130, floor())
}

func TestColdReplicaWriterInitializesCleanupMembership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	catalog := streamingnode.NewCataLog(store)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog), resource.OptQueryViewCatalog(queryview.NewQueryViewCatalog(store, "coord")), resource.OptChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))), resource.OptReplicaClient(client))
	t.Cleanup(resource.Resource().ReplicaClient().Close)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	opener := adaptImplsToOpener(backend, nil)
	defer opener.Close()
	name := t.Name() + uuid.NewString()
	defer mockey.Mock((*openerAdaptorImpl).determineWALName).Return(message.WALNameTest, nil).Build().UnPatch()
	topology := streamingcoord.NewReplicaTopologyCatalog(store)
	rev := &streamingpb.WALReplicaTopology{Pchannel: name, Revision: 7, WriterTerm: 4, WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}}}
	require.NoError(t, topology.Save(ctx, nil, rev))
	channel := types.PChannelInfo{Name: name, Term: 4, AccessMode: types.AccessModeRW, WALReplicaID: 1}
	first, err := opener.Open(ctx, &wal.OpenOption{Channel: channel, DisableFlusher: true})
	require.NoError(t, err)
	writer := first.(*walAdaptorImpl)
	writer.ReplicaPublisher().SetMembers(rev, true)
	require.Eventually(t, func() bool {
		cp, err := catalog.GetConsumeCheckpoint(ctx, name)
		return err == nil && cp.GetTimeTick() > 0 && cp.Term == 4
	}, 5*time.Second, 10*time.Millisecond)
	first.Close()
	channel.Term++
	// On restart the read side begins at the durable checkpoint and the writer
	// claims its next term. GC waits for fresh membership confirmation.
	next, err := opener.Open(ctx, &wal.OpenOption{Channel: channel, DisableFlusher: true})
	require.NoError(t, err)
	defer next.Close()
	after, err := catalog.GetConsumeCheckpoint(ctx, name)
	require.NoError(t, err)
	require.EqualValues(t, 5, after.Term)
	actual, _ := next.(*walAdaptorImpl).ReplicaPublisher().CleanupFloor(after.TimeTick)
	require.Zero(t, actual)
}
