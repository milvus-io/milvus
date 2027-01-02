package adaptor

import (
	"context"
	"io"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	clientmanager "github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	snCatalog := claimTestWriter(t, streamingnode.NewCataLog(store), "p", 7)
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
	require.NoError(t, writer.WaitReports(ctx, key, ready, time.Now().Add(time.Second)))

	// The subscription coalesces Up and Down while the follower is still Ready.
	durable := []*viewpb.QueryViewOfShard{newQueryShutdownTestView("p_1v0", 10, up)}
	require.NoError(t, snCatalog.SaveQueryViews(ctx, "p", durable))
	writer.PublishView(view, up)
	local := &roWALAdaptorImpl{readViews: snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, newQueryShutdownTestResMgr(nil), durable)}
	defer local.readViews.CloseForHandoff()
	local.follower = newFollower("p", local.readViews, durable)
	control := newWriterViewControl(ctx, local, writer, durable, snCatalog)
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
	catalog = claimTestWriter(t, catalog, channel.Name, 1)
	view := newQueryShutdownTestView(channel.Name+"_1v0", 1, viewpb.QueryViewState_QueryViewStateUp)
	require.NoError(t, catalog.SaveQueryViews(ctx, channel.Name, []*viewpb.QueryViewOfShard{view}))
	acquired := newQueryShutdownTestResMgr(nil)
	defer mockey.Mock((*vchannel.ReplicaQueries).Acquire).To(func(_ *vchannel.ReplicaQueries, req snview.AcquireResource) { acquired.Acquire(req) }).Build().UnPatch()

	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	opener := adaptImplsToOpener(backend, nil)
	defer opener.Close()
	opt := &wal.OpenOption{Channel: channel}
	// A read-only backend can reject Open until the writer creates the log.
	// The checkpoint must decide whether cold activation is needed before any such call.
	openBackend := mockey.Mock(mockey.GetMethod(backend, "Open")).Return(nil, context.DeadlineExceeded).Build()
	defer openBackend.UnPatch()
	for _, magic := range []int64{0, utility.RecoveryMagicStreamingInitialized, 99, utility.RecoveryMagicRecoveryStorageV2} {
		if magic != 0 {
			cp := (&utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(0), Magic: magic}).IntoProto()
			require.NoError(t, catalog.SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp}))
		}
		_, err = opener.Open(ctx, opt)
		switch magic {
		case utility.RecoveryMagicRecoveryStorageV2:
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.False(t, errors.Is(err, wal.ErrReplicaCheckpointNotReady))
			require.Equal(t, 1, openBackend.Times())
		case 99:
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.False(t, errors.Is(err, wal.ErrReplicaCheckpointNotReady))
			require.Zero(t, openBackend.Times())
		default:
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.True(t, errors.Is(err, wal.ErrReplicaCheckpointNotReady))
			require.Zero(t, openBackend.Times())
		}
	}
	openBackend.UnPatch()
	instance, err := opener.Open(ctx, opt)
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
		return req.GetBufferFloor().GetTimeTick()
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

func TestSealHandoffDrainsInsertWaitingForSegment(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	opener, _, _ := coldReplicaTestOpener(t)
	opener.interceptorBuilders = []interceptors.InterceptorBuilder{redo.NewInterceptorBuilder()}
	defer mockey.Mock((*openerAdaptorImpl).determineWALName).Return(message.WALNameTest, nil).Build().UnPatch()
	channel := types.PChannelInfo{Name: t.Name() + uuid.NewString(), Term: 1, AccessMode: types.AccessModeRW, WALReplicaID: 1}
	instance, err := opener.Open(ctx, &wal.OpenOption{Channel: channel, DisableFlusher: true})
	require.NoError(t, err)
	w := instance.(*walAdaptorImpl)
	tick, err := w.PersistedTimeTick()
	require.NoError(t, err)
	require.GreaterOrEqual(t, tick, w.param.LastTimeTickMessage.TimeTick())
	waiting, ready := make(chan struct{}), make(chan struct{})
	// Keep the allocating worker from completing CreateSegment before Seal.
	defer close(ready)
	defer mockey.Mock(mockey.GetMethod(w.param.ShardManager, "WaitUntilGrowingSegmentReady")).To(func(shards.PartitionUniqueKey) (<-chan struct{}, error) {
		close(waiting)
		return ready, nil
	}).Build().UnPatch()
	insert := make(chan error, 1)
	go func() {
		_, err := w.Append(ctx, newPreparationTestInsert("pending-insert"))
		insert <- err
	}()
	waitFenceTestSignal(t, waiting)
	require.NoError(t, w.PrepareHandoff(ctx))
	require.NoError(t, w.SealHandoff(ctx))
	require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, status.AsStreamingError(waitFenceTestError(t, insert)).Code)
	create := message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CreateSegmentMessageHeader{}).WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable()
	_, err = w.Append(ctx, create)
	require.True(t, status.AsStreamingError(err).IsFenced())
	reader := w.Demote()
	defer reader.Close()
	require.True(t, reader.IsAvailable())
}

func TestColdReplicaWriterRecoversUpAfterBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	opener, _, _ := coldReplicaTestOpener(t)
	defer mockey.Mock((*openerAdaptorImpl).determineWALName).Return(message.WALNameTest, nil).Build().UnPatch()
	channel := types.PChannelInfo{Name: t.Name() + uuid.NewString(), Term: 2, AccessMode: types.AccessModeRW, WALReplicaID: 1}
	catalog := claimTestWriter(t, resource.Resource().StreamingNodeCatalog(), channel.Name, 1)
	vc := channel.Name + "_1v0"
	view := newQueryShutdownTestView(vc, 1, viewpb.QueryViewState_QueryViewStateUp)
	schema := mock_segcore.GenTestCollectionSchema("cold-replica", schemapb.DataType_Int64, false)
	view.Meta.SchemaVersion = schema.Version
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{
		VChannels: map[string]*streamingpb.VChannelMeta{vc: {
			Vchannel: vc, State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CheckpointTimeTick: 1,
			RecoveryVersion: utility.RecoveryMagicRecoveryStorageV2,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1, Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
				Schema: schema, CheckpointTimeTick: 1, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
			}}},
		}},
	}))
	require.NoError(t, catalog.SaveQueryViews(ctx, channel.Name, []*viewpb.QueryViewOfShard{view}))

	defer mockey.Mock(queryresource.NewFutureLoadInfoProvider).Return(nil).Build().UnPatch()
	views := mockey.Mock(mockey.GetMethod(catalog, "ListQueryViews")).Build()
	defer views.UnPatch()
	channels := mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Build()
	defer channels.UnPatch()
	segments := mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).Build()
	defer segments.UnPatch()
	snapshots := mockey.Mock(walsummary.ReadSnapshot).Build()
	defer snapshots.UnPatch()
	streams := mockey.Mock((*vchannel.PChannelRecoveryManager).SummaryStream).Build()
	defer streams.UnPatch()
	instance, err := opener.Open(ctx, &wal.OpenOption{Channel: channel, DisableFlusher: true})
	require.NoError(t, err)
	defer instance.Close()
	writer := instance.(*walAdaptorImpl)
	key := viewKey(view)
	lease, err := writer.readSide.readViews.AcquireUpView(ctx, key.ShardID, key.QueryViewVersion)
	require.NoError(t, err)
	lease.Release()
	require.Equal(t, 1, views.Times())
	require.Positive(t, streams.Times(), "the recovered view must capture from the bound writer")
	// Only writer metadata recovery reads these baselines. The Up view adds no reads.
	require.Equal(t, 1, channels.Times())
	require.Equal(t, 1, segments.Times())
	require.Equal(t, 1, snapshots.Times())
}

func TestColdReplicaWriterClosesUnboundReader(t *testing.T) {
	opener, _, _ := coldReplicaTestOpener(t)
	defer mockey.Mock((*openerAdaptorImpl).determineWALName).Return(message.WALNameTest, nil).Build().UnPatch()
	channel := types.PChannelInfo{Name: t.Name() + uuid.NewString(), Term: 1, AccessMode: types.AccessModeRW, WALReplicaID: 1}
	var reader *roWALAdaptorImpl
	catalog := resource.Resource().StreamingNodeCatalog()
	defer mockey.Mock(mockey.GetMethod(catalog, "ListQueryViews")).To(func(context.Context, string) ([]*viewpb.QueryViewOfShard, error) {
		opener.walInstances.Range(func(_ int64, instance wal.WAL) bool {
			reader = instance.(*roWALAdaptorImpl)
			return false
		})
		return nil, context.DeadlineExceeded
	}).Build().UnPatch()
	instance, err := opener.Open(t.Context(), &wal.OpenOption{Channel: channel, DisableFlusher: true})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, instance)
	require.NotNil(t, reader)
	require.NotNil(t, reader.readQueries)
	require.Nil(t, reader.readViews)
	require.Nil(t, reader.follower)
	require.ErrorIs(t, reader.availableCtx.Err(), context.Canceled, "reader close must not defer cancellation to the grace timer")
	require.Zero(t, opener.walInstances.Len())
}

func TestColdReplicaWriterInitializesCleanupMembership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	opener, _, store := coldReplicaTestOpener(t)
	catalog := resource.Resource().StreamingNodeCatalog()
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
	_, err = catalog.ClaimRecoveryWriter(ctx, name, 4)
	require.ErrorIs(t, err, metastore.ErrRecoveryWriterFenced)
	actual, _ := next.(*walAdaptorImpl).ReplicaPublisher().CleanupFloor(after.TimeTick)
	require.Zero(t, actual)
}

func TestColdReplicaRejectsUnfinishedLegacyAlterWALBeforeBackendOpen(t *testing.T) {
	opener, backend, _ := coldReplicaTestOpener(t)
	channel := types.PChannelInfo{Name: t.Name(), AccessMode: types.AccessModeRW, WALReplicaID: 1, Term: 2}
	catalog := claimTestWriter(t, resource.Resource().StreamingNodeCatalog(), channel.Name, 1)
	legacy := &streamingpb.WALCheckpoint{
		MessageId:     walimplstest.NewTestMessageID(10).IntoProto(),
		RecoveryMagic: utility.RecoveryMagicStreamingInitialized,
		AlterWalState: &streamingpb.AlterWALState{Stage: streamingpb.AlterWALStage_FLUSHING},
		Term:          1,
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(t.Context(), channel.Name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: legacy}))
	open := mockey.Mock(mockey.GetMethod(backend, "Open")).Return(nil, context.DeadlineExceeded).Build()
	defer open.UnPatch()
	_, err := opener.Open(t.Context(), &wal.OpenOption{Channel: channel})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	channel.AccessMode, channel.Term = types.AccessModeRO, 0
	_, err = opener.Open(t.Context(), &wal.OpenOption{Channel: channel})
	require.True(t, errors.Is(err, wal.ErrReplicaCheckpointNotReady))
	require.Zero(t, open.Times())
}

// The old global position can lie after the retained seek of an interrupted
// migration. Verify the writer actually consumes the boundary through its
// local replica cursor, using the ordinary writer Open path and WAL scanner.
func TestColdReplicaWriterReplaysLegacyBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	gate := &migrationCommitGate{started: make(chan struct{}), release: make(chan struct{})}
	opener, backend, _ := coldReplicaTestOpener(t, func(store kv.MetaKv) kv.MetaKv {
		gate.MetaKv = store
		return gate
	})
	interval := &paramtable.Get().StreamingCfg.WALRecoveryPersistInterval
	previous := interval.SwapTempValue("100ms")
	t.Cleanup(func() { interval.SwapTempValue(previous) })
	catalog := resource.Resource().StreamingNodeCatalog()
	channel := types.PChannelInfo{Name: t.Name() + uuid.NewString(), AccessMode: types.AccessModeRW, WALReplicaID: 1, Term: 1}
	raw, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
	require.NoError(t, err)
	// Start replay on a small unflushed Delete. No traffic after the startup
	// barrier can help the writer publish the first v2 checkpoint.
	base, err := sendFirstTimeTick(ctx, raw, nil)
	require.NoError(t, err)
	ts, err := resource.Resource().TSOAllocator().Allocate(ctx)
	require.NoError(t, err)
	deletion := message.NewDeleteMessageBuilderV1().WithVChannel(channel.Name + "_1v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete}, CollectionID: 1, PartitionID: 2,
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			Timestamps:  []uint64{ts},
		}).MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(base.MessageID())
	var id message.MessageID
	require.Eventually(t, func() bool {
		id, err = raw.Append(ctx, deletion)
		return err == nil
	}, time.Second, time.Millisecond)
	first := deletion.IntoImmutableMessage(id)
	last, err := sendFirstTimeTick(ctx, raw, id)
	require.NoError(t, err)
	raw.Close()
	legacy := (&utility.WALCheckpoint{MessageID: last.MessageID(), TimeTick: last.TimeTick(), Magic: utility.RecoveryMagicStreamingInitialized, Term: channel.Term}).IntoProto()
	legacy.AlterWalState = &streamingpb.AlterWALState{Stage: streamingpb.AlterWALStage_NONE}
	catalog = claimTestWriter(t, catalog, channel.Name, channel.Term)
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: legacy}))
	// The catalog crash test covers how a split write retains this input.
	anchor := (&utility.WALCheckpoint{MessageID: first.MessageID(), TimeTick: first.TimeTick()}).IntoProto()
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{LegacyReplayAnchor: anchor}))
	// Fail after the first migration FlushAll is durable but before its recovery barrier.
	channel.Term++
	failBarrier := mockey.Mock(sendFirstTimeTick).Return(nil, context.DeadlineExceeded).Build()
	_, err = opener.Open(ctx, &wal.OpenOption{Channel: channel})
	failBarrier.UnPatch()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	stored, err := catalog.GetConsumeCheckpoint(ctx, channel.Name)
	require.NoError(t, err)
	require.True(t, proto.Equal(legacy, stored))

	var sawBoundary atomic.Bool
	var barrierTick atomic.Uint64
	var flushes []message.ImmutableMessage
	var next func(*replica.RecoveryCursor, context.Context) ([]message.ImmutableMessage, error)
	defer mockey.Mock((*replica.RecoveryCursor).Next).Origin(&next).To(func(c *replica.RecoveryCursor, ctx context.Context) ([]message.ImmutableMessage, error) {
		msgs, err := next(c, ctx)
		for _, msg := range msgs {
			if msg.TimeTick() == first.TimeTick() && msg.MessageID().EQ(first.MessageID()) {
				sawBoundary.Store(true)
			}
			if msg.MessageType() == message.MessageTypeFlushAll {
				flushes = append(flushes, msg)
			}
			if msg.MessageType() == message.MessageTypeRecoveryBarrier && msg.TimeTick() > last.TimeTick() {
				barrierTick.Store(msg.TimeTick())
			}
		}
		return msgs, err
	}).Build().UnPatch()
	unblock := sync.OnceFunc(func() { close(gate.release) })
	channel.Term++
	opened := make(chan struct{})
	var writer wal.WAL
	var openErr error
	go func() {
		writer, openErr = opener.Open(ctx, &wal.OpenOption{Channel: channel})
		close(opened)
	}()
	defer func() {
		unblock()
		<-opened
		if writer != nil {
			writer.Close()
		}
	}()
	select {
	case <-gate.started:
	case <-opened:
		t.Fatalf("writer returned before checkpoint commit: %v", openErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.True(t, sawBoundary.Load())
	require.Len(t, flushes, 2)
	for _, flush := range flushes {
		require.True(t, flush.IsUnreplicable())
		require.Nil(t, flush.BroadcastHeader())
	}
	require.Greater(t, flushes[0].TimeTick(), last.TimeTick())
	require.Greater(t, flushes[1].TimeTick(), flushes[0].TimeTick())
	require.Greater(t, barrierTick.Load(), flushes[1].TimeTick())
	cp, err := catalog.GetConsumeCheckpoint(ctx, channel.Name)
	require.NoError(t, err)
	require.True(t, proto.Equal(legacy, cp))
	readTarget := channel
	readTarget.AccessMode, readTarget.Term, readTarget.WALReplicaID = types.AccessModeRO, 0, 2
	reader, err := opener.Open(ctx, &wal.OpenOption{Channel: readTarget})
	require.True(t, errors.Is(err, wal.ErrReplicaCheckpointNotReady))
	require.Nil(t, reader)
	select {
	case <-opened:
		t.Fatalf("writer admitted appends with v1 checkpoint: %v", openErr)
	default:
	}
	unblock()
	<-opened
	require.NoError(t, openErr)
	cp, err = catalog.GetConsumeCheckpoint(ctx, channel.Name)
	require.NoError(t, err)
	require.Equal(t, utility.RecoveryMagicRecoveryStorageV2, cp.GetRecoveryMagic())
	require.Positive(t, cp.GetTimeTick())
	require.Equal(t, channel.Term, cp.GetTerm())
	reader, err = opener.Open(ctx, &wal.OpenOption{Channel: readTarget})
	require.NoError(t, err)
	reader.Close()
}

// Pause the final atomic checkpoint write without stopping concurrent catalog reads.
type migrationCommitGate struct {
	kv.MetaKv
	started, release chan struct{}
}

func (g *migrationCommitGate) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
	if slices.ContainsFunc(removals, func(k string) bool { return strings.HasSuffix(k, "/legacy-replay-anchor") }) {
		close(g.started)
		select {
		case <-g.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return g.MetaKv.MultiSaveAndRemove(ctx, saves, removals, preds...)
}

func TestPromotedReplicaWriterRetainsReaderDrops(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	opener, _, _ := coldReplicaTestOpener(t)
	cfg := &paramtable.Get().StreamingCfg
	interval := cfg.WALRecoveryPersistInterval.SwapTempValue("100ms")
	threshold := cfg.WALRecoveryFlushMessageThreshold.SwapTempValue("1")
	t.Cleanup(func() {
		cfg.WALRecoveryPersistInterval.SwapTempValue(interval)
		cfg.WALRecoveryFlushMessageThreshold.SwapTempValue(threshold)
	})
	opener.interceptorBuilders = []interceptors.InterceptorBuilder{timetick.NewInterceptorBuilder()}
	defer mockey.Mock((*openerAdaptorImpl).determineWALName).Return(message.WALNameTest, nil).Build().UnPatch()
	channel := types.PChannelInfo{Name: t.Name() + uuid.NewString(), Term: 1, AccessMode: types.AccessModeRW, WALReplicaID: 1}
	first, err := opener.Open(ctx, &wal.OpenOption{Channel: channel})
	require.NoError(t, err)
	original := first.(*walAdaptorImpl)
	shard := qviews.ShardID{VChannel: channel.Name + "_1v0", ReplicaID: 1}
	original.queryViewHandler.RecordShardAccess(shard)
	require.NoError(t, original.PrepareHandoff(ctx))
	require.NoError(t, original.SealHandoff(ctx))
	reader := original.Demote().(*roWALAdaptorImpl)
	channel.Term++
	beforePromotion := time.Now().UnixNano()
	writer, err := reader.Promote(ctx, channel, func(context.Context, message.WALName) error { return nil })
	require.NoError(t, err)
	defer writer.Close()
	require.Same(t, reader, writer.(*walAdaptorImpl).readSide)

	// A retained handler starts a new feedback window for each writer term.
	views := writer.(*walAdaptorImpl).queryViewHandler
	require.Same(t, reader.readViews, views)
	views.RecordShardAccess(shard)
	window := views.TakeViewFeedback()
	require.Greater(t, window.StartUnixNanos, beforePromotion)
	require.EqualValues(t, 1, window.Shards[shard].RequestCount)

	// Exercise the actual writer append and scanner across in-place handoff.
	w := writer.(*walAdaptorImpl)
	before := w.param.MVCCManager.GetConfirmedTimeTick()
	w.TriggerRecoveryBarrier()
	require.Eventually(t, func() bool {
		pair, ok := reader.replicaBuffer.QuerySnapshot("historical", 0)
		return ok && pair.GrowingTimetick > before && pair.TransformingTimetick == pair.GrowingTimetick &&
			reader.replicaBuffer.Through() >= pair.GrowingTimetick && w.param.MVCCManager.GetConfirmedTimeTick() >= pair.GrowingTimetick
	}, 5*time.Second, time.Millisecond)

	var lastDrop uint64
	for id := int64(1); id <= 4; id++ {
		vc := channel.Name + "_" + strconv.FormatInt(id, 10) + "v0"
		_, err := writer.Append(ctx, message.NewCreateCollectionMessageBuilderV1().WithVChannel(vc).
			WithHeader(&message.CreateCollectionMessageHeader{CollectionId: id, PartitionIds: []int64{2}}).
			WithBody(&msgpb.CreateCollectionRequest{CollectionSchema: &schemapb.CollectionSchema{Name: "test"}}).MustBuildMutable())
		require.NoError(t, err)
		drop, err := writer.Append(ctx, message.NewDropCollectionMessageBuilderV1().WithVChannel(vc).
			WithHeader(&message.DropCollectionMessageHeader{CollectionId: id}).WithBody(&msgpb.DropCollectionRequest{}).MustBuildMutable())
		require.NoError(t, err)
		lastDrop = drop.TimeTick
	}
	resource.Resource().TimeTickInspector().TriggerSync(channel, true)
	require.Eventually(t, func() bool {
		floor, _ := reader.replicaBuffer.Floor()
		return floor >= lastDrop
	}, 20*time.Second, 10*time.Millisecond)
	for id := int64(1); id <= 4; id++ {
		_, ok := reader.replicaBuffer.QuerySnapshot(channel.Name+"_"+strconv.FormatInt(id, 10)+"v0", 0)
		require.False(t, ok)
	}
}

func TestReplicaWriterRetriesRecoveredCommit(t *testing.T) {
	for _, tc := range []struct {
		name                                           string
		checkpointed, promote, advance, loseBarrierAck bool
	}{
		{name: "cold open with checkpointed commit", checkpointed: true},
		{name: "commit first confirmed by writer startup barrier"},
		{name: "promotion with commit in staged suffix", promote: true},
		{name: "promotion after lost recovery barrier acknowledgement", promote: true, loseBarrierAck: true},
		{name: "lease loss before Catchup with late durable control update", promote: true, advance: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			opener, backend, _ := coldReplicaTestOpener(t)
			opener.interceptorBuilders = []interceptors.InterceptorBuilder{timetick.NewInterceptorBuilder()}
			if tc.promote {
				// Force the assembled transaction and confirmation out of L1. Cover
				// promotion from both spill files and the physical WAL.
				cfg := paramtable.Get()
				cache := &cfg.StreamingCfg.WALReplicaReadAheadBufferMemoryCapacity
				prev := cache.SwapTempValue("0")
				t.Cleanup(func() { cache.SwapTempValue(prev) })
				local := &cfg.LocalStorageCfg.Path
				oldPath := local.SwapTempValue(t.TempDir())
				t.Cleanup(func() { local.SwapTempValue(oldPath) })
				if tc.advance {
					disk := &cfg.StreamingCfg.WALReplicaReadAheadBufferDiskCapacity
					old := disk.SwapTempValue("0")
					t.Cleanup(func() { disk.SwapTempValue(old) })
				}
			}
			channel := types.PChannelInfo{Name: t.Name() + uuid.NewString(), AccessMode: types.AccessModeRW, WALReplicaID: 1, Term: 1}
			raw, err := backend.Open(ctx, &walimpls.OpenOption{Channel: channel})
			require.NoError(t, err)
			defer raw.Close()
			appendRecord := func(kind message.MessageType) message.ImmutableMessage {
				ts, err := resource.Resource().TSOAllocator().Allocate(ctx)
				require.NoError(t, err)
				return appendRecoveryTestMessage(t, raw, kind, ts)
			}
			anchor := appendRecord(message.MessageTypeTimeTick)
			appendRecord(message.MessageTypeBeginTxn)
			commit := appendRecord(message.MessageTypeCommitTxn)
			cp := &utility.WALCheckpoint{MessageID: anchor.MessageID(), TimeTick: anchor.TimeTick(), Magic: utility.RecoveryMagicRecoveryStorageV2, Term: channel.Term}
			var confirmed message.ImmutableMessage
			if tc.checkpointed || tc.promote {
				confirmed = appendRecord(message.MessageTypeTimeTick)
			}
			if tc.checkpointed {
				cp.TimeTick = confirmed.TimeTick()
			}
			oldWriter := claimTestWriter(t, resource.Resource().StreamingNodeCatalog(), channel.Name, channel.Term)
			require.NoError(t, oldWriter.SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp.IntoProto()}))
			channel.Term++
			var writer wal.WAL
			if !tc.promote {
				writer, err = opener.Open(ctx, &wal.OpenOption{Channel: channel})
			} else {
				target := channel
				target.AccessMode, target.Term = types.AccessModeRO, 0
				reader, openErr := opener.Open(ctx, &wal.OpenOption{Channel: target})
				require.NoError(t, openErr)
				ro := reader.(*roWALAdaptorImpl)
				require.NoError(t, ro.WaitThrough(ctx, confirmed.TimeTick()))
				if tc.loseBarrierAck {
					// Persist the first physical copy, then make auto retry the same logical barrier.
					var appendPhysical func(context.Context, message.MutableMessage) (message.MessageID, error)
					var lost atomic.Bool
					hook := mockey.Mock(mockey.GetMethod(raw, "Append")).Origin(&appendPhysical).
						When(func(_ context.Context, msg message.MutableMessage) bool {
							return msg.MessageType() == message.MessageTypeRecoveryBarrier && !lost.Swap(true)
						}).To(func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
						_, err := appendPhysical(ctx, msg)
						require.NoError(t, err)
						return nil, context.DeadlineExceeded
					}).Build()
					defer hook.UnPatch()
					defer func() { require.True(t, lost.Load()) }()
				}
				var listSegments *mockey.Mocker
				writer, err = ro.Promote(ctx, channel, func(ctx context.Context, _ message.WALName) error {
					// This PChannel has no segments. Count catalog reads after staging
					// to distinguish adoption from recovery at the claimed checkpoint.
					listSegments = mockey.Mock(mockey.GetMethod(resource.Resource().StreamingNodeCatalog(), "ListSegmentAssignment")).Return(nil, nil).Build()
					t.Cleanup(func() { listSegments.UnPatch() })
					if tc.advance {
						// The physical position stays fixed while embedded control advances.
						cp.ControlCheckpointTimeTick = confirmed.TimeTick()
						require.ErrorIs(t, oldWriter.SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp.IntoProto()}), metastore.ErrRecoveryWriterFenced)
					}
					return nil
				})
				require.NoError(t, err)
				require.Zero(t, listSegments.Times())
			}
			require.NoError(t, err)
			defer writer.Close()
			retry := message.NewCommitTxnMessageBuilderV2().WithVChannel(commit.VChannel()).
				WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
				MustBuildMutable().WithTxnContext(*commit.TxnContext())
			result, err := writer.Append(ctx, retry)
			require.NoError(t, err)
			require.Equal(t, commit.MessageID(), result.MessageID)
			require.Equal(t, commit.TimeTick(), result.TimeTick)
			require.Equal(t, commit.LastConfirmedMessageID(), result.LastConfirmedMessageID)
			require.Equal(t, commit.TxnContext(), result.TxnCtx)
		})
	}
}

func coldReplicaTestOpener(t *testing.T, wrapStore ...func(kv.MetaKv) kv.MetaKv) (*openerAdaptorImpl, walimpls.OpenerImpls, kv.MetaKv) {
	t.Helper()
	client, root := kvfactory.GetEtcdAndPath()
	var store kv.MetaKv = etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	for _, wrap := range wrapStore {
		store = wrap(store)
	}
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	catalog := streamingnode.NewCataLog(store)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog), resource.OptChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))), resource.OptReplicaClient(client))
	t.Cleanup(resource.Resource().ReplicaClient().Close)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	backend, err := registry.MustGetBuilder(message.WALNameTest).Build()
	require.NoError(t, err)
	opener := adaptImplsToOpener(backend, nil).(*openerAdaptorImpl)
	t.Cleanup(opener.Close)
	return opener, backend, store
}

// Every failure before the local writer reaches recovery must leave a cold
// replica retryable, without a registered scanner or a partially opened WAL.
func TestColdReplicaOpenFailures(t *testing.T) {
	opener, _, _ := coldReplicaTestOpener(t)
	catalog := resource.Resource().StreamingNodeCatalog()
	defer mockey.Mock((*openerAdaptorImpl).determineWALName).Return(message.WALNameTest, nil).Build().UnPatch()
	for _, scenario := range []string{"writer checkpoint read", "reader checkpoint read", "writer term claim", "initial barrier", "initial checkpoint", "RO local views", "RW local views"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			channel := types.PChannelInfo{Name: uuid.NewString(), Term: 2, WALReplicaID: 1, AccessMode: types.AccessModeRW}
			if scenario == "RO local views" || scenario == "reader checkpoint read" {
				channel.AccessMode, channel.Term = types.AccessModeRO, 0
			}
			var hook *mockey.Mocker
			switch scenario {
			case "writer checkpoint read", "reader checkpoint read":
				hook = mockey.Mock(mockey.GetMethod(catalog, "GetConsumeCheckpoint")).Return(nil, context.DeadlineExceeded).Build()
			case "initial barrier":
				hook = mockey.Mock(sendFirstTimeTick).Return(nil, context.DeadlineExceeded).Build()
			case "writer term claim":
				hook = mockey.Mock(mockey.GetMethod(catalog, "ClaimRecoveryWriter")).Return(nil, context.DeadlineExceeded).Build()
			case "initial checkpoint":
				hook = mockey.Mock(mockey.GetMethod(catalog, "SaveRecoverySnapshot")).Return(context.DeadlineExceeded).Build()
			case "RO local views", "RW local views":
				cp := (&utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(0), Magic: utility.RecoveryMagicRecoveryStorageV2, Term: channel.Term}).IntoProto()
				require.NoError(t, claimTestWriter(t, catalog, channel.Name, 1).SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp}))
				hook = mockey.Mock(mockey.GetMethod(catalog, "ListQueryViews")).Return(nil, context.DeadlineExceeded).Build()
			}
			defer hook.UnPatch()
			instance, err := opener.Open(ctx, &wal.OpenOption{Channel: channel})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NotErrorIs(t, err, wal.ErrWriterTermConsumed)
			require.Nil(t, instance)
			require.Zero(t, opener.walInstances.Len())
		})
	}
	opener.Close()
	_, err := opener.Open(t.Context(), &wal.OpenOption{})
	require.Error(t, err)
}

func claimTestWriter(t *testing.T, c metastore.StreamingNodeCataLog, ch string, term int64) metastore.StreamingNodeCataLog {
	t.Helper()
	writer, err := c.ClaimRecoveryWriter(t.Context(), ch, term)
	require.NoError(t, err)
	return writer
}

func TestReplicaRetentionWaitsForRemoteSeals(t *testing.T) {
	local := vchannel.NewReplicaQueries(t.Context(), "p", replica.NewBuffer(10), 10)
	defer local.Close()
	publisher := replica.NewPublisher(nil)
	r := replicaQueryRetention{local: local, publisher: publisher}
	_, ok := r.OldestDataVersion("v1")
	require.False(t, ok)
	publisher.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}}}, true)
	view := newQueryShutdownTestView("v1", 1, viewpb.QueryViewState_QueryViewStatePreparing)
	view.Meta.Version.DataVersion.StreamingVersion = 13
	view.Meta.RequiredStreamingVersion = 13
	publisher.PublishView(view, view.Meta.State)
	localFloor := qviews.DataVersion{StreamingVersion: 13}
	defer mockey.Mock((*vchannel.ReplicaQueries).OldestDataVersion).Return(localFloor, true).Build().UnPatch()
	floor, ok := r.OldestDataVersion("v1")
	require.True(t, ok)
	require.Zero(t, floor)
	seal := &viewpb.DataVersion{StreamingVersion: 11}
	writer, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: "p", QueryRetention: r,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": {Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, SegmentDataVersionSummary: seal, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1}}},
		Segments:      map[int64]*streamingpb.SegmentAssignmentMeta{100: {SegmentId: 100, Vchannel: "v1", CollectionId: 1, PartitionId: 10, CheckpointTimeTick: 20, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED, SealedAtDataVersion: seal}},
	})
	require.NoError(t, err)
	defer writer.Close()
	cleanup := moduleapi.CleanupContext{Replicated: true, PhysicalTimeTick: 50, ReplayFloor: 50}
	require.Empty(t, writer.ConsumeCleanupSnapshots(cleanup), "RO catching up from 10 to 13 still needs the seal at 11")
	sub, _, err := publisher.Subscribe(2)
	require.NoError(t, err)
	key := viewKey(view)
	sub.Report(&streamingpb.WALQueryViewReport{View: &viewpb.QueryViewKey{Shard: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}, LocalState: viewpb.QueryViewState_QueryViewStateReady})
	floor, ok = r.OldestDataVersion("v1")
	require.True(t, ok)
	require.Equal(t, localFloor, floor)
	deletes := writer.ConsumeCleanupSnapshots(cleanup)
	require.Len(t, deletes, 1)
	require.Equal(t, moduleapi.SnapshotOpDelete, deletes[0].Op())
	require.EqualValues(t, 100, deletes[0].Key().SegmentID)
}

func TestReplicaFollowTruncatesWithPhysicalID(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	w := adaptImplsToROWAL(newFirstTimeTickWALImpls(nil), func() {})
	defer w.Close()
	defer w.availableCancel()
	b := replica.NewBuffer(10, replica.WithRangeReader(w), replica.WithL1MaxBytes(0))
	w.replicaBuffer = b
	w.readQueries = vchannel.NewReplicaQueries(ctx, "p", b, 10)
	w.readViews = snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, w.readQueries, nil)
	w.follower = newFollower("p", w.readViews, nil)
	b.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 20, "v1", message.MessageTypeInsert, true)}, 20)
	id := walimplstest.NewTestMessageID(12)
	applied := make(chan error, 1)
	defer mockey.Mock((*clientmanager.WALReplicaClient).Follow).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _ types.PChannelInfo, handler clientmanager.ReplicaWatchHandler) {
		state := &streamingpb.WALReplicaState{Checkpoint: &streamingpb.WALCheckpoint{TimeTick: 15}}
		if err := handler.Apply(ctx, 1, state, false); err == nil {
			applied <- io.ErrUnexpectedEOF
			return
		}
		state.Checkpoint.MessageId = id.IntoProto()
		if err := handler.Apply(ctx, 1, state, false); err != nil {
			applied <- err
			return
		}
		_, err := handler.NextReport(ctx)
		applied <- err
	}).Build().UnPatch()
	w.startFollowing()
	w.startFollowing()
	select {
	case err := <-applied:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	w.stopFollowing()
	c, floor, err := b.Pin(false)
	require.NoError(t, err)
	defer c.Close()
	require.EqualValues(t, 15, floor)
	replay := mockey.Mock((*roWALAdaptorImpl).ReadRange).To(func(_ *roWALAdaptorImpl, _ context.Context, anchor message.MessageID, after, through uint64, vc string) ([]message.ImmutableMessage, error) {
		require.True(t, anchor.EQ(id))
		require.EqualValues(t, 15, after)
		require.EqualValues(t, 20, through)
		return nil, context.DeadlineExceeded
	}).Build()
	defer replay.UnPatch()
	_, err = c.Window(ctx, 20, "")
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestReplicaFollowerSnapshotRemovalPreemptsServingLease(t *testing.T) {
	leaseCfg := &paramtable.Get().QueryViewCfg.LeaseDuration
	defer leaseCfg.SwapTempValue(leaseCfg.SwapTempValue("30s"))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	released := make(chan qviews.QueryViewKey, 1)
	res := newQueryShutdownTestResMgr(func(r snview.ReleaseResource) {
		released <- r.Key
	})
	views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, res, nil)
	defer views.CloseForHandoff()
	follower := newFollower("p", views, nil)

	view := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
	key := viewKey(view)
	require.NoError(t, follower.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{view}}, true))
	acquired, ok := res.getAcquired(key)
	require.True(t, ok)
	acquired.OnReady()
	for {
		report, err := follower.next(ctx)
		require.NoError(t, err)
		if report.LocalState == viewpb.QueryViewState_QueryViewStateUp {
			break
		}
		require.Equal(t, viewpb.QueryViewState_QueryViewStateReady, report.LocalState)
	}

	lease, err := views.AcquireUpView(ctx, key.ShardID, key.QueryViewVersion)
	require.NoError(t, err)

	// Reconnect after the writer timed out Down and dropped the view from the snapshot.
	require.NoError(t, follower.apply(ctx, &streamingpb.WALReplicaState{}, true))

	// New lease acquisitions must be rejected immediately rather than renewing the 30s lease.
	_, err = views.AcquireUpView(ctx, key.ShardID, key.QueryViewVersion)
	require.Error(t, err)
	select {
	case k := <-released:
		t.Fatalf("view %s released while an active call still holds a lease", k)
	default:
	}

	// Once the in-flight call finishes, Down -> Dropped completes immediately without waiting 30s.
	lease.Release()
	select {
	case k := <-released:
		require.Equal(t, key, k)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for view release after lease drain: %v", ctx.Err())
	}
	for {
		report, err := follower.next(ctx)
		require.NoError(t, err)
		if report.LocalState == viewpb.QueryViewState_QueryViewStateDropped {
			break
		}
		require.Equal(t, viewpb.QueryViewState_QueryViewStateDown, report.LocalState)
	}
}

func TestStopFollowingDrainsFollowerContinuation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	res := newQueryShutdownTestResMgr(nil)
	views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, res, nil)
	defer views.CloseForHandoff()
	follower := newFollower("p", views, nil)

	followCtx, stopFollow := context.WithCancel(ctx)
	followDone := make(chan struct{})
	close(followDone)
	w := &roWALAdaptorImpl{
		follower:   follower,
		stopFollow: stopFollow,
		followDone: followDone,
	}

	view := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
	key := viewKey(view)
	require.NoError(t, follower.apply(followCtx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{view}}, true))
	acquired, ok := res.getAcquired(key)
	require.True(t, ok)

	entered, release := make(chan struct{}), make(chan struct{})
	var orig func(*snview.SNQueryViewHandler, []handler.ApplyView)
	var enteredOnce sync.Once
	patch := mockey.Mock((*snview.SNQueryViewHandler).ApplyViews).To(func(h *snview.SNQueryViewHandler, batch []handler.ApplyView) {
		if len(batch) == 1 && batch[0].View.State() == qviews.QueryViewStateUp {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		orig(h, batch)
	}).Origin(&orig).Build()
	defer patch.UnPatch()

	// Ready spawns the asynchronous Up continuation while holding applyMu.
	acquired.OnReady()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for follower Up continuation to enter ApplyViews")
	}

	stopped := make(chan struct{})
	go func() {
		w.stopFollowing()
		close(stopped)
	}()

	// stopFollowing must wait for the in-flight continuation before promotion takes over.
	select {
	case <-stopped:
		t.Fatal("stopFollowing returned while follower continuation was still inside ApplyViews")
	case <-time.After(40 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("stopFollowing did not complete after follower continuation finished")
	}
}

// Hold the asynchronous release callback, never the shard lock.
func holdReplicaRelease(t *testing.T) <-chan snview.ReleaseResource {
	t.Helper()
	releases := make(chan snview.ReleaseResource, 4)
	patch := mockey.Mock((*queryShutdownTestResMgr).Release).To(func(_ *queryShutdownTestResMgr, req snview.ReleaseResource) {
		releases <- req
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return releases
}

func TestReplicaFollowerReplacesWatchAfterTeardown(t *testing.T) {
	const (
		preparing = viewpb.QueryViewState_QueryViewStatePreparing
		ready     = viewpb.QueryViewState_QueryViewStateReady
		up        = viewpb.QueryViewState_QueryViewStateUp
		dropped   = viewpb.QueryViewState_QueryViewStateDropped
	)
	for _, tc := range []struct {
		name      string
		blockDrop bool
		target    viewpb.QueryViewState
	}{{"dropping", false, up}, {"down", true, up}, {"preparing", false, preparing}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				res := newQueryShutdownTestResMgr(nil)
				views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, res, nil)
				t.Cleanup(views.CloseForHandoff)
				releases := holdReplicaRelease(t)
				f := newFollower("p", views, nil)
				p := replica.NewPublisher(nil)
				defer p.Close()
				p.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
				view := newQueryShutdownTestView("p_1v0", 10, preparing)
				key := viewKey(view)
				p.PublishView(view, preparing)
				old, initial, err := p.Subscribe(2)
				require.NoError(t, err)
				require.NoError(t, f.apply(ctx, initial, true))
				first, ok := res.getAcquired(key)
				require.True(t, ok)
				first.OnReady()
				vote, err := f.next(ctx)
				require.NoError(t, err)
				require.Equal(t, ready, vote.LocalState)
				old.Report(vote)

				// Let a replacement command overtake the omission's Down -> Dropped continuation.
				var pause *mockey.Mocker
				if tc.blockDrop {
					pause = mockey.Mock((*replicaFollower).continueCommand).Return().Build()
				}
				require.NoError(t, f.apply(ctx, &streamingpb.WALReplicaState{}, true))
				synctest.Wait()
				omitted := f.current[key]
				if tc.blockDrop {
					pause.UnPatch()
					require.Empty(t, releases)
					require.Equal(t, dropped, omitted.target)
				} else {
					require.Len(t, releases, 1)
				}
				p.PublishView(view, tc.target)
				next := proto.CloneOf(view)
				next.Meta.State = tc.target
				require.NoError(t, f.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{next}}, false))
				if tc.blockDrop {
					f.continueCommand(ctx, key, omitted, dropped)
				}
				synctest.Wait()
				require.Len(t, releases, 1)
				require.False(t, f.resubscribe)
				(<-releases).OnDropped()
				require.Equal(t, tc.target, f.current[key].target)
				require.True(t, f.resubscribe)
				// A duplicate frame on the retiring watch cannot reacquire the key.
				res.mu.Lock()
				delete(res.acquired, key)
				res.mu.Unlock()
				require.NoError(t, f.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{next}}, false))
				_, reacquired := res.getAcquired(key)
				require.False(t, reacquired)
				w := &roWALAdaptorImpl{follower: f, readViews: views, replicaBuffer: replica.NewBuffer(0)}
				defer w.replicaBuffer.Close()
				feedback := time.Now().Add(time.Second)
				req, err := w.nextReplicaRequest(ctx, &feedback)
				require.Nil(t, req)
				require.ErrorIs(t, err, errReplicaWatchResubscribe)
				if tc.target == up {
					_, err = views.AcquireUpViewForPlanning(ctx, time.Time{}, time.Now(), key.ShardID, nil, snview.PlanningOptions{})
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}

				fresh, snapshot, err := p.Subscribe(2)
				require.NoError(t, err)
				defer fresh.Close()
				require.NoError(t, f.apply(ctx, snapshot, true))
				old.Report(vote)
				confirmed := make(chan error, 1)
				go func() { confirmed <- p.WaitReports(ctx, key, ready, time.Now().Add(time.Hour)) }()
				synctest.Wait()
				require.Empty(t, confirmed, "stale Ready crossed the watch replacement")
				load, ok := res.getAcquired(key)
				require.True(t, ok)
				load.OnReady()
				synctest.Wait()
				report, err := f.next(ctx)
				require.NoError(t, err)
				if tc.target == up {
					require.Equal(t, up, report.LocalState)
					lease, err := views.AcquireLatestUpView(ctx, key.ShardID)
					require.NoError(t, err)
					lease.Release()
				} else {
					require.Equal(t, ready, report.LocalState)
				}
				fresh.Report(report)
				synctest.Wait()
				require.Len(t, confirmed, 1)
				require.NoError(t, <-confirmed)
			})
		})
	}
}

func TestReplicaFollowerClearsOmittedFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		views := snview.RecoverPChannelSNQueryViewHandler(ctx, "p", nil, newQueryShutdownTestResMgr(nil), nil)
		defer views.CloseForHandoff()
		f := newFollower("p", views, nil)
		v := newQueryShutdownTestView("p_1v0", 10, viewpb.QueryViewState_QueryViewStateUp)
		require.NoError(t, f.apply(ctx, &streamingpb.WALReplicaState{QueryViews: []*viewpb.QueryViewOfShard{v}}, true))
		require.NoError(t, f.apply(ctx, &streamingpb.WALReplicaState{}, true))
		synctest.Wait()
		require.Empty(t, f.current)
		require.False(t, f.resubscribe)
		_, err := views.AcquireUpViewForPlanning(ctx, time.Time{}, time.Now(), viewKey(v).ShardID, nil, snview.PlanningOptions{})
		require.Error(t, err)
		require.NotErrorIs(t, err, context.DeadlineExceeded)
	})
}
