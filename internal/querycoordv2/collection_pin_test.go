package querycoordv2

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	datameta "github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	datacatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const pinTestChannel = "by-dev-rootcoord-dml_0_100v0"

// Route real serialized messages through the same callbacks as CDC replay.
func pinServer(t *testing.T, beforeLock func()) *Server {
	t.Helper()
	s, _, _ := newLoadConfigQViewsServer(t)
	s.ctx = t.Context()
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	t.Cleanup(s.qviewsRuntime.stop)
	coll := testDescribeCollection(100, []string{pinTestChannel})
	coll.Schema.Name = "items"
	coll.Schema.Fields = []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, Name: "id", IsPrimaryKey: true}}
	putTestCollection(s, coll, 1, 2)
	mix := mocks.NewMixCoord(t)
	mix.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{Status: merr.Success()}, nil).Maybe()
	s.mixCoord = mix
	b := mock_broadcaster.NewMockBroadcastAPI(t)
	b.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		require.Empty(t, msg.BroadcastHeader().VChannels)
		switch msg.MessageType() {
		case message.MessageTypeAlterLoadConfig:
			return &types.BroadcastAppendResult{}, s.alterLoadConfigV2AckCallback(ctx, message.BroadcastResultAlterLoadConfigMessageV2{Message: message.MustAsBroadcastAlterLoadConfigMessageV2(msg)})
		case message.MessageTypeDropLoadConfig:
			return &types.BroadcastAppendResult{}, s.dropLoadConfigV2AckCallback(ctx, message.BroadcastResultDropLoadConfigMessageV2{Message: message.MustAsBroadcastDropLoadConfigMessageV2(msg)})
		default:
			t.Fatalf("unexpected broadcast %v", msg.MessageType())
			return nil, nil
		}
	}).Maybe()
	b.EXPECT().Close().Return().Maybe()
	bc := mock_broadcaster.NewMockBroadcaster(t)
	bc.EXPECT().Close().Return().Maybe()
	bc.EXPECT().WithResourceKeys(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		if beforeLock != nil {
			beforeLock()
		}
		return b, nil
	}).Maybe()
	broadcast.ResetBroadcaster()
	broadcast.Register(bc)
	t.Cleanup(broadcast.ResetBroadcaster)
	return s
}

func pinCall(t *testing.T, s *Server, action querypb.CollectionPinRequest_Action, duration int64) *querypb.CollectionPinResponse {
	t.Helper()
	resp, err := s.CollectionPin(t.Context(), &querypb.CollectionPinRequest{CollectionID: 100, Action: action, DurationMs: duration})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	return resp
}

type pinReconciler struct {
	resource.DataViewReconciler
	refresh func(context.Context) (*viewpb.DataVersion, error)
}

func (r *pinReconciler) RefreshDataView(ctx context.Context, _ int64) (*viewpb.DataVersion, error) {
	return r.refresh(ctx)
}

func TestCollectionPinRejectsInvalidAndStaleRequests(t *testing.T) {
	var s *Server
	s = pinServer(t, func() {
		// Drop and recreate under the same name while the request waits for the DDL guard.
		s.metaView.(metacache.MetaStore).RemoveCollection(100)
		replacement := testDescribeCollection(101, []string{pinTestChannel})
		replacement.Schema.Name = "items"
		putTestCollection(s, replacement, 1)
	})
	check := func(id int64, action querypb.CollectionPinRequest_Action, duration int64, want error) {
		t.Helper()
		resp, err := s.CollectionPin(t.Context(), &querypb.CollectionPinRequest{CollectionID: id, Action: action, DurationMs: duration})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(resp.GetStatus()), want)
	}
	s.UpdateStateCode(commonpb.StateCode_Abnormal)
	check(100, querypb.CollectionPinRequest_Get, 0, merr.ErrServiceNotReady)
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	check(0, querypb.CollectionPinRequest_Get, 0, merr.ErrParameterInvalid)
	check(100, 99, 0, merr.ErrParameterInvalid)
	check(100, querypb.CollectionPinRequest_Pin, 0, merr.ErrParameterInvalid)
	check(100, querypb.CollectionPinRequest_Pin, -1, merr.ErrCollectionNotFound)
	check(100, querypb.CollectionPinRequest_Get, 0, merr.ErrCollectionNotFound)
	require.Empty(t, s.qviewsRuntime.loadConfigStore.Pins())
	require.False(t, s.qviewsRuntime.loadConfigStore.Contains(101))
}

func TestCollectionPinLifecycle(t *testing.T) {
	s := pinServer(t, nil)
	enableAutoReleaseForTest(t)
	ctx := t.Context()
	store := s.qviewsRuntime.loadConfigStore
	state := func() *querypb.CollectionPinResponse { return pinCall(t, s, querypb.CollectionPinRequest_Get, 0) }
	require.Equal(t, "unpinned", state().State)
	initial := pinCall(t, s, querypb.CollectionPinRequest_Pin, 60000)
	require.Equal(t, "warming", initial.State)
	require.Zero(t, initial.ExpiresAtUnixMs)
	cfg := store.GetConfig(100)
	require.True(t, cfg.AutoLoad)
	require.ElementsMatch(t, []int64{1, 2}, cfg.PartitionIDs)
	require.Len(t, cfg.RequiredFields, 1)
	require.Len(t, cfg.Replicas, 1)
	cache := s.qviewsRuntime.resources.BalanceCache
	replica := cfg.Replicas[0]
	id := qviews.ShardID{ReplicaID: replica.ReplicaID, VChannel: pinTestChannel}
	node := &api.NodeInfo{NodeID: 11, Alive: true, ResourceGroup: replica.ResourceGroup}
	cache.PublishNode(11, node)
	// Separate the committed SegmentMeta, the actual DataView projection and
	// delivery to the balance cache so each intermediate state is observable.
	catalog := datacatalog.NewCatalog(datameta.NewMetaMemoryKV(), "", "")
	metaStore := metacache.NewMetaStore(catalog)
	metadata := &datameta.Meta{Ctx: ctx, Catalog: catalog, MetaStore: metaStore, Segments: datameta.NewSegmentsInfo(metaStore)}
	manager, err := dataview.RecoverManager(ctx, catalog, func(context.Context, int64) (bool, error) {
		return true, nil
	}, metadata.LoadableProjection, nil, nil)
	require.NoError(t, err)
	_, err = manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 100, VChannels: []string{pinTestChannel}})
	require.NoError(t, err)
	var latest *api.CollectionDataView
	defer manager.RegisterDataViewListener(func(_ int64, view *api.CollectionDataView) { latest = view })()
	commit := func(revision int64) {
		metadata.Segments.SetSegment(11, datameta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 11, CollectionID: 100, PartitionID: 1, InsertChannel: pinTestChannel, NumOfRows: 3,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			ManifestPath: packed.MarshalManifestPath("test/base", revision),
		}))
	}
	project := func(ctx context.Context) (*viewpb.DataVersion, error) {
		return manager.RecomputeNow(ctx, 100, metadata.LoadableProjection)
	}
	deliver := func(revision int64) qviews.QueryViewVersion {
		seg, found := latest.Segment(11)
		require.True(t, found)
		require.Equal(t, revision, seg.ManifestVersion)
		cache.PublishDataView(100, latest)
		return qviews.QueryViewVersion{DataVersion: latest.DataVersion, QueryVersion: 1}
	}
	report := func(v qviews.QueryViewVersion, ready bool, code int32) {
		cache.PublishShard(id, &coordview.ShardStats{UpVersion: &v, UpLoadInfoVersion: cfg.Version, UpNodes: []int64{11}, Pin: &coordview.PinProgress{
			LoadInfoVersion: cfg.Version, Version: v, Ready: ready, Completed: 1, Total: 1, ErrorCode: code,
		}})
	}
	commit(1)
	_, err = project(ctx)
	require.NoError(t, err)
	v := deliver(1)
	report(v, false, merr.Code(merr.ErrServiceDiskLimitExceeded))
	require.Equal(t, "failed", state().State)
	require.EqualValues(t, 50, state().Progress)
	require.NoError(t, s.advancePin(ctx, cfg))
	require.Zero(t, state().ReadyAtUnixMs)
	report(v, true, 0)
	// A just-flushed raw view can serve before sort and index construction.
	indexes := mocks.NewMixCoord(t)
	s.mixCoord = indexes
	index := &indexpb.IndexInfo{State: commonpb.IndexState_InProgress}
	indexes.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
		Status: merr.Success(), IndexInfos: []*indexpb.IndexInfo{index},
	}, nil)
	require.NoError(t, s.advancePin(ctx, cfg))
	require.EqualValues(t, 99, state().Progress)
	require.Zero(t, state().ReadyAtUnixMs)
	index.State = commonpb.IndexState_Failed
	require.ErrorIs(t, s.advancePin(ctx, cfg), merr.ErrSegmentLoadFailed)
	require.Equal(t, "failed", state().State)
	require.Equal(t, merr.Code(merr.ErrSegmentLoadFailed), state().ErrorCode)
	index.State = commonpb.IndexState_InProgress
	require.NoError(t, s.advancePin(ctx, cfg))
	require.Zero(t, state().ReadyAtUnixMs)
	commit(2)
	index.State = commonpb.IndexState_Finished
	// The manifest is committed but publication is still queued. Hold the
	// synchronous projection and deliberately keep the cache one version behind.
	entered, publish := make(chan struct{}), make(chan struct{})
	var first sync.Once
	s.qviewsRuntime.resources.Reconciler = &pinReconciler{refresh: func(ctx context.Context) (*viewpb.DataVersion, error) {
		first.Do(func() { close(entered) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-publish:
			return project(ctx)
		}
	}}
	done := make(chan error, 1)
	go func() { done <- s.advancePin(ctx, cfg) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no synchronous publication")
	}
	checkWarming := func() {
		result := state()
		require.Equal(t, "warming", result.State)
		require.Less(t, result.Progress, int32(100))
		require.Zero(t, result.ReadyAtUnixMs)
		require.Zero(t, result.ExpiresAtUnixMs)
	}
	checkWarming()
	close(publish)
	require.NoError(t, <-done)
	checkWarming()
	require.True(t, latest.DataVersion.GT(v.DataVersion))
	v = deliver(2) // Same segment ID, new index revision, no node report yet.
	require.NoError(t, s.advancePin(ctx, cfg))
	checkWarming()
	report(v, true, 0)
	s.qviewsRuntime.resources.Reconciler = &pinReconciler{refresh: func(context.Context) (*viewpb.DataVersion, error) {
		return nil, merr.ErrServiceUnavailable
	}}
	require.ErrorIs(t, s.advancePin(ctx, cfg), merr.ErrServiceUnavailable)
	require.Equal(t, "failed", state().State)
	require.Equal(t, merr.Code(merr.ErrServiceUnavailable), state().ErrorCode)
	require.Zero(t, state().ReadyAtUnixMs)
	s.qviewsRuntime.resources.Reconciler = &pinReconciler{refresh: project}
	require.NoError(t, s.advancePin(ctx, cfg))
	active := state()
	require.Equal(t, "ready", active.State)
	require.EqualValues(t, 100, active.Progress)
	require.EqualValues(t, 60000, active.ExpiresAtUnixMs-active.ReadyAtUnixMs)
	require.Equal(t, cfg.Version, store.GetConfig(100).Version)
	commit(3)
	_, err = project(ctx)
	require.NoError(t, err)
	v = deliver(3)
	require.Equal(t, "warming", state().State)
	report(v, true, 0)
	require.Equal(t, "ready", state().State)
	cache.PublishNode(11, nil)
	require.Equal(t, "warming", state().State)
	cache.PublishNode(11, node)
	require.Equal(t, active.ExpiresAtUnixMs, state().ExpiresAtUnixMs)

	// The old placement cannot certify a new replica. Require both the
	// current load version and an owner in the requested resource group.
	grown := store.GetConfig(100).Clone()
	grown.Replicas = append(grown.Replicas, &loadmgr.ReplicaAssignment{ReplicaID: 77, ResourceGroup: "other"})
	require.NoError(t, store.Put(ctx, grown))
	cfg = store.GetConfig(100)
	report(v, true, 0)
	require.Equal(t, "warming", state().State)
	require.EqualValues(t, 50, state().Progress)
	second := qviews.ShardID{ReplicaID: 77, VChannel: pinTestChannel}
	cache.PublishShard(second, &coordview.ShardStats{UpVersion: &v, UpLoadInfoVersion: cfg.Version, UpNodes: []int64{22}, Pin: &coordview.PinProgress{
		LoadInfoVersion: cfg.Version, Version: v, Ready: true, Completed: 1, Total: 1,
	}})
	cache.PublishNode(22, &api.NodeInfo{NodeID: 22, Alive: true, ResourceGroup: "wrong"})
	require.Equal(t, "warming", state().State)
	cache.PublishNode(22, &api.NodeInfo{NodeID: 22, Alive: true, ResourceGroup: "other"})
	require.Equal(t, "ready", state().State)
	require.Equal(t, active.ExpiresAtUnixMs, state().ExpiresAtUnixMs)

	shrunk := cfg.Clone()
	shrunk.Replicas = []*loadmgr.ReplicaAssignment{replica.Clone()}
	require.NoError(t, store.Put(ctx, shrunk))
	cfg = store.GetConfig(100)
	require.Equal(t, "warming", state().State)
	report(v, true, 0)
	require.Equal(t, "ready", state().State)
	require.Equal(t, active.ExpiresAtUnixMs, state().ExpiresAtUnixMs)
	forever := pinCall(t, s, querypb.CollectionPinRequest_Pin, -1)
	require.Equal(t, "ready", forever.State)
	require.Zero(t, forever.ExpiresAtUnixMs)
	short := pinCall(t, s, querypb.CollectionPinRequest_Pin, 10)
	require.EqualValues(t, 10, short.ExpiresAtUnixMs-short.ReadyAtUnixMs)
	require.Eventually(t, func() bool { return state().State == "expired" }, time.Second, time.Millisecond)
	require.NoError(t, s.advancePin(ctx, store.GetConfig(100)))
	require.False(t, store.GetConfig(100).Pinned())
	require.True(t, store.GetConfig(100).AutoLoad)
	require.Equal(t, "expired", state().State)
	for range 2 {
		require.Equal(t, "unpinned", pinCall(t, s, querypb.CollectionPinRequest_Unpin, 0).State)
		require.True(t, store.Contains(100))
	}
	pinCall(t, s, querypb.CollectionPinRequest_Pin, -1)
	status, err := s.ReleaseCollection(ctx, &querypb.ReleaseCollectionRequest{CollectionID: 100})
	require.NoError(t, merr.CheckRPCCall(status, err))
	require.False(t, store.Contains(100))
	require.Empty(t, store.Pins())
	s.metaView.(metacache.MetaStore).RemoveCollection(100)
	putTestCollection(s, testDescribeCollection(101, []string{pinTestChannel}), 1)
	_, err = s.meta.GetCollectionInfo(100)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	require.False(t, store.Contains(101))
}

func TestCollectionPinPreventsReleaseSelection(t *testing.T) {
	manager, released, _, _ := newLRUUsageManager(t, 3)
	// Hold readiness true to exercise selection even during rewarming.
	ready := mockey.Mock((*collectionUsageManager).collectionReady).Return(true).Build()
	defer ready.UnPatch()
	store := manager.s.qviewsRuntime.loadConfigStore
	for _, id := range []int64{100, 101} {
		cfg := store.GetConfig(id).Clone()
		cfg.Pin = &viewpb.CollectionPin{DurationMs: -1}
		require.NoError(t, store.Put(t.Context(), cfg))
	}
	setActivityTime(manager, 100, time.Now().Add(-2*time.Hour))
	scanAndWait(t, manager)
	require.Len(t, released, 1)
	require.EqualValues(t, 102, <-released)
	require.True(t, store.GetConfig(100).Pinned())
	require.True(t, store.GetConfig(101).Pinned())
}

func TestCollectionPinFencesQueuedAutoRelease(t *testing.T) {
	for _, reason := range []collectionReleaseReason{releaseReasonTTI, releaseReasonMemoryPressure} {
		t.Run(string(reason), func(t *testing.T) {
			entered, proceed := make(chan struct{}), make(chan struct{})
			var block bool
			s := pinServer(t, func() {
				if block {
					block = false
					close(entered)
					<-proceed
				}
			})
			ctx := t.Context()
			store := s.qviewsRuntime.loadConfigStore
			require.NoError(t, store.Put(ctx, &loadmgr.LoadConfig{CollectionID: 100, DbID: 1, PartitionIDs: []int64{1}, AutoLoad: true, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 99, ResourceGroup: "custom"}}}))
			enableAutoReleaseForTest(t)
			manager := newCollectionUsageManager(s)
			t.Cleanup(manager.close)
			setActivityTime(manager, 100, time.Now().Add(-time.Hour))
			block = true
			manager.queueReleases(ctx, []releaseCandidate{{collectionID: 100, reason: reason, configVersion: store.GetConfig(100).Version}})
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("release did not queue")
			}
			pinCall(t, s, querypb.CollectionPinRequest_Pin, -1)
			cfg := store.GetConfig(100)
			require.True(t, cfg.Pinned())
			_, err := s.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{
				CollectionID: 100, PartitionIDs: []int64{1},
			})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ElementsMatch(t, []int64{1, 2}, cfg.PartitionIDs)
			require.Equal(t, "custom", cfg.Replicas[0].ResourceGroup)
			if reason == releaseReasonMemoryPressure {
				pinCall(t, s, querypb.CollectionPinRequest_Unpin, 0)
			}
			close(proceed)
			waitForReleases(t, manager)
			require.True(t, store.Contains(100))
			require.True(t, store.GetConfig(100).AutoLoad)
		})
	}
}

func pinChannelForCollection(id int64) string {
	return "by-dev-rootcoord-dml_0_" + strconv.FormatInt(id, 10) + "v0"
}

// publishPinProof supplies the same complete ownership report for an empty
// shard or a small segment whose index task finishes without an artifact.
func publishPinProof(s *Server, cfg *loadmgr.LoadConfig, small bool) {
	balances := s.qviewsRuntime.resources.BalanceCache
	shard := &api.ShardDataView{VChannel: pinChannelForCollection(cfg.CollectionID)}
	if small {
		shard.Partitions = []*api.PartitionDataView{{PartitionID: 1, Segments: []*api.SegmentDataView{
			{SegmentID: 21, ManifestVersion: 1, RowNum: 2},
		}}}
	}
	v := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
	data := api.PrepareCollectionDataView(&api.CollectionDataView{CollectionID: cfg.CollectionID, DataVersion: v.DataVersion, Shards: []*api.ShardDataView{shard}})
	balances.PublishDataView(cfg.CollectionID, data)
	replica := cfg.Replicas[0]
	balances.PublishNode(11, &api.NodeInfo{NodeID: 11, Alive: true, ResourceGroup: replica.ResourceGroup})
	id := qviews.ShardID{ReplicaID: replica.ReplicaID, VChannel: shard.VChannel}
	balances.PublishShard(id, &coordview.ShardStats{UpVersion: &v, UpLoadInfoVersion: cfg.Version, UpNodes: []int64{11}, Pin: &coordview.PinProgress{
		LoadInfoVersion: cfg.Version, Version: v, Ready: true, Completed: int64(shard.SegmentCount), Total: int64(shard.SegmentCount),
	}})
}

func TestCollectionPinFirstPeriodAfterSlowCheck(t *testing.T) {
	for _, small := range []bool{false, true} {
		name := "empty"
		if small {
			name = "small segment without index files"
		}
		t.Run(name, func(t *testing.T) {
			s := pinServer(t, nil)
			enableAutoReleaseForTest(t)
			pinCall(t, s, querypb.CollectionPinRequest_Pin, 10)
			store := s.qviewsRuntime.loadConfigStore
			cfg := store.GetConfig(100)
			publishPinProof(s, cfg, small)
			indexes := mocks.NewMixCoord(t)
			s.mixCoord = indexes
			result := &indexpb.DescribeIndexResponse{Status: merr.Success()}
			if small {
				result.IndexInfos = []*indexpb.IndexInfo{{State: commonpb.IndexState_Finished, TotalRows: 2}}
			}
			indexes.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(result, nil)
			var completed int64
			s.qviewsRuntime.resources.Reconciler = &pinReconciler{refresh: func(context.Context) (*viewpb.DataVersion, error) {
				time.Sleep(30 * time.Millisecond) // Longer than the entire requested period.
				completed = time.Now().UnixMilli()
				return &viewpb.DataVersion{StreamingVersion: 1}, nil
			}}
			require.NoError(t, s.advancePin(t.Context(), cfg))
			activated := store.GetConfig(100)
			require.Positive(t, completed)
			require.GreaterOrEqual(t, activated.Pin.ReadyAtUnixMs, completed)
			require.Equal(t, activated.Pin.ReadyAtUnixMs+10, activated.PinDeadline())
		})
	}
}

func TestCollectionPinExpiryIsolatedFromSlowWork(t *testing.T) {
	var block atomic.Bool
	lockEntered, unlock := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(unlock) })
	s := pinServer(t, func() {
		if block.CompareAndSwap(true, false) {
			close(lockEntered)
			<-unlock
		}
	})
	enableAutoReleaseForTest(t)
	pinCall(t, s, querypb.CollectionPinRequest_Pin, -1)
	store := s.qviewsRuntime.loadConfigStore
	cfg := store.GetConfig(100)
	publishPinProof(s, cfg, true)
	probeEntered, probeCanceled := make(chan struct{}), make(chan struct{})
	var probes, canceled atomic.Int32
	var started sync.Map
	indexes := mocks.NewMixCoord(t)
	s.mixCoord = indexes
	indexes.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *indexpb.DescribeIndexRequest) (*indexpb.DescribeIndexResponse, error) {
		if _, duplicate := started.LoadOrStore(req.CollectionID, true); duplicate {
			t.Errorf("duplicate probe for collection %d", req.CollectionID)
		}
		if probes.Add(1) == 1 {
			close(probeEntered)
		}
		<-ctx.Done()
		if canceled.Add(1) == 4 {
			close(probeCanceled)
		}
		return nil, ctx.Err()
	})
	add := func(id int64, expired bool) {
		coll := testDescribeCollection(id, []string{pinChannelForCollection(id)})
		coll.Schema.Name = "queue_" + strconv.FormatInt(id, 10)
		putTestCollection(s, coll, 1, 2)
		other := cfg.Clone()
		other.CollectionID = id
		other.Replicas[0].ReplicaID = id
		if expired {
			other.Pin = &viewpb.CollectionPin{DurationMs: 1, ReadyAtUnixMs: time.Now().Add(-time.Second).UnixMilli()}
		}
		require.NoError(t, store.Put(t.Context(), other))
		if !expired {
			publishPinProof(s, store.GetConfig(id), true)
		}
	}
	await := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatal("collection pin queue stalled")
		}
	}
	stop := s.startCollectionPins(5 * time.Millisecond)
	defer stop()
	defer release()
	await(probeEntered)
	for range 3 {
		status := pinCall(t, s, querypb.CollectionPinRequest_Get, 0)
		require.Equal(t, "warming", status.State)
		require.Zero(t, status.ReadyAtUnixMs)
	}
	// Saturate all four activation workers and leave a fifth job waiting.
	// A second expiry must still complete behind the first blocked DDL lock.
	for id := int64(103); id <= 106; id++ {
		add(id, false)
	}
	require.Eventually(t, func() bool { return probes.Load() == 4 }, time.Second, time.Millisecond)
	block.Store(true)
	add(101, true)
	await(lockEntered)
	add(102, true)
	require.Eventually(t, func() bool { return store.GetConfig(102).Pin.GetExpired() }, time.Second, time.Millisecond)
	require.True(t, store.GetConfig(101).Pinned(), "queued duplicate bypassed the blocked operation")
	require.EqualValues(t, 4, probes.Load())
	release()
	require.Eventually(t, func() bool { return store.GetConfig(101).Pin.GetExpired() }, time.Second, time.Millisecond)
	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	await(stopped)
	await(probeCanceled)
	require.EqualValues(t, 4, probes.Load())
	require.Zero(t, store.GetConfig(100).Pin.ReadyAtUnixMs)
}
