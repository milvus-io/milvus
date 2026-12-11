package recovery

import (
	"context"
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReplicaTombstoneGCWithConcurrentJoin(t *testing.T) {
	ctx := t.Context()
	const name = "test-pchannel"
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	topology := streamingcoord.NewReplicaTopologyCatalog(store)
	r7 := &streamingpb.WALReplicaTopology{Pchannel: name, Revision: 7, WriterReplicaId: 1, WriterTerm: 4, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}}}
	require.NoError(t, topology.Save(ctx, nil, r7))
	catalog, err := streamingnode.NewCataLog(store).ClaimRecoveryWriter(ctx, name, 4)
	require.NoError(t, err)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	cp := &utility.WALCheckpoint{TimeTick: 130, Term: 4, MessageID: walimplstest.NewTestMessageID(130)}
	rs := newTestRecoveryStorage(t, cp)
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp.IntoProto()}))
	vc := legacySchemaMigrationVChannel()
	vc.CollectionInfo.Schemas = vc.CollectionInfo.Schemas[:1]
	tomb := &streamingpb.SegmentAssignmentMeta{CollectionId: 10, PartitionId: 20, Vchannel: "v1", SegmentId: 101, CheckpointTimeTick: 120, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED}
	metas := map[string]*streamingpb.VChannelMeta{"v1": vc}
	segments := map[int64]*streamingpb.SegmentAssignmentMeta{101: tomb}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp.IntoProto(), VChannels: metas, SegmentAssignments: segments}))
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{PChannel: name, VChannelMetas: metas, Segments: segments})
	require.NoError(t, err)
	t.Cleanup(manager.Close)
	rs.vchannelManager = manager
	a := replica.NewBuffer(130)
	defer a.Close()
	pub := replica.NewPublisher(cp.IntoProto())
	defer pub.Close()
	WithReplicaCleanup(pub, a)(rs)
	pub.SetMembers(r7, true)
	b, _, err := pub.Subscribe(2)
	require.NoError(t, err)
	check := func(count int) {
		t.Helper()
		assignments, err := catalog.ListSegmentAssignment(ctx, name)
		require.NoError(t, err)
		require.Len(t, assignments, count)
	}
	b.ReportFloor(90)
	require.NoError(t, rs.gcReplicaTombstones(ctx))
	check(1)

	r8 := proto.CloneOf(r7)
	r8.Revision++
	r8.Members = append(r8.Members, &streamingpb.WALReplicaPlacement{WalReplicaId: 3})
	require.NoError(t, topology.Save(ctx, r7, r8))
	require.Error(t, topology.Save(ctx, r7, r7), "stale Coord cannot put revision 7 back")
	rev, err := store.Load(ctx, streamingcoord.TopologyRevisionKey(name))
	require.NoError(t, err)
	require.Equal(t, "8", rev)
	b.ReportFloor(120)
	require.NoError(t, rs.gcReplicaTombstones(ctx))
	check(1)
	require.EqualValues(t, 7, rs.rejectedCleanupRevision)

	// An old-revision tick must not issue a transaction, even if the store is unavailable.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, rs.gcReplicaTombstones(canceled))
	cp.TimeTick = 140
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp.IntoProto()}))
	pub.SetMembers(r8, true)
	require.NoError(t, rs.gcReplicaTombstones(ctx))
	check(1)
	c, _, err := pub.Subscribe(3)
	require.NoError(t, err)
	c.ReportFloor(140)
	require.NoError(t, rs.gcReplicaTombstones(ctx))
	check(0)
	after, err := catalog.GetConsumeCheckpoint(ctx, name)
	require.NoError(t, err)
	require.EqualValues(t, 140, after.TimeTick, "GC cannot move the durable checkpoint")
}

func TestReplicaGCOnlySuspendsOnRevisionConflict(t *testing.T) {
	cp := &utility.WALCheckpoint{Term: 4, TimeTick: 130, MessageID: walimplstest.NewTestMessageID(130)}
	rs := newTestRecoveryStorage(t, cp)
	catalog := &legacyMigrationCatalog{}
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	revision := int64(7)
	rs.cleanupFloor = func() (int64, uint64) { return revision, 130 }
	snap := newOrderedDirtySnapshot(moduleapi.ModuleNameSegment, moduleapi.SnapshotKey{SegmentID: 1}, moduleapi.SnapshotOpDelete, &streamingpb.SegmentAssignmentMeta{SegmentId: 1})
	applied := 0
	snap.markPersisted = func() { applied++ }
	scan := mockey.Mock((*vchannel.PChannelRecoveryManager).ConsumeCleanupSnapshots).Return([]moduleapi.DirtySnapshot{snap}).Build()
	defer scan.UnPatch()
	var result error
	calls := 0
	save := mockey.Mock((*legacyMigrationCatalog).SaveRecoverySnapshot).To(func(_ *legacyMigrationCatalog, _ context.Context, _ string, s *metastore.WALRecoverySnapshot) error {
		calls++
		require.Equal(t, revision, s.CleanupRevision)
		return result
	}).Build()
	defer save.UnPatch()
	result = merr.WrapErrServiceUnavailable("metadata store temporarily unavailable")
	require.NoError(t, rs.gcReplicaTombstones(t.Context()))
	require.Zero(t, applied)
	require.Zero(t, rs.rejectedCleanupRevision)
	result = nil
	require.NoError(t, rs.gcReplicaTombstones(t.Context()))
	require.Equal(t, 1, applied)
	result = metastore.ErrStaleCleanupRevision
	require.NoError(t, rs.gcReplicaTombstones(t.Context()))
	require.NoError(t, rs.gcReplicaTombstones(t.Context()))
	require.Equal(t, 3, calls)
	revision = 8
	result = merr.WrapErrServiceInternalMsg("writer fenced")
	require.ErrorIs(t, rs.gcReplicaTombstones(t.Context()), merr.ErrServiceInternal)
	require.Equal(t, 1, applied)
}
