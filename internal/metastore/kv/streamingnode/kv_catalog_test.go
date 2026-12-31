package streamingnode

import (
	"context"
	"path"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/storagecommon"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// newTestEtcdCatalog builds a streamingnode catalog backed by a real etcd KV
// under a uuid-scoped root, for round-trip tests that persist and read back.
func newTestEtcdCatalog(t *testing.T, name string) metastore.StreamingNodeCataLog {
	t.Helper()
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(etcdCli, name+"-"+uuid.NewString()+"/meta")
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	return claimWriter(t, NewCataLog(store), "p1", 1)
}

func TestCatalogConsumeCheckpoint(t *testing.T) {
	kv := mocks.NewMetaKv(t)
	v := streamingpb.WALCheckpoint{}
	vs, err := proto.Marshal(&v)
	assert.NoError(t, err)

	kv.EXPECT().Load(mock.Anything, mock.Anything).Return(string(vs), nil)
	catalog := NewCataLog(kv)
	ctx := context.Background()
	checkpoint, err := catalog.GetConsumeCheckpoint(ctx, "p1")
	assert.NotNil(t, checkpoint)
	assert.NoError(t, err)

	kv.EXPECT().Load(mock.Anything, mock.Anything).Unset()
	kv.EXPECT().Load(mock.Anything, mock.Anything).Return("", errors.New("err"))
	checkpoint, err = catalog.GetConsumeCheckpoint(ctx, "p1")
	assert.Nil(t, checkpoint)
	assert.Error(t, err)

	kv.EXPECT().Load(mock.Anything, mock.Anything).Unset()
	kv.EXPECT().Load(mock.Anything, mock.Anything).Return("", merr.ErrIoKeyNotFound)
	checkpoint, err = catalog.GetConsumeCheckpoint(ctx, "p1")
	assert.Nil(t, checkpoint)
	assert.Nil(t, err)
}

func TestCatalogQueryViews(t *testing.T) {
	catalog := newTestEtcdCatalog(t, "testCatalogQueryViews")
	ctx := context.Background()
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 1,
			ReplicaId:    10,
			Vchannel:     "p1_1v0",
			Version: &viewpb.QueryViewVersion{
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 20},
				QueryVersion: 30,
			},
			State: viewpb.QueryViewState_QueryViewStateUp,
		},
		QueryNode: []*viewpb.QueryViewOfQueryNode{{
			NodeId: 100,
			Partitions: []*viewpb.QueryViewOfPartition{{
				PartitionId:     200,
				SegmentIds:      []int64{300},
				ReadySegmentIds: []int64{300},
			}},
		}},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}

	require.NoError(t, catalog.SaveQueryViews(ctx, "p1", []*viewpb.QueryViewOfShard{view}))
	views, err := catalog.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.Empty(t, views[0].GetQueryNode()[0].GetPartitions()[0].GetReadySegmentIds())

	next := proto.Clone(view).(*viewpb.QueryViewOfShard)
	next.Meta.Version.QueryVersion++
	require.NoError(t, catalog.SaveQueryViews(ctx, "p1", []*viewpb.QueryViewOfShard{next}))
	views, err = catalog.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, views, 2)

	view.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	require.NoError(t, catalog.SaveQueryViews(ctx, "p1", []*viewpb.QueryViewOfShard{view}))
	views, err = catalog.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.Equal(t, int64(31), views[0].GetMeta().GetVersion().GetQueryVersion())
}

func TestCatalogQueryViewWritesUseReliableMetaKV(t *testing.T) {
	metaKV := &etcdkv.EmbedEtcdKV{}
	const failures = 20 // Enough retries to reach the maximum backoff.
	var attempts []time.Time
	mockWrite := mockey.Mock((*etcdkv.EmbedEtcdKV).MultiSaveAndRemove).
		To(func(_ *etcdkv.EmbedEtcdKV, _ context.Context, _ map[string]string, _ []string, _ ...predicates.Predicate) error {
			attempts = append(attempts, time.Now())
			if len(attempts) <= failures {
				return merr.WrapErrServiceUnavailableMsg("injected metastore failure")
			}
			return nil
		}).Build()
	t.Cleanup(func() { mockWrite.UnPatch() })

	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 1,
			ReplicaId:    10,
			Vchannel:     "p1_1v0",
			Version: &viewpb.QueryViewVersion{
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 20},
				QueryVersion: 30,
			},
			State: viewpb.QueryViewState_QueryViewStateUp,
		},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}

	c := mockWriter(metaKV)

	synctest.Test(t, func(t *testing.T) {
		require.NoError(t, c.SaveQueryViews(t.Context(), "p1", []*viewpb.QueryViewOfShard{view}))
		require.Len(t, attempts, failures+1)
		// Both the initial interval and the cap include up to 50% jitter.
		require.LessOrEqual(t, attempts[1].Sub(attempts[0]), 15*time.Millisecond)
		for i := 1; i < len(attempts); i++ {
			require.LessOrEqual(t, attempts[i].Sub(attempts[i-1]), 1500*time.Millisecond)
		}
	})
}

func TestBuildQueryViewKeyRejectsMismatchedIdentity(t *testing.T) {
	meta := &viewpb.QueryViewMeta{
		CollectionId: 1,
		ReplicaId:    10,
		Vchannel:     "p1_1v0",
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: 20},
			QueryVersion: 30,
		},
	}

	key, err := buildQueryViewKey("p1", meta)
	require.NoError(t, err)
	assert.Equal(t, "streamingnode-meta/wal/p1/qv/1/10/0/20/0/30", key)

	_, err = buildQueryViewKey("p2", meta)
	require.Error(t, err)
	assert.ErrorContains(t, err, "pchannel")

	meta.CollectionId = 2
	_, err = buildQueryViewKey("p1", meta)
	require.Error(t, err)
	assert.ErrorContains(t, err, "collection")
}

func TestCatalogListQueryViewsRejectsCompactKeyValueMismatch(t *testing.T) {
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 1,
			ReplicaId:    10,
			Vchannel:     "p1_1v0",
			Version: &viewpb.QueryViewVersion{
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 20},
				QueryVersion: 30,
			},
			State: viewpb.QueryViewState_QueryViewStateUp,
		},
	}
	value, err := marshalQueryViewForPersistence(view)
	require.NoError(t, err)

	kv := mocks.NewMetaKv(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, buildQueryViewPrefix("p1")).Return(
		[]string{"streamingnode-meta/wal/p1/qv/1/10/1/20/0/30"},
		[]string{string(value)},
		nil,
	)

	views, err := NewCataLog(kv).ListQueryViews(context.Background(), "p1")
	require.Error(t, err)
	assert.Nil(t, views)
	assert.ErrorContains(t, err, "mismatched query view")
}

func TestCatalogConsumeCheckpointControlFields(t *testing.T) {
	ctx := context.Background()

	t.Run("round_trip", func(t *testing.T) {
		catalog := newTestEtcdCatalog(t, "testCatalogCheckpointControl")
		checkpoint, err := catalog.GetConsumeCheckpoint(ctx, "p1")
		require.NoError(t, err)
		require.Nil(t, checkpoint)

		expected := &streamingpb.WALCheckpoint{
			TimeTick: 42,
			ReplicateConfig: &commonpb.ReplicateConfiguration{
				Clusters: []*commonpb.MilvusCluster{{ClusterId: "cluster-a"}},
			},
			AlterWalState: &streamingpb.AlterWALState{Stage: streamingpb.AlterWALStage_FLUSHING},
		}
		require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
			ConsumeCheckpoint: expected,
		}))

		checkpoint, err = catalog.GetConsumeCheckpoint(ctx, "p1")
		require.NoError(t, err)
		require.True(t, proto.Equal(expected, checkpoint))
	})
}

// TestCatalogSegmentAssignments round-trips segment assignments through the
// compound SaveRecoverySnapshot. Closed segment metadata stays persisted until
// an explicit cleanup task drops it, while entries absent from the delta remain
// unchanged.
func TestCatalogSegmentAssignments(t *testing.T) {
	catalog := newTestEtcdCatalog(t, "testCatalogSegmentAssignments")
	ctx := context.Background()

	segments, err := catalog.ListSegmentAssignment(ctx, "p1")
	assert.Len(t, segments, 0)
	assert.NoError(t, err)

	err = catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
		SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{
			1: {SegmentId: 1, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING},
			2: {SegmentId: 2, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING},
		},
	})
	assert.NoError(t, err)

	segments, err = catalog.ListSegmentAssignment(ctx, "p1")
	assert.Len(t, segments, 2)
	assert.NoError(t, err)

	// A FLUSHED segment is retained; segment 2 is not in the delta, so it stays.
	err = catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
		SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{
			1: {SegmentId: 1, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED},
		},
	})
	assert.NoError(t, err)

	segments, err = catalog.ListSegmentAssignment(ctx, "p1")
	assert.Len(t, segments, 2)
	assert.NoError(t, err)
	byID := make(map[int64]*streamingpb.SegmentAssignmentMeta, len(segments))
	for _, segment := range segments {
		byID[segment.GetSegmentId()] = segment
	}
	assert.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED, byID[1].GetState())
	assert.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, byID[2].GetState())
}

func TestCatalogSegmentAssignmentBinlogIDs(t *testing.T) {
	ctx := t.Context()
	client, _ := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, t.Name()+"-"+uuid.NewString()+"/meta")
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	catalog := claimWriter(t, NewCataLog(store), "p1", 1)
	key := buildSegmentAssignmentKey("p1", 30)

	// Older WAL snapshots can mix an ID-only prefix with full paths from later writes.
	field := func(fieldID, id int64, path string) *datapb.FieldBinlog {
		return &datapb.FieldBinlog{FieldID: fieldID, Binlogs: []*datapb.Binlog{{LogID: id, LogPath: path, EntriesNum: 2}}}
	}
	legacy := &streamingpb.SegmentAssignmentMeta{
		CollectionId: 10, PartitionId: 20, SegmentId: 30, StorageVersion: storagecommon.StorageV2,
		PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
			Binlogs: []*streamingpb.L1SegmentBinLogs{
				{FieldBinlog: []*datapb.FieldBinlog{field(0, 102, "")}, FromTimeTick: 10, ToTimeTick: 20},
				{
					FromTimeTick: 20, ToTimeTick: 30,
					FieldBinlog: []*datapb.FieldBinlog{field(0, 0, metautil.BuildInsertLogPath("files", 10, 20, 30, 0, 101))},
					StatsBinlog: []*datapb.FieldBinlog{field(100, 0, metautil.BuildStatsLogPath("files", 10, 20, 30, 100, 103))},
					Bm25Binlog:  []*datapb.FieldBinlog{field(105, 0, metautil.BuildBm25LogPath("files", 10, 20, 30, 105, 104))},
				},
			},
			MergedStatsBinlog: field(100, 1, metautil.BuildStatsLogPath("files", 10, 20, 30, 100, 1)),
			DeltaBinlog:       []*datapb.FieldBinlog{field(0, 0, metautil.BuildDeltaLogPath("files", 10, 20, 30, 106))},
		},
	}
	want := proto.CloneOf(legacy)
	second := want.PersistedStorage.Binlogs[1]
	second.FieldBinlog[0] = field(0, 101, "")
	second.StatsBinlog[0] = field(100, 103, "")
	second.Bm25Binlog[0] = field(105, 104, "")
	want.PersistedStorage.MergedStatsBinlog = field(100, 1, "")
	want.PersistedStorage.DeltaBinlog[0] = field(0, 106, "")

	full := proto.CloneOf(legacy)
	full.PersistedStorage.Binlogs[0].FieldBinlog[0] = field(0, 0, metautil.BuildInsertLogPath("files", 10, 20, 30, 0, 102))
	for _, tc := range []struct {
		name   string
		record *streamingpb.SegmentAssignmentMeta
	}{
		{"full paths", full},
		{"mixed", legacy},
		{"IDs only", want},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := proto.Marshal(tc.record)
			require.NoError(t, err)
			require.NoError(t, store.Save(ctx, key, string(data)))
			loaded, err := catalog.ListSegmentAssignment(ctx, "p1")
			require.NoError(t, err)
			require.Len(t, loaded, 1)
			require.True(t, proto.Equal(want, loaded[0]))

			// Normalizing the reader's copy must leave the stored record intact.
			before, err := store.Load(ctx, key)
			require.NoError(t, err)
			require.Equal(t, string(data), before)
			require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
				SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{30: loaded[0]},
			}))

			// Inspect the stored bytes before another reader can normalize them.
			value, err := store.Load(ctx, key)
			require.NoError(t, err)
			var record streamingpb.SegmentAssignmentMeta
			require.NoError(t, proto.Unmarshal([]byte(value), &record))
			require.True(t, proto.Equal(want, &record), "unexpected catalog record: %v", &record)
			require.True(t, proto.Equal(want, loaded[0]), "saving must not mutate a pending snapshot")
		})
	}
}

func TestCatalogRejectsUncompressedBinlogBeforePublishingCheckpoint(t *testing.T) {
	// No KV transaction may run, including the checkpoint write.
	store := mocks.NewMetaKv(t)
	store.EXPECT().MaxTxnOps().Return(128).Maybe()
	catalog := mockWriter(store)
	for _, invalid := range []*datapb.Binlog{
		{LogPath: "files/insert_log/10/20/30/0/101"},
		{LogID: 101, LogPath: "files/insert_log/10/20/30/0/101"},
		{},
	} {
		info := &streamingpb.SegmentAssignmentMeta{
			SegmentId: 30, StorageVersion: storagecommon.StorageV2,
			PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
				Binlogs: []*streamingpb.L1SegmentBinLogs{{
					FieldBinlog: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{invalid}}},
				}},
			},
		}
		err := catalog.SaveRecoverySnapshot(t.Context(), "p1", &metastore.WALRecoverySnapshot{
			SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{30: info},
			ConsumeCheckpoint:  &streamingpb.WALCheckpoint{Term: 1, TimeTick: 42},
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestCatalogSaveRecoverySnapshotBaseMetaDoesNotRewriteSchemas(t *testing.T) {
	kv := mocks.NewMetaKv(t)
	meta := &streamingpb.VChannelMeta{
		Vchannel: "p1_100v2",
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
				State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
				CheckpointTimeTick: 10,
			}},
		},
	}
	key := buildVChannelKey("p1", meta.GetVchannel())
	kv.EXPECT().MaxTxnOps().Return(128).Maybe()
	kv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.MatchedBy(func(kvs map[string]string) bool {
		require.Len(t, kvs, 1)
		saved, ok := kvs[key]
		if !ok {
			return false
		}
		loaded := &streamingpb.VChannelMeta{}
		return proto.Unmarshal([]byte(saved), loaded) == nil &&
			len(loaded.GetCollectionInfo().GetSchemas()) == 0 &&
			loaded.GetVchannel() == meta.GetVchannel()
	}), mock.Anything, mock.Anything).Return(nil)

	catalog := mockWriter(kv)
	require.NoError(t, catalog.SaveRecoverySnapshot(context.Background(), "p1", &metastore.WALRecoverySnapshot{
		VChannelBaseMetas: map[string]*streamingpb.VChannelMeta{meta.GetVchannel(): meta},
	}))
}

func TestCatalogSaveRecoverySnapshotPersistsSplitState(t *testing.T) {
	kv := mocks.NewMetaKv(t)
	meta := &streamingpb.VChannelMeta{
		Vchannel: "p1_100v2",
		State:    streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     202,
			SourceVchannel:  "p1_100v2",
			TargetVchannels: []string{"p2_100v4", "p3_100v5"},
			SwitchTimeTick:  450,
		},
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 100},
	}
	var persisted string
	key := buildVChannelKey("p1", meta.GetVchannel())
	kv.EXPECT().MaxTxnOps().Return(128).Maybe()
	kv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.MatchedBy(func(kvs map[string]string) bool {
		var ok bool
		persisted, ok = kvs[key]
		return ok
	}), mock.Anything, mock.Anything).Return(nil)
	kv.EXPECT().Load(mock.Anything, key).RunAndReturn(func(context.Context, string) (string, error) {
		return persisted, nil
	})

	catalog := mockWriter(kv)
	require.NoError(t, catalog.SaveRecoverySnapshot(context.Background(), "p1", &metastore.WALRecoverySnapshot{
		VChannelBaseMetas: map[string]*streamingpb.VChannelMeta{meta.GetVchannel(): meta},
	}))
	loaded, err := catalog.GetVChannelBase(context.Background(), "p1", meta.GetVchannel())
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED, loaded.GetState())
	require.Equal(t, uint64(450), loaded.GetSplit().GetSwitchTimeTick())
	require.Equal(t, int64(202), loaded.GetSplit().GetSplitTaskId())
	require.Equal(t, []string{"p2_100v4", "p3_100v5"}, loaded.GetSplit().GetTargetVchannels())
}

func TestCatalogListSegmentAssignmentRejectsMismatchedOwner(t *testing.T) {
	kv := mocks.NewMetaKv(t)
	segment := &streamingpb.SegmentAssignmentMeta{
		SegmentId: 20,
		State:     streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
	}
	value, err := proto.Marshal(segment)
	require.NoError(t, err)
	kv.EXPECT().LoadWithPrefix(mock.Anything, buildSegmentAssignmentPrefix("p1")).Return(
		[]string{buildSegmentAssignmentKey("p1", 10)},
		[]string{string(value)},
		nil,
	)

	catalog := NewCataLog(kv)
	segments, err := catalog.ListSegmentAssignment(context.Background(), "p1")
	require.Error(t, err)
	assert.Nil(t, segments)
	assert.ErrorContains(t, err, "mismatched segment assignment")
}

func TestCatalogListRecoveryMetaWithRootPath(t *testing.T) {
	client, root := kvfactory.GetEtcdAndPath()
	kv := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, kv.RemoveWithPrefix(context.Background(), "")) })
	catalog := claimWriter(t, NewCataLog(kv), "p1", 1)
	ctx := context.Background()

	segment := &streamingpb.SegmentAssignmentMeta{SegmentId: 10}
	segmentValue, err := proto.Marshal(segment)
	require.NoError(t, err)
	require.NoError(t, kv.Save(ctx, buildSegmentAssignmentKey("p1", 10), string(segmentValue)))

	vchannel := &streamingpb.VChannelMeta{
		Vchannel:           "p1_1v0",
		CheckpointTimeTick: 1,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
				State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
				CheckpointTimeTick: 1,
			}},
		},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
		VChannels: map[string]*streamingpb.VChannelMeta{vchannel.GetVchannel(): vchannel},
	}))

	segments, err := catalog.ListSegmentAssignment(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, segments, 1)
	assert.Equal(t, int64(10), segments[0].GetSegmentId())

	vchannels, err := catalog.ListVChannel(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, vchannels, 1)
	assert.Equal(t, vchannel.GetVchannel(), vchannels[0].GetVchannel())
}

func TestCatalogRetainsClosedRecoveryMeta(t *testing.T) {
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	rootPath := "testCatalogRetainsClosedRecoveryMeta-" + uuid.New().String() + "/meta"
	kv := etcdkv.NewEtcdKV(etcdCli, rootPath)
	catalog := claimWriter(t, NewCataLog(kv), "p1", 1)
	ctx := context.Background()

	vchannels := map[string]*streamingpb.VChannelMeta{
		"vchannel-1": {
			Vchannel: "vchannel-1",
			State:    streamingpb.VChannelState_VCHANNEL_STATE_DROPPED,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 100,
				Partitions:   []*streamingpb.PartitionInfoOfVChannel{{PartitionId: 200}},
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{
					{
						Schema:             &schemapb.CollectionSchema{Name: "collection-1"},
						CheckpointTimeTick: 10,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
				},
			},
			CheckpointTimeTick: 100,
		},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{VChannels: vchannels}))

	loadedVChannels, err := catalog.ListVChannel(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, loadedVChannels, 1)
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, loadedVChannels[0].GetState())
	assert.Equal(t, uint64(100), loadedVChannels[0].GetCheckpointTimeTick())

	segments := map[int64]*streamingpb.SegmentAssignmentMeta{
		300: {
			CollectionId:       100,
			PartitionId:        200,
			SegmentId:          300,
			Vchannel:           "vchannel-1",
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			CheckpointTimeTick: 120,
		},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{SegmentAssignments: segments}))

	loadedSegments, err := catalog.ListSegmentAssignment(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, loadedSegments, 1)
	assert.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED, loadedSegments[0].GetState())
	assert.Equal(t, uint64(120), loadedSegments[0].GetCheckpointTimeTick())
}

func TestCatalogListVChannelRejectsMissingSchema(t *testing.T) {
	kv := mocks.NewMetaKv(t)
	vchannel := &streamingpb.VChannelMeta{
		Vchannel: "v1",
		State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 100,
		},
	}
	value, err := proto.Marshal(vchannel)
	require.NoError(t, err)
	kv.EXPECT().LoadWithPrefix(mock.Anything, buildVChannelPrefix("p1")).
		Return([]string{buildVChannelKey("p1", "v1")}, []string{string(value)}, nil)

	catalog := NewCataLog(kv)
	vchannels, err := catalog.ListVChannel(context.Background(), "p1")
	require.Error(t, err)
	assert.Nil(t, vchannels)
	assert.ErrorContains(t, err, "missing schemas")
}

func TestCatalogListVChannelRejectsMismatchedOwner(t *testing.T) {
	kv := mocks.NewMetaKv(t)
	vchannel := &streamingpb.VChannelMeta{
		Vchannel: "other",
		State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 100,
		},
	}
	vchannelValue, err := proto.Marshal(vchannel)
	require.NoError(t, err)
	schemaValue, err := proto.Marshal(&streamingpb.CollectionSchemaOfVChannel{
		Schema:             &schemapb.CollectionSchema{Name: "schema"},
		CheckpointTimeTick: 10,
	})
	require.NoError(t, err)
	kv.EXPECT().LoadWithPrefix(mock.Anything, buildVChannelPrefix("p1")).Return(
		[]string{
			buildVChannelKey("p1", "v1"),
			buildVChannelSchemaKey("p1", "v1", 10),
		},
		[]string{string(vchannelValue), string(schemaValue)},
		nil,
	)

	catalog := NewCataLog(kv)
	vchannels, err := catalog.ListVChannel(context.Background(), "p1")
	require.Error(t, err)
	assert.Nil(t, vchannels)
	assert.ErrorContains(t, err, "mismatched vchannel")
}

func TestCatalogRetainsTombstonedRecoveryMeta(t *testing.T) {
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	rootPath := "testCatalogRetainsTombstonedRecoveryMeta-" + uuid.New().String() + "/meta"
	kv := etcdkv.NewEtcdKV(etcdCli, rootPath)
	catalog := claimWriter(t, NewCataLog(kv), "p1", 1)
	ctx := context.Background()

	vchannels := map[string]*streamingpb.VChannelMeta{
		"vchannel-1": {
			Vchannel: "vchannel-1",
			State:    streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 100,
				Partitions: []*streamingpb.PartitionInfoOfVChannel{
					{
						PartitionId:        200,
						State:              streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED,
						CheckpointTimeTick: 120,
					},
				},
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{
					{
						Schema:             &schemapb.CollectionSchema{Name: "collection-1"},
						CheckpointTimeTick: 10,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
				},
			},
			CheckpointTimeTick: 100,
		},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{VChannels: vchannels}))

	loadedVChannels, err := catalog.ListVChannel(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, loadedVChannels, 1)
	assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED, loadedVChannels[0].GetState())
	assert.Equal(t, uint64(100), loadedVChannels[0].GetCheckpointTimeTick())
	require.Len(t, loadedVChannels[0].GetCollectionInfo().GetPartitions(), 1)
	assert.Equal(t, streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED, loadedVChannels[0].GetCollectionInfo().GetPartitions()[0].GetState())
	assert.Equal(t, uint64(120), loadedVChannels[0].GetCollectionInfo().GetPartitions()[0].GetCheckpointTimeTick())

	segments := map[int64]*streamingpb.SegmentAssignmentMeta{
		300: {
			CollectionId:       100,
			PartitionId:        200,
			SegmentId:          300,
			Vchannel:           "vchannel-1",
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED,
			CheckpointTimeTick: 120,
		},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{SegmentAssignments: segments}))

	loadedSegments, err := catalog.ListSegmentAssignment(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, loadedSegments, 1)
	assert.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED, loadedSegments[0].GetState())
	assert.Equal(t, uint64(120), loadedSegments[0].GetCheckpointTimeTick())
}

func TestCatalogDropsTombstonedRecoveryMeta(t *testing.T) {
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	rootPath := "testCatalogDropsTombstonedRecoveryMeta-" + uuid.New().String() + "/meta"
	kv := etcdkv.NewEtcdKV(etcdCli, rootPath)
	catalog := claimWriter(t, NewCataLog(kv), "p1", 1)
	ctx := context.Background()

	vchannels := map[string]*streamingpb.VChannelMeta{
		"vchannel-1": {
			Vchannel: "vchannel-1",
			State:    streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 100,
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{
					{
						Schema:             &schemapb.CollectionSchema{Name: "collection-1"},
						CheckpointTimeTick: 10,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
					{
						Schema:             &schemapb.CollectionSchema{Name: "collection-2"},
						CheckpointTimeTick: 20,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
				},
			},
			CheckpointTimeTick: 100,
		},
		"vchannel-2": {
			Vchannel:           "vchannel-2",
			CheckpointTimeTick: 30,
			State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 101,
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{
					{
						Schema:             &schemapb.CollectionSchema{Name: "collection-3"},
						CheckpointTimeTick: 30,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
				},
			},
		},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{VChannels: vchannels}))

	segments := map[int64]*streamingpb.SegmentAssignmentMeta{
		300: {
			SegmentId:          300,
			Vchannel:           "vchannel-1",
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED,
			CheckpointTimeTick: 120,
		},
		301: {
			SegmentId: 301,
			Vchannel:  "vchannel-2",
			State:     streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{SegmentAssignments: segments}))

	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
		RemovedVChannels:  vchannelsByName(vchannels, "vchannel-1"),
		RemovedSegmentIDs: []int64{300},
	}))

	loadedVChannels, err := catalog.ListVChannel(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, loadedVChannels, 1)
	assert.Equal(t, "vchannel-2", loadedVChannels[0].GetVchannel())

	loadedSegments, err := catalog.ListSegmentAssignment(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, loadedSegments, 1)
	assert.Equal(t, int64(301), loadedSegments[0].GetSegmentId())
}

func vchannelsByName(vchannels map[string]*streamingpb.VChannelMeta, names ...string) map[string]*streamingpb.VChannelMeta {
	selected := make(map[string]*streamingpb.VChannelMeta, len(names))
	for _, name := range names {
		selected[name] = vchannels[name]
	}
	return selected
}

func TestCatalogRejectsUnknownVChannelSchemaOnSave(t *testing.T) {
	catalog := &catalog{}
	vchannel := &streamingpb.VChannelMeta{
		Vchannel: "vchannel-1",
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 100,
			Schemas: []*streamingpb.CollectionSchemaOfVChannel{
				{
					Schema:             &schemapb.CollectionSchema{Name: "collection-1"},
					CheckpointTimeTick: 10,
					State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_UNKNOWN,
				},
			},
		},
	}

	removes, kvs, err := catalog.getRemovalAndSaveForVChannel("p1", vchannel)
	require.Error(t, err)
	assert.Nil(t, removes)
	assert.Nil(t, kvs)
	assert.ErrorContains(t, err, "unknown vchannel schema state")
}

func TestCatalogVChannel(t *testing.T) {
	catalog := newTestEtcdCatalog(t, "testCatalogVChannel")
	ctx := context.Background()

	channel1 := "p1"
	vchannels, err := catalog.ListVChannel(ctx, channel1)
	assert.Len(t, vchannels, 0)
	assert.NoError(t, err)

	vchannelMetas := map[string]*streamingpb.VChannelMeta{
		"vchannel-1": {
			Vchannel:           "vchannel-1",
			CheckpointTimeTick: 101,
			State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 100,
				Partitions: []*streamingpb.PartitionInfoOfVChannel{
					{
						PartitionId: 100,
					},
				},
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{
					{
						Schema: &schemapb.CollectionSchema{
							Name: "collection-1",
						},
						CheckpointTimeTick: 0,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
					{
						Schema: &schemapb.CollectionSchema{
							Name: "collection-2",
						},
						CheckpointTimeTick: 8,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
					{
						Schema: &schemapb.CollectionSchema{
							Name: "collection-3",
						},
						CheckpointTimeTick: 101,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
				},
			},
		},
		"vchannel-2": {
			Vchannel: "vchannel-2",
			State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 100,
				Partitions: []*streamingpb.PartitionInfoOfVChannel{
					{
						PartitionId: 100,
					},
				},
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{
					{
						Schema: &schemapb.CollectionSchema{
							Name: "collection-1",
						},
						CheckpointTimeTick: 0,
						State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					},
				},
			},
		},
	}

	err = catalog.SaveRecoverySnapshot(ctx, channel1, &metastore.WALRecoverySnapshot{VChannels: vchannelMetas})
	assert.NoError(t, err)

	vchannels, err = catalog.ListVChannel(ctx, channel1)
	assert.Len(t, vchannels, 2)
	assert.NoError(t, err)
	for _, vchannel := range vchannels {
		switch vchannel.Vchannel {
		case "vchannel-1":
			assert.Len(t, vchannel.CollectionInfo.Schemas, 3)
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].Schema.Name, "collection-1")
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].CheckpointTimeTick, uint64(0))
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].State, streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL)
			assert.Equal(t, vchannel.CollectionInfo.Schemas[1].Schema.Name, "collection-2")
			assert.Equal(t, vchannel.CollectionInfo.Schemas[1].CheckpointTimeTick, uint64(8))
			assert.Equal(t, vchannel.CollectionInfo.Schemas[1].State, streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL)
			assert.Equal(t, vchannel.CollectionInfo.Schemas[2].Schema.Name, "collection-3")
			assert.Equal(t, vchannel.CollectionInfo.Schemas[2].CheckpointTimeTick, uint64(101))
			assert.Equal(t, vchannel.CollectionInfo.Schemas[2].State, streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL)
		case "vchannel-2":
			assert.Len(t, vchannel.CollectionInfo.Schemas, 1)
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].Schema.Name, "collection-1")
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].CheckpointTimeTick, uint64(0))
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].State, streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL)
		}
	}

	vchannelMetas["vchannel-2"].State = streamingpb.VChannelState_VCHANNEL_STATE_DROPPED
	err = catalog.SaveRecoverySnapshot(ctx, channel1, &metastore.WALRecoverySnapshot{VChannels: vchannelMetas})
	assert.NoError(t, err)

	vchannels, err = catalog.ListVChannel(ctx, channel1)
	assert.Len(t, vchannels, 2)
	assert.NoError(t, err)
	for _, vchannel := range vchannels {
		switch vchannel.Vchannel {
		case "vchannel-1":
			assert.Len(t, vchannel.CollectionInfo.Schemas, 3)
		case "vchannel-2":
			assert.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, vchannel.GetState())
			assert.Len(t, vchannel.CollectionInfo.Schemas, 1)
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].Schema.Name, "collection-1")
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].CheckpointTimeTick, uint64(0))
			assert.Equal(t, vchannel.CollectionInfo.Schemas[0].State, streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL)
		}
	}
}

func TestCatalogSalvageCheckpoint(t *testing.T) {
	ctx := context.Background()

	t.Run("get_success", func(t *testing.T) {
		kv := mocks.NewMetaKv(t)
		catalog := NewCataLog(kv)

		cp := &commonpb.ReplicateCheckpoint{
			ClusterId: "source-cluster",
			Pchannel:  "source-cluster-rootcoord-dml_0",
		}
		cpBytes, err := proto.Marshal(cp)
		assert.NoError(t, err)

		kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(
			[]string{"streamingnode-meta/wal/p1/salvage-checkpoint/source-cluster"},
			[]string{string(cpBytes)},
			nil,
		)
		checkpoints, err := catalog.GetSalvageCheckpoint(ctx, "p1")
		assert.NoError(t, err)
		assert.Len(t, checkpoints, 1)
		assert.Equal(t, "source-cluster", checkpoints[0].ClusterId)
		assert.Equal(t, "source-cluster-rootcoord-dml_0", checkpoints[0].Pchannel)
	})

	t.Run("get_load_error", func(t *testing.T) {
		kv := mocks.NewMetaKv(t)
		catalog := NewCataLog(kv)

		kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(nil, nil, errors.New("etcd error"))
		checkpoints, err := catalog.GetSalvageCheckpoint(ctx, "p1")
		assert.Error(t, err)
		assert.Nil(t, checkpoints)
	})

	t.Run("get_unmarshal_error", func(t *testing.T) {
		kv := mocks.NewMetaKv(t)
		catalog := NewCataLog(kv)

		kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(
			[]string{"key"},
			[]string{"invalid-proto-bytes"},
			nil,
		)
		checkpoints, err := catalog.GetSalvageCheckpoint(ctx, "p1")
		assert.Error(t, err)
		assert.Nil(t, checkpoints)
	})

	t.Run("get_empty", func(t *testing.T) {
		kv := mocks.NewMetaKv(t)
		catalog := NewCataLog(kv)

		kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(nil, nil, nil)
		checkpoints, err := catalog.GetSalvageCheckpoint(ctx, "p1")
		assert.NoError(t, err)
		assert.Empty(t, checkpoints)
	})

	t.Run("get_multiple_clusters", func(t *testing.T) {
		kv := mocks.NewMetaKv(t)
		catalog := NewCataLog(kv)

		cp1 := &commonpb.ReplicateCheckpoint{ClusterId: "cluster-a"}
		cp2 := &commonpb.ReplicateCheckpoint{ClusterId: "cluster-b"}
		bytes1, _ := proto.Marshal(cp1)
		bytes2, _ := proto.Marshal(cp2)

		kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).Return(
			[]string{"key1", "key2"},
			[]string{string(bytes1), string(bytes2)},
			nil,
		)
		checkpoints, err := catalog.GetSalvageCheckpoint(ctx, "p1")
		assert.NoError(t, err)
		assert.Len(t, checkpoints, 2)
	})
}

// TestCatalogSaveRecoverySnapshotRoundTrip persists a full recovery snapshot -
// segment assignments, vchannels, salvage checkpoint and the consume
// checkpoint (the commit marker) - in one compound write, then reads every
// part back through its own accessor. This is the end-to-end replacement for
// the removed per-category SaveSegmentAssignments / SaveVChannels /
// SaveSalvageCheckpoint writers.
func TestCatalogSaveRecoverySnapshotRoundTrip(t *testing.T) {
	catalog := newTestEtcdCatalog(t, "testCatalogSnapshot")
	ctx := context.Background()
	pchannel := "p1"

	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, pchannel, &metastore.WALRecoverySnapshot{
		ConsumeCheckpoint: &streamingpb.WALCheckpoint{TimeTick: 1, Term: 1},
	}))

	err := catalog.SaveRecoverySnapshot(ctx, pchannel, &metastore.WALRecoverySnapshot{
		SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{
			1: {SegmentId: 1, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING},
		},
		VChannels: map[string]*streamingpb.VChannelMeta{
			"vchannel-1": {
				Vchannel:           "vchannel-1",
				CheckpointTimeTick: 1,
				State:              streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: 100,
					Schemas: []*streamingpb.CollectionSchemaOfVChannel{
						{
							Schema:             &schemapb.CollectionSchema{Name: "collection-1"},
							CheckpointTimeTick: 1,
							State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
						},
					},
				},
			},
		},
		SalvageCheckpoint: &commonpb.ReplicateCheckpoint{ClusterId: "cluster-a", Pchannel: "p1-rootcoord-dml_0"},
		ConsumeCheckpoint: &streamingpb.WALCheckpoint{
			TimeTick: 42,
			Term:     1,
			// Latest control state and its own applied frontier persist together.
			ControlCheckpointTimeTick: 55,
			AlterWalState:             &streamingpb.AlterWALState{Stage: streamingpb.AlterWALStage_FLUSHING},
		},
	})
	assert.NoError(t, err)

	segments, err := catalog.ListSegmentAssignment(ctx, pchannel)
	assert.NoError(t, err)
	assert.Len(t, segments, 1)
	assert.Equal(t, int64(1), segments[0].GetSegmentId())

	vchannels, err := catalog.ListVChannel(ctx, pchannel)
	assert.NoError(t, err)
	assert.Len(t, vchannels, 1)
	assert.Equal(t, "vchannel-1", vchannels[0].GetVchannel())
	assert.Len(t, vchannels[0].GetCollectionInfo().GetSchemas(), 1)

	salvage, err := catalog.GetSalvageCheckpoint(ctx, pchannel)
	assert.NoError(t, err)
	assert.Len(t, salvage, 1)
	assert.Equal(t, "cluster-a", salvage[0].GetClusterId())

	checkpoint, err := catalog.GetConsumeCheckpoint(ctx, pchannel)
	assert.NoError(t, err)
	assert.NotNil(t, checkpoint)
	assert.Equal(t, uint64(42), checkpoint.GetTimeTick())
	assert.Equal(t, uint64(55), checkpoint.GetControlCheckpointTimeTick())
	assert.Equal(t, streamingpb.AlterWALStage_FLUSHING, checkpoint.GetAlterWalState().GetStage())
}

func TestBuildPrefixAndKey(t *testing.T) {
	// Prefix functions
	assert.Equal(t, "streamingnode-meta/wal/p1/", buildWALPrefix("p1"))
	assert.Equal(t, "streamingnode-meta/wal/p2/", buildWALPrefix("p2"))

	assert.Equal(t, "streamingnode-meta/wal/p1/segment-assign/", buildSegmentAssignmentPrefix("p1"))
	assert.Equal(t, "streamingnode-meta/wal/p2/segment-assign/", buildSegmentAssignmentPrefix("p2"))

	assert.Equal(t, "streamingnode-meta/wal/p1/vchannel/", buildVChannelPrefix("p1"))
	assert.Equal(t, "streamingnode-meta/wal/p2/vchannel/", buildVChannelPrefix("p2"))

	assert.Equal(t, "streamingnode-meta/wal/p1/salvage-checkpoint/", buildSalvageCheckpointPrefix("p1"))
	assert.Equal(t, "streamingnode-meta/wal/p2/salvage-checkpoint/", buildSalvageCheckpointPrefix("p2"))

	// Key functions
	assert.Equal(t, "streamingnode-meta/wal/p1/segment-assign/1", buildSegmentAssignmentKey("p1", 1))
	assert.Equal(t, "streamingnode-meta/wal/p2/segment-assign/2", buildSegmentAssignmentKey("p2", 2))

	assert.Equal(t, "streamingnode-meta/wal/p1/vchannel/v1", buildVChannelKey("p1", "v1"))
	assert.Equal(t, "streamingnode-meta/wal/p2/vchannel/v2", buildVChannelKey("p2", "v2"))
	assert.Equal(t, "streamingnode-meta/wal/p1/vchannel/v1/schema/100", buildVChannelSchemaKey("p1", "v1", 100))
	assert.Equal(t, "streamingnode-meta/wal/p2/vchannel/v2/schema/200", buildVChannelSchemaKey("p2", "v2", 200))

	assert.Equal(t, "streamingnode-meta/wal/p1/consume-checkpoint", buildConsumeCheckpointKey("p1"))
	assert.Equal(t, "streamingnode-meta/wal/p2/consume-checkpoint", buildConsumeCheckpointKey("p2"))

	assert.Equal(t, "streamingnode-meta/wal/p1/salvage-checkpoint/cluster-a", buildSalvageCheckpointPath("p1", "cluster-a"))
	assert.Equal(t, "streamingnode-meta/wal/p2/salvage-checkpoint/cluster-b", buildSalvageCheckpointPath("p2", "cluster-b"))
	assert.Equal(t, "streamingnode-meta/wal/p1/qv/", buildQueryViewPrefix("p1"))
}

func TestTombstoneGCRevisionChangeBetweenChunks(t *testing.T) {
	const name = "p"
	ctx := t.Context()
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	topology := streamingcoord.NewReplicaTopologyCatalog(store)
	r7 := &streamingpb.WALReplicaTopology{Pchannel: name, Revision: 7, WriterTerm: 4, WriterReplicaId: 1}
	require.NoError(t, topology.Save(ctx, nil, r7))
	r8 := proto.CloneOf(r7)
	r8.Revision++
	catalog := claimWriter(t, NewCataLog(store), name, 4)
	cp := &streamingpb.WALCheckpoint{Term: 4, TimeTick: 130}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp}))
	vc := &streamingpb.VChannelMeta{Vchannel: "v1", CheckpointTimeTick: 100, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{}, State: streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED}
	for tick := uint64(1); tick <= 6; tick++ {
		vc.CollectionInfo.Schemas = append(vc.CollectionInfo.Schemas, &streamingpb.CollectionSchemaOfVChannel{CheckpointTimeTick: tick, Schema: &schemapb.CollectionSchema{}, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL})
	}
	vcs := map[string]*streamingpb.VChannelMeta{"v1": vc}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp, VChannels: vcs}))
	cleanup := &metastore.WALRecoverySnapshot{CleanupRevision: 7, ConsumeCheckpoint: cp, RemovedVChannels: vcs}
	limit := mockey.Mock(mockey.GetMethod(store, "MaxTxnOps")).Return(2).Build()
	defer limit.UnPatch()
	// Interpose on the guarded writer only. The topology update remains a real
	// etcd transaction, ordered after the first removal and before the second.
	var write func(*recoverySnapshotKV, context.Context, map[string]string, []string, ...predicates.Predicate) error
	chunks := 0
	patch := mockey.Mock((*recoverySnapshotKV).MultiSaveAndRemove).Origin(&write).To(func(k *recoverySnapshotKV, ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
		err := write(k, ctx, saves, removals, preds...)
		if len(removals) > 0 && err == nil {
			chunks++
			if chunks == 1 {
				require.NoError(t, topology.Save(ctx, r7, r8))
			}
		}
		return err
	}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, catalog.SaveRecoverySnapshot(ctx, name, cleanup), metastore.ErrStaleCleanupRevision)
	require.Equal(t, 1, chunks)
	remaining, err := catalog.ListVChannel(ctx, name)
	require.NoError(t, err)
	require.Len(t, remaining, 1)
	require.Len(t, remaining[0].CollectionInfo.Schemas, 4)
	// A fresh owner can finish from the surviving base without remembering the old batch.
	cleanup.CleanupRevision = 8
	cleanup.RemovedVChannels = map[string]*streamingpb.VChannelMeta{"v1": remaining[0]}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, name, cleanup))
	keys, _, err := store.LoadWithPrefix(ctx, buildVChannelPrefix(name))
	require.NoError(t, err)
	require.Empty(t, keys)
	claimWriter(t, catalog, name, 5)
	require.ErrorIs(t, catalog.SaveRecoverySnapshot(ctx, name, cleanup), metastore.ErrRecoveryWriterFenced)
}

func TestReplicaGCRewritesEmbeddedTombstonesUnderRevision(t *testing.T) {
	ctx := t.Context()
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	topo := streamingcoord.NewReplicaTopologyCatalog(store)
	cp := &streamingpb.WALCheckpoint{TimeTick: 60, Term: 2}
	catalog := NewCataLog(store)
	gc := &metastore.WALRecoverySnapshot{CleanupRevision: 7, ConsumeCheckpoint: cp}
	require.Error(t, catalog.SaveRecoverySnapshot(ctx, "p", gc), "GC cannot establish writer ownership")
	catalog = claimWriter(t, catalog, "p", 2)
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p", &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp}))
	partition := &streamingpb.PartitionInfoOfVChannel{PartitionId: 10, CheckpointTimeTick: 25, State: streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED}
	old := &streamingpb.CollectionSchemaOfVChannel{Schema: &schemapb.CollectionSchema{Version: 1}, CheckpointTimeTick: 5, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL}
	latest := proto.CloneOf(old)
	latest.CheckpointTimeTick = 30
	latest.Schema.Version++
	vc := &streamingpb.VChannelMeta{Vchannel: "v", CheckpointTimeTick: 50, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{Partitions: []*streamingpb.PartitionInfoOfVChannel{partition}, Schemas: []*streamingpb.CollectionSchemaOfVChannel{old, latest}}}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p", &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp, VChannels: map[string]*streamingpb.VChannelMeta{"v": vc}}))
	mark := proto.CloneOf(old)
	mark.State = streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_DROPPED
	next := proto.CloneOf(vc)
	next.CollectionInfo.Partitions = nil
	gc.MarkedSchemas = map[string][]*streamingpb.CollectionSchemaOfVChannel{"v": {mark}}
	gc.VChannelBaseMetas = map[string]*streamingpb.VChannelMeta{"v": next}
	require.ErrorIs(t, catalog.SaveRecoverySnapshot(ctx, "p", gc), metastore.ErrStaleCleanupRevision)
	vcs, err := catalog.ListVChannel(ctx, "p")
	require.NoError(t, err)
	require.True(t, proto.Equal(vc, vcs[0]))
	require.NoError(t, topo.Save(ctx, nil, &streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 7}))
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p", gc))
	next.CollectionInfo.Schemas[0] = mark
	vcs, err = catalog.ListVChannel(ctx, "p")
	require.NoError(t, err)
	require.True(t, proto.Equal(next, vcs[0]))
	gc.MarkedSchemas = nil
	gc.VChannelBaseMetas = nil
	gc.RemovedVChannelSchemas = map[string][]uint64{"v": {5}}
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p", gc))
	vcs, err = catalog.ListVChannel(ctx, "p")
	require.NoError(t, err)
	require.Len(t, vcs[0].CollectionInfo.Schemas, 1)
	// Corrupt stored metadata and unserializable planned writes cannot be acknowledged.
	gc.MarkedSchemas = map[string][]*streamingpb.CollectionSchemaOfVChannel{"v": {{Schema: &schemapb.CollectionSchema{Name: "\xff"}}}}
	require.ErrorIs(t, catalog.SaveRecoverySnapshot(ctx, "p", gc), merr.ErrSerializationFailed)
	gc.MarkedSchemas = nil
	gc.VChannelBaseMetas = map[string]*streamingpb.VChannelMeta{"v": {Vchannel: "\xff", CollectionInfo: &streamingpb.CollectionInfoOfVChannel{}}}
	require.ErrorIs(t, catalog.SaveRecoverySnapshot(ctx, "p", gc), merr.ErrSerializationFailed)
	require.NoError(t, store.Save(ctx, buildConsumeCheckpointKey("p"), "\xff"))
	gc.VChannelBaseMetas = nil
	require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p", gc), "GC depends only on topology and writer term")
}
