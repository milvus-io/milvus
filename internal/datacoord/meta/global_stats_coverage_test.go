package meta

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func projectedGlobal(t *testing.T, m *Meta, key model.GlobalStatsKey) *viewpb.GlobalStatsInfo {
	t.Helper()
	segments := func() []*SegmentInfo { return m.unstagedProjectionSegments(key.CollectionID) }
	for _, info := range m.globalStatsSnapshotLocked(key.CollectionID, segments, nil, nil) {
		if model.GlobalStatsRefFromProto(info.Ref).Key == key {
			return info
		}
	}
	t.Fatalf("missing Global %v", key)
	return nil
}

func TestGlobalStatsRegistrationGate(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	gate := &Params.DataCoordCfg.EnableGlobalStats
	previous := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(previous) })
	catalog := datacoord.NewCatalog(kv, "")
	store := NewMetaStoreWithCollections(catalog, 10)
	key := globalStatsTestKey
	schema := GlobalStatsTestSchema(key.FieldID)
	coll := &CollectionInfo{ID: 10, VChannelNames: []string{key.VChannel}, Partitions: []int64{20}, Schema: schema}
	store.PutCollection(coll)
	recoverMeta := func() *Meta {
		mt, err := NewMeta(ctx, catalog, nil, store, nil, NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(mt.CloseManifestCommitExecutor)
		return mt
	}
	mt := recoverMeta()
	heads, err := mt.EnsureGlobalStats(10, coll.VChannelNames, schema)
	require.NoError(t, err)
	require.Empty(t, heads)
	require.Empty(t, mt.GlobalStatsDiffTargets(10, key.VChannel, []int64{key.FieldID}, []int64{11}))
	targets, err := mt.GlobalStatsWriteTargets(10, coll.VChannelNames, schema)
	require.NoError(t, err)
	require.Empty(t, targets)
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 11, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
		Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: key.FieldID, Binlogs: []*datapb.Binlog{{LogID: 211}}}},
	})))
	gate.SwapTempValue("true")
	heads, err = mt.EnsureGlobalStats(10, coll.VChannelNames, schema)
	require.NoError(t, err)
	require.Len(t, heads, 1)
	require.Equal(t, []int64{11}, projectedGlobal(t, mt, key).LegacyPartitions[0].SegmentIds)
	targets, err = mt.GlobalStatsWriteTargets(10, coll.VChannelNames, schema)
	require.NoError(t, err)
	require.Equal(t, []*datapb.GlobalStatsDiffTarget{{FieldId: key.FieldID, Format: model.GlobalStatsFormatMap}}, targets)
	targets, err = mt.GlobalStatsWriteTargets(10, []string{key.VChannel, "pending"}, schema)
	require.NoError(t, err)
	require.Empty(t, targets, "a shared Import plan must work on every output channel")
	other := key
	other.VChannel = "other"
	mt.globalStats.put(&model.GlobalStatsInfo{Key: other, Format: "other"})
	targets, err = mt.GlobalStatsWriteTargets(10, []string{other.VChannel}, schema)
	require.NoError(t, err)
	require.Empty(t, targets, "an unsupported format cannot request a map")

	gate.SwapTempValue("false")
	recovered := recoverMeta()
	require.Equal(t, []int64{11}, projectedGlobal(t, recovered, key).LegacyPartitions[0].SegmentIds)
	heads, err = recovered.EnsureGlobalStats(10, coll.VChannelNames, GlobalStatsTestSchema(key.FieldID, 101))
	require.NoError(t, err)
	require.Len(t, heads, 1, "only the previously persisted field stays active")
	require.Equal(t, key, heads[0].Key)
}

func TestEmptyGlobalStatsRegistrationSurvivesClosedGate(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	gate := &Params.DataCoordCfg.EnableGlobalStats
	previous := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(previous) })
	catalog := datacoord.NewCatalog(kv, "")
	store := NewMetaStoreWithCollections(catalog, 10)
	key := globalStatsTestKey
	coll := &CollectionInfo{ID: 10, VChannelNames: []string{key.VChannel}, Partitions: []int64{20}, Schema: GlobalStatsTestSchema(key.FieldID)}
	store.PutCollection(coll)
	mt, err := NewMeta(ctx, catalog, nil, store, nil, NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(mt.CloseManifestCommitExecutor)
	seedGlobalStatsSegment(t, mt, 11)
	// A writer can only receive a target after registration has committed.
	_, applied, err := flushGlobalStats(ctx, mt, 11)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.False(t, applied)
	gate.SwapTempValue("true")
	kv.failBefore = 1
	_, err = mt.EnsureGlobalStats(10, coll.VChannelNames, coll.Schema)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, mt.globalStats.get(key))
	heads, err := mt.EnsureGlobalStats(10, coll.VChannelNames, coll.Schema)
	require.NoError(t, err)
	require.Len(t, heads, 1)
	require.Zero(t, heads[0].Version)
	keys, _, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.True(t, strings.HasSuffix(keys[0], "/info"))

	// No DataView or diff was published before restart.
	gate.SwapTempValue("false")
	recovered, err := NewMeta(ctx, catalog, nil, store, nil, NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(recovered.CloseManifestCommitExecutor)
	require.Equal(t, heads[0], recovered.globalStats.get(key))
	refs, applied, err := flushGlobalStats(ctx, recovered, 11)
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, []model.GlobalStatsRef{{Key: key, Version: 1}}, refs)
	// Missing version is valid only for a registered, empty instance.
	require.NoError(t, kv.Remove(ctx, strings.TrimSuffix(keys[0], "info")+"version"))
	_, err = metastore.ListGlobalStats(ctx, catalog)
	require.Error(t, err)
}

func TestGlobalStatsRegistrationWaitsForTruncate(t *testing.T) {
	kv := newGlobalStatsTestKV()
	kv.limit = 2
	m := newGlobalStatsTestMeta(t, t.Context(), kv)
	coll := *m.GetCollection(10)
	coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionOnTruncatingKey, Value: "1"}}
	coll.Schema = GlobalStatsTestSchema(100, 101)
	m.MetaStore.PutCollection(&coll)
	require.NoError(t, m.restoreGlobalCoverage())
	require.NotNil(t, m.globalStats.get(globalStatsTestKey))
	_, err := m.EnsureGlobalStats(10, coll.VChannelNames, coll.Schema)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	key := globalStatsTestKey
	key.FieldID = 101
	require.Nil(t, m.globalStats.get(key))

	published := coll
	published.Properties = nil
	published.LastTruncateTimeTicks = map[string]uint64{key.VChannel: 1000}
	m.MetaStore.PutCollection(&published)
	_, err = m.EnsureGlobalStats(10, coll.VChannelNames, coll.Schema)
	require.NoError(t, err)
	require.EqualValues(t, 1000, m.globalStats.get(key).TruncateTT)
	require.Zero(t, m.globalStats.get(key).Version)

	require.NoError(t, m.ResetBM25Stats(t.Context(), 10))
	key.GlobalID++
	stored, err := loadGlobalStats(t.Context(), m.Catalog)
	require.NoError(t, err)
	head := stored.get(key)
	require.NotNil(t, head)
	require.EqualValues(t, 1000, head.TruncateTT)
	require.Zero(t, head.Version)
	require.NoError(t, model.ValidateGlobalStatsLoadInfo(head.IntoProto()))
}

func TestGlobalStatsExternalCollectionKeepsSegmentStats(t *testing.T) {
	m := newGlobalStatsTestMeta(t, t.Context(), newGlobalStatsTestKV())
	coll := &CollectionInfo{ID: 11, VChannelNames: []string{"extra"}, Schema: GlobalStatsTestSchema(100)}
	coll.Schema.Fields[0].ExternalField = "text"
	heads, err := m.EnsureGlobalStats(coll.ID, coll.VChannelNames, coll.Schema)
	require.NoError(t, err)
	require.Empty(t, heads)
	m.MetaStore.PutCollection(coll)
	require.NoError(t, m.restoreGlobalCoverage())
	require.False(t, m.HasGlobalStats(coll.ID, "extra"))
	require.ErrorIs(t, m.ResetBM25Stats(t.Context(), coll.ID), merr.ErrOperationNotSupported)
}

func TestGlobalStatsRegistrationDuringEmptyGroupPublish(t *testing.T) {
	ctx := t.Context()
	gate := &Params.DataCoordCfg.EnableGlobalStats
	prev := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(prev) })
	catalog := datacoord.NewCatalog(newGlobalStatsTestKV(), "")
	store := NewMetaStoreWithCollections(catalog, 10)
	coll := &CollectionInfo{ID: 10, Partitions: []int64{20}, VChannelNames: []string{"ch"}, Schema: GlobalStatsTestSchema(100)}
	store.PutCollection(coll)
	m, err := NewMeta(ctx, catalog, nil, store, nil, NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	dv, err := dataview.RecoverManager(ctx, catalog, func(context.Context, int64) (bool, error) {
		return true, nil
	}, m.LoadableProjection, nil, nil)
	require.NoError(t, err)
	m.DataViewManager = dv
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: coll.VChannelNames})
	require.NoError(t, err)
	old, err := dv.Latest(ctx, 10)
	require.NoError(t, err)
	defer old.Deref()
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 11, CollectionID: 10, PartitionID: 20, InsertChannel: "ch", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
	})))
	group, _, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 101, Source: model.SegmentChangeSourceImportJob, SourceJobID: 90, CollectionID: 10, VChannel: "ch", NewSegmentIDs: []int64{11},
	}, true)
	require.NoError(t, err)
	group.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, group))
	// Force first registration between Prepare and the group visibility write.
	gate.SwapTempValue("true")
	alloc := NewMockAllocator(t)
	err = m.PublishGroup(ctx, group, alloc, func(*UpdateSegmentPack) bool {
		_, err := m.EnsureGlobalStats(10, coll.VChannelNames, coll.Schema)
		require.NoError(t, err)
		return true
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 101).State)
	require.Empty(t, old.DataView().GetGlobalStatsLoadInfo())
	require.NoError(t, m.PublishGroup(ctx, group, alloc))
	current, err := dv.Latest(ctx, 10)
	require.NoError(t, err)
	defer current.Deref()
	require.Len(t, current.DataView().GetGlobalStatsLoadInfo(), 1)
	require.Greater(t, current.Version().GetCompactVersion(), old.Version().GetCompactVersion())
	require.Empty(t, old.DataView().GetGlobalStatsLoadInfo())
}

func TestGlobalStatsPendingFieldAcrossSealRecoveryAndView(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	coll := m.GetCollection(10)
	target := GlobalStatsTestSchema(100, 101)
	target.Version = coll.Schema.GetVersion() + 1
	prepare := func(context.Context, int64, *schemapb.CollectionSchema) (*schemapb.CollectionSchema, error) {
		return target, nil
	}
	m.PreparationSchema = prepare
	_, err := m.EnsureGlobalStats(10, coll.VChannelNames, target)
	require.NoError(t, err)
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 11, CollectionID: 10, PartitionID: 20, InsertChannel: globalStatsTestKey.VChannel,
		State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1, NumOfRows: 1, SchemaVersion: target.Version,
		Bm25Statslogs: []*datapb.FieldBinlog{
			{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 210}}},
			{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 211}}},
		},
	})))
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(11, commonpb.SegmentState_Flushed)))
	key := globalStatsTestKey
	key.FieldID = 101
	require.Equal(t, []int64{11}, projectedGlobal(t, m, key).LegacyPartitions[0].SegmentIds)

	recovered, err := NewMetaWithPrefetch(ctx, m.Catalog, nil, m.MetaStore, nil, NoDomainMetas, nil, prepare)
	require.NoError(t, err)
	t.Cleanup(recovered.CloseManifestCommitExecutor)
	require.Equal(t, projectedGlobal(t, m, key), projectedGlobal(t, recovered, key))
	segments := func() []*SegmentInfo { return recovered.unstagedProjectionSegments(10) }
	require.Len(t, recovered.globalStatsSnapshotLocked(10, segments, nil, nil), 2)
	// A logical DROP still has to serve the published schema until publication.
	recovered.MetaStore.PutCollection(&CollectionInfo{ID: 10, Schema: target, VChannelNames: coll.VChannelNames, Partitions: coll.Partitions})
	target = GlobalStatsTestSchema(100)
	target.Version = 2
	require.Len(t, recovered.globalStatsSnapshotLocked(10, segments, nil, nil), 2)
}

func TestOldCompactionMovesPendingFieldGapToOutput(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	coll := m.GetCollection(10)
	key := globalStatsTestKey
	inputs := []int64{11, 12}
	for _, id := range inputs {
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
		})))
	}
	task := &datapb.CompactionTask{
		PlanID: 42, CollectionID: 10, PartitionID: 20, Channel: key.VChannel,
		Type: datapb.CompactionType_MixCompaction, Schema: coll.Schema, InputSegments: inputs,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 13, End: 14},
	}
	target := GlobalStatsTestSchema(100, 101)
	target.Version = coll.Schema.GetVersion() + 1
	m.PreparationSchema = func(context.Context, int64, *schemapb.CollectionSchema) (*schemapb.CollectionSchema, error) {
		return target, nil
	}
	_, err := m.EnsureGlobalStats(10, coll.VChannelNames, target)
	require.NoError(t, err)
	pending := key
	pending.FieldID = 101
	old := projectedGlobal(t, m, pending)
	require.Equal(t, []int64{11, 12}, old.LegacyPartitions[0].SegmentIds)

	// Only the original field was requested and covered by the worker.
	result := &datapb.CompactionPlanResult{
		Segments: []*datapb.CompactionSegment{{SegmentID: 13, NumOfRows: 2}},
		GlobalStats: []*datapb.GlobalStatsDelta{{
			FieldId: 100, Format: "map", TargetGlobalIds: []int64{1}, MergedInputSegmentIds: inputs,
		}},
	}
	_, err = m.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	require.True(t, m.globalStats.isMerged(m.globalStats.get(key), 13))
	next := projectedGlobal(t, m, pending)
	require.Equal(t, old.Ref, next.Ref, "an uncovered replacement does not change the Global")
	require.Equal(t, []int64{13}, next.LegacyPartitions[0].SegmentIds)
	require.Equal(t, []int64{11, 12}, old.LegacyPartitions[0].SegmentIds)
	require.Empty(t, m.globalStats.coverage(pending))
}

func TestFirstGlobalRegisteredDuringOldCompactionCommit(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	gate := &Params.DataCoordCfg.EnableGlobalStats
	previous := gate.SwapTempValue("true")
	t.Cleanup(func() { gate.SwapTempValue(previous) })
	key := globalStatsTestKey
	catalog := datacoord.NewCatalog(kv, "")
	store := NewMetaStoreWithCollections(catalog, 10)
	coll := &CollectionInfo{ID: 10, VChannelNames: []string{key.VChannel}, Partitions: []int64{20}, Schema: GlobalStatsTestSchema()}
	store.PutCollection(coll)
	m, err := NewMeta(ctx, catalog, nil, store, nil, NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	task := &datapb.CompactionTask{
		Type: datapb.CompactionType_MixCompaction, PlanID: 42, CollectionID: 10,
		PartitionID: 20, Channel: key.VChannel, Schema: coll.Schema, InputSegments: []int64{11, 12},
	}
	for _, id := range task.InputSegments {
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
		})))
	}
	var before *viewpb.GlobalStatsInfo
	kv.beforeWrite = func() {
		target := GlobalStatsTestSchema(100)
		target.Version = 1
		m.PreparationSchema = func(context.Context, int64, *schemapb.CollectionSchema) (*schemapb.CollectionSchema, error) {
			return target, nil
		}
		_, err := m.EnsureGlobalStats(10, coll.VChannelNames, target)
		require.NoError(t, err)
		before = projectedGlobal(t, m, key)
	}
	_, err = m.CompleteCompactionMutation(ctx, task, &datapb.CompactionPlanResult{
		Segments: []*datapb.CompactionSegment{{SegmentID: 13, NumOfRows: 2}},
	})
	require.NoError(t, err)
	require.NotNil(t, before)
	after := projectedGlobal(t, m, key)
	require.Zero(t, after.Ref.Field.Version)
	require.Equal(t, before.Ref, after.Ref)
	require.Equal(t, []int64{11, 12}, before.LegacyPartitions[0].SegmentIds)
	require.Equal(t, []int64{13}, after.LegacyPartitions[0].SegmentIds)
}

func TestGlobalStatsRecoveryKeepsV0ForUncoveredSegment(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	key := globalStatsTestKey
	m := newGlobalStatsTestMeta(t, ctx, kv)
	require.Zero(t, m.globalStats.get(key).Version)

	// The first legacy seal has no Global KV to replay.
	require.NoError(t, m.Catalog.Update(ctx, metastore.AddSegment(&datapb.SegmentInfo{
		ID: 11, CollectionID: key.CollectionID, PartitionID: 20, InsertChannel: key.VChannel,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
	})...))
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	head := recovered.globalStats.get(key)
	require.Zero(t, head.Version)
	load := projectedGlobal(t, recovered, key)
	require.Equal(t, []int64{11}, load.LegacyPartitions[0].SegmentIds)
	require.NoError(t, model.ValidateGlobalStatsLoadInfo(load))
	saved, err := metastore.ListGlobalStats(ctx, recovered.Catalog)
	require.NoError(t, err)
	require.Len(t, saved, 1)
	require.Equal(t, head.Version, saved[0].Version)
	require.Equal(t, head, newGlobalStatsTestMeta(t, ctx, kv).globalStats.get(key))
}

func TestGlobalLegacyBootstrapAndRetirement(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	catalog := datacoord.NewCatalog(kv, "")
	key := globalStatsTestKey
	add := func(id, partition int64, state commonpb.SegmentState) {
		require.NoError(t, catalog.Update(ctx, metastore.AddSegment(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, InsertChannel: key.VChannel, PartitionID: partition, State: state, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
			Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: id + 1000}}}},
		})...))
	}
	add(1, 20, commonpb.SegmentState_Flushed)
	add(2, 21, commonpb.SegmentState_Flushed)
	add(3, 20, commonpb.SegmentState_Dropped)
	add(4, 21, commonpb.SegmentState_Growing)
	// Simulate upgrading a channel whose only data predates Global.
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	legacy := projectedGlobal(t, m, key)
	require.Zero(t, legacy.Ref.Field.Version)
	require.Empty(t, legacy.Partitions)
	require.Equal(t, []*viewpb.GlobalStatsLegacyPartition{
		{PartitionId: 20, SegmentIds: []int64{1}},
		{PartitionId: 21, SegmentIds: []int64{2}},
	}, legacy.LegacyPartitions)
	keys, _, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
	require.NoError(t, err)
	require.Len(t, keys, 2, "only one registration per field")
	other := key
	other.FieldID = 101
	require.Equal(t, legacy.LegacyPartitions, projectedGlobal(t, m, other).LegacyPartitions)
	m = newGlobalStatsTestMeta(t, ctx, kv, 101)
	require.Equal(t, legacy, projectedGlobal(t, m, key))
	head := m.globalStats.get(key)
	for range 2 {
		require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(4, commonpb.SegmentState_Flushed)))
		require.Same(t, head, m.globalStats.get(key))
		require.Equal(t, []int64{2, 4}, projectedGlobal(t, m, key).LegacyPartitions[1].SegmentIds)
	}
	require.NoError(t, m.CommitPartitionDrop(ctx, &model.Partition{CollectionID: 10, PartitionID: 20, State: etcdpb.PartitionState_PartitionDropping}, func() {
		coll := *m.GetCollection(10)
		coll.Partitions = []int64{21, 30}
		m.MetaStore.PutCollection(&coll)
	}))
	require.Equal(t, []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 21, SegmentIds: []int64{2, 4}}}, projectedGlobal(t, m, key).LegacyPartitions)
	require.Empty(t, m.globalStats.get(key).DroppedPartitions, "no partition baseline needs to be subtracted")
	require.Equal(t, []int64{1}, legacy.LegacyPartitions[0].SegmentIds, "old View keeps its own projection")
	require.NoError(t, m.TruncateChannelByTime(ctx, 10, key.VChannel, 100))
	require.Empty(t, projectedGlobal(t, m, key).LegacyPartitions)
}

func TestRestoreGlobalCoverageUsesSegmentMetadataAndMarkers(t *testing.T) {
	m := newGlobalStatsTestMeta(t, t.Context(), newGlobalStatsTestKV(), 101, 102, 103, 104)
	// Each field has its own serving map. Field 102 has no persisted head yet.
	m.globalStats = newGlobalStatsMeta()
	m.Segments.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 10, InsertChannel: globalStatsTestKey.VChannel, PartitionID: 20,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1, CommitTimestamp: 10,
		StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("files/insert_log/10/20/1", 2),
	}))
	add := func(field int64, cutoff uint64) *model.GlobalStatsInfo {
		key := globalStatsTestKey
		key.FieldID = field
		info := &model.GlobalStatsInfo{Key: key, Format: model.GlobalStatsFormatMap, Version: 2, TruncateTT: cutoff}
		m.globalStats.put(info)
		return info
	}
	covered := add(100, 0)
	m.globalStats.merged.Insert(covered.Key, typeutil.NewUniqueSet(1))
	legacy := add(103, 0)
	truncated := add(101, 10)
	live := add(104, 5)
	// The V3 manifest does not exist. Recovery must not need object storage.
	require.NoError(t, m.restoreGlobalCoverage())
	require.Empty(t, projectedGlobal(t, m, covered.Key).LegacyPartitions)
	require.Empty(t, projectedGlobal(t, m, truncated.Key).LegacyPartitions)
	want := []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 20, SegmentIds: []int64{1}}}
	require.Equal(t, want, projectedGlobal(t, m, legacy.Key).LegacyPartitions)
	require.Equal(t, want, projectedGlobal(t, m, live.Key).LegacyPartitions)
	key := globalStatsTestKey
	key.FieldID = 102
	require.Zero(t, m.globalStats.get(key).Version)
	require.Equal(t, want, projectedGlobal(t, m, key).LegacyPartitions)
}

func TestSealComputesLacksFromTypedDiffWithoutManifest(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	key := globalStatsTestKey
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 11, CollectionID: 10, InsertChannel: key.VChannel, PartitionID: 20,
		State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
		StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("files/insert_log/10/20/11", 2),
	})))
	zero := globalStatsFlush(11)
	zero.Deltas[0].FileIDs = nil
	view := &viewpb.DataViewOfCollection{
		CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{Vchannel: key.VChannel}},
	}
	_, applied, err := m.updateSegmentsInfoWithStats(ctx, zero, view, UpdateStatusOperator(11, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	require.Len(t, view.Shards[0].GlobalStats, 2)
	require.Len(t, view.GlobalStatsLoadInfo, 2)
	require.Empty(t, view.GlobalStatsLoadInfo[0].LegacyPartitions)
	want := &viewpb.GlobalStatsLegacyPartition{PartitionId: 20, SegmentIds: []int64{11}}
	require.Len(t, view.GlobalStatsLoadInfo[1].LegacyPartitions, 1)
	require.True(t, proto.Equal(want, view.GlobalStatsLoadInfo[1].LegacyPartitions[0]))
	other := key
	other.FieldID = 101
	for _, current := range []*Meta{m, newGlobalStatsTestMeta(t, ctx, kv, 101)} {
		require.True(t, current.globalStats.isMerged(current.globalStats.get(key), 11))
		require.Empty(t, projectedGlobal(t, current, key).LegacyPartitions)
		require.False(t, current.globalStats.isMerged(current.globalStats.get(other), 11))
		legacy := projectedGlobal(t, current, other).LegacyPartitions
		require.Len(t, legacy, 1)
		require.True(t, proto.Equal(want, legacy[0]))
	}
}

func TestCompactionTargetsUseInputCoverageAndConsumeZeroDiff(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	for _, id := range []int64{11, 12} {
		seedGlobalStatsSegment(t, m, id)
	}
	key := globalStatsTestKey
	for _, id := range []int64{1, 2} {
		k := key
		k.GlobalID = id
		info := &model.GlobalStatsInfo{Key: k, Format: "map", Version: 1}
		m.globalStats.put(info)
		m.globalStats.merged.Insert(k, typeutil.NewUniqueSet(12))
	}
	inputs := []int64{11, 12}
	targets := m.GlobalStatsDiffTargets(10, key.VChannel, []int64{100}, inputs)
	require.Len(t, targets, 1)
	require.Equal(t, []int64{1, 2}, targets[0].GlobalIds)
	require.Equal(t, []int64{11}, targets[0].LackSegmentIds)
	task := &datapb.CompactionTask{PlanID: 42, CollectionID: 10, PartitionID: 20, Channel: key.VChannel, InputSegments: inputs, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 13, End: 14}, Schema: GlobalStatsTestSchema(100)}
	outputs := []*datapb.CompactionSegment{{SegmentID: 13, NumOfRows: 1, StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath("files/insert_log/10/20/13", 1)}}
	deltas := []*datapb.GlobalStatsDelta{{FieldId: 100, Format: "map", TargetGlobalIds: []int64{1, 2}, MergedInputSegmentIds: []int64{11}}}
	update, err := m.compactionStatsUpdate(task, deltas, outputs, nil)
	require.NoError(t, err)
	next, actions, err := m.prepareGlobalStats(update)
	require.NoError(t, err)
	require.Len(t, next, 2)
	for _, info := range next {
		require.EqualValues(t, 2, info.Version)
		require.Empty(t, info.Partitions, "a computed zero never creates an owner file")
	}
	require.NotEmpty(t, actions)
	require.Equal(t, []int64{11}, m.globalStats.unmergedInputs(m.globalStats.get(key), inputs), "preparation leaves the head unchanged")
	// The reset supersedes 2 while a result for 1 and 2 is still in flight.
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	targets = m.GlobalStatsDiffTargets(10, key.VChannel, []int64{100}, inputs)
	require.Len(t, targets, 2)
	require.Equal(t, []int64{1}, targets[0].GlobalIds)
	require.Equal(t, []int64{3}, targets[1].GlobalIds)
	require.Equal(t, inputs, targets[1].LackSegmentIds)
	deltas[0].FileIds = []int64{77}
	update, err = m.compactionStatsUpdate(task, deltas, outputs, nil)
	require.NoError(t, err)
	next, _, err = m.prepareGlobalStats(update)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.Equal(t, key, next[0].Key)
	require.Equal(t, []int64{77}, next[0].Partitions[0].DiffFiles())

	// A missing, incomplete, or stale result cannot retire a mixture of counted and absent inputs.
	_, err = m.compactionStatsUpdate(task, nil, outputs, nil)
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
	for _, ids := range [][]int64{nil, {12}, {11, 12}} {
		deltas[0].MergedInputSegmentIds = ids
		_, err = m.compactionStatsUpdate(task, deltas, outputs, nil)
		require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan, "reported inputs %v", ids)
	}

	key.GlobalID = 3
	allMissing := m.globalStats.get(key)
	deltas[0].MergedInputSegmentIds = []int64{12, 11}
	matched, err := m.globalStats.matchCompactionDiff(allMissing, inputs, deltas[0])
	require.NoError(t, err)
	require.Same(t, deltas[0], matched, "input order does not matter")
	deltas[0].MergedInputSegmentIds = []int64{11, 11}
	matched, err = m.globalStats.matchCompactionDiff(allMissing, inputs, deltas[0])
	require.NoError(t, err)
	require.Nil(t, matched, "repeating 11 cannot cover 12")

	// After DROP FUNCTION and GC a late result has no statistics left to publish.
	coll := *m.GetCollection(10)
	coll.Schema = GlobalStatsTestSchema()
	coll.Schema.Version = task.Schema.GetVersion() + 1
	m.MetaStore.PutCollection(&coll)
	for _, retired := range m.RetiredGlobalStats(ctx) {
		require.NoError(t, m.DropGlobalStatsInstance(ctx, retired))
	}
	require.Empty(t, m.globalStats.fieldInstances(10, key.VChannel, key.FieldID))
	update, err = m.compactionStatsUpdate(task, deltas, outputs, nil)
	require.NoError(t, err)
	require.Nil(t, update)
}

func TestGlobalBootstrapLeavesFallbackResolutionToSN(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	catalog := datacoord.NewCatalog(kv, "")
	key := globalStatsTestKey
	require.NoError(t, catalog.Update(ctx, metastore.AddSegment(&datapb.SegmentInfo{
		ID: 14, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel, State: commonpb.SegmentState_Flushed,
		Level: datapb.SegmentLevel_L1, NumOfRows: 1,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 314, EntriesNum: 1}}}},
	})...))
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	for _, field := range []int64{100, 101} {
		key.FieldID = field
		info := projectedGlobal(t, m, key)
		require.True(t, model.GlobalStatsCanServe(info))
		require.Equal(t, []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 20, SegmentIds: []int64{14}}}, info.LegacyPartitions)
	}
}

func TestGlobalStatsInPlaceBackfillCommitsWithManifest(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	key := globalStatsTestKey
	base, next := packed.MarshalManifestPath("segment", 1), packed.MarshalManifestPath("segment", 2)
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 11, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
		StorageVersion: storage.StorageV3, ManifestPath: base,
	})))
	task := &datapb.CompactionTask{
		PlanID: 9, CollectionID: 10, PartitionID: 20, Channel: key.VChannel, InputSegments: []int64{11},
		Type: datapb.CompactionType_BumpSchemaVersionCompaction, Schema: GlobalStatsTestSchema(100),
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 9, Segments: []*datapb.CompactionSegment{{
			SegmentID: 11, NumOfRows: 1, BaseManifest: base, Manifest: next, StorageVersion: storage.StorageV3,
		}},
		GlobalStats: []*datapb.GlobalStatsDelta{{FieldId: 100, Format: "map", FileIds: []int64{90}, TargetGlobalIds: []int64{1}}},
	}
	kv.limit, kv.attempts = 2, nil
	_, err := m.CompleteCompactionMutation(ctx, task, result)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Empty(t, kv.attempts)
	require.Equal(t, base, m.GetSegment(ctx, 11).GetManifestPath())
	require.Zero(t, m.globalStats.get(key).Version)

	kv.limit = 64
	_, err = m.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	require.Len(t, kv.attempts, 1)
	require.Equal(t, next, m.GetSegment(ctx, 11).GetManifestPath())
	require.True(t, m.globalStats.isMerged(m.globalStats.get(key), 11))
	require.Equal(t, []int64{90}, m.globalStats.get(key).Partitions[0].DiffFiles())
}

func TestUntargetedInPlaceBackfillChangesOnlyMaterializedField(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV(), 101)
	seedGlobalStatsSegment(t, m, 11)
	key := globalStatsTestKey
	// The old column was absent and contributed zero even if its input had a coverage marker.
	addedField := key
	addedField.FieldID = 101
	info := *m.globalStats.get(addedField)
	info.Version = 1
	m.globalStats.put(&info)
	m.globalStats.merged.Insert(addedField, typeutil.NewUniqueSet(11))
	task := &datapb.CompactionTask{PlanID: 42, CollectionID: 10, PartitionID: 20, Channel: key.VChannel, InputSegments: []int64{11}, Schema: GlobalStatsTestSchema(100, 101)}
	out := &datapb.CompactionSegment{
		SegmentID: 11, InsertLogs: []*datapb.FieldBinlog{{ChildFields: []int64{101}}},
		Manifest: packed.MarshalManifestPath("files/insert_log/10/20/11", 3),
	}
	update, err := m.compactionStatsUpdate(task, nil, nil, out)
	require.NoError(t, err)
	next, actions, err := m.prepareGlobalStats(update)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.EqualValues(t, 101, next[0].Key.FieldID)
	m.globalStats.publish(next, actions)
	require.Empty(t, m.globalStats.coverage(addedField))
	require.Empty(t, projectedGlobal(t, m, key).LegacyPartitions)
}

func TestFlushReportsCoveragePerFormat(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	key := globalStatsTestKey
	other := key
	other.GlobalID++
	m.globalStats.put(&model.GlobalStatsInfo{Key: other, Format: "other"})
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 11, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel, State: commonpb.SegmentState_Growing,
		Level: datapb.SegmentLevel_L1, NumOfRows: 1,
		Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 311}}}},
	})))
	_, _, err := flushGlobalStats(ctx, m, 11)
	require.NoError(t, err)
	require.Empty(t, projectedGlobal(t, m, key).LegacyPartitions)
	require.False(t, m.globalStats.isMerged(m.globalStats.get(other), 11))
	require.Len(t, m.globalStatsSnapshotLocked(10, func() []*SegmentInfo { return m.unstagedProjectionSegments(10) }, nil, nil), 1, "a replacement is hidden before Complete")
}

func TestGlobalStatsRegistrationDoesNotRewritePlainFlush(t *testing.T) {
	ctx := t.Context()
	// An unchanged flush can reuse the published View before the first registration.
	shared := &viewpb.DataViewOfCollection{
		CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{Vchannel: globalStatsTestKey.VChannel}},
	}
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	seedGlobalStatsSegment(t, m, 1)
	applied, err := m.UpdateSegmentsInfoAndDataView(ctx, shared, UpdateImportedRows(1, 1), UpdateStatusOperator(1, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	require.Empty(t, shared.GlobalStatsLoadInfo)
	require.Empty(t, shared.Shards[0].GlobalStats)
}

func TestLegacyFlushingRecoveryBindsOnlyServiceableGlobal(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	catalog := datacoord.NewCatalog(kv, "")
	key := globalStatsTestKey
	for _, id := range []int64{11, 12} {
		require.NoError(t, catalog.Update(ctx, metastore.AddSegment(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel, State: commonpb.SegmentState_Flushing,
			Level: datapb.SegmentLevel_L1, NumOfRows: 1,
			Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: id + 100, EntriesNum: 1}}}},
			Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: id + 200}}}},
		})...))
	}
	m := newGlobalStatsTestMeta(t, ctx, kv)
	require.False(t, model.GlobalStatsCanServe(projectedGlobal(t, m, key)))
	// A second restart restores the same pending version, even with a fragment already on disk.
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.True(t, projectedGlobal(t, m, key).HasUnresolvedSegments)
	view := func(version int64) *viewpb.DataViewOfCollection {
		return &viewpb.DataViewOfCollection{
			CollectionId: key.CollectionID, DataVersion: &viewpb.DataVersion{StreamingVersion: version},
			Shards: []*viewpb.DataViewOfShard{{Vchannel: key.VChannel}},
		}
	}
	old := view(1)
	dataview.BindGlobalStats(old, []*viewpb.GlobalStatsInfo{projectedGlobal(t, m, key)})
	applied, err := m.UpdateSegmentsInfoAndDataView(ctx, old, UpdateStatusOperator(11, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	pending := projectedGlobal(t, m, key)
	require.True(t, pending.HasUnresolvedSegments)
	require.Empty(t, pending.LegacyPartitions, "an unservable version needs no legacy file pins")
	require.Empty(t, old.Shards[0].GlobalStats)
	require.Len(t, old.GlobalStatsLoadInfo, 1)
	require.True(t, old.GlobalStatsLoadInfo[0].GetHasUnresolvedSegments())
	require.Equal(t, key.FieldID, old.GlobalStatsLoadInfo[0].GetRef().GetField().GetFieldId())

	next := view(2)
	_, applied, err = m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(12), next, UpdateStatusOperator(12, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	head := m.globalStats.get(key)
	require.True(t, m.globalStats.isMerged(head, 12))
	require.True(t, model.GlobalStatsCanServe(head.IntoProto()))
	require.Len(t, next.Shards[0].GlobalStats, 1)
	require.Equal(t, head.Version, next.Shards[0].GlobalStats[0].Version)
	require.Len(t, next.GlobalStatsLoadInfo, 1)
	legacy := next.GlobalStatsLoadInfo[0].LegacyPartitions
	require.Len(t, legacy, 1)
	require.True(t, proto.Equal(&viewpb.GlobalStatsLegacyPartition{PartitionId: 20, SegmentIds: []int64{11}}, legacy[0]))
}

func TestReportedAndLegacySealShareOneGlobalVersion(t *testing.T) {
	ctx := t.Context()
	store := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, store)
	key := globalStatsTestKey
	// Both segments retain numeric files. Only the segment without a diff needs fallback.
	for _, id := range []int64{10, 11} {
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel, Level: datapb.SegmentLevel_L1,
			State: commonpb.SegmentState_Growing, NumOfRows: 1,
			Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1200 + id}}}},
		})))
	}
	ops := []UpdateOperator{
		UpdateStatusOperator(10, commonpb.SegmentState_Flushed),
		UpdateStatusOperator(11, commonpb.SegmentState_Flushed), mustFlushGlobalOp(t, globalStatsFlush(10)),
	}
	store.failBefore = 1
	require.Error(t, m.UpdateSegmentsInfo(ctx, ops...))
	require.Empty(t, m.globalStats.coverage(key))
	require.Zero(t, m.globalStats.get(key).Version)
	require.NoError(t, m.UpdateSegmentsInfo(ctx, ops...))
	for _, recovered := range []*Meta{m, newGlobalStatsTestMeta(t, ctx, store)} {
		head := recovered.globalStats.get(key)
		require.EqualValues(t, 1, head.Version)
		require.Equal(t, []int64{100}, head.Partitions[0].DiffFiles())
		require.Equal(t, []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 20, SegmentIds: []int64{11}}}, projectedGlobal(t, recovered, key).LegacyPartitions)
		require.Equal(t, typeutil.NewUniqueSet(10), recovered.globalStats.coverage(key))
	}
}

func TestSortInheritsPreUpgradeCompactionTargets(t *testing.T) {
	m := newGlobalStatsTestMeta(t, t.Context(), newGlobalStatsTestKV())
	group := &model.SegmentChangeGroup{GroupID: 42, CollectionID: 10, Source: model.SegmentChangeSourceMixCompaction}
	m.segmentChangeGroups = map[int64]*model.SegmentChangeGroup{42: group}
	m.stagedSegmentToGroup = map[int64]int64{12: 42}
	targets := func() []*datapb.GlobalStatsDiffTarget {
		return m.GlobalStatsDiffTargets(10, globalStatsTestKey.VChannel, []int64{100}, []int64{12})
	}
	require.Empty(t, targets(), "staged Mix without targets retains segment-level statistics")
	group.Source = model.SegmentChangeSourceImportJob
	require.Len(t, targets(), 1, "Import sort submits its own receipt")
}

func TestEmptyGroupSurvivesDropFunction(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	seedGlobalStatsSegment(t, m, 11)
	flush := globalStatsFlush(11)
	flush.Deltas = append(flush.Deltas, model.GlobalStatsDelta{
		FieldID: 101, PartitionID: 20, Format: "map", FileIDs: []int64{111},
	})
	_, _, err := m.updateSegmentsInfoWithStats(ctx, flush, nil, UpdateStatusOperator(11, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	task := &datapb.CompactionTask{
		Type: datapb.CompactionType_MixCompaction, PlanID: 42, CollectionID: 10,
		Channel: globalStatsTestKey.VChannel, PartitionID: 20, InputSegments: []int64{11},
		Schema: GlobalStatsTestSchema(100, 101),
	}
	result := &datapb.CompactionPlanResult{GlobalStats: []*datapb.GlobalStatsDelta{
		{FieldId: 100, Format: "map", TargetGlobalIds: []int64{1}, FileIds: []int64{501}},
		{FieldId: 101, Format: "map", TargetGlobalIds: []int64{1}, FileIds: []int64{502}},
	}}
	require.NoError(t, m.stageCompactionOutputsLocked(ctx, task, result, nil))
	group := m.GetSegmentChangeGroup(ctx, 10, 42)
	group.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, group))

	// Restart after DROP FUNCTION removed 101. Only 100 still needs the deletion.
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.NoError(t, m.reconcileAliveSegmentChangeGroup(ctx, m.GetSegmentChangeGroup(ctx, 10, 42), nil))
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, 42).State)
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(11).GetState())
	require.ElementsMatch(t, []int64{110, 501}, m.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles())
	retired := globalStatsTestKey
	retired.FieldID = 101
	require.EqualValues(t, 1, m.globalStats.get(retired).Version)
}

func TestPendingCompactionStatsFollowPublication(t *testing.T) {
	ctx := t.Context()
	key := globalStatsTestKey
	for _, outcome := range []string{"abort", "sort", "empty", "interrupted"} {
		t.Run(outcome, func(t *testing.T) {
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			seedGlobalStatsSegment(t, m, 11)
			_, _, err := flushGlobalStats(ctx, m, 11)
			require.NoError(t, err)
			task := &datapb.CompactionTask{
				Type: datapb.CompactionType_MixCompaction, PlanID: 42, CollectionID: 10,
				Channel: key.VChannel, PartitionID: 20, Schema: GlobalStatsTestSchema(100),
				InputSegments: []int64{11}, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 12, End: 13},
			}
			output := func(id int64) *SegmentInfo {
				return NewSegmentInfo(&datapb.SegmentInfo{
					ID: id, CollectionID: 10, InsertChannel: key.VChannel, PartitionID: 20,
					State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
					Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: id + 200, EntriesNum: 1}}}},
				})
			}
			delta := func(file int64) []*datapb.GlobalStatsDelta {
				return []*datapb.GlobalStatsDelta{{FieldId: 100, Format: "map", TargetGlobalIds: []int64{1}, FileIds: []int64{file}}}
			}
			var members []*SegmentInfo
			result := &datapb.CompactionPlanResult{GlobalStats: delta(501)}
			if outcome != "empty" {
				result.Segments = []*datapb.CompactionSegment{{SegmentID: 12, NumOfRows: 1}}
				members = []*SegmentInfo{output(12)}
			}
			require.NoError(t, m.stageCompactionOutputsLocked(ctx, task, result, members))
			result.GlobalStats[0].FileIds[0] = 999
			require.Equal(t, []int64{501}, m.GetSegmentChangeGroup(ctx, 10, 42).GlobalStats[0].FileIds)
			m = newGlobalStatsTestMeta(t, ctx, kv)
			require.EqualValues(t, 1, m.globalStats.get(key).Version)
			g := m.GetSegmentChangeGroup(ctx, 10, 42)
			require.Equal(t, []int64{501}, g.GlobalStats[0].FileIds)
			if outcome == "abort" {
				g.State = model.SegmentChangeStateAborted
				require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
				m = newGlobalStatsTestMeta(t, ctx, kv)
				require.Empty(t, m.GetSegmentChangeGroup(ctx, 10, 42).GlobalStats)
				require.EqualValues(t, 1, m.globalStats.get(key).Version)
				require.Equal(t, typeutil.NewUniqueSet(11), m.globalStats.coverage(key))
				return
			}
			want := []int64{501}
			if outcome == "sort" {
				targets := m.GlobalStatsDiffTargets(10, key.VChannel, []int64{100}, []int64{12})
				require.Len(t, targets, 1)
				require.Empty(t, targets[0].LackSegmentIds)
				sort := &datapb.CompactionTask{PlanID: 43, CollectionID: 10, InputSegments: []int64{12}, Schema: task.Schema}
				_, err := m.completeGroupSortLocked(sort, output(13), nil)
				require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
				final := output(13)
				final.IsSorted = true
				handled, err := m.completeGroupSortLocked(sort, final, delta(502))
				require.NoError(t, err)
				require.True(t, handled)
				m = newGlobalStatsTestMeta(t, ctx, kv)
				g = m.GetSegmentChangeGroup(ctx, 10, 42)
				require.Equal(t, []int64{13}, g.NewSegmentIDs)
				want = append(want, 502)
			}
			g.State = model.SegmentChangeStateReady
			require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
			require.EqualValues(t, 1, m.globalStats.get(key).Version)
			view := &viewpb.DataViewOfCollection{
				CollectionId: 10, DataVersion: &viewpb.DataVersion{CompactVersion: 2},
				Shards: []*viewpb.DataViewOfShard{{Vchannel: key.VChannel, Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 20, SegmentIds: g.NewSegmentIDs}}}},
			}
			if outcome == "interrupted" {
				// The output and parent fit in the first transaction, the diff does not.
				kv.limit = 2
				attempt, cancel := context.WithCancel(ctx)
				kv.afterWrite = func(map[string]string) error {
					kv.afterWrite = nil
					cancel()
					return attempt.Err()
				}
				err := m.commitSegmentChangeGroup(attempt, g, 900, groupPublication{view: view})
				cancel()
				require.Error(t, err)
				m = newGlobalStatsTestMeta(t, ctx, kv)
				g = m.GetSegmentChangeGroup(ctx, 10, 42)
				require.Equal(t, model.SegmentChangeStateReady, g.State)
				require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 11).GetState())
				require.EqualValues(t, 1, m.globalStats.get(key).Version)
				view.GlobalStatsLoadInfo = nil
			}
			require.NoError(t, m.commitSegmentChangeGroup(ctx, g, 900, groupPublication{view: view}))
			require.Len(t, view.GlobalStatsLoadInfo, 1)
			require.EqualValues(t, 2, view.GlobalStatsLoadInfo[0].Ref.Field.Version)
			require.Empty(t, m.GetSegmentChangeGroup(ctx, 10, 42).GlobalStats)
			// Recreate the catalog between the visibility write and the terminal marker.
			require.NoError(t, m.Catalog.Update(ctx, metastore.SaveSegmentChangeGroup(g)))
			m = newGlobalStatsTestMeta(t, ctx, kv)
			view.GlobalStatsLoadInfo = nil
			require.NoError(t, m.commitSegmentChangeGroup(ctx, m.GetSegmentChangeGroup(ctx, 10, 42), 900, groupPublication{view: view}))
			require.Len(t, view.GlobalStatsLoadInfo, 1)
			require.EqualValues(t, 2, view.GlobalStatsLoadInfo[0].Ref.Field.Version)
			m = newGlobalStatsTestMeta(t, ctx, kv)
			head := m.globalStats.get(key)
			require.EqualValues(t, 2, head.Version)
			require.Equal(t, want, head.Partitions[0].Diffs[model.GlobalStatsCompaction][42].FileIDs)
			require.NotContains(t, m.globalStats.coverage(key), int64(11))
			switch outcome {
			case "sort":
				require.Equal(t, typeutil.NewUniqueSet(13), m.globalStats.coverage(key))
			case "interrupted":
				require.Equal(t, typeutil.NewUniqueSet(12), m.globalStats.coverage(key))
			}
		})
	}
}
