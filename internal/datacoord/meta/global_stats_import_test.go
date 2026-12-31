package meta

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGlobalStatsImportSortAfterComplete(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	key := globalStatsTestKey
	_, changed, err := m.reconcileGlobalStats(ctx, []model.GlobalStatsKey{key}, 0, false)
	require.NoError(t, err)
	require.True(t, changed)
	add := func(id int64, importing bool) {
		t.Helper()
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, InsertChannel: key.VChannel, PartitionID: 20, Level: datapb.SegmentLevel_L1,
			State: commonpb.SegmentState_Flushed, IsImporting: importing, NumOfRows: 2,
		})))
	}
	add(1, true)
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	// The published generation and its replacement both need the full sorted output.
	check := func(id int64) {
		t.Helper()
		got := m.GlobalStatsDiffTargets(10, key.VChannel, []int64{100}, []int64{id})
		require.Len(t, got, 1)
		require.Equal(t, []int64{1, 2}, got[0].GlobalIds)
		require.Equal(t, []int64{id}, got[0].LackSegmentIds)
	}
	check(1)
	// Staging clears IsImporting before publication.
	add(2, false)
	group := &model.SegmentChangeGroup{GroupID: 42, CollectionID: 10, Source: model.SegmentChangeSourceImportJob}
	m.segmentChangeGroups = map[int64]*model.SegmentChangeGroup{42: group}
	m.stagedSegmentToGroup = map[int64]int64{2: 42}
	check(2)
	group.Source = model.SegmentChangeSourceCDCReplicated
	check(2)
}

func TestGlobalStatsReceiptGCWaitsForSegmentPublication(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	release := m.LockSegments(101)
	m.globalStats.imports.Insert(101, model.ImportGlobalStats{100: {"map": {89}}})
	err := m.GCGlobalStatsCoverage(ctx, gcRunning)
	release()
	require.NoError(t, err)
	require.True(t, m.globalStats.imports.Contain(101))

	// A replay must not replace the receipt between the orphan check and its deletion.
	locks := m.GetSegmentLocks()
	kv.beforeWrite = func() {
		require.False(t, locks.TryLock(101))
	}
	kv.failBefore = 1
	require.Error(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	require.Nil(t, kv.beforeWrite)
	require.True(t, locks.TryLock(101))
	locks.Unlock(101)
	require.True(t, m.globalStats.imports.Contain(101))

	// If publication never produced a segment, the next pass can retire the receipt.
	require.NoError(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	require.False(t, m.globalStats.imports.Contain(101))
}

func TestGlobalStatsReceiptGCBatchesCollections(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	for id := int64(1); id <= 3; id++ {
		m.Segments.SetSegment(id, NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: id, State: commonpb.SegmentState_Dropped}))
		m.globalStats.imports.Insert(id, model.ImportGlobalStats{100: {"map": {id}}})
	}
	require.NoError(t, m.GCGlobalStatsCoverage(ctx, func(id int64) bool { return id == 2 }))
	require.Len(t, kv.attempts, 1)
	require.Equal(t, []int64{2}, m.globalStats.imports.Keys())
}

func TestImportSortStatsFollowCommit(t *testing.T) {
	for _, decision := range []string{"commit", "rollback", "staged", "complete", "complete-staged"} {
		t.Run(decision, func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			key := globalStatsTestKey
			complete := decision == "complete" || decision == "complete-staged"
			if complete {
				_, changed, err := m.reconcileGlobalStats(ctx, []model.GlobalStatsKey{key}, 0, false)
				require.NoError(t, err)
				require.True(t, changed)
			}
			require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
				ID: 1, CollectionID: 10, InsertChannel: key.VChannel, PartitionID: 20, Level: datapb.SegmentLevel_L1,
				State: commonpb.SegmentState_Importing, IsImporting: true,
			})))
			require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateImportedRows(1, 2),
				UpdateStatusOperator(1, commonpb.SegmentState_Flushed),
				UpdateImportStatsOperator(1, []*datapb.GlobalStatsDelta{
					{FieldId: 100, Format: "map", FileIds: []int64{89}},
				})))
			plan := &datapb.CompactionTask{
				PlanID: 9, Type: datapb.CompactionType_SortCompaction, CollectionID: 10, PartitionID: 20,
				Channel: key.VChannel, InputSegments: []int64{1}, Schema: GlobalStatsTestSchema(100),
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 2, End: 3},
			}
			result := &datapb.CompactionPlanResult{
				PlanID: 9, Segments: []*datapb.CompactionSegment{{
					SegmentID: 2, NumOfRows: 2,
					InsertLogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 51, EntriesNum: 2}}}},
				}},
				GlobalStats: []*datapb.GlobalStatsDelta{{FieldId: 100, Format: "map", FileIds: []int64{90}, TargetGlobalIds: []int64{1}}},
			}
			if decision == "staged" || decision == "complete-staged" {
				_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
					GroupID: 42, Source: model.SegmentChangeSourceImportJob, SourceJobID: 90,
					CollectionID: 10, VChannel: key.VChannel, NewSegmentIDs: []int64{1},
				}, true)
				require.NoError(t, err)
				require.True(t, staged)
			}
			if complete {
				result.GlobalStats = nil
				_, err := m.CompleteCompactionMutation(ctx, plan, result)
				require.ErrorContains(t, err, "missing BM25 stats")
				require.Nil(t, m.Segments.GetSegment(2))
				require.Equal(t, []int64{89}, m.globalStats.receipt(1)[100]["map"])
				result.GlobalStats = []*datapb.GlobalStatsDelta{{FieldId: 100, Format: "map"}}
				_, err = m.CompleteCompactionMutation(ctx, plan, result)
				require.NoError(t, err)
				require.Contains(t, m.globalStats.receipt(2)[100], "map")
				return
			}
			if decision == "staged" {
				// Inspect every possible restart boundary in the ordered fallback.
				kv.limit = 1
				kv.afterWrite = func(map[string]string) error {
					durable, err := loadGlobalStats(ctx, m.Catalog)
					require.NoError(t, err)
					segments, err := metastore.ListValues[*datapb.SegmentInfo](ctx, m.Catalog, metastore.SegmentType, []string{"10"})
					require.NoError(t, err)
					for _, segment := range segments {
						if segment.GetState() != commonpb.SegmentState_Dropped {
							require.NotEmpty(t, durable.receipt(segment.GetID()))
						}
					}
					return nil
				}
				_, err := m.CompleteCompactionMutation(ctx, plan, result)
				require.NoError(t, err)
				kv.afterWrite = nil
				require.False(t, m.globalStats.imports.Contain(1))
				require.Equal(t, []int64{90}, m.globalStats.receipt(2)[100]["map"])
				require.Zero(t, m.globalStats.get(key).Version)
				return
			}
			kv.failBefore = 1
			_, err := m.CompleteCompactionMutation(ctx, plan, result)
			require.Error(t, err)
			require.Equal(t, []int64{89}, m.globalStats.receipt(1)[100]["map"])
			_, err = m.CompleteCompactionMutation(ctx, plan, result)
			require.NoError(t, err)
			for _, recovered := range []*Meta{m, newGlobalStatsTestMeta(t, ctx, kv)} {
				m = recovered
				require.True(t, m.Segments.GetSegment(2).GetIsImporting())
				require.False(t, segmentOwnerComplete(m.Segments.GetSegment(2)))
				require.Zero(t, m.globalStats.get(key).Version)
				require.Empty(t, projectedGlobal(t, m, key).LegacyPartitions)
				require.Empty(t, m.globalStats.coverage(key))
				require.False(t, m.globalStats.imports.Contain(1))
				require.Equal(t, []int64{90}, m.globalStats.receipt(2)[100]["map"])
			}
			if decision == "rollback" {
				require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(2, commonpb.SegmentState_Dropped)))
				m = newGlobalStatsTestMeta(t, ctx, kv)
				require.Zero(t, m.globalStats.get(key).Version)
				require.Zero(t, m.globalStats.imports.Len())
				return
			}
			commit := []UpdateOperator{
				UpdateCommitTimestamp(1, 123), UpdateIsImporting(1, false),
				UpdateCommitTimestamp(2, 123), UpdateIsImporting(2, false),
			}
			kv.failBefore = 1
			require.Error(t, m.UpdateSegmentsInfo(ctx, commit...))
			require.True(t, m.Segments.GetSegment(2).GetIsImporting())
			require.True(t, m.globalStats.imports.Contain(2))
			require.Zero(t, m.globalStats.get(key).Version)
			// Losing the commit response leaves the pre-commit receipt in memory only.
			kv.failAfter = 1
			require.Error(t, m.UpdateSegmentsInfo(ctx, commit...))
			require.True(t, m.globalStats.imports.Contain(2))
			durable := newGlobalStatsTestMeta(t, ctx, kv)
			require.Zero(t, durable.globalStats.imports.Len())
			require.EqualValues(t, 1, durable.globalStats.get(key).Version)
			require.NoError(t, m.UpdateSegmentsInfo(ctx, commit...))
			require.NoError(t, m.UpdateSegmentsInfo(ctx, commit...))
			for _, recovered := range []*Meta{m, newGlobalStatsTestMeta(t, ctx, kv)} {
				head := recovered.globalStats.get(key)
				require.Zero(t, recovered.globalStats.imports.Len())
				require.False(t, recovered.Segments.GetSegment(2).GetIsImporting())
				require.EqualValues(t, 1, head.Version)
				require.Equal(t, typeutil.NewUniqueSet(2), recovered.globalStats.coverage(key))
				candidates := recovered.SelectGlobalStatsCompactionInputs(head, 1, 0, nil)
				require.NotNil(t, candidates)
				require.Equal(t, []int64{90}, candidates.Partitions[0].Diffs[model.GlobalStatsSegment][2].FileIDs)
			}
		})
	}
}

func TestImportStatsBatchUsesFieldAndFormat(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	key := globalStatsTestKey
	var commit []UpdateOperator
	for _, id := range []int64{1, 2, 3} {
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, InsertChannel: key.VChannel, PartitionID: 20, Level: datapb.SegmentLevel_L1,
			State: commonpb.SegmentState_Importing, IsImporting: true,
		})))
		deltas := []*datapb.GlobalStatsDelta{
			{FieldId: 100, Format: "map", FileIds: []int64{10 * id}},
			{FieldId: 101, Format: "map"},
		}
		if id == 3 {
			deltas[0].Format = "other"
		}
		require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateImportedRows(id, 1),
			UpdateBinlogsOperator(id, []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 300 + id, EntriesNum: 1}}}}, nil, nil, nil),
			UpdateStatusOperator(id, commonpb.SegmentState_Flushed), UpdateImportStatsOperator(id, deltas)))
		commit = append(commit, UpdateCommitTimestamp(id, 123), UpdateIsImporting(id, false))
	}
	// An import dispatched before registration has no receipts. Its manifest is unavailable to Coord.
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4, CollectionID: 10, InsertChannel: key.VChannel, PartitionID: 20, Level: datapb.SegmentLevel_L1,
		State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 1, StorageVersion: storage.StorageV3,
		ManifestPath: packed.MarshalManifestPath("files/insert_log/10/20/4", 1),
	})))
	commit = append(commit, UpdateCommitTimestamp(4, 123), UpdateIsImporting(4, false))
	m = newGlobalStatsTestMeta(t, ctx, kv, 101)
	require.Equal(t, 3, m.globalStats.imports.Len())
	require.Empty(t, projectedGlobal(t, m, key).LegacyPartitions)
	// A replacement registered after the worker returned can use the same format.
	replacement, err := m.globalStats.newInstance(key, model.GlobalStatsFormatMap)
	require.NoError(t, err)
	require.NoError(t, m.registerGlobalStatsLocked(ctx, []*model.GlobalStatsInfo{replacement}))
	require.NoError(t, m.UpdateSegmentsInfo(ctx, commit...))
	for _, recovered := range []*Meta{m, newGlobalStatsTestMeta(t, ctx, kv, 101)} {
		head := recovered.globalStats.get(key)
		require.EqualValues(t, 1, head.Version)
		require.ElementsMatch(t, []int64{10, 20}, head.Partitions[0].DiffFiles())
		require.Equal(t, typeutil.NewUniqueSet(1, 2), recovered.globalStats.coverage(key))
		require.True(t, model.GlobalStatsCanServe(head.IntoProto()))
		require.Equal(t, []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 20, SegmentIds: []int64{3, 4}}}, projectedGlobal(t, recovered, key).LegacyPartitions)
		rebuilt := recovered.globalStats.get(replacement.Key)
		require.Equal(t, head.Partitions, rebuilt.Partitions)
		require.Equal(t, []int64{3, 4}, recovered.globalStats.unmergedInputs(rebuilt, []int64{1, 2, 3, 4}))
		require.Equal(t, recovered.globalStats.coverage(key), recovered.globalStats.coverage(replacement.Key))
		other := key
		other.FieldID = 101
		require.Empty(t, recovered.globalStats.get(other).Partitions)
		require.Equal(t, []int64{4}, projectedGlobal(t, recovered, other).LegacyPartitions[0].SegmentIds)
		require.Equal(t, typeutil.NewUniqueSet(1, 2, 3), recovered.globalStats.coverage(other))
		require.Zero(t, recovered.globalStats.imports.Len())
	}
}

func addGlobalStatsImport(t *testing.T, m *Meta, id int64) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: globalStatsTestKey.VChannel,
		Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Importing, IsImporting: true,
	})))
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateImportedRows(id, 1),
		UpdateBinlogsOperator(id, []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 300 + id, EntriesNum: 1}}}}, nil, nil, nil),
		UpdateStatusOperator(id, commonpb.SegmentState_Flushed),
		UpdateImportStatsOperator(id, []*datapb.GlobalStatsDelta{{FieldId: 100, Format: "map", FileIds: []int64{10 * id}}})))
}

func TestGlobalStatsImportCompositePublication(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	key := globalStatsTestKey
	_, changed, err := m.reconcileGlobalStats(ctx, []model.GlobalStatsKey{key}, 0, false)
	require.NoError(t, err)
	require.True(t, changed)
	var actions []metastore.UpdateAction
	var ops []UpdateOperator
	for _, id := range []int64{4, 5} {
		addGlobalStatsImport(t, m, id)
		g := &model.SegmentChangeGroup{
			GroupID: 100 + id, Source: model.SegmentChangeSourceImportJob, SourceJobID: 90 + id,
			CollectionID: 10, VChannel: key.VChannel, NewSegmentIDs: []int64{id},
		}
		_, staged, err := m.StageAdmittedChange(ctx, g, true)
		require.NoError(t, err)
		require.True(t, staged)
		g = m.GetSegmentChangeGroup(ctx, 10, g.GroupID).Clone()
		g.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
		g.State, g.CommitTS, g.CommitTime = model.SegmentChangeStateCommitted, 900, 1
		actions = append(actions, metastore.SaveSegmentChangeGroup(g))
		ops = append(ops, SetSegmentIsInvisible(id, false), UpdateIsImporting(id, false), UpdateCommitTimestamp(id, 900))
	}
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx, actions, ops...)
	require.ErrorContains(t, err, "multiple groups updating Global stats")
	require.Equal(t, 2, m.globalStats.imports.Len())

	// With the last field retired, publication still releases both receipts.
	c := *m.GetCollection(10)
	c.Schema = GlobalStatsTestSchema()
	m.MetaStore.PutCollection(&c)
	require.NoError(t, m.DropGlobalStatsInstance(ctx, key))
	require.NoError(t, m.UpdateSegmentsInfoAndChangeGroups(ctx, actions, ops...))
	require.Zero(t, m.globalStats.imports.Len())
	durable, err := loadGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Zero(t, durable.imports.Len())
}

func TestGlobalStatsImportSubgroups(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	key := globalStatsTestKey
	_, changed, err := m.reconcileGlobalStats(ctx, []model.GlobalStatsKey{key}, 0, false)
	require.NoError(t, err)
	require.True(t, changed)
	for _, id := range []int64{1, 2, 3} {
		addGlobalStatsImport(t, m, id)
		g := &model.SegmentChangeGroup{
			GroupID: 100 + id, Source: model.SegmentChangeSourceImportJob,
			CollectionID: 10, VChannel: key.VChannel, SourceJobID: 90, NewSegmentIDs: []int64{id},
		}
		switch id {
		case 2:
			g.PreviousGroupID, g.SubgroupOrdinal = 101, 1
		case 3:
			g.SourceJobID = 91
		}
		_, staged, err := m.StageAdmittedChange(ctx, g, true)
		require.NoError(t, err)
		require.True(t, staged)
	}
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.EqualValues(t, 1, m.globalStats.get(key).Version)
	require.Equal(t, 3, m.globalStats.imports.Len())
	require.NoError(t, m.UpdateSegmentsInfo(ctx, SetSegmentIsInvisible(1, true)))
	require.Equal(t, 3, m.globalStats.imports.Len(), "updates of private members must preserve their receipts")
	require.NoError(t, m.AbortProducerChange(ctx, m.GetSegmentChangeGroup(ctx, 10, 103), "cancel import"))
	for _, id := range []int64{1, 2} {
		m = newGlobalStatsTestMeta(t, ctx, kv)
		require.Equal(t, 3-int(id), m.globalStats.imports.Len())
		g := m.GetSegmentChangeGroup(ctx, 10, 100+id).Clone()
		g.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
		members := []int64{1, 2}[:id]
		view := &viewpb.DataViewOfCollection{
			CollectionId: 10, DataVersion: &viewpb.DataVersion{CompactVersion: id},
			Shards: []*viewpb.DataViewOfShard{{Vchannel: key.VChannel, Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 20, SegmentIds: members}}}},
		}
		if id == 2 {
			// Stop after the visibility write and recover the still-READY group.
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
			g = m.GetSegmentChangeGroup(ctx, 10, g.GroupID)
			require.Equal(t, model.SegmentChangeStateReady, g.State)
			require.False(t, m.GetSegment(ctx, id).GetIsInvisible())
			require.Zero(t, m.globalStats.imports.Len())
			require.NoError(t, m.reconcileAliveSegmentChangeGroup(ctx, g, nil))
			require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, g.GroupID).State)
		} else {
			require.NoError(t, m.commitSegmentChangeGroup(ctx, g, 900, groupPublication{view: view}))
		}
		require.Len(t, view.GlobalStatsLoadInfo, 1)
		require.Equal(t, id+1, view.GlobalStatsLoadInfo[0].Ref.Field.Version)
		require.Equal(t, id+1, m.globalStats.get(key).Version)
		require.Len(t, m.globalStats.get(key).Partitions[0].Diffs[model.GlobalStatsSegment], int(id))
	}
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.Zero(t, m.globalStats.imports.Len())
	require.ElementsMatch(t, []int64{10, 20}, m.globalStats.get(key).Partitions[0].DiffFiles())
}
