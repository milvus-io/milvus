// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type globalStatsProtection struct{ collection, segment int64 }

func (p globalStatsProtection) IsCollectionCompactionBlocked(id int64) bool {
	return id == p.collection
}
func (p globalStatsProtection) IsSegmentCompactionProtected(id int64) bool { return id == p.segment }

func gcRunning(int64) bool { return false }

func TestGlobalStatsGCRecoversReceiptWithoutGlobal(t *testing.T) {
	ctx := t.Context()
	catalog := datacoord.NewCatalog(newGlobalStatsTestKV(), "")
	require.NoError(t, catalog.Update(ctx, metastore.UpdateImportGlobalStats(201, model.ImportGlobalStats{100: {"map": {801}}})))
	m, err := NewMeta(ctx, catalog, nil, NewMetaStoreWithCollections(catalog), nil, NoDomainMetas)
	require.NoError(t, err)
	require.NoError(t, m.RecoverGlobalStats(ctx))
	t.Cleanup(m.CloseManifestCommitExecutor)
	require.Zero(t, m.globalStats.byCollection.Len())
	require.True(t, m.globalStats.imports.Contain(201))
	require.NoError(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	recovered, err := loadGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Zero(t, recovered.imports.Len())
}

func TestGlobalStatsCoverageGCResumesAtBatchBoundary(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	key := globalStatsTestKey
	limit := &Params.MetaStoreCfg.MaxEtcdTxnNum
	prev := limit.SwapTempValue("2")
	t.Cleanup(func() { limit.SwapTempValue(prev) })
	info := m.globalStats.get(key).Clone()
	info.Version, info.CompleteVersion = 1, 1
	actions := []metastore.UpdateAction{metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: key, Version: 1}), metastore.SaveGlobalStatsComplete(key, 1)}
	for id := int64(101); id <= 105; id++ {
		actions = append(actions, metastore.SaveGlobalStatsMerged(key, id))
	}
	require.NoError(t, m.Catalog.Update(ctx, actions...))
	m.globalStats.publish([]*model.GlobalStatsInfo{info}, actions)
	kv.attempts = nil
	err := m.GCGlobalStatsCoverage(ctx, func(id int64) bool {
		require.Equal(t, key.CollectionID, id)
		return len(kv.attempts) > 0
	})
	require.NoError(t, err)
	require.Len(t, kv.attempts, 1)
	require.Len(t, m.globalStats.coverage(key), 3)
	kv.failBefore = 1
	require.Error(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	require.Len(t, m.globalStats.coverage(key), 3)
	kv.attempts = nil
	require.NoError(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	require.Len(t, kv.attempts, 2)
	require.Empty(t, m.globalStats.coverage(key))
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.Empty(t, m.globalStats.coverage(key))
}

func TestGlobalStatsCompleteTracksImportJobsNotPlaceholders(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	key := globalStatsTestKey
	wal := mock_metastore.NewMockStreamingNodeCataLog(t)
	start := &streamingpb.GlobalStatsStart{FieldId: key.FieldID, Format: "map"}
	base := &streamingpb.VChannelMeta{GlobalStatsStarts: []*streamingpb.GlobalStatsStart{start}}
	wal.EXPECT().GetVChannelBase(mock.Anything, mock.Anything, key.VChannel).Return(base, nil)
	m.StreamingNodeCatalog = wal
	require.Empty(t, m.readyGlobalStats(ctx, []model.GlobalStatsKey{key}))
	start.StartTimeTick, base.TransformMaterializedTimeTick = 50, 50
	pending := typeutil.NewSet(key.VChannel, "other")
	m.PendingImportChannels = func(context.Context) typeutil.Set[string] {
		require.True(t, m.globalStats.writers.TryLock(key.CollectionID))
		m.globalStats.writers.Unlock(key.CollectionID)
		return pending
	}
	require.Empty(t, m.GlobalStatsBackfillCandidates(ctx, 1))
	require.Zero(t, m.globalStats.get(key).CompleteVersion, "pre-import has no segment yet")

	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 201, CollectionID: key.CollectionID, InsertChannel: key.VChannel, PartitionID: 20, Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Importing, IsImporting: true,
	})))
	pending.Remove(key.VChannel)
	require.Empty(t, m.GlobalStatsBackfillCandidates(ctx, 1))
	require.NotZero(t, m.globalStats.get(key).CompleteVersion, "an orphan should not block the channel")
}

func TestGlobalStatsBackfillWaitsForInputRetirement(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	seedGlobalStatsSegment(t, m, 1)
	_, _, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(1), nil, UpdateImportedRows(1, 3), UpdateStatusOperator(1, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	parent := m.Segments.GetSegment(1).Clone()
	child := parent.Clone()
	child.ID = 2
	child.CompactionFrom = []int64{1}
	m.Segments.SetSegment(2, child)
	keys := []model.GlobalStatsKey{globalStatsTestKey}
	got, changed, err := m.reconcileGlobalStats(ctx, keys, 2, false)
	require.NoError(t, err)
	require.False(t, changed)
	require.Empty(t, got)

	parent.State = commonpb.SegmentState_Dropped
	m.Segments.SetSegment(1, parent)
	got, changed, err = m.reconcileGlobalStats(ctx, keys, 2, false)
	require.NoError(t, err)
	require.False(t, changed)
	require.Len(t, got, 1)
	require.EqualValues(t, 2, got[0].GetID())
}

func TestGlobalStatsBackfillSurvivesPlanReplacement(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	key := globalStatsTestKey
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel, Level: datapb.SegmentLevel_L1,
		State: commonpb.SegmentState_Flushed, NumOfRows: 2,
	})))
	backfill := func(planID int64) error {
		plan := &datapb.CompactionTask{
			Type: datapb.CompactionType_UpdateGlobalStatsCompaction, CollectionID: 10,
			Channel: key.VChannel, PartitionID: 20, PlanID: planID, InputSegments: []int64{1}, Schema: m.GetCollection(10).Schema,
		}
		result := &datapb.CompactionPlanResult{PlanID: planID}
		for _, field := range []int64{100, 101} {
			result.GlobalStats = append(result.GlobalStats, &datapb.GlobalStatsDelta{
				FieldId: field, Format: "map",
				TargetGlobalIds: []int64{1}, MergedInputSegmentIds: plan.InputSegments, FileIds: []int64{planID*10 + field},
			})
		}
		_, err := m.CompleteCompactionMutation(ctx, plan, result)
		return err
	}
	// Interrupt after the first transaction, then use a different plan on restart.
	kv.limit, kv.failAfter = 2, 1
	require.Error(t, backfill(500))
	m = newGlobalStatsTestMeta(t, ctx, kv, 101)
	require.NoError(t, backfill(501))
	m = newGlobalStatsTestMeta(t, ctx, kv, 101)
	require.NoError(t, backfill(502))
	for _, field := range []int64{100, 101} {
		key.FieldID = field
		info := m.globalStats.get(key)
		require.True(t, m.globalStats.isMerged(info, 1))
		require.Len(t, info.Partitions, 1)
		require.Equal(t, []int64{5010 + field}, info.Partitions[0].DiffFiles())
	}
}

func TestGlobalStatsResetCutoverAndRecovery(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	old := globalStatsTestKey
	next := old
	next.GlobalID++
	seedGlobalStatsSegment(t, m, 101)
	_, _, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(101), nil, UpdateImportedRows(101, 3), UpdateStatusOperator(101, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	kv.failBefore = 1
	require.Error(t, m.ResetBM25Stats(ctx, 10))
	require.Nil(t, m.globalStats.get(next))
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.Len(t, m.globalStats.fieldInstances(10, old.VChannel, 100), 2)
	require.Zero(t, m.globalStats.get(next).Version)
	seedGlobalStatsSegment(t, m, 102)
	_, _, err = m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(102), nil, UpdateImportedRows(102, 1), UpdateStatusOperator(102, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.Equal(t, []int64{1020}, m.globalStats.get(next).Partitions[0].DiffFiles())
	require.Equal(t, []int64{1010, 1020}, m.globalStats.get(old).Partitions[0].DiffFiles())
	require.Empty(t, projectedGlobal(t, m, old).GetLegacyPartitions())

	wal := mock_metastore.NewMockStreamingNodeCataLog(t)
	m.StreamingNodeCatalog = wal
	m.PendingImportChannels = func(context.Context) typeutil.Set[string] { return nil }
	start := &streamingpb.GlobalStatsStart{FieldId: 100, Format: "map", StartTimeTick: 50}
	// Observing the format is insufficient while an earlier L1 commit is pending.
	base := &streamingpb.VChannelMeta{
		GlobalStatsStarts:             []*streamingpb.GlobalStatsStart{start},
		CheckpointTimeTick:            50,
		TransformMaterializedTimeTick: 49,
	}
	wal.EXPECT().GetVChannelBase(mock.Anything, mock.Anything, old.VChannel).Return(base, nil)
	require.Empty(t, m.GlobalStatsBackfillCandidates(ctx, 1))
	require.Zero(t, m.globalStats.get(old).CompleteVersion)
	base.TransformMaterializedTimeTick = 50
	require.Empty(t, m.GlobalStatsBackfillCandidates(ctx, 0))
	require.Positive(t, m.globalStats.get(old).CompleteVersion, "a full queue does not block completion")
	require.Zero(t, m.globalStats.get(next).CompleteVersion, "capacity cannot hide an uncovered segment")
	for _, protection := range []globalStatsProtection{{collection: 10}, {segment: 101}} {
		m.CompactionProtection = protection
		require.Empty(t, m.GlobalStatsBackfillCandidates(ctx, 1))
		require.Zero(t, m.globalStats.get(next).CompleteVersion)
	}
	m.CompactionProtection = nil
	candidates := m.GlobalStatsBackfillCandidates(ctx, 1)
	require.Len(t, candidates, 1)
	require.EqualValues(t, 101, candidates[0].GetID())
	require.Positive(t, m.globalStats.get(old).CompleteVersion)
	require.Zero(t, m.globalStats.get(next).CompleteVersion)
	require.Empty(t, m.RetiredGlobalStats(ctx))
	checkComplete := func(key model.GlobalStatsKey) {
		view := &viewpb.DataViewOfCollection{CollectionId: 10}
		m.bindGlobalStatsLocked(view, func(int64) []*SegmentInfo {
			t.Fatal("a Complete serving Global must not scan segment membership")
			return nil
		}, nil, nil, nil)
		require.Len(t, view.GlobalStatsLoadInfo, 1)
		require.Equal(t, key, model.GlobalStatsRefFromProto(view.GlobalStatsLoadInfo[0].Ref).Key)
	}
	checkComplete(old)

	plan := &datapb.CompactionTask{Type: datapb.CompactionType_UpdateGlobalStatsCompaction, CollectionID: 10, Channel: old.VChannel, PartitionID: 20, PlanID: 501, InputSegments: []int64{101}, Schema: m.GetCollection(10).Schema}
	delta := &datapb.GlobalStatsDelta{FieldId: 100, Format: "map", TargetGlobalIds: []int64{2}, MergedInputSegmentIds: []int64{102}, FileIds: []int64{555}}
	result := &datapb.CompactionPlanResult{PlanID: 501, GlobalStats: []*datapb.GlobalStatsDelta{delta}}
	_, err = m.CompleteCompactionMutation(ctx, plan, result)
	require.Error(t, err)
	delta.MergedInputSegmentIds = plan.InputSegments
	for range 2 {
		segments, err := m.CompleteCompactionMutation(ctx, plan, result)
		require.NoError(t, err)
		require.Empty(t, segments)
	}
	require.EqualValues(t, 2, m.globalStats.get(next).Version)
	require.EqualValues(t, 3, m.GetSegment(ctx, 101).GetNumOfRows())
	require.Empty(t, projectedGlobal(t, m, old).GetLegacyPartitions())
	kv.failBefore = 1
	require.Empty(t, m.GlobalStatsBackfillCandidates(ctx, 1))
	require.Zero(t, m.globalStats.get(next).CompleteVersion)
	require.Empty(t, m.GlobalStatsBackfillCandidates(ctx, 1))
	require.EqualValues(t, 3, m.globalStats.get(next).CompleteVersion)
	checkComplete(next)
	require.Equal(t, []model.GlobalStatsKey{old}, m.RetiredGlobalStats(ctx))
	require.Empty(t, projectedGlobal(t, m, next).GetLegacyPartitions())
	kv.beforeWrite = func() {
		require.True(t, m.globalStats.writers.TryLock(10), "coverage deletion must not block other Global publications")
		m.globalStats.writers.Unlock(10)
	}
	kv.failBefore = 1
	require.Error(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	require.NotEmpty(t, m.globalStats.coverage(next))
	require.NoError(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	require.Empty(t, m.globalStats.coverage(next))
	require.NoError(t, m.DropGlobalStatsInstance(ctx, old))
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.Nil(t, m.globalStats.get(old))
	require.EqualValues(t, 3, m.globalStats.get(next).CompleteVersion)
	require.Empty(t, m.globalStats.coverage(next))
	require.True(t, m.globalStats.isMerged(m.globalStats.get(next), 101))
	require.Empty(t, projectedGlobal(t, m, next).GetLegacyPartitions())
	seedGlobalStatsSegment(t, m, 103)
	view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 99}}
	_, err = m.UpdateSegmentsInfoAndDataView(ctx, view, UpdateImportedRows(103, 1), UpdateStatusOperator(103, commonpb.SegmentState_Flushed))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, commonpb.SegmentState_Growing, m.GetSegment(ctx, 103).GetState())
	_, _, err = m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(103), view, UpdateImportedRows(103, 1), UpdateStatusOperator(103, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.Empty(t, m.globalStats.coverage(next))
	require.EqualValues(t, 4, m.globalStats.get(next).Version)
}

func TestGlobalStatsCompleteFlushWaitsForDroppedField(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	key := globalStatsTestKey
	_, changed, err := m.reconcileGlobalStats(ctx, []model.GlobalStatsKey{key}, 0, false)
	require.NoError(t, err)
	require.True(t, changed)

	coll := *m.GetCollection(10)
	version := coll.Schema.GetVersion() + 1
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 103, CollectionID: 10, PartitionID: 20, InsertChannel: key.VChannel, SchemaVersion: version,
		State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1, NumOfRows: 1,
	})))
	seal := func() error {
		view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 99}}
		_, err := m.UpdateSegmentsInfoAndDataView(ctx, view, UpdateStatusOperator(103, commonpb.SegmentState_Flushed))
		return err
	}
	require.ErrorIs(t, seal(), merr.ErrServiceNotReady)
	require.Equal(t, commonpb.SegmentState_Growing, m.GetSegment(ctx, 103).GetState())
	coll.Schema = GlobalStatsTestSchema()
	coll.Schema.Version = version
	m.MetaStore.PutCollection(&coll)
	require.NoError(t, seal())
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 103).GetState())
}

func TestGlobalStatsResetRetriesPartialRegistration(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	kv.limit = 1
	kv.afterWrite = func(map[string]string) error {
		kv.afterWrite = nil
		kv.failBefore = 1
		return nil
	}
	require.Error(t, m.ResetBM25Stats(ctx, 10))
	channel := globalStatsTestKey.VChannel
	for _, current := range []*Meta{m, newGlobalStatsTestMeta(t, ctx, kv, 101)} {
		require.Len(t, current.globalStats.fieldInstances(10, channel, 100), 2)
		require.Len(t, current.globalStats.fieldInstances(10, channel, 101), 1)
	}
	m = newGlobalStatsTestMeta(t, ctx, kv, 101)
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	m = newGlobalStatsTestMeta(t, ctx, kv, 101)
	for field, latest := range map[int64]int64{100: 3, 101: 2} {
		active := m.globalStats.fieldInstances(10, channel, field)
		require.Len(t, active, 2)
		require.EqualValues(t, 1, active.serving().Key.GlobalID)
		require.Zero(t, active[latest].Version)
	}
	stale := globalStatsTestKey
	stale.GlobalID = 2
	require.Equal(t, []model.GlobalStatsKey{stale}, m.RetiredGlobalStats(ctx))
	_, changed, err := m.reconcileGlobalStats(ctx, []model.GlobalStatsKey{stale}, 0, false)
	require.NoError(t, err)
	require.False(t, changed)
	require.NoError(t, m.DropGlobalStatsInstance(ctx, stale))
	require.Nil(t, m.globalStats.get(stale))
}

func TestGlobalStatsResetFlushFitsDefaultTransaction(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	kv.limit = 64
	m := newGlobalStatsTestMeta(t, ctx, kv, 101, 102, 103, 104, 105, 106, 107, 108, 109)
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	seedGlobalStatsSegment(t, m, 11)
	update := globalStatsFlush(11)
	for field := int64(101); field <= 109; field++ {
		update.Deltas = append(update.Deltas, model.GlobalStatsDelta{
			FieldID: field, Format: model.GlobalStatsFormatMap, PartitionID: 20, FileIDs: []int64{1000 + field},
		})
	}
	view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}
	kv.attempts = nil
	attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, applied, err := m.updateSegmentsInfoWithStats(attempt, update, view, UpdateImportedRows(11, 1), UpdateStatusOperator(11, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	require.Len(t, kv.attempts, 1)
	require.Len(t, kv.attempts[0], 62, "two heads per field plus the seal and DataView")
}

func TestGlobalStatsResetFlushReplaysOverflowBeforeSeal(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 200)
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	seedGlobalStatsSegment(t, m, 11)
	kv.limit = 2 // Only the segment and DataView fit together.
	attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	kv.afterWrite = func(map[string]string) error {
		kv.afterWrite = nil
		cancel()
		return attempt.Err()
	}
	update := twoFieldGlobalStatsFlush(11)
	view := &viewpb.DataViewOfCollection{CollectionId: 10, DataVersion: &viewpb.DataVersion{StreamingVersion: 1}}
	ops := []UpdateOperator{UpdateImportedRows(11, 1), UpdateStatusOperator(11, commonpb.SegmentState_Flushed)}
	_, _, err := m.updateSegmentsInfoWithStats(attempt, update, view, ops...)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, m.globalStats.get(globalStatsTestKey).Version)
	m = newGlobalStatsTestMeta(t, ctx, kv, 200)
	require.Equal(t, commonpb.SegmentState_Growing, m.GetSegment(ctx, 11).GetState())
	views, err := metastore.ListDataViews(ctx, m.Catalog)
	require.NoError(t, err)
	require.Empty(t, views)
	head := m.globalStats.get(globalStatsTestKey)
	require.Equal(t, []int64{110}, head.Partitions[0].DiffFiles())
	require.Nil(t, m.SelectGlobalStatsCompactionInputs(head, 1, 0, nil))

	update.Deltas[0].FileIDs = []int64{999} // Replay can produce a new file for the same owner.
	kv.attempts = nil
	retry, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	_, applied, err := m.updateSegmentsInfoWithStats(retry, update, view, ops...)
	require.NoError(t, err)
	require.True(t, applied)
	require.Len(t, kv.attempts, 1, "only the final atomic transaction uses MultiSaveAndRemove")
	require.Len(t, kv.attempts[0], 2)
	m = newGlobalStatsTestMeta(t, ctx, kv, 200)
	views, err = metastore.ListDataViews(ctx, m.Catalog)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 11).GetState())
	for info := range m.globalStats.all() {
		require.True(t, m.globalStats.isMerged(info, 11))
		require.Len(t, info.Partitions[0].DiffFiles(), 1)
	}
	require.Equal(t, []int64{110}, m.globalStats.get(globalStatsTestKey).Partitions[0].DiffFiles())
}

func TestGlobalStatsResetReplacesUnfinishedGeneration(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv, 101)
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	first, second := globalStatsTestKey, globalStatsTestKey
	first.GlobalID = 2
	second.FieldID = 101
	kv.attempts = nil
	_, changed, err := m.reconcileGlobalStats(ctx, []model.GlobalStatsKey{first}, 0, false)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, kv.attempts, 1)
	require.Len(t, kv.attempts[0], 2, "completion publishes only the version and complete columns")
	for key := range kv.attempts[0] {
		require.NotContains(t, key, "/info")
	}

	m = newGlobalStatsTestMeta(t, ctx, kv, 101)
	require.NoError(t, m.ResetBM25Stats(ctx, 10))
	require.EqualValues(t, 1, projectedGlobal(t, m, first).GetRef().GetField().GetVersion())
	require.Zero(t, projectedGlobal(t, m, second).GetRef().GetField().GetVersion())
	for _, key := range []model.GlobalStatsKey{first, second} {
		instances := m.globalStats.fieldInstances(10, key.VChannel, key.FieldID)
		require.Len(t, instances, 2)
		require.Equal(t, key, instances.serving().Key)
		require.NotNil(t, instances[3])
	}
}

type retainedStatsViews struct {
	dataview.Manager
	refs []*viewpb.GlobalStatsInfo
}

func (v retainedStatsViews) ReferencedGlobalStats() []*viewpb.GlobalStatsInfo { return v.refs }

func TestGlobalStatsFileIDsIncludesAllPublishers(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	old := m.globalStats.get(globalStatsTestKey).Clone()
	old.Main = 700
	old.Partitions = []model.GlobalStatsPartition{{PartitionID: 20, Main: 701}}
	seedGlobalStatsSegment(t, m, 101)
	_, _, err := flushGlobalStats(ctx, m, 101)
	require.NoError(t, err)
	m.DataViewManager = retainedStatsViews{refs: []*viewpb.GlobalStatsInfo{old.IntoProto()}}
	m.globalStats.imports.Insert(201, model.ImportGlobalStats{100: {"map": {801}}})
	m.segmentChangeGroups = map[int64]*model.SegmentChangeGroup{42: {GroupID: 42, State: model.SegmentChangeStateReady, GlobalStats: []*datapb.GlobalStatsDelta{{FileIds: []int64{901}}}}}
	files := m.GlobalStatsFileIDs()
	for _, id := range []int64{700, 701, 801, 901, 1010} {
		require.Contains(t, files, id)
	}
	require.NoError(t, m.GCGlobalStatsCoverage(ctx, gcRunning))
	require.NotContains(t, m.GlobalStatsFileIDs(), int64(801))
	instances, err := metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Len(t, instances, 1)
}
