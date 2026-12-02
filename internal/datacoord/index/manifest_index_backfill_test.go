// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package index

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	metastorekv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestManifestIndexBackfillPersistsSummariesAcrossRestart(t *testing.T) {
	ctx := t.Context()
	meta.WithSegmentIndexManifestWrites(t, true)
	SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillEnabled, "true")
	store := meta.NewFakeManifestStore(t)
	kv := &FailBackfillCatalogKV{MetaMemoryKV: meta.NewMetaMemoryKV()}
	catalog := metastorekv.NewCatalog(kv, "", "")
	mt := BootMigrationMeta(t, catalog, meta.RestartCollID)
	im := mt.IndexCatalog.(*IndexMeta)
	SeedLegacyBackfillRecord(t, mt, meta.RestartSegID, meta.RestartBuildID)
	emptySegment, emptyBuild := meta.RestartSegID+1, meta.RestartBuildID+1
	SeedLegacyBackfillRecord(t, mt, emptySegment, emptyBuild)
	require.NoError(t, im.FinishTask(&workerpb.IndexTaskInfo{BuildID: emptyBuild, State: commonpb.IndexState_Finished}))
	beforeBackfill := mt.GetSegment(ctx, meta.RestartSegID).SegmentInfo
	emptyBase := mt.GetSegment(ctx, emptySegment).GetManifestPath()

	inspector := NewMigrationBackfillInspector(ctx, mt)
	kv.FailAtomicUpdate = true
	require.True(t, inspector.runOnce(ctx))
	require.Equal(t, beforeBackfill.GetManifestPath(), mt.GetSegment(ctx, meta.RestartSegID).GetManifestPath())

	rows, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	require.Len(t, rows, 2)

	kv.FailAtomicUpdate = false
	require.True(t, inspector.runOnce(ctx))
	require.False(t, inspector.runOnce(ctx))
	rows, err = metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.False(t, im.HasBuildInfo(meta.RestartBuildID))
	require.False(t, im.HasBuildInfo(emptyBuild))
	segment := mt.GetSegment(ctx, meta.RestartSegID)

	require.Len(t, segment.GetIndexSummaries(), 1)
	require.True(t, segment.GetIndexSummaries()[0].GetHasArtifact())

	empty := mt.GetSegment(ctx, emptySegment)
	require.Equal(t, emptyBase, empty.GetManifestPath())

	require.False(t, empty.GetManifestHasIndex())
	require.Len(t, empty.GetIndexSummaries(), 1)
	require.False(t, empty.GetIndexSummaries()[0].GetHasArtifact())

	legacyIndex := model.CloneIndex(im.GetIndexesForCollection(meta.RestartCollID, "vec_idx")[0])
	legacyIndex.IndexID++
	legacyIndex.IndexName = "legacy"
	require.NoError(t, im.CreateIndex(ctx, legacyIndex))
	legacyBuild := emptyBuild + 1
	legacyLayout := indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED
	require.NoError(t, im.AddSegmentIndex(ctx, &model.SegmentIndex{
		CollectionID: meta.RestartCollID, PartitionID: RestartPartID, SegmentID: meta.RestartSegID,
		IndexID: legacyIndex.IndexID, BuildID: legacyBuild, IndexState: commonpb.IndexState_InProgress,
		IndexStorePathVersion: legacyLayout,
	}))
	require.NoError(t, mt.FinishTask(ctx, &workerpb.IndexTaskInfo{
		BuildID: legacyBuild, State: commonpb.IndexState_Finished, IndexFileKeys: []string{"legacy.bin"},
		IndexStorePathVersion: legacyLayout,
	}))

	meta.WithSegmentIndexManifestWrites(t, false)
	SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillEnabled, "false")
	before := store.ReadCount
	restarted := BootMigrationMeta(t, catalog, meta.RestartCollID)
	require.Equal(t, before, store.ReadCount)

	afterRestart := restarted.GetSegment(ctx, meta.RestartSegID)

	restartedIndex := restarted.IndexCatalog.(*IndexMeta)
	definitions := map[int64]*indexpb.IndexInfo{
		meta.RestartIndexID: {FieldID: meta.RestartFieldID},
		legacyIndex.IndexID: {FieldID: legacyIndex.FieldID},
	}
	records, err := restarted.ResolveSegmentIndexes(ctx, afterRestart.SegmentInfo,
		restartedIndex.GetSegmentIndexTasks(meta.RestartCollID, meta.RestartSegID), definitions)
	require.NoError(t, err)
	require.Equal(t, []string{"0", "1"}, records[meta.RestartIndexID].IndexFileKeys)
	require.Equal(t, []string{"legacy.bin"}, records[legacyIndex.IndexID].IndexFileKeys)
	require.Equal(t, legacyLayout, records[legacyIndex.IndexID].IndexStorePathVersion)
	require.False(t, restarted.IndexCatalog.HasBuildInfo(meta.RestartBuildID))
}

func TestManifestIndexBackfillBatchesWholeSegment(t *testing.T) {
	for _, txnLimit := range []int{128, 3} {
		t.Run(fmt.Sprintf("txn_%d", txnLimit), func(t *testing.T) {
			meta.WithSegmentIndexManifestWrites(t, true)
			store := meta.NewFakeManifestStore(t)
			ctx := context.Background()
			kv := &FailBackfillCatalogKV{MetaMemoryKV: meta.NewMetaMemoryKV()}
			catalog := metastorekv.NewCatalog(kv, "", "")
			m := BootMigrationMeta(t, catalog, meta.RestartCollID)
			records := SeedLegacyBackfillIndexes(t, m, 5)
			SeedLegacyBackfillRecord(t, m, meta.RestartSegID+1, meta.RestartBuildID-1)
			for item, value := range map[*paramtable.ParamItem]string{
				&Params.DataCoordCfg.ManifestIndexBackfillBatchSize: "1",
				&Params.MetaStoreCfg.MaxEtcdTxnNum:                  fmt.Sprint(txnLimit),
			} {
				previous := item.GetValue()
				Params.Save(item.Key, value)
				t.Cleanup(func() { Params.Save(item.Key, previous) })
			}
			meta.WithSegmentIndexManifestWrites(t, true)
			inspector := NewMigrationBackfillInspector(ctx, m)
			work, pending := inspector.scan(ctx)
			require.Len(t, work, 1)
			require.Len(t, work[0].records, 5, "the record budget must not split a segment")
			assert.Equal(t, 6, pending)
			next, pending := inspector.scan(ctx)
			require.Len(t, next, 1)
			assert.Equal(t, meta.RestartSegID+1, next[0].segment.GetID(), "a failing group must not starve other segments")
			assert.Equal(t, 6, pending)
			kv.AtomicUpdateSizes = nil
			require.Equal(t, 5, inspector.execute(ctx, work))
			expectedCommits := (5 + txnLimit - 2) / (txnLimit - 1)
			assert.Equal(t, expectedCommits, store.CommitCount)
			require.Len(t, kv.AtomicUpdateSizes, expectedCommits)
			for _, size := range kv.AtomicUpdateSizes {
				assert.LessOrEqual(t, size, txnLimit)
			}
			rows, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, meta.RestartBuildID-1, rows[0].BuildID)
			published := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()
			require.Len(t, store.BackfillEntriesAt(published), 5)
			restarted := BootMigrationMeta(t, catalog, meta.RestartCollID)
			segment := restarted.GetSegment(ctx, meta.RestartSegID)

			require.Len(t, segment.GetIndexSummaries(), len(records))
			for _, record := range records {
				require.False(t, restarted.IndexCatalog.HasBuildInfo(record.BuildID))
			}
		})
	}
}

func TestManifestIndexBackfillMovesCatalogRowAtomically(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, false)
	store := meta.NewFakeManifestStore(t)
	ctx := context.TODO()

	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	m := BootMigrationMeta(t, catalog, meta.RestartCollID)
	SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)

	baseManifest := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()
	require.Empty(t, store.BackfillEntriesAt(baseManifest))
	persisted, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	assert.False(t, IndexManifestPublished(t, m.IndexCatalog.(*IndexMeta), meta.RestartBuildID))

	// Model the real upgrade boundary: provenance must be reconstructed from
	// the catalog source, not inherited from the process that finished the
	// legacy task.
	m = BootMigrationMeta(t, catalog, meta.RestartCollID)
	_, ok := m.IndexCatalog.(*IndexMeta).GetIndexJob(meta.RestartBuildID)
	require.True(t, ok)
	beforePublication, ok := m.IndexCatalog.(*IndexMeta).SegmentBuildInfo.Get(meta.RestartBuildID)
	require.True(t, ok)
	assert.False(t, IndexManifestPublished(t, m.IndexCatalog.(*IndexMeta), meta.RestartBuildID))

	meta.WithSegmentIndexManifestWrites(t, true)
	SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillEnabled, "true")
	m = BootMigrationMeta(t, catalog, meta.RestartCollID)
	inspector := NewMigrationBackfillInspector(ctx, m)
	inspector.runOnce(ctx)

	published := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()
	require.NotEqual(t, baseManifest, published)
	entries := store.BackfillEntriesAt(published)
	require.Len(t, entries, 1)
	assert.EqualValues(t, meta.RestartIndexID, entries[0].IndexID)
	assert.EqualValues(t, meta.RestartBuildID, entries[0].BuildID)
	assert.Equal(t, []string{"0", "1"}, entries[0].IndexFileKeys)
	assert.Empty(t, entries[0].Properties)
	assert.True(t, m.GetSegment(ctx, meta.RestartSegID).GetManifestHasIndex())

	persisted, err = metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	assert.Empty(t, persisted, "the manifest pointer and row deletion must commit together")
	_, ok = m.IndexCatalog.(*IndexMeta).GetIndexJob(meta.RestartBuildID)
	assert.False(t, ok, "persisted summaries replace completed task records")
	assert.False(t, beforePublication.ManifestPublished, "publication must not mutate a reader's snapshot")

	// Convergence is process-local immediately; a second tick creates no new
	// revision and reports no remaining catalog row.
	inspector.runOnce(ctx)
	assert.Equal(t, published, m.GetSegment(ctx, meta.RestartSegID).GetManifestPath())
	assert.Equal(t, 0, inspector.lastPending)

	// Failover starts with complete inventory from the catalog.
	restarted := BootMigrationMeta(t, catalog, meta.RestartCollID)

	segment := restarted.GetSegment(ctx, meta.RestartSegID)
	definitions := map[int64]*indexpb.IndexInfo{meta.RestartIndexID: {FieldID: meta.RestartFieldID}}
	inventory, err := restarted.ResolveSegmentIndexes(ctx, segment.SegmentInfo, nil, definitions)
	require.NoError(t, err)
	recovered := inventory[meta.RestartIndexID]
	require.NotNil(t, recovered)
	assert.Equal(t, commonpb.IndexState_Finished, recovered.IndexState)
	assert.Equal(t, []string{"0", "1"}, recovered.IndexFileKeys)
	_, pending := NewMigrationBackfillInspector(ctx, restarted).scan(ctx)
	assert.Zero(t, pending)
}

func TestManifestIndexBackfillRequiresBothSwitches(t *testing.T) {
	for _, tc := range []struct {
		name           string
		manifestWrites bool
		backfill       string
		loonFFI        string
		migrates       bool
	}{
		{name: "both disabled", backfill: "false", loonFFI: "true"},
		{name: "only backfill", backfill: "true", loonFFI: "true"},
		{name: "only manifest writes", manifestWrites: true, backfill: "false", loonFFI: "true"},
		{name: "both enabled", manifestWrites: true, backfill: "true", loonFFI: "true", migrates: true},
		{name: "without Loon FFI", manifestWrites: true, backfill: "true", loonFFI: "false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta.WithSegmentIndexManifestWrites(t, tc.manifestWrites)
			SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillEnabled, tc.backfill)
			SetMigrationTestParam(t, &Params.CommonCfg.UseLoonFFI, tc.loonFFI)
			store := meta.NewFakeManifestStore(t)
			ctx := t.Context()
			catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			m := BootMigrationMeta(t, catalog, meta.RestartCollID)
			SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)
			base := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()

			inspector := NewMigrationBackfillInspector(ctx, m)
			t.Cleanup(inspector.Stop)
			require.Equal(t, tc.migrates, inspector.runOnce(ctx))
			segment := m.GetSegment(ctx, meta.RestartSegID)
			rows, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
			require.NoError(t, err)
			if tc.migrates {
				require.NotEqual(t, base, segment.GetManifestPath())
				require.Len(t, store.BackfillEntriesAt(segment.GetManifestPath()), 1)
				require.Len(t, segment.GetIndexSummaries(), 1)
				require.Empty(t, rows)
				return
			}
			require.Equal(t, base, segment.GetManifestPath())
			require.Empty(t, segment.GetIndexSummaries())
			require.Zero(t, store.CommitCount)
			require.Len(t, rows, 1)
			require.EqualValues(t, meta.RestartBuildID, rows[0].BuildID)
		})
	}
}

func TestManifestIndexBackfillBatchRotatesPastFailures(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, false)
	ctx := context.TODO()
	m := BootMigrationMeta(t, metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", ""), meta.RestartCollID)
	for offset := int64(0); offset < 3; offset++ {
		SeedLegacyBackfillRecord(t, m, meta.RestartSegID+offset, meta.RestartBuildID+offset)
	}

	key := Params.DataCoordCfg.ManifestIndexBackfillBatchSize.Key
	previous := Params.DataCoordCfg.ManifestIndexBackfillBatchSize.GetValue()
	Params.Save(key, "1")
	t.Cleanup(func() { Params.Save(key, previous) })

	inspector := NewMigrationBackfillInspector(ctx, m)
	seen := make([]int64, 0, 3)
	for idx := 0; idx < 3; idx++ {
		work, pending := inspector.scan(ctx)
		require.Len(t, work, 1)
		require.Len(t, work[0].records, 1)
		assert.Equal(t, 3, pending, "batch limiting must not cap the completion signal")
		seen = append(seen, work[0].records[0].BuildID)
	}
	assert.Equal(t, []int64{meta.RestartBuildID, meta.RestartBuildID + 1, meta.RestartBuildID + 2}, seen)
}

func TestManifestIndexBackfillScansOnlyHealthyNonL0StorageV3(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*meta.SegmentInfo)
		pending int
	}{
		{name: "healthy StorageV3", mutate: func(*meta.SegmentInfo) {}, pending: 1},
		{name: "StorageV2", mutate: func(segment *meta.SegmentInfo) {
			segment.StorageVersion = storage.StorageV2
		}},
		{name: "L0", mutate: func(segment *meta.SegmentInfo) {
			segment.Level = datapb.SegmentLevel_L0
		}},
		{name: "dropped", mutate: func(segment *meta.SegmentInfo) {
			segment.State = commonpb.SegmentState_Dropped
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.TODO()
			m := BootMigrationMeta(t, metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", ""), meta.RestartCollID)
			SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)
			segment := m.GetSegment(ctx, meta.RestartSegID).Clone()
			test.mutate(segment)
			m.Segments.SetSegment(segment.GetID(), segment)

			work, pending := NewMigrationBackfillInspector(ctx, m).scan(ctx)
			assert.Equal(t, test.pending, pending)
			assert.Equal(t, test.pending, countManifestIndexBackfillRecords(work))
		})
	}
}

func TestManifestIndexBackfillSkipsTaskOnlyAndManifestOnlyRecords(t *testing.T) {
	base := &model.SegmentIndex{
		BuildID:       1,
		IndexState:    commonpb.IndexState_Finished,
		IndexFileKeys: []string{"0"},
	}
	assert.True(t, catalogBackfillCandidate(base))

	for name, mutate := range map[string]func(*model.SegmentIndex){
		"deleted":     func(index *model.SegmentIndex) { index.IsDeleted = true },
		"in progress": func(index *model.SegmentIndex) { index.IndexState = commonpb.IndexState_InProgress },
		"failed":      func(index *model.SegmentIndex) { index.IndexState = commonpb.IndexState_Failed },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := model.CloneSegmentIndex(base)
			mutate(candidate)
			assert.False(t, catalogBackfillCandidate(candidate))
		})
	}

	base.ManifestPublished = true
	assert.False(t, catalogBackfillCandidate(base),
		"a manifest-resident record has no catalog row to migrate")
}

func TestManifestIndexBackfillRetainsLegacyRowDomainRecord(t *testing.T) {
	ctx := t.Context()
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	m := BootMigrationMeta(t, catalog, meta.RestartCollID)
	SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)
	record, ok := m.IndexCatalog.(*IndexMeta).GetIndexJob(meta.RestartBuildID)
	require.True(t, ok)
	record = model.CloneSegmentIndex(record)
	record.LegacyRowDomain = true
	require.NoError(t, catalog.Update(ctx, metastore.SaveSegmentIndex(record)))

	restarted := BootMigrationMeta(t, catalog, meta.RestartCollID)
	inspector := NewMigrationBackfillInspector(ctx, restarted)
	work, pending := inspector.scan(ctx)
	require.Empty(t, work)
	require.Zero(t, pending)
	require.ErrorIs(t, inspector.backfillIndexes(ctx, record.SegmentID, record.BuildID), meta.ErrSegmentIndexBackfillSkipped)

	indexMeta := restarted.IndexCatalog.(*IndexMeta)
	_, err := indexMeta.StageSegmentIndexMutation(meta.SegmentIndexMutation{
		Type: meta.SegmentIndexBackfill, BuildID: record.BuildID, SegmentID: record.SegmentID,
	})
	require.ErrorIs(t, err, meta.ErrSegmentIndexBackfillSkipped)
	rows, err := metastore.ListSegmentIndexes(ctx, catalog, record.CollectionID)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.True(t, rows[0].LegacyRowDomain)
	require.Empty(t, restarted.GetSegment(ctx, record.SegmentID).GetIndexSummaries())
}

func TestManifestIndexBackfillIgnoresCopiedManifestRecord(t *testing.T) {
	meta.NewFakeManifestStore(t)
	ctx := context.TODO()
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	m := BootMigrationMeta(t, catalog, meta.RestartCollID)
	SeedBackfillIndexDefinition(t, m)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:               meta.RestartSegID,
		CollectionID:     meta.RestartCollID,
		PartitionID:      RestartPartID,
		State:            commonpb.SegmentState_Flushed,
		StorageVersion:   storage.StorageV3,
		ManifestPath:     packed.MarshalManifestPath("/tmp/test-backfill/copied", 1),
		ManifestHasIndex: true,
		IndexSummaries: []*datapb.SegmentIndexSummary{{
			IndexId: meta.RestartIndexID, FieldId: meta.RestartFieldID, BuildId: meta.RestartBuildID, HasArtifact: true,
		}},
	})))

	work, pending := NewMigrationBackfillInspector(ctx, m).scan(ctx)
	assert.Empty(t, work)
	assert.Zero(t, pending)
	persisted, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	assert.Empty(t, persisted)
}

func TestManifestIndexBackfillCatalogFailureKeepsRowAndPointer(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, false)
	store := meta.NewFakeManifestStore(t)
	ctx := context.TODO()

	kv := &FailBackfillCatalogKV{MetaMemoryKV: meta.NewMetaMemoryKV()}
	catalog := metastorekv.NewCatalog(kv, "", "")
	m := BootMigrationMeta(t, catalog, meta.RestartCollID)
	records := SeedLegacyBackfillIndexes(t, m, 3)
	base := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()

	meta.WithSegmentIndexManifestWrites(t, true)
	SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillEnabled, "true")
	kv.FailAtomicUpdate = true
	inspector := NewMigrationBackfillInspector(ctx, m)
	assert.True(t, inspector.runOnce(ctx), "catalog failure must keep periodic retries active")

	assert.Equal(t, base, m.GetSegment(ctx, meta.RestartSegID).GetManifestPath())
	persisted, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	require.Len(t, persisted, 3)
	for _, record := range records {
		assert.False(t, IndexManifestPublished(t, m.IndexCatalog.(*IndexMeta), record.BuildID))
	}
	_, pending := inspector.scan(ctx)
	assert.Equal(t, 3, pending)

	// The immutable orphan does not block retry; only the catalog pointer is
	// visible, and it still names the original base.
	kv.FailAtomicUpdate = false
	inspector.runOnce(ctx)
	published := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()
	assert.NotEqual(t, base, published)
	require.Len(t, store.BackfillEntriesAt(published), 3)
	persisted, err = metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	assert.Empty(t, persisted)
}

func TestBackfillMutationRequiresMatchingManifestEntry(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, false)
	meta.NewFakeManifestStore(t)
	ctx := context.TODO()
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	m := BootMigrationMeta(t, catalog, meta.RestartCollID)
	SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)
	base := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()

	err := m.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
		SegmentID:     meta.RestartSegID,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{Type: meta.SegmentIndexBackfill, BuildID: meta.RestartBuildID}},
		},
	})
	require.Error(t, err)
	assert.Equal(t, base, m.GetSegment(ctx, meta.RestartSegID).GetManifestPath())
	persisted, listErr := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, listErr)
	assert.Len(t, persisted, 1)
}

func TestBackfillMutationRejectsMismatchedSegmentIdentity(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, false)
	meta.NewFakeManifestStore(t)
	ctx := context.TODO()
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	m := BootMigrationMeta(t, catalog, meta.RestartCollID)
	SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)
	base := m.GetSegment(ctx, meta.RestartSegID).GetManifestPath()

	corrupt, ok := m.IndexCatalog.(*IndexMeta).GetIndexJob(meta.RestartBuildID)
	require.True(t, ok)
	corrupt.PartitionID++
	m.IndexCatalog.(*IndexMeta).updateSegmentIndex(corrupt)

	err := NewMigrationBackfillInspector(ctx, m).backfillIndexes(ctx, meta.RestartSegID, meta.RestartBuildID)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "targets collection/partition/segment")
	assert.Equal(t, base, m.GetSegment(ctx, meta.RestartSegID).GetManifestPath())
	persisted, listErr := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, listErr)
	assert.Len(t, persisted, 1)
	assert.False(t, IndexManifestPublished(t, m.IndexCatalog.(*IndexMeta), meta.RestartBuildID))
}

func TestBackfillMutationRejectsUnsupportedShapes(t *testing.T) {
	for _, shape := range []string{"noop", "duplicate index IDs", "worker result"} {
		t.Run(shape, func(t *testing.T) {
			meta.WithSegmentIndexManifestWrites(t, false)
			store := meta.NewFakeManifestStore(t)
			ctx := context.TODO()
			catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			m := BootMigrationMeta(t, catalog, meta.RestartCollID)
			SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)
			segment := m.GetSegment(ctx, meta.RestartSegID)
			record, _ := m.IndexCatalog.(*IndexMeta).GetIndexJob(meta.RestartBuildID)
			record.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
			entry, err := meta.BuildManifestIndexInfo(m, segment, record)
			require.NoError(t, err)
			commit := meta.SegmentManifestCommit{
				SegmentID: meta.RestartSegID,
				Mutation: meta.ManifestMutation{
					Type:    meta.ManifestMutationCommitUpdates,
					Updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{entry}},
				},
				CatalogMutation: meta.SegmentCatalogMutation{SegmentIndexes: []meta.SegmentIndexMutation{{
					Type: meta.SegmentIndexBackfill, BuildID: meta.RestartBuildID,
				}}},
			}
			switch shape {
			case "noop":
				commit.Mutation = meta.ManifestMutation{Type: meta.ManifestMutationNoop, ManifestPath: segment.GetManifestPath()}
			case "duplicate index IDs":
				second := entry
				second.BuildID++
				commit.Mutation.Updates.Indexes = append(commit.Mutation.Updates.Indexes, second)
				commit.CatalogMutation.SegmentIndexes = append(commit.CatalogMutation.SegmentIndexes,
					meta.SegmentIndexMutation{Type: meta.SegmentIndexBackfill, BuildID: second.BuildID})
			case "worker result":
				commit.CatalogMutation.SegmentIndexes[0].FinishedTask = &workerpb.IndexTaskInfo{BuildID: meta.RestartBuildID}
			}
			require.Error(t, m.CommitSegmentManifest(ctx, commit))
			assert.Zero(t, store.CommitCount)
			rows, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
			require.NoError(t, err)
			assert.Len(t, rows, 1)
			assert.Equal(t, segment.GetManifestPath(), m.GetSegment(ctx, meta.RestartSegID).GetManifestPath())
		})
	}
}

func TestManifestIndexBackfillScanDoesNotDuplicateArtifactMetadata(t *testing.T) {
	meta.WithSegmentIndexManifestWrites(t, false)
	meta.NewFakeManifestStore(t)
	ctx := context.Background()
	m := BootMigrationMeta(t, metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", ""), meta.RestartCollID)
	SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillBatchSize, "1")
	keys := make([]string, 65536)
	for idx := range keys {
		keys[idx] = "index-file"
	}
	for offset := range int64(4) {
		SeedLegacyBackfillRecord(t, m, meta.RestartSegID+offset, meta.RestartBuildID+offset)
		record, ok := m.IndexCatalog.(*IndexMeta).GetIndexJob(meta.RestartBuildID + offset)
		require.True(t, ok)
		record.IndexFileKeys = keys
		// Install a large immutable file list without serializing a synthetic
		// large catalog record. Scan still traverses the real build table.
		m.IndexCatalog.(*IndexMeta).updateSegmentIndex(record)
	}
	inspector := NewMigrationBackfillInspector(ctx, m)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	work, pending := inspector.scan(ctx)
	runtime.ReadMemStats(&after)
	require.Equal(t, 4, pending)
	require.Len(t, work, 1)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "batch selection must not copy the backlog's file-key slices")
}

func TestBulkImportCommitWakesIdleManifestIndexBackfill(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staged=%t", staged), func(t *testing.T) {
			ctx := t.Context()
			meta.WithSegmentIndexManifestWrites(t, true)
			SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillEnabled, "true")
			SetMigrationTestParam(t, &Params.DataCoordCfg.ManifestIndexBackfillInterval, "1")
			meta.NewFakeManifestStore(t)
			catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			mt := BootMigrationMeta(t, catalog, meta.RestartCollID)
			im := mt.IndexCatalog.(*IndexMeta)
			SeedLegacyBackfillRecord(t, mt, meta.RestartSegID, meta.RestartBuildID)
			require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(meta.RestartSegID, true)))

			inspector := NewMigrationBackfillInspector(ctx, mt)
			loopCtx, cancel := context.WithCancel(ctx)
			scans := make(chan bool, 1)
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				inspector.RunLoopForTest(loopCtx, func(active bool) {
					select {
					case scans <- active:
					case <-loopCtx.Done():
					}
				})
			}()
			defer func() {
				cancel()
				<-stopped
			}()
			select {
			case active := <-scans:
				require.False(t, active, "the finished legacy row is still importing")
			case <-time.After(5 * time.Second):
				t.Fatal("backfill did not scan the importing segment")
			}
			require.True(t, im.HasBuildInfo(meta.RestartBuildID))

			if staged {
				group, admitted, err := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
					GroupID: 10, SourceJobID: 10, Source: model.SegmentChangeSourceImportJob,
					CollectionID: meta.RestartCollID, PartitionID: RestartPartID, NewSegmentIDs: []int64{meta.RestartSegID},
				}, true, meta.UpdateCommitTimestamp(meta.RestartSegID, 10))
				require.NoError(t, err)
				require.True(t, admitted)
				require.Equal(t, model.SegmentChangeStateStaged, group.State)
			} else {
				require.NoError(t, mt.UpdateSegmentsInfo(ctx,
					meta.UpdateCommitTimestamp(meta.RestartSegID, 10), meta.UpdateIsImporting(meta.RestartSegID, false)))
			}
			require.False(t, mt.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
			require.Eventually(t, func() bool { return !im.HasBuildInfo(meta.RestartBuildID) },
				5*time.Second, 20*time.Millisecond, "the segment commit must wake the idle inspector")
			require.Len(t, mt.GetSegment(ctx, meta.RestartSegID).GetIndexSummaries(), 1)
			rows, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
			require.NoError(t, err)
			require.Empty(t, rows)
		})
	}
}
