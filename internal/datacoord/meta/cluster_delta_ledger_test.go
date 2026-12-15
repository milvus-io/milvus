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
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestClusterDeltaLedgerDoubleBufferAndInflight(t *testing.T) {
	ctx := context.Background()
	ledger := NewClusterDeltaLedger()
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch0", FieldId: 101}
	ledger.InitScope(scope, 1)

	// Empty inflight tracker MUST return currentSnapVer (never 0).
	require.EqualValues(t, 1, ledger.MinInflightVersion(scope, 1))
	require.EqualValues(t, 3, ledger.MinInflightVersion(scope, 3))

	// Register two in-flight tasks at V=1 and V=2.
	ledger.RegisterInflight(scope, 9001, 1)
	ledger.RegisterInflight(scope, 9002, 2)
	require.EqualValues(t, 1, ledger.MinInflightVersion(scope, 3))

	// Stale delta commit (baseSnapshotVer < activeSnapshotVer) is silently discarded.
	require.False(t, ledger.RecordCommit(999, 2, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          499,
		ChangedRows:         100,
	}))
	require.False(t, ledger.HasDeltaLogID(scope, 499))

	// Commit 2 change groups into open_batch(1); duplicate changeGroupID is idempotent.
	c1 := &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          501,
		GroupRowDeltas:      map[int64]int64{10: 5000},
		NullRowDeltas:       map[int64]int64{99: 12},
		ChangedRows:         5012,
	}
	require.True(t, ledger.RecordCommit(1001, 1, c1))
	require.False(t, ledger.RecordCommit(1001, 1, c1))
	require.True(t, ledger.RecordCommit(1002, 1, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          502,
		GroupRowDeltas:      map[int64]int64{10: 6000, 20: -100},
		ChangedRows:         6100,
	}))

	peek := ledger.PeekOpenBatch(scope, 1)
	require.EqualValues(t, 1, peek.ClusterStatsVersion)
	require.Equal(t, 2, peek.OpenFileCount)
	require.EqualValues(t, 11112, peek.OpenChangedRows)
	require.EqualValues(t, 11000, peek.OpenGroupDeltas[10])
	require.EqualValues(t, -100, peek.OpenGroupDeltas[20])
	require.EqualValues(t, 12, peek.OpenNullDeltas[99])
	require.False(t, peek.HasSealed)

	// Seal open_batch(1) -> sealed_batch(1) while task 9001 is still in-flight at V=1.
	sealed, err := ledger.SealForRefresh(ctx, nil, scope, 1)
	require.NoError(t, err)
	require.NotNil(t, sealed)
	require.EqualValues(t, 1, sealed.GetClusterStatsVersion())
	require.EqualValues(t, 1, sealed.GetMinInflightVersion())
	require.Equal(t, []int64{501, 502}, sealed.GetDeltaLogIds())
	require.EqualValues(t, 11000, sealed.GetSealedGroupDeltas()[10])
	require.EqualValues(t, -100, sealed.GetSealedGroupDeltas()[20])
	require.EqualValues(t, 12, sealed.GetSealedNullDeltas()[99])

	// Slow V1 task 9001 commits AFTER seal -> lands in open_batch(2), never lost or blocking.
	require.True(t, ledger.RecordCommit(1003, 1, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          503,
		GroupRowDeltas:      map[int64]int64{30: 2000},
		ChangedRows:         2000,
	}))
	ledger.UnregisterInflight(scope, 9001)
	require.EqualValues(t, 2, ledger.MinInflightVersion(scope, 2))

	// Refresh(1 -> 2) retries before publish -> gets exact same frozen sealed[1] (including frozen min_inflight_version=1).
	retrySealed, err := ledger.SealForRefresh(ctx, nil, scope, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, retrySealed.GetMinInflightVersion())
	require.Equal(t, []int64{501, 502}, retrySealed.GetDeltaLogIds())

	// Protected log IDs cover both sealed[1] and open_batch(2).
	protIDs := ledger.ProtectedDeltaLogIDs()
	require.Contains(t, protIDs, int64(501))
	require.Contains(t, protIDs, int64(502))
	require.Contains(t, protIDs, int64(503))

	// Publish V=2 (consumedVer=1) -> returns [501, 502]; 503 stays in open_batch(2).
	reclaimIDs := ledger.OnSnapshotPublished(scope, 2, 1)
	require.Equal(t, []int64{501, 502}, reclaimIDs)
	peek2 := ledger.PeekOpenBatch(scope, 2)
	require.EqualValues(t, 2, peek2.ClusterStatsVersion)
	require.Equal(t, 1, peek2.OpenFileCount)
	require.EqualValues(t, 2000, peek2.OpenGroupDeltas[30])
	require.False(t, peek2.HasSealed)

	// A delayed V1 patrol must not consume the next batch after V2 was published.
	stale, err := ledger.SealForRefresh(ctx, nil, scope, 1)
	require.NoError(t, err)
	require.Nil(t, stale)
	require.Equal(t, peek2, ledger.PeekOpenBatch(scope, 2))
	current, err := ledger.SealForRefresh(ctx, nil, scope, 2)
	require.NoError(t, err)
	require.Equal(t, []int64{503}, current.GetDeltaLogIds())
}

func TestClusterDeltaLedgerPureInlineCatalogCASAndNewMetaRecovery(t *testing.T) {
	ctx := context.Background()
	memKV := NewMetaMemoryKV()
	catalog := datacoordkv.NewCatalog(memKV, "", "")
	ledger := NewClusterDeltaLedger()
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch1", FieldId: 102}

	// 1. PrepareInitAction uses SaveClusterDeltaLedgerCAS(scope, nil, next) -> KeyNotExist predicate.
	unlock := ledger.LockScope(scope)
	initAct, applyInit := ledger.PrepareInitAction(scope, 1)
	require.NoError(t, catalog.Update(ctx, initAct))
	// Re-applying KeyNotExist action before applyInit fails CAS!
	require.ErrorIs(t, catalog.Update(ctx, initAct), predicates.ErrNotMet)
	applyInit()
	unlock()

	// 2. Pure inline >300 delta_log_ids (zero S3 manifest rollover).
	for i := 1; i <= 300; i++ {
		unlock := ledger.LockScope(scope)
		act, hasAct, applyCommit := ledger.PrepareCommit(scope, 1, int64(2000+i), &model.ClusterDeltaCommit{
			Scope:               scope,
			BaseSnapshotVersion: 1,
			DeltaLogID:          int64(7000 + i),
			GroupRowDeltas:      map[int64]int64{int64((i % 5) + 1): 10},
			ChangedRows:         10,
		})
		require.True(t, hasAct)
		require.NoError(t, catalog.Update(ctx, act))
		applyCommit()
		unlock()
	}
	peek := ledger.PeekOpenBatch(scope, 1)
	require.Equal(t, 300, peek.OpenFileCount)
	require.Len(t, ledger.ProtectedDeltaLogIDs(), 300)

	// 3. SealForRefresh(1) + concurrent open_batch(2) commit while Refresh runs.
	sealed, err := ledger.SealForRefresh(ctx, catalog, scope, 1)
	require.NoError(t, err)
	require.Len(t, sealed.GetDeltaLogIds(), 300)

	unlock = ledger.LockScope(scope)
	concurrentAct, hasConc, applyConc := ledger.PrepareCommit(scope, 1, 9999, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          8888,
		GroupRowDeltas:      map[int64]int64{11: 42, 22: 84},
		NullRowDeltas:       map[int64]int64{99: 3},
		ChangedRows:         126,
	})
	require.True(t, hasConc)
	require.NoError(t, catalog.Update(ctx, concurrentAct))
	applyConc()
	unlock()

	// 4. Crash & NewMeta recovery loads persisted sealed_batch + concurrent open_batch from Catalog!
	store := metacache.NewMetaStore(catalog)
	store.PutCollection(&CollectionInfo{ID: scope.GetCollectionId()})
	recoveredMeta, err := NewMeta(ctx, catalog, nil, store, nil, func(context.Context, []int64) (SegmentIndexCatalog, CompactionProtection, error) {
		return nil, nil, nil
	})
	require.NoError(t, err)
	recSealed := recoveredMeta.DeltaLedger().GetSealedBatch(scope)
	require.NotNil(t, recSealed)
	require.Len(t, recSealed.GetDeltaLogIds(), 300)
	recPeek := recoveredMeta.DeltaLedger().PeekOpenBatch(scope, 1)
	require.Equal(t, 1, recPeek.OpenFileCount)
	require.EqualValues(t, 126, recPeek.OpenChangedRows)
	require.EqualValues(t, 42, recPeek.OpenGroupDeltas[11])
	require.EqualValues(t, 3, recPeek.OpenNullDeltas[99])

	// 5. PreparePublishRefreshAction atomic single-txn CAS with DataView preserves concurrent open_* fields!
	unlock = recoveredMeta.DeltaLedger().LockScope(scope)
	pubAct, reclaimIDs, applyPub, err := recoveredMeta.DeltaLedger().PreparePublishRefreshAction(scope, 2, 1)
	require.NoError(t, err)
	require.Len(t, reclaimIDs, 300)
	dv2 := &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2},
	}
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(dv2), pubAct))
	applyPub()
	unlock()

	afterPub := recoveredMeta.DeltaLedger().PeekOpenBatch(scope, 2)
	require.False(t, afterPub.HasSealed)
	require.EqualValues(t, 2, afterPub.ClusterStatsVersion)
	require.Equal(t, 1, afterPub.OpenFileCount)
	require.EqualValues(t, 126, afterPub.OpenChangedRows)
	require.EqualValues(t, 42, afterPub.OpenGroupDeltas[11])

	// 6. Concurrent Truncate deleting the ledger key causes Refresh CAS to fail with predicates.ErrNotMet!
	_, err = recoveredMeta.DeltaLedger().SealForRefresh(ctx, catalog, scope, 2)
	require.NoError(t, err)
	unlock = recoveredMeta.DeltaLedger().LockScope(scope)
	stalePubAct, _, _, err := recoveredMeta.DeltaLedger().PreparePublishRefreshAction(scope, 3, 2)
	require.NoError(t, err)
	require.NoError(t, catalog.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(10)))
	dv3 := &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 3},
	}
	require.ErrorIs(t, catalog.Update(ctx, metastore.SaveDataView(dv3), stalePubAct), predicates.ErrNotMet)
	unlock()
}

func TestNewMetaHandlesTypedNilCatalogAndDependencies(t *testing.T) {
	ctx := context.Background()
	var typedNilCatalog *datacoordkv.Catalog
	var typedNilChunkMgr *storage.LocalChunkManager

	var mt *Meta
	var err error
	require.NotPanics(t, func() {
		mt, err = NewMeta(ctx, typedNilCatalog, typedNilChunkMgr, nil, nil,
			func(context.Context, []int64) (SegmentIndexCatalog, CompactionProtection, error) {
				return nil, nil, nil
			})
	})
	require.NoError(t, err)
	require.NotNil(t, mt)
	require.Nil(t, mt.Catalog)
	require.Nil(t, mt.ChunkManager)
	require.Nil(t, mt.IndexCatalog)
	require.False(t, mt.IsSegmentChangeCompactionExcluded(1, 100))
}

func TestPostTruncateHighVersionStaleCompactionRejectedInStagedAndDirectPaths(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog.(dataview.Catalog), nil)

	schema := &schemapb.CollectionSchema{
		Name: "truncate_stale_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:            2999,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     10,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 29990, EntriesNum: 10}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	// New post-Truncate incarnation starts at V=1 with analyze_version=200.
	newV1Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 200, 1, "newv1"),
	}
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, newV1Ref))
	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	unlock()

	lease, err := mt.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	dv := lease.DataView()
	// F2: Pre-truncate high version baseSnapshotVer=50 > active V=1 MUST return discard sentinel 0 (NEVER active+1=2).
	require.EqualValues(t, 0, clusterLedgerFloorFromView(dv, scope, 50))
	// Pre-truncate same version V=1 but superseded analyze_version=100 != 200 MUST also return 0.
	require.EqualValues(t, 0, clusterLedgerFloorFromViewWithAnalyze(dv, scope, 1, 100))
	// Matching incarnation V=1, analyze_version=200 returns 1.
	require.EqualValues(t, 1, clusterLedgerFloorFromViewWithAnalyze(dv, scope, 1, 200))
	lease.Deref()

	// Verify PrepareCommit discards stale high-version delta when floor == 0.
	unlock = mt.DeltaLedger().LockScope(scope)
	act, hasAct, _ := mt.DeltaLedger().PrepareCommit(scope, 0, 999, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 50,
		AnalyzeVersion:      100,
		DeltaLogID:          5555,
		GroupRowDeltas:      map[int64]int64{801: 999},
		ChangedRows:         999,
	})
	unlock()
	require.False(t, hasAct)
	require.Empty(t, act.Type)
	require.EqualValues(t, 0, mt.DeltaLedger().PeekOpenBatch(scope, 1).OpenChangedRows)

	// F6: Direct non-staged L2 MixCompaction with SegmentChangeEnabled=false and pre-truncate ClusterSnapshotVersion=50
	// must resolve floor=0 from DataViewManager (never hardcoded 1!) and discard the stale pre-truncate delta.
	prevSegChange := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	defer Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(prevSegChange)

	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     3001,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              500,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		IsSorted:               true,
		ClusterGroupId:         801,
		ClusterSnapshotVersion: 50,
		Binlogs:                []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 30010, EntriesNum: 500}}}},
	})))
	_, err = mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        7001,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        schema,
		InputSegments: []int64{3001},
	}, &datapb.CompactionPlanResult{
		PlanID:         7001,
		State:          datapb.CompactionTaskState_completed,
		GroupRowDeltas: map[int64]int64{801: -100},
		ChangedRows:    100,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:              3002,
			NumOfRows:              400,
			IsSorted:               true,
			ClusterGroupId:         801,
			ClusterSnapshotVersion: 50,
			InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 30020, EntriesNum: 400}}}},
		}},
	})
	require.NoError(t, err)
	require.EqualValues(t, 0, mt.DeltaLedger().PeekOpenBatch(scope, 1).OpenChangedRows,
		"stale pre-truncate V=50 direct L2 compaction must not fold negative delta into fresh V=1 ledger")

	// Valid V=1 direct L2 compaction with >130 binlog KVs (> MaxTxnOps=128) commits segment replacement + ledger atomically.
	manyBinlogs := make([]*datapb.Binlog, 0, 140)
	for i := 0; i < 140; i++ {
		manyBinlogs = append(manyBinlogs, &datapb.Binlog{LogID: int64(40000 + i), EntriesNum: 2})
	}
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     3101,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              300,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		IsSorted:               true,
		ClusterGroupId:         801,
		ClusterSnapshotVersion: 1,
		Binlogs:                []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 31010, EntriesNum: 300}}}},
	})))
	_, err = mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        7002,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        schema,
		InputSegments: []int64{3101},
	}, &datapb.CompactionPlanResult{
		PlanID:         7002,
		State:          datapb.CompactionTaskState_completed,
		GroupRowDeltas: map[int64]int64{801: -20},
		ChangedRows:    20,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:              3102,
			NumOfRows:              280,
			IsSorted:               true,
			ClusterGroupId:         801,
			ClusterSnapshotVersion: 1,
			InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: manyBinlogs}},
		}},
	})
	require.NoError(t, err)
	peekAfterValid := mt.DeltaLedger().PeekOpenBatch(scope, 1)
	require.EqualValues(t, -20, peekAfterValid.OpenGroupDeltas[801])
	require.EqualValues(t, 20, peekAfterValid.OpenChangedRows)
}

func TestSealForRefreshDropEpochRaceAndCleanPrepareInitAction(t *testing.T) {
	ctx := context.Background()
	memKV := NewMetaMemoryKV()
	catalog := datacoordkv.NewCatalog(memKV, "", "")
	ledger := NewClusterDeltaLedger()
	scope := &clusteringpb.ClusterScope{CollectionId: 40, PartitionId: 50, Channel: "ch1", FieldId: 101}

	unlock := ledger.LockScope(scope)
	initAct, applyInit := ledger.PrepareInitAction(scope, 5)
	require.NoError(t, catalog.Update(ctx, initAct))
	applyInit()
	act, hasAct, applyCommit := ledger.PrepareCommit(scope, 5, 111, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 5,
		DeltaLogID:          6001,
		GroupRowDeltas:      map[int64]int64{10: 500},
		ChangedRows:         500,
	})
	require.True(t, hasAct)
	require.NoError(t, catalog.Update(ctx, act))
	applyCommit()
	unlock()

	// Seal at V=5 so durable ledger has SealedBatch(V=5) and ClusterStatsVersion=5.
	sealed, err := ledger.SealForRefresh(ctx, catalog, scope, 5)
	require.NoError(t, err)
	require.NotNil(t, sealed)

	// Simulate DropCollection + Etcd delete: SealForRefresh after drop MUST return (nil, nil) and NOT resurrect Etcd key!
	require.NoError(t, catalog.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(40)))
	ledger.DropCollection(40)

	zombieSeal, err := ledger.SealForRefresh(ctx, catalog, scope, 5)
	require.NoError(t, err)
	require.Nil(t, zombieSeal)
	_, exists, err := catalog.GetClusterDeltaLedger(ctx, scope)
	require.NoError(t, err)
	require.False(t, exists, "SealForRefresh must never resurrect a dropped ledger in Etcd")

	// Even if stale in-memory state existed at V=5 with a SealedBatch, PrepareInitAction(scope, 1)
	// MUST construct a clean empty ledger at V=1 (never cloning stale SealedBatch or ClusterStatsVersion=5)
	// and clear seenChangeGroups so groupID 111 can commit in the new incarnation.
	ledger.SyncScopeFromPersisted(scope, &clusteringpb.ClusterDeltaLedgerProto{
		ClusterStatsVersion: 5,
		OpenChangedRows:     999,
		SealedBatch:         sealed,
	}, false)
	unlock = ledger.LockScope(scope)
	reinitAct, applyReinit := ledger.PrepareInitAction(scope, 1)
	require.NoError(t, catalog.Update(ctx, reinitAct))
	applyReinit()
	reAct, reHas, applyReCommit := ledger.PrepareCommit(scope, 1, 111, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          6002,
		GroupRowDeltas:      map[int64]int64{20: 300},
		ChangedRows:         300,
	})
	require.True(t, reHas, "PrepareInitAction must reset seenChangeGroups for the scope")
	require.NoError(t, catalog.Update(ctx, reAct))
	applyReCommit()
	unlock()

	freshPeek := ledger.PeekOpenBatch(scope, 1)
	require.EqualValues(t, 1, freshPeek.ClusterStatsVersion)
	require.False(t, freshPeek.HasSealed)
	require.Nil(t, ledger.GetSealedBatch(scope))
	require.EqualValues(t, 300, freshPeek.OpenChangedRows)
	require.EqualValues(t, 300, freshPeek.OpenGroupDeltas[20])
}

type failingDataViewReadCatalog struct {
	*datacoordkv.Catalog
	failRead bool
}

func (f *failingDataViewReadCatalog) ListClusterRecoveryDataViews(ctx context.Context, collectionID int64) ([]*viewpb.DataViewOfCollection, error) {
	if f.failRead {
		return nil, errors.New("injected transient etcd read failure")
	}
	return f.Catalog.ListClusterRecoveryDataViews(ctx, collectionID)
}

func TestRecoveryPropagatesDataViewCatalogReadErrorFailClosed(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)

	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	failCat := &failingDataViewReadCatalog{Catalog: baseCat, failRead: true}
	mt.Catalog = failCat

	// latestPersistedRecoveryDataView must propagate catalog read errors fail-closed instead of returning nil.
	dv, supported, dvErr := mt.latestPersistedRecoveryDataView(ctx, 10)
	require.True(t, supported)
	require.Error(t, dvErr)
	require.Nil(t, dv)

	// Reconciling a non-terminal group carrying a DeltaLogID==0 scalar/special-group ClusterDeltaCommit
	// must fail closed when DataView cannot be read from catalog, leaving DeltaLedger untouched (zero double-counting).
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	mt.DeltaLedger().InitScope(scope, 1)

	g := &model.SegmentChangeGroup{
		GroupID:      8801,
		SourceJobID:  8801,
		Source:       model.SegmentChangeSourceMixCompaction,
		CollectionID: 10,
		PartitionID:  20,
		VChannel:     "ch-1",
		State:        model.SegmentChangeStateCommitted,
		ClusterDelta: &model.ClusterDeltaCommit{
			Scope:               scope,
			BaseSnapshotVersion: 1,
			DeltaLogID:          0, // Scalar / G_special delta has no DeltaLogID dedup anchor
			GroupRowDeltas:      map[int64]int64{501: -50},
			ChangedRows:         50,
		},
	}
	pack := &UpdateSegmentPack{
		Meta:       mt,
		Segments:   make(map[int64]*SegmentInfo),
		Increments: make(map[int64]metastore.BinlogsIncrement),
	}
	mt.groupMu.Lock()
	applyErr := mt.applySegmentChangesLocked(ctx, nil, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(g)}, nil, true, pack)
	mt.groupMu.Unlock()
	require.Error(t, applyErr, "recovery must fail closed on DataView read error rather than double-applying DeltaLogID==0 delta")
	require.EqualValues(t, 0, mt.DeltaLedger().PeekOpenBatch(scope, 1).OpenChangedRows)
}

func TestPrivateSortExpiredRowsFoldNegativeClusterDeltaAndO1ExclusionIndex(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog.(dataview.Catalog), nil)

	schema := &schemapb.CollectionSchema{
		Name: "priv_sort_delta_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:            2999,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     10,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 29990, EntriesNum: 10}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	// Add L1 parent segment 4001 (1000 rows) first so RecomputeNow materializes partition 20 in DataView.
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:            4001,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     1000,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 40010, EntriesNum: 1000}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v1Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 1, "att1"),
	}
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))
	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	unlock()

	// Stage an L1 ClusterShuffle group with unsorted L2 output 4002 (1000 rows).
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     4002,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              1000,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		IsSorted:               false,
		IsInvisible:            true,
		ClusterGroupId:         501,
		ClusterSnapshotVersion: 1,
		Binlogs:                []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 40020, EntriesNum: 1000}}}},
	})))

	stagedGroup, ok, err := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID:              9100,
		SourceJobID:          9100,
		Source:               model.SegmentChangeSourceClusterShuffle,
		CollectionID:         10,
		PartitionID:          20,
		VChannel:             "ch-1",
		NewSegmentIDs:        []int64{4002},
		SupersededSegmentIDs: []int64{4001},
		Cluster: &model.ClusterChangeState{
			Kind:                model.ClusterChangeKindShuffle,
			ExpectedSnapshot:    v1Ref,
			BaseSnapshotVersion: 1,
		},
		ClusterDelta: &model.ClusterDeltaCommit{
			Scope:               scope,
			BaseSnapshotVersion: 1,
			AnalyzeVersion:      1,
			DeltaLogID:          7001,
			GroupRowDeltas:      map[int64]int64{501: 1000},
			ChangedRows:         1000,
		},
	}, true)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, stagedGroup)

	// F21: O(1) IsSegmentChangeCompactionExcluded matches SegmentChangeCompactionExclusions.
	require.True(t, mt.IsSegmentChangeCompactionExcluded(10, 4001))
	require.True(t, mt.IsSegmentChangeCompactionExcluded(10, 4002))
	require.False(t, mt.IsSegmentChangeCompactionExcluded(10, 9999))

	// F12: Required Private Sort filters 150 field-TTL expired rows (1000 -> 850 rows) and emits extra delta log 7002.
	sortTask := &datapb.CompactionTask{
		PlanID:                 9101,
		Type:                   datapb.CompactionType_SortCompaction,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		InputSegments:          []int64{4002},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 4003, End: 4004},
	}
	require.True(t, mt.ReserveGroupSort(sortTask))
	_, err = mt.CompleteCompactionMutation(ctx, sortTask, &datapb.CompactionPlanResult{
		PlanID:            9101,
		State:             datapb.CompactionTaskState_completed,
		ClusterDeltaLogId: 7002,
		GroupRowDeltas:    map[int64]int64{501: -150},
		ChangedRows:       150,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:              4003,
			NumOfRows:              850,
			IsSorted:               true,
			ClusterGroupId:         501,
			ClusterSnapshotVersion: 1,
			InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 40030, EntriesNum: 850}}}},
		}},
	})
	require.NoError(t, err)

	updatedGroup := mt.GetSegmentChangeGroup(ctx, 10, 9100)
	require.NotNil(t, updatedGroup)
	require.NotNil(t, updatedGroup.ClusterDelta)
	require.EqualValues(t, 850, updatedGroup.ClusterDelta.GroupRowDeltas[501],
		"Private Sort expired rows (-150) must be folded into staged group's +1000 GroupRowDeltas -> +850")
	require.Equal(t, []int64{7001, 7002}, updatedGroup.ClusterDelta.AllDeltaLogIDs())

	// Fold into ClusterDeltaLedger and verify both delta logs and adjusted row counts land in open_batch.
	unlock = mt.DeltaLedger().LockScope(scope)
	cAct, cHas, applyC := mt.DeltaLedger().PrepareCommit(scope, 1, updatedGroup.GroupID, updatedGroup.ClusterDelta)
	require.True(t, cHas)
	require.NoError(t, mt.Catalog.Update(ctx, cAct))
	applyC()
	unlock()

	peek := mt.DeltaLedger().PeekOpenBatch(scope, 1)
	require.EqualValues(t, 850, peek.OpenGroupDeltas[501])
	require.Equal(t, 2, peek.OpenFileCount)
	prot := mt.DeltaLedger().ProtectedDeltaLogIDs()
	require.Contains(t, prot, int64(7001))
	require.Contains(t, prot, int64(7002))
}

type ambiguousCommitLedgerCatalog struct {
	*datacoordkv.Catalog
	ambiguousCommits atomic.Int32
	failReads        atomic.Int32
	failViewReads    atomic.Int32
	onRead           func(scope *clusteringpb.ClusterScope)
}

func (c *ambiguousCommitLedgerCatalog) ListClusterRecoveryDataViews(
	ctx context.Context,
	collectionID int64,
) ([]*viewpb.DataViewOfCollection, error) {
	if c.failViewReads.Add(-1) >= 0 {
		return nil, errors.New("injected transient etcd DataView read failure")
	}
	return c.Catalog.ListClusterRecoveryDataViews(ctx, collectionID)
}

func (c *ambiguousCommitLedgerCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	hasLedgerSave := false
	for _, a := range actions {
		if a.Type == metastore.ActionUpdate {
			if _, ok := a.Entry.(metastore.ClusterDeltaLedgerEntry); ok {
				hasLedgerSave = true
				break
			}
		}
	}
	if err := c.Catalog.Update(ctx, actions...); err != nil {
		return err
	}
	if hasLedgerSave && c.ambiguousCommits.Add(-1) >= 0 {
		return context.DeadlineExceeded
	}
	return nil
}

func (c *ambiguousCommitLedgerCatalog) GetClusterDeltaLedger(
	ctx context.Context,
	scope *clusteringpb.ClusterScope,
) (*clusteringpb.ClusterDeltaLedgerProto, bool, error) {
	if c.onRead != nil {
		c.onRead(scope)
	}
	if c.failReads.Add(-1) >= 0 {
		return nil, false, errors.New("injected transient etcd read failure")
	}
	return c.Catalog.GetClusterDeltaLedger(ctx, scope)
}

func TestAmbiguousCatalogCommitReconcilesUnderScopeLockForPrepareCommitAndSealForRefresh(t *testing.T) {
	paramtable.Init()
	prev := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(prev) })

	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	wrappedCat := &ambiguousCommitLedgerCatalog{Catalog: baseCat}
	mt.Catalog = wrappedCat

	schema := &schemapb.CollectionSchema{
		Name:    "f1_ambiguous_coll",
		Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}

	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	unlock()

	for _, id := range []int64{101, 102, 103} {
		require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID:                     id,
			CollectionID:           10,
			PartitionID:            20,
			InsertChannel:          "ch-1",
			NumOfRows:              100,
			State:                  commonpb.SegmentState_Flushed,
			Level:                  datapb.SegmentLevel_L2,
			IsSorted:               true,
			ClusterGroupId:         501,
			ClusterSnapshotVersion: 1,
			Binlogs:                []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: id * 10, EntriesNum: 100}}}},
		})))
	}

	// 1. Ambiguous commit + failed reconciliation read leaves scope marked dirty and blocks stale writes!
	wrappedCat.ambiguousCommits.Store(1)
	wrappedCat.failReads.Store(2) // fail post-Update reconciliation AND the next EnsureScopeSyncedLocked attempt
	_, err = mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        901,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        schema,
		InputSegments: []int64{101},
	}, &datapb.CompactionPlanResult{
		PlanID:            901,
		ClusterDeltaLogId: 6101,
		GroupRowDeltas:    map[int64]int64{501: -20},
		ChangedRows:       20,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:              201,
			NumOfRows:              80,
			IsSorted:               true,
			ClusterGroupId:         501,
			ClusterSnapshotVersion: 1,
			InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2010, EntriesNum: 80}}}},
		}},
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, mt.DeltaLedger().IsScopeDirty(scope), "failed reconciliation read must leave scope marked dirty")

	// Next MixCompaction must fail closed before writing stale memory while GetClusterDeltaLedger still errors!
	_, err = mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        902,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        schema,
		InputSegments: []int64{102},
	}, &datapb.CompactionPlanResult{
		PlanID:            902,
		ClusterDeltaLogId: 6102,
		GroupRowDeltas:    map[int64]int64{501: -10},
		ChangedRows:       10,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:              202,
			NumOfRows:              90,
			IsSorted:               true,
			ClusterGroupId:         501,
			ClusterSnapshotVersion: 1,
			InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2020, EntriesNum: 90}}}},
		}},
	})
	require.Error(t, err)

	// Once GetClusterDeltaLedger recovers, EnsureScopeSyncedLocked reloads 6101 and folds 6102 ON TOP (never erasing 6101)!
	_, err = mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        902,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        schema,
		InputSegments: []int64{102},
	}, &datapb.CompactionPlanResult{
		PlanID:            902,
		ClusterDeltaLogId: 6102,
		GroupRowDeltas:    map[int64]int64{501: -10},
		ChangedRows:       10,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:              202,
			NumOfRows:              90,
			IsSorted:               true,
			ClusterGroupId:         501,
			ClusterSnapshotVersion: 1,
			InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2020, EntriesNum: 90}}}},
		}},
	})
	require.NoError(t, err)
	require.False(t, mt.DeltaLedger().IsScopeDirty(scope))
	require.True(t, mt.DeltaLedger().HasDeltaLogID(scope, 6101), "reconciled delta 6101 must not be overwritten")
	require.True(t, mt.DeltaLedger().HasDeltaLogID(scope, 6102))

	// 2. SealForRefresh ambiguous timeout reconciles under LockScope and returns frozen SealedBatch idempotently!
	mt.DeltaLedger().RegisterInflight(scope, 999, 1)
	wrappedCat.ambiguousCommits.Store(1)
	sealed, err := mt.DeltaLedger().SealForRefresh(ctx, mt.Catalog, scope, 1)
	require.NoError(t, err)
	require.NotNil(t, sealed)
	require.Equal(t, []int64{6101, 6102}, sealed.GetDeltaLogIds())
	require.EqualValues(t, 1, sealed.GetMinInflightVersion())
	require.EqualValues(t, -30, sealed.GetSealedGroupDeltas()[501])

	// Subsequent patrol SealForRefresh returns the exact same SealedBatch without CAS ErrNotMet livelock.
	sealedRetry, err := mt.DeltaLedger().SealForRefresh(ctx, mt.Catalog, scope, 1)
	require.NoError(t, err)
	require.Equal(t, sealed.GetDeltaLogIds(), sealedRetry.GetDeltaLogIds())
	require.Equal(t, sealed.GetMinInflightVersion(), sealedRetry.GetMinInflightVersion())
}

func TestReconcilePersistedClusterPublishLocksBeforeLedgerReadAndRequiresBothReads(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	wrappedCat := &ambiguousCommitLedgerCatalog{Catalog: baseCat}
	mt.Catalog = wrappedCat
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(wrappedCat, nil)

	schema := &schemapb.CollectionSchema{
		Name: "f2_reconcile_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 10010, EntriesNum: 100}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v1Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 1, "att1"),
	}
	v2Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 2,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 2, "att2"),
	}

	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))
	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, baseCat.Update(ctx, initAct))
	applyInit()
	unlock()

	unlock = mt.DeltaLedger().LockScope(scope)
	act1, ok1, apply1 := mt.DeltaLedger().PrepareCommit(scope, 1, 102, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          7702,
		GroupRowDeltas:      map[int64]int64{501: 5},
		ChangedRows:         5,
	})
	require.True(t, ok1)
	require.NoError(t, baseCat.Update(ctx, act1))
	apply1()
	unlock()

	_, err = mt.DeltaLedger().SealForRefresh(ctx, baseCat, scope, 1)
	require.NoError(t, err)

	// Simulate an ambiguous Refresh V=2 atomic commit that ALREADY landed in Etcd without applying in-memory!
	view, _, dvAbort, err := mt.DataViewManager.PrepareClusterStatsSnapshot(ctx, v1Ref, v2Ref)
	require.NoError(t, err)
	unlock = mt.DeltaLedger().LockScope(scope)
	pubAct, _, _, err := mt.DeltaLedger().PreparePublishRefreshAction(scope, 2, 1)
	require.NoError(t, err)
	require.NoError(t, baseCat.Update(ctx, metastore.SaveDataView(view), pubAct))
	unlock()
	dvAbort()

	// Assert LockScope(scope) IS HELD when GetClusterDeltaLedger runs during ReconcilePersistedClusterPublish!
	var lockHeldDuringRead atomic.Bool
	wrappedCat.onRead = func(sc *clusteringpb.ClusterScope) {
		key := MakeClusterScopeKey(sc)
		mt.DeltaLedger().mu.Lock()
		held := mt.DeltaLedger().activeLocks[key] > 0
		mt.DeltaLedger().mu.Unlock()
		if held {
			lockHeldDuringRead.Store(true)
		}
	}

	// 1a. If durable DataView read fails while ledger read succeeds, reconciliation MUST remain retryable
	// without wiping in-memory SealedBatch!
	wrappedCat.failViewReads.Store(1)
	landed, conflicted := mt.ReconcilePersistedClusterPublish(ctx, scope, v1Ref, v2Ref, context.DeadlineExceeded)
	require.False(t, landed, "must not report alreadyLanded when durable DataView read failed")
	require.False(t, conflicted, "must not report conflicted when durable DataView read failed")
	require.True(t, mt.DeltaLedger().IsScopeDirty(scope))
	require.NotNil(t, mt.DeltaLedger().GetSealedBatch(scope), "in-memory SealedBatch must not be wiped before DataView syncs")

	// 1b. If GetClusterDeltaLedger fails transiently, alreadyLanded MUST be false and scope marked dirty!
	wrappedCat.failReads.Store(1)
	landed, conflicted = mt.ReconcilePersistedClusterPublish(ctx, scope, v1Ref, v2Ref, context.DeadlineExceeded)
	require.False(t, landed, "must not report alreadyLanded when durable ledger read failed")
	require.False(t, conflicted)
	require.True(t, lockHeldDuringRead.Load(), "LockScope(scope) must be held before reading GetClusterDeltaLedger")
	require.True(t, mt.DeltaLedger().IsScopeDirty(scope))

	// 2. Retry succeeds once GetClusterDeltaLedger succeeds, syncing SealedBatch=nil and returning alreadyLanded=true!
	landed, conflicted = mt.ReconcilePersistedClusterPublish(ctx, scope, v1Ref, v2Ref, context.DeadlineExceeded)
	require.True(t, landed)
	require.False(t, conflicted)
	require.False(t, mt.DeltaLedger().IsScopeDirty(scope))
	require.Nil(t, mt.DeltaLedger().GetSealedBatch(scope))
}

func TestNewMetaPrunesDroppedCollectionClusterDeltaLedgers(t *testing.T) {
	ctx := context.Background()
	memKV := NewMetaMemoryKV()
	catalog := datacoordkv.NewCatalog(memKV, "", "")

	liveScope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch1", FieldId: 101}
	orphanScope := &clusteringpb.ClusterScope{CollectionId: 99, PartitionId: 90, Channel: "ch1", FieldId: 101}

	require.NoError(t, catalog.Update(ctx,
		metastore.SaveClusterDeltaLedger(liveScope, &clusteringpb.ClusterDeltaLedgerProto{
			ClusterStatsVersion: 1,
			OpenDeltaLogIds:     []int64{3001},
		}),
		metastore.SaveClusterDeltaLedger(orphanScope, &clusteringpb.ClusterDeltaLedgerProto{
			ClusterStatsVersion: 1,
			OpenDeltaLogIds:     []int64{9999},
		}),
	))

	store := metacache.NewMetaStore(catalog)
	store.PutCollection(&CollectionInfo{ID: 10})
	recovered, err := NewMeta(ctx, catalog, nil, store, nil, func(context.Context, []int64) (SegmentIndexCatalog, CompactionProtection, error) {
		return nil, nil, nil
	})
	require.NoError(t, err)

	prot := recovered.DeltaLedger().ProtectedDeltaLogIDs()
	require.Contains(t, prot, int64(3001))
	require.NotContains(t, prot, int64(9999), "dropped collection ledger must not pin dead delta IDs after NewMeta")

	_, existsLive, err := catalog.GetClusterDeltaLedger(ctx, liveScope)
	require.NoError(t, err)
	require.True(t, existsLive)

	_, existsOrphan, err := catalog.GetClusterDeltaLedger(ctx, orphanScope)
	require.NoError(t, err)
	require.False(t, existsOrphan, "NewMeta must delete durable ClusterDeltaLedger keys for dropped collections")
}

func TestBumpSchemaVersionPreservesClusterOwnershipWhenBoundFieldRemainsInSchema(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	prevSegChange := pt.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	prevUseVec := pt.CommonCfg.UseVectorAsClusteringKey.SwapTempValue("false")
	t.Cleanup(func() {
		pt.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(prevSegChange)
		pt.CommonCfg.UseVectorAsClusteringKey.SwapTempValue(prevUseVec)
	})

	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)

	// Schema after AddField added a second vector field (102) while UseVectorAsClusteringKey=false:
	// ResolveExistingClusteringKeyField(twoVecSchema) returns nil, yet bound field 101 is still present!
	twoVecSchema := &schemapb.CollectionSchema{
		Name:    "f5_bump_coll",
		Version: 2,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec1", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "vec2", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: twoVecSchema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	mt.DeltaLedger().InitScope(scope, 3)

	baseManifest := packed.MarshalManifestPath("files/insert_log/10/20/501", 1)
	nextManifest := packed.MarshalManifestPath("files/insert_log/10/20/501", 2)
	replManifest := packed.MarshalManifestPath("files/insert_log/10/20/502", 1)
	replNextManifest := packed.MarshalManifestPath("files/insert_log/10/20/502", 2)

	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     501,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              100,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		StorageVersion:         storage.StorageV3,
		ManifestPath:           baseManifest,
		SchemaVersion:          1,
		ClusterGroupId:         77,
		ClusterSnapshotVersion: 3,
	})))

	// 1. In-place BumpSchemaVersion MUST preserve L2 ownership when bound field 101 still exists!
	resSegs, err := mt.CompleteBumpSchemaVersionCompactionMutation(&datapb.CompactionTask{
		PlanID:        801,
		Type:          datapb.CompactionType_BumpSchemaVersionCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        twoVecSchema,
		InputSegments: []int64{501},
	}, &datapb.CompactionPlanResult{
		PlanID: 801,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:      501,
			NumOfRows:      100,
			StorageVersion: storage.StorageV3,
			BaseManifest:   baseManifest,
			Manifest:       nextManifest,
		}},
	})
	require.NoError(t, err)
	require.Len(t, resSegs, 1)
	require.Equal(t, datapb.SegmentLevel_L2, resSegs[0].GetLevel())
	require.EqualValues(t, 77, resSegs[0].GetClusterGroupId())
	require.EqualValues(t, 3, resSegs[0].GetClusterSnapshotVersion())

	// 2. Full-rewrite replacement BumpSchemaVersion MUST ALSO preserve L2 ownership when bound field 101 still exists!
	replSegs, err := mt.CompleteBumpSchemaVersionCompactionMutation(&datapb.CompactionTask{
		PlanID:                 802,
		Type:                   datapb.CompactionType_BumpSchemaVersionCompaction,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 twoVecSchema,
		InputSegments:          []int64{501},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 502, End: 503},
	}, &datapb.CompactionPlanResult{
		PlanID: 802,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:              502,
			NumOfRows:              100,
			StorageVersion:         storage.StorageV3,
			Manifest:               replManifest,
			ClusterGroupId:         77,
			ClusterSnapshotVersion: 3,
		}},
	})
	require.NoError(t, err)
	require.Len(t, replSegs, 1)
	require.Equal(t, datapb.SegmentLevel_L2, replSegs[0].GetLevel())
	require.EqualValues(t, 77, replSegs[0].GetClusterGroupId())
	require.EqualValues(t, 3, replSegs[0].GetClusterSnapshotVersion())

	// 3. When bound field 101 IS actually dropped from the schema, BumpSchemaVersion strips L2 ownership -> L1!
	droppedFieldSchema := &schemapb.CollectionSchema{
		Name:    "f5_bump_coll",
		Version: 3,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 102, Name: "vec2", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	}
	droppedSegs, err := mt.CompleteBumpSchemaVersionCompactionMutation(&datapb.CompactionTask{
		PlanID:        803,
		Type:          datapb.CompactionType_BumpSchemaVersionCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        droppedFieldSchema,
		InputSegments: []int64{502},
	}, &datapb.CompactionPlanResult{
		PlanID: 803,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:      502,
			NumOfRows:      100,
			StorageVersion: storage.StorageV3,
			BaseManifest:   replManifest,
			Manifest:       replNextManifest,
		}},
	})
	require.NoError(t, err)
	require.Len(t, droppedSegs, 1)
	require.Equal(t, datapb.SegmentLevel_L1, droppedSegs[0].GetLevel())
	require.Zero(t, droppedSegs[0].GetClusterGroupId())
	require.Zero(t, droppedSegs[0].GetClusterSnapshotVersion())
}
