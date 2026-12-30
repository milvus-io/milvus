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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestClusterDeltaLedgerDoubleBufferAndInflight(t *testing.T) {
	ctx := context.Background()
	ledger := NewClusterDeltaLedger()
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch0", FieldId: 101}
	ledger.InitScope(scope, 1)

	// Stale delta commit (baseSnapshotVer < activeSnapshotVer) is silently discarded.
	require.False(t, ledger.RecordCommit(999, 2, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          499,
		ChangedRows:         100,
	}))
	require.False(t, ledger.HasDeltaLogID(scope, 499))

	// Commit 2 change groups into open_batch(1); duplicate changeGroupID is idempotent.
	c1 := &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          501,
		GroupRowDeltas:      map[int64]int64{10: 5000, 99: 12},
		ChangedRows:         5012,
	}
	require.True(t, ledger.RecordCommit(1001, 1, c1))
	require.False(t, ledger.RecordCommit(1001, 1, c1))
	require.True(t, ledger.RecordCommit(1002, 1, &model.ClusterChangeState{
		ClusterScope:        scope,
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
	require.EqualValues(t, 12, peek.OpenGroupDeltas[99])
	require.False(t, peek.HasSealed)

	// Seal open_batch(1) -> sealed_batch(1) with pulled minInflightVer=1.
	sealed, err := ledger.SealForRefresh(ctx, nil, scope, 1, 1)
	require.NoError(t, err)
	require.NotNil(t, sealed)
	require.EqualValues(t, 1, sealed.GetClusterStatsVersion())
	require.EqualValues(t, 1, sealed.GetMinInflightVersion())
	require.Equal(t, []int64{501, 502}, sealed.GetDeltaLogIds())
	require.EqualValues(t, 11000, sealed.GetSealedGroupDeltas()[10])
	require.EqualValues(t, -100, sealed.GetSealedGroupDeltas()[20])
	require.EqualValues(t, 12, sealed.GetSealedGroupDeltas()[99])

	// Slow V1 task 9001 commits AFTER seal -> lands in open_batch(2), never lost or blocking.
	require.True(t, ledger.RecordCommit(1003, 1, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          503,
		GroupRowDeltas:      map[int64]int64{30: 2000},
		ChangedRows:         2000,
	}))

	// Refresh(1 -> 2) retries before publish -> gets exact same frozen sealed[1] (including frozen min_inflight_version=1).
	retrySealed, err := ledger.SealForRefresh(ctx, nil, scope, 1, 2)
	require.NoError(t, err)
	require.EqualValues(t, 1, retrySealed.GetMinInflightVersion())
	require.Equal(t, []int64{501, 502}, retrySealed.GetDeltaLogIds())

	// Protected log IDs cover both sealed[1] and open_batch(2).
	protIDs := ledger.ProtectedDeltaLogIDs()
	require.Contains(t, protIDs, int64(501))
	require.Contains(t, protIDs, int64(502))
	require.Contains(t, protIDs, int64(503))

	// Publish V=2 (consumedVer=1) -> returns [501, 502]; 503 stays in open_batch(2).
	unlock := ledger.LockScope(scope)
	_, reclaimIDs, applyPub, err := ledger.PreparePublishRefreshAction(scope, 2, 1)
	require.NoError(t, err)
	applyPub()
	unlock()
	require.Equal(t, []int64{501, 502}, reclaimIDs)
	peek2 := ledger.PeekOpenBatch(scope, 2)
	require.EqualValues(t, 2, peek2.ClusterStatsVersion)
	require.Equal(t, 1, peek2.OpenFileCount)
	require.EqualValues(t, 2000, peek2.OpenGroupDeltas[30])
	require.False(t, peek2.HasSealed)

	// A delayed V1 patrol must not consume the next batch after V2 was published.
	stale, err := ledger.SealForRefresh(ctx, nil, scope, 1, 1)
	require.NoError(t, err)
	require.Nil(t, stale)
	require.Equal(t, peek2, ledger.PeekOpenBatch(scope, 2))
	current, err := ledger.SealForRefresh(ctx, nil, scope, 2, 2)
	require.NoError(t, err)
	require.Equal(t, []int64{503}, current.GetDeltaLogIds())
}

func TestClusterDeltaLedgerPureInlineCatalogCASAndNewMetaRecovery(t *testing.T) {
	ctx := context.Background()
	memKV := NewMetaMemoryKV()
	catalog := datacoordkv.NewCatalog(memKV, "")
	ledger := NewClusterDeltaLedger()
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch1", FieldId: 102}

	// 1. PrepareInitAction uses idempotent SaveClusterDeltaLedger(scope, next) so writeUntilDone retries safely.
	unlock := ledger.LockScope(scope)
	initAct, applyInit, err := ledger.PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, catalog.UpdateAtomic(ctx, initAct))
	// Re-applying idempotent initAct on RPC retry succeeds cleanly without ErrNotMet!
	require.NoError(t, catalog.UpdateAtomic(ctx, initAct))
	applyInit()
	unlock()

	// 2. Pure inline >300 delta_log_ids (zero S3 manifest rollover).
	for i := 1; i <= 300; i++ {
		unlock := ledger.LockScope(scope)
		act, hasAct, applyCommit := ledger.PrepareCommit(scope, 1, int64(2000+i), &model.ClusterChangeState{
			ClusterScope:        scope,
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
	sealed, err := ledger.SealForRefresh(ctx, catalog, scope, 1, 1)
	require.NoError(t, err)
	require.Len(t, sealed.GetDeltaLogIds(), 300)

	unlock = ledger.LockScope(scope)
	concurrentAct, hasConc, applyConc := ledger.PrepareCommit(scope, 1, 9999, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          8888,
		GroupRowDeltas:      map[int64]int64{11: 42, 22: 84, 99: 3},
		ChangedRows:         129,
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
	require.EqualValues(t, 129, recPeek.OpenChangedRows)
	require.EqualValues(t, 42, recPeek.OpenGroupDeltas[11])
	require.EqualValues(t, 3, recPeek.OpenGroupDeltas[99])

	// 5. PreparePublishRefreshAction atomic single-txn UpdateAtomic with DataView preserves concurrent open_* fields!
	unlock = recoveredMeta.DeltaLedger().LockScope(scope)
	pubAct, reclaimIDs, applyPub, err := recoveredMeta.DeltaLedger().PreparePublishRefreshAction(scope, 2, 1)
	require.NoError(t, err)
	require.Len(t, reclaimIDs, 300)
	dv2 := &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 2},
	}
	require.NoError(t, catalog.UpdateAtomic(ctx, metastore.SaveDataView(dv2), pubAct))
	applyPub()
	unlock()

	afterPub := recoveredMeta.DeltaLedger().PeekOpenBatch(scope, 2)
	require.False(t, afterPub.HasSealed)
	require.EqualValues(t, 2, afterPub.ClusterStatsVersion)
	require.Equal(t, 1, afterPub.OpenFileCount)
	require.EqualValues(t, 129, afterPub.OpenChangedRows)
	require.EqualValues(t, 42, afterPub.OpenGroupDeltas[11])

	// 6. Concurrent Truncate / DropCollectionWithCatalog drops scope under LockScope, causing subsequent PreparePublishRefreshAction to reject in memory!
	_, err = recoveredMeta.DeltaLedger().SealForRefresh(ctx, catalog, scope, 2, 2)
	require.NoError(t, err)
	_, err = recoveredMeta.DeltaLedger().DropCollectionWithCatalog(ctx, catalog, 10)
	require.NoError(t, err)
	unlock = recoveredMeta.DeltaLedger().LockScope(scope)
	_, _, _, err = recoveredMeta.DeltaLedger().PreparePublishRefreshAction(scope, 3, 2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	unlock()
}

func TestPostTruncateHighVersionStaleCompactionRejectedInStagedAndDirectPaths(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)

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
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	unlock()

	lease, err := mt.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	dv := lease.DataView()
	// F2: Pre-truncate high version baseSnapshotVer=50 > active V=1 MUST return discard sentinel 0 (NEVER active+1=2).
	require.EqualValues(t, 0, clusterLedgerFloorFromViewWithAnalyze(dv, scope, 50, 0))
	// Pre-truncate same version V=1 but superseded analyze_version=100 != 200 MUST also return 0.
	require.EqualValues(t, 0, clusterLedgerFloorFromViewWithAnalyze(dv, scope, 1, 100))
	// Matching incarnation V=1, analyze_version=200 returns 1.
	require.EqualValues(t, 1, clusterLedgerFloorFromViewWithAnalyze(dv, scope, 1, 200))
	lease.Deref()

	// Verify PrepareCommit discards stale high-version delta when floor == 0.
	unlock = mt.DeltaLedger().LockScope(scope)
	act, hasAct, _ := mt.DeltaLedger().PrepareCommit(scope, 0, 999, &model.ClusterChangeState{
		ClusterScope:        scope,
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

	// F6: Staged L2 MixCompaction with pre-truncate ClusterSnapshotVersion=50
	// must resolve floor=0 from DataViewManager (never hardcoded 1!) and discard the stale pre-truncate delta.
	localAlloc := allocator.NewMockAllocator(t)
	localAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	publishStagedMix := func(planID int64) {
		g := mt.GetSegmentChangeGroup(ctx, 10, planID)
		require.NotNil(t, g)
		ready := g.Clone()
		ready.State = model.SegmentChangeStateReady
		ready.ReadyTS = 1
		require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, ready))
		require.NoError(t, mt.PublishGroup(ctx, mt.GetSegmentChangeGroup(ctx, 10, planID), localAlloc))
	}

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
	publishStagedMix(7001)
	require.EqualValues(t, 0, mt.DeltaLedger().PeekOpenBatch(scope, 1).OpenChangedRows,
		"stale pre-truncate V=50 L2 compaction must not fold negative delta into fresh V=1 ledger")

	// Valid V=1 L2 compaction with >130 distinct field binlog KVs (> MaxTxnOps=128) chunks segment binlogs in Phase 1 and commits DataView + ledger atomically in Phase 2.
	manyFieldBinlogs := make([]*datapb.FieldBinlog, 0, 140)
	for i := 0; i < 140; i++ {
		manyFieldBinlogs = append(manyFieldBinlogs, &datapb.FieldBinlog{
			FieldID: int64(100 + i),
			Binlogs: []*datapb.Binlog{{LogID: int64(40000 + i), EntriesNum: 280}},
		})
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
			InsertLogs:             manyFieldBinlogs,
		}},
	})
	require.NoError(t, err)
	publishStagedMix(7002)
	peekAfterValid := mt.DeltaLedger().PeekOpenBatch(scope, 1)
	require.EqualValues(t, -20, peekAfterValid.OpenGroupDeltas[801])
	require.EqualValues(t, 20, peekAfterValid.OpenChangedRows)
}

func TestSealForRefreshDropEpochRaceAndCleanPrepareInitAction(t *testing.T) {
	ctx := context.Background()
	memKV := NewMetaMemoryKV()
	catalog := datacoordkv.NewCatalog(memKV, "")
	ledger := NewClusterDeltaLedger()
	scope := &clusteringpb.ClusterScope{CollectionId: 40, PartitionId: 50, Channel: "ch1", FieldId: 101}

	unlock := ledger.LockScope(scope)
	initAct, applyInit, err := ledger.PrepareInitAction(scope, 5)
	require.NoError(t, err)
	require.NoError(t, catalog.Update(ctx, initAct))
	applyInit()
	act, hasAct, applyCommit := ledger.PrepareCommit(scope, 5, 111, &model.ClusterChangeState{
		ClusterScope:        scope,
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
	sealed, err := ledger.SealForRefresh(ctx, catalog, scope, 5, 5)
	require.NoError(t, err)
	require.NotNil(t, sealed)

	// Simulate DropCollection + Etcd delete: SealForRefresh after drop MUST return (nil, nil) and NOT resurrect Etcd key!
	require.NoError(t, catalog.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(40)))
	ledger.DropCollection(40)

	zombieSeal, err := ledger.SealForRefresh(ctx, catalog, scope, 5, 5)
	require.NoError(t, err)
	require.Nil(t, zombieSeal)
	_, exists, err := metastore.GetClusterDeltaLedger(ctx, catalog, scope)
	require.NoError(t, err)
	require.False(t, exists, "SealForRefresh must never resurrect a dropped ledger in Etcd")

	// Even if stale in-memory state existed at V=5 with a SealedBatch, PrepareInitAction(scope, 1)
	// MUST construct a clean empty ledger at V=1 (never cloning stale SealedBatch or ClusterStatsVersion=5)
	// and clear seenChangeGroups so groupID 111 can commit in the new incarnation.
	ledger.mu.Lock()
	staleSt := ledger.getOrCreateLocked(MakeClusterScopeKey(scope), 5)
	staleSt.ledger.OpenChangedRows = 999
	staleSt.ledger.SealedBatch = proto.Clone(sealed).(*clusteringpb.SealedDeltaBatchProto)
	staleSt.persisted = true
	ledger.mu.Unlock()
	unlock = ledger.LockScope(scope)
	reinitAct, applyReinit, err := ledger.PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, catalog.Update(ctx, reinitAct))
	applyReinit()
	reAct, reHas, applyReCommit := ledger.PrepareCommit(scope, 1, 111, &model.ClusterChangeState{
		ClusterScope:        scope,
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

func (f *failingDataViewReadCatalog) List(
	ctx context.Context,
	modelType *metastore.ModelType,
	coordinate []string,
	opts metastore.ListOptions,
) (metastore.ListResult, error) {
	if f.failRead && modelType == metastore.DataViewType {
		return metastore.ListResult{}, errors.New("injected transient etcd read failure")
	}
	return f.Catalog.List(ctx, modelType, coordinate, opts)
}

func (f *failingDataViewReadCatalog) ListClusterRecoveryDataViewsByCollection(
	ctx context.Context,
	collectionID int64,
) ([]*viewpb.DataViewOfCollection, error) {
	if f.failRead {
		return nil, errors.New("injected transient etcd read failure")
	}
	return f.Catalog.ListClusterRecoveryDataViewsByCollection(ctx, collectionID)
}

func TestRecoveryPropagatesDataViewCatalogReadErrorFailClosed(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)

	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	failCat := &failingDataViewReadCatalog{Catalog: baseCat, failRead: true}
	mt.Catalog = failCat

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
		Cluster: &model.ClusterChangeState{
			ClusterScope:        scope,
			BaseSnapshotVersion: 1,
			DeltaLogID:          0, // Scalar / G_special delta has no DeltaLogID dedup anchor
			GroupRowDeltas:      map[int64]int64{501: -50},
			ChangedRows:         50,
		},
	}
	_, floorErr := mt.resolveGroupClusterLedgerFloor(ctx, nil, true, g)
	require.Error(t, floorErr)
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
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)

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
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		AnalyzeVersion: 1,
		Version:        1,
		DataType:       schemapb.DataType_Int64,
		Groups:         []*clusteringpb.GroupState{{GroupId: 401, GroupTotalRows: 100, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 401}}},
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: []*clusteringpb.ScalarGroupRange{{GroupId: 401}}}},
	})
	require.NoError(t, err)
	snapBytes, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(ctx, v1Ref.GetPath(), snapBytes))
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))
	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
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
			ClusterScope:        scope,
			ExpectedSnapshot:    v1Ref,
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

	require.True(t, mt.HasReferencedSegment(ctx, 10, 4001))
	require.True(t, mt.HasReferencedSegment(ctx, 10, 4002))
	require.False(t, mt.HasReferencedSegment(ctx, 10, 9999))

	// Fold staged group's delta directly into ClusterDeltaLedger (Cluster L2 uses STL_SORT PK index instead of Private Sort).
	unlock = mt.DeltaLedger().LockScope(scope)
	cAct, cHas, applyC := mt.DeltaLedger().PrepareCommit(scope, 1, stagedGroup.GroupID, stagedGroup.Cluster)
	require.True(t, cHas)
	require.NoError(t, mt.Catalog.Update(ctx, cAct))
	applyC()
	unlock()

	peek := mt.DeltaLedger().PeekOpenBatch(scope, 1)
	require.EqualValues(t, 1000, peek.OpenGroupDeltas[501])
	require.Equal(t, 1, peek.OpenFileCount)
	prot := mt.DeltaLedger().ProtectedDeltaLogIDs()
	require.Contains(t, prot, int64(7001))
}

type ambiguousCommitLedgerCatalog struct {
	*datacoordkv.Catalog
	ambiguousCommits atomic.Int32
	onAmbiguous      func()
}

func (c *ambiguousCommitLedgerCatalog) hasLedgerUpdate(actions []metastore.UpdateAction) bool {
	for _, a := range actions {
		if a.Type == metastore.ActionUpdate {
			if _, ok := a.Entry.(*metastore.ClusterDeltaLedgerRecord); ok {
				return true
			}
		}
	}
	return false
}

func (c *ambiguousCommitLedgerCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	hasLedgerSave := c.hasLedgerUpdate(actions)
	if err := c.Catalog.Update(ctx, actions...); err != nil {
		return err
	}
	if hasLedgerSave && c.ambiguousCommits.Add(-1) >= 0 {
		if c.onAmbiguous != nil {
			c.onAmbiguous()
		}
		return context.DeadlineExceeded
	}
	return nil
}

func (c *ambiguousCommitLedgerCatalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	hasLedgerSave := c.hasLedgerUpdate(actions)
	if err := c.Catalog.UpdateAtomic(ctx, actions...); err != nil {
		return err
	}
	if hasLedgerSave && c.ambiguousCommits.Add(-1) >= 0 {
		if c.onAmbiguous != nil {
			c.onAmbiguous()
		}
		return context.DeadlineExceeded
	}
	return nil
}

func TestAmbiguousCatalogCommitReconcilesUnderScopeLockForPrepareCommitAndSealForRefresh(t *testing.T) {
	paramtable.Init()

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
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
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

	stageAndReady := func(planID, inSeg, outSeg, deltaID, deltaRows int64) {
		_, sErr := mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
			PlanID:        planID,
			Type:          datapb.CompactionType_MixCompaction,
			CollectionID:  10,
			PartitionID:   20,
			Channel:       "ch-1",
			Schema:        schema,
			InputSegments: []int64{inSeg},
		}, &datapb.CompactionPlanResult{
			PlanID:            planID,
			ClusterDeltaLogId: deltaID,
			GroupRowDeltas:    map[int64]int64{501: -deltaRows},
			ChangedRows:       deltaRows,
			Segments: []*datapb.CompactionSegment{{
				SegmentID:              outSeg,
				NumOfRows:              100 - deltaRows,
				IsSorted:               true,
				ClusterGroupId:         501,
				ClusterSnapshotVersion: 1,
				InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: outSeg * 10, EntriesNum: 100 - deltaRows}}}},
			}},
		})
		require.NoError(t, sErr)
		g := mt.GetSegmentChangeGroup(ctx, 10, planID)
		require.NotNil(t, g)
		ready := g.Clone()
		ready.State = model.SegmentChangeStateReady
		ready.ReadyTS = 1
		require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, ready))
	}

	// 1. Ambiguous UpdateAtomic commit + caller context cancel converges atomically via mt.Ctx
	// under held locks without creating any half-succeeded dirty state!
	localAlloc := allocator.NewMockAllocator(t)
	localAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	stageAndReady(901, 101, 201, 6101, 20)
	pubCtx1, cancelPub1 := context.WithCancel(ctx)
	wrappedCat.onAmbiguous = cancelPub1
	wrappedCat.ambiguousCommits.Store(1)
	err = mt.PublishGroup(pubCtx1, mt.GetSegmentChangeGroup(ctx, 10, 901), localAlloc)
	wrappedCat.onAmbiguous = nil
	require.NoError(t, err)
	require.True(t, mt.DeltaLedger().HasDeltaLogID(scope, 6101))

	// Subsequent MixCompaction publish folds 6102 cleanly on top of 6101!
	stageAndReady(902, 102, 202, 6102, 10)
	err = mt.PublishGroup(ctx, mt.GetSegmentChangeGroup(ctx, 10, 902), localAlloc)
	require.NoError(t, err)
	require.True(t, mt.DeltaLedger().HasDeltaLogID(scope, 6101), "delta 6101 must remain intact")
	require.True(t, mt.DeltaLedger().HasDeltaLogID(scope, 6102))

	// 2. SealForRefresh ambiguous timeout retries idempotently via mt.Ctx under LockScope!
	wrappedCat.ambiguousCommits.Store(1)
	sealed, err := mt.DeltaLedger().SealForRefresh(ctx, mt.Catalog, scope, 1, 1)
	require.NoError(t, err)
	require.NotNil(t, sealed)
	require.Equal(t, []int64{6101, 6102}, sealed.GetDeltaLogIds())
	require.EqualValues(t, 1, sealed.GetMinInflightVersion())
	require.EqualValues(t, -30, sealed.GetSealedGroupDeltas()[501])

	// Subsequent patrol SealForRefresh returns the exact same SealedBatch without CAS ErrNotMet livelock.
	sealedRetry, err := mt.DeltaLedger().SealForRefresh(ctx, mt.Catalog, scope, 1, 1)
	require.NoError(t, err)
	require.Equal(t, sealed.GetDeltaLogIds(), sealedRetry.GetDeltaLogIds())
	require.Equal(t, sealed.GetMinInflightVersion(), sealedRetry.GetMinInflightVersion())
}

func commitTestClusterActionsAtomically(mt *Meta, ctx context.Context, actions ...metastore.UpdateAction) error {
	writeCtx := mt.Ctx
	if writeCtx == nil {
		writeCtx = ctx
	}
	if err := retryUntilDone(writeCtx, func() error {
		return mt.Catalog.UpdateAtomic(writeCtx, actions...)
	}); err != nil {
		if writeCtx.Err() != nil {
			return writeCtx.Err()
		}
		return err
	}
	return nil
}

func TestCommitClusterActionsAtomicallyHoldsLocksAcrossIdempotentRetryAndPreventsStaleFlush(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	wrappedCat := &ambiguousCommitLedgerCatalog{Catalog: baseCat}
	mt.Catalog = wrappedCat
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(wrappedCat, nil)

	schema := &schemapb.CollectionSchema{
		Name: "f2_atomic_idempotent_coll",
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
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, baseCat.UpdateAtomic(ctx, initAct))
	applyInit()
	unlock()

	unlock = mt.DeltaLedger().LockScope(scope)
	act1, ok1, apply1 := mt.DeltaLedger().PrepareCommit(scope, 1, 102, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          7702,
		GroupRowDeltas:      map[int64]int64{501: 5},
		ChangedRows:         5,
	})
	require.True(t, ok1)
	require.NoError(t, baseCat.UpdateAtomic(ctx, act1))
	apply1()
	unlock()

	_, err = mt.DeltaLedger().SealForRefresh(ctx, baseCat, scope, 1, 1)
	require.NoError(t, err)

	// Prepare Refresh V=2 while holding DataView state.mu -> DeltaLedger.LockScope(scope).
	// Inject a lost-ACK timeout after Attempt 1 already committed in Etcd, and trigger a concurrent
	// PrepareFlush during that lost-ACK retry window to verify PrepareFlush CANNOT clone stale V=1!
	flushDone := make(chan *viewpb.DataViewOfCollection, 1)
	wrappedCat.ambiguousCommits.Store(1)
	wrappedCat.onAmbiguous = func() {
		go func() {
			flushView, flushCommit, _, fErr := mt.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
				CollectionID: 10,
				Segments: []dataview.LoadableSegment{{
					SegmentID:       1002,
					VChannel:        "ch-1",
					PartitionID:     20,
					ManifestVersion: 1,
					RowNum:          50,
				}},
			})
			require.NoError(t, fErr)
			require.NoError(t, baseCat.UpdateAtomic(ctx, metastore.SaveDataView(flushView)))
			flushCommit()
			flushDone <- flushView
		}()
	}

	view, dvCommit, _, err := mt.DataViewManager.PrepareClusterStatsSnapshot(ctx, v1Ref, v2Ref)
	require.NoError(t, err)
	unlock = mt.DeltaLedger().LockScope(scope)
	pubAct, _, applyPub, err := mt.DeltaLedger().PreparePublishRefreshAction(scope, 2, 1)
	require.NoError(t, err)
	require.NoError(t, commitTestClusterActionsAtomically(mt, ctx, metastore.SaveDataView(view), pubAct))
	wrappedCat.onAmbiguous = nil
	applyPub()
	unlock()
	dvCommit()

	flushedView := <-flushDone
	require.NotNil(t, flushedView)
	flushedPart := dataview.ClusterPartition(flushedView, scope)
	require.NotNil(t, flushedPart)
	require.Len(t, flushedPart.GetClusterStats(), 1)
	require.EqualValues(t, 2, flushedPart.GetClusterStats()[0].GetVersion(),
		"concurrent PrepareFlush must wait on DataView state.mu across writeUntilDone retry and preserve V=2 ClusterStats")
	require.Nil(t, mt.DeltaLedger().GetSealedBatch(scope))
	require.EqualValues(t, 2, mt.DeltaLedger().PeekOpenBatch(scope, 2).ClusterStatsVersion)
}

func TestNewMetaPrunesDroppedCollectionClusterDeltaLedgers(t *testing.T) {
	ctx := context.Background()
	memKV := NewMetaMemoryKV()
	catalog := datacoordkv.NewCatalog(memKV, "")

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

	_, existsLive, err := metastore.GetClusterDeltaLedger(ctx, catalog, liveScope)
	require.NoError(t, err)
	require.True(t, existsLive)

	_, existsOrphan, err := metastore.GetClusterDeltaLedger(ctx, catalog, orphanScope)
	require.NoError(t, err)
	require.False(t, existsOrphan, "NewMeta must delete durable ClusterDeltaLedger keys for dropped collections")
}

func TestBumpSchemaVersionPreservesClusterOwnershipWhenBoundFieldRemainsInSchema(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	prevSegChange := pt.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() {
		pt.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(prevSegChange)
	})

	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)

	// Schema after AddField added a second vector field (102) while field 101 remains explicit IsClusteringKey.
	twoVecSchema := &schemapb.CollectionSchema{
		Name:    "f5_bump_coll",
		Version: 2,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec1", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "vec2", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: twoVecSchema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	mt.DeltaLedger().InitScope(scope, 3)

	baseManifest := packed.MarshalManifestPath("files/insert_log/10/20/501", 1)
	nextManifest := packed.MarshalManifestPath("files/insert_log/10/20/501", 2)
	replManifest := packed.MarshalManifestPath("files/insert_log/10/20/502", 1)

	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     501,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              100,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		IsSorted:               true,
		StorageVersion:         storage.StorageV3,
		ManifestPath:           baseManifest,
		SchemaVersion:          1,
		ClusterGroupId:         77,
		ClusterSnapshotVersion: 3,
	})))

	// 1. In-place BumpSchemaVersion preserves L2 cluster ownership.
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

	// 2. Full-rewrite replacement BumpSchemaVersion ALSO preserves L2 cluster ownership.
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
	if g802 := mt.GetSegmentChangeGroup(ctx, 10, 802); g802 != nil {
		ready802 := g802.Clone()
		ready802.State = model.SegmentChangeStateReady
		ready802.ReadyTS = 1
		require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, ready802))
		localAlloc := allocator.NewMockAllocator(t)
		localAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1500), nil).Maybe()
		require.NoError(t, mt.PublishGroup(ctx, ready802, localAlloc))
	}
}

func TestClusterDropPartitionsRejectsNonPositivePartitionIDWithoutCollectionWipe(t *testing.T) {
	ctx := context.Background()
	memKV := NewMetaMemoryKV()
	catalog := datacoordkv.NewCatalog(memKV, "")
	ledger := NewClusterDeltaLedger()

	scope20 := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch1", FieldId: 101}
	scope21 := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 21, Channel: "ch1", FieldId: 101}

	for _, sc := range []*clusteringpb.ClusterScope{scope20, scope21} {
		unlock := ledger.LockScope(sc)
		initAct, applyInit, pErr := ledger.PrepareInitAction(sc, 1)
		require.NoError(t, pErr)
		require.NoError(t, catalog.Update(ctx, initAct))
		applyInit()
		act, ok, applyCommit := ledger.PrepareCommit(sc, 1, sc.GetPartitionId(), &model.ClusterChangeState{
			ClusterScope:        sc,
			BaseSnapshotVersion: 1,
			DeltaLogID:          7000 + sc.GetPartitionId(),
			ChangedRows:         25,
		})
		require.True(t, ok)
		require.NoError(t, catalog.Update(ctx, act))
		applyCommit()
		unlock()
	}

	// Passing partitionID <= 0 (standalone or mixed with valid IDs) must fail closed before deleting anything.
	_, err := ledger.DropPartitionsWithCatalog(ctx, catalog, 10, 0)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = ledger.DropPartitionsWithCatalog(ctx, catalog, 10, 20, -1)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	_, exists20, err := metastore.GetClusterDeltaLedger(ctx, catalog, scope20)
	require.NoError(t, err)
	require.True(t, exists20, "partition 20 durable ledger must survive rejected DropPartitionsWithCatalog")
	_, exists21, err := metastore.GetClusterDeltaLedger(ctx, catalog, scope21)
	require.NoError(t, err)
	require.True(t, exists21, "partition 21 durable ledger must survive rejected DropPartitionsWithCatalog")
	require.Equal(t, 1, ledger.PeekOpenBatch(scope20, 1).OpenFileCount)
	require.Equal(t, 1, ledger.PeekOpenBatch(scope21, 1).OpenFileCount)

	// Valid partition drop removes only partition 20 and leaves partition 21 intact.
	dropped, err := ledger.DropPartitionsWithCatalog(ctx, catalog, 10, 20)
	require.NoError(t, err)
	require.Len(t, dropped, 1)
	_, exists20, err = metastore.GetClusterDeltaLedger(ctx, catalog, scope20)
	require.NoError(t, err)
	require.False(t, exists20)
	_, exists21, err = metastore.GetClusterDeltaLedger(ctx, catalog, scope21)
	require.NoError(t, err)
	require.True(t, exists21)
}

func TestClusterStageAndPublishReplayAfterParentRetirementAndCollisionGuard(t *testing.T) {
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	schema := &schemapb.CollectionSchema{
		Name: "replay_shuffle_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			ckField,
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
		ID:            5001,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     100,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 50010, EntriesNum: 100}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v1Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 1, "att1"),
	}
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		AnalyzeVersion: 1,
		Version:        1,
		DataType:       schemapb.DataType_Int64,
		Groups:         []*clusteringpb.GroupState{{GroupId: 401, GroupTotalRows: 100, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 401}}},
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: []*clusteringpb.ScalarGroupRange{{GroupId: 401}}}},
	})
	require.NoError(t, err)
	snapBytes, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(ctx, v1Ref.GetPath(), snapBytes))
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))
	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	unlock()

	task := &datapb.CompactionTask{
		PlanID:             9501,
		Type:               datapb.CompactionType_ClusterShuffleCompaction,
		State:              datapb.CompactionTaskState_executing,
		CollectionID:       10,
		PartitionID:        20,
		Channel:            "ch-1",
		InputSegments:      []int64{5001},
		Schema:             schema,
		ClusteringKeyField: ckField,
		RouteSnapshot:      v1Ref,
	}
	res := &datapb.CompactionPlanResult{
		PlanID:            9501,
		State:             datapb.CompactionTaskState_completed,
		Type:              datapb.CompactionType_ClusterShuffleCompaction,
		Channel:           "ch-1",
		ClusterDeltaLogId: 8801,
		ChangedRows:       100,
		GroupRowDeltas:    map[int64]int64{401: 100},
		Segments: []*datapb.CompactionSegment{{
			PlanID:                 9501,
			SegmentID:              5002,
			NumOfRows:              100,
			Channel:                "ch-1",
			IsSorted:               true,
			ClusterGroupId:         401,
			ClusterSnapshotVersion: 1,
			InsertLogs:             []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 50020, EntriesNum: 100}}}},
		}},
	}

	staged, err := mt.StageClusterCompactionResult(ctx, task, res)
	require.NoError(t, err)
	require.Equal(t, model.SegmentChangeStateStaged, staged.State)

	ready := staged.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = 1
	require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, ready))

	localAlloc := allocator.NewMockAllocator(t)
	localAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(2000), nil).Maybe()
	require.NoError(t, mt.PublishGroup(ctx, ready, localAlloc))
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 5001).GetState())

	// 1. Committed group is rejected by PublishGroup (matching upstream) and does not double-count ledger.
	committed := mt.GetSegmentChangeGroup(ctx, 10, 9501)
	require.Equal(t, model.SegmentChangeStateCommitted, committed.State)
	require.Error(t, mt.PublishGroup(ctx, committed, localAlloc))
	require.EqualValues(t, 100, mt.DeltaLedger().PeekOpenBatch(scope, 1).OpenChangedRows)

	// 2. StageClusterCompactionResult replay AFTER parent 5001 is Dropped returns the existing group idempotently!
	replayed, err := mt.StageClusterCompactionResult(ctx, task, res)
	require.NoError(t, err)
	require.Equal(t, model.SegmentChangeStateCommitted, replayed.State)

	// 3. Conflicting producer colliding on PlanID=9501 (input segments, output segment IDs, or delta identity) fails closed with ErrDataIntegrity!
	conflictingTask := proto.Clone(task).(*datapb.CompactionTask)
	conflictingTask.InputSegments = []int64{9999}
	_, err = mt.StageClusterCompactionResult(ctx, conflictingTask, res)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	conflictingOutSegRes := proto.Clone(res).(*datapb.CompactionPlanResult)
	conflictingOutSegRes.Segments[0].SegmentID = 5999
	_, err = mt.StageClusterCompactionResult(ctx, task, conflictingOutSegRes)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	conflictingDeltaRes := proto.Clone(res).(*datapb.CompactionPlanResult)
	conflictingDeltaRes.ClusterDeltaLogId = 8999
	_, err = mt.StageClusterCompactionResult(ctx, task, conflictingDeltaRes)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestCommitClusterActionsAtomicallyMetaWriteFenceAndSealForRefreshABA(t *testing.T) {
	ctx := context.Background()
	metaCtx, metaCancel := context.WithCancel(ctx)
	defer metaCancel()

	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.Ctx = metaCtx
	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	wrappedCat := &ambiguousCommitLedgerCatalog{Catalog: baseCat}
	mt.Catalog = wrappedCat
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(wrappedCat, nil)

	schema := &schemapb.CollectionSchema{
		Name: "atomic_cancel_and_prewrite_coll",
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
	v3Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 3,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 3, "att3"),
	}

	// 1. SealForRefresh V=5 -> Truncate -> Re-Init V=1 ABA guard:
	//    A stale patrol that read currentSnapVer=5 before Truncate + Re-Init V=1 must return (nil, nil)
	//    and NEVER seal V=1's new open delta batch!
	unlock := mt.DeltaLedger().LockScope(scope)
	initV5, applyV5, err := mt.DeltaLedger().PrepareInitAction(scope, 5)
	require.NoError(t, err)
	require.NoError(t, baseCat.UpdateAtomic(ctx, initV5))
	applyV5()
	unlock()
	_, err = mt.DeltaLedger().DropCollectionWithCatalog(ctx, baseCat, 10)
	require.NoError(t, err)
	unlock = mt.DeltaLedger().LockScope(scope)
	initReV1, applyReV1, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, baseCat.UpdateAtomic(ctx, initReV1))
	applyReV1()
	actReV1, okReV1, applyDeltaReV1 := mt.DeltaLedger().PrepareCommit(scope, 1, 77, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          700,
		ChangedRows:         15,
		GroupRowDeltas:      map[int64]int64{401: 15},
	})
	require.True(t, okReV1)
	require.NoError(t, baseCat.UpdateAtomic(ctx, actReV1))
	applyDeltaReV1()
	unlock()

	abaSealed, err := mt.DeltaLedger().SealForRefresh(ctx, baseCat, scope, 5, 5)
	require.NoError(t, err)
	require.Nil(t, abaSealed, "stale V=5 patrol after Truncate -> V=1 re-init must NOT seal V=1 open batch")
	require.False(t, mt.DeltaLedger().PeekOpenBatch(scope, 1).HasSealed)

	// 3. Publish V=1, then cancel caller ctx right AFTER V=2 commits in Etcd (lost ACK + caller cancel):
	//    CommitClusterActionsAtomically stays governed by mt.Ctx (s.metaCtx) and converges cleanly!
	view1, commit1, _, err := mt.DataViewManager.PrepareClusterStatsSnapshot(ctx, nil, v1Ref)
	require.NoError(t, err)
	unlock = mt.DeltaLedger().LockScope(scope)
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, commitTestClusterActionsAtomically(mt, ctx, metastore.SaveDataView(view1), initAct))
	applyInit()
	unlock()
	commit1()

	unlock = mt.DeltaLedger().LockScope(scope)
	prep, okPrep, applyDelta := mt.DeltaLedger().PrepareCommit(scope, 1, 1, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          701,
		ChangedRows:         10,
		GroupRowDeltas:      map[int64]int64{401: 10},
	})
	require.True(t, okPrep)
	require.NoError(t, baseCat.UpdateAtomic(ctx, prep))
	applyDelta()
	unlock()
	_, err = mt.DeltaLedger().SealForRefresh(ctx, baseCat, scope, 1, 1)
	require.NoError(t, err)

	callerCtx, callerCancel := context.WithCancel(ctx)
	wrappedCat.ambiguousCommits.Store(1)
	wrappedCat.onAmbiguous = callerCancel
	view2, commit2, _, err := mt.DataViewManager.PrepareClusterStatsSnapshot(ctx, v1Ref, v2Ref)
	require.NoError(t, err)
	unlock = mt.DeltaLedger().LockScope(scope)
	pubAct, _, applyPub, err := mt.DeltaLedger().PreparePublishRefreshAction(scope, 2, 1)
	require.NoError(t, err)
	require.NoError(t, commitTestClusterActionsAtomically(mt, callerCtx, metastore.SaveDataView(view2), pubAct))
	wrappedCat.onAmbiguous = nil
	applyPub()
	unlock()
	commit2()

	// 4. Canceling server write-fence mt.Ctx (metaCancel) immediately terminates retries without deadlock!
	unlock = mt.DeltaLedger().LockScope(scope)
	prep2, okPrep2, applyDelta2 := mt.DeltaLedger().PrepareCommit(scope, 2, 2, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 2,
		DeltaLogID:          702,
		ChangedRows:         10,
		GroupRowDeltas:      map[int64]int64{401: 10},
	})
	require.True(t, okPrep2)
	require.NoError(t, baseCat.UpdateAtomic(ctx, prep2))
	applyDelta2()
	unlock()
	_, err = mt.DeltaLedger().SealForRefresh(ctx, baseCat, scope, 2, 2)
	require.NoError(t, err)

	wrappedCat.ambiguousCommits.Store(100)
	wrappedCat.onAmbiguous = metaCancel
	view3, _, abort3, err := mt.DataViewManager.PrepareClusterStatsSnapshot(ctx, v2Ref, v3Ref)
	require.NoError(t, err)
	unlock = mt.DeltaLedger().LockScope(scope)
	pubAct3, _, _, err := mt.DeltaLedger().PreparePublishRefreshAction(scope, 3, 2)
	require.NoError(t, err)
	err = commitTestClusterActionsAtomically(mt, ctx, metastore.SaveDataView(view3), pubAct3)
	wrappedCat.onAmbiguous = nil
	unlock()
	abort3()
	require.ErrorIs(t, err, context.Canceled, "metaCancel write fence must abort CommitClusterActionsAtomically immediately")
}

func TestB4ExplicitKeyPreparationSchemaFailClosedNegativeDeltaAndZeroRowL2Mix(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	prevSegChange := pt.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() {
		pt.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(prevSegChange)
	})

	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)

	liveSchemaWithoutCK := &schemapb.CollectionSchema{
		Name: "b4_explicit_key_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64},
		},
	}
	prepSchemaWithCK := &schemapb.CollectionSchema{
		Name: "b4_explicit_key_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: liveSchemaWithoutCK, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	// 1. ResolveExplicitClusteringKeyField prioritizes task.GetSchema() (pending-ALTER PreparationSchema).
	resolved := mt.ResolveExplicitClusteringKeyField(10, prepSchemaWithCK)
	require.NotNil(t, resolved)
	require.EqualValues(t, 101, resolved.GetFieldID())
	require.Nil(t, mt.ResolveExplicitClusteringKeyField(10, nil))

	// 2. Non-empty L2 negative delta when neither taskSchema nor coll.Schema has explicit IsClusteringKey
	//    MUST fail closed with ErrDataIntegrity rather than silently dropping the negative delta!
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6001, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		IsSorted: true, ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 60010, EntriesNum: 100}}}},
	})))
	_, err = mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        9801,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        liveSchemaWithoutCK,
		InputSegments: []int64{6001},
	}, &datapb.CompactionPlanResult{
		PlanID:         9801,
		State:          datapb.CompactionTaskState_completed,
		GroupRowDeltas: map[int64]int64{501: -100},
		ChangedRows:    100,
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 3. 0-row pure-delete L2 MixCompaction with authorized PreparationSchema stages a SegmentChangeGroup
	//    even when SegmentChangeEnabled=false so its negative delta folds atomically at PublishGroup!
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v1Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    "files/cluster_snapshot/10/20/ch-1/101/1/1-att1/snapshot",
	}
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))
	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	unlock()

	outSegs, err := mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        9802,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        prepSchemaWithCK,
		InputSegments: []int64{6001},
	}, &datapb.CompactionPlanResult{
		PlanID:         9802,
		State:          datapb.CompactionTaskState_completed,
		GroupRowDeltas: map[int64]int64{501: -100},
		ChangedRows:    100,
	})
	require.NoError(t, err)
	require.Empty(t, outSegs)
	g := mt.GetSegmentChangeGroup(ctx, 10, 9802)
	require.NotNil(t, g, "0-row L2 MixCompaction must stage via SegmentChangeGroup even when SegmentChangeEnabled=false")
	ready := g.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = 1
	require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, ready))
	localAlloc := allocator.NewMockAllocator(t)
	localAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(3000), nil).Maybe()
	require.NoError(t, mt.PublishGroup(ctx, ready, localAlloc))
	require.EqualValues(t, -100, mt.DeltaLedger().PeekOpenBatch(scope, 1).OpenGroupDeltas[501])
	require.EqualValues(t, 100, mt.DeltaLedger().PeekOpenBatch(scope, 1).OpenChangedRows)

	// 4. 0-row pure-delete L2 MixCompaction WITHOUT GroupRowDeltas / ChangedRows (deltaCommit == nil)
	//    MUST ALSO stage via SegmentChangeGroup when SegmentChangeEnabled=false solely via HasClusterOwnership(source),
	//    keeping parent 6002 live until PublishGroup retires it atomically with DataView!
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6002, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 80, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		IsSorted: true, ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 60020, EntriesNum: 80}}}},
	})))
	outSegsNoDelta, err := mt.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID:        9803,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		Schema:        prepSchemaWithCK,
		InputSegments: []int64{6002},
	}, &datapb.CompactionPlanResult{
		PlanID: 9803,
		State:  datapb.CompactionTaskState_completed,
	})
	require.NoError(t, err)
	require.Empty(t, outSegsNoDelta)
	gNoDelta := mt.GetSegmentChangeGroup(ctx, 10, 9803)
	require.NotNil(t, gNoDelta, "HasClusterOwnership(source) alone must stage 0-row L2 Mix when SegmentChangeEnabled=false")
	require.Equal(t, commonpb.SegmentState_Flushed, mt.GetSegment(ctx, 6002).GetState(), "parent must remain live while staged")
	readyNoDelta := gNoDelta.Clone()
	readyNoDelta.State = model.SegmentChangeStateReady
	readyNoDelta.ReadyTS = 1
	require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, readyNoDelta))
	require.NoError(t, mt.PublishGroup(ctx, readyNoDelta, localAlloc))
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 6002).GetState())
}

type blockingReadCatalog struct {
	*datacoordkv.Catalog
	failBinlogCheck atomic.Bool
	onBinlogCheck   func()
}

func (c *blockingReadCatalog) List(
	ctx context.Context,
	modelType *metastore.ModelType,
	coordinate []string,
	opts metastore.ListOptions,
) (metastore.ListResult, error) {
	if c.onBinlogCheck != nil {
		c.onBinlogCheck()
	}
	if c.failBinlogCheck.Load() {
		return metastore.ListResult{}, errors.New("injected transient etcd read failure")
	}
	return c.Catalog.List(ctx, modelType, coordinate, opts)
}

func TestPublishGroupAlterSegmentActionsReadFence(t *testing.T) {
	ctx := context.Background()
	metaCtx, metaCancel := context.WithCancel(ctx)
	defer metaCancel()

	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.Ctx = metaCtx
	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	customCat := &blockingReadCatalog{Catalog: baseCat}
	mt.Catalog = customCat
	mt.DataViewManager = dataview.NewManager(baseCat, nil)

	schema := &schemapb.CollectionSchema{
		Name: "read_fence_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 7001, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 70010, EntriesNum: 100}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	outSeg := NewSegmentInfo(&datapb.SegmentInfo{
		ID: 7002, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, IsInvisible: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 70020, EntriesNum: 100}}}},
	})
	staged, ok, err := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID:              9901,
		SourceJobID:          9901,
		Source:               model.SegmentChangeSourceMixCompaction,
		CollectionID:         10,
		PartitionID:          20,
		VChannel:             "ch-1",
		NewSegmentIDs:        []int64{7002},
		SupersededSegmentIDs: []int64{7001},
	}, true, func(pack *UpdateSegmentPack) bool {
		pack.Segments[7002] = outSeg.Clone()
		pack.Increments[7002] = metastore.BinlogsIncrement{Segment: outSeg.SegmentInfo}
		return true
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, mt.GetSegment(ctx, 7002))

	ready := staged.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = 1
	require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, ready))

	// Caller ctx cancellation while AlterSegmentActions retries MUST immediately abort and release DataView state.mu!
	pubCtx, pubCancel := context.WithCancel(context.Background())
	customCat.failBinlogCheck.Store(true)
	customCat.onBinlogCheck = pubCancel
	localAlloc := allocator.NewMockAllocator(t)
	localAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(4000), nil).Maybe()
	err = mt.PublishGroup(pubCtx, ready, localAlloc)
	require.ErrorIs(t, err, context.Canceled)

	// Prove DataView state.mu was cleanly released (Latest / PrepareFlush does not deadlock!).
	lease, err := mt.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	lease.Deref()
}

func TestClusterSnapshotPublicationViaEmptyChangeGroupAndStartupDeferral(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)

	schema := &schemapb.CollectionSchema{
		Name: "empty_group_snapshot_pub_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8001, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 80010, EntriesNum: 100}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v1Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 500, 1, "att1"),
	}
	v2Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 2,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 500, 2, "att2"),
	}

	// 1. Stage ClusterStatsInit READY group; per-scope single-flight rejects a second concurrent snapshot group on the same scope.
	initGroup, err := mt.StageClusterSnapshotGroup(ctx, &model.SegmentChangeGroup{
		GroupID:      500,
		SourceJobID:  500,
		Source:       model.SegmentChangeSourceClusterStatsInit,
		CollectionID: 10,
		PartitionID:  20,
		VChannel:     "ch-1",
		State:        model.SegmentChangeStateReady,
		CreateTS:     1,
		ReadyTS:      1,
		Cluster: &model.ClusterChangeState{
			ClusterScope:      scope,
			AnalyzeVersion:    500,
			PublishedSnapshot: v1Ref,
			InitSegmentIDs:    []int64{8001},
		},
	})
	require.NoError(t, err)
	require.True(t, mt.HasAliveClusterSnapshotGroup(scope))
	_, dupErr := mt.StageClusterSnapshotGroup(ctx, &model.SegmentChangeGroup{
		GroupID:      501,
		SourceJobID:  501,
		Source:       model.SegmentChangeSourceClusterStatsInit,
		CollectionID: 10,
		PartitionID:  20,
		VChannel:     "ch-1",
		State:        model.SegmentChangeStateReady,
		CreateTS:     1,
		ReadyTS:      1,
		Cluster: &model.ClusterChangeState{
			ClusterScope:      scope,
			AnalyzeVersion:    501,
			PublishedSnapshot: v1Ref,
			InitSegmentIDs:    []int64{8001},
		},
	})
	require.ErrorIs(t, dupErr, merr.ErrServiceUnavailable)

	// 2. Startup deferral (T1-DF-1): ReconcileSegmentChangeGroups before DataViewManager recovery leaves READY snapshot group intact!
	localAlloc := allocator.NewMockAllocator(t)
	localAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(5000), nil).Maybe()
	savedDV := mt.DataViewManager
	mt.DataViewManager = nil
	require.NoError(t, mt.ReconcileSegmentChangeGroups(ctx, localAlloc, func(context.Context, int64) (bool, error) {
		return true, nil
	}))
	require.Equal(t, model.SegmentChangeStateReady, mt.GetSegmentChangeGroup(ctx, 10, 500).State)
	mt.DataViewManager = savedDV

	// 3. PublishGroup publishes V=1 into DataView (slim PartitionClusterStats) + DeltaLedger in one atomic txn!
	require.NoError(t, mt.PublishGroup(ctx, initGroup, localAlloc))
	require.Equal(t, model.SegmentChangeStateCommitted, mt.GetSegmentChangeGroup(ctx, 10, initGroup.GroupID).State)
	require.False(t, mt.HasAliveClusterSnapshotGroup(scope))
	require.EqualValues(t, 1, mt.DeltaLedger().PeekOpenBatch(scope, 1).ClusterStatsVersion)

	lease1, err := mt.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	part1 := dataview.ClusterPartition(lease1.DataView(), scope)
	require.Len(t, part1.GetClusterStats(), 1)
	require.EqualValues(t, 101, part1.GetClusterStats()[0].GetFieldId())
	require.EqualValues(t, 500, part1.GetClusterStats()[0].GetAnalyzeVersion())
	require.EqualValues(t, 1, part1.GetClusterStats()[0].GetVersion())
	require.Equal(t, "att1", part1.GetClusterStats()[0].GetAttemptId())
	lease1.Deref()

	// 4. Commit a delta, seal V=1, then publish V=2 via ClusterStatsRefresh empty-member SegmentChangeGroup!
	unlock := mt.DeltaLedger().LockScope(scope)
	dAct, dHas, applyD := mt.DeltaLedger().PrepareCommit(scope, 1, 701, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          9901,
		ChangedRows:         20,
	})
	require.True(t, dHas)
	require.NoError(t, mt.Catalog.Update(ctx, dAct))
	applyD()
	unlock()
	_, err = mt.DeltaLedger().SealForRefresh(ctx, mt.Catalog, scope, 1, 1)
	require.NoError(t, err)

	refreshGroup, err := mt.StageClusterSnapshotGroup(ctx, &model.SegmentChangeGroup{
		GroupID:      600,
		SourceJobID:  600,
		Source:       model.SegmentChangeSourceClusterStatsRefresh,
		CollectionID: 10,
		PartitionID:  20,
		VChannel:     "ch-1",
		State:        model.SegmentChangeStateReady,
		CreateTS:     2,
		ReadyTS:      2,
		Cluster: &model.ClusterChangeState{
			ClusterScope:        scope,
			BaseSnapshotVersion: 1,
			AnalyzeVersion:      500,
			ExpectedSnapshot:    v1Ref,
			PublishedSnapshot:   v2Ref,
		},
	})
	require.NoError(t, err)
	require.NoError(t, mt.PublishGroup(ctx, refreshGroup, localAlloc))
	require.Equal(t, model.SegmentChangeStateCommitted, mt.GetSegmentChangeGroup(ctx, 10, refreshGroup.GroupID).State)
	require.Nil(t, mt.DeltaLedger().GetSealedBatch(scope))
	require.EqualValues(t, 2, mt.DeltaLedger().PeekOpenBatch(scope, 2).ClusterStatsVersion)

	// 5. droppingCollections fence (D-03): while collection 99 is marked dropping, PrepareInitAction rejects brand-new scope initialization!
	freshScope := &clusteringpb.ClusterScope{CollectionId: 99, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	mt.DeltaLedger().mu.Lock()
	mt.DeltaLedger().droppingCollections[99] = 1
	mt.DeltaLedger().mu.Unlock()
	_, _, dropErr := mt.DeltaLedger().PrepareInitAction(freshScope, 1)
	require.ErrorIs(t, dropErr, merr.ErrDataIntegrity)
	mt.DeltaLedger().mu.Lock()
	delete(mt.DeltaLedger().droppingCollections, 99)
	mt.DeltaLedger().mu.Unlock()
}
