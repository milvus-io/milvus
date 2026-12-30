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

package datacoord

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/targets"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestServerInitCompactionBeforeAnalyzeInspectorDoesNotPanicOnTypedNil(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))

	analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	ctm, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	targetMeta, err := targets.NewCompactionTargetMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	copyMeta, err := copysegment.NewCopySegmentMeta(ctx, mt.Catalog, mt, dm.IndexMeta, nil, alloc)
	require.NoError(t, err)

	sched := task.NewMockGlobalScheduler(t)
	handler := meta.NewNMockHandler(t)

	srv := &Server{
		ctx:     ctx,
		meta:    mt,
		catalog: mt.Catalog,
		domainMetas: domainMetas{
			indexMeta:            dm.IndexMeta,
			analyzeMeta:          analyzeMeta,
			compactionTaskMeta:   ctm,
			compactionTargetMeta: targetMeta,
		},
		copySegmentMeta:           copyMeta,
		allocator:                 alloc,
		handler:                   handler,
		globalScheduler:           sched,
		indexEngineVersionManager: index.NewTestVersionManager(),
		// analyzeInspector is nil (*analyze.AnalyzeInspector) here, matching Server.Init startup order!
	}

	require.NotPanics(t, func() {
		require.NoError(t, srv.initCompaction())
		srv.initAnalyzeInspector()
	})
	require.NotNil(t, srv.compactionTriggerManager)
	require.NotNil(t, srv.analyzeInspector)
	srv.stopCompaction()
}

type failOnceLedgerDeleteCatalog struct {
	*datacoordkv.Catalog
	failDeletes atomic.Int32
	deleteCalls atomic.Int32
}

func (f *failOnceLedgerDeleteCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	isLedgerDelete := false
	for _, a := range actions {
		if a.Type == metastore.ActionDelete {
			if _, ok := a.Entry.(*metastore.ClusterDeltaLedgerRecord); ok {
				isLedgerDelete = true
				break
			}
			if sub, ok := a.Entry.(metastore.Subtree); ok && sub.Type == metastore.ClusterDeltaLedgerType {
				isLedgerDelete = true
				break
			}
		}
	}
	if isLedgerDelete {
		f.deleteCalls.Add(1)
		if f.failDeletes.Add(-1) >= 0 {
			return errors.New("injected transient etcd ledger delete failure")
		}
	}
	return f.Catalog.Update(ctx, actions...)
}

func TestDropSegmentsByTimeAndNotifyDropPartitionRetryDeletesDurableLedgers(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	wrappedCat := &failOnceLedgerDeleteCatalog{Catalog: baseCat}
	mt.Catalog = wrappedCat
	mt.DataViewManager = dataview.NewManager(wrappedCat, nil)

	schema := &schemapb.CollectionSchema{
		Name: "ddl_retry_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            100,
		Schema:        schema,
		Partitions:    []int64{200, 201},
		VChannelNames: []string{"ch-1"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 100,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	scope200 := &clusteringpb.ClusterScope{CollectionId: 100, PartitionId: 200, Channel: "ch-1", FieldId: 101}
	scope201 := &clusteringpb.ClusterScope{CollectionId: 100, PartitionId: 201, Channel: "ch-1", FieldId: 101}
	for _, sc := range []*clusteringpb.ClusterScope{scope200, scope201} {
		unlock := mt.DeltaLedger().LockScope(sc)
		act, apply, pErr := mt.DeltaLedger().PrepareInitAction(sc, 1)
		require.NoError(t, pErr)
		require.NoError(t, mt.Catalog.Update(ctx, act))
		apply()
		unlock()
	}

	srv := &Server{ctx: ctx, meta: mt}
	srv.stateCode.Store(commonpb.StateCode_Healthy)

	// 1. NotifyDropPartition: first call fails on Etcd ledger delete; retry MUST still issue Etcd delete and clear durable key!
	wrappedCat.failDeletes.Store(1)
	err = srv.NotifyDropPartition(ctx, "ch-1", 100, []int64{200})
	require.Error(t, err)
	_, exists200, gErr := metastore.GetClusterDeltaLedger(ctx, baseCat, scope200)
	require.NoError(t, gErr)
	require.True(t, exists200, "failed first attempt left durable key in Etcd")

	require.NoError(t, srv.NotifyDropPartition(ctx, "ch-1", 100, []int64{200}))
	_, exists200, gErr = metastore.GetClusterDeltaLedger(ctx, baseCat, scope200)
	require.NoError(t, gErr)
	require.False(t, exists200, "retry of NotifyDropPartition must unconditionally delete durable Etcd ledger key")

	// 2. DropSegmentsByTime: first call fails on Etcd ledger delete; retry MUST still issue Etcd delete and clear durable key!
	wrappedCat.failDeletes.Store(1)
	err = srv.DropSegmentsByTime(ctx, 100, nil)
	require.Error(t, err)
	_, exists201, gErr := metastore.GetClusterDeltaLedger(ctx, baseCat, scope201)
	require.NoError(t, gErr)
	require.True(t, exists201)

	require.NoError(t, srv.DropSegmentsByTime(ctx, 100, nil))
	_, exists201, gErr = metastore.GetClusterDeltaLedger(ctx, baseCat, scope201)
	require.NoError(t, gErr)
	require.False(t, exists201, "retry of DropSegmentsByTime must unconditionally delete durable Etcd ledger key")
}

func TestDropSegmentsByTimeSerializesInflightLedgerWriterAndOnCollectionRemovedRetries(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	baseCat := mt.Catalog.(*datacoordkv.Catalog)
	wrappedCat := &failOnceLedgerDeleteCatalog{Catalog: baseCat}
	mt.Catalog = wrappedCat
	mt.DataViewManager = dataview.NewManager(wrappedCat, nil)

	schema := &schemapb.CollectionSchema{
		Name: "f3_ddl_race_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            300,
		Schema:        schema,
		Partitions:    []int64{400},
		VChannelNames: []string{"ch-1"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 300,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 300, PartitionId: 400, Channel: "ch-1", FieldId: 101}
	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	unlock()

	// 1. Writer acquires LockScope and builds unconditional SaveClusterDeltaLedger BEFORE DropSegmentsByTime starts.
	writerUnlock := mt.DeltaLedger().LockScope(scope)
	commitAct, hasCommit, applyCommit := mt.DeltaLedger().PrepareCommit(scope, 1, 9001, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          7001,
		GroupRowDeltas:      map[int64]int64{11: 50},
		ChangedRows:         50,
	})
	require.True(t, hasCommit)

	srv := &Server{ctx: ctx, meta: mt, metaStore: mt.MetaStore}
	srv.stateCode.Store(commonpb.StateCode_Healthy)

	dropDone := make(chan error, 1)
	go func() {
		dropDone <- srv.DropSegmentsByTime(ctx, 300, nil)
	}()

	// Writer lands its unconditional SaveClusterDeltaLedger while DropSegmentsByTime is blocked on commitLocks!
	require.NoError(t, mt.Catalog.Update(ctx, commitAct))
	applyCommit()
	writerUnlock()

	require.NoError(t, <-dropDone)

	// Durable Etcd key MUST NOT be resurrected as a zombie after DropSegmentsByTime completes!
	_, exists, err := metastore.GetClusterDeltaLedger(ctx, baseCat, scope)
	require.NoError(t, err)
	require.False(t, exists, "DropSegmentsByTime must delete ledger under LockScope so concurrent writer cannot resurrect zombie key")

	// Next ClusterStatsInit idempotent initialization succeeds cleanly!
	unlock = mt.DeltaLedger().LockScope(scope)
	reinitAct, applyReinit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.UpdateAtomic(ctx, reinitAct))
	applyReinit()
	unlock()

	// 2. OnCollectionRemoved retries across a transient Etcd delete error and deletes the durable ledger key!
	srv.watchCollectionMetrics()
	wrappedCat.failDeletes.Store(1)
	mt.DropCollection(300)

	_, existsAfterRemove, err := metastore.GetClusterDeltaLedger(ctx, baseCat, scope)
	require.NoError(t, err)
	require.False(t, existsAfterRemove, "OnCollectionRemoved must retry transient Etcd delete error and clear durable ledger")
	require.GreaterOrEqual(t, wrappedCat.deleteCalls.Load(), int32(2))
}
