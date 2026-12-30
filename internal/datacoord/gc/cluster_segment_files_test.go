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

package gc

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func writeAgedGCFile(t *testing.T, cli storage.ChunkManager, path string, data []byte, age time.Duration) {
	t.Helper()
	require.NoError(t, cli.Write(context.Background(), path, data))
	past := time.Now().Add(-age)
	require.NoError(t, os.Chtimes(path, past, past))
}

func writeAgedScalarSnapshot(
	t *testing.T,
	cli storage.ChunkManager,
	scope *clusteringpb.ClusterScope,
	analyzeVer, snapVer int64,
	attemptID string,
	age time.Duration,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	path := metautil.BuildClusterStatsSnapshotAttemptPath(
		cli.RootPath(),
		scope.GetCollectionId(),
		scope.GetPartitionId(),
		scope.GetChannel(),
		scope.GetFieldId(),
		analyzeVer,
		snapVer,
		attemptID,
	)
	rng := &clusteringpb.ScalarGroupRange{GroupId: 101}
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        snapVer,
		AnalyzeVersion: analyzeVer,
		DataType:       schemapb.DataType_Int64,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 100, IsNullGroup: true},
			{GroupId: 101, ScalarRange: rng},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: []*clusteringpb.ScalarGroupRange{rng},
			},
		},
	})
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	writeAgedGCFile(t, cli, path, raw, age)
	return &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: snapVer,
		Path:    path,
	}
}

func TestRecycleClusterArtifacts7LevelRetentionActiveRefreshAndOrphanDeltas(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.Key, "2")
	pt.Save(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.Key, "1")
	defer pt.Reset(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.Key)
	defer pt.Reset(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.Key)

	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.ChunkManager = cli

	schema := &schemapb.CollectionSchema{
		Name: "gc_cluster_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})
	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            1001,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     100,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100}}},
		},
	})))
	_, err = dv.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}

	// Superseded analyze_version=1 snapshot V=5 (must NOT consume retainVersions=2 slots of active analyze_version=2).
	oldIncarnation := writeAgedScalarSnapshot(t, cli, scope, 1, 5, "oldinc", 2*time.Hour)

	// Active analyze_version=2 snapshots V=1, V=2, V=3, V=4 (active published = V=4) + unwon sibling V=4-loser.
	// With retainVersions=2, live V=4 PLUS 2 historical versions (V=3 and V=2) must be retained, while V=1 is swept.
	v1 := writeAgedScalarSnapshot(t, cli, scope, 2, 1, "win1", 2*time.Hour)
	v2 := writeAgedScalarSnapshot(t, cli, scope, 2, 2, "win2", 2*time.Hour)
	v3 := writeAgedScalarSnapshot(t, cli, scope, 2, 3, "win3", 2*time.Hour)
	v4 := writeAgedScalarSnapshot(t, cli, scope, 2, 4, "win4", 2*time.Hour)
	v4Loser := writeAgedScalarSnapshot(t, cli, scope, 2, 4, "loser4", 2*time.Hour)
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, nil, v4))

	// In-flight standalone clusterRefreshTask uploading into candidate directory <analyze_ver=2>/5-cand5/centroids.parquet
	// BEFORE writing its snapshot descriptor.
	candRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 5,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(cli.RootPath(), 10, 20, "ch-1", 101, 2, 5, "cand5"),
	}
	candDir, ok := metautil.ClusterSnapshotDirFromPath(candRef.Path)
	require.True(t, ok)
	candPartialObj := candDir + metautil.ClusterCentroidsFile
	writeAgedGCFile(t, cli, candPartialObj, []byte("partial-centroids"), 2*time.Hour)

	// Delta parquet files:
	// - logID=901: pinned in DeltaLedger open_batch => MUST survive even if > 24h old
	// - logID=902: orphan on live scope, 2h old (< 24h safety age) => MUST survive
	// - logID=903: orphan on live scope, 26h old (>= 24h safety age) => MUST be reclaimed
	mt.DeltaLedger().InitScope(scope, 3)
	mt.DeltaLedger().RecordCommit(5001, 3, &model.ClusterChangeState{
		ClusterScope:        scope,
		BaseSnapshotVersion: 3,
		DeltaLogID:          901,
		ChangedRows:         10,
	})
	deltaPinned := metautil.BuildClusterDeltaPath(cli.RootPath(), scope, 901)
	deltaYoungOrphan := metautil.BuildClusterDeltaPath(cli.RootPath(), scope, 902)
	deltaExpiredOrphan := metautil.BuildClusterDeltaPath(cli.RootPath(), scope, 903)
	writeAgedGCFile(t, cli, deltaPinned, []byte("d901"), 30*time.Hour)
	writeAgedGCFile(t, cli, deltaYoungOrphan, []byte("d902"), 2*time.Hour)
	writeAgedGCFile(t, cli, deltaExpiredOrphan, []byte("d903"), 26*time.Hour)

	collector := NewGarbageCollector(mt, nil, GcOption{
		Cli:              cli,
		Enabled:          false,
		MissingTolerance: time.Second,
		DropTolerance:    time.Second,
		RemoveObjectPool: conc.NewPool[struct{}](4),
		AnalyzeMeta:      analyzeMeta,
		ActiveRefreshRefs: func() ([]*clusteringpb.ClusterSnapshotRef, []*clusteringpb.ClusterSnapshotRef) {
			return []*clusteringpb.ClusterSnapshotRef{v4}, []*clusteringpb.ClusterSnapshotRef{candRef}
		},
	})

	collector.RecycleClusterArtifacts(ctx, nil)

	exists := func(p string) bool {
		ok, e := cli.Exist(ctx, p)
		require.NoError(t, e)
		return ok
	}

	require.False(t, exists(oldIncarnation.Path), "superseded analyze_version=1 snapshot must be swept")
	require.False(t, exists(v1.Path), "V=1 outside retainVersions=2 historical window beyond live V=4 must be swept")
	require.True(t, exists(v2.Path), "V=2 within retainVersions=2 historical window beyond live V=4 must be retained")
	require.True(t, exists(v3.Path), "V=3 within retainVersions=2 historical window beyond live V=4 must be retained")
	require.True(t, exists(v4.Path), "live published V=4 must be retained")
	require.False(t, exists(v4Loser.Path), "unwon sibling attempt V=4-loser4 must be swept")
	require.True(t, exists(candPartialObj), "in-flight Refresh candidate attempt directory must be protected by ActiveRefreshRefs")

	require.True(t, exists(deltaPinned), "delta parquet pinned in ClusterDeltaLedger must be protected")
	require.True(t, exists(deltaYoungOrphan), "live-scope orphan delta parquet < 24h old must be protected")
	require.False(t, exists(deltaExpiredOrphan), "live-scope orphan delta parquet >= 24h old must be reclaimed")
}

type hookWalkChunkManager struct {
	storage.ChunkManager
	onDeltaWalk    func()
	onSnapshotWalk func()
}

func (h *hookWalkChunkManager) WalkWithPrefix(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
	err := h.ChunkManager.WalkWithPrefix(ctx, prefix, recursive, walkFunc)
	if err == nil && h.onSnapshotWalk != nil && prefix == metautil.ClusterSnapshotsPrefix(h.RootPath()) {
		fn := h.onSnapshotWalk
		h.onSnapshotWalk = nil
		fn()
	}
	if err == nil && h.onDeltaWalk != nil && prefix == metautil.ClusterDeltasPrefix(h.RootPath()) {
		fn := h.onDeltaWalk
		h.onDeltaWalk = nil
		fn()
	}
	return err
}

func TestClusterGCWalkFirstDeltaProtectionUnparsedFailClosedAndManualInitRetention(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.Key, "2")
	pt.Save(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.Key, "1")
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.Key)
	})

	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	baseCli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.ChunkManager = baseCli
	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv

	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
		Schema: &schemapb.CollectionSchema{
			Name: "gc_race_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		},
	})
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	mt.DeltaLedger().InitScope(scope, 1)

	// F17: Unparsed object under <root>/cluster_snapshot/ MUST be skipped fail-closed (never deleted).
	unparsedSnapshotObj := metautil.ClusterSnapshotsPrefix(baseCli.RootPath()) + "legacy_unclassified/file.bin"
	writeAgedGCFile(t, baseCli, unparsedSnapshotObj, []byte("unclassified"), 48*time.Hour)

	// F7: Aged delta files 950 & 951 exist on disk when WalkWithPrefix runs, and a concurrent compaction
	// commits 950 into DeltaLedger and stages 951 (as ExtraDeltaLogIDs) DURING WalkWithPrefix!
	// Because recycleOrphanClusterDeltas reads SegmentChangeGroups -> ProtectedDeltaLogIDs AFTER WalkWithPrefix,
	// BOTH 950 and 951 MUST be protected!
	deltaConcurrentCommitted := metautil.BuildClusterDeltaPath(baseCli.RootPath(), scope, 950)
	deltaConcurrentStagedExtra := metautil.BuildClusterDeltaPath(baseCli.RootPath(), scope, 951)
	writeAgedGCFile(t, baseCli, deltaConcurrentCommitted, []byte("d950"), 30*time.Hour)
	writeAgedGCFile(t, baseCli, deltaConcurrentStagedExtra, []byte("d951"), 30*time.Hour)

	hookCli := &hookWalkChunkManager{
		ChunkManager: baseCli,
		onDeltaWalk: func() {
			mt.DeltaLedger().RecordCommit(6001, 1, &model.ClusterChangeState{
				ClusterScope:        scope,
				BaseSnapshotVersion: 1,
				DeltaLogID:          950,
				ChangedRows:         100,
			})
			_, _, sErr := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
				GroupID:      6002,
				SourceJobID:  6002,
				Source:       model.SegmentChangeSourceMixCompaction,
				CollectionID: 10,
				PartitionID:  20,
				VChannel:     "ch-1",
				Cluster: &model.ClusterChangeState{
					ClusterScope:        scope,
					BaseSnapshotVersion: 1,
					DeltaLogID:          951,
					ChangedRows:         50,
				},
			}, true)
			require.NoError(t, sErr)
		},
	}

	// F18: Add 1 reconciled auto Init task, 1 fresh reconciled manual Init task, and 1 expired reconciled manual Init task.
	candRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(baseCli.RootPath(), 10, 20, "ch-1", 101, 1, 1, "att"),
	}
	require.NoError(t, analyzeMeta.AddAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID:            701,
		CollectionID:      10,
		PartitionID:       20,
		FieldID:           101,
		Scope:             scope,
		CandidateSnapshot: candRef,
		State:             indexpb.JobState_JobStateFinished,
		Reconciled:        true,
		IsManual:          false,
		AnalyzeTime:       tsoutil.ComposeTSByTime(time.Now()),
	}))
	require.NoError(t, analyzeMeta.AddAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID:            702,
		CollectionID:      10,
		PartitionID:       20,
		FieldID:           101,
		Scope:             scope,
		CandidateSnapshot: candRef,
		State:             indexpb.JobState_JobStateFinished,
		Reconciled:        true,
		IsManual:          true,
		AnalyzeTime:       tsoutil.ComposeTSByTime(time.Now()),
	}))
	require.NoError(t, analyzeMeta.AddAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID:            703,
		CollectionID:      10,
		PartitionID:       20,
		FieldID:           101,
		Scope:             scope,
		CandidateSnapshot: candRef,
		State:             indexpb.JobState_JobStateFinished,
		Reconciled:        true,
		IsManual:          true,
		AnalyzeTime:       tsoutil.ComposeTSByTime(time.Now().Add(-2 * time.Hour)),
	}))

	collector := NewGarbageCollector(mt, nil, GcOption{
		Cli:              hookCli,
		Enabled:          false,
		MissingTolerance: time.Second,
		DropTolerance:    time.Hour,
		RemoveObjectPool: conc.NewPool[struct{}](2),
		AnalyzeMeta:      analyzeMeta,
	})
	collector.RecycleClusterArtifacts(ctx, nil)

	exists := func(p string) bool {
		ok, e := baseCli.Exist(ctx, p)
		require.NoError(t, e)
		return ok
	}
	require.True(t, exists(unparsedSnapshotObj), "unparsed cluster_snapshot object must be skipped fail-closed")
	require.True(t, exists(deltaConcurrentCommitted), "delta committed during WalkWithPrefix must be protected")
	require.True(t, exists(deltaConcurrentStagedExtra), "concurrently staged SegmentChangeGroup DeltaLogID during WalkWithPrefix must be protected")

	require.Nil(t, analyzeMeta.GetTask(701), "automatic reconciled Init task must be retired by GC")
	require.NotNil(t, analyzeMeta.GetTask(702), "fresh manual reconciled Init task within DropTolerance must be retained")
	require.Nil(t, analyzeMeta.GetTask(703), "expired manual reconciled Init task beyond DropTolerance must be retired")
}

func TestRecycleOrphanClusterDeltasProtectsLongRunningExecutingCompactionTaskWhileCollectingOlderOrphans(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	baseCli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = baseCli

	schema := &schemapb.CollectionSchema{
		Name: "f7_gc_inflight_task_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	oldOrphanPath := metautil.BuildClusterDeltaPath(baseCli.RootPath(), scope, 8001)
	inflightTaskDeltaPath := metautil.BuildClusterDeltaPath(baseCli.RootPath(), scope, 8002)

	// Both files are >24h old, so both pass the object-storage walk age check:
	// - oldOrphanPath (30h old) predates the executing task (started 26h ago) -> truly orphaned, MUST be collected!
	// - inflightTaskDeltaPath (25h old) was uploaded by the still-executing task (started 26h ago) -> MUST be protected!
	writeAgedGCFile(t, baseCli, oldOrphanPath, []byte("truly-orphan"), 30*time.Hour)
	writeAgedGCFile(t, baseCli, inflightTaskDeltaPath, []byte("inflight-worker-upload"), 25*time.Hour)

	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCompactionTask(&datapb.CompactionTask{
		PlanID:       9801,
		TriggerID:    1,
		Type:         datapb.CompactionType_MixCompaction,
		State:        datapb.CompactionTaskState_executing,
		CollectionID: 10,
		PartitionID:  20,
		Channel:      "ch-1",
		StartTime:    time.Now().Add(-26 * time.Hour).Unix(),
		NodeID:       3,
	})))

	collector := NewGarbageCollector(mt, nil, GcOption{
		Cli:              baseCli,
		Enabled:          false,
		MissingTolerance: time.Hour,
		DropTolerance:    time.Hour,
		RemoveObjectPool: conc.NewPool[struct{}](2),
	})
	collector.recycleOrphanClusterDeltas(ctx, nil, time.Hour)

	oldExists, err := baseCli.Exist(ctx, oldOrphanPath)
	require.NoError(t, err)
	require.False(t, oldExists, "pre-existing truly orphaned delta older than active task start time must still be collected")

	inflightExists, err := baseCli.Exist(ctx, inflightTaskDeltaPath)
	require.NoError(t, err)
	require.True(t, inflightExists, "aged delta uploaded by a long-running executing CompactionTask must be protected until staged/aborted")
}

func TestClusterGCProtectsScalarSample(t *testing.T) {
	ctx := context.Background()
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	paramtable.Init()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = cli
	var pinned []*clusteringpb.ClusterSnapshotRef
	collector := NewGarbageCollector(mt, nil, GcOption{
		Cli: cli, MissingTolerance: time.Second, DropTolerance: time.Second,
		ActiveRefreshRefs: func() ([]*clusteringpb.ClusterSnapshotRef, []*clusteringpb.ClusterSnapshotRef) { return pinned, nil },
	})
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101}
	dir := metautil.BuildClusterStatsSnapshotAttemptDir(cli.RootPath(), 1, 2, "ch", 101, 1, 3, metautil.NewClusterSnapshotAttemptID())
	vec := &clusteringpb.VectorClusterSpec{
		MetricType: "L2", Dim: 4, NumCentroids: 1, CentroidsFile: dir + metautil.ClusterCentroidsFile, CentroidsFileSize: 10,
		HeadIndexFiles: []string{dir + "head/index"}, HeadIndexVersion: 1, HeadIndexParams: map[string]string{"index_type": "FLAT"},
		ScalarSampleFile: dir + metautil.ClusterScalarSampleFile, ScalarSampleFileSize: 256, ScalarSampleRows: 10,
	}
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion: clusterutil.SnapshotFormatVersion, Scope: scope, Version: 3, AnalyzeVersion: 1,
		DataType: schemapb.DataType_FloatVector, Groups: []*clusteringpb.GroupState{{GroupId: 7, GroupTotalRows: 10, TotalCentroids: 1}},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{Vector: vec},
	})
	require.NoError(t, err)
	data, err := snap.MarshalBinary()
	require.NoError(t, err)
	key := dir + metautil.ClusterSnapshotFile
	age := paramtable.Get().DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.GetAsDuration(time.Second) + 2*time.Hour
	writeAgedGCFile(t, cli, key, data, age)
	writeAgedGCFile(t, cli, vec.ScalarSampleFile, make([]byte, 256), age)
	orphan := metautil.BuildClusterStatsSnapshotAttemptDir(cli.RootPath(), 1, 2, "ch", 101, 1, 3, metautil.NewClusterSnapshotAttemptID()) + metautil.ClusterScalarSampleFile
	writeAgedGCFile(t, cli, orphan, make([]byte, 256), age)
	pinned = []*clusteringpb.ClusterSnapshotRef{{Scope: scope, Version: 3, Path: key}}
	collector.RecycleClusterArtifacts(ctx, nil)
	exists, err := cli.Exist(ctx, vec.ScalarSampleFile)
	require.NoError(t, err)
	require.True(t, exists)
	exists, err = cli.Exist(ctx, orphan)
	require.NoError(t, err)
	require.False(t, exists)
	files, kind, err := collector.resolveSnapshotDependencies(ctx, key, scope, 3)
	require.NoError(t, err)
	require.Equal(t, depResolved, kind)
	require.ElementsMatch(t, []string{vec.CentroidsFile, vec.HeadIndexFiles[0], vec.ScalarSampleFile}, files)
}

func TestRecycleUnusedBinlogFilesProtectsActiveCompactionPreAllocatedMCLVUploads(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = cli

	// Build aged MCLV sidecar files under <root>/cluster_stats/<coll>/<part>/<seg>/<field>/<logID>:
	// - seg 6105: inside active CompactionTask PreAllocatedSegmentIDs [6100, 6200) -> MUST be protected
	// - seg 6301: listed in active CompactionTask TmpSegments -> MUST be protected
	// - seg 6401: InitialSegmentID of a non-terminal SegmentChangeGroup -> MUST be protected
	// - seg 6200: right at exclusive upper bound End=6200 (truly orphaned) -> MUST be deleted
	preAllocFile := metautil.BuildVectorClusterLogPath(cli.RootPath(), 10, 20, 6105, 101, 1)
	tmpSegFile := metautil.BuildVectorClusterLogPath(cli.RootPath(), 10, 20, 6301, 101, 1)
	stagedInitFile := metautil.BuildVectorClusterLogPath(cli.RootPath(), 10, 20, 6401, 101, 1)
	orphanEndBoundaryFile := metautil.BuildVectorClusterLogPath(cli.RootPath(), 10, 20, 6200, 101, 1)

	for _, p := range []string{preAllocFile, tmpSegFile, stagedInitFile, orphanEndBoundaryFile} {
		writeAgedGCFile(t, cli, p, []byte("mclv-sidecar"), 2*time.Hour)
	}

	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCompactionTask(&datapb.CompactionTask{
		PlanID:                 8101,
		TriggerID:              1,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		State:                  datapb.CompactionTaskState_executing,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 6100, End: 6200},
		TmpSegments:            []int64{6301},
	})))

	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            6402,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     10,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L2,
		IsInvisible:   true,
	})))
	require.NoError(t, mt.AddSegmentChangeGroup(ctx, &model.SegmentChangeGroup{
		GroupID:           8102,
		SourceJobID:       8102,
		Source:            model.SegmentChangeSourceMixCompaction,
		CollectionID:      10,
		PartitionID:       20,
		VChannel:          "ch-1",
		State:             model.SegmentChangeStateStaged,
		InitialSegmentIDs: []int64{6401},
		NewSegmentIDs:     []int64{6402},
		SortJobs:          map[int64]model.SegmentChangeSortJob{9001: {InputSegmentID: 6401, OutputSegmentID: 6402}},
	}))

	collector := NewGarbageCollector(mt, nil, GcOption{
		Cli:              cli,
		Enabled:          false,
		MissingTolerance: time.Second,
		DropTolerance:    time.Second,
		RemoveObjectPool: conc.NewPool[struct{}](2),
	})
	collector.RecycleUnusedBinlogFiles(ctx)

	exists := func(p string) bool {
		ok, e := cli.Exist(ctx, p)
		require.NoError(t, e)
		return ok
	}
	require.True(t, exists(preAllocFile), "MCLV sidecar in active compaction PreAllocatedSegmentIDs [Begin, End) must survive MissingTolerance")
	require.True(t, exists(tmpSegFile), "MCLV sidecar in active compaction TmpSegments must survive MissingTolerance")
	require.True(t, exists(stagedInitFile), "MCLV sidecar in non-terminal SegmentChangeGroup InitialSegmentIDs/SortJobs must survive")
	require.False(t, exists(orphanEndBoundaryFile), "truly orphaned MCLV sidecar at exclusive End=6200 boundary must be reclaimed")
}

func TestClusterGCSkipsDirtyDeltaScopesAndSnapshotWalkFirstClampedSweepStart(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.Key, "0")
	pt.Save(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.Key, "0")
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.Key)
	})

	ctx := context.Background()
	baseCli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = baseCli
	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv

	schema := &schemapb.CollectionSchema{
		Name: "gc_dirty_and_walkfirst_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20, 21},
		VChannelNames: []string{"ch-1"},
	})
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	for idx, pid := range []int64{20, 21} {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            int64(7001 + idx),
			CollectionID:  10,
			PartitionID:   pid,
			InsertChannel: "ch-1",
			NumOfRows:     50,
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			IsSorted:      true,
			Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: int64(701 + idx), EntriesNum: 50}}}},
		})))
	}
	_, err = dv.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	pinnedScope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	cleanScope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 21, Channel: "ch-1", FieldId: 101}
	mt.DeltaLedger().InitScope(pinnedScope, 1)
	mt.DeltaLedger().InitScope(cleanScope, 1)

	// Record logID=9101 in pinnedScope's open delta batch so ProtectedDeltaLogIDs() shields it from GC,
	// while logID=9102 on cleanScope is an unreferenced expired orphan delta.
	require.True(t, mt.DeltaLedger().RecordCommit(501, 1, &model.ClusterChangeState{
		ClusterScope:        pinnedScope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          9101,
		ChangedRows:         10,
	}))

	pinnedDeltaPath := metautil.BuildClusterDeltaPath(baseCli.RootPath(), pinnedScope, 9101)
	cleanOrphanDeltaPath := metautil.BuildClusterDeltaPath(baseCli.RootPath(), cleanScope, 9102)
	writeAgedGCFile(t, baseCli, pinnedDeltaPath, []byte("pinned-open-delta"), 30*time.Hour)
	writeAgedGCFile(t, baseCli, cleanOrphanDeltaPath, []byte("clean-orphan"), 30*time.Hour)

	// Snapshot Walk-First + fixed sweepStart clamping:
	// - staleSnap (aged 2h, never referenced) -> MUST be swept
	// - concurrentPubSnap (aged 2h on disk before walk, published into DataView DURING WalkWithPrefix) -> MUST survive via post-walk reference scan
	// - futureModSnap (ModifyTime set AFTER sweepStart, unreferenced, tolerance=50ms while walk sleeps 80ms) -> MUST survive via sweepStart clamping (age <= 0)
	staleSnap := writeAgedScalarSnapshot(t, baseCli, cleanScope, 1, 1, "stale1", 2*time.Hour)
	concurrentPubSnap := writeAgedScalarSnapshot(t, baseCli, cleanScope, 1, 2, "concpub2", 2*time.Hour)
	futureModSnap := writeAgedScalarSnapshot(t, baseCli, cleanScope, 1, 3, "future3", 0)
	futureTime := time.Now().Add(5 * time.Second)
	require.NoError(t, os.Chtimes(futureModSnap.Path, futureTime, futureTime))

	hookCli := &hookWalkChunkManager{
		ChunkManager: baseCli,
		onSnapshotWalk: func() {
			time.Sleep(80 * time.Millisecond)
			require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, nil, concurrentPubSnap))
		},
	}

	collector := NewGarbageCollector(mt, nil, GcOption{
		Cli:              hookCli,
		Enabled:          false,
		MissingTolerance: 50 * time.Millisecond,
		DropTolerance:    50 * time.Millisecond,
		RemoveObjectPool: conc.NewPool[struct{}](2),
	})
	collector.RecycleClusterArtifacts(ctx, nil)

	exists := func(p string) bool {
		ok, e := baseCli.Exist(ctx, p)
		require.NoError(t, e)
		return ok
	}
	require.True(t, exists(pinnedDeltaPath), "orphan delta GC must preserve ledger-protected delta log IDs")
	require.False(t, exists(cleanOrphanDeltaPath), "expired orphan delta on clean scope must still be reclaimed")

	require.False(t, exists(staleSnap.Path), "pre-existing unreferenced aged snapshot must be reclaimed")
	require.True(t, exists(concurrentPubSnap.Path), "snapshot published during WalkWithPrefix must be protected by post-walk reference collection")
	require.True(t, exists(futureModSnap.Path), "snapshot with ModifyTime >= sweepStart must be clamped to unexpired even after slow walk")
}
