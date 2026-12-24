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
	mt.DeltaLedger().RecordCommit(5001, 3, &model.ClusterDeltaCommit{
		Scope:               scope,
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
	onDeltaWalk func()
}

func (h *hookWalkChunkManager) WalkWithPrefix(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
	err := h.ChunkManager.WalkWithPrefix(ctx, prefix, recursive, walkFunc)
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
			mt.DeltaLedger().RecordCommit(6001, 1, &model.ClusterDeltaCommit{
				Scope:               scope,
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
				Cluster: model.NewClusterDeltaChangeState(&model.ClusterDeltaCommit{
					Scope:               scope,
					BaseSnapshotVersion: 1,
					DeltaLogID:          951,
					ChangedRows:         50,
				}),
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
