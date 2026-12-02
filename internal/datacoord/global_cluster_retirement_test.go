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
	"errors"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	coordtask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	kvcatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type retirementObjects struct {
	storage.ChunkManager
	sweeps, removes, reads int
	failDescriptor         bool
}

func (o *retirementObjects) RemoveWithPrefix(ctx context.Context, key string) error {
	o.sweeps++
	return o.ChunkManager.RemoveWithPrefix(ctx, key)
}
func (o *retirementObjects) Remove(ctx context.Context, key string) error {
	o.removes++
	if o.failDescriptor {
		return errors.New("descriptor delete unavailable")
	}
	return o.ChunkManager.Remove(ctx, key)
}
func (o *retirementObjects) Read(ctx context.Context, key string) ([]byte, error) {
	o.reads++
	return o.ChunkManager.Read(ctx, key)
}
func assertClusterObject(t *testing.T, cli storage.ChunkManager, key string, want bool) {
	t.Helper()
	ok, err := cli.Exist(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, want, ok, key)
}

func TestClusterRetirementAcrossPublications(t *testing.T) {
	ctx := t.Context()
	m, train := seedClusterPublication(t)
	require.NoError(t, m.PublishGroup(ctx, train, meta.NewMockAllocator(t)))
	first := train.Cluster.PublishedSnapshot
	lease, err := m.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	g, _ := reserveShuffleFromL1(t, m, first)
	g, err = m.MaterializeClusterAttempt(ctx, g, []*meta.SegmentInfo{clusterTestOutput(t, m, 2002, 1101, 5)})
	require.NoError(t, err)
	g, err = m.FinalizeClusterAttempt(ctx, g, g.Cluster.CandidateSnapshot)
	require.NoError(t, err)
	g.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
	require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
	cli := m.ChunkManager
	objects := &retirementObjects{ChunkManager: cli}
	collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: objects}}
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 10, 1))
	counter := &retirementInventoryCounter{Catalog: m.Catalog.(*kvcatalog.Catalog)}
	m.Catalog = counter
	collector.RecycleClusterAttempts(ctx, nil)
	require.Zero(t, counter.scans, "pinned receipts require no catalog scan")
	m.Catalog = counter.Catalog
	assertClusterObject(t, cli, first.Path, true)
	require.Zero(t, objects.sweeps)
	require.Zero(t, objects.reads)

	lease.Deref()
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 10, 1))
	objects.failDescriptor = true
	collector.RecycleClusterAttempts(ctx, nil)
	require.Equal(t, 1, objects.sweeps)
	require.Equal(t, 1, objects.reads)
	require.Equal(t, model.ClusterAttemptRemoved, m.GetSegmentChangeGroup(ctx, 10, train.GroupID).Cluster.GC)
	assertClusterObject(t, cli, first.Path, true)
	collector.Meta = reloadSegmentChangeMeta(t, m)
	objects.failDescriptor = false
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, first.Path, false)
	assertClusterObject(t, cli, metautil.ClusterAttemptPrefix(cli.RootPath(), train.SourceJobID, train.Cluster.Attempt)+"centroids", false)
	assertClusterObject(t, cli, g.Cluster.CandidateSnapshot.Path, true)
	assertClusterObject(t, cli, metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt)+"head", true)
	require.Nil(t, collector.Meta.GetSegmentChangeGroup(ctx, 10, train.GroupID))
	collector.RecycleClusterAttempts(ctx, nil)
	require.Equal(t, 1, objects.sweeps)
	require.Equal(t, 2, objects.removes)
	require.Equal(t, 1, objects.reads)
}

type retirementInventoryCounter struct {
	*kvcatalog.Catalog
	scans int
}

func (c *retirementInventoryCounter) ListAllClusterRecoveryDataViews(ctx context.Context) ([]*viewpb.DataViewOfCollection, error) {
	c.scans++
	return c.Catalog.ListAllClusterRecoveryDataViews(ctx)
}

func TestClusterRetirementResweepsAfterDropQuarantine(t *testing.T) {
	ctx := t.Context()
	m, g := seedClusterPublication(t)
	require.NoError(t, m.AbortProducerChange(ctx, g, "abandoned"))
	require.NoError(t, m.CheckpointClusterGC(ctx, g, model.ClusterAttemptRemoved|model.ClusterDescriptorRemoved))
	require.NoError(t, m.DropSegmentChangeGroupsOfCollection(ctx, g.CollectionID))
	_, err := m.DataViewManager.OnDropCollection(ctx, g.CollectionID)
	require.NoError(t, err)
	cli := m.ChunkManager
	c := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: cli, MissingTolerance: time.Hour}}
	c.RecycleClusterAttempts(ctx, nil)
	quarantined := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID)
	require.NotNil(t, quarantined)
	require.NotZero(t, quarantined.Cluster.GC&model.ClusterDropQuarantined)
	require.Zero(t, quarantined.Cluster.GC&(model.ClusterAttemptRemoved|model.ClusterDescriptorRemoved))
	key := metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt) + "head"
	for _, path := range []string{key, g.Cluster.CandidateSnapshot.Path} {
		require.NoError(t, cli.Write(ctx, path, []byte("late upload")))
	}
	c.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, key, true)
	c.Option.MissingTolerance = 0
	c.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, key, false)
	assertClusterObject(t, cli, g.Cluster.CandidateSnapshot.Path, false)
}

type retirementDropFailure struct{ kv.MetaKv }

func (f retirementDropFailure) RemoveWithPrefix(context.Context, string) error {
	return errors.New("drop not committed")
}

func TestClusterRetirementDropAndReaders(t *testing.T) {
	ctx := t.Context()
	m, g := seedClusterPublication(t)
	require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
	lease, err := m.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	r := g.Cluster.CandidateSnapshot
	cli := m.ChunkManager
	collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: cli}}
	catalog := m.Catalog.(*kvcatalog.Catalog)
	base := catalog.MetaKv
	require.NoError(t, m.DropSegmentChangeGroupsOfCollection(ctx, 10))
	catalog.MetaKv = retirementDropFailure{base}
	_, err = m.DataViewManager.OnDropCollection(ctx, 10)
	require.Error(t, err)
	collector.Meta = reloadSegmentChangeMeta(t, m)
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, r.Path, true)
	catalog.MetaKv = base
	_, err = m.DataViewManager.OnDropCollection(ctx, 10)
	require.NoError(t, err)
	collector.Meta = m
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, r.Path, true)
	lease.Deref()

	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{CollectionId: 10, ReplicaId: 8, Vchannel: "by-dev-rootcoord-dml_0_10v0", Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 3}}, State: viewpb.QueryViewState_QueryViewStateUp}, QueryNode: []*viewpb.QueryViewOfQueryNode{{Partitions: []*viewpb.QueryViewOfPartition{{ClusterStats: []*clusteringpb.ClusterSnapshotRef{r}}}}}}
	qcatalog := queryview.NewQueryViewCatalog(base, "coord")
	require.NoError(t, qcatalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view}))
	collector.Meta = reloadSegmentChangeMeta(t, m)
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, r.Path, true)

	parent := &datapb.CompactionTask{
		PlanID: g.SourceJobID, CollectionID: 10,
		Type: datapb.CompactionType_ClusteringCompaction, AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly,
		State: datapb.CompactionTaskState_failed, MappingSnapshot: r,
	}
	require.NoError(t, catalog.SaveCompactionTask(ctx, parent))
	view.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
	require.NoError(t, qcatalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view}))
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, r.Path, true)

	child := &indexpb.AnalyzeTask{TaskID: 323, CollectionID: 10, PartitionID: 100, FieldID: 2, State: indexpb.JobState_JobStateInProgress, Mode: clusteringpb.AnalyzeMode_AssignOnly, ExpectedSnapshot: r}
	require.NoError(t, catalog.Update(ctx, metastore.SaveAnalyzeTask(child)))
	parent.State = datapb.CompactionTaskState_cleaned
	require.NoError(t, catalog.SaveCompactionTask(ctx, parent))
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, r.Path, true)
	child.State = indexpb.JobState_JobStateFinished
	require.NoError(t, catalog.Update(ctx, metastore.SaveAnalyzeTask(child)))
	collector.Option.AnalyzeMeta, err = analyze.NewAnalyzeMeta(ctx, catalog)
	require.NoError(t, err)
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, r.Path, false)
	require.Empty(t, collector.Option.AnalyzeMeta.GetAllTasks())
	require.Nil(t, collector.Meta.GetSegmentChangeGroup(ctx, 10, g.GroupID))
}

func TestClusterRetirementOrphanDriftPartials(t *testing.T) {
	ctx := t.Context()
	m, g := seedClusterPublication(t)
	cli := m.ChunkManager
	known := metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt)
	unknown := metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID+1, g.Cluster.Attempt)
	malformed := metautil.ClusterAttemptsPrefix(cli.RootPath()) + "05/1/drift_partial"
	for _, key := range []string{known + "drift_partial", unknown + "drift_partial", unknown + "head", malformed} {
		require.NoError(t, cli.Write(ctx, key, []byte{1}))
	}
	c := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: cli, MissingTolerance: time.Hour}}
	c.RecycleOrphanClusterDriftPartials(ctx)
	assertClusterObject(t, cli, unknown+"drift_partial", true)
	c.Option.MissingTolerance = 0
	c.RecycleOrphanClusterDriftPartials(ctx)
	assertClusterObject(t, cli, known+"drift_partial", true)
	assertClusterObject(t, cli, unknown+"drift_partial", false)
	assertClusterObject(t, cli, unknown+"head", true)
	assertClusterObject(t, cli, malformed, true)
}

func TestClusterRetirementAnalyzeFiles(t *testing.T) {
	for _, state := range []indexpb.JobState{indexpb.JobState_JobStateNone, indexpb.JobState_JobStateInit, indexpb.JobState_JobStateInProgress, indexpb.JobState_JobStateRetry} {
		t.Run(state.String(), func(t *testing.T) {
			ctx := t.Context()
			m, g := seedClusterPublication(t)
			a, err := analyze.NewAnalyzeMeta(ctx, m.Catalog)
			require.NoError(t, err)
			explicit := &indexpb.AnalyzeTask{TaskID: 7, CollectionID: 10, PartitionID: 100, FieldID: 2, State: indexpb.JobState_JobStateFinished, Mode: clusteringpb.AnalyzeMode_TrainAndAssign, Version: 2}
			legacy := &indexpb.AnalyzeTask{TaskID: 70, CollectionID: 10, State: indexpb.JobState_JobStateInProgress}
			require.NoError(t, a.AddAnalyzeTask(explicit))
			require.NoError(t, a.AddAnalyzeTask(legacy))
			parent := &datapb.CompactionTask{
				PlanID: g.SourceJobID, AnalyzeTaskID: 7, CollectionID: 10, PartitionID: 100,
				Channel: g.VChannel, Type: datapb.CompactionType_ClusteringCompaction,
				ClusteringKeyField: readinessVectorSchema().Fields[1],
				AnalyzeMode:        explicit.Mode, ClusterAttempt: g.Cluster.Attempt,
				State: datapb.CompactionTaskState_executing, InputSegments: g.SupersededSegmentIDs,
			}
			require.NoError(t, m.Catalog.SaveCompactionTask(ctx, parent))
			c := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: m.ChunkManager, AnalyzeMeta: a}}
			tmp := path.Join(m.ChunkManager.RootPath(), common.AnalyzeStatsPath, metautil.JoinIDPath(7, 2), "centroids")
			other := path.Join(m.ChunkManager.RootPath(), common.AnalyzeStatsPath, metautil.JoinIDPath(70, 1), "centroids")
			for _, key := range []string{tmp, other} {
				require.NoError(t, m.ChunkManager.Write(ctx, key, []byte{1}))
			}
			c.RecycleClusterAttempts(ctx, nil)
			c.RecycleUnusedAnalyzeFiles(ctx, nil)
			assertClusterObject(t, m.ChunkManager, tmp, true)
			require.NotNil(t, a.GetTask(7))
			planMeta, err := ctask.NewCompactionTaskMeta(ctx, m.Catalog)
			require.NoError(t, err)
			parent.State = datapb.CompactionTaskState_failed
			require.NoError(t, m.Catalog.SaveCompactionTask(ctx, parent))
			m.SetSegmentsCompacting(ctx, parent.InputSegments, true)
			require.NotEmpty(t, parent.InputSegments)
			scheduler := coordtask.NewMockGlobalScheduler(t)
			scheduler.EXPECT().AbortAndRemoveTask(int64(7)).Run(func(id int64) { require.Equal(t, state, a.GetTask(id).State) }).Once()
			cleaner := ctask.NewClusteringCompactionTask(parent, nil, m, planMeta, nil, a, nil, nil, nil, scheduler, nil)
			require.NoError(t, a.UpdateState(7, state, ""))
			require.True(t, cleaner.Clean())
			for _, id := range parent.InputSegments {
				require.False(t, m.IsSegmentCompacting(id))
			}
			require.Nil(t, a.GetTask(7), "doClean must retire the Analyze record before declaring its parent cleaned")
			c.RecycleClusterAttempts(ctx, nil)
			c.RecycleUnusedAnalyzeFiles(ctx, nil)
			assertClusterObject(t, m.ChunkManager, tmp, false)
			assertClusterObject(t, m.ChunkManager, other, true)
			recovered, err := analyze.NewAnalyzeMeta(ctx, m.Catalog)
			require.NoError(t, err)
			require.Nil(t, recovered.GetTask(7))
			require.NotNil(t, recovered.GetTask(70))
		})
	}
}

func TestClusterRetirementSharedLegacyHead(t *testing.T) {
	ctx := t.Context()
	m, g := seedClusterPublication(t)
	cli := m.ChunkManager
	require.NoError(t, m.AbortProducerChange(ctx, g, "abandoned"))
	shared, err := cli.Read(ctx, g.Cluster.CandidateSnapshot.Path)
	require.NoError(t, err)
	md := new(clusteringpb.ClusterStatsSnapshot)
	require.NoError(t, proto.Unmarshal(shared, md))
	legacy := proto.Clone(g.Cluster.CandidateSnapshot).(*clusteringpb.ClusterSnapshotRef)
	legacy.Version = 88
	legacy.Path = metautil.BuildClusterStatsSnapshotPath(cli.RootPath(), 10, 100, "ch", 2, 88)
	md.Version = 88
	b, err := proto.Marshal(md)
	require.NoError(t, err)
	require.NoError(t, cli.Write(ctx, legacy.Path, b))
	q := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{CollectionId: 10, ReplicaId: 4, Vchannel: "by-dev-rootcoord-dml_0_10v0", Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2}}, State: viewpb.QueryViewState_QueryViewStateUp}, QueryNode: []*viewpb.QueryViewOfQueryNode{{Partitions: []*viewpb.QueryViewOfPartition{{ClusterStats: []*clusteringpb.ClusterSnapshotRef{legacy}}}}}}
	catalog := queryview.NewQueryViewCatalog(m.Catalog.(*kvcatalog.Catalog).MetaKv, "coord")
	require.NoError(t, catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{q}))
	objects := &retirementObjects{ChunkManager: cli}
	collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: objects}}
	collector.RecycleClusterAttempts(ctx, nil)
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, md.CentroidsFile, true)
	require.Equal(t, 1, objects.reads)
	require.Zero(t, objects.sweeps)
	q.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
	require.NoError(t, catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{q}))
	collector.RecycleClusterAttempts(ctx, nil)
	assertClusterObject(t, cli, md.CentroidsFile, false)
	assertClusterObject(t, cli, legacy.Path, true)
	require.Equal(t, 1, objects.sweeps)
}
