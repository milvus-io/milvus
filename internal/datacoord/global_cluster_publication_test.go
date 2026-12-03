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
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	kvcatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// MemoryKV lacks transaction predicates. Serialize the test catalog's batch
// writes and evaluate the value guard used by etcd and TiKV at the same point.
type clusterReceiptTestKV struct {
	kv.MetaKv
	mu sync.Mutex
}

func (s *clusterReceiptTestKV) MultiSave(ctx context.Context, values map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.MetaKv.MultiSave(ctx, values)
}

func (s *clusterReceiptTestKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, guard := range guards {
		old, err := s.MetaKv.Load(ctx, guard.Key())
		if err != nil {
			return err
		}
		if guard.Target() != predicates.PredTargetValueEqual || !guard.IsTrue(old) {
			return merr.ErrDataIntegrity
		}
	}
	return s.MetaKv.MultiSaveAndRemove(ctx, saves, removes)
}

func reserveClusterTraining(t *testing.T, ids []int64) (*meta.Meta, *model.SegmentChangeGroup) {
	t.Helper()
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	catalog := m.Catalog.(*kvcatalog.Catalog)
	catalog.MetaKv = &clusterReceiptTestKV{MetaKv: catalog.MetaKv}
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	coll := &meta.CollectionInfo{ID: 10, Partitions: []int64{100}, VChannelNames: []string{"ch"}, Schema: readinessVectorSchema()}
	m.AddCollection(coll)
	m.DataViewManager = dataview.NewManager(m.Catalog.(dataview.Catalog), nil, dataview.WithClusterScopeValidator(m.ClusterScopeLive))
	_, err = m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch"}})
	require.NoError(t, err)
	parent := &datapb.SegmentInfo{ID: 2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch", NumOfRows: 5,
		Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsSorted: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 40}}}}}
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(parent)))
	_, err = m.DataViewManager.RecomputeNow(ctx, 10, m.LoadableProjection)
	require.NoError(t, err)
	g := meta.NewTestGroup()
	g.SourceJobID = 3
	g.NewSegmentIDs = ids
	g.Source, g.VChannel = model.SegmentChangeSourceClustering, "ch"
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 100, FieldId: 2, Channel: "ch"}
	snap := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 3,
		Path:    metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 3),
	}
	g.Cluster = &model.ClusterChangeState{
		Attempt:           1,
		CandidateSnapshot: snap,
		PublishedSnapshot: snap,
		AwaitingOutputs:   true,
	}
	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	require.NoError(t, err)
	reserved, admitted, err := m.StageAdmittedChange(ctx, g, true)
	require.NoError(t, err)
	require.True(t, admitted)
	writeClusterTestCandidate(t, m, reserved)

	return m, reserved
}

func clusterTestOutput(t *testing.T, m *meta.Meta, inputID, id, rows int64) *meta.SegmentInfo {
	t.Helper()
	out := proto.Clone(m.GetSegment(t.Context(), inputID).SegmentInfo).(*datapb.SegmentInfo)
	out.ID, out.Level, out.IsInvisible = id, datapb.SegmentLevel_L2, true
	out.NumOfRows = rows
	out.ClusterFieldId = 2
	out.ClusterGroupId = 1
	out.ClusterSnapshotVersion = 3
	out.ClusterStatsLogs = []*datapb.FieldBinlog{{
		FieldID: 2,
		Binlogs: []*datapb.Binlog{{
			LogID:      45,
			EntriesNum: rows,
			LogPath:    metautil.BuildClusterStatsLogPath(m.ChunkManager.RootPath(), 10, 100, id, 2, 45),
		}},
	}}
	return meta.NewSegmentInfo(out)
}

func seedClusterPublication(t *testing.T) (*meta.Meta, *model.SegmentChangeGroup) {
	t.Helper()
	ctx := t.Context()
	m, reserved := reserveClusterTraining(t, []int64{1001})
	g, err := m.MaterializeClusterAttempt(ctx, reserved, []*meta.SegmentInfo{clusterTestOutput(t, m, 2001, 1001, 5)})
	require.NoError(t, err)
	g, err = m.FinalizeClusterAttempt(ctx, g, reserved.Cluster.CandidateSnapshot)
	require.NoError(t, err)
	g.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
	return m, g
}

func writeClusterTestCandidate(t *testing.T, m *meta.Meta, g *model.SegmentChangeGroup) {
	t.Helper()
	ctx := t.Context()
	prefix := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), g.SourceJobID, g.Cluster.Attempt)
	countsBytes, err := clusterutil.MarshalClusterCounts([]int64{5})
	require.NoError(t, err)
	s := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:     clusterutil.SnapshotFormatVersion,
		Scope:             g.Cluster.CandidateSnapshot.Scope,
		Version:           g.Cluster.CandidateSnapshot.Version,
		MetricType:        "L2",
		DataType:          schemapb.DataType_FloatVector,
		Dim:               1,
		ClusterIds:        []int64{1},
		ClusterGroupIds:   []int64{1},
		CentroidsFile:     prefix + "centroids",
		CentroidsFileSize: 4,
		ClusterCountFile:  prefix + "cluster_counts",
		HeadIndexFiles:    []string{prefix + "head"},
		HeadIndexVersion:  1,
		HeadIndexParams:   map[string]string{"index_type": "FLAT"},
	}
	b, err := proto.Marshal(s)
	require.NoError(t, err)
	for key, data := range map[string][]byte{
		g.Cluster.PublishedSnapshot.Path: b,
		s.CentroidsFile:                  make([]byte, 4),
		s.ClusterCountFile:               countsBytes,
		s.HeadIndexFiles[0]:              {1},
	} {
		require.NoError(t, m.ChunkManager.Write(ctx, key, data))
	}
}

func TestGlobalClusterPublication(t *testing.T) {
	ctx := t.Context()
	t.Run("commit and claim durable receipt once", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		collector := &gc.GarbageCollector{Meta: m}
		require.True(t, m.ClusterOutputReserved(1001))
		require.Contains(t, collector.DataViewCompactionProtectionForTest(nil), int64(1001), "staged Sort/output can be absent from every DataView")
		old, err := m.DataViewManager.Latest(ctx, 10)
		require.NoError(t, err)
		defer old.Deref()
		// Simulate L1 flush in the same scope after the frozen input was selected.
		candidate, commit, _, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 10, Segments: []dataview.LoadableSegment{{SegmentID: 2002, VChannel: "ch", PartitionID: 100}}})
		require.NoError(t, err)
		newL1 := proto.Clone(m.GetSegment(ctx, 2001).SegmentInfo).(*datapb.SegmentInfo)
		newL1.ID = 2002
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(newL1)))
		require.NoError(t, m.Catalog.(dataview.Catalog).SaveDataView(ctx, candidate))
		commit()
		require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		require.False(t, m.ClusterOutputReserved(1001))
		require.NoError(t, m.PublishGroup(ctx, g, nil), "lost response must be acknowledged without a fresh TSO")
		part := dataview.ClusterPartition(old.DataView(), g.Cluster.PublishedSnapshot.Scope)
		require.Equal(t, []int64{2001}, part.SegmentIds)
		require.Empty(t, part.ClusterStats)
		latest, err := m.DataViewManager.Latest(ctx, 10)
		require.NoError(t, err)
		defer latest.Deref()
		part = dataview.ClusterPartition(latest.DataView(), g.Cluster.PublishedSnapshot.Scope)
		require.Equal(t, []int64{1001, 2002}, part.SegmentIds)
		require.True(t, proto.Equal(g.Cluster.PublishedSnapshot, part.ClusterStats[0]))
		require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, g.GroupID).State)
	})
	t.Run("stale attempt and aborted group", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		other := g.Clone()
		other.Cluster.Attempt++
		require.ErrorIs(t, m.PublishGroup(ctx, other, meta.NewMockAllocator(t)), merr.ErrDataIntegrity)
		require.NoError(t, m.AbortProducerChange(ctx, g, "cancel"))
		require.Error(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 2001).GetState())
		recovered := reloadSegmentChangeMeta(t, m)
		recovered.ChunkManager = m.ChunkManager
		require.Equal(t, model.SegmentChangeStateAborted, recovered.GetSegmentChangeGroup(ctx, 10, g.GroupID).State)
		require.Error(t, recovered.PublishGroup(ctx, g, nil))
	})
	t.Run("empty shuffle keeps initialized snapshot", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		published := g.Cluster.PublishedSnapshot
		shuffle := &model.SegmentChangeGroup{
			GroupID: 900, SourceJobID: 901, CollectionID: 10, PartitionID: 100, VChannel: "ch",
			Source: model.SegmentChangeSourceClustering, SupersededSegmentIDs: []int64{1001},
			Cluster: &model.ClusterChangeState{
				Attempt:           1,
				ExpectedSnapshot:  published,
				PublishedSnapshot: published,
			},
		}
		var err error
		shuffle.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, shuffle)
		require.NoError(t, err)
		candidate := proto.Clone(published).(*clusteringpb.ClusterSnapshotRef)
		candidate.Version, candidate.Path = 4, metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 4)
		shuffle.Cluster.AwaitingOutputs, shuffle.Cluster.CandidateSnapshot, shuffle.Cluster.PublishedSnapshot = true, candidate, candidate
		shuffle.NewSegmentIDs = []int64{9001}
		reservation, _, err := m.StageAdmittedChange(ctx, shuffle, true)
		require.NoError(t, err)
		writeClusterTestCandidate(t, m, reservation)
		shuffle, err = m.MaterializeClusterAttempt(ctx, reservation, nil)
		require.NoError(t, err)
		shuffle, err = m.FinalizeClusterAttempt(ctx, shuffle, published)
		require.NoError(t, err)
		_, err = m.FinalizeClusterAttempt(ctx, shuffle, candidate)
		require.Error(t, err, "finalization binds the chosen snapshot exactly once")
		replayed, _, err := m.StageAdmittedChange(ctx, reservation, true)
		require.NoError(t, err)
		require.True(t, proto.Equal(published, replayed.Cluster.PublishedSnapshot))
		shuffle.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, shuffle))
		require.NoError(t, m.PublishGroup(ctx, shuffle, meta.NewMockAllocator(t)))
		collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: m.ChunkManager}}
		collector.RecycleClusterAttempts(ctx, nil)
		candidateHead := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), shuffle.SourceJobID, shuffle.Cluster.Attempt) + "head"
		exists, err := m.ChunkManager.Exist(ctx, candidateHead)
		require.NoError(t, err)
		require.False(t, exists)
		oldHead := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), g.SourceJobID, g.Cluster.Attempt) + "head"
		_, err = m.ChunkManager.Read(ctx, oldHead)
		require.NoError(t, err)
		_, err = m.ChunkManager.Read(ctx, published.Path)
		require.NoError(t, err)
		_, err = m.DataViewManager.RecomputeNow(ctx, 10, m.LoadableProjection)
		require.NoError(t, err)
		latest, err := m.DataViewManager.Latest(ctx, 10)
		require.NoError(t, err)
		defer latest.Deref()
		part := dataview.ClusterPartition(latest.DataView(), published.GetScope())
		require.Empty(t, part.GetSegmentIds())
		require.Len(t, part.GetClusterStats(), 1)
		require.True(t, proto.Equal(published, part.ClusterStats[0]))
	})
	t.Run("reserve attempt before upload", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		require.NoError(t, m.AbortProducerChange(ctx, g, "worker failed"))
		retry := g.Clone()
		retry.GroupID, retry.Cluster.Attempt, retry.NewSegmentIDs = 22, 2, []int64{1002}
		retry.Cluster.AwaitingOutputs, retry.Cluster.Finalized, retry.Cluster.OutputDigest = true, false, ""
		_, _, err := m.StageAdmittedChange(ctx, retry, true)
		require.Error(t, err, "a late writer still owns the previous attempt's immutable object key")
		target := retry.Cluster.PublishedSnapshot
		target.Version, target.Path = 4, metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 4)
		retry.Cluster.CandidateSnapshot = target
		reserved, admitted, err := m.StageAdmittedChange(ctx, retry, true)
		require.NoError(t, err)
		require.True(t, admitted)
		require.Nil(t, m.GetSegment(ctx, 1002))
		require.True(t, m.ClusterOutputReserved(1002))
		require.Equal(t, reserved.GroupID, m.GetProducerChangeGroup(g.Source, g.SourceJobID, g.VChannel).GroupID)
		inspector := &segmentChangeInspector{mt: m}
		inspector.evaluateStaged(ctx, reserved)
		require.Equal(t, model.SegmentChangeStateStaged, m.GetSegmentChangeGroup(ctx, 10, 22).State)
		recovered := reloadSegmentChangeMeta(t, m)
		recovered.ChunkManager = m.ChunkManager
		recovered.AddCollection(m.GetCollection(10))
		require.NoError(t, recovered.ReconcileSegmentChangeGroups(ctx, nil, liveSegmentChangeCollection))
		require.True(t, recovered.ClusterOutputReserved(1002))
		require.NoError(t, recovered.AbortProducerChange(ctx, reserved, "upload cancelled"))
		retry = reserved.Clone()
		retry.GroupID, retry.Cluster.Attempt = 23, 3
		target = proto.Clone(target).(*clusteringpb.ClusterSnapshotRef)
		target.Version, target.Path = 5, metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 5)
		retry.Cluster.CandidateSnapshot, retry.Cluster.PublishedSnapshot = target, target
		recovered = reloadSegmentChangeMeta(t, recovered)
		recovered.AddCollection(m.GetCollection(10))
		_, _, err = recovered.StageAdmittedChange(ctx, retry, true)
		require.ErrorIs(t, err, merr.ErrDataIntegrity, "old worker can still write segment 1002")
		retry.NewSegmentIDs = []int64{1003}
		reserved, _, err = recovered.StageAdmittedChange(ctx, retry, true)
		require.NoError(t, err)
		out := m.GetSegment(ctx, 1001).Clone()
		out.ID, out.State = 1003, commonpb.SegmentState_Flushed
		final, err := recovered.MaterializeClusterAttempt(ctx, reserved, []*meta.SegmentInfo{out})
		require.NoError(t, err)
		require.False(t, final.Cluster.AwaitingOutputs)
		require.True(t, recovered.GetSegment(ctx, 1003).GetIsInvisible())
		require.NoError(t, recovered.AbortProducerChange(ctx, final, "cancel after materialization"))
		require.False(t, recovered.ClusterOutputReserved(1003))
	})
	t.Run("independent Analyze artifact rejected before commit", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		ref := g.Cluster.PublishedSnapshot
		b, err := m.ChunkManager.Read(ctx, ref.Path)
		require.NoError(t, err)
		payload := &clusteringpb.ClusterStatsSnapshot{}
		require.NoError(t, proto.Unmarshal(b, payload))
		payload.HeadIndexFiles = []string{m.ChunkManager.RootPath() + "/analyze_stats/99/head"}
		require.NoError(t, m.ChunkManager.Write(ctx, payload.HeadIndexFiles[0], []byte{1}))
		b, err = proto.Marshal(payload)
		require.NoError(t, err)
		require.NoError(t, m.ChunkManager.Write(ctx, ref.Path, b))
		require.ErrorIs(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)), merr.ErrDataIntegrity)
		require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, g.GroupID).State)
		require.True(t, m.GetSegment(ctx, 1001).GetIsInvisible())
	})
	t.Run("partition drop", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		m.AddCollection(&meta.CollectionInfo{ID: 10, VChannelNames: []string{"ch"}, Schema: readinessVectorSchema()})
		require.Error(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		require.True(t, m.GetSegment(ctx, 1001).GetIsInvisible())
	})
	t.Run("requires DataView", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		m.DataViewManager = nil
		require.Error(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		require.True(t, m.GetSegment(ctx, 1001).GetIsInvisible())
	})
}

// Stop the caller at either side of the real ordered catalog's last txn.
// Earlier segment chunks have already reached the underlying store.
type clusterMarkerCrash struct {
	*segmentChangeCrashKV
	cancel    context.CancelFunc
	committed bool
}

func (s *clusterMarkerCrash) MultiSaveAndRemove(ctx context.Context, values map[string]string, removals []string, guards ...predicates.Predicate) error {
	if s.committed {
		if err := s.MetaKv.MultiSaveAndRemove(ctx, values, removals, guards...); err != nil {
			return err
		}
	}
	s.cancel()
	return context.Canceled
}

func TestGlobalClusterPublicationMarkerRecovery(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			ctx := t.Context()
			m, g := seedClusterPublication(t)
			catalog := m.Catalog.(*kvcatalog.Catalog)
			original := catalog.MetaKv
			publishCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			store := &clusterMarkerCrash{segmentChangeCrashKV: &segmentChangeCrashKV{MetaKv: original}, cancel: cancel, committed: committed}
			catalog.MetaKv = store
			require.Error(t, m.PublishGroup(publishCtx, g, meta.NewMockAllocator(t)))
			require.Positive(t, store.chunk)
			catalog.MetaKv = original
			recovered := reloadSegmentChangeMeta(t, m)
			recovered.ChunkManager = m.ChunkManager
			recovered.AddCollection(m.GetCollection(10))
			require.False(t, recovered.GetSegment(ctx, 1001).GetIsInvisible(), "member chunk reached storage")
			require.NoError(t, recovered.ReconcileSegmentChangeGroups(ctx, meta.NewMockAllocator(t), liveSegmentChangeCollection))
			marker := recovered.GetSegmentChangeGroup(ctx, 10, g.GroupID)
			require.Equal(t, model.SegmentChangeStateCommitted, marker.State)
			require.True(t, proto.Equal(g.Cluster.PublishedSnapshot, marker.Cluster.PublishedSnapshot))
			manager, err := dataview.RecoverManager(ctx, catalog, liveSegmentChangeCollection, recovered.LoadableProjection,
				[]int64{10}, map[int64][]string{10: {"ch"}}, dataview.WithClusterScopeValidator(recovered.ClusterScopeLive))
			require.NoError(t, err)
			require.NoError(t, recovered.ReconcileSegmentChangeDataViews(ctx, manager))
			view, err := manager.Latest(ctx, 10)
			require.NoError(t, err)
			defer view.Deref()
			part := dataview.ClusterPartition(view.DataView(), g.Cluster.PublishedSnapshot.Scope)
			require.Equal(t, []int64{1001}, part.GetSegmentIds())
			require.Len(t, part.GetClusterStats(), 1)
			require.True(t, proto.Equal(g.Cluster.PublishedSnapshot, part.ClusterStats[0]))
			require.NoError(t, recovered.PublishGroup(ctx, g, nil))
		})
	}
}

func TestGlobalClusterPublicationDropDuringMarkerRecovery(t *testing.T) {
	for _, partitionDropped := range []bool{false, true} {
		t.Run(fmt.Sprintf("partitionDropped=%t", partitionDropped), func(t *testing.T) {
			ctx := t.Context()
			m, g := seedClusterPublication(t)
			catalog := m.Catalog.(*kvcatalog.Catalog)
			original := catalog.MetaKv
			publishCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			catalog.MetaKv = &clusterMarkerCrash{segmentChangeCrashKV: &segmentChangeCrashKV{MetaKv: original}, cancel: cancel}
			require.Error(t, m.PublishGroup(publishCtx, g, meta.NewMockAllocator(t)))
			catalog.MetaKv = original
			recovered := reloadSegmentChangeMeta(t, m)
			recovered.ChunkManager = m.ChunkManager
			coll := *m.GetCollection(10)
			if partitionDropped {
				coll.Partitions = nil
			} else {
				coll.Schema = proto.Clone(coll.Schema).(*schemapb.CollectionSchema)
				coll.Schema.Fields = coll.Schema.Fields[:1] // retain the primary-key field and its rows
			}
			recovered.AddCollection(&coll)
			require.NoError(t, recovered.ReconcileSegmentChangeGroups(ctx, nil, liveSegmentChangeCollection))
			require.Equal(t, model.SegmentChangeStateAborted, recovered.GetSegmentChangeGroup(ctx, 10, g.GroupID).State)
			require.Equal(t, commonpb.SegmentState_Dropped, recovered.GetSegment(ctx, 1001).GetState())
			want := commonpb.SegmentState_Flushed
			if partitionDropped {
				want = commonpb.SegmentState_Dropped
			}
			require.Equal(t, want, recovered.GetSegment(ctx, 2001).GetState())
			require.NoError(t, recovered.ReconcileSegmentChangeGroups(ctx, nil, liveSegmentChangeCollection))
			require.Error(t, recovered.PublishGroup(ctx, g, nil))
		})
	}
}

func TestGlobalClusterPublicationArtifactGC(t *testing.T) {
	ctx := t.Context()
	m, g := seedClusterPublication(t)
	collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: m.ChunkManager}}
	owned := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), g.SourceJobID, g.Cluster.Attempt) + "head"
	unknown := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), g.SourceJobID, 10) + "head"
	require.NoError(t, m.ChunkManager.Write(ctx, unknown, []byte{2}))
	exists := func(key string) bool { v, err := m.ChunkManager.Exist(ctx, key); require.NoError(t, err); return v }
	collector.RecycleClusterAttempts(ctx, nil)
	require.True(t, exists(owned))
	require.NoError(t, m.AbortProducerChange(ctx, g, "candidate failed"))
	collector.RecycleClusterAttempts(ctx, nil)
	require.False(t, exists(owned))
	require.True(t, exists(unknown))
	other, committed := seedClusterPublication(t)
	require.NoError(t, other.PublishGroup(ctx, committed, meta.NewMockAllocator(t)))
	(&gc.GarbageCollector{Meta: other, Option: gc.GcOption{Cli: other.ChunkManager}}).RecycleClusterAttempts(ctx, nil)
	_, err := other.ChunkManager.Read(ctx, metautil.ClusterAttemptPrefix(other.ChunkManager.RootPath(), committed.SourceJobID, committed.Cluster.Attempt)+"head")
	require.NoError(t, err)
}

func reserveShuffleFromL1(t *testing.T, m *meta.Meta, current *clusteringpb.ClusterSnapshotRef) (*model.SegmentChangeGroup, *datapb.SegmentInfo) {
	t.Helper()
	ctx := t.Context()
	candidate := proto.Clone(current).(*clusteringpb.ClusterSnapshotRef)
	candidate.Version, candidate.Path = 4, metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 4)
	l1 := &datapb.SegmentInfo{ID: 2002, CollectionID: 10, PartitionID: 100, InsertChannel: "ch", NumOfRows: 5, Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsSorted: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 50}}}}}
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(l1)))
	_, err := m.DataViewManager.RecomputeNow(ctx, 10, m.LoadableProjection)
	require.NoError(t, err)
	g := &model.SegmentChangeGroup{
		GroupID: 910, SourceJobID: 911, CollectionID: 10, PartitionID: 100, VChannel: "ch",
		Source: model.SegmentChangeSourceClustering, SupersededSegmentIDs: []int64{2002}, NewSegmentIDs: []int64{1101},
		Cluster: &model.ClusterChangeState{
			Attempt:           1,
			ExpectedSnapshot:  current,
			CandidateSnapshot: candidate,
			PublishedSnapshot: candidate,
			AwaitingOutputs:   true,
		},
	}
	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	require.NoError(t, err)
	g, _, err = m.StageAdmittedChange(ctx, g, true)
	require.NoError(t, err)
	writeClusterTestCandidate(t, m, g)
	return g, l1
}

func TestGlobalClusterPublicationFinalizesAfterStagedSort(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableCompaction, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "true")
	for _, survivors := range []bool{false, true} {
		t.Run(map[bool]string{false: "all new L1 rows deleted", true: "new L1 rows survive"}[survivors], func(t *testing.T) {
			ctx := t.Context()
			m, trained := seedClusterPublication(t)
			require.NoError(t, m.PublishGroup(ctx, trained, meta.NewMockAllocator(t)))
			current := trained.Cluster.PublishedSnapshot
			g, l1 := reserveShuffleFromL1(t, m, current)
			candidate := g.Cluster.CandidateSnapshot
			cli := m.ChunkManager
			prefix := metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt)
			driftPartial := metautil.BuildClusterDriftPartialPath(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt)
			require.NoError(t, cli.Write(ctx, driftPartial, []byte{1}))
			collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: cli}}
			collector.RecycleClusterAttempts(ctx, nil)
			_, err := cli.Read(ctx, driftPartial)
			require.NoError(t, err)
			private := proto.Clone(l1).(*datapb.SegmentInfo)
			private.ID, private.Level, private.IsSorted = 1101, datapb.SegmentLevel_L2, false
			private.ClusterFieldId, private.ClusterGroupId = 2, 1
			staged, err := m.MaterializeClusterAttempt(ctx, g, []*meta.SegmentInfo{meta.NewSegmentInfo(private)})
			require.NoError(t, err)
			_, err = m.FinalizeClusterAttempt(ctx, staged, candidate)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			sortTask := &datapb.CompactionTask{PlanID: 912, CollectionID: 10, PartitionID: 100, Channel: "ch", Type: datapb.CompactionType_SortCompaction,
				Schema: readinessVectorSchema(), PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 1102, End: 1103}, InputSegments: []int64{1101}}
			require.True(t, m.GroupSortCandidates(10)[1101])
			// A cancelled child reserves its destination before a worker can upload.
			abandoned := proto.Clone(sortTask).(*datapb.CompactionTask)
			abandoned.PlanID = 913
			abandoned.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 1103, End: 1104}
			require.True(t, m.ReserveGroupSort(abandoned))
			require.True(t, m.ClusterOutputReserved(1103))
			reloaded := reloadSegmentChangeMeta(t, m)
			reloaded.AddCollection(m.GetCollection(10))
			reloaded.DataViewManager, reloaded.ChunkManager = m.DataViewManager, m.ChunkManager
			m = reloaded
			require.True(t, m.ClusterOutputReserved(1103))
			overlap := proto.Clone(sortTask).(*datapb.CompactionTask)
			overlap.PreAllocatedSegmentIDs = abandoned.PreAllocatedSegmentIDs
			require.False(t, m.ReserveGroupSort(overlap))
			require.True(t, m.ReserveGroupSort(sortTask))
			require.True(t, m.ClusterOutputReserved(1102))
			require.True(t, meta.PendingClusterSort(m.GetSegmentChangeGroup(ctx, 10, 910), sortTask))
			m.ReleaseClusterSortClaim(abandoned)
			require.True(t, m.IsSegmentCompacting(1101), "old cleanup must not release the registered retry")

			wrongOwner := proto.Clone(sortTask).(*datapb.CompactionTask)
			wrongOwner.ClusterOwnerPlanId++
			require.False(t, meta.PendingClusterSort(m.GetSegmentChangeGroup(ctx, 10, 910), wrongOwner))
			parent := &datapb.CompactionTask{
				Type: datapb.CompactionType_ClusteringCompaction, AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly,
				PlanID: 911, CollectionID: 10, PartitionID: 100, Channel: "ch", InputSegments: []int64{2002},
				ClusteringKeyField: readinessVectorSchema().Fields[1], ClusterAttempt: 1, ExpectedSnapshot: current,
			}
			found, err := m.GetCompactionChangeGroup(parent)
			require.NoError(t, err)
			require.Equal(t, int64(910), found.GroupID)

			_, err = m.CompleteCompactionMutation(ctx, abandoned, &datapb.CompactionPlanResult{PlanID: 913, Segments: []*datapb.CompactionSegment{{SegmentID: 1103, IsSorted: true}}})
			require.ErrorIs(t, err, merr.ErrDataIntegrity)

			result := &datapb.CompactionSegment{SegmentID: 1102, IsSorted: true}
			chosen := current
			if survivors {
				chosen = candidate
				result.NumOfRows, result.InsertLogs = 5, l1.Binlogs
				result.ClusterFieldId = 2
				result.ClusterGroupId = 1
				result.ClusterSnapshotVersion = chosen.GetVersion()
				result.ClusterStatsLogs = []*datapb.FieldBinlog{{
					FieldID: 2,
					Binlogs: []*datapb.Binlog{{
						LogID:      62,
						EntriesNum: 5,
						LogPath:    metautil.BuildClusterStatsLogPath(m.ChunkManager.RootPath(), 10, 100, 1102, 2, 62),
					}},
				}}
			}
			_, err = m.CompleteCompactionMutation(ctx, sortTask, &datapb.CompactionPlanResult{PlanID: 912, Segments: []*datapb.CompactionSegment{result}})
			require.NoError(t, err)
			_, err = m.FinalizeClusterAttempt(ctx, staged, chosen)
			require.ErrorIs(t, err, merr.ErrDataIntegrity, "pre-sort observation is stale")
			afterSort := m.GetSegmentChangeGroup(ctx, 10, 910)
			require.Equal(t, []int64{1102}, afterSort.NewSegmentIDs)
			require.False(t, afterSort.Cluster.Finalized)
			(&segmentChangeInspector{mt: m}).evaluateStaged(ctx, afterSort)
			require.Equal(t, model.SegmentChangeStateStaged, m.GetSegmentChangeGroup(ctx, 10, 910).State)
			ready := afterSort.Clone()
			ready.State = model.SegmentChangeStateReady
			require.ErrorIs(t, m.UpdateSegmentChangeGroup(ctx, ready), merr.ErrDataIntegrity)
			final, err := m.FinalizeClusterAttempt(ctx, afterSort, chosen)
			require.NoError(t, err)
			_, err = m.FinalizeClusterAttempt(ctx, afterSort, chosen)
			require.NoError(t, err)
			_, err = m.FinalizeClusterAttempt(ctx, afterSort, map[bool]*clusteringpb.ClusterSnapshotRef{false: candidate, true: current}[survivors])
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			final.State = model.SegmentChangeStateReady
			require.NoError(t, m.UpdateSegmentChangeGroup(ctx, final))
			require.NoError(t, m.PublishGroup(ctx, final, meta.NewMockAllocator(t)))
			pin, err := m.DataViewManager.Latest(ctx, 10)
			require.NoError(t, err)
			defer pin.Deref()
			part := dataview.ClusterPartition(pin.DataView(), current.Scope)
			require.True(t, proto.Equal(chosen, part.GetClusterStats()[0]))
			require.Contains(t, part.GetSegmentIds(), int64(1001))
			require.NotContains(t, part.GetSegmentIds(), int64(2002))
			require.Equal(t, survivors, slices.Contains(part.GetSegmentIds(), int64(1102)))
			collector.Meta = reloadSegmentChangeMeta(t, m)
			collector.RecycleClusterAttempts(ctx, nil)
			exists, err := cli.Exist(ctx, driftPartial)
			require.NoError(t, err)
			require.Equal(t, survivors, exists)
			exists, err = cli.Exist(ctx, prefix+"head")
			require.NoError(t, err)
			require.Equal(t, survivors, exists)
			_, err = cli.Read(ctx, chosen.GetPath())
			require.NoError(t, err)

		})
	}
}

// Stop at the catalog record that marks the full private result materialized.
// The other modes exercise loss of the intent acknowledgement and a binlog chunk.
type clusterMaterializeCrash struct {
	*segmentChangeCrashKV
	cancel  context.CancelFunc
	window  string
	tripped bool
}

func (s *clusterMaterializeCrash) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
	if value := saves[metastore.SegmentGroupType.Root+"/10/1"]; value != "" {
		g, err := model.UnmarshalSegmentChangeGroup([]byte(value))
		if err != nil {
			return err
		}
		awaiting := g.HasCluster() && g.Cluster.AwaitingOutputs
		if s.window == "final group" && !awaiting || s.window == "intent acknowledgement" && awaiting {
			if s.window == "intent acknowledgement" {
				if err := s.MetaKv.MultiSaveAndRemove(ctx, saves, removes, guards...); err != nil {
					return err
				}
			}
			s.tripped = true
			s.cancel()
			return context.Canceled
		}
	}
	return s.MetaKv.MultiSaveAndRemove(ctx, saves, removes, guards...)
}

func (s *clusterMaterializeCrash) MultiSave(ctx context.Context, values map[string]string) error {
	if s.window == "segment chunk" && s.chunk == 1 {
		s.tripped = true
		s.cancel()
		return context.Canceled
	}
	return s.segmentChangeCrashKV.MultiSave(ctx, values)
}

func TestGlobalClusterPublicationMaterializationRecovery(t *testing.T) {
	for _, window := range []string{"final group", "segment chunk", "intent acknowledgement"} {
		t.Run(window, func(t *testing.T) {
			ctx := t.Context()
			m, reserved := reserveClusterTraining(t, []int64{1001, 1002})
			a, b := clusterTestOutput(t, m, 2001, 1001, 2), clusterTestOutput(t, m, 2001, 1002, 3)
			catalog := m.Catalog.(*kvcatalog.Catalog)
			original := catalog.MetaKv
			writeCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			crash := &clusterMaterializeCrash{segmentChangeCrashKV: &segmentChangeCrashKV{MetaKv: original}, cancel: cancel, window: window}
			catalog.MetaKv = crash
			_, err := m.MaterializeClusterAttempt(writeCtx, reserved, []*meta.SegmentInfo{a, b})
			require.Error(t, err)
			require.True(t, crash.tripped)
			catalog.MetaKv = original
			require.NoError(t, m.UpdateSegmentChangeGroup(ctx, reserved))
			// Even a process that missed the successful intent acknowledgement
			// cannot overwrite the first result before it restarts.
			_, err = m.MaterializeClusterAttempt(ctx, reserved, []*meta.SegmentInfo{a})
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			recovered := reloadSegmentChangeMeta(t, m)
			recovered.ChunkManager = m.ChunkManager
			recovered.AddCollection(m.GetCollection(10))
			if window == "final group" {
				require.NotNil(t, recovered.GetSegment(ctx, 1001))
				require.NotNil(t, recovered.GetSegment(ctx, 1002))
			}
			require.NoError(t, recovered.ReconcileSegmentChangeGroups(ctx, nil, liveSegmentChangeCollection))
			manager, err := dataview.RecoverManager(ctx, catalog, liveSegmentChangeCollection, recovered.LoadableProjection,
				[]int64{10}, map[int64][]string{10: {"ch"}}, dataview.WithClusterScopeValidator(recovered.ClusterScopeLive))
			require.NoError(t, err)
			require.NoError(t, recovered.ReconcileSegmentChangeDataViews(ctx, manager))
			recovered.DataViewManager = manager
			changed := b.Clone()
			changed.IsSorted = false
			for _, partial := range [][]*meta.SegmentInfo{{a}, nil, {a, changed}} {
				_, err = recovered.MaterializeClusterAttempt(ctx, reserved, partial)
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.True(t, recovered.GetSegmentChangeGroup(ctx, 10, 1).Cluster.AwaitingOutputs)
				require.True(t, recovered.ClusterOutputReserved(1001))
				require.True(t, recovered.ClusterOutputReserved(1002))
			}
			active, err := recovered.MaterializeClusterAttempt(ctx, reserved, []*meta.SegmentInfo{b, a})
			require.NoError(t, err)
			_, err = recovered.MaterializeClusterAttempt(ctx, reserved, []*meta.SegmentInfo{a, changed})
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			final, err := recovered.FinalizeClusterAttempt(ctx, active, reserved.Cluster.CandidateSnapshot)
			require.NoError(t, err)
			final.State = model.SegmentChangeStateReady
			require.NoError(t, recovered.UpdateSegmentChangeGroup(ctx, final))
			require.NoError(t, recovered.PublishGroup(ctx, final, meta.NewMockAllocator(t)))
			pin, err := recovered.DataViewManager.Latest(ctx, 10)
			require.NoError(t, err)
			defer pin.Deref()
			part := dataview.ClusterPartition(pin.DataView(), reserved.Cluster.CandidateSnapshot.Scope)
			require.ElementsMatch(t, []int64{1001, 1002}, part.GetSegmentIds())
		})
	}
}

// An old visible L2 still references the R0 stable IDs and group mapping.
// Only a compatible descriptor may replace its head while the L1 is rewritten.
func TestGlobalClusterPublicationSuccessor(t *testing.T) {
	ctx := t.Context()
	m, trained := seedClusterPublication(t)
	require.NoError(t, m.PublishGroup(ctx, trained, meta.NewMockAllocator(t)))
	old := trained.Cluster.PublishedSnapshot
	g, l1 := reserveShuffleFromL1(t, m, old)
	staged, err := m.MaterializeClusterAttempt(ctx, g, []*meta.SegmentInfo{clusterTestOutput(t, m, l1.ID, 1101, 5)})
	require.NoError(t, err)
	final, err := m.FinalizeClusterAttempt(ctx, staged, g.Cluster.CandidateSnapshot)
	require.NoError(t, err)
	final.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, final))
	candidate := g.Cluster.CandidateSnapshot
	oldBytes, err := m.ChunkManager.Read(ctx, old.Path)
	require.NoError(t, err)
	candidateBytes, err := m.ChunkManager.Read(ctx, candidate.Path)
	require.NoError(t, err)
	assertPrivate := func() {
		t.Helper()
		require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, g.GroupID).State)
		require.True(t, m.GetSegment(ctx, 1101).GetIsInvisible())
		pin, err := m.DataViewManager.Latest(ctx, 10)
		require.NoError(t, err)
		defer pin.Deref()
		part := dataview.ClusterPartition(pin.DataView(), old.Scope)
		require.ElementsMatch(t, []int64{1001, 2002}, part.SegmentIds)
		require.True(t, proto.Equal(old, part.GetClusterStats()[0]))
	}
	for _, mutate := range []func(*clusteringpb.ClusterStatsSnapshot){
		func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterIds[0]++ },
		func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterGroupIds[0]++ },
		func(s *clusteringpb.ClusterStatsSnapshot) { s.MetricType = "COSINE" },
	} {
		desc := &clusteringpb.ClusterStatsSnapshot{}
		require.NoError(t, proto.Unmarshal(candidateBytes, desc))
		mutate(desc)
		require.NoError(t, clusterutil.ValidateSnapshot(desc))
		bytes, err := proto.Marshal(desc)
		require.NoError(t, err)
		require.NoError(t, m.ChunkManager.Write(ctx, candidate.Path, bytes))
		require.ErrorIs(t, m.PublishGroup(ctx, final, meta.NewMockAllocator(t)), merr.ErrDataIntegrity)
		assertPrivate()
	}
	require.NoError(t, m.ChunkManager.Write(ctx, candidate.Path, candidateBytes))
	require.NoError(t, m.ChunkManager.Remove(ctx, old.Path))
	require.Error(t, m.PublishGroup(ctx, final, meta.NewMockAllocator(t)))
	assertPrivate()
	require.NoError(t, m.ChunkManager.Write(ctx, old.Path, oldBytes))
	for _, mutate := range []func(*meta.SegmentInfo){
		func(seg *meta.SegmentInfo) { seg.ClusterGroupId = 999 },
		func(seg *meta.SegmentInfo) {
			seg.ClusterFieldId++
		},
		func(seg *meta.SegmentInfo) {
			base := m.ChunkManager.RootPath() + "/insert_log/10/100/1102"
			seg.StorageVersion = storage.StorageV3
			seg.ManifestPath = packed.MarshalManifestPath(base, 1)
			seg.ClusterStatsLogs = nil
		},
		func(seg *meta.SegmentInfo) {
			base := m.ChunkManager.RootPath() + "/insert_log/10/100/1101"
			seg.StorageVersion = storage.StorageV3
			seg.ManifestPath = packed.MarshalManifestPath(base, 1)
		},
	} {
		err := m.PublishGroup(ctx, final, meta.NewMockAllocator(t), func(pack *meta.UpdateSegmentPack) bool {
			seg := pack.Get(1101)
			if seg == nil {
				return false
			}
			mutate(seg)
			return true
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		assertPrivate()
	}

	require.NoError(t, m.PublishGroup(ctx, final, meta.NewMockAllocator(t)))
	pin, err := m.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	defer pin.Deref()
	part := dataview.ClusterPartition(pin.DataView(), old.Scope)
	require.ElementsMatch(t, []int64{1001, 1101}, part.SegmentIds)
	require.True(t, proto.Equal(candidate, part.GetClusterStats()[0]))
}

type failFirstClusterRemoval struct {
	storage.ChunkManager
	failures int
}

func (s *failFirstClusterRemoval) RemoveWithPrefix(ctx context.Context, key string) error {
	if s.failures == 0 {
		s.failures++
		return merr.ErrServiceUnavailable
	}
	return s.ChunkManager.RemoveWithPrefix(ctx, key)
}

func TestGlobalClusterPublicationDropBeforePrefixGC(t *testing.T) {
	t.Run("published head survives collection retirement", func(t *testing.T) {
		ctx := t.Context()
		m, g := seedClusterPublication(t)
		require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		cli := m.ChunkManager
		prefix := metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt)
		m = reloadSegmentChangeMeta(t, m)
		require.NoError(t, m.ReconcileSegmentChangeGroups(ctx, nil, func(context.Context, int64) (bool, error) { return false, nil }))
		m = reloadSegmentChangeMeta(t, m)
		collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: cli}}
		collector.RecycleClusterAttempts(ctx, nil)
		_, err := cli.Read(ctx, prefix+"head")
		require.NoError(t, err)
		_, err = cli.Read(ctx, g.Cluster.CandidateSnapshot.Path)
		require.NoError(t, err)
	})
	for _, startup := range []bool{false, true} {
		t.Run(fmt.Sprintf("startup=%t", startup), func(t *testing.T) {
			ctx := t.Context()
			m, g := reserveClusterTraining(t, []int64{1001})
			cli := m.ChunkManager
			prefix := metautil.ClusterAttemptPrefix(cli.RootPath(), g.SourceJobID, g.Cluster.Attempt)
			if !startup {
				require.NoError(t, m.AbortProducerChange(ctx, g, "cancel upload"))
				require.NoError(t, m.DropSegment(ctx, 2001))
				m.DropCollection(10)
				vch := "by-dev-rootcoord-dml_0_10v0"
				require.NoError(t, m.Catalog.SaveChannelCheckpoint(ctx, vch, &msgpb.MsgPosition{ChannelName: vch, Timestamp: 1, MsgID: []byte{1}}))
				collector := gc.NewGarbageCollector(m, nil, gc.GcOption{Cli: cli})
				defer collector.Close()
				collector.RecycleChannelCPMeta(ctx, nil)
				checkpoints, err := m.Catalog.ListChannelCheckpoint(ctx)
				require.NoError(t, err)
				require.NotContains(t, checkpoints, vch)
			}
			m = reloadSegmentChangeMeta(t, m)
			live := func(context.Context, int64) (bool, error) { return false, nil }
			require.NoError(t, m.ReconcileSegmentChangeGroups(ctx, nil, live))
			fence := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID)
			require.True(t, fence.ClusterDropped())
			require.Equal(t, model.SegmentChangeStateAborted, fence.State)
			require.Empty(t, fence.NewSegmentIDs)
			fault := &failFirstClusterRemoval{ChunkManager: cli}
			collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: fault}}
			collector.RecycleClusterAttempts(ctx, nil)
			require.Equal(t, 1, fault.failures)
			_, err := cli.Read(ctx, prefix+"head")
			require.NoError(t, err)
			m = reloadSegmentChangeMeta(t, m)
			require.NoError(t, m.ReconcileSegmentChangeGroups(ctx, nil, live))
			collector.Meta = m
			collector.RecycleClusterAttempts(ctx, nil)
			exists, err := cli.Exist(ctx, prefix+"head")
			require.NoError(t, err)
			require.False(t, exists)
			late := prefix + "late"
			require.NoError(t, cli.Write(ctx, late, []byte{1}))
			collector.RecycleClusterAttempts(ctx, nil)
			exists, err = cli.Exist(ctx, late)
			require.NoError(t, err)
			require.False(t, exists)
		})
	}
}

// Simulate losing the response after one dropped-collection group update is durable.
type clusterDropAfterWrite struct {
	kv.MetaKv
	cancel  context.CancelFunc
	written []string
	after   int
}

func (s *clusterDropAfterWrite) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
	if err := s.MetaKv.MultiSaveAndRemove(ctx, saves, removes, guards...); err != nil {
		return err
	}
	for k := range saves {
		s.written = append(s.written, k)
	}
	s.written = append(s.written, removes...)
	if len(s.written) == s.after {
		s.cancel()
		return context.Canceled
	}
	return nil
}

func TestGlobalClusterPublicationDropMixedSubgroups(t *testing.T) {
	for after := 1; after <= 3; after++ {
		t.Run(fmt.Sprintf("after_%d_writes", after), func(t *testing.T) {
			ctx := t.Context()
			m, cluster := reserveClusterTraining(t, []int64{1001})
			// Give the predecessor the smaller ID. Sorting by group ID alone
			// would leave a dangling predecessor after a partial cleanup.
			parent := &model.SegmentChangeGroup{GroupID: 41, CollectionID: 10, PartitionID: 100, VChannel: "ch", SourceJobID: 900, Source: model.SegmentChangeSourceImportJob, State: model.SegmentChangeStateStaged}
			child := parent.Clone()
			child.GroupID, child.PreviousGroupID, child.SubgroupOrdinal = 42, 41, 1
			require.NoError(t, m.AddSegmentChangeGroup(ctx, parent))
			require.NoError(t, m.AddSegmentChangeGroup(ctx, child))
			catalog := m.Catalog.(*kvcatalog.Catalog)
			original := catalog.MetaKv
			writeCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			store := &clusterDropAfterWrite{MetaKv: original, cancel: cancel, after: after}
			catalog.MetaKv = store
			require.ErrorIs(t, m.DropSegmentChangeGroupsOfCollection(writeCtx, 10), context.Canceled)
			catalog.MetaKv = original
			recovered := reloadSegmentChangeMeta(t, m)
			order := []string{metastore.SegmentGroupType.Root + "/10/42", metastore.SegmentGroupType.Root + "/10/1", metastore.SegmentGroupType.Root + "/10/41"}
			require.Equal(t, order[:after], store.written)
			require.NoError(t, recovered.ReconcileSegmentChangeGroups(ctx, nil, func(context.Context, int64) (bool, error) { return false, nil }))
			recovered = reloadSegmentChangeMeta(t, recovered)
			require.Nil(t, recovered.GetSegmentChangeGroup(ctx, 10, parent.GroupID))
			require.Nil(t, recovered.GetSegmentChangeGroup(ctx, 10, child.GroupID))
			fence := recovered.GetSegmentChangeGroup(ctx, 10, cluster.GroupID)
			require.NotNil(t, fence)
			require.True(t, fence.ClusterDropped())
		})
	}
}

func TestGlobalClusterPublicationBadCandidateReleasesClaim(t *testing.T) {
	ctx := t.Context()
	m, g := seedClusterPublication(t)
	ref := g.Cluster.PublishedSnapshot
	raw, err := m.ChunkManager.Read(ctx, ref.Path)
	require.NoError(t, err)
	s := &clusteringpb.ClusterStatsSnapshot{}
	require.NoError(t, proto.Unmarshal(raw, s))
	s.Version++
	raw, err = proto.Marshal(s)
	require.NoError(t, err)
	require.NoError(t, m.ChunkManager.Write(ctx, ref.Path, raw))
	require.ErrorIs(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)), merr.ErrDataIntegrity)
	(&segmentChangeInspector{mt: m, alloc: meta.NewMockAllocator(t)}).tryPublish(ctx, g)
	require.Equal(t, model.SegmentChangeStateFailed, m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID).State)
	require.False(t, m.ClusterOutputReserved(g.NewSegmentIDs[0]))
}

func TestGlobalClusterPublicationEmptyR0RetiresSupersededWithoutSnapshot(t *testing.T) {
	ctx := t.Context()
	m, g := reserveClusterTraining(t, []int64{1001})
	// All rows in parent 2001 expired during R0 compaction -> 0 output segments, chosen=nil.
	g, err := m.MaterializeClusterAttempt(ctx, g, nil)
	require.NoError(t, err)
	g, err = m.FinalizeClusterAttempt(ctx, g, nil)
	require.NoError(t, err)
	require.Nil(t, g.Cluster.PublishedSnapshot)
	g.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
	require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))

	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 2001).GetState())
	view, err := m.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	defer view.Deref()
	part := dataview.ClusterPartition(view.DataView(), g.Cluster.Scope())
	require.NotNil(t, part)
	require.Empty(t, part.GetSegmentIds())
	require.Empty(t, part.GetClusterStats())
}

type versionAwareLowScore struct {
	tracker *compaction.ClusterScoreTracker
}

func (v versionAwareLowScore) SegmentScore(ctx context.Context, seg *meta.SegmentInfo, ref *clusteringpb.ClusterSnapshotRef, md *clusteringpb.ClusterStatsSnapshot, sampleRatio float64) (float64, bool) {
	if score, ok := v.tracker.SegmentScore(ctx, seg, ref, md, sampleRatio); ok {
		return score, true
	}
	return .1, true
}

func TestGlobalPureRepairSuppressionSurvivesRestart(t *testing.T) {
	ctx := t.Context()
	m, training := seedClusterPublication(t)
	require.NoError(t, m.PublishGroup(ctx, training, meta.NewMockAllocator(t)))
	current := training.Cluster.PublishedSnapshot
	// Simulate an older L2 segment assigned under snapshot version 1 (< current.Version=3).
	require.NoError(t, m.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
		pack.Get(1001).ClusterSnapshotVersion = 1
		return true
	}))

	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.ClusteringCompactionEnable, "true")
	setSegmentChangeTestParam(t, &Params.CommonCfg.EnableVectorClusteringKey, "true")
	coll := m.GetCollection(10)
	coll.Schema = proto.Clone(coll.Schema).(*schemapb.CollectionSchema)
	coll.Schema.Fields[1].IsClusteringKey = true
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(10)).Return(coll, nil)
	alloc := meta.NewMockAllocator(t)

	pol := policy.NewClusteringCompactionPolicy(m, ctask.NewTestCompactionTaskMeta(t), nil, alloc, handler)
	idx, err := index.NewIndexMeta(ctx, m.Catalog, nil)
	require.NoError(t, err)
	lowScore := versionAwareLowScore{tracker: compaction.NewClusterScoreTracker(nil, m, nil, nil)}
	pol.SetGlobalIndexCatalogs(idx, lowScore)
	t.Run("an admitted producer suppresses planning before publication", func(t *testing.T) {
		p := &datapb.CompactionTask{PlanID: 919, PartitionID: 100, Channel: "ch", Type: datapb.CompactionType_ClusteringCompaction, AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly}
		require.True(t, pol.CompactionTaskMeta.AdmitClusterProducer(p, false))
		defer pol.CompactionTaskMeta.ReleaseClusterProducer(p)
		plans, _, err := pol.TriggerOneCollection(ctx, 10, true)
		require.NoError(t, err)
		require.Empty(t, plans)
	})
	plans, _, err := pol.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Len(t, plans, 1)

	candidate := proto.Clone(current).(*clusteringpb.ClusterSnapshotRef)
	candidate.Version = 4
	candidate.Path = metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 4)
	g := &model.SegmentChangeGroup{
		GroupID: 920, SourceJobID: 921, CollectionID: 10, PartitionID: 100, VChannel: "ch",
		Source: model.SegmentChangeSourceClustering, SupersededSegmentIDs: []int64{1001}, NewSegmentIDs: []int64{1200},
		Cluster: &model.ClusterChangeState{
			Attempt:           1,
			ExpectedSnapshot:  current,
			CandidateSnapshot: candidate,
			PublishedSnapshot: candidate,
			AwaitingOutputs:   true,
		},
	}
	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	require.NoError(t, err)
	g, _, err = m.StageAdmittedChange(ctx, g, true)
	require.NoError(t, err)
	// Pure repair assigns segment 1200 against current (ClusterSnapshotVersion = 3).
	private := clusterTestOutput(t, m, 1001, 1200, 5)
	g, err = m.MaterializeClusterAttempt(ctx, g, []*meta.SegmentInfo{private})
	require.NoError(t, err)
	g, err = m.FinalizeClusterAttempt(ctx, g, current)
	require.NoError(t, err)
	g.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
	require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))

	collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: m.ChunkManager}}
	collector.RecycleClusterAttempts(ctx, nil)
	require.Nil(t, m.GetSegmentChangeGroup(ctx, 10, g.GroupID), "pure repair needs no persistent suppression receipt once ClusterSnapshotVersion is stamped")
	plans, _, err = pol.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Empty(t, plans)

	loaded := reloadSegmentChangeMeta(t, m)
	loaded.AddCollection(coll)
	loaded.DataViewManager, loaded.ChunkManager = m.DataViewManager, m.ChunkManager
	polLoaded := policy.NewClusteringCompactionPolicy(loaded, ctask.NewTestCompactionTaskMeta(t), nil, alloc, handler)
	polLoaded.SetGlobalIndexCatalogs(idx, versionAwareLowScore{tracker: compaction.NewClusterScoreTracker(nil, loaded, nil, nil)})
	plans, _, err = polLoaded.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Empty(t, plans, "repaired ClusterSnapshotVersion suppresses re-repair across coordinator restart")

	// A stale segment (ClusterSnapshotVersion=1) joining the group lowers weighted score and re-enables repair.
	extra := clusterTestOutput(t, loaded, 1200, 1250, 20)
	extra.IsInvisible = false
	extra.ClusterSnapshotVersion = 1
	require.NoError(t, loaded.AddSegment(ctx, extra))
	_, err = loaded.DataViewManager.RecomputeNow(ctx, 10, loaded.LoadableProjection)
	require.NoError(t, err)
	plans, _, err = polLoaded.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Len(t, plans, 1)
}

func TestClusterMaintenancePolicyAndSharedGC(t *testing.T) {
	ctx := t.Context()
	m, training := seedClusterPublication(t)
	require.NoError(t, m.PublishGroup(ctx, training, meta.NewMockAllocator(t)))
	initialRef := training.Cluster.PublishedSnapshot
	topoVer := clusterutil.EffectiveRefTopologyVersion(initialRef)
	initialPrefix := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), training.SourceJobID, training.Cluster.Attempt)

	// Publish two concurrent DeltaAppend MCDP files (d1 and d2) under topology_version=topoVer.
	d1Path := metautil.BuildClusterDeltaPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 701, 1)
	d2Path := metautil.BuildClusterDeltaPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 702, 1)
	require.NoError(t, m.ChunkManager.Write(ctx, d1Path, []byte("delta-1")))
	require.NoError(t, m.ChunkManager.Write(ctx, d2Path, []byte("delta-2")))
	d1 := &clusteringpb.ClusterDeltaRef{
		Scope: initialRef.Scope, DeltaId: 701, TopologyVersion: topoVer,
		Path: d1Path, FileSize: 7, PositiveRows: 5, CreateTs: time.Now().Unix(),
	}
	d2 := &clusteringpb.ClusterDeltaRef{
		Scope: initialRef.Scope, DeltaId: 702, TopologyVersion: topoVer,
		Path: d2Path, FileSize: 7, NegativeRows: 2, CreateTs: time.Now().Unix(),
	}
	for _, spec := range []struct {
		planID int64
		delta  *clusteringpb.ClusterDeltaRef
	}{{701, d1}, {702, d2}} {
		ev := dataview.ChangeGroupDataViewEvent{
			CollectionID:           10,
			ClusterPlanID:          spec.planID,
			ClusterTopologyVersion: topoVer,
			ProducedClusterDelta:   spec.delta,
		}
		_, commit, abort, err := m.DataViewManager.PublishChange(ctx, ev)
		require.NoError(t, err)
		commit()
		_ = abort
	}

	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.ClusteringCompactionEnable, "true")
	setSegmentChangeTestParam(t, &Params.CommonCfg.EnableVectorClusteringKey, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.GlobalIndexMaintenanceMaxDeltas, "2")
	coll := m.GetCollection(10)
	coll.Schema = proto.Clone(coll.Schema).(*schemapb.CollectionSchema)
	coll.Schema.Fields[1].IsClusteringKey = true
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(10)).Return(coll, nil).Maybe()
	alloc := meta.NewMockAllocator(t)

	maintPol := policy.NewClusterMaintenancePolicy(m, ctask.NewTestCompactionTaskMeta(t), alloc, handler)
	views, _, err := maintPol.TriggerOneCollection(ctx, 10, false)
	require.NoError(t, err)
	require.Len(t, views, 1)
	mv := views[0].(*policy.ClusterMaintenanceView)
	require.Len(t, mv.Deltas, 2)
	require.Equal(t, int64(701), mv.Deltas[0].GetDeltaId())
	require.Equal(t, int64(702), mv.Deltas[1].GetDeltaId())

	// Execute a zero-segment ClusterMaintenanceCompaction consuming ONLY d1 (simulating d2 arriving concurrently)
	// and publishing a partial-update snapshot v800 that reuses v3's centroids + head index with new cluster_counts.
	maintPlanID := int64(800)
	maintPrefix := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), maintPlanID, 1)
	newCountsPath := maintPrefix + "cluster_counts"
	countsRaw, err := clusterutil.MarshalClusterCounts([]int64{10})
	require.NoError(t, err)
	require.NoError(t, m.ChunkManager.Write(ctx, newCountsPath, countsRaw))
	maintRef := &clusteringpb.ClusterSnapshotRef{
		Scope:           proto.Clone(initialRef.Scope).(*clusteringpb.ClusterScope),
		Version:         maintPlanID,
		TopologyVersion: topoVer,
		Path:            metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, maintPlanID),
	}
	baseRaw, err := m.ChunkManager.Read(ctx, initialRef.GetPath())
	require.NoError(t, err)
	baseSnap, err := clusterutil.UnmarshalSnapshot(baseRaw)
	require.NoError(t, err)
	nextMD := proto.Clone(baseSnap.Metadata()).(*clusteringpb.ClusterStatsSnapshot)
	nextMD.Version = maintPlanID
	nextMD.TopologyVersion = topoVer
	nextMD.CentroidsVersion = clusterutil.EffectiveCentroidsVersion(baseSnap.Metadata())
	nextMD.ClusterCountFile = newCountsPath
	nextSnap, err := clusterutil.NewSnapshot(nextMD)
	require.NoError(t, err)
	nextBytes, err := nextSnap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, m.ChunkManager.Write(ctx, maintRef.GetPath(), nextBytes))

	maintGroup := &model.SegmentChangeGroup{
		GroupID:      maintPlanID,
		SourceJobID:  maintPlanID,
		Source:       model.SegmentChangeSourceClusterMaintenance,
		CollectionID: 10,
		PartitionID:  100,
		VChannel:     "ch",
		Cluster: &model.ClusterChangeState{
			Kind:               model.ClusterChangeKindMaintenance,
			Attempt:            1,
			TopologyVersion:    topoVer,
			ExpectedSnapshot:   proto.Clone(initialRef).(*clusteringpb.ClusterSnapshotRef),
			CandidateSnapshot:  maintRef,
			PublishedSnapshot:  maintRef,
			ConsumedDeltaIDs:   []int64{701},
			ConsumedDeltaPaths: []string{d1Path},
			AwaitingOutputs:    true,
		},
	}
	maintGroup.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, maintGroup)
	require.NoError(t, err)
	staged, _, err := m.StageAdmittedChange(ctx, maintGroup, true)
	require.NoError(t, err)
	finalized, err := m.FinalizeClusterAttempt(ctx, staged, maintRef)
	require.NoError(t, err)
	ready := finalized.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = time.Now().Unix()
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))
	require.NoError(t, m.PublishGroup(ctx, ready, alloc))

	// Verify DataView advanced to maintRef and still preserves concurrent delta d2!
	pin, err := m.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	part := dataview.ClusterPartition(pin.DataView(), initialRef.Scope)
	require.Len(t, part.GetClusterStats(), 1)
	require.Equal(t, maintPlanID, part.GetClusterStats()[0].GetVersion())
	require.Len(t, part.GetClusterDeltas(), 1)
	require.Equal(t, int64(702), part.GetClusterDeltas()[0].GetDeltaId())
	pin.Deref()

	// GC retires initialRef's descriptor, superseded cluster_counts, AND consumed delta d1,
	// while protecting shared centroids & head AND unconsumed delta d2!
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 10, 1))
	collector := &gc.GarbageCollector{Meta: m, Option: gc.GcOption{Cli: m.ChunkManager}}
	collector.RecycleClusterAttempts(ctx, nil)
	exists, err := m.ChunkManager.Exist(ctx, initialRef.GetPath())
	require.NoError(t, err)
	require.False(t, exists, "retired snapshot descriptor is deleted")
	exists, err = m.ChunkManager.Exist(ctx, initialPrefix+"cluster_counts")
	require.NoError(t, err)
	require.False(t, exists, "superseded count file is deleted")
	exists, err = m.ChunkManager.Exist(ctx, d1Path)
	require.NoError(t, err)
	require.False(t, exists, "consumed delta file is deleted")
	exists, err = m.ChunkManager.Exist(ctx, initialPrefix+"centroids")
	require.NoError(t, err)
	require.True(t, exists, "shared centroids file remains protected")
	exists, err = m.ChunkManager.Exist(ctx, initialPrefix+"head")
	require.NoError(t, err)
	require.True(t, exists, "shared head index file remains protected")
	exists, err = m.ChunkManager.Exist(ctx, d2Path)
	require.NoError(t, err)
	require.True(t, exists, "unconsumed concurrent delta file remains protected")
}
