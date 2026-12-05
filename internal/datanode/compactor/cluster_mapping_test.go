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

package compactor

import (
	"context"
	"fmt"
	"io"
	"path"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSingleStageVectorShufflePreservesStatsThroughSortAndMix(t *testing.T) {
	for _, v := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		t.Run(fmt.Sprintf("V%d", v), func(t *testing.T) { testVectorShuffleThroughSortAndMix(t, v) })
	}
}

func testVectorShuffleThroughSortAndMix(t *testing.T, version int64) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	params := compaction.GenParams()
	params.StorageVersion = version
	params.StorageConfig = cfg
	params.SegmentMaxRows = 3
	fixture := &MultiSegmentWriterSuite{}
	schema := fixture.genSimpleSchema()
	field := schema.Fields[len(schema.Fields)-1]
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: field.FieldID, Channel: "ch"}

	attemptPrefix := metautil.ClusterAttemptPrefix(root, 19, 1)
	centroidsPayload := typeutil.Float32ArrayToBytes([]float32{
		0, 0, 0, 0,
		10, 0, 0, 0,
	})
	centroidsBlob, err := clusterutil.MarshalCentroidsMCCN(2, 4, field.DataType, "L2", centroidsPayload)
	require.NoError(t, err)
	centroidsPath := attemptPrefix + "centroids.bin"
	headPath := attemptPrefix + "head/fixture"
	countsPath := attemptPrefix + "cluster_counts.bin"
	countsBlob, err := clusterutil.MarshalClusterCounts([]int64{4, 0})
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, centroidsPath, centroidsBlob))
	require.NoError(t, cm.Write(ctx, headPath, []byte("head")))
	require.NoError(t, cm.Write(ctx, countsPath, countsBlob))

	snapshot := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   clusterutil.SnapshotFormatVersion,
		Scope:           scope,
		Version:         9,
		TopologyVersion: 9,
		DataType:        field.DataType,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               4,
				ClusterIds:        []int64{101, 202},
				ClusterGroupIds:   []int64{7, 7},
				CentroidsFile:     centroidsPath,
				CentroidsFileSize: int64(len(centroidsBlob)),
				HeadIndexFiles:    []string{headPath},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
				ClusterCountFile:  countsPath,
			},
		},
	}
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 9, TopologyVersion: 9, Path: metautil.BuildClusterStatsSnapshotPath(root, 1, 2, "ch", 102, 9)}
	descriptor, err := clusterutil.NewSnapshot(snapshot)
	require.NoError(t, err)
	blob, err := descriptor.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, ref.Path, blob))

	plan := &datapb.CompactionPlan{
		PlanID:                 22,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 schema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         3,
		CollectionTtl:          int64(2 * time.Hour),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 100, End: 200},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 1000, End: 3000},
		ClusterExpectedSnapshot: ref,
	}
	now := time.Now()
	// Seg 3 (L1): keys {5, 4(90m old -> survives Shuffle TTL=2h, expired in Sort TTL=1h), 3(3h -> expired), 2}
	// Seg 4 (L2): keys {8, 7(deleted), 6, 1}
	// Vectors are [pk, 0, 0, 0] -> closest to centroid 0 ([0,0,0,0]) if pk<=5 else centroid 1 ([10,0,0,0]).
	for i, keys := range [][]int64{{5, 4, 3, 2}, {8, 7, 6, 1}} {
		id := int64(i + 3)
		opts := []storage.RwOption{storage.WithVersion(version), storage.WithStorageConfig(cfg), storage.WithUploader(cm.MultiWrite)}
		level := datapb.SegmentLevel_L1
		if i == 1 {
			level = datapb.SegmentLevel_L2
			opts = append(opts, storage.WithClusterRows())
		}
		w, err := storage.NewBinlogRecordWriter(ctx, 1, 2, id, schema, allocator.NewLocalAllocator(100, 1000), 1<<20, 10, opts...)
		require.NoError(t, err)
		vals := make([]*storage.Value, 0, len(keys))
		for _, pk := range keys {
			value := fixture.genTestValue(pk)
			ts := now
			if pk == 3 {
				ts = now.Add(-3 * time.Hour)
			} else if pk == 4 {
				ts = now.Add(-90 * time.Minute)
			}
			row := value.Value.(map[int64]interface{})
			value.Timestamp = int64(tsoutil.ComposeTSByTime(ts))
			row[common.TimeStampField] = value.Timestamp
			row[102] = []float32{float32(pk), 0, 0, 0}
			vals = append(vals, value)
		}
		rec, err := storage.ValueSerializer(vals, schema)
		require.NoError(t, err)
		if i == 1 {
			rec, err = storage.WithRecordClusterData(rec, &storage.ClusterRecordData{FieldID: 102, GroupID: 7, Stats: storage.VectorClusterStats{ClusterIDs: []int64{101, 101, 101, 101}, Distances: []float32{0, 0, 0, 0}}})
			require.NoError(t, err)
		}
		require.NoError(t, w.Write(rec))
		rec.Release()
		require.NoError(t, w.Close())
		fields, _, _, manifest, _ := w.GetLogs()
		writtenStats := storage.GetWriterClusterStats(w)
		seg := &datapb.CompactionSegmentBinlogs{
			CollectionID:     1,
			PartitionID:      2,
			SegmentID:        id,
			InsertChannel:    "ch",
			StorageVersion:   version,
			FieldBinlogs:     storage.SortFieldBinlogs(fields),
			Manifest:         manifest,
			Level:            level,
			ClusterFieldId:   writtenStats.GetFieldID(),
			ClusterGroupId:   writtenStats.GetGroupID(),
			ClusterStatsLogs: writtenStats.GetStatsLogs(),
		}
		if i == 1 {
			seg.ClusterSnapshotVersion = 9
		}
		require.NoError(t, binlog.CompressFieldBinlogs(seg.FieldBinlogs))
		require.NoError(t, binlog.CompressFieldBinlogs(seg.ClusterStatsLogs))
		if i == 1 && version == storage.StorageV3 {
			seg.Deltalogs = writeFixtureDeltalog(t, &fixtureSpec{deletedPKs: map[any]uint64{int64(7): tsoutil.ComposeTSByTime(now.Add(time.Minute))}}, seg, cfg)
		} else if i == 1 {
			deleted, err := storage.NewDeleteCodec().Serialize(1, 2, id, storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(7)}, []uint64{tsoutil.ComposeTSByTime(now.Add(time.Minute))}))
			require.NoError(t, err)
			key := path.Join(root, "deletes", "7")
			require.NoError(t, cm.Write(ctx, key, deleted.Value))
			seg.Deltalogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: key}}}}
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, seg)
	}

	shuffler := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), plan, params)
	result, err := shuffler.Compact()
	require.NoError(t, err)
	require.Len(t, result.GetSegments(), 2)
	require.False(t, result.GetClusterSnapshotDecided())
	require.Nil(t, result.GetPublishedClusterSnapshot())

	wantCluster := func(pk int64) int64 {
		if pk <= 5 {
			return 101
		}
		return 202
	}

	seen := map[int64]bool{}
	var published []*datapb.CompactionSegmentBinlogs
	for i, mapped := range result.GetSegments() {
		require.EqualValues(t, 9, mapped.GetClusterSnapshotVersion())
		if mapped.GetManifest() == "" {
			require.NoError(t, binlog.CompressCompactionBinlogs([]*datapb.CompactionSegment{mapped}))
		}
		id := int64(i)
		sortSeg := &datapb.CompactionSegmentBinlogs{
			CollectionID:           1,
			PartitionID:            2,
			SegmentID:              mapped.SegmentID,
			StorageVersion:         version,
			Manifest:               mapped.Manifest,
			FieldBinlogs:           mapped.InsertLogs,
			ClusterFieldId:         mapped.GetClusterFieldId(),
			ClusterGroupId:         mapped.GetClusterGroupId(),
			ClusterStatsLogs:       mapped.GetClusterStatsLogs(),
			ClusterSnapshotVersion: mapped.GetClusterSnapshotVersion(),
		}
		require.NoError(t, binlog.DecompressCompactionBinlogsWithRootPath(root, []*datapb.CompactionSegmentBinlogs{sortSeg}))
		sortPlan := &datapb.CompactionPlan{
			PlanID:                 200 + id,
			Type:                   datapb.CompactionType_SortCompaction,
			Channel:                "ch",
			Schema:                 schema,
			TotalRows:              mapped.NumOfRows,
			CollectionTtl:          int64(time.Hour),
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 300 + id, End: 301 + id},
			PreAllocatedLogIDs:     &datapb.IDRange{Begin: 3100, End: 5000},
			SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{sortSeg},
		}
		sorter := NewSortCompactionTask(ctx, cm, sortPlan, params, []int64{100})
		sorted, err := sorter.Compact()
		require.NoError(t, err)
		require.Equal(t, datapb.CompactionTaskState_completed, sorted.State)
		s := sorted.Segments[0]
		require.EqualValues(t, 7, s.ClusterGroupId)
		require.EqualValues(t, 9, s.GetClusterSnapshotVersion())
		seg := &datapb.CompactionSegmentBinlogs{
			CollectionID:           1,
			PartitionID:            2,
			SegmentID:              s.SegmentID,
			StorageVersion:         version,
			Manifest:               s.Manifest,
			FieldBinlogs:           s.InsertLogs,
			ClusterFieldId:         s.GetClusterFieldId(),
			ClusterGroupId:         s.GetClusterGroupId(),
			ClusterStatsLogs:       s.GetClusterStatsLogs(),
			ClusterSnapshotVersion: s.GetClusterSnapshotVersion(),
			IsSorted:               true,
			Level:                  datapb.SegmentLevel_L2,
			InsertChannel:          sortPlan.GetChannel(),
		}
		published = append(published, seg)
		reader, _, err := newCompactionSegmentRecordReader(ctx, seg, schema, cfg, storage.WithStorageConfig(cfg), storage.WithVersion(version), storage.WithDownloader(cm.MultiRead))
		require.NoError(t, err)
		var last int64
		for {
			r, err := reader.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			d := storage.GetRecordClusterData(r)
			for n, pk := range r.Column(100).(*array.Int64).Int64Values() {
				require.Greater(t, pk, last)
				last = pk
				require.False(t, seen[pk])
				seen[pk] = true
				require.Equal(t, wantCluster(pk), d.Stats.ClusterIDs[n])
			}
		}
		require.NoError(t, reader.Close())
	}
	require.Equal(t, map[int64]bool{1: true, 2: true, 5: true, 6: true, 8: true}, seen)

	mixPlan := &datapb.CompactionPlan{
		PlanID:                 500,
		Type:                   datapb.CompactionType_MixCompaction,
		Channel:                "ch",
		Schema:                 schema,
		TotalRows:              5,
		MaxSize:                1 << 20,
		SegmentBinlogs:         published,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 600, End: 680},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 5100, End: 6500},
		ClusteringKeyField:     102,
	}
	mixed, err := NewMixCompactionTask(ctx, binlogio.NewBinlogIO(cm), cm, mixPlan, params, []int64{100}).Compact()
	require.NoError(t, err)
	require.NotEmpty(t, mixed.Segments)
	var total int
	for _, s := range mixed.Segments {
		require.EqualValues(t, 7, s.ClusterGroupId)
		require.EqualValues(t, 9, s.GetClusterSnapshotVersion())
		seg := &datapb.CompactionSegmentBinlogs{
			CollectionID:           1,
			PartitionID:            2,
			SegmentID:              s.SegmentID,
			StorageVersion:         version,
			Manifest:               s.Manifest,
			FieldBinlogs:           s.InsertLogs,
			ClusterFieldId:         s.GetClusterFieldId(),
			ClusterGroupId:         s.GetClusterGroupId(),
			ClusterStatsLogs:       s.GetClusterStatsLogs(),
			ClusterSnapshotVersion: s.GetClusterSnapshotVersion(),
		}
		rr, _, err := newCompactionSegmentRecordReader(ctx, seg, schema, cfg, storage.WithStorageConfig(cfg), storage.WithVersion(version), storage.WithDownloader(cm.MultiRead))
		require.NoError(t, err)
		for {
			r, err := rr.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			d := storage.GetRecordClusterData(r)
			for i, pk := range r.Column(100).(*array.Int64).Int64Values() {
				require.Equal(t, wantCluster(pk), d.Stats.ClusterIDs[i])
				total++
			}
		}
		require.NoError(t, rr.Close())
	}
	require.Equal(t, 5, total)
}

func TestWorkerMaterializesVectorR0AndScalarR0AndShuffle(t *testing.T) {
	paramtable.Init()
	backend := analyzecgowrapper.TestClusterBackend()
	if backend != "" {
		pt := paramtable.Get()
		require.NoError(t, pt.Save(pt.KnowhereConfig.ClusterType.Key, backend))
		defer pt.Reset(pt.KnowhereConfig.ClusterType.Key)
	}

	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	params := compaction.GenParams()
	params.StorageVersion = storage.StorageV2
	params.StorageConfig = cfg

	fixture := &MultiSegmentWriterSuite{}
	schema := fixture.genSimpleSchema()
	field := schema.Fields[len(schema.Fields)-1]
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: field.FieldID, Channel: "ch"}

	writeL1Seg := func(segID int64, keys []int64, rowTime time.Time) *datapb.CompactionSegmentBinlogs {
		opts := []storage.RwOption{storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg), storage.WithUploader(cm.MultiWrite)}
		w, err := storage.NewBinlogRecordWriter(ctx, 1, 2, segID, schema, allocator.NewLocalAllocator(100, 1000), 1<<20, 10, opts...)
		require.NoError(t, err)
		vals := make([]*storage.Value, 0, len(keys))
		for _, pk := range keys {
			v := fixture.genTestValue(pk)
			v.Timestamp = int64(tsoutil.ComposeTSByTime(rowTime))
			row := v.Value.(map[int64]interface{})
			row[common.TimeStampField] = v.Timestamp
			row[102] = []float32{float32(pk * 10), 0, 0, 0}
			vals = append(vals, v)
		}
		rec, err := storage.ValueSerializer(vals, schema)
		require.NoError(t, err)
		require.NoError(t, w.Write(rec))
		rec.Release()
		require.NoError(t, w.Close())
		fields, _, _, manifest, _ := w.GetLogs()
		seg := &datapb.CompactionSegmentBinlogs{
			CollectionID:   1,
			PartitionID:    2,
			SegmentID:      segID,
			InsertChannel:  "ch",
			StorageVersion: storage.StorageV2,
			FieldBinlogs:   storage.SortFieldBinlogs(fields),
			Manifest:       manifest,
			Level:          datapb.SegmentLevel_L1,
		}
		require.NoError(t, binlog.CompressFieldBinlogs(seg.FieldBinlogs))
		return seg
	}

	analyzePath := metautil.BuildClusterAnalyzeResultPath(root, 31, 1)
	centroidsFile := metautil.BuildClusterCentroidsPath(analyzePath, 1, 2, 102)
	trainedMCCN, err := clusterutil.MarshalCentroidsMCCN(2, 4, field.DataType, "L2", typeutil.Float32ArrayToBytes([]float32{
		0, 0, 0, 0,
		100, 0, 0, 0,
	}))
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, centroidsFile, trainedMCCN))
	countsFile := path.Join(path.Dir(centroidsFile), "cluster_counts.bin")
	trainedCounts, err := clusterutil.MarshalClusterCounts([]int64{2, 2})
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, countsFile, trainedCounts))

	// 1. 100%-TTL-expired Vector R0: worker decides PublishedClusterSnapshot = nil.
	expiredSeg := writeL1Seg(10, []int64{1, 2}, time.Now().Add(-4*time.Hour))
	candEmpty := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 40, TopologyVersion: 40, Path: metautil.BuildClusterStatsSnapshotPath(root, 1, 2, "ch", 102, 40)}
	emptyPlan := &datapb.CompactionPlan{
		PlanID:                   40,
		Type:                     datapb.CompactionType_ClusteringCompaction,
		Channel:                  "ch",
		ClusteringKeyField:       102,
		Schema:                   schema,
		MaxSize:                  1 << 20,
		MaxSegmentRows:           10,
		PreferSegmentRows:        1,
		CollectionTtl:            int64(time.Hour),
		PreAllocatedSegmentIDs:   &datapb.IDRange{Begin: 100, End: 120},
		PreAllocatedLogIDs:       &datapb.IDRange{Begin: 1000, End: 2000},
		AnalyzeResultPath:        analyzePath,
		AnalyzeSegmentIds:        []int64{10},
		AnalyzeMode:              clusteringpb.AnalyzeMode_TrainAndAssign,
		ClusterCandidateSnapshot: candEmpty,
		ClusterNumClusters:       2,
		ClusterMetricType:        "L2",
		ClusterStableIdBegin:     500,
		AnalyzeCentroidsFile:     centroidsFile,
		SegmentBinlogs:           []*datapb.CompactionSegmentBinlogs{expiredSeg},
	}
	emptyRes, err := NewClusteringCompactionTask(ctx, binlogio.NewBinlogIO(cm), emptyPlan, params).Compact()
	require.NoError(t, err)
	require.True(t, emptyRes.GetClusterSnapshotDecided())
	require.Nil(t, emptyRes.GetPublishedClusterSnapshot())

	// 2. Live Vector R0: produces L2 segments + MCCN + MCCC + head + ClusterStatsSnapshot.
	now := time.Now()
	liveSeg := writeL1Seg(11, []int64{0, 1, 2, 3}, now.Add(-90*time.Minute))
	candR0 := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 41, TopologyVersion: 41, Path: metautil.BuildClusterStatsSnapshotPath(root, 1, 2, "ch", 102, 41)}
	r0Plan := proto.Clone(emptyPlan).(*datapb.CompactionPlan)
	r0Plan.PlanID = 41
	r0Plan.CollectionTtl = int64(2 * time.Hour)
	r0Plan.AnalyzeSegmentIds = []int64{11}
	r0Plan.SegmentBinlogs = []*datapb.CompactionSegmentBinlogs{liveSeg}
	r0Plan.ClusterCandidateSnapshot = candR0
	r0Res, err := NewClusteringCompactionTask(ctx, binlogio.NewBinlogIO(cm), r0Plan, params).Compact()
	require.NoError(t, err)
	require.True(t, r0Res.GetClusterSnapshotDecided())
	require.True(t, proto.Equal(candR0, r0Res.GetPublishedClusterSnapshot()))
	require.NotEmpty(t, r0Res.GetSegments())
	snapBytes, err := cm.Read(ctx, candR0.GetPath())
	require.NoError(t, err)
	snapR0, err := clusterutil.UnmarshalSnapshot(snapBytes)
	require.NoError(t, err)
	require.True(t, clusterutil.IsVectorSnapshot(snapR0.Metadata()))
	require.NotEmpty(t, snapR0.Metadata().GetGroupLiveRows())

	// 3. Scalar R0 + Scalar ClusterShuffleCompaction: zero MCLV, ScalarClusterSpec ranges published!
	scalarScope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: 100, Channel: "ch"}
	scalarSeg := writeL1Seg(20, []int64{10, 20, 30, 40, 50, 60}, now)
	candScalar := &clusteringpb.ClusterSnapshotRef{Scope: scalarScope, Version: 50, TopologyVersion: 50, Path: metautil.BuildClusterStatsSnapshotPath(root, 1, 2, "ch", 100, 50)}
	scalarR0Plan := &datapb.CompactionPlan{
		PlanID:                   50,
		Type:                     datapb.CompactionType_ClusteringCompaction,
		Channel:                  "ch",
		ClusteringKeyField:       100,
		Schema:                   schema,
		MaxSize:                  1 << 20,
		MaxSegmentRows:           3,
		PreferSegmentRows:        3,
		PreAllocatedSegmentIDs:   &datapb.IDRange{Begin: 200, End: 230},
		PreAllocatedLogIDs:       &datapb.IDRange{Begin: 7000, End: 8000},
		ClusterCandidateSnapshot: candScalar,
		ClusterGroupIdBegin:      900,
		SegmentBinlogs:           []*datapb.CompactionSegmentBinlogs{scalarSeg},
	}
	scalarR0Res, err := NewClusteringCompactionTask(ctx, binlogio.NewBinlogIO(cm), scalarR0Plan, params).Compact()
	require.NoError(t, err)
	require.True(t, scalarR0Res.GetClusterSnapshotDecided())
	require.True(t, proto.Equal(candScalar, scalarR0Res.GetPublishedClusterSnapshot()))
	require.NotEmpty(t, scalarR0Res.GetSegments())
	for _, s := range scalarR0Res.GetSegments() {
		require.EqualValues(t, 100, s.GetClusterFieldId())
		require.GreaterOrEqual(t, s.GetClusterGroupId(), int64(900))
		require.EqualValues(t, 50, s.GetClusterSnapshotVersion())
		require.Empty(t, s.GetClusterStatsLogs(), "scalar cluster index must emit zero MCLV files")
	}
	scalarSnapRaw, err := cm.Read(ctx, candScalar.GetPath())
	require.NoError(t, err)
	scalarSnap, err := clusterutil.UnmarshalSnapshot(scalarSnapRaw)
	require.NoError(t, err)
	require.True(t, clusterutil.IsScalarSnapshot(scalarSnap.Metadata()))
	require.GreaterOrEqual(t, len(scalarSnap.Metadata().GetScalar().GetRanges()), 2)

	// Incremental Scalar Shuffle routes new L1 rows into existing ScalarGroupRanges with zero MCLV.
	scalarIncSeg := writeL1Seg(21, []int64{5, 35, 95}, now)
	scalarShufflePlan := &datapb.CompactionPlan{
		PlanID:                 51,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     100,
		Schema:                 schema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         10,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 250, End: 270},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 8100, End: 9000},
		ClusterExpectedSnapshot: candScalar,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{scalarIncSeg},
	}
	scalarShuffleRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), scalarShufflePlan, params).Compact()
	require.NoError(t, err)
	require.False(t, scalarShuffleRes.GetClusterSnapshotDecided())
	require.NotEmpty(t, scalarShuffleRes.GetSegments())
	var shuffleRows int64
	for _, s := range scalarShuffleRes.GetSegments() {
		require.EqualValues(t, 100, s.GetClusterFieldId())
		require.GreaterOrEqual(t, s.GetClusterGroupId(), int64(900))
		require.Empty(t, s.GetClusterStatsLogs(), "scalar shuffle must emit zero MCLV files")
		shuffleRows += s.GetNumOfRows()
	}
	require.EqualValues(t, 3, shuffleRows)
}
