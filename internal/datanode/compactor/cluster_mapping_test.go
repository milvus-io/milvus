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
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/ipc"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func buildVectorSnapshotFixture(
	t *testing.T,
	ctx context.Context,
	cm storage.ChunkManager,
	root string,
	scope *clusteringpb.ClusterScope,
	dataType schemapb.DataType,
	metricType string,
	dim int,
	version int64,
	groups []*clusteringpb.GroupState,
	rows []clusterutil.CentroidRow,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	artifactDir := metautil.BuildClusterStatsSnapshotAttemptDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), 1, version, "fixture")
	centroidsBlob, err := clusterparquet.MarshalCentroidsParquet(rows, version, metricType, int64(dim))
	require.NoError(t, err)
	centroidsPath := artifactDir + metautil.ClusterCentroidsFile
	require.NoError(t, cm.Write(ctx, centroidsPath, centroidsBlob))

	centroidsFP32 := make([]float32, 0, len(rows)*dim)
	for _, r := range rows {
		centroidsFP32 = append(centroidsFP32, r.Centroid...)
	}
	snapshot := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        version,
		AnalyzeVersion: 1,
		DataType:       dataType,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        metricType,
				Dim:               int64(dim),
				NumCentroids:      int32(len(rows)),
				CentroidsFile:     centroidsPath,
				CentroidsFileSize: int64(len(centroidsBlob)),
				HeadIndexVersion:  clusteringindex.DefaultHeadVersion(),
				HeadIndexParams: map[string]string{
					"index_type":  "FLAT",
					"metric_type": metricType,
				},
			},
		},
	}
	headFiles, err := clusteringindex.Build(ctx, cm, snapshot, centroidsFP32, artifactDir)
	require.NoError(t, err)
	snapshot.GetVector().HeadIndexFiles = headFiles

	descriptor, err := clusterutil.NewSnapshot(snapshot)
	require.NoError(t, err)
	blob, err := descriptor.MarshalBinary()
	require.NoError(t, err)
	ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: version,
		Path:    artifactDir + metautil.ClusterSnapshotFile,
	}
	require.NoError(t, cm.Write(ctx, ref.Path, blob))
	return ref
}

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
	field.IsClusteringKey = true
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: field.FieldID, Channel: "ch"}

	ref := buildVectorSnapshotFixture(
		t, ctx, cm, root, scope, field.DataType, "L2", 4, 9,
		[]*clusteringpb.GroupState{
			{GroupId: 7, GroupTotalRows: 4, TotalCentroids: 2},
		},
		[]clusterutil.CentroidRow{
			{GroupID: 7, ClusterLocalID: 1, RowCount: 4, Centroid: []float32{0, 0, 0, 0}},
			{GroupID: 7, ClusterLocalID: 2, RowCount: 0, Centroid: []float32{10, 0, 0, 0}},
		},
	)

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
		RouteSnapshot:          ref,
	}
	now := time.Now()
	// Seg 3 (L1): keys {5, 4(90m old -> survives Shuffle TTL=2h, expired in Sort TTL=1h), 3(3h -> expired), 2}
	// Seg 4 (L2): keys {8, 7(deleted), 6, 1} (all initially assigned to localID=1)
	// Vectors are [pk, 0, 0, 0] -> closest to centroid 1 ([0,0,0,0]) if pk<=5 else centroid 2 ([10,0,0,0]).
	for i, keys := range [][]int64{{5, 4, 3, 2}, {8, 7, 6, 1}} {
		id := int64(i + 3)
		opts := []storage.RwOption{storage.WithVersion(version), storage.WithStorageConfig(cfg), storage.WithUploader(cm.MultiWrite)}
		level := datapb.SegmentLevel_L1
		if i == 1 {
			level = datapb.SegmentLevel_L2
			opts = append(opts, storage.WithVectorClusterRows())
		}
		w, err := storage.NewBinlogRecordWriter(ctx, 1, 2, id, schema, allocator.NewLocalAllocator(100, 1000), 1<<20, 10, opts...)
		require.NoError(t, err)
		vals := make([]*storage.Value, 0, len(keys))
		for _, pk := range keys {
			value := fixture.genTestValue(pk)
			ts := now
			switch pk {
			case 3:
				ts = now.Add(-3 * time.Hour)
			case 4:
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
			rec, err = storage.WithRecordVectorClusterData(rec, &storage.VectorClusterRecordData{
				FieldID: 102,
				GroupID: 7,
				Stats:   storage.VectorClusterStats{ClusterIDs: []int32{1, 1, 1, 1}},
			})
			require.NoError(t, err)
		}
		require.NoError(t, w.Write(rec))
		rec.Release()
		require.NoError(t, w.Close())
		fields, _, _, manifest, _ := w.GetLogs()
		writtenStats := storage.GetWriterVectorClusterLogs(w)
		seg := &datapb.CompactionSegmentBinlogs{
			CollectionID:      1,
			PartitionID:       2,
			SegmentID:         id,
			InsertChannel:     "ch",
			StorageVersion:    version,
			FieldBinlogs:      storage.SortFieldBinlogs(fields),
			Manifest:          manifest,
			Level:             level,
			ClusterGroupId:    writtenStats.GetGroupID(),
			VectorClusterLogs: writtenStats.GetStatsLogs(),
		}
		if i == 1 {
			seg.ClusterSnapshotVersion = 9
		}
		require.NoError(t, binlog.CompressFieldBinlogs(seg.FieldBinlogs))
		require.NoError(t, binlog.CompressFieldBinlogs(seg.VectorClusterLogs))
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
	require.Greater(t, result.GetClusterDeltaLogId(), int64(0))
	require.Zero(t, result.GetGroupRowDeltas()[7])     // normal Vector group deltas live in <delta_log_id>.parquet
	require.EqualValues(t, 4, result.GetChangedRows()) // 3 L1 new + 1 L2 deleted (internal L2->L2 moves excluded)

	deltaPath := metautil.BuildClusterDeltaPath(root, scope, result.GetClusterDeltaLogId())
	deltaBlob, err := cm.Read(ctx, deltaPath)
	require.NoError(t, err)
	var deltaRows []clusterutil.DeltaParquetRow
	err = clusterparquet.StreamDeltaParquetBatches(ctx, deltaBlob, "L2", 4, 0, func(batch []clusterutil.DeltaParquetRow) error {
		deltaRows = append(deltaRows, batch...)
		return nil
	})
	require.NoError(t, err)
	deltaByLocal := map[int32]int64{}
	for _, dr := range deltaRows {
		require.EqualValues(t, 7, dr.GroupID)
		deltaByLocal[dr.ClusterLocalID] += dr.DeltaN
	}
	require.EqualValues(t, 0, deltaByLocal[1]) // +3 (5,4,2) - 1 (deleted 7) - 2 (moved 8,6) = 0
	require.EqualValues(t, 2, deltaByLocal[2]) // +2 (moved 8,6)

	wantCluster := func(pk int64) int32 {
		if pk <= 5 {
			return 1
		}
		return 2
	}

	seen := map[int64]bool{}
	var published []*datapb.CompactionSegmentBinlogs
	var sortGroupRowDelta int64
	var sortChangedRows int64
	var sortDeltaFiles int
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
			InsertChannel:          "ch",
			Level:                  datapb.SegmentLevel_L2,
			StorageVersion:         version,
			Manifest:               mapped.Manifest,
			FieldBinlogs:           mapped.InsertLogs,
			ClusterGroupId:         mapped.GetClusterGroupId(),
			VectorClusterLogs:      mapped.GetVectorClusterLogs(),
			ClusterSnapshotVersion: mapped.GetClusterSnapshotVersion(),
		}
		require.NoError(t, binlog.DecompressCompactionBinlogsWithRootPath(root, []*datapb.CompactionSegmentBinlogs{sortSeg}))
		sortPlan := &datapb.CompactionPlan{
			PlanID:                  200 + id,
			Type:                    datapb.CompactionType_SortCompaction,
			Channel:                 "ch",
			ClusteringKeyField:      102,
			VectorClusterMetricType: "L2",
			Schema:                  schema,
			TotalRows:               mapped.NumOfRows,
			CollectionTtl:           int64(time.Hour),
			PreAllocatedSegmentIDs:  &datapb.IDRange{Begin: 300 + id, End: 301 + id},
			PreAllocatedLogIDs:      &datapb.IDRange{Begin: 3100 + id*500, End: 3500 + id*500},
			SegmentBinlogs:          []*datapb.CompactionSegmentBinlogs{sortSeg},
		}
		sorter := NewSortCompactionTask(ctx, cm, sortPlan, params, []int64{100})
		sorted, err := sorter.Compact()
		require.NoError(t, err)
		require.Equal(t, datapb.CompactionTaskState_completed, sorted.State)
		sortGroupRowDelta += sorted.GetGroupRowDeltas()[7]
		sortChangedRows += sorted.GetChangedRows()
		if sorted.GetClusterDeltaLogId() > 0 {
			sortDeltaFiles++
		}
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
			ClusterGroupId:         s.GetClusterGroupId(),
			VectorClusterLogs:      s.GetVectorClusterLogs(),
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
			d := storage.GetRecordVectorClusterData(r)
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
	// Key 4 expired during SortCompaction -> 0 map delta (normal Vector group) and 1 delta parquet file emitted.
	require.Zero(t, sortGroupRowDelta)
	require.EqualValues(t, 1, sortChangedRows)
	require.Equal(t, 1, sortDeltaFiles)

	mixPlan := &datapb.CompactionPlan{
		PlanID:                  500,
		Type:                    datapb.CompactionType_MixCompaction,
		Channel:                 "ch",
		Schema:                  schema,
		TotalRows:               5,
		MaxSize:                 1 << 20,
		SegmentBinlogs:          published,
		PreAllocatedSegmentIDs:  &datapb.IDRange{Begin: 600, End: 680},
		PreAllocatedLogIDs:      &datapb.IDRange{Begin: 5100, End: 6500},
		ClusteringKeyField:      102,
		VectorClusterMetricType: "L2",
	}
	mixed, err := NewMixCompactionTask(ctx, binlogio.NewBinlogIO(cm), cm, mixPlan, params, []int64{100}).Compact()
	require.NoError(t, err)
	require.NotEmpty(t, mixed.Segments)
	require.Zero(t, mixed.GetClusterDeltaLogId())
	require.Zero(t, mixed.GetChangedRows())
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
			ClusterGroupId:         s.GetClusterGroupId(),
			VectorClusterLogs:      s.GetVectorClusterLogs(),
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
			d := storage.GetRecordVectorClusterData(r)
			for i, pk := range r.Column(100).(*array.Int64).Int64Values() {
				require.Equal(t, wantCluster(pk), d.Stats.ClusterIDs[i])
				total++
			}
		}
		require.NoError(t, rr.Close())
	}
	require.Equal(t, 5, total)
}

func TestWorkerShuffleDrainingScalarSpecialAndTwoTier(t *testing.T) {
	paramtable.Init()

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
	field.IsClusteringKey = true
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: field.FieldID, Channel: "ch"}

	writeL1SegWithSchema := func(segSchema *schemapb.CollectionSchema, segID int64, keys []int64, vecFn func(pk int64) any, rowTime time.Time) *datapb.CompactionSegmentBinlogs {
		opts := []storage.RwOption{storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg), storage.WithUploader(cm.MultiWrite)}
		w, err := storage.NewBinlogRecordWriter(ctx, 1, 2, segID, segSchema, allocator.NewLocalAllocator(100, 1000), 1<<20, 10, opts...)
		require.NoError(t, err)
		vals := make([]*storage.Value, 0, len(keys))
		for _, pk := range keys {
			v := fixture.genTestValue(pk)
			v.Timestamp = int64(tsoutil.ComposeTSByTime(rowTime))
			row := v.Value.(map[int64]interface{})
			row[common.TimeStampField] = v.Timestamp
			row[102] = vecFn(pk)
			vals = append(vals, v)
		}
		rec, err := storage.ValueSerializer(vals, segSchema)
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

	writeL1Seg := func(segID int64, keys []int64, rowTime time.Time) *datapb.CompactionSegmentBinlogs {
		return writeL1SegWithSchema(schema, segID, keys, func(pk int64) any {
			return []float32{float32(pk * 10), 0, 0, 0}
		}, rowTime)
	}

	// 1. Vector ClusterShuffle writable-only BitsetView filtering: centroid (500, 1) at [0,0,0,0]
	// is draining (disable_version=41), centroid (501, 1) at [100,0,0,0] is writable -> all rows
	// near [0,0,0,0] MUST route to writable centroid (501, 1), never to draining (500, 1).
	now := time.Now()
	drainingRef := buildVectorSnapshotFixture(
		t, ctx, cm, root, scope, field.DataType, "L2", 4, 41,
		[]*clusteringpb.GroupState{
			{GroupId: 500, DisableVersion: 41, GroupTotalRows: 2, TotalCentroids: 1, DisabledCentroids: 1, CrossGroupRatio: 1.0, CrossClusterRatio: 1.0},
			{GroupId: 501, GroupTotalRows: 2, TotalCentroids: 1},
		},
		[]clusterutil.CentroidRow{
			{GroupID: 500, ClusterLocalID: 1, DisableVersion: 41, RowCount: 2, Centroid: []float32{0, 0, 0, 0}},
			{GroupID: 501, ClusterLocalID: 1, DisableVersion: 0, RowCount: 2, Centroid: []float32{100, 0, 0, 0}},
		},
	)

	liveSeg := writeL1Seg(11, []int64{0, 1, 2, 3}, now.Add(-10*time.Minute))
	shufflePlan := &datapb.CompactionPlan{
		PlanID:                 41,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 schema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         10,
		PreferSegmentRows:      10,
		CollectionTtl:          int64(2 * time.Hour),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 100, End: 120},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 1000, End: 2000},
		RouteSnapshot:          drainingRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{liveSeg},
	}
	shuffleRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), shufflePlan, params).Compact()
	require.NoError(t, err)
	require.NotEmpty(t, shuffleRes.GetSegments())
	for _, s := range shuffleRes.GetSegments() {
		require.EqualValues(t, 501, s.GetClusterGroupId(), "draining centroid 500:1 must never receive new writes")
		require.EqualValues(t, 41, s.GetClusterSnapshotVersion())
	}

	// 2. Scalar ClusterShuffleCompaction against a published ScalarClusterSpec snapshot: zero MCLV, zero delta parquet!
	scalarScope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: 100, Channel: "ch"}
	scalarRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   scalarScope,
		Version: 50,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(root, 1, 2, "ch", 100, 1, 50, "s0"),
	}
	scalarGroups, scalarRanges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schema.Fields[0].DataType,
		[]any{int64(10), int64(20), int64(30), int64(40), int64(50), int64(60)},
		2,
		900,
		false,
	)
	require.NoError(t, err)
	scalarSnap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scalarScope,
		Version:        50,
		AnalyzeVersion: 1,
		DataType:       schema.Fields[0].DataType,
		Groups:         scalarGroups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: scalarRanges,
			},
		},
	})
	require.NoError(t, err)
	scalarSnapBytes, err := scalarSnap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, scalarRef.Path, scalarSnapBytes))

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
		RouteSnapshot:          scalarRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{scalarIncSeg},
	}
	scalarShuffleRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), scalarShufflePlan, params).Compact()
	require.NoError(t, err)
	require.Zero(t, scalarShuffleRes.GetClusterDeltaLogId())
	require.EqualValues(t, 3, scalarShuffleRes.GetChangedRows())
	require.NotEmpty(t, scalarShuffleRes.GetSegments())
	var shuffleRows int64
	for _, s := range scalarShuffleRes.GetSegments() {
		require.GreaterOrEqual(t, s.GetClusterGroupId(), int64(900))
		require.Empty(t, s.GetVectorClusterLogs(), "scalar shuffle must emit zero MCLV files")
		shuffleRows += s.GetNumOfRows()
	}
	require.EqualValues(t, 3, shuffleRows)

	// 3. Vector pure-NULL G_special routing & COSINE zero-norm handling:
	//    - NULL vector routes to G_special (zero MCLV, group_row_deltas +1, null_row_deltas +1)
	//    - COSINE zero-norm vector routes to first writable normal centroid (group 701, cid 2) with MCLV & u(0)=0 delta
	//    - Subsequent L2->L2 Shuffle on group 701 retains COSINE zero-norm in-place on cid 2 (zero migration delta!).
	nullableSchema := fixture.genSimpleSchema()
	nullableVecField := nullableSchema.Fields[len(nullableSchema.Fields)-1]
	nullableVecField.IsClusteringKey = true
	nullableVecField.Nullable = true
	specialRef := buildVectorSnapshotFixture(
		t, ctx, cm, root, scope, nullableVecField.DataType, "COSINE", 4, 60,
		[]*clusteringpb.GroupState{
			{GroupId: 700, IsSpecialGroup: true, ContainsNull: true},
			{GroupId: 701, GroupTotalRows: 2, TotalCentroids: 2},
		},
		[]clusterutil.CentroidRow{
			{GroupID: 701, ClusterLocalID: 1, RowCount: 1, Centroid: []float32{0, 1, 0, 0}},
			{GroupID: 701, ClusterLocalID: 2, RowCount: 1, Centroid: []float32{1, 0, 0, 0}},
		},
	)
	specialL1Seg := writeL1SegWithSchema(nullableSchema, 31, []int64{1, 2, 3}, func(pk int64) any {
		switch pk {
		case 1:
			return nil // NULL vector -> G_special (group_row_deltas +1, null_row_deltas +1)
		case 2:
			return []float32{0, 0, 0, 0} // COSINE zero-norm -> first writable centroid (701, cid 1)
		default:
			return []float32{1, 0, 0, 0} // Normal vector -> nearest centroid (701, cid 2)
		}
	}, now)
	specialPlan := &datapb.CompactionPlan{
		PlanID:                 61,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 nullableSchema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         10,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 310, End: 330},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 9100, End: 9500},
		RouteSnapshot:          specialRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{specialL1Seg},
	}
	specialRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), specialPlan, params).Compact()
	require.NoError(t, err)
	require.Len(t, specialRes.GetSegments(), 2)
	require.EqualValues(t, 1, specialRes.GetGroupRowDeltas()[700])
	require.EqualValues(t, 1, specialRes.GetNullRowDeltas()[700])
	require.Zero(t, specialRes.GetGroupRowDeltas()[701])
	require.Greater(t, specialRes.GetClusterDeltaLogId(), int64(0))
	require.EqualValues(t, 3, specialRes.GetChangedRows())
	var normalOutSeg *datapb.CompactionSegment
	for _, s := range specialRes.GetSegments() {
		if s.GetClusterGroupId() == 700 {
			require.Empty(t, s.GetVectorClusterLogs(), "G_special segment must never write MCLV")
			require.EqualValues(t, 1, s.GetNumOfRows())
		} else {
			require.EqualValues(t, 701, s.GetClusterGroupId())
			require.NotEmpty(t, s.GetVectorClusterLogs())
			require.EqualValues(t, 2, s.GetNumOfRows())
			normalOutSeg = s
		}
	}
	require.NotNil(t, normalOutSeg)

	// Re-shuffle normalOutSeg (L2->L2) against a snapshot where cid=2 is writable EVEN IF cid=1 is first writable:
	// first test when cid=1 (the zero-norm vector's current bucket) is writable while slot 0 is another centroid!
	retainRef := buildVectorSnapshotFixture(
		t, ctx, cm, root, scope, nullableVecField.DataType, "COSINE", 4, 61,
		[]*clusteringpb.GroupState{
			{GroupId: 699, GroupTotalRows: 1, TotalCentroids: 1},
			{GroupId: 700, IsSpecialGroup: true, ContainsNull: true},
			{GroupId: 701, GroupTotalRows: 2, TotalCentroids: 2},
		},
		[]clusterutil.CentroidRow{
			{GroupID: 699, ClusterLocalID: 1, RowCount: 1, Centroid: []float32{0, 0, 1, 0}}, // slot 0 is group 699!
			{GroupID: 701, ClusterLocalID: 1, RowCount: 1, Centroid: []float32{0, 1, 0, 0}}, // zero-norm's current bucket (701, 1)
			{GroupID: 701, ClusterLocalID: 2, RowCount: 1, Centroid: []float32{1, 0, 0, 0}},
		},
	)
	l2Binlog := &datapb.CompactionSegmentBinlogs{
		CollectionID:           1,
		PartitionID:            2,
		SegmentID:              normalOutSeg.GetSegmentID(),
		InsertChannel:          "ch",
		Level:                  datapb.SegmentLevel_L2,
		StorageVersion:         storage.StorageV2,
		Manifest:               normalOutSeg.GetManifest(),
		FieldBinlogs:           normalOutSeg.GetInsertLogs(),
		ClusterGroupId:         normalOutSeg.GetClusterGroupId(),
		VectorClusterLogs:      normalOutSeg.GetVectorClusterLogs(),
		ClusterSnapshotVersion: normalOutSeg.GetClusterSnapshotVersion(),
	}
	retainPlan := &datapb.CompactionPlan{
		PlanID:                 62,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 nullableSchema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         10,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 340, End: 360},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 9600, End: 9900},
		RouteSnapshot:          retainRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{l2Binlog},
	}
	retainRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), retainPlan, params).Compact()
	require.NoError(t, err)
	require.Len(t, retainRes.GetSegments(), 1)
	require.EqualValues(t, 701, retainRes.GetSegments()[0].GetClusterGroupId(), "COSINE zero-norm must stay in-place on writable (701, 1) rather than migrating to slot 0 (699, 1)")
	require.Zero(t, retainRes.GetClusterDeltaLogId(), "zero migration must emit zero delta parquet")

	// 4. High-fanout Two-Tier L1 Shuffle (UseTwoTierShuffle=true across 20 writable target groups > 16 coarse buckets).
	twoTierGroups := make([]*clusteringpb.GroupState, 0, 20)
	twoTierCentroids := make([]clusterutil.CentroidRow, 0, 20)
	twoTierKeys := make([]int64, 0, 20)
	for g := 0; g < 20; g++ {
		gid := int64(800 + g)
		twoTierGroups = append(twoTierGroups, &clusteringpb.GroupState{
			GroupId:        gid,
			GroupTotalRows: 1,
			TotalCentroids: 1,
		})
		twoTierCentroids = append(twoTierCentroids, clusterutil.CentroidRow{
			GroupID:        gid,
			ClusterLocalID: 1,
			RowCount:       1,
			Centroid:       []float32{float32(g * 10), 0, 0, 0},
		})
		twoTierKeys = append(twoTierKeys, int64(g))
	}
	twoTierRef := buildVectorSnapshotFixture(t, ctx, cm, root, scope, field.DataType, "L2", 4, 70, twoTierGroups, twoTierCentroids)
	twoTierL1Seg := writeL1Seg(41, twoTierKeys, now)
	twoTierPlan := &datapb.CompactionPlan{
		PlanID:                 71,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 schema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         10,
		UseTwoTierShuffle:      true,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 400, End: 450},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 10000, End: 12000},
		RouteSnapshot:          twoTierRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{twoTierL1Seg},
	}
	twoTierRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), twoTierPlan, params).Compact()
	require.NoError(t, err)
	require.Len(t, twoTierRes.GetSegments(), 20)
	require.EqualValues(t, 20, twoTierRes.GetChangedRows())
	require.Greater(t, twoTierRes.GetClusterDeltaLogId(), int64(0))
	for _, s := range twoTierRes.GetSegments() {
		require.EqualValues(t, 1, s.GetNumOfRows())
		require.NotEmpty(t, s.GetVectorClusterLogs())
		require.Zero(t, twoTierRes.GetGroupRowDeltas()[s.GetClusterGroupId()])
	}
}

func TestClusterShufflePreservesSortedDirectAndTwoTier(t *testing.T) {
	paramtable.Init()

	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	params := compaction.GenParams()
	params.StorageVersion = storage.StorageV2
	params.StorageConfig = cfg
	params.UseMergeSort = true
	params.MaxSegmentMergeSort = 30

	fixture := &MultiSegmentWriterSuite{}
	schema := fixture.genSimpleSchema()
	field := schema.Fields[len(schema.Fields)-1]
	field.IsClusteringKey = true
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: field.FieldID, Channel: "ch"}
	now := time.Now()

	writeSortedL1 := func(segID int64, keys []int64, isSorted bool, vecFn func(pk int64) []float32) *datapb.CompactionSegmentBinlogs {
		opts := []storage.RwOption{storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg), storage.WithUploader(cm.MultiWrite)}
		w, err := storage.NewBinlogRecordWriter(ctx, 1, 2, segID, schema, allocator.NewLocalAllocator(segID*100, segID*100+90), 1<<20, 100, opts...)
		require.NoError(t, err)
		vals := make([]*storage.Value, 0, len(keys))
		for _, pk := range keys {
			v := fixture.genTestValue(pk)
			v.Timestamp = int64(tsoutil.ComposeTSByTime(now))
			row := v.Value.(map[int64]interface{})
			row[common.TimeStampField] = v.Timestamp
			row[102] = vecFn(pk)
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
			IsSorted:       isSorted,
		}
		require.NoError(t, binlog.CompressFieldBinlogs(seg.FieldBinlogs))
		return seg
	}

	verifyStrictPKOrder := func(segs []*datapb.CompactionSegment, wantSorted bool) map[int64]bool {
		seen := make(map[int64]bool)
		for _, s := range segs {
			require.Equal(t, wantSorted, s.GetIsSorted())
			require.False(t, s.GetIsSortedByNamespace())
			if !wantSorted {
				continue
			}
			bin := &datapb.CompactionSegmentBinlogs{
				CollectionID:           1,
				PartitionID:            2,
				SegmentID:              s.SegmentID,
				InsertChannel:          "ch",
				Level:                  datapb.SegmentLevel_L2,
				StorageVersion:         storage.StorageV2,
				Manifest:               s.Manifest,
				FieldBinlogs:           s.InsertLogs,
				ClusterGroupId:         s.GetClusterGroupId(),
				VectorClusterLogs:      s.GetVectorClusterLogs(),
				ClusterSnapshotVersion: s.GetClusterSnapshotVersion(),
				IsSorted:               s.GetIsSorted(),
			}
			rr, _, err := newCompactionSegmentRecordReader(ctx, bin, schema, cfg,
				storage.WithStorageConfig(cfg), storage.WithVersion(storage.StorageV2), storage.WithDownloader(cm.MultiRead))
			require.NoError(t, err)
			var lastPK int64
			for {
				r, err := rr.Next()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
				for _, pk := range r.Column(100).(*array.Int64).Int64Values() {
					require.Greater(t, pk, lastPK, "output segment %d must be strictly PK-sorted", s.SegmentID)
					lastPK = pk
					require.False(t, seen[pk], "duplicate pk %d", pk)
					seen[pk] = true
				}
			}
			require.NoError(t, rr.Close())
		}
		return seen
	}

	// 1. Direct multi-segment K-way merge across 3 overlapping PK-sorted L1 segments -> 2 groups.
	directRef := buildVectorSnapshotFixture(
		t, ctx, cm, root, scope, field.DataType, "L2", 4, 80,
		[]*clusteringpb.GroupState{
			{GroupId: 901, GroupTotalRows: 1, TotalCentroids: 1},
			{GroupId: 902, GroupTotalRows: 1, TotalCentroids: 1},
		},
		[]clusterutil.CentroidRow{
			{GroupID: 901, ClusterLocalID: 1, RowCount: 1, Centroid: []float32{0, 0, 0, 0}},
			{GroupID: 902, ClusterLocalID: 1, RowCount: 1, Centroid: []float32{100, 0, 0, 0}},
		},
	)
	twoGroupVec := func(pk int64) []float32 {
		if pk%2 == 0 {
			return []float32{100, 0, 0, 0}
		}
		return []float32{0, 0, 0, 0}
	}
	segA := writeSortedL1(51, []int64{1, 4, 7, 10, 13, 16}, true, twoGroupVec)
	segB := writeSortedL1(52, []int64{2, 5, 8, 11, 14, 17}, true, twoGroupVec)
	segC := writeSortedL1(53, []int64{3, 6, 9, 12, 15, 18}, true, twoGroupVec)

	directPlan := &datapb.CompactionPlan{
		PlanID:                 81,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 schema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         100,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 500, End: 520},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 20000, End: 22000},
		RouteSnapshot:          directRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{segA, segB, segC},
	}
	directRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), directPlan, params).Compact()
	require.NoError(t, err)
	require.Len(t, directRes.GetSegments(), 2)
	require.EqualValues(t, 18, directRes.GetChangedRows())
	seenDirect := verifyStrictPKOrder(directRes.GetSegments(), true)
	require.Len(t, seenDirect, 18)

	// 2. Two-Tier multi-segment K-way merge across 3 overlapping PK-sorted L1 segments -> 20 groups (> 16 coarse buckets).
	twoTierGroups := make([]*clusteringpb.GroupState, 0, 20)
	twoTierCentroids := make([]clusterutil.CentroidRow, 0, 20)
	for g := 0; g < 20; g++ {
		gid := int64(950 + g)
		twoTierGroups = append(twoTierGroups, &clusteringpb.GroupState{GroupId: gid, GroupTotalRows: 1, TotalCentroids: 1})
		twoTierCentroids = append(twoTierCentroids, clusterutil.CentroidRow{
			GroupID: gid, ClusterLocalID: 1, RowCount: 1, Centroid: []float32{float32(g * 10), 0, 0, 0},
		})
	}
	twoTierRef := buildVectorSnapshotFixture(t, ctx, cm, root, scope, field.DataType, "L2", 4, 82, twoTierGroups, twoTierCentroids)
	mod20Vec := func(pk int64) []float32 {
		return []float32{float32((pk % 4) * 10), 0, 0, 0}
	}
	ttA := writeSortedL1(61, []int64{1, 4, 7, 10, 13, 16}, true, mod20Vec)
	ttB := writeSortedL1(62, []int64{2, 5, 8, 11, 14, 17}, true, mod20Vec)
	ttC := writeSortedL1(63, []int64{3, 6, 9, 12, 15, 18}, true, mod20Vec)

	twoTierPlan := &datapb.CompactionPlan{
		PlanID:                 83,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 schema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         100,
		UseTwoTierShuffle:      true,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 600, End: 660},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 25000, End: 29000},
		RouteSnapshot:          twoTierRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{ttA, ttB, ttC},
	}
	twoTierRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), twoTierPlan, params).Compact()
	require.NoError(t, err)
	require.Len(t, twoTierRes.GetSegments(), 4)
	require.EqualValues(t, 18, twoTierRes.GetChangedRows())
	seenTT := verifyStrictPKOrder(twoTierRes.GetSegments(), true)
	require.Len(t, seenTT, 18)

	// 3. Unsorted input segment falls back cleanly to unsorted output (IsSorted == false).
	unsortedSeg := writeSortedL1(71, []int64{9, 1, 5, 2}, false, twoGroupVec)
	fallbackPlan := &datapb.CompactionPlan{
		PlanID:                 84,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     102,
		Schema:                 schema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         100,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 700, End: 720},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 30000, End: 31000},
		RouteSnapshot:          directRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{unsortedSeg},
	}
	fallbackRes, err := NewClusterShuffleCompactionTask(ctx, binlogio.NewBinlogIO(cm), fallbackPlan, params).Compact()
	require.NoError(t, err)
	require.NotEmpty(t, fallbackRes.GetSegments())
	verifyStrictPKOrder(fallbackRes.GetSegments(), false)
}

func TestCompactorMissingMetricLegacyBoolGuardAndMergeSortDeltalogFailure(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	params := compaction.GenParams()
	params.StorageVersion = storage.StorageV2
	params.StorageConfig = cfg

	fixture := &MultiSegmentWriterSuite{}
	vecSchema := fixture.genSimpleSchema()
	vecField := vecSchema.Fields[len(vecSchema.Fields)-1]
	vecField.IsClusteringKey = true

	// 1. F8: Normal Vector L2 compaction plan omitting VectorClusterMetricType must fail closed with ErrDataIntegrity,
	// whereas a pure-NULL G_special L2 compaction plan without VectorClusterMetricType succeeds.
	missingMetricPlan := &datapb.CompactionPlan{
		PlanID:             901,
		Type:               datapb.CompactionType_MixCompaction,
		Channel:            "ch",
		ClusteringKeyField: vecField.GetFieldID(),
		Schema:             vecSchema,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: 1, PartitionID: 2, SegmentID: 10, ClusterGroupId: 7},
		},
	}
	_, err := newCompactionL2DeleteDeltaTracker(missingMetricPlan, 1, 2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	specialOnlyPlan := &datapb.CompactionPlan{
		PlanID:                902,
		Type:                  datapb.CompactionType_MixCompaction,
		Channel:               "ch",
		ClusteringKeyField:    vecField.GetFieldID(),
		SpecialClusterGroupId: 700,
		Schema:                vecSchema,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: 1, PartitionID: 2, SegmentID: 11, ClusterGroupId: 700},
		},
	}
	tr, err := newCompactionL2DeleteDeltaTracker(specialOnlyPlan, 1, 2)
	require.NoError(t, err)
	require.NotNil(t, tr)
	require.Nil(t, tr.deltaAcc)

	// 2. PR-1 F3 defense-in-depth: Legacy ClusteringCompaction on a Bool clustering key must reject with ErrIllegalCompactionPlan instead of panicking.
	boolSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "flag", DataType: schemapb.DataType_Bool, IsClusteringKey: true},
		},
	}
	legacyBoolPlan := &datapb.CompactionPlan{
		PlanID:             903,
		Type:               datapb.CompactionType_ClusteringCompaction,
		Channel:            "ch",
		ClusteringKeyField: 101,
		Schema:             boolSchema,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: 1, PartitionID: 2, SegmentID: 12},
		},
	}
	require.NotPanics(t, func() {
		_, cErr := NewClusteringCompactionTask(ctx, binlogio.NewBinlogIO(cm), legacyBoolPlan, params).Compact()
		require.ErrorIs(t, cErr, merr.ErrIllegalCompactionPlan)
	})

	// 3. F11: mergeSortMultipleSegments closes opened segment readers cleanly when ComposeDeleteFromDeltalogs fails.
	writeSortedSeg := func(segID int64, keys []int64) *datapb.CompactionSegmentBinlogs {
		w, wErr := storage.NewBinlogRecordWriter(
			ctx, 1, 2, segID, vecSchema, allocator.NewLocalAllocator(segID*100, segID*100+99), 1<<20, 10,
			storage.WithVersion(storage.StorageV2),
			storage.WithStorageConfig(cfg),
			storage.WithUploader(cm.MultiWrite),
		)
		require.NoError(t, wErr)
		vals := make([]*storage.Value, 0, len(keys))
		for _, pk := range keys {
			v := fixture.genTestValue(pk)
			vals = append(vals, v)
		}
		rec, sErr := storage.ValueSerializer(vals, vecSchema)
		require.NoError(t, sErr)
		require.NoError(t, w.Write(rec))
		rec.Release()
		require.NoError(t, w.Close())
		fields, _, _, manifest, _ := w.GetLogs()
		return &datapb.CompactionSegmentBinlogs{
			CollectionID:   1,
			PartitionID:    2,
			SegmentID:      segID,
			InsertChannel:  "ch",
			StorageVersion: storage.StorageV2,
			FieldBinlogs:   storage.SortFieldBinlogs(fields),
			Manifest:       manifest,
			IsSorted:       true,
		}
	}
	seg1 := writeSortedSeg(801, []int64{1, 3})
	seg2 := writeSortedSeg(802, []int64{2, 4})
	seg2.Deltalogs = []*datapb.FieldBinlog{{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{{LogID: 9999, LogPath: path.Join(root, "delta_log/1/2/802/missing_deltalog")}},
	}}
	mergePlan := &datapb.CompactionPlan{
		PlanID:                 904,
		Type:                   datapb.CompactionType_MixCompaction,
		Channel:                "ch",
		Schema:                 vecSchema,
		TotalRows:              4,
		MaxSize:                1 << 20,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 950, End: 960},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 9500, End: 9600},
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{seg1, seg2},
	}
	_, err = NewMixCompactionTask(ctx, binlogio.NewBinlogIO(cm), cm, mergePlan, params, []int64{100}).Compact()
	require.Error(t, err)
}

func TestCompactorGen2Regressions(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	bio := binlogio.NewBinlogIO(cm)
	params := compaction.GenParams()
	params.StorageVersion = storage.StorageV2
	params.StorageConfig = cfg

	// 1. F2: Legacy ClusteringCompaction carrying an owned Int64 L2 segment must fail closed.
	int64Schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true, Nullable: true},
		},
	}
	legacyOwnedScalarPlan := &datapb.CompactionPlan{
		PlanID:             1101,
		Type:               datapb.CompactionType_ClusteringCompaction,
		Channel:            "ch",
		ClusteringKeyField: 101,
		Schema:             int64Schema,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: 1, PartitionID: 2, SegmentID: 55, ClusterGroupId: 500, ClusterSnapshotVersion: 1},
		},
	}
	_, err := NewClusteringCompactionTask(ctx, bio, legacyOwnedScalarPlan, params).Compact()
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)

	// 2. F1: CMEK fail-closed on ClusterShuffleCompaction, L2 delete delta tracker, and twoTierCoarseSpiller.
	cmekKV := []*commonpb.KeyValuePair{{Key: "ez_id", Value: "1"}}
	cmekShufflePlan := &datapb.CompactionPlan{
		PlanID:             1102,
		Type:               datapb.CompactionType_ClusterShuffleCompaction,
		Channel:            "ch",
		ClusteringKeyField: 101,
		Schema:             int64Schema,
		PluginContext:      cmekKV,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: 1, PartitionID: 2, SegmentID: 56},
		},
	}
	_, err = NewClusterShuffleCompactionTask(ctx, bio, cmekShufflePlan, params).Compact()
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	cmekMixL2Plan := &datapb.CompactionPlan{
		PlanID:             1103,
		Type:               datapb.CompactionType_MixCompaction,
		Channel:            "ch",
		ClusteringKeyField: 101,
		Schema:             int64Schema,
		PluginContext:      cmekKV,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: 1, PartitionID: 2, SegmentID: 57, ClusterGroupId: 500},
		},
	}
	_, err = newCompactionL2DeleteDeltaTracker(cmekMixL2Plan, 1, 2)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	spillBlockedPath := filepath.Join(root, "blocked_cmek_spill.arrow")
	cmekSpiller := newTwoTierCoarseSpiller(spillBlockedPath, int64Schema, false)
	cmekSpiller.cmekEnabled = true
	valOne, err := storage.ValueSerializer([]*storage.Value{{
		PK:        storage.NewInt64PrimaryKey(1),
		Timestamp: 1000,
		Value:     map[int64]any{common.RowIDField: int64(1), common.TimeStampField: int64(1000), 100: int64(1), 101: int64(10)},
	}}, int64Schema)
	require.NoError(t, err)
	defer valOne.Release()
	require.ErrorIs(t, cmekSpiller.AppendRow(valOne, 0, 500, 0), merr.ErrParameterInvalid)
	_, statErr := os.Stat(spillBlockedPath)
	require.True(t, os.IsNotExist(statErr), "CMEK spiller must never create plaintext file on disk")

	// 3. F7 & F22 (part 1): twoTierCoarseSpiller normalizes TEXT column across flushes
	//    (Flush 1 = all-NULL TEXT + L2 clusterRecord wrapper; Flush 2 = non-null UTF-8 TEXT) without panic.
	textSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
			},
			{
				FieldID:    102,
				Name:       "doc_text",
				DataType:   schemapb.DataType_Text,
				Nullable:   true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}},
			},
		},
	}
	spillTextPath := filepath.Join(root, "text_twotier_spill.arrow")
	textSpiller := newTwoTierCoarseSpiller(spillTextPath, textSchema, true)

	nullTextRec, err := storage.ValueSerializer([]*storage.Value{{
		PK:        storage.NewInt64PrimaryKey(1),
		Timestamp: 1000,
		Value: map[int64]any{
			common.RowIDField:     int64(1),
			common.TimeStampField: int64(1000),
			100:                   int64(1),
			101:                   []float32{1, 0},
			102:                   nil,
		},
	}}, textSchema)
	require.NoError(t, err)
	defer nullTextRec.Release()

	// Wrap as L2 *storage.clusterRecord to verify AppendRow strips source ClusterIDs cleanly (F22).
	wrappedL2Rec, err := storage.WithRecordVectorClusterData(nullTextRec, &storage.VectorClusterRecordData{
		FieldID: 101,
		GroupID: 77,
		Stats:   storage.VectorClusterStats{ClusterIDs: []int32{3}},
	})
	require.NoError(t, err)
	require.NoError(t, textSpiller.AppendRow(wrappedL2Rec, 0, 10, 1))
	// Also append an unclustered L1 row into the same batch before Flush 1: must not fail "cannot combine clustered and ordinary rows"!
	require.NoError(t, textSpiller.AppendRow(nullTextRec, 0, 10, 1))
	require.NoError(t, textSpiller.flushLocked())

	utf8TextRec, err := storage.ValueSerializer([]*storage.Value{{
		PK:        storage.NewInt64PrimaryKey(2),
		Timestamp: 1001,
		Value: map[int64]any{
			common.RowIDField:     int64(2),
			common.TimeStampField: int64(1001),
			100:                   int64(2),
			101:                   []float32{0, 1},
			102:                   "hello-utf8-batch-2",
		},
	}}, textSchema)
	require.NoError(t, err)
	defer utf8TextRec.Release()
	require.NoError(t, textSpiller.AppendRow(utf8TextRec, 0, 10, 2))
	// Flush 3 with all-NULL again after UTF-8 flush to cover both directions!
	require.NoError(t, textSpiller.AppendRow(nullTextRec, 0, 10, 1))
	require.NoError(t, textSpiller.flushLocked())
	require.NoError(t, textSpiller.FlushAndSeal())

	spillFile, err := os.Open(spillTextPath)
	require.NoError(t, err)
	defer spillFile.Close()
	ipcRdr, err := ipc.NewFileReader(spillFile)
	require.NoError(t, err)
	defer ipcRdr.Close()
	require.Equal(t, 2, ipcRdr.NumRecords())
	b0, err := ipcRdr.Record(0)
	require.NoError(t, err)
	textCol0 := b0.Column(4).(*array.String)
	require.True(t, textCol0.IsNull(0))
	require.True(t, textCol0.IsNull(1))
	b1, err := ipcRdr.Record(1)
	require.NoError(t, err)
	textCol1 := b1.Column(4).(*array.String)
	require.False(t, textCol1.IsNull(0))
	require.Equal(t, "hello-utf8-batch-2", textCol1.Value(0))
	require.True(t, textCol1.IsNull(1))

	// 4. F22 (part 2): drainTwoTierCoarseBucket error unwind aborts buffers WITHOUT flushing orphan segments.
	abortDir := filepath.Join(root, "abort_orphan_check")
	abortCfg := &indexpb.StorageConfig{StorageType: "local", RootPath: abortDir}
	abortCM := storage.NewLocalChunkManager(objectstorage.RootPath(abortDir))
	abortBio := binlogio.NewBinlogIO(abortCM)
	abortParams := compaction.GenParams()
	abortParams.StorageVersion = storage.StorageV2
	abortParams.StorageConfig = abortCfg

	abortSpillPath := filepath.Join(root, "abort_spill.arrow")
	abortSpiller := newTwoTierCoarseSpiller(abortSpillPath, textSchema, false)
	// Row 0 routes to valid group 10 (buffered in byGID[10]); Row 1 routes to unknown group 999 (triggers error unwind).
	require.NoError(t, abortSpiller.AppendRow(utf8TextRec, 0, 10, 1))
	require.NoError(t, abortSpiller.AppendRow(utf8TextRec, 0, 999, 1))
	require.NoError(t, abortSpiller.FlushAndSeal())

	abortTask := &clusteringCompactionTask{
		ctx:                ctx,
		binlogIO:           abortBio,
		segIDAlloc:         allocator.NewLocalAllocator(8000, 8100),
		logIDAlloc:         allocator.NewLocalAllocator(80000, 81000),
		collectionID:       1,
		partitionID:        2,
		clusteringKeyField: textSchema.Fields[3],
		primaryKeyField:    textSchema.Fields[2],
		compactionParams:   abortParams,
		memoryLimit:        1 << 30,
		bufferSize:         1 << 20,
		writtenRowNum:      NewClusteringCompactionTask(ctx, abortBio, nil, abortParams).writtenRowNum,
		plan: &datapb.CompactionPlan{
			PlanID:         1104,
			Channel:        "ch",
			Schema:         textSchema,
			MaxSize:        1 << 20,
			MaxSegmentRows: 1000,
		},
		stable: &stableMapping{
			isScalar:        false,
			snapshotVersion: 1,
			coarseGroups:    [][]int64{{10}},
		},
	}
	_, err = abortTask.drainTwoTierCoarseBucket(ctx, 0, abortSpiller, 101)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, dirStatErr := os.Stat(abortDir)
	require.True(t, os.IsNotExist(dirStatErr), "failed drainTwoTierCoarseBucket must not flush or upload orphan segments")

	// 5. F8: 1e-25 tiny nonzero COSINE vector routes to its true directional centroid ({0, 1} in group 20)
	//    both in exactLinearScanWritableSlotCompactor and end-to-end HeadIndex ClusterShuffleCompaction!
	require.Equal(t, 1, exactLinearScanWritableSlotCompactor(
		[]float32{0, 1e-25}, []float32{1, 0, 0, 1}, 2, "COSINE", nil, 2,
	))

	cosSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
			},
		},
	}
	cosScope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101}
	cosRef := buildVectorSnapshotFixture(
		t, ctx, cm, root, cosScope, schemapb.DataType_FloatVector, "COSINE", 2, 1,
		[]*clusteringpb.GroupState{
			{GroupId: 10, TotalCentroids: 1},
			{GroupId: 20, TotalCentroids: 1},
		},
		[]clusterutil.CentroidRow{
			{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{1, 0}},
			{GroupID: 20, ClusterLocalID: 1, Centroid: []float32{0, 1}},
		},
	)
	wTiny, err := storage.NewBinlogRecordWriter(
		ctx, 1, 2, 910, cosSchema, allocator.NewLocalAllocator(91000, 91099), 1<<20, 10,
		storage.WithVersion(storage.StorageV2),
		storage.WithStorageConfig(cfg),
		storage.WithUploader(cm.MultiWrite),
	)
	require.NoError(t, err)
	recTiny, err := storage.ValueSerializer([]*storage.Value{{
		PK:        storage.NewInt64PrimaryKey(77),
		Timestamp: 2000,
		Value: map[int64]any{
			common.RowIDField:     int64(77),
			common.TimeStampField: int64(2000),
			100:                   int64(77),
			101:                   []float32{0, 1e-25},
		},
	}}, cosSchema)
	require.NoError(t, err)
	require.NoError(t, wTiny.Write(recTiny))
	recTiny.Release()
	require.NoError(t, wTiny.Close())
	tinyFields, _, _, tinyManifest, _ := wTiny.GetLogs()
	tinySeg := &datapb.CompactionSegmentBinlogs{
		CollectionID:   1,
		PartitionID:    2,
		SegmentID:      910,
		InsertChannel:  "ch",
		StorageVersion: storage.StorageV2,
		Level:          datapb.SegmentLevel_L1,
		FieldBinlogs:   storage.SortFieldBinlogs(tinyFields),
		Manifest:       tinyManifest,
	}
	tinyPlan := &datapb.CompactionPlan{
		PlanID:                 1105,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		Channel:                "ch",
		ClusteringKeyField:     101,
		Schema:                 cosSchema,
		MaxSize:                1 << 20,
		MaxSegmentRows:         100,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 920, End: 930},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 92000, End: 93000},
		RouteSnapshot:          cosRef,
		SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{tinySeg},
	}
	tinyRes, err := NewClusterShuffleCompactionTask(ctx, bio, tinyPlan, params).Compact()
	require.NoError(t, err)
	require.Len(t, tinyRes.GetSegments(), 1)
	require.EqualValues(t, 20, tinyRes.GetSegments()[0].GetClusterGroupId(), "1e-25 vector [0, 1e-25] must route to [0, 1] group 20, not [1, 0] group 10")
	require.Greater(t, tinyRes.GetClusterDeltaLogId(), int64(0))

	// 6. F21: Scalar NULL row with scalarNullGID == 0 (no contains_null group) fails closed in both unsorted and sorted Shuffle.
	scalarScope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101}
	noNullGroups, noNullRanges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Int64, []any{int64(10), int64(20), int64(30), int64(40)}, 2, 500, false,
	)
	require.NoError(t, err)
	noNullPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 1, 2, "ch", 101, 1, 1, "att_nonull")
	noNullSnap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scalarScope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups:         noNullGroups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: noNullRanges}},
	})
	require.NoError(t, err)
	noNullRaw, err := noNullSnap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, noNullPath, noNullRaw))
	noNullRef := &clusteringpb.ClusterSnapshotRef{Scope: scalarScope, Version: 1, Path: noNullPath}

	for _, sorted := range []bool{false, true} {
		segID := int64(940)
		if sorted {
			segID = 941
		}
		wNull, wErr := storage.NewBinlogRecordWriter(
			ctx, 1, 2, segID, int64Schema, allocator.NewLocalAllocator(segID*100, segID*100+99), 1<<20, 10,
			storage.WithVersion(storage.StorageV2),
			storage.WithStorageConfig(cfg),
			storage.WithUploader(cm.MultiWrite),
		)
		require.NoError(t, wErr)
		recNull, sErr := storage.ValueSerializer([]*storage.Value{{
			PK:        storage.NewInt64PrimaryKey(1),
			Timestamp: 3000,
			Value: map[int64]any{
				common.RowIDField:     int64(1),
				common.TimeStampField: int64(3000),
				100:                   int64(1),
				101:                   nil,
			},
		}}, int64Schema)
		require.NoError(t, sErr)
		require.NoError(t, wNull.Write(recNull))
		recNull.Release()
		require.NoError(t, wNull.Close())
		flds, _, _, mf, _ := wNull.GetLogs()
		nullSeg := &datapb.CompactionSegmentBinlogs{
			CollectionID:   1,
			PartitionID:    2,
			SegmentID:      segID,
			InsertChannel:  "ch",
			StorageVersion: storage.StorageV2,
			Level:          datapb.SegmentLevel_L1,
			IsSorted:       sorted,
			FieldBinlogs:   storage.SortFieldBinlogs(flds),
			Manifest:       mf,
		}
		nullPlan := &datapb.CompactionPlan{
			PlanID:                 1106 + segID,
			Type:                   datapb.CompactionType_ClusterShuffleCompaction,
			Channel:                "ch",
			ClusteringKeyField:     101,
			Schema:                 int64Schema,
			MaxSize:                1 << 20,
			MaxSegmentRows:         100,
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: segID * 10, End: segID*10 + 10},
			PreAllocatedLogIDs:     &datapb.IDRange{Begin: segID * 1000, End: segID*1000 + 100},
			RouteSnapshot:          noNullRef,
			SegmentBinlogs:         []*datapb.CompactionSegmentBinlogs{nullSeg},
		}
		_, cErr := NewClusterShuffleCompactionTask(ctx, bio, nullPlan, params).Compact()
		require.ErrorIs(t, cErr, merr.ErrDataIntegrity, "sorted=%v must fail closed when scalarNullGID==0", sorted)
	}
}
