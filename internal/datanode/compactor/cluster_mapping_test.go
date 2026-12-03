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
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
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
)

func writeMappingAssignments(t *testing.T, cfg *indexpb.StorageConfig, key string, keys []int64) {
	t.Helper()
	schema := storage.AssignmentSchema()
	w, err := packed.NewPackedWriter([]string{key}, schema, 1024, 0, []storagecommon.ColumnGroup{{Columns: []int{0, 1}}}, cfg, nil)
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for _, pk := range keys {
		b.Field(0).(*array.Uint32Builder).Append(uint32(pk % 2))
		b.Field(1).(*array.Float32Builder).Append(float32(pk))
	}
	r := b.NewRecord()
	defer r.Release()
	require.NoError(t, w.WriteRecordBatch(r))
	require.NoError(t, w.Close())
}

func TestShuffleMappingAccumulatesDriftPartialAndPreservesStatsThroughSortAndMix(t *testing.T) {
	for _, v := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		t.Run(fmt.Sprintf("V%d", v), func(t *testing.T) { testFinalRowsThroughSort(t, v) })
	}
}

func testFinalRowsThroughSort(t *testing.T, version int64) {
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
	params.StorageVersion = version
	params.StorageConfig = cfg
	params.SegmentMaxRows = 3
	fixture := &MultiSegmentWriterSuite{}
	schema := fixture.genSimpleSchema()
	field := schema.Fields[len(schema.Fields)-1]
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, FieldId: field.FieldID, Channel: "ch"}

	attemptPrefix := metautil.ClusterAttemptPrefix(root, 19, 1)
	centroidsStats := &clusteringpb.ClusteringCentroidsStats{
		Centroids: []*schemapb.VectorField{
			{Dim: 4, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{0, 0, 0, 0}}}},
			{Dim: 4, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{10, 0, 0, 0}}}},
		},
	}
	centroidsBlob, err := proto.Marshal(centroidsStats)
	require.NoError(t, err)
	centroidsPath := attemptPrefix + "centroids"
	headPath := attemptPrefix + "head/fixture"
	countsPath := attemptPrefix + "cluster_counts"
	countsBlob, err := clusterutil.MarshalClusterCounts([]int64{4, 0})
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, centroidsPath, centroidsBlob))
	require.NoError(t, cm.Write(ctx, headPath, []byte("head")))
	require.NoError(t, cm.Write(ctx, countsPath, countsBlob))

	snapshot := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:     1,
		Scope:             scope,
		Version:           9,
		MetricType:        "L2",
		DataType:          field.DataType,
		Dim:               4,
		ClusterIds:        []int64{101, 202},
		ClusterGroupIds:   []int64{7, 7},
		CentroidsFile:     centroidsPath,
		CentroidsFileSize: int64(len(centroidsBlob)),
		HeadIndexFiles:    []string{headPath},
		HeadIndexVersion:  1,
		HeadIndexParams:   map[string]string{"index_type": "FLAT"},
		ClusterCountFile:  countsPath,
	}
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 9, Path: metautil.BuildClusterStatsSnapshotPath(root, 1, 2, "ch", 102, 9)}
	descriptor, err := clusterutil.NewSnapshot(snapshot)
	require.NoError(t, err)
	blob, err := descriptor.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, ref.Path, blob))

	analyzeResultPath := metautil.BuildClusterAnalyzeResultPath(root, 11, 1)
	driftPartialPath := ""
	if backend != "" {
		driftPartialPath = metautil.BuildClusterDriftPartialPath(root, 22, 1)
	}
	plan := &datapb.CompactionPlan{
		PlanID:                  22,
		Type:                    datapb.CompactionType_ClusteringCompaction,
		Channel:                 "ch",
		ClusteringKeyField:      102,
		Schema:                  schema,
		MaxSize:                 1 << 20,
		MaxSegmentRows:          3,
		CollectionTtl:           int64(2 * time.Hour),
		PreAllocatedSegmentIDs:  &datapb.IDRange{Begin: 100, End: 200},
		PreAllocatedLogIDs:      &datapb.IDRange{Begin: 1000, End: 3000},
		AnalyzeResultPath:       analyzeResultPath,
		AnalyzeMode:             clusteringpb.AnalyzeMode_AssignOnly,
		ClusterMappingSnapshot:  ref,
		ClusterDriftPartialPath: driftPartialPath,
	}
	now := time.Now()
	// Seg 3 (L1): keys {5, 4(expired? no, 90m < 2h, wait: Sort has TTL 1h!), 3(expired 3h), 2}
	// Seg 4 (L2): keys {8, 7(deleted), 6, 1}, all originally in cluster 101 (offset 0).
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
		plan.AnalyzeSegmentIds = append(plan.AnalyzeSegmentIds, id)
		assignPath := metautil.BuildClusterAssignmentPath(analyzeResultPath, 1, 2, 102, id)
		writeMappingAssignments(t, cfg, assignPath, keys)
	}
	mapper := NewClusteringCompactionTask(ctx, binlogio.NewBinlogIO(cm), plan, params)
	result, err := mapper.Compact()
	require.NoError(t, err)
	require.Len(t, result.GetSegments(), 2)

	// Verify online DriftPartial (MCDP):
	// Surviving L1 in mapping (TTL=2h): pk=5 (off=1), pk=4 (off=0), pk=2 (off=0) ->
	// offset 0: count=2, sum=[6,0,0,0]; offset 1: count=1, sum=[5,0,0,0].
	// L2 input (4 rows originally at offset 0): pk=7 deleted (-1 at off 0),
	// pk=8 -> off 0, pk=6 -> off 0, pk=1 -> off 1 => net L2 deltas: off 0: -2, off 1: +1!
	if driftPartialPath != "" {
		driftBytes, err := cm.Read(ctx, driftPartialPath)
		require.NoError(t, err)
		partial, err := clusterutil.UnmarshalDriftPartial(driftBytes, 2, 4)
		require.NoError(t, err)
		require.Equal(t, []uint32{0, 1}, partial.Offsets)
		require.Equal(t, []uint64{2, 1}, partial.Counts)
		require.Equal(t, []float64{6, 0, 0, 0, 5, 0, 0, 0}, partial.Sums)
		require.Equal(t, map[uint32]int64{0: -2, 1: 1}, partial.L2CountDeltas)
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
		require.Positive(t, s.ClusterGroupId)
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
				cluster := snapshot.ClusterIds[pk%2]
				require.Equal(t, cluster, d.Stats.ClusterIDs[n])
				require.Equal(t, float32(pk), d.Stats.Distances[n])
			}
		}
		require.NoError(t, reader.Close())
	}
	require.Equal(t, map[int64]bool{1: true, 2: true, 5: true, 6: true, 8: true}, seen)

	// Run the ordinary Mix entry point on the published successors.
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
	}
	mixed, err := NewMixCompactionTask(ctx, binlogio.NewBinlogIO(cm), cm, mixPlan, params, []int64{100}).Compact()
	require.NoError(t, err)
	require.NotEmpty(t, mixed.Segments)
	var total int
	for _, s := range mixed.Segments {
		require.Positive(t, s.ClusterGroupId)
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
				require.Equal(t, snapshot.ClusterIds[pk%2], d.Stats.ClusterIDs[i])
				require.Equal(t, float32(pk), d.Stats.Distances[i])
				total++
			}
		}
		require.NoError(t, rr.Close())
	}
	require.Equal(t, 5, total)
}
