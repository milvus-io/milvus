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

package index

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func readScalarSample(t *testing.T, cm storage.ChunkManager, vec *clusteringpb.VectorClusterSpec) *segcorepb.InsertRecord {
	t.Helper()
	data, err := cm.Read(context.Background(), vec.GetScalarSampleFile())
	require.NoError(t, err)
	require.Equal(t, vec.GetScalarSampleFileSize(), int64(len(data)))
	dec, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(clusterutil.MaxScalarSampleBytes))
	require.NoError(t, err)
	defer dec.Close()
	bytes, err := dec.DecodeAll(data, nil)
	require.NoError(t, err)
	sample := &segcorepb.InsertRecord{}
	require.NoError(t, proto.Unmarshal(bytes, sample))
	require.Equal(t, int64(vec.GetScalarSampleRows()), sample.GetNumRows())
	return sample
}

func scalarSampleFixture(t *testing.T) (*clusterRefreshTask, *schemapb.CollectionSchema, *clusteringpb.ClusterStatsSnapshot) {
	t.Helper()
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	task := &clusterRefreshTask{req: &workerpb.ClusterRefreshRequest{StorageConfig: cfg}, cm: storage.NewLocalChunkManager(objectstorage.RootPath(root))}
	schema := &schemapb.CollectionSchema{Name: "scalar_sample", Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "tag", DataType: schemapb.DataType_Int64},
	}}
	md := &clusteringpb.ClusterStatsSnapshot{
		Version: 2, Scope: &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 102},
		Groups: []*clusteringpb.GroupState{{GroupId: 1, GroupTotalRows: 1024}},
		Spec:   &clusteringpb.ClusterStatsSnapshot_Vector{Vector: &clusteringpb.VectorClusterSpec{}},
	}
	return task, schema, md
}

func initialSampleFixture(t *testing.T, ver int64, sizes ...int) (storage.ChunkManager, *workerpb.AnalyzeRequest) {
	t.Helper()
	task, schema, md := scalarSampleFixture(t)
	schema.Fields[3] = &schemapb.FieldSchema{
		FieldID: 102, Name: "embedding", DataType: schemapb.DataType_FloatVector,
		IsClusteringKey: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
	}
	path := metautil.BuildClusterStatsSnapshotAttemptPath(task.cm.RootPath(), 10, 20, "ch", 102, 77, 1, "init")
	req := &workerpb.AnalyzeRequest{
		TaskID: 77, CollectionID: 10, PartitionID: 20, FieldID: 102, Schema: schema,
		FieldType: schemapb.DataType_FloatVector, Dim: 2, MetricType: "L2", ClusterGroupIdBegin: 10,
		StorageConfig: task.req.GetStorageConfig(), SegmentStats: make(map[int64]*indexpb.SegmentStats),
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: md.Scope, Version: 1, Path: path},
	}
	for i, rows := range sizes {
		id := int64(i + 1)
		seg := writeTestScalarSegment(t, context.Background(), task.cm, req.StorageConfig, ver, 10, 20, id, schema, 102, 113, rows,
			func(row int) any { return []float32{1, float32(row)} })
		if ver == storage.StorageV3 {
			seg.FieldBinlogs = nil
		} else {
			require.NoError(t, binlog.CompressFieldBinlogs(seg.FieldBinlogs))
		}
		req.Segments = append(req.Segments, seg)
		req.SegmentStats[id] = &indexpb.SegmentStats{ID: id, NumRows: int64(rows), ManifestPath: seg.GetManifest()}
	}
	return task.cm, req
}

func TestInitScalarSampleBeforeFirstRefresh(t *testing.T) {
	ctx := context.Background()
	for _, ver := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		t.Run(fmt.Sprintf("storage_%d", ver), func(t *testing.T) {
			cm, req := initialSampleFixture(t, ver, 1024, 3072)
			req.Segments[0], req.Segments[1] = req.Segments[1], req.Segments[0]
			original := proto.Clone(req)
			ref, _, err := buildInitialVectorClusterSnapshot(ctx, cm, req, []float32{1, 0}, []int32{0}, 2)
			require.NoError(t, err)
			require.True(t, proto.Equal(original, req))
			blob, err := cm.Read(ctx, ref.GetPath())
			require.NoError(t, err)
			snap, err := clusterutil.UnmarshalSnapshot(blob)
			require.NoError(t, err)
			md := snap.Metadata()
			require.EqualValues(t, 1, md.GetVersion())
			require.Zero(t, md.GetGroups()[0].GetGroupTotalRows())
			prefix, ok := metautil.ClusterSnapshotDirFromPath(ref.GetPath())
			require.True(t, ok)
			require.Equal(t, prefix+metautil.ClusterScalarSampleFile, md.GetVector().GetScalarSampleFile())
			sample := readScalarSample(t, cm, md.GetVector())
			require.Len(t, sample.FieldsData, 1)
			keys := sample.FieldsData[0].GetScalars().GetLongData().GetData()
			require.Len(t, keys, 512)
			for i, key := range keys {
				// 1,024 and 3,072 L1 rows get 128 and 384 samples, one per 8 physical rows.
				if i < 128 {
					require.EqualValues(t, 1, key/1_000_000)
					require.EqualValues(t, i, key%1_000_000/8)
				} else {
					require.EqualValues(t, 2, key/1_000_000)
					require.EqualValues(t, i-128, key%1_000_000/8)
				}
			}
		})
	}
}

func TestInitScalarSampleVisibilityAndConfig(t *testing.T) {
	ctx := context.Background()
	cm, req := initialSampleFixture(t, storage.StorageV1, 4)
	delta, err := storage.NewDeleteCodec().Serialize(10, 20, 1, storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1_000_001)}, []uint64{2000}))
	require.NoError(t, err)
	path := cm.RootPath() + "/delete"
	require.NoError(t, cm.Write(ctx, path, delta.Value))
	req.Segments[0].Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 1}}}}
	draw := func(name string) *clusteringpb.VectorClusterSpec {
		t.Helper()
		md := &clusteringpb.ClusterStatsSnapshot{
			Scope: req.GetCandidateSnapshot().GetScope(), Version: 1, AnalyzeVersion: 77,
			Spec: &clusteringpb.ClusterStatsSnapshot_Vector{Vector: &clusteringpb.VectorClusterSpec{}},
		}
		require.NoError(t, writeInitialScalarSample(ctx, cm, req, md, cm.RootPath()+"/"+name+"/"))
		return md.GetVector()
	}
	sample := readScalarSample(t, cm, draw("deleted"))
	require.Equal(t, []int64{1_000_000, 1_000_002, 1_000_003}, sample.FieldsData[0].GetScalars().GetLongData().GetData())
	req.CollectionTtlSeconds = 60
	require.Empty(t, draw("expired").GetScalarSampleFile())
	req.Segments[0].CommitTimestamp = tsoutil.ComposeTSByTime(time.Now())
	require.EqualValues(t, 4, draw("imported").GetScalarSampleRows())

	pt := paramtable.Get()
	ratio := pt.DataCoordCfg.ClusterIndexVectorScalarSampleRatio.Key
	t.Cleanup(func() { pt.Reset(ratio) })
	require.NoError(t, pt.Save(ratio, "0.5"))
	require.EqualValues(t, 2, draw("half").GetScalarSampleRows())
	require.NoError(t, pt.Save(ratio, "0"))
	require.Empty(t, draw("disabled").GetScalarSampleFile())
}

func TestInitScalarSampleRejectsInconsistentInputs(t *testing.T) {
	cm, req := initialSampleFixture(t, storage.StorageV1, 4, 4)
	md := &clusteringpb.ClusterStatsSnapshot{Scope: req.GetCandidateSnapshot().GetScope(), Version: 1}
	for _, change := range []func(*workerpb.AnalyzeRequest){
		func(r *workerpb.AnalyzeRequest) { r.Segments = r.Segments[:1] },
		func(r *workerpb.AnalyzeRequest) { r.Segments[1] = r.Segments[0] },
		func(r *workerpb.AnalyzeRequest) { r.Segments[0].PartitionID++ },
		func(r *workerpb.AnalyzeRequest) { r.SegmentStats[1].ManifestPath = "changed" },
	} {
		bad := proto.Clone(req).(*workerpb.AnalyzeRequest)
		change(bad)
		require.ErrorIs(t, writeInitialScalarSample(context.Background(), cm, bad, md, ""), merr.ErrDataIntegrity)
	}
}

func TestInitScalarSamplePublication(t *testing.T) {
	ctx := context.Background()
	cm, req := initialSampleFixture(t, storage.StorageV1, 4)
	probe := &scalarSampleStorageProbe{ChunkManager: cm, failWrite: true}
	ref, _, err := buildInitialVectorClusterSnapshot(ctx, probe, req, []float32{1, 0}, []int32{0}, 2)
	require.ErrorIs(t, err, merr.ErrIoFailed)
	require.Nil(t, ref)
	exists, err := cm.Exist(ctx, req.GetCandidateSnapshot().GetPath())
	require.NoError(t, err)
	require.False(t, exists)

	// A legacy vector Init request has only training inputs.
	req.Segments = nil
	req.CandidateSnapshot.Path = metautil.BuildClusterStatsSnapshotAttemptPath(cm.RootPath(), 10, 20, "ch", 102, 77, 1, "legacy")
	ref, _, err = buildInitialVectorClusterSnapshot(ctx, probe, req, []float32{1, 0}, []int32{0}, 2)
	require.NoError(t, err)
	require.NotNil(t, ref)
}

func TestRefreshScalarSampleAcrossStorageVersions(t *testing.T) {
	for _, ver := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		t.Run(fmt.Sprintf("v%d", ver), func(t *testing.T) {
			ctx := context.Background()
			task, schema, md := scalarSampleFixture(t)
			schema.Fields[3] = &schemapb.FieldSchema{FieldID: 101, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true}
			segments := make(map[int64][]*datapb.CompactionSegmentBinlogs)
			md.Groups = append(md.Groups, &clusteringpb.GroupState{GroupId: 2, GroupTotalRows: 3072})
			for i, g := range md.Groups {
				id := int64(i + 1)
				seg := writeTestScalarSegment(t, ctx, task.cm, task.req.GetStorageConfig(), ver, 10, 20, id, schema, 101, 113, int(g.GetGroupTotalRows()), func(row int) any {
					return []byte(fmt.Sprintf(`{"row":%d}`, row))
				})
				seg.VectorClusterLogs = []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{EntriesNum: g.GetGroupTotalRows()}}}}
				segments[g.GetGroupId()] = []*datapb.CompactionSegmentBinlogs{seg}
			}
			schema.Fields = append(schema.Fields,
				&schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true},
				&schemapb.FieldSchema{FieldID: 103, Name: "vec2", DataType: schemapb.DataType_SparseFloatVector},
				&schemapb.FieldSchema{FieldID: 104, Name: "text", DataType: schemapb.DataType_Text},
			)
			probe := &scalarSampleStorageProbe{ChunkManager: task.cm}
			task.cm = probe
			prefix := task.cm.RootPath() + "/sample/"
			require.NoError(t, task.writeScalarSample(ctx, md, prefix, schema, segments, time.Now()))
			if ver == storage.StorageV2 {
				require.Positive(t, probe.rangeReads.Load())
			}
			require.Equal(t, prefix+metautil.ClusterScalarSampleFile, md.GetVector().GetScalarSampleFile())
			sample := readScalarSample(t, task.cm, md.GetVector())
			require.EqualValues(t, 512, sample.NumRows)
			require.Len(t, sample.FieldsData, 2)
			require.EqualValues(t, 100, sample.FieldsData[0].FieldId)
			require.True(t, sample.FieldsData[1].GetIsDynamic())
			keys := sample.FieldsData[0].GetScalars().GetLongData().GetData()
			json := sample.FieldsData[1].GetScalars().GetJsonData().GetData()
			require.Len(t, keys, 512)
			require.Len(t, json, 512)
			for i, key := range keys {
				if i < 128 {
					require.EqualValues(t, 1, key/1_000_000)
				} else {
					require.EqualValues(t, 2, key/1_000_000)
				}
				require.Equal(t, fmt.Sprintf(`{"row":%d}`, key%1_000_000), string(json[i]))
				if i > 0 {
					require.Greater(t, key, keys[i-1])
				}
			}
			require.Greater(t, keys[127], int64(1_000_990))
			t.Logf("storage version %d: %d aligned rows, %d compressed bytes", ver, sample.NumRows, md.GetVector().GetScalarSampleFileSize())

			// Simulate an added nullable column on a segment written under an older schema.
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 105, Name: "later", DataType: schemapb.DataType_Bool, Nullable: true})
			next := proto.Clone(md).(*clusteringpb.ClusterStatsSnapshot)
			next.Spec = &clusteringpb.ClusterStatsSnapshot_Vector{Vector: &clusteringpb.VectorClusterSpec{}}
			require.NoError(t, task.writeScalarSample(ctx, next, task.cm.RootPath()+"/evolved/", schema, segments, time.Now()))
			evolved := readScalarSample(t, task.cm, next.GetVector())
			require.Len(t, evolved.FieldsData, 3)
			require.Equal(t, keys, evolved.FieldsData[0].GetScalars().GetLongData().GetData())
			require.Equal(t, make([]bool, 512), evolved.FieldsData[2].GetValidData())
		})
	}
}

func TestRefreshScalarSampleVisibility(t *testing.T) {
	ctx := context.Background()
	task, schema, md := scalarSampleFixture(t)
	now := time.Now()
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "tag"}}
	schema.Fields[3].Nullable = true
	schema.Fields[3].DataType = schemapb.DataType_Timestamptz
	seg := writeTestScalarSegment(t, ctx, task.cm, task.req.GetStorageConfig(), storage.StorageV1, 10, 20, 1, schema, 101, 4, 4, func(row int) any {
		if row == 0 {
			return now.Add(-time.Hour).UnixMicro()
		}
		if row == 2 {
			return nil
		}
		return now.Add(time.Hour).UnixMicro()
	})
	delta, err := storage.NewDeleteCodec().Serialize(10, 20, 1, storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1_000_001)}, []uint64{2000}))
	require.NoError(t, err)
	path := task.cm.RootPath() + "/delete"
	require.NoError(t, task.cm.Write(ctx, path, delta.Value))
	seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 1}}}}
	segs := map[int64][]*datapb.CompactionSegmentBinlogs{1: {seg}}
	clean := proto.Clone(md).(*clusteringpb.ClusterStatsSnapshot)
	require.NoError(t, task.writeScalarSample(ctx, md, task.cm.RootPath()+"/sample/", schema, segs, now))
	data := readScalarSample(t, task.cm, md.GetVector())
	require.Equal(t, []int64{1_000_002, 1_000_003}, data.FieldsData[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []bool{false, true}, data.FieldsData[1].GetValidData())

	task.req.CollectionTtlSeconds = 1
	require.NoError(t, task.writeScalarSample(ctx, clean, task.cm.RootPath()+"/expired/", schema, segs, now))
	require.Empty(t, clean.GetVector().GetScalarSampleFile())
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, task.writeScalarSample(canceled, clean, "", schema, segs, now), context.Canceled)
}

func TestRefreshScalarSampleSizeLimit(t *testing.T) {
	ctx := context.Background()
	value := strings.Repeat("x", 9000)

	// 1. Default 4 MiB budget: 512 rows * 9000 bytes (~4.6 MiB > 4 MiB) must retain the maximum rows within 4 MiB across V1/V2/V3.
	for _, sv := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		task, schema, md := scalarSampleFixture(t)
		schema.Fields[3].DataType = schemapb.DataType_VarChar
		seg := writeTestScalarSegment(t, ctx, task.cm, task.req.GetStorageConfig(), sv, 10, 20, 1, schema, 101, 50, 512, func(int) any { return value })
		prefix := task.cm.RootPath() + "/wide/"
		require.NoError(t, task.writeScalarSample(ctx, md, prefix, schema, map[int64][]*datapb.CompactionSegmentBinlogs{1: {seg}}, time.Now()))
		require.NotEmpty(t, md.GetVector().GetScalarSampleFile(), "storageVersion=%d", sv)
		require.LessOrEqual(t, md.GetVector().GetScalarSampleFileSize(), int64(clusterutil.DefaultScalarSampleBytes), "storageVersion=%d", sv)
		keptRows := md.GetVector().GetScalarSampleRows()
		require.Greater(t, keptRows, int32(400), "storageVersion=%d", sv)
		require.Less(t, keptRows, int32(512), "storageVersion=%d", sv)
		decoded := readScalarSample(t, task.cm, md.GetVector())
		require.Equal(t, int64(keptRows), decoded.GetNumRows(), "storageVersion=%d", sv)
		require.LessOrEqual(t, proto.Size(decoded), clusterutil.DefaultScalarSampleBytes, "storageVersion=%d", sv)
	}

	// 2. Configurable scalarSampleMaxBytes: increasing to 8 MiB retains all 512 wide rows; lowering to 64 KiB retains ~7 rows.
	pt := paramtable.Get()
	maxBytesKey := pt.DataCoordCfg.ClusterIndexVectorScalarSampleMaxBytes.Key
	t.Cleanup(func() { pt.Reset(maxBytesKey) })

	require.NoError(t, pt.Save(maxBytesKey, "8388608"))
	task8M, schema8M, md8M := scalarSampleFixture(t)
	schema8M.Fields[3].DataType = schemapb.DataType_VarChar
	seg8M := writeTestScalarSegment(t, ctx, task8M.cm, task8M.req.GetStorageConfig(), storage.StorageV2, 10, 20, 1, schema8M, 101, 50, 512, func(int) any { return value })
	require.NoError(t, task8M.writeScalarSample(ctx, md8M, task8M.cm.RootPath()+"/8m/", schema8M, map[int64][]*datapb.CompactionSegmentBinlogs{1: {seg8M}}, time.Now()))
	require.EqualValues(t, 512, md8M.GetVector().GetScalarSampleRows())

	require.NoError(t, pt.Save(maxBytesKey, "65536"))
	task64K, schema64K, md64K := scalarSampleFixture(t)
	schema64K.Fields[3].DataType = schemapb.DataType_VarChar
	seg64K := writeTestScalarSegment(t, ctx, task64K.cm, task64K.req.GetStorageConfig(), storage.StorageV2, 10, 20, 1, schema64K, 101, 50, 512, func(int) any { return value })
	require.NoError(t, task64K.writeScalarSample(ctx, md64K, task64K.cm.RootPath()+"/64k/", schema64K, map[int64][]*datapb.CompactionSegmentBinlogs{1: {seg64K}}, time.Now()))
	require.Greater(t, md64K.GetVector().GetScalarSampleRows(), int32(0))
	require.Less(t, md64K.GetVector().GetScalarSampleRows(), int32(10))
	require.LessOrEqual(t, proto.Size(readScalarSample(t, task64K.cm, md64K.GetVector())), 65536)
	require.NoError(t, pt.Reset(maxBytesKey))

	// 3. When even 1 row exceeds the configured byte budget, no scalar sample file is written.
	task, schema, md := scalarSampleFixture(t)
	schema.Fields[3].DataType = schemapb.DataType_VarChar
	oversizedRow := strings.Repeat("y", clusterutil.DefaultScalarSampleBytes+1024)
	seg := writeTestScalarSegment(t, ctx, task.cm, task.req.GetStorageConfig(), storage.StorageV1, 10, 20, 1, schema, 101, 10, 2, func(int) any { return oversizedRow })
	prefix := task.cm.RootPath() + "/single_oversized/"
	require.NoError(t, task.writeScalarSample(ctx, md, prefix, schema, map[int64][]*datapb.CompactionSegmentBinlogs{1: {seg}}, time.Now()))
	require.Empty(t, md.GetVector().GetScalarSampleFile())
	require.Zero(t, md.GetVector().GetScalarSampleRows())
	exists, err := task.cm.Exist(ctx, prefix+metautil.ClusterScalarSampleFile)
	require.NoError(t, err)
	require.False(t, exists)
}

// Probe the actual range reader and inject a failure specifically between
// head publication and writing the final snapshot descriptor.
type scalarSampleStorageProbe struct {
	storage.ChunkManager
	rangeReads atomic.Int64
	failWrite  bool
}

func (p *scalarSampleStorageProbe) ReadAt(ctx context.Context, file string, offset, length int64) ([]byte, error) {
	p.rangeReads.Add(1)
	return p.ChunkManager.ReadAt(ctx, file, offset, length)
}

func (p *scalarSampleStorageProbe) Write(ctx context.Context, file string, data []byte) error {
	if p.failWrite && strings.HasSuffix(file, metautil.ClusterScalarSampleFile) {
		return merr.ErrIoFailed
	}
	return p.ChunkManager.Write(ctx, file, data)
}

func TestRefreshScalarSamplePlan(t *testing.T) {
	task, _, md := scalarSampleFixture(t)
	ctx := context.Background()
	makeSeg := func(id, n int64) *datapb.CompactionSegmentBinlogs {
		return &datapb.CompactionSegmentBinlogs{SegmentID: id, FieldBinlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: n}}}}}
	}
	md.Groups = append(md.Groups, &clusteringpb.GroupState{GroupId: 2, GroupTotalRows: 1024, DisableVersion: 1},
		&clusteringpb.GroupState{GroupId: 3, GroupTotalRows: 1024, IsNullGroup: true},
		&clusteringpb.GroupState{GroupId: 4})
	small, large := makeSeg(1, 256), makeSeg(2, 768)
	segs := map[int64][]*datapb.CompactionSegmentBinlogs{1: {large, small}, 2: {makeSeg(3, 1024)}, 3: {makeSeg(4, 1024)}, 4: {makeSeg(5, 1024)}}
	plan, err := task.planScalarSample(ctx, md, segs)
	require.NoError(t, err)
	require.Len(t, plan, 2)
	require.Same(t, small, plan[0].seg)
	require.Len(t, plan[0].offsets, 128)
	require.Len(t, plan[1].offsets, 384)
	segs[1] = []*datapb.CompactionSegmentBinlogs{small, large}
	same, err := task.planScalarSample(ctx, md, segs)
	require.NoError(t, err)
	require.Equal(t, plan, same)
	md.Version++
	next, err := task.planScalarSample(ctx, md, segs)
	require.NoError(t, err)
	require.NotEqual(t, plan[0].offsets, next[0].offsets)
}

func TestScalarSampleConfig(t *testing.T) {
	task, _, md := scalarSampleFixture(t)
	pt := paramtable.Get()
	rows := pt.DataCoordCfg.ClusterIndexVectorScalarSampleRows.Key
	ratio := pt.DataCoordCfg.ClusterIndexVectorScalarSampleRatio.Key
	maxBytes := pt.DataCoordCfg.ClusterIndexVectorScalarSampleMaxBytes.Key
	t.Cleanup(func() { pt.Reset(rows); pt.Reset(ratio); pt.Reset(maxBytes) })
	segs := map[int64][]*datapb.CompactionSegmentBinlogs{1: {{SegmentID: 1, FieldBinlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 10001}}}}}}}
	for _, tc := range []struct {
		rows, ratio, maxBytes string
		want                  int
	}{
		{"0", "1", "4194304", 0},
		{"512", "0", "4194304", 0},
		{"512", "1", "0", 0},
		{"512", "0.01", "4194304", 101},
		{"20", "0.01", "4194304", 20},
		{"1024", "1", "4194304", 1024},
		{"99999", "1", "4194304", clusterutil.MaxScalarSampleRows},
	} {
		require.NoError(t, pt.Save(rows, tc.rows))
		require.NoError(t, pt.Save(ratio, tc.ratio))
		require.NoError(t, pt.Save(maxBytes, tc.maxBytes))
		targets, err := task.planScalarSample(context.Background(), md, segs)
		require.NoError(t, err)
		if tc.want == 0 {
			require.Empty(t, targets)
			continue
		}
		require.Len(t, targets, 1)
		require.Len(t, targets[0].offsets, tc.want)
	}
}

func TestRefreshScalarSampleWideColumnBudgetTruncationRetainsPrefixRows(t *testing.T) {
	ctx := context.Background()
	task, _, md := scalarSampleFixture(t)
	pt := paramtable.Get()
	rowsKey := pt.DataCoordCfg.ClusterIndexVectorScalarSampleRows.Key
	ratioKey := pt.DataCoordCfg.ClusterIndexVectorScalarSampleRatio.Key
	maxBytesKey := pt.DataCoordCfg.ClusterIndexVectorScalarSampleMaxBytes.Key
	t.Cleanup(func() {
		pt.Reset(rowsKey)
		pt.Reset(ratioKey)
		pt.Reset(maxBytesKey)
	})
	// Small maxBytes (16 KiB -> readMemCeiling = 32 KiB + 256 KiB = 288 KiB) with wide VarChar column FIRST
	// followed by Int64 PK column SECOND, reproducing @chasingegg's M9#2 ordering!
	require.NoError(t, pt.Save(rowsKey, "128"))
	require.NoError(t, pt.Save(ratioKey, "0.2"))
	require.NoError(t, pt.Save(maxBytesKey, "16384"))

	wideSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{
				FieldID: 101, Name: "wide_payload", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "16384"}},
			},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	const totalSegRows = 512
	seg := writeTestScalarSegment(t, ctx, task.cm, task.req.GetStorageConfig(), storage.StorageV2, 10, 20, 1, wideSchema, 101, 64, totalSegRows, func(row int) any {
		return strings.Repeat("x", 4096) + fmt.Sprintf("-%04d", row)
	})
	seg.VectorClusterLogs = []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{EntriesNum: totalSegRows}}}}
	wideSchema.Fields = append(wideSchema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true})
	md.Groups = []*clusteringpb.GroupState{{GroupId: 1, GroupTotalRows: totalSegRows}}
	segments := map[int64][]*datapb.CompactionSegmentBinlogs{1: {seg}}

	prefix := task.cm.RootPath() + "/wide_budget/"
	require.NoError(t, task.writeScalarSample(ctx, md, prefix, wideSchema, segments, time.Now()))
	require.NotEmpty(t, md.GetVector().GetScalarSampleFile(), "wide VarChar column hitting readMemCeiling before Int64 column must retain prefix rows")
	require.Positive(t, md.GetVector().GetScalarSampleRows())
	require.LessOrEqual(t, md.GetVector().GetScalarSampleFileSize(), int64(16384))
}
