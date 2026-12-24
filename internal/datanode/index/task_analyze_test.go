package index

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBuildAnalyzeInfo_ManifestShim(t *testing.T) {
	req := &workerpb.AnalyzeRequest{
		ClusterID:     "c1",
		CollectionID:  1,
		PartitionID:   2,
		FieldID:       3,
		FieldType:     schemapb.DataType_FloatVector,
		Dim:           4,
		StorageConfig: &indexpb.StorageConfig{RootPath: "root"},
		SegmentStats: map[int64]*indexpb.SegmentStats{
			// V3: manifest set, no logIDs.
			101: {ID: 101, NumRows: 10, ManifestPath: "{\"base_path\":\"root/segments/101\",\"ver\":3}"},
			// V1: logIDs, no manifest.
			102: {ID: 102, NumRows: 20, LogIDs: []int64{2001, 2002}},
		},
	}

	info := buildAnalyzeInfo(req)
	assert.EqualValues(t, 4, info.GetReadBatchCount())
	assert.EqualValues(t, 64<<20, info.GetMinTaskMemory())

	// V3: forwarded manifest, no insert_files entry.
	assert.Equal(t, "{\"base_path\":\"root/segments/101\",\"ver\":3}", info.GetManifestPaths()[101])
	_, hasV3Files := info.GetInsertFiles()[101]
	assert.False(t, hasV3Files, "V3 segment must not carry insert files")

	// V1: insert-log paths, no manifest entry.
	assert.Len(t, info.GetInsertFiles()[102].GetInsertFiles(), 2)
	_, hasV1Manifest := info.GetManifestPaths()[102]
	assert.False(t, hasV1Manifest)

	assert.Equal(t, int64(10), info.GetNumRows()[101])
}

func TestClusterStatsInitAnalyzeMergesJSONEngineParams(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	assert.NoError(t, params.Save("dataCoord.clusterIndex.vector.analyzeParams", `{"max_iter": 15}`))
	assert.NoError(t, params.Save("dataCoord.clusterIndex.vector.compactionPlanParams", `{"compaction_min_rows_ratio": 0.8}`))
	t.Cleanup(func() {
		_ = params.Reset("dataCoord.clusterIndex.vector.analyzeParams")
		_ = params.Reset("dataCoord.clusterIndex.vector.compactionPlanParams")
	})
	req := &workerpb.AnalyzeRequest{
		CollectionID:        1,
		PartitionID:         2,
		FieldID:             100,
		ClusterGroupIdBegin: 1000,
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100},
			Version: 1,
		},
		StorageConfig: &indexpb.StorageConfig{RootPath: "files"},
		SegmentStats:  map[int64]*indexpb.SegmentStats{3: {ID: 3, NumRows: 2, ManifestPath: "files/insert_log/1/2/3/_metadata/manifest-1.avro"}},
	}
	info := buildAnalyzeInfo(req)
	assert.Equal(t, params.DataCoordCfg.ClusterIndexVectorType.GetValue(), info.GetClusterType())
	assert.Equal(t, "15", info.GetClusterParams()["max_iter"])
	assert.Equal(t, "0.8", info.GetClusterParams()["compaction_min_rows_ratio"])
	assert.Equal(t, "files/insert_log/1/2/3/_metadata/manifest-1.avro", info.GetManifestPaths()[3])
	assert.Empty(t, info.GetInsertFiles())
}

func TestClusterHeadIndexParams(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	assert.NoError(t, params.Save("dataCoord.clusterIndex.vector.indexType", "HNSW"))
	assert.NoError(t, params.Save("dataCoord.clusterIndex.vector.indexParams", `{"M": 24, "efConstruction": 200, "metric_type": "L2", "dim": 256}`))
	t.Cleanup(func() {
		_ = params.Reset("dataCoord.clusterIndex.vector.indexType")
		_ = params.Reset("dataCoord.clusterIndex.vector.indexParams")
	})
	assert.Equal(t, "FLAT", clusterHeadIndexParams(1, "L2")["index_type"])
	assert.Equal(t, map[string]string{
		"index_type": "HNSW", "M": "24", "efConstruction": "200", "metric_type": "IP",
	}, clusterHeadIndexParams(2, "IP"))
	assert.NoError(t, params.Save("dataCoord.clusterIndex.vector.indexParams", `{"M": 32, "efConstruction": 200}`))
	assert.Equal(t, "32", clusterHeadIndexParams(2, "IP")["M"])
}

func TestClusterStatsInitMemoryUsesGetMemoryCountAndConfigurableRatio(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	origRatio := params.DataCoordCfg.ClusterIndexAnalyzeMaxMemoryRatio.SwapTempValue("0.50")
	defer params.DataCoordCfg.ClusterIndexAnalyzeMaxMemoryRatio.SwapTempValue(origRatio)
	origFactor := params.DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue("2")
	defer params.DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue(origFactor)

	const giB = uint64(1) << 30
	// Mock GetMemoryCount = 16 GiB and GetFreeMemoryCount = 1 GiB to prove Pod total memory (GetMemoryCount) is used.
	memMock := mockey.Mock(hardware.GetMemoryCount).Return(16 * giB).Build()
	defer memMock.UnPatch()
	freeMock := mockey.Mock(hardware.GetFreeMemoryCount).Return(1 * giB).Build()
	defer freeMock.UnPatch()

	req := &workerpb.AnalyzeRequest{
		CollectionID:     1,
		PartitionID:      2,
		FieldID:          100,
		FieldType:        schemapb.DataType_FloatVector,
		Dim:              128,
		TrainSampleRatio: 0.10,
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100},
			Version: 1,
		},
		StorageConfig: &indexpb.StorageConfig{RootPath: "files"},
		// 40M * 128 * 4B = 20 GiB -> 10% = 2 GiB (< 50% of 16 GiB = 8 GiB).
		SegmentStats: map[int64]*indexpb.SegmentStats{3: {ID: 3, NumRows: 41943040}},
	}
	info := buildAnalyzeInfo(req)
	assert.Equal(t, int64(8)*int64(giB), info.GetTrainSize(), "TrainSize cap must equal 50% of hardware.GetMemoryCount()")
	sampled, required := EstimateClusterInitMemory(req, int64(16*giB))
	assert.Equal(t, int64(2)*int64(giB), sampled)
	assert.Equal(t, int64(4)*int64(giB), required)

	// Configure analyzeMaxMemoryRatio = 0.25 -> Pod sample cap = 4 GiB; 200M rows = 100 GiB -> 10% = 10 GiB capped to 4 GiB!
	params.DataCoordCfg.ClusterIndexAnalyzeMaxMemoryRatio.SwapTempValue("0.25")
	req.SegmentStats[3].NumRows = 209715200
	infoCustom := buildAnalyzeInfo(req)
	assert.Equal(t, int64(4)*int64(giB), infoCustom.GetTrainSize(), "TrainSize cap must reflect configurable analyzeMaxMemoryRatio=0.25")
	sampledCustom, requiredCustom := EstimateClusterInitMemory(req, int64(16*giB))
	assert.Equal(t, int64(4)*int64(giB), sampledCustom)
	assert.Equal(t, int64(8)*int64(giB), requiredCustom)
}
