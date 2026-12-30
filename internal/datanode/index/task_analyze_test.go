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
	assert.Equal(t, "KMEANS", info.GetClusterType())
	req.ClusterType = "CUSTOM_KMEANS"
	assert.Equal(t, "CUSTOM_KMEANS", buildAnalyzeInfo(req).GetClusterType())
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

func TestClusterStatsInitMemoryUsesFixedClusterTrainSizeLimitAndProportionalRatio(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	origLimit := params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue("4096")
	defer params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue(origLimit)
	origFactor := params.DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue("2")
	defer params.DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue(origFactor)

	const giB = int64(1) << 30
	// Node memory must NOT scale or clamp sampling rate; mock tiny 2 GiB machine memory to prove independence.
	memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(2 * giB)).Build()
	defer memMock.UnPatch()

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
		// 40M * 128 * 4B = 20 GiB -> 10% = 2 GiB (< 4096 MB = 4 GiB) -> effective ratio = 0.10.
		SegmentStats: map[int64]*indexpb.SegmentStats{3: {ID: 3, NumRows: 41943040}},
	}
	info := buildAnalyzeInfo(req)
	assert.Equal(t, int64(4)*giB, info.GetTrainSize(), "TrainSize limit must equal fixed clusterTrainSizeLimit (4096 MB)")
	assert.InDelta(t, 0.10, info.GetTrainSampleRatio(), 1e-9)

	// 200M * 128 * 4B = 100 GiB -> 10% = 10 GiB capped by clusterTrainSizeLimit = 4096 MB (4 GiB) -> effective ratio = 4% (0.04)!
	req.SegmentStats[3].NumRows = 209715200
	infoCapped := buildAnalyzeInfo(req)
	assert.Equal(t, int64(4)*giB, infoCapped.GetTrainSize())
	assert.InDelta(t, 0.04, infoCapped.GetTrainSampleRatio(), 1e-9, "TrainSampleRatio must scale proportionally to actual sample / raw")

	// Custom clusterTrainSizeLimit = 2048 MB (2 GiB) -> effective ratio = 2% (0.02).
	params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.SwapTempValue("2048")
	infoCustom := buildAnalyzeInfo(req)
	assert.Equal(t, int64(2)*giB, infoCustom.GetTrainSize())
	assert.InDelta(t, 0.02, infoCustom.GetTrainSampleRatio(), 1e-9)
}
