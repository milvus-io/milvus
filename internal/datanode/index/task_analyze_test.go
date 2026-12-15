package index

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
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

func TestClusterStatsInitAnalyzeUsesPhysicalColumnGroup(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	assert.NoError(t, params.Save("knowhere.cluster.analyze.max_iter", "15"))
	t.Cleanup(func() { _ = params.Remove("knowhere.cluster.analyze.max_iter") })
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
		SegmentStats:  map[int64]*indexpb.SegmentStats{3: {ID: 3, NumRows: 2, PackedLog: &indexpb.AnalyzeColumnGroup{GroupId: 7, LogIds: []int64{17, 23}}}},
	}
	info := buildAnalyzeInfo(req)
	assert.Equal(t, params.KnowhereConfig.ClusterType.GetValue(), info.GetClusterType())
	assert.Equal(t, "15", info.GetClusterParams()["max_iter"])
	assert.Equal(t, []string{"files/insert_log/1/2/3/7/17", "files/insert_log/1/2/3/7/23"}, info.GetPackedInsertFiles()[3].GetInsertFiles())
	assert.Empty(t, info.GetInsertFiles())
}
