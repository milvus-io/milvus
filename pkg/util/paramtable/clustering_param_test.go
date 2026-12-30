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

package paramtable

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClusteringParamDefaults(t *testing.T) {
	base := NewBaseTable(Files([]string{}), SkipRemote(true), SkipEnv(true))
	defer base.mgr.Close()
	var params ComponentParam
	params.Init(base)

	// Query and vector routing defaults (both code defaults and configs/milvus.yaml)
	require.False(t, params.QueryNodeCfg.EnableSegmentPrune.GetAsBool())
	require.True(t, params.QueryNodeCfg.EnableClusterIndexPrune.GetAsBool())
	yamlBase := NewBaseTable(SkipRemote(true), SkipEnv(true))
	defer yamlBase.mgr.Close()
	var yamlParams ComponentParam
	yamlParams.Init(yamlBase)
	require.False(t, yamlParams.QueryNodeCfg.EnableSegmentPrune.GetAsBool())
	require.True(t, yamlParams.QueryNodeCfg.EnableClusterIndexPrune.GetAsBool())
	for _, cfg := range []*ComponentParam{&params, &yamlParams} {
		require.Equal(t, "KMEANS", cfg.DataCoordCfg.ClusterIndexVectorClusterType.GetValue())
		require.True(t, cfg.DataCoordCfg.ClusterIndexVectorEnableRouting.GetAsBool())
		require.Equal(t, map[string]string{"index_type": "HNSW"}, cfg.DataCoordCfg.GetClusterIndexParams())
		require.Empty(t, cfg.DataCoordCfg.GetClusterAnalyzeParams())
		require.Empty(t, cfg.DataCoordCfg.GetClusterCompactionPlanParams())
		require.EqualValues(t, 512, cfg.DataCoordCfg.ClusterIndexVectorScalarSampleRows.GetAsInt())
		require.EqualValues(t, 1, cfg.DataCoordCfg.ClusterIndexVectorScalarSampleRatio.GetAsFloat())
		require.EqualValues(t, 4<<20, cfg.DataCoordCfg.ClusterIndexVectorScalarSampleMaxBytes.GetAsInt64())
		require.InDelta(t, 0.01, cfg.DataCoordCfg.ClusterIndexVectorScalarFallbackPassRatio.GetAsFloat(), 1e-9)
		require.Equal(t, DefaultClusterHeadTopK, cfg.DataCoordCfg.ClusterIndexVectorHeadTopK.GetValue())
	}
	require.Equal(t, 256, params.StreamingCfg.ClusterHeadCacheCapacity.GetAsInt())
	require.Equal(t, 512, params.StreamingCfg.ClusterHeadMaxMemoryMB.GetAsInt())

	// DataCoord Cluster Index defaults (redundant enable/autoEnable switches removed)
	require.Empty(t, base.Get("dataCoord.clusterIndex.enable"))
	require.Empty(t, base.Get("dataCoord.clusterIndex.autoEnable"))
	require.Empty(t, base.Get("dataCoord.clusterIndex.analyzeMaxMemoryRatio"))
	require.InDelta(t, 10.0, params.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.GetAsFloat(), 1e-9)
	require.Equal(t, int64(4096), params.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.GetAsInt64())
	require.Equal(t, int64(4096), yamlParams.DataCoordCfg.ClusterIndexClusterTrainSizeLimit.GetAsInt64())
	require.InDelta(t, 0.9, params.DataCoordCfg.ClusterIndexPreferSegmentSizeRatio.GetAsFloat(), 1e-9)
	require.InDelta(t, 2.0, params.DataCoordCfg.ClusterIndexGroupSplitSizeMultiplier.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.9, yamlParams.DataCoordCfg.ClusterIndexPreferSegmentSizeRatio.GetAsFloat(), 1e-9)
	require.InDelta(t, 2.0, yamlParams.DataCoordCfg.ClusterIndexGroupSplitSizeMultiplier.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.10, params.DataCoordCfg.ClusterIndexGroupDeleteRatio.GetAsFloat(), 1e-9)
	require.Equal(t, 384, params.DataCoordCfg.ClusterIndexMaxActiveGroups.GetAsInt())
	require.InDelta(t, 0.10, params.DataCoordCfg.ClusterIndexShuffleL1Ratio.GetAsFloat(), 1e-9)
	require.Equal(t, int64(86400), params.DataCoordCfg.ClusterIndexShuffleL1MaxWait.GetAsInt64())
	require.Equal(t, 128, params.DataCoordCfg.ClusterIndexShuffleL1MaxBatchSegments.GetAsInt())
	require.InDelta(t, 0.05, params.DataCoordCfg.ClusterIndexShuffleCrossGroupThreshold.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.15, params.DataCoordCfg.ClusterIndexShuffleCrossClusterThreshold.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.05, params.DataCoordCfg.ClusterIndexShuffleL2BatchRatio.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.10, params.DataCoordCfg.ClusterIndexShuffleL2MaxInflightRatio.GetAsFloat(), 1e-9)
	require.Equal(t, 128, params.DataCoordCfg.ClusterIndexShuffleL2MaxBatchSegments.GetAsInt())
	require.Equal(t, 60, params.DataCoordCfg.ClusterIndexRefreshPatrolInterval.GetAsInt())
	require.InDelta(t, 0.15, params.DataCoordCfg.ClusterIndexRefreshDeltaRatio.GetAsFloat(), 1e-9)
	require.Equal(t, 10000, params.DataCoordCfg.ClusterIndexRefreshMinDeltaRows.GetAsInt())
	require.Equal(t, 512, params.DataCoordCfg.ClusterIndexMaxPendingDeltaFiles.GetAsInt())
	require.Equal(t, 2, params.DataCoordCfg.ClusterIndexSnapshotGCRetainVersions.GetAsInt())
	require.Equal(t, 600, params.DataCoordCfg.ClusterIndexSnapshotGCRetainDuration.GetAsInt())
	for _, cfg := range []*ComponentParam{&params, &yamlParams} {
		require.Equal(t, int64(2), cfg.DataCoordCfg.ClusterIndexMaxFragmentsPerGroup.GetAsInt64())
		require.InDelta(t, 0.5, cfg.DataCoordCfg.ClusterIndexCompactionMiddleSizeRatio.GetAsFloat(), 1e-9)
	}
	require.Empty(t, base.Get("dataCoord.clusterIndex.compactionQuietMergeInterval"))
	require.InDelta(t, 0.10, params.DataCoordCfg.ClusterIndexVectorTrainSampleRatio.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.301, params.DataCoordCfg.ClusterIndexVectorCentroidGrowthExponent.GetAsFloat(), 1e-9)
	require.Equal(t, 1000, params.DataCoordCfg.ClusterIndexVectorMinCentroids.GetAsInt())
	require.Equal(t, 1000000, params.DataCoordCfg.ClusterIndexVectorMaxCentroids.GetAsInt())
	require.InDelta(t, 5.0, params.DataCoordCfg.ClusterIndexVectorCentroidSplitRatio.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.05, params.DataCoordCfg.ClusterIndexVectorCentroidDeleteRatio.GetAsFloat(), 1e-9)

	// Formatter clamps maxActiveGroups into [1, 384] and batch caps/ratios safely
	require.NoError(t, base.Save("dataCoord.clusterIndex.maxActiveGroups", "500"))
	require.Equal(t, 384, params.DataCoordCfg.ClusterIndexMaxActiveGroups.GetAsInt())
	require.NoError(t, base.Save("dataCoord.clusterIndex.maxActiveGroups", "0"))
	require.Equal(t, 1, params.DataCoordCfg.ClusterIndexMaxActiveGroups.GetAsInt())
	require.NoError(t, base.Save("dataCoord.clusterIndex.shuffleL1MaxBatchSegments", "0"))
	require.Equal(t, 1, params.DataCoordCfg.ClusterIndexShuffleL1MaxBatchSegments.GetAsInt())
	require.NoError(t, base.Save("dataCoord.clusterIndex.shuffleL2MaxBatchSegments", "-5"))
	require.Equal(t, 1, params.DataCoordCfg.ClusterIndexShuffleL2MaxBatchSegments.GetAsInt())
	require.NoError(t, base.Save("dataCoord.clusterIndex.shuffleL2BatchRatio", "0"))
	require.InDelta(t, 0.05, params.DataCoordCfg.ClusterIndexShuffleL2BatchRatio.GetAsFloat(), 1e-9)
	require.NoError(t, base.Save("dataCoord.clusterIndex.shuffleL2MaxInflightRatio", "2.5"))
	require.InDelta(t, 1.0, params.DataCoordCfg.ClusterIndexShuffleL2MaxInflightRatio.GetAsFloat(), 1e-9)
	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.headTopK", "64"))
	require.Equal(t, int64(64), params.DataCoordCfg.ClusterIndexVectorHeadTopK.GetAsInt64())
	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.scalarSampleMaxBytes", "-1"))
	require.EqualValues(t, 4<<20, params.DataCoordCfg.ClusterIndexVectorScalarSampleMaxBytes.GetAsInt64())
	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.scalarSampleMaxBytes", "1073741824"))
	require.EqualValues(t, 64<<20, params.DataCoordCfg.ClusterIndexVectorScalarSampleMaxBytes.GetAsInt64())
	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.scalarFallbackPassRatio", "-0.5"))
	require.InDelta(t, 0.01, params.DataCoordCfg.ClusterIndexVectorScalarFallbackPassRatio.GetAsFloat(), 1e-9)
	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.scalarFallbackPassRatio", "2.0"))
	require.InDelta(t, 1.0, params.DataCoordCfg.ClusterIndexVectorScalarFallbackPassRatio.GetAsFloat(), 1e-9)
	require.NoError(t, base.Save("dataCoord.clusterIndex.maxFragmentsPerGroup", "0"))
	require.Equal(t, int64(1), params.DataCoordCfg.ClusterIndexMaxFragmentsPerGroup.GetAsInt64())
	require.NoError(t, base.Save("dataCoord.clusterIndex.maxFragmentsPerGroup", "invalid"))
	require.Equal(t, int64(2), params.DataCoordCfg.ClusterIndexMaxFragmentsPerGroup.GetAsInt64())
	require.NoError(t, base.Save("dataCoord.clusterIndex.compactionMiddleSizeRatio", "0.1"))
	require.InDelta(t, 0.5, params.DataCoordCfg.ClusterIndexCompactionMiddleSizeRatio.GetAsFloat(), 1e-9)
	require.NoError(t, base.Save("dataCoord.clusterIndex.compactionMiddleSizeRatio", "0.6"))
	require.InDelta(t, 0.5, params.DataCoordCfg.ClusterIndexCompactionMiddleSizeRatio.GetAsFloat(), 1e-9)
	require.NoError(t, base.Save("dataCoord.clusterIndex.compactionMiddleSizeRatio", "0.4"))
	require.InDelta(t, 0.4, params.DataCoordCfg.ClusterIndexCompactionMiddleSizeRatio.GetAsFloat(), 1e-9)
}

func TestClusteringParamNamespaces(t *testing.T) {
	base := NewBaseTable(Files([]string{}), SkipRemote(true), SkipEnv(true))
	defer base.mgr.Close()
	var params ComponentParam
	params.Init(base)
	cfg := &params.DataCoordCfg
	for key, value := range map[string]string{
		"dataCoord.clusterIndex.vector.analyzeParams":        `{"max_iter": 12, "random_state": 42}`,
		"dataCoord.clusterIndex.vector.compactionPlanParams": `{"compaction_max_rows": 5000000, "compaction_min_rows_ratio": 0.8}`,
		"dataCoord.clusterIndex.vector.indexType":            "HNSW",
		"dataCoord.clusterIndex.vector.indexParams":          `{"M": 16, "efConstruction": 200, "metric_type": "L2", "dim": 128}`,
		"knowhere.IVF_FLAT.build.nlist":                      "128",
	} {
		require.NoError(t, base.Save(key, value))
	}
	analyze := cfg.GetClusterAnalyzeParams()
	plan := cfg.GetClusterCompactionPlanParams()
	head := cfg.GetClusterIndexParams()
	require.Equal(t, map[string]string{"max_iter": "12", "random_state": "42"}, analyze)
	require.Equal(t, map[string]string{"compaction_max_rows": "5000000", "compaction_min_rows_ratio": "0.8"}, plan)
	require.Equal(t, map[string]string{"index_type": "HNSW", "M": "16", "efConstruction": "200"}, head)
	require.Equal(t, map[string]string{"nlist": "128"}, params.KnowhereConfig.getIndexParam("IVF_FLAT", BuildStage))

	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.analyzeParams", `{"max_iter": 20, "random_state": 42}`))
	require.Equal(t, "12", analyze["max_iter"])
	require.Equal(t, "20", cfg.GetClusterAnalyzeParams()["max_iter"])
	plan["compaction_min_rows_ratio"] = "0.5"
	require.Equal(t, "0.8", cfg.GetClusterCompactionPlanParams()["compaction_min_rows_ratio"])
	head["index_type"] = "FLAT"
	require.Equal(t, "HNSW", cfg.GetClusterIndexParams()["index_type"])
	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.compactionPlanParams", `{"compaction_max_rows": 5000000}`))
	require.NotContains(t, cfg.GetClusterCompactionPlanParams(), "compaction_min_rows_ratio")
}

func TestClusterVectorIgnoresLegacySettings(t *testing.T) {
	base := NewBaseTable(Files([]string{}), SkipRemote(true), SkipEnv(true))
	defer base.mgr.Close()
	require.NoError(t, base.SaveGroup(map[string]string{
		"knowhere.cluster.type":                               "LEGACY",
		"knowhere.cluster.enableRouting":                      "false",
		"knowhere.cluster.headTopK":                           "48",
		"knowhere.cluster.queryHeadTopK":                      "32",
		"knowhere.cluster.index.index_type":                   "FLAT",
		"knowhere.cluster.index.M":                            "16",
		"knowhere.cluster.analyze.max_iter":                   "12",
		"knowhere.cluster.compactionPlan.compaction_max_rows": "500",
	}))
	var params ComponentParam
	params.Init(base)
	cfg := &params.DataCoordCfg
	require.Equal(t, "KMEANS", cfg.ClusterIndexVectorClusterType.GetValue())
	require.True(t, cfg.ClusterIndexVectorEnableRouting.GetAsBool())
	require.Equal(t, DefaultClusterHeadTopK, cfg.ClusterIndexVectorHeadTopK.GetValue())
	require.Equal(t, map[string]string{"index_type": "HNSW"}, cfg.GetClusterIndexParams())
	require.Empty(t, cfg.GetClusterAnalyzeParams())
	require.Empty(t, cfg.GetClusterCompactionPlanParams())
}

func TestClusteringParamYAMLFileMappingAndJSONOverride(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	yamlContent := `dataCoord:
  clusterIndex:
    vector:
      indexType: HNSW
      indexParams:
        M: 24
        efConstruction: 320
        metric_type: L2
        dim: 128
      analyzeParams: {max_iter: 18, random_state: 7}
      compactionPlanParams: '{"compaction_min_rows_ratio": 0.75}'
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "milvus.yaml"), []byte(yamlContent), 0o600))
	base := NewBaseTable(Files([]string{"milvus.yaml"}), SkipRemote(true), SkipEnv(true), Interval(0))
	defer base.mgr.Close()
	var params ComponentParam
	params.Init(base)
	cfg := &params.DataCoordCfg

	require.Equal(t, map[string]string{
		"index_type":     "HNSW",
		"M":              "24",
		"efConstruction": "320",
	}, cfg.GetClusterIndexParams())
	require.Equal(t, map[string]string{
		"max_iter":     "18",
		"random_state": "7",
	}, cfg.GetClusterAnalyzeParams())
	require.Equal(t, map[string]string{
		"compaction_min_rows_ratio": "0.75",
	}, cfg.GetClusterCompactionPlanParams())

	// Dynamic JSON override on the parent key overlays cleanly over YAML subkeys.
	require.NoError(t, base.Save("dataCoord.clusterIndex.vector.indexParams", `{"M": 32}`))
	require.Equal(t, map[string]string{
		"index_type":     "HNSW",
		"M":              "32",
		"efConstruction": "320",
	}, cfg.GetClusterIndexParams())
}
