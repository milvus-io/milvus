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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClusteringParamDefaults(t *testing.T) {
	base := NewBaseTable(Files([]string{}), SkipRemote(true), SkipEnv(true))
	defer base.mgr.Close()
	var params ComponentParam
	params.Init(base)

	// Query & Knowhere routing defaults (both code defaults and configs/milvus.yaml)
	require.False(t, params.QueryNodeCfg.EnableSegmentPrune.GetAsBool())
	require.True(t, params.QueryNodeCfg.EnableClusterIndexPrune.GetAsBool())
	yamlBase := NewBaseTable(SkipRemote(true), SkipEnv(true))
	defer yamlBase.mgr.Close()
	var yamlParams ComponentParam
	yamlParams.Init(yamlBase)
	require.False(t, yamlParams.QueryNodeCfg.EnableSegmentPrune.GetAsBool())
	require.True(t, yamlParams.QueryNodeCfg.EnableClusterIndexPrune.GetAsBool())
	require.Equal(t, "KMEANS", params.KnowhereConfig.ClusterType.GetValue())
	require.True(t, params.KnowhereConfig.ClusterEnableRouting.GetAsBool())
	require.Equal(t, 16, params.KnowhereConfig.ClusterQueryHeadTopK.GetAsInt())
	require.InDelta(t, 5.0, params.KnowhereConfig.ClusterQuerySegmentBudget.GetAsFloat(), 1e-9)
	require.Equal(t, 20, params.KnowhereConfig.ClusterQuerySegmentMinimalK.GetAsInt())
	require.True(t, params.KnowhereConfig.ClusterQuerySearchOnGroupHit.GetAsBool())
	require.Equal(t, map[string]string{"index_type": "HNSW"}, params.KnowhereConfig.GetClusterIndexParams())
	require.Empty(t, params.KnowhereConfig.GetAnalyzeParams())
	require.Empty(t, params.KnowhereConfig.GetCompactionPlanParams())
	require.Equal(t, 256, params.StreamingCfg.ClusterHeadCacheCapacity.GetAsInt())
	require.Equal(t, 512, params.StreamingCfg.ClusterHeadMaxMemoryMB.GetAsInt())

	// DataCoord Cluster Index defaults
	require.False(t, params.DataCoordCfg.ClusterIndexEnable.GetAsBool())
	require.False(t, params.DataCoordCfg.ClusterIndexAutoEnable.GetAsBool())
	require.InDelta(t, 10.0, params.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.8, params.DataCoordCfg.ClusterIndexPreferSegmentSizeRatio.GetAsFloat(), 1e-9)
	require.InDelta(t, 1.0, params.DataCoordCfg.ClusterIndexGroupSplitSizeMultiplier.GetAsFloat(), 1e-9)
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
	require.NoError(t, base.Save("knowhere.cluster.querySearchOnGroupHit", "false"))
	require.False(t, params.KnowhereConfig.ClusterQuerySearchOnGroupHit.GetAsBool())
}

func TestClusteringParamNamespaces(t *testing.T) {
	base := NewBaseTable(Files([]string{}), SkipRemote(true), SkipEnv(true))
	defer base.mgr.Close()
	cfg := &knowhereConfig{}
	cfg.init(base)
	for key, value := range map[string]string{
		"knowhere.cluster.analyze.max_iter":                         "12",
		"knowhere.cluster.analyze.random_state":                     "42",
		"knowhere.cluster.compactionPlan.compaction_max_rows":       "500000",
		"knowhere.cluster.compactionPlan.compaction_min_rows_ratio": "0.8",
		"knowhere.cluster.index.index_type":                         "HNSW",
		"knowhere.cluster.index.M":                                  "16",
		"knowhere.cluster.index.efConstruction":                     "200",
		"knowhere.cluster.index.metric_type":                        "L2",
		"knowhere.cluster.index.dim":                                "128",
		"knowhere.IVF_FLAT.build.nlist":                             "128",
	} {
		require.NoError(t, base.Save(key, value))
	}
	analyze := cfg.GetAnalyzeParams()
	plan := cfg.GetCompactionPlanParams()
	head := cfg.GetClusterIndexParams()
	require.Equal(t, map[string]string{"max_iter": "12", "random_state": "42"}, analyze)
	require.Equal(t, map[string]string{"compaction_max_rows": "500000", "compaction_min_rows_ratio": "0.8"}, plan)
	require.Equal(t, map[string]string{"index_type": "HNSW", "M": "16", "efConstruction": "200"}, head)
	require.Equal(t, map[string]string{"nlist": "128"}, cfg.getIndexParam("IVF_FLAT", BuildStage))

	require.NoError(t, base.Save("knowhere.cluster.analyze.max_iter", "20"))
	require.Equal(t, "12", analyze["max_iter"])
	require.Equal(t, "20", cfg.GetAnalyzeParams()["max_iter"])
	plan["compaction_min_rows_ratio"] = "0.5"
	require.Equal(t, "0.8", cfg.GetCompactionPlanParams()["compaction_min_rows_ratio"])
	head["index_type"] = "FLAT"
	require.Equal(t, "HNSW", cfg.GetClusterIndexParams()["index_type"])
	require.NoError(t, base.Remove("knowhere.cluster.compactionPlan.compaction_min_rows_ratio"))
	require.NotContains(t, cfg.GetCompactionPlanParams(), "compaction_min_rows_ratio")
}
