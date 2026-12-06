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
	require.Equal(t, "KMEANS", params.KnowhereConfig.ClusterType.GetValue())
	require.InDelta(t, 0.10, params.KnowhereConfig.ClusterProbeRatio.GetAsFloat(), 1e-9)
	require.Equal(t, map[string]string{"index_type": "FLAT"}, params.KnowhereConfig.GetClusterIndexParams())
	require.Empty(t, params.KnowhereConfig.GetAnalyzeParams())
	require.Empty(t, params.KnowhereConfig.GetCompactionPlanParams())
	require.Equal(t, "3.1.0", params.DataCoordCfg.ClusterIndexVectorClusterRatio.Version)
	require.Equal(t, "3.1.0", params.DataCoordCfg.ClusterIndexVectorTrainSampleRatio.Version)
	require.Equal(t, "3.1.0", params.DataCoordCfg.ClusterIndexShuffleBudgetRatio.Version)
	require.Equal(t, "3.1.0", params.DataCoordCfg.ClusterIndexMinShuffleL1Ratio.Version)
	require.Equal(t, "3.1.0", params.DataCoordCfg.ClusterIndexVectorScoreThreshold.Version)
	require.Equal(t, "3.1.0", params.DataCoordCfg.ClusterIndexVectorScoreDriftTolerance.Version)
	require.Equal(t, "3.1.0", params.DataCoordCfg.ClusterIndexVectorScoreSampleRatio.Version)
	require.InDelta(t, 0.10, params.DataCoordCfg.ClusterIndexVectorTrainSampleRatio.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.10, params.DataCoordCfg.ClusterIndexMinShuffleL1Ratio.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.90, params.DataCoordCfg.ClusterIndexVectorScoreThreshold.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.10, params.DataCoordCfg.ClusterIndexVectorScoreDriftTolerance.GetAsFloat(), 1e-9)
	require.InDelta(t, 0.01, params.DataCoordCfg.ClusterIndexVectorScoreSampleRatio.GetAsFloat(), 1e-9)
}

func TestClusteringParamNamespaces(t *testing.T) {
	base := NewBaseTable(Files([]string{}), SkipRemote(true), SkipEnv(true))
	defer base.mgr.Close()
	cfg := &knowhereConfig{}
	cfg.init(base)
	for key, value := range map[string]string{
		"knowhere.cluster.analyze.max_iter":                     "12",
		"knowhere.cluster.analyze.global_train_method":          "index",
		"knowhere.cluster.compactionPlan.compaction_neighbor_k": "32",
		"knowhere.cluster.compactionPlan.metis_ufactor":         "9",
		"knowhere.cluster.index.index_type":                     "HNSW",
		"knowhere.cluster.index.M":                              "16",
		"knowhere.cluster.index.efConstruction":                 "200",
		"knowhere.cluster.index.metric_type":                    "L2",
		"knowhere.cluster.index.dim":                            "128",
		"knowhere.IVF_FLAT.build.nlist":                         "128",
	} {
		require.NoError(t, base.Save(key, value))
	}
	analyze := cfg.GetAnalyzeParams()
	plan := cfg.GetCompactionPlanParams()
	head := cfg.GetClusterIndexParams()
	require.Equal(t, map[string]string{"max_iter": "12", "global_train_method": "index"}, analyze)
	require.Equal(t, map[string]string{"compaction_neighbor_k": "32", "metis_ufactor": "9"}, plan)
	require.Equal(t, map[string]string{"index_type": "HNSW", "M": "16", "efConstruction": "200"}, head)
	require.Equal(t, map[string]string{"nlist": "128"}, cfg.getIndexParam("IVF_FLAT", BuildStage))

	// Callers can mutate or freeze returned maps without mutating paramtable state.
	require.NoError(t, base.Save("knowhere.cluster.analyze.max_iter", "20"))
	require.Equal(t, "12", analyze["max_iter"])
	require.Equal(t, "20", cfg.GetAnalyzeParams()["max_iter"])
	plan["metis_ufactor"] = "99"
	require.Equal(t, "9", cfg.GetCompactionPlanParams()["metis_ufactor"])
	head["index_type"] = "FLAT"
	require.Equal(t, "HNSW", cfg.GetClusterIndexParams()["index_type"])
	require.NoError(t, base.Remove("knowhere.cluster.compactionPlan.metis_ufactor"))
	require.NotContains(t, cfg.GetCompactionPlanParams(), "metis_ufactor")
}
