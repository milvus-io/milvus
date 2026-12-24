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
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

// DefaultClusterHeadTopK is also the fallback when a custom formula cannot be evaluated.
const DefaultClusterHeadTopK = "__head_topk = max(min(__topk / __pass_ratio, __total_rows) / max(1, __total_rows / __active_centroids), 24 + 4 * sqrt(cap(__topk / __pass_ratio, __total_rows)))"

func (p *dataCoordConfig) initClusterIndexVectorParams(base *BaseTable) {
	p.ClusterIndexVectorType = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.type",
		Version:      "3.1.0",
		DefaultValue: "KMEANS",
		Export:       true,
		Doc:          "clustering implementation registered in Knowhere",
	}
	p.ClusterIndexVectorType.Init(base.mgr)

	p.ClusterIndexVectorEnableRouting = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.enableRouting",
		Version:      "3.1.0",
		DefaultValue: "true",
		Export:       true,
		Doc:          "Control whether vector queries use Cluster Index routing.",
	}
	p.ClusterIndexVectorEnableRouting.Init(base.mgr)

	p.ClusterIndexVectorHeadTopK = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.headTopK",
		Version:      "3.1.0",
		DefaultValue: DefaultClusterHeadTopK,
		Export:       true,
		Doc:          "Head probe formula evaluated per scope. A positive integer fixes manual probes. Zero selects the default formula.",
	}
	p.ClusterIndexVectorHeadTopK.Init(base.mgr)

	p.ClusterIndexVectorIndexType = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.indexType",
		FallbackKeys: []string{"dataCoord.clusterIndex.vector.index.index_type"},
		Version:      "3.1.0",
		DefaultValue: "HNSW",
		Export:       true,
		Doc:          "Index type for the snapshot cluster head index (automatically falls back to FLAT when num_centroids == 1).",
	}
	p.ClusterIndexVectorIndexType.Init(base.mgr)

	p.ClusterIndexVectorIndexParams = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.indexParams",
		Version:      "3.1.0",
		DefaultValue: "{}",
		Export:       true,
		Doc:          "JSON object of extra Knowhere head index build parameters (e.g. {\"M\": 16, \"efConstruction\": 200}).",
	}
	p.ClusterIndexVectorIndexParams.Init(base.mgr)

	p.ClusterIndexVectorAnalyzeParams = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.analyzeParams",
		Version:      "3.1.0",
		DefaultValue: "{}",
		Export:       true,
		Doc:          "JSON object of extra Knowhere clustering training parameters (e.g. {\"max_iter\": 20}).",
	}
	p.ClusterIndexVectorAnalyzeParams.Init(base.mgr)

	p.ClusterIndexVectorCompactionPlanParams = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.compactionPlanParams",
		Version:      "3.1.0",
		DefaultValue: "{}",
		Export:       true,
		Doc:          "JSON object of extra Knowhere initial compaction plan parameters (e.g. {\"compaction_min_rows_ratio\": 0.8}).",
	}
	p.ClusterIndexVectorCompactionPlanParams.Init(base.mgr)
}

func parseClusterEngineJSONMap(key, raw string) map[string]string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return map[string]string{}
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var decoded map[string]any
	if err := dec.Decode(&decoded); err != nil {
		mlog.Warn(context.TODO(), "ignore malformed cluster index JSON engine parameter map",
			mlog.String("key", key), mlog.Err(err))
		return map[string]string{}
	}
	out := make(map[string]string, len(decoded))
	for k, v := range decoded {
		if k == "" || v == nil {
			continue
		}
		switch tv := v.(type) {
		case string:
			out[k] = tv
		case json.Number:
			out[k] = tv.String()
		case bool:
			out[k] = strconv.FormatBool(tv)
		default:
			mlog.Warn(context.TODO(), "ignore non-scalar value in cluster index JSON engine parameter map",
				mlog.String("key", key), mlog.String("field", k))
		}
	}
	return out
}

func (p *dataCoordConfig) GetClusterIndexParams() map[string]string {
	params := parseClusterEngineJSONMap(p.ClusterIndexVectorIndexParams.Key, p.ClusterIndexVectorIndexParams.GetValue())
	delete(params, common.MetricTypeKey)
	delete(params, common.DimKey)
	params[common.IndexTypeKey] = p.ClusterIndexVectorIndexType.GetValue()
	return params
}

func (p *dataCoordConfig) GetClusterAnalyzeParams() map[string]string {
	return parseClusterEngineJSONMap(p.ClusterIndexVectorAnalyzeParams.Key, p.ClusterIndexVectorAnalyzeParams.GetValue())
}

func (p *dataCoordConfig) GetClusterCompactionPlanParams() map[string]string {
	return parseClusterEngineJSONMap(p.ClusterIndexVectorCompactionPlanParams.Key, p.ClusterIndexVectorCompactionPlanParams.GetValue())
}
