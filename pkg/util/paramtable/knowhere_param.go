package paramtable

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type knowhereConfig struct {
	Enable                       ParamItem  `refreshable:"true"`
	IndexParam                   ParamGroup `refreshable:"true"`
	ClusterType                  ParamItem  `refreshable:"true"`
	ClusterEnableRouting         ParamItem  `refreshable:"true"`
	ClusterQueryHeadTopK         ParamItem  `refreshable:"true"`
	ClusterQuerySegmentBudget    ParamItem  `refreshable:"true"`
	ClusterQuerySegmentMinimalK  ParamItem  `refreshable:"true"`
	ClusterQuerySearchOnGroupHit ParamItem  `refreshable:"true"`
	AnalyzeParam                 ParamGroup `refreshable:"true"`
	CompactionPlanParam          ParamGroup `refreshable:"true"`
	ClusterIndexType             ParamItem  `refreshable:"true"`
	ClusterIndexParam            ParamGroup `refreshable:"true"`
}

const (
	BuildStage  = "build"
	LoadStage   = "load"
	SearchStage = "search"

	OverrideIndexTypeKey = "override_index_type"
)

const (
	BuildDramBudgetKey = "build_dram_budget_gb"
	VecFieldSizeKey    = "vec_field_size_gb"
)

func (p *knowhereConfig) init(base *BaseTable) {
	p.IndexParam = ParamGroup{
		KeyPrefix: "knowhere.",
		Version:   "2.5.0",
		Export:    true,
		DocFunc: func(key string) string {
			switch key {
			case "DISKANN.build.max_degree":
				return "Maximum degree of the Vamana graph"
			case "DISKANN.build.pq_code_budget_gb_ratio":
				return "Size limit on the PQ code (compared with raw data)"
			case "DISKANN.build.search_cache_budget_gb_ratio":
				return "Ratio of cached node numbers to raw data"
			case "DISKANN.build.search_list_size":
				return "Size of the candidate list during building graph"
			case "DISKANN.search.beam_width_ratio":
				return "Ratio between the maximum number of IO requests per search iteration and CPU number"
			case "AISAQ.build.max_degree":
				return "Maximum degree of the Vamana graph"
			case "AISAQ.build.pq_code_budget_gb_ratio":
				return "Size limit on the PQ code (compared with raw data)"
			case "AISAQ.build.search_list_size":
				return "Size of the candidate list during building graph"
			case "AISAQ.search.beam_width_ratio":
				return "Ratio between the maximum number of IO requests per search iteration and CPU number"
			default:
				return ""
			}
		},
	}
	p.IndexParam.Init(base.mgr)

	p.Enable = ParamItem{
		Key:          "knowhere.enable",
		Version:      "2.5.0",
		DefaultValue: "true",
		Export:       true,
		Doc:          "When enable this configuration, the index parameters defined following will be automatically populated as index parameters, without requiring user input.",
	}
	p.Enable.Init(base.mgr)

	p.ClusterType = ParamItem{
		Key:          "knowhere.cluster.type",
		Version:      "3.1.0",
		DefaultValue: "KMEANS",
		Export:       true,
		Doc:          "clustering implementation registered in Knowhere",
	}
	p.ClusterType.Init(base.mgr)

	p.ClusterEnableRouting = ParamItem{
		Key:          "knowhere.cluster.enableRouting",
		Version:      "3.1.0",
		DefaultValue: "true",
		Export:       true,
		Doc:          "Control whether vector queries use Cluster Index routing and per-segment candidate budget.",
	}
	p.ClusterEnableRouting.Init(base.mgr)

	p.ClusterQueryHeadTopK = ParamItem{
		Key:          "knowhere.cluster.queryHeadTopK",
		Version:      "3.1.0",
		DefaultValue: "16",
		Export:       true,
		Doc:          "Default number of non-empty centroids probed in HeadIndex.",
	}
	p.ClusterQueryHeadTopK.Init(base.mgr)

	p.ClusterQuerySegmentBudget = ParamItem{
		Key:          "knowhere.cluster.querySegmentBudget",
		Version:      "3.1.0",
		DefaultValue: "5.0",
		Export:       true,
		Doc:          "Total segment candidate budget multiplier c for budget_k = ceil(c * topK).",
	}
	p.ClusterQuerySegmentBudget.Init(base.mgr)

	p.ClusterQuerySegmentMinimalK = ParamItem{
		Key:          "knowhere.cluster.querySegmentMinimalK",
		Version:      "3.1.0",
		DefaultValue: "20",
		Export:       true,
		Doc:          "Minimum per-segment search candidate floor minimal_k.",
	}
	p.ClusterQuerySegmentMinimalK.Init(base.mgr)

	p.ClusterQuerySearchOnGroupHit = ParamItem{
		Key:          "knowhere.cluster.querySearchOnGroupHit",
		Version:      "3.1.0",
		DefaultValue: "true",
		Export:       true,
		Doc:          "Search segments in a hit Group with minimal scope even when the segment lacks the specific probed centroids.",
	}
	p.ClusterQuerySearchOnGroupHit.Init(base.mgr)

	p.AnalyzeParam = ParamGroup{
		KeyPrefix: "knowhere.cluster.analyze.",
		Version:   "3.1.0",
		Export:    true,
		Doc:       "parameters passed through to the Knowhere clustering analyze implementation",
		GetFunc: func() map[string]string {
			return p.getClusterSubgroup("cluster.analyze.")
		},
	}
	p.AnalyzeParam.Init(base.mgr)

	p.CompactionPlanParam = ParamGroup{
		KeyPrefix: "knowhere.cluster.compactionPlan.",
		Version:   "3.1.0",
		Export:    true,
		Doc:       "parameters passed through to the Knowhere clustering compaction plan implementation",
		GetFunc: func() map[string]string {
			return p.getClusterSubgroup("cluster.compactionPlan.")
		},
	}
	p.CompactionPlanParam.Init(base.mgr)

	p.ClusterIndexType = ParamItem{
		Key:          "knowhere.cluster.index.index_type",
		Version:      "3.1.0",
		DefaultValue: "HNSW",
		Export:       true,
		Doc:          "Index type for the snapshot cluster head index (automatically falls back to FLAT when num_centroids == 1).",
	}
	p.ClusterIndexType.Init(base.mgr)

	p.ClusterIndexParam = ParamGroup{
		KeyPrefix: "knowhere.cluster.index.",
		Version:   "3.1.0",
		Export:    true,
		Doc:       "Snapshot cluster head index parameters",
		GetFunc: func() map[string]string {
			return p.getClusterSubgroup("cluster.index.")
		},
	}
	p.ClusterIndexParam.Init(base.mgr)
}

func (p *knowhereConfig) getClusterSubgroup(subPrefix string) map[string]string {
	matched := make(map[string]string)
	for k, v := range p.IndexParam.GetValue() {
		if len(k) > len(subPrefix) && strings.EqualFold(k[:len(subPrefix)], subPrefix) {
			matched[k[len(subPrefix):]] = v
		}
	}
	return matched
}

func (p *knowhereConfig) GetClusterIndexParams() map[string]string {
	params := p.ClusterIndexParam.GetValue()
	delete(params, common.MetricTypeKey)
	delete(params, common.DimKey)
	params[common.IndexTypeKey] = p.ClusterIndexType.GetValue()
	return params
}

func (p *knowhereConfig) GetAnalyzeParams() map[string]string {
	return p.AnalyzeParam.GetValue()
}

func (p *knowhereConfig) GetCompactionPlanParams() map[string]string {
	return p.CompactionPlanParam.GetValue()
}

func (p *knowhereConfig) getIndexParam(indexType string, stage string) map[string]string {
	matchedParam := make(map[string]string)

	params := p.IndexParam.GetValue()
	prefix := indexType + "." + stage + "."

	for k, v := range params {
		if strings.HasPrefix(k, prefix) {
			matchedParam[strings.TrimPrefix(k, prefix)] = v
		}
	}

	return matchedParam
}

func GetKeyFromSlice(indexParams []*commonpb.KeyValuePair, key string) string {
	for _, param := range indexParams {
		if param.Key == key {
			return param.Value
		}
	}
	return ""
}

func (p *knowhereConfig) GetRuntimeParameter(stage string) (map[string]string, error) {
	params := make(map[string]string)

	if stage == BuildStage {
		params[BuildDramBudgetKey] = fmt.Sprintf("%f", float32(hardware.GetFreeMemoryCount())/(1<<30))
	}

	return params, nil
}

func (p *knowhereConfig) UpdateIndexParams(indexType string, stage string, indexParams []*commonpb.KeyValuePair) ([]*commonpb.KeyValuePair, error) {
	defaultParams := p.getIndexParam(indexType, stage)

	for key, val := range defaultParams {
		if GetKeyFromSlice(indexParams, key) == "" {
			indexParams = append(indexParams,
				&commonpb.KeyValuePair{
					Key:   key,
					Value: val,
				})
		}
	}

	overrideIndexType := GetKeyFromSlice(indexParams, OverrideIndexTypeKey)
	if overrideIndexType != "" {
		overrideIndexParams := p.getIndexParam(overrideIndexType, stage)
		mlog.Info(context.TODO(), "override index params", mlog.String("overrideIndexType", overrideIndexType), mlog.Any("overrideIndexParams", overrideIndexParams))
		for key, val := range overrideIndexParams {
			indexParams = append(indexParams,
				&commonpb.KeyValuePair{
					Key:   key,
					Value: val,
				})
		}

		// Replace the original index_type with override_index_type
		for i, param := range indexParams {
			if param.Key == common.IndexTypeKey {
				indexParams[i].Value = overrideIndexType
				break
			}
		}
	}

	return indexParams, nil
}

func (p *knowhereConfig) MergeIndexParams(indexType string, stage string, indexParam map[string]string) (map[string]string, error) {
	defaultParams := p.getIndexParam(indexType, stage)

	for key, val := range defaultParams {
		_, existed := indexParam[key]
		if !existed {
			indexParam[key] = val
		}
	}

	return indexParam, nil
}

func (p *knowhereConfig) HasIndexParams(indexType, stage string) bool {
	return len(p.getIndexParam(indexType, stage)) > 0
}

func (p *knowhereConfig) MergeIndexParamsJSON(indexType, stage string, params map[string]any) error {
	defaultParams := p.getIndexParam(indexType, stage)
	if len(defaultParams) == 0 {
		return nil
	}

	rawParams := params[common.SearchParamKey].(string)
	if rawParams == "" {
		rawParams = "{}"
	}

	searchParams := make(map[string]json.RawMessage)
	if err := json.Unmarshal([]byte(rawParams), &searchParams); err != nil {
		return err
	}
	if searchParams == nil {
		return merr.WrapErrParameterInvalidMsg("search params must be a JSON object")
	}
	for key, value := range defaultParams {
		if _, exists := searchParams[key]; exists {
			continue
		}
		rawValue := json.RawMessage(value)
		if !json.Valid(rawValue) {
			rawValue, _ = json.Marshal(value)
		}
		searchParams[key] = rawValue
	}

	merged, err := json.Marshal(searchParams)
	if err != nil {
		return err
	}
	params[common.SearchParamKey] = string(merged)
	return nil
}

func (p *knowhereConfig) MergeResourceParams(vecFieldSize uint64, stage string, indexParam map[string]string) (map[string]string, error) {
	param, _ := p.GetRuntimeParameter(stage)

	for key, val := range param {
		indexParam[key] = val
	}

	indexParam[VecFieldSizeKey] = fmt.Sprintf("%f", float32(vecFieldSize)/(1<<30))

	return indexParam, nil
}
