package paramtable

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type knowhereStageKey struct {
	indexType string
	stage     string
}

type knowhereParamSnapshot struct {
	epoch   uint64
	byStage map[knowhereStageKey]map[string]string
}

type knowhereConfig struct {
	Enable         ParamItem  `refreshable:"true"`
	IndexParam     ParamGroup `refreshable:"true"`
	MRLRefineRatio ParamItem  `refreshable:"false"`

	cache    atomic.Pointer[knowhereParamSnapshot]
	reloadMu sync.Mutex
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

	p.MRLRefineRatio = ParamItem{
		Key:          "knowhere.MRL.search.refine_ratio",
		Version:      "3.0.0",
		DefaultValue: "1.0",
		Export:       true,
		Doc:          "Server-only MRL refinement candidate multiplier, finite and >= 1. Applied at QueryNode startup; indexed search retrieves int(topk * ratio) candidates before full-dimensional reranking. SDK search parameters cannot override it.",
	}
	p.MRLRefineRatio.Init(base.mgr)
}

func buildKnowhereStageParamsMap(params map[string]string) map[knowhereStageKey]map[string]string {
	if len(params) == 0 {
		return nil
	}
	byStage := make(map[knowhereStageKey]map[string]string)
	for k, v := range params {
		idxDot := strings.IndexByte(k, '.')
		if idxDot <= 0 || idxDot+1 >= len(k) {
			continue
		}
		rest := k[idxDot+1:]
		stageDot := strings.IndexByte(rest, '.')
		if stageDot <= 0 || stageDot+1 >= len(rest) {
			continue
		}
		sk := knowhereStageKey{
			indexType: k[:idxDot],
			stage:     rest[:stageDot],
		}
		paramKey := rest[stageDot+1:]
		m := byStage[sk]
		if m == nil {
			m = make(map[string]string)
			byStage[sk] = m
		}
		m[paramKey] = v
	}
	return byStage
}

func (p *knowhereConfig) reloadSnapshot(mgr *config.Manager) *knowhereParamSnapshot {
	p.reloadMu.Lock()
	defer p.reloadMu.Unlock()

	epoch := mgr.CacheEpoch()
	if snap := p.cache.Load(); snap != nil && snap.epoch == epoch {
		return snap
	}

	snap := &knowhereParamSnapshot{
		epoch:   epoch,
		byStage: buildKnowhereStageParamsMap(p.IndexParam.GetValue()),
	}
	// Only publish if no concurrent config change invalidated this read mid-flight.
	if mgr.CacheEpoch() == epoch {
		p.cache.Store(snap)
	}
	return snap
}

func (p *knowhereConfig) getIndexParamReadOnly(indexType string, stage string) map[string]string {
	if p.IndexParam.GetFunc != nil {
		params := p.IndexParam.GetValue()
		prefix := indexType + "." + stage + "."
		var matched map[string]string
		for k, v := range params {
			if strings.HasPrefix(k, prefix) {
				if matched == nil {
					matched = make(map[string]string)
				}
				matched[strings.TrimPrefix(k, prefix)] = v
			}
		}
		return matched
	}
	mgr := p.IndexParam.manager
	if mgr == nil {
		return nil
	}
	epoch := mgr.CacheEpoch()
	snap := p.cache.Load()
	if snap == nil || snap.epoch != epoch {
		snap = p.reloadSnapshot(mgr)
	}
	return snap.byStage[knowhereStageKey{indexType: indexType, stage: stage}]
}

func (p *knowhereConfig) getIndexParam(indexType string, stage string) map[string]string {
	src := p.getIndexParamReadOnly(indexType, stage)
	matchedParam := make(map[string]string, len(src))
	for k, v := range src {
		matchedParam[k] = v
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
	defaultParams := p.getIndexParamReadOnly(indexType, stage)

	for key, val := range defaultParams {
		// MRL keys are immutable logical-index properties resolved at index
		// creation and persisted in index metadata; injecting them only at
		// build dispatch would cause build/load mismatches on QueryNode.
		if key == common.MRLDimKey || key == common.WithMRLRefineKey {
			continue
		}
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
		overrideIndexParams := p.getIndexParamReadOnly(overrideIndexType, stage)
		mlog.Info(context.TODO(), "override index params", mlog.String("overrideIndexType", overrideIndexType), mlog.Any("overrideIndexParams", overrideIndexParams))
		for key, val := range overrideIndexParams {
			if key == common.MRLDimKey || key == common.WithMRLRefineKey {
				continue
			}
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
	defaultParams := p.getIndexParamReadOnly(indexType, stage)

	for key, val := range defaultParams {
		_, existed := indexParam[key]
		if !existed {
			indexParam[key] = val
		}
	}

	return indexParam, nil
}

func (p *knowhereConfig) HasIndexParams(indexType, stage string) bool {
	return len(p.getIndexParamReadOnly(indexType, stage)) > 0
}

func (p *knowhereConfig) MergeIndexParamsJSON(indexType, stage string, params map[string]any) error {
	defaultParams := p.getIndexParamReadOnly(indexType, stage)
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
