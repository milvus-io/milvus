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

package indexparams

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	PQCodeBudgetRatioKey      = "pq_code_budget_gb_ratio"
	NumBuildThreadRatioKey    = "num_build_thread_ratio"
	SearchCacheBudgetRatioKey = "search_cache_budget_gb_ratio"
	NumLoadThreadRatioKey     = "num_load_thread_ratio"
	BeamWidthRatioKey         = "beamwidth_ratio"

	MaxDegreeKey         = "max_degree"
	SearchListSizeKey    = "search_list_size"
	PQCodeBudgetKey      = "pq_code_budget_gb"
	BuildDramBudgetKey   = "build_dram_budget_gb"
	NumBuildThreadKey    = "num_build_thread"
	SearchCacheBudgetKey = "search_cache_budget_gb"
	NumLoadThreadKey     = "num_load_thread"
	BeamWidthKey         = "beamwidth"

	MaxLoadThread = 64
	MaxBeamWidth  = 16
)

var (
	configableIndexParams    = typeutil.NewSet[string]()
	hotReloadableIndexParams = typeutil.NewSet[string]()
)

func init() {
	configableIndexParams.Insert(common.MmapEnabledKey)
	configableIndexParams.Insert(common.IndexOffsetCacheEnabledKey)
	configableIndexParams.Insert(common.WarmupKey)
	configableIndexParams.Insert(common.IndexVisibleKey)

	hotReloadableIndexParams.Insert(common.IndexVisibleKey)
}

func IsConfigableIndexParam(key string) bool {
	return configableIndexParams.Contain(key)
}

func IsHotReloadableIndexParam(key string) bool {
	return hotReloadableIndexParams.Contain(key)
}

// OnlyHotReloadableIndexParams reports whether an AlterIndex request only modifies
// or deletes hot-reloadable properties that do not require collection release.
func OnlyHotReloadableIndexParams(extraParams []*commonpb.KeyValuePair, deleteKeys []string) bool {
	if len(extraParams) == 0 && len(deleteKeys) == 0 {
		return false
	}
	for _, kv := range extraParams {
		if !IsHotReloadableIndexParam(kv.GetKey()) {
			return false
		}
	}
	for _, key := range deleteKeys {
		if !IsHotReloadableIndexParam(key) {
			return false
		}
	}
	return true
}

func getRowDataSizeOfFloatVector(numRows int64, dim int64) int64 {
	var floatValue float32
	/* #nosec G103 */
	return int64(unsafe.Sizeof(floatValue)) * dim * numRows
}

type BigDataIndexExtraParams struct {
	PQCodeBudgetGBRatio      float64
	BuildNumThreadsRatio     float64
	SearchCacheBudgetGBRatio float64
	LoadNumThreadRatio       float64
	BeamWidthRatio           float64
}

const (
	BuildRatioKey                   = "build_ratio"
	PrepareRatioKey                 = "prepare_ratio"
	DefaultPQCodeBudgetGBRatio      = 0.125
	DefaultBuildNumThreadsRatio     = 1.0
	DefaultSearchCacheBudgetGBRatio = 0.10
	DefaultLoadNumThreadRatio       = 8.0
	DefaultBeamWidthRatio           = 4.0
)

func NewBigDataExtraParamsFromJSON(jsonStr string) (*BigDataIndexExtraParams, error) {
	buffer, err := funcutil.JSONToMap(jsonStr)
	if err != nil {
		return nil, err
	}
	return NewBigDataExtraParamsFromMap(buffer)
}

func NewBigDataExtraParamsFromMap(value map[string]string) (*BigDataIndexExtraParams, error) {
	ret := &BigDataIndexExtraParams{}
	ret.SearchCacheBudgetGBRatio = DefaultSearchCacheBudgetGBRatio
	setSearchCache := false
	var err error
	buildRatio, ok := value[BuildRatioKey]
	if !ok {
		ret.PQCodeBudgetGBRatio = DefaultPQCodeBudgetGBRatio
		ret.BuildNumThreadsRatio = DefaultBuildNumThreadsRatio
	} else {
		valueMap1 := make(map[string]float64)
		err = json.Unmarshal([]byte(buildRatio), &valueMap1)
		if err != nil {
			return ret, err
		}
		PQCodeBudgetGBRatio, ok := valueMap1["pq_code_budget_gb"]
		if !ok {
			ret.PQCodeBudgetGBRatio = DefaultPQCodeBudgetGBRatio
		} else {
			ret.PQCodeBudgetGBRatio = PQCodeBudgetGBRatio
		}
		BuildNumThreadsRatio, ok := valueMap1["num_threads"]
		if !ok {
			ret.BuildNumThreadsRatio = DefaultBuildNumThreadsRatio
		} else {
			ret.BuildNumThreadsRatio = BuildNumThreadsRatio
		}
		SearchCacheBudgetGBRatio, ok := valueMap1["search_cache_budget_gb"]
		if ok {
			ret.SearchCacheBudgetGBRatio = SearchCacheBudgetGBRatio
			setSearchCache = true
		}
	}

	prepareRatio, ok := value[PrepareRatioKey]
	if !ok {
		ret.SearchCacheBudgetGBRatio = DefaultSearchCacheBudgetGBRatio
		ret.LoadNumThreadRatio = DefaultLoadNumThreadRatio
	} else {
		valueMap2 := make(map[string]float64)
		err = json.Unmarshal([]byte(prepareRatio), &valueMap2)
		if err != nil {
			return ret, err
		}
		SearchCacheBudgetGBRatio, ok := valueMap2["search_cache_budget_gb"]
		if ok && !setSearchCache {
			ret.SearchCacheBudgetGBRatio = SearchCacheBudgetGBRatio
		}
		LoadNumThreadRatio, ok := valueMap2["num_threads"]
		if !ok {
			ret.LoadNumThreadRatio = DefaultLoadNumThreadRatio
		} else {
			ret.LoadNumThreadRatio = LoadNumThreadRatio
		}
	}
	beamWidthRatioStr, ok := value[BeamWidthRatioKey]
	if !ok {
		ret.BeamWidthRatio = DefaultBeamWidthRatio
	} else {
		beamWidthRatio, err := strconv.ParseFloat(beamWidthRatioStr, 64)
		if err != nil {
			ret.BeamWidthRatio = DefaultBeamWidthRatio
		} else {
			ret.BeamWidthRatio = beamWidthRatio
		}
	}

	return ret, nil
}

func fillDiskIndexValues(params *paramtable.ComponentParam, indexParams map[string]string, onlyMissing bool) error {
	maxDegree := params.CommonCfg.MaxDegree.GetValue()
	searchListSize := params.CommonCfg.SearchListSize.GetValue()
	pqCodeBudgetGBRatio := params.CommonCfg.PQCodeBudgetGBRatio.GetValue()
	buildNumThreadsRatio := params.CommonCfg.BuildNumThreadsRatio.GetValue()
	searchCacheBudgetGBRatio := params.CommonCfg.SearchCacheBudgetGBRatio.GetValue()

	if params.AutoIndexConfig.Enable.GetAsBool() {
		autoIndexParams := params.AutoIndexConfig.IndexParams.GetAsJSONMap()
		if val, ok := autoIndexParams[MaxDegreeKey]; ok {
			maxDegree = val
		} else if !onlyMissing {
			return merr.WrapErrParameterInvalidMsg("index param max_degree not exist")
		}
		if val, ok := autoIndexParams[SearchListSizeKey]; ok {
			searchListSize = val
		} else if !onlyMissing {
			return merr.WrapErrParameterInvalidMsg("index param search_list_size not exist")
		}
		extraRaw := params.AutoIndexConfig.ExtraParams.GetValue()
		if !onlyMissing {
			extraParams, err := NewBigDataExtraParamsFromJSON(extraRaw)
			if err != nil {
				return err
			}
			pqCodeBudgetGBRatio = fmt.Sprintf("%f", extraParams.PQCodeBudgetGBRatio)
			buildNumThreadsRatio = fmt.Sprintf("%f", extraParams.BuildNumThreadsRatio)
			searchCacheBudgetGBRatio = fmt.Sprintf("%f", extraParams.SearchCacheBudgetGBRatio)
		} else if extraRaw != "" {
			if rawMap, err := funcutil.JSONToMap(extraRaw); err == nil {
				if extraParams, err := NewBigDataExtraParamsFromMap(rawMap); err == nil {
					if _, hasBuildRatio := rawMap[BuildRatioKey]; hasBuildRatio {
						pqCodeBudgetGBRatio = fmt.Sprintf("%f", extraParams.PQCodeBudgetGBRatio)
						buildNumThreadsRatio = fmt.Sprintf("%f", extraParams.BuildNumThreadsRatio)
					}
					if _, hasPrepareRatio := rawMap[PrepareRatioKey]; hasPrepareRatio {
						searchCacheBudgetGBRatio = fmt.Sprintf("%f", extraParams.SearchCacheBudgetGBRatio)
					}
				}
			}
		}
	}

	for key, val := range map[string]string{
		MaxDegreeKey:              maxDegree,
		SearchListSizeKey:         searchListSize,
		PQCodeBudgetRatioKey:      pqCodeBudgetGBRatio,
		NumBuildThreadRatioKey:    buildNumThreadsRatio,
		SearchCacheBudgetRatioKey: searchCacheBudgetGBRatio,
	} {
		if onlyMissing {
			if _, exists := indexParams[key]; exists {
				continue
			}
		}
		indexParams[key] = val
	}

	return nil
}

// FillDiskIndexParams fill ratio params to index param on proxy node
// Which will be used to calculate build and load params
func FillDiskIndexParams(params *paramtable.ComponentParam, indexParams map[string]string) error {
	return fillDiskIndexValues(params, indexParams, false)
}

// FillMissingDiskIndexParams fills only missing ratio params without overwriting explicit overrides.
func FillMissingDiskIndexParams(params *paramtable.ComponentParam, indexParams map[string]string) error {
	return fillDiskIndexValues(params, indexParams, true)
}

// FillMissingDiskIndexBuildParams fills any missing DiskANN build params in a KeyValuePair slice.
func FillMissingDiskIndexBuildParams(params *paramtable.ComponentParam, indexParams []*commonpb.KeyValuePair) ([]*commonpb.KeyValuePair, error) {
	result := slices.Clone(indexParams)
	existing := make(map[string]string, len(result))
	for _, kv := range result {
		existing[kv.GetKey()] = kv.GetValue()
	}
	if err := FillMissingDiskIndexParams(params, existing); err != nil {
		return indexParams, err
	}
	for _, key := range []string{
		MaxDegreeKey,
		SearchListSizeKey,
		PQCodeBudgetRatioKey,
		NumBuildThreadRatioKey,
		SearchCacheBudgetRatioKey,
	} {
		if GetIndexParams(result, key) == "" {
			if val, ok := existing[key]; ok {
				result = append(result, &commonpb.KeyValuePair{Key: key, Value: val})
			}
		}
	}
	return result, nil
}

func GetIndexParams(indexParams []*commonpb.KeyValuePair, key string) string {
	for _, param := range indexParams {
		if param.Key == key {
			return param.Value
		}
	}
	return ""
}

// UpdateDiskIndexBuildParams update index params for `buildIndex` (override search cache size in `CreateIndex`)
func UpdateDiskIndexBuildParams(params *paramtable.ComponentParam, indexParams []*commonpb.KeyValuePair) ([]*commonpb.KeyValuePair, error) {
	existedVal := GetIndexParams(indexParams, SearchCacheBudgetRatioKey)

	var searchCacheBudgetGBRatio string
	if params.AutoIndexConfig.Enable.GetAsBool() {
		extraParams, err := NewBigDataExtraParamsFromJSON(params.AutoIndexConfig.ExtraParams.GetValue())
		if err != nil {
			// AutoIndexConfig is server-side configuration, not request input.
			return indexParams, merr.WrapErrServiceInternalMsg("index param search_cache_budget_gb_ratio not exist in AutoIndex Config")
		}
		searchCacheBudgetGBRatio = fmt.Sprintf("%f", extraParams.SearchCacheBudgetGBRatio)
	} else {
		paramVal, err := strconv.ParseFloat(params.CommonCfg.SearchCacheBudgetGBRatio.GetValue(), 64)
		if err != nil {
			return indexParams, merr.WrapErrServiceInternalMsg("index param search_cache_budget_gb_ratio not exist in Config")
		}
		searchCacheBudgetGBRatio = fmt.Sprintf("%f", paramVal)
	}

	// append when not exist
	if len(existedVal) == 0 {
		indexParams = append(indexParams,
			&commonpb.KeyValuePair{
				Key:   SearchCacheBudgetRatioKey,
				Value: searchCacheBudgetGBRatio,
			})
		return indexParams, nil
	}
	// override when exist
	updatedParams := make([]*commonpb.KeyValuePair, 0, len(indexParams))
	for _, param := range indexParams {
		if param.Key == SearchCacheBudgetRatioKey {
			updatedParams = append(updatedParams,
				&commonpb.KeyValuePair{
					Key:   SearchCacheBudgetRatioKey,
					Value: searchCacheBudgetGBRatio,
				})
		} else {
			updatedParams = append(updatedParams,
				&commonpb.KeyValuePair{
					Key:   param.Key,
					Value: param.Value,
				})
		}
	}
	return updatedParams, nil
}

// SetDiskIndexBuildParams set index build params with ratio params on indexNode
// IndexNode cal build param with ratio params and cpu count, memory count...
func SetDiskIndexBuildParams(indexParams map[string]string, fieldDataSize int64) error {
	pqCodeBudgetGBRatioStr, ok := indexParams[PQCodeBudgetRatioKey]
	if !ok {
		return merr.WrapErrParameterInvalidMsg("index param pqCodeBudgetGBRatio not exist")
	}
	pqCodeBudgetGBRatio, err := strconv.ParseFloat(pqCodeBudgetGBRatioStr, 64)
	if err != nil {
		return err
	}
	buildNumThreadsRatioStr, ok := indexParams[NumBuildThreadRatioKey]
	if !ok {
		return merr.WrapErrParameterInvalidMsg("index param buildNumThreadsRatio not exist")
	}
	buildNumThreadsRatio, err := strconv.ParseFloat(buildNumThreadsRatioStr, 64)
	if err != nil {
		return err
	}

	searchCacheBudgetGBRatioStr, ok := indexParams[SearchCacheBudgetRatioKey]
	// set generate cache size when cache ratio param not set
	if ok {
		SearchCacheBudgetGBRatio, err := strconv.ParseFloat(searchCacheBudgetGBRatioStr, 64)
		if err != nil {
			return err
		}
		indexParams[SearchCacheBudgetKey] = fmt.Sprintf("%f", float32(fieldDataSize)*float32(SearchCacheBudgetGBRatio)/(1<<30))
	}
	indexParams[PQCodeBudgetKey] = fmt.Sprintf("%f", float32(fieldDataSize)*float32(pqCodeBudgetGBRatio)/(1<<30))
	indexParams[NumBuildThreadKey] = strconv.Itoa(int(float32(hardware.GetCPUNum()) * float32(buildNumThreadsRatio)))
	indexParams[BuildDramBudgetKey] = fmt.Sprintf("%f", float32(hardware.GetFreeMemoryCount())/(1<<30))
	return nil
}

func SetBitmapIndexLoadParams(params *paramtable.ComponentParam, indexParams map[string]string) {
	_, exist := indexParams[common.IndexOffsetCacheEnabledKey]
	if exist {
		return
	}
	indexParams[common.IndexOffsetCacheEnabledKey] = params.QueryNodeCfg.IndexOffsetCacheEnabled.GetValue()
}

// SetDiskIndexLoadParams set disk index load params with ratio params on queryNode
// QueryNode cal load params with ratio params ans cpu count...
func SetDiskIndexLoadParams(params *paramtable.ComponentParam, indexParams map[string]string, numRows int64) error {
	dimStr, ok := indexParams[common.DimKey]
	if !ok {
		// type param dim has been put into index params before build index
		return merr.WrapErrParameterInvalidMsg("type param dim not exist")
	}
	dim, err := strconv.ParseInt(dimStr, 10, 64)
	if err != nil {
		return err
	}

	var searchCacheBudgetGBRatio float64
	var loadNumThreadRatio float64
	var beamWidthRatio float64

	if params.AutoIndexConfig.Enable.GetAsBool() {
		extraParams, err := NewBigDataExtraParamsFromJSON(params.AutoIndexConfig.ExtraParams.GetValue())
		if err != nil {
			return err
		}
		searchCacheBudgetGBRatio = extraParams.SearchCacheBudgetGBRatio
		loadNumThreadRatio = extraParams.LoadNumThreadRatio
		beamWidthRatio = extraParams.BeamWidthRatio
	} else {
		searchCacheBudgetGBRatio, err = strconv.ParseFloat(params.CommonCfg.SearchCacheBudgetGBRatio.GetValue(), 64)
		if err != nil {
			return err
		}
		loadNumThreadRatio, err = strconv.ParseFloat(params.CommonCfg.LoadNumThreadRatio.GetValue(), 64)
		if err != nil {
			return err
		}
		beamWidthRatio, err = strconv.ParseFloat(params.CommonCfg.BeamWidthRatio.GetValue(), 64)
		if err != nil {
			return err
		}
	}

	indexParams[SearchCacheBudgetKey] = fmt.Sprintf("%f",
		float32(getRowDataSizeOfFloatVector(numRows, dim))*float32(searchCacheBudgetGBRatio)/(1<<30))

	numLoadThread := int(float32(hardware.GetCPUNum()) * float32(loadNumThreadRatio))
	if numLoadThread > MaxLoadThread {
		numLoadThread = MaxLoadThread
	}
	indexParams[NumLoadThreadKey] = strconv.Itoa(numLoadThread)

	beamWidth := int(float32(hardware.GetCPUNum()) * float32(beamWidthRatio))
	if beamWidth > MaxBeamWidth {
		beamWidth = MaxBeamWidth
	}
	indexParams[BeamWidthKey] = strconv.Itoa(beamWidth)

	return nil
}

func AppendPrepareLoadParams(params *paramtable.ComponentParam, indexParams map[string]string) error {
	loadParams := make(map[string]string)
	if params.AutoIndexConfig.Enable.GetAsBool() { // `enable` only for cloud instance.
		for k, v := range params.AutoIndexConfig.PrepareParams.GetAsJSONMap() {
			loadParams[k] = v
		}
		for k, v := range params.AutoIndexConfig.LoadAdaptParams.GetAsJSONMap() {
			loadParams[k] = v
		}
	}

	if params.KnowhereConfig.Enable.GetAsBool() {
		if _, err := params.KnowhereConfig.MergeIndexParams(indexParams[common.IndexTypeKey], paramtable.LoadStage, loadParams); err != nil {
			return err
		}
	}
	for k, v := range loadParams {
		if k == common.IndexTypeKey || k == paramtable.OverrideIndexTypeKey {
			continue
		}
		indexParams[k] = v
	}
	return nil
}

// JSONFlatIndexDeprecationReason is returned on successful logical index creation.
const JSONFlatIndexDeprecationReason = "JSON flat indexes are deprecated; the index definition is retained, but no physical index is built"

// IsJSONFlatIndex identifies logical-only JSON flat definitions, independently
// of the resolved index type or whether the path covers a root or subtree.
// The field type must come from a schema; non-JSON indexes may carry ignored JSON params.
func IsJSONFlatIndex(dataType schemapb.DataType, params []*commonpb.KeyValuePair) bool {
	if dataType != schemapb.DataType_JSON {
		return false
	}
	cast := strings.TrimSpace(GetIndexParams(params, common.JSONCastTypeKey))
	return strings.EqualFold(cast, "JSON") || cast == strconv.Itoa(int(schemapb.DataType_JSON))
}
