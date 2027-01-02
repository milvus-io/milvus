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

package indexparamcheck

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ValidateIndexParams performs structural validation on an index definition.
// Moved from internal/datacoord so that rootcoord's add-function-field bound-index
// prepare can share it with datacoord's CreateIndex/AlterIndex/snapshot restore paths.
func ValidateIndexParams(index *model.Index, isVectorField bool) error {
	if err := checkDuplicateKey(index.IndexParams, "indexParams"); err != nil {
		return err
	}
	if err := checkDuplicateKey(index.UserIndexParams, "userIndexParams"); err != nil {
		return err
	}
	if err := checkDuplicateKey(index.TypeParams, "typeParams"); err != nil {
		return err
	}
	indexType := common.GetIndexType(index.IndexParams)
	indexParams := funcutil.KeyValuePair2Map(index.IndexParams)
	userIndexParams := funcutil.KeyValuePair2Map(index.UserIndexParams)
	if err := ValidateMmapIndexParams(indexType, indexParams); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid mmap index params: %s", err.Error())
	}
	if err := ValidateMmapIndexParams(indexType, userIndexParams); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid mmap user index params: %s", err.Error())
	}
	if err := ValidateOffsetCacheIndexParams(indexType, indexParams); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid offset cache index params: %s", err.Error())
	}
	if err := ValidateOffsetCacheIndexParams(indexType, userIndexParams); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid offset cache index params: %s", err.Error())
	}
	if err := ValidateVisibleIndexParams(isVectorField, indexParams); err != nil {
		return err
	}
	if err := ValidateVisibleIndexParams(isVectorField, userIndexParams); err != nil {
		return err
	}
	if err := ValidateUniqueIndexParams(indexType, indexParams); err != nil {
		return err
	}
	if _, ok := userIndexParams[common.IndexUniqueKey]; ok {
		if err := ValidateUniqueIndexParams(indexType, userIndexParams); err != nil {
			return err
		}
	}
	if rawParams, ok := userIndexParams[common.ParamsKey]; ok {
		if expanded, err := funcutil.JSONToMap(rawParams); err == nil {
			if _, hasUnique := expanded[common.IndexUniqueKey]; hasUnique {
				if err := ValidateUniqueIndexParams(indexType, expanded); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// checkDuplicateKey rejects duplicated keys in a key-value pair list.
func checkDuplicateKey(kvs []*commonpb.KeyValuePair, tag string) error {
	keySet := typeutil.NewSet[string]()
	for _, kv := range kvs {
		if keySet.Contain(kv.GetKey()) {
			return merr.WrapErrParameterInvalidMsg("duplicate %s key in %s params", kv.GetKey(), tag)
		}
		keySet.Insert(kv.GetKey())
	}
	return nil
}

// FillFunctionOutputIndexParams applies the function-type-specific defaults and
// constraints to the index params of a function output field. Shared by the
// create_index path (proxy createIndexTask.parseFunctionParamsToIndex) and the
// add-function-field bound-index prepare (rootcoord), so both produce identical
// build params (e.g. knowhere requires bm25_k1/bm25_b/bm25_avgdl for BM25).
func FillFunctionOutputIndexParams(functionType schemapb.FunctionType, indexParamsMap map[string]string) error {
	switch functionType {
	case schemapb.FunctionType_Unknown:
		return merr.WrapErrParameterInvalidMsg("unknown function type encountered")

	case schemapb.FunctionType_BM25:
		// set default BM25 params if not provided in index params
		if _, ok := indexParamsMap["bm25_k1"]; !ok {
			indexParamsMap["bm25_k1"] = "1.2"
		}

		if _, ok := indexParamsMap["bm25_b"]; !ok {
			indexParamsMap["bm25_b"] = "0.75"
		}

		if _, ok := indexParamsMap["bm25_avgdl"]; !ok {
			indexParamsMap["bm25_avgdl"] = "100"
		}

		if metricType, ok := indexParamsMap[common.MetricTypeKey]; !ok {
			indexParamsMap[common.MetricTypeKey] = metric.BM25
		} else if metricType != metric.BM25 {
			return merr.WrapErrParameterInvalidMsg("index metric type of BM25 function output field must be BM25, got %s", metricType)
		}

	default:
		return nil
	}

	return nil
}

// RefineTypeKey is the autoindex build-param key carrying the refine type for
// dense float vector indexes.
const RefineTypeKey = "refine_type"

// WrapUserIndexParams builds the canonical user-index-params of an
// AUTOINDEX-resolved index. Shared by the create_index path (proxy) and the
// add-function-field bound-index prepare (rootcoord): datacoord's checkParams
// dedupes a later create_index by comparing exactly these pairs, so both paths
// must persist the same shape.
func WrapUserIndexParams(metricType string) []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{
			Key:   common.IndexTypeKey,
			Value: common.AutoIndexName,
		},
		{
			Key:   common.MetricTypeKey,
			Value: metricType,
		},
	}
}

// ResolveAutoIndexParams validates an AutoIndex request, overlays its supported
// user parameters on the selected physical configuration, and returns the
// normalized user-facing parameters persisted with the index.
func ResolveAutoIndexParams(userParams, autoIndexConfig map[string]string) (map[string]string, []*commonpb.KeyValuePair, bool, error) {
	allowedKeys := map[string]struct{}{
		common.IndexTypeKey:     {},
		common.MetricTypeKey:    {},
		common.MRLDimKey:        {},
		common.WithMRLRefineKey: {},
	}
	for key := range userParams {
		if _, ok := allowedKeys[key]; !ok {
			return nil, nil, false, merr.WrapErrParameterInvalidMsg("only metric type can be passed when use AutoIndex")
		}
	}
	if indexType, ok := userParams[common.IndexTypeKey]; ok && indexType != common.AutoIndexName {
		return nil, nil, false, merr.WrapErrParameterInvalidMsg("only metric type can be passed when use AutoIndex")
	}

	resolvedAutoIndexParams := make(map[string]string, len(autoIndexConfig)+2)
	for key, value := range autoIndexConfig {
		resolvedAutoIndexParams[key] = value
	}

	metricType := autoIndexConfig[common.MetricTypeKey]
	userMetricType, userMetricTypeSpecified := userParams[common.MetricTypeKey]
	if userMetricTypeSpecified {
		metricType = userMetricType
		resolvedAutoIndexParams[common.MetricTypeKey] = userMetricType
	}

	resolvedUserParams := WrapUserIndexParams(metricType)
	_, hasMRLDim := userParams[common.MRLDimKey]
	_, hasWithRefine := userParams[common.WithMRLRefineKey]
	if hasMRLDim || hasWithRefine {
		mrlDim, withRefine, enabled, err := parseMRLParams(userParams)
		if err != nil {
			return nil, nil, false, err
		}
		if !enabled {
			delete(resolvedAutoIndexParams, common.MRLDimKey)
			delete(resolvedAutoIndexParams, common.WithMRLRefineKey)
		} else {
			dimStr := strconv.FormatInt(mrlDim, 10)
			resolvedAutoIndexParams[common.MRLDimKey] = dimStr
			if withRefine {
				resolvedAutoIndexParams[common.WithMRLRefineKey] = "true"
			} else if hasWithRefine {
				delete(resolvedAutoIndexParams, common.WithMRLRefineKey)
			}
		}
	}
	if _, hasResolvedMRL := resolvedAutoIndexParams[common.MRLDimKey]; hasResolvedMRL {
		mrlDim, withRefine, enabled, err := parseMRLParams(resolvedAutoIndexParams)
		if err != nil {
			return nil, nil, false, err
		}
		if !enabled {
			delete(resolvedAutoIndexParams, common.MRLDimKey)
			delete(resolvedAutoIndexParams, common.WithMRLRefineKey)
		} else {
			dimStr := strconv.FormatInt(mrlDim, 10)
			resolvedAutoIndexParams[common.MRLDimKey] = dimStr
			resolvedUserParams = append(resolvedUserParams, &commonpb.KeyValuePair{Key: common.MRLDimKey, Value: dimStr})
			if withRefine {
				resolvedAutoIndexParams[common.WithMRLRefineKey] = "true"
				resolvedUserParams = append(resolvedUserParams, &commonpb.KeyValuePair{Key: common.WithMRLRefineKey, Value: "true"})
			} else {
				delete(resolvedAutoIndexParams, common.WithMRLRefineKey)
			}
		}
	} else {
		// Do not leak a config-only default with_mrl_refine onto non-MRL requests.
		delete(resolvedAutoIndexParams, common.WithMRLRefineKey)
	}

	return resolvedAutoIndexParams, resolvedUserParams, userMetricTypeSpecified, nil
}

// AdjustAutoIndexParamsByDataType adjusts autoindex params based on vector data type.
// If data_type is bf16 and refine_type is fp16/fp32, adjust to BF16.
// If data_type is fp16 and refine_type is bf16/fp32, adjust to FP16.
// Other refine_type values (e.g., sq8) are not modified.
func AdjustAutoIndexParamsByDataType(config map[string]string, dataType schemapb.DataType) map[string]string {
	if config == nil {
		return config
	}
	refineType, hasRefine := config[RefineTypeKey]
	if !hasRefine {
		return config
	}

	refineTypeLower := strings.ToLower(refineType)
	var requiredRefineType string

	switch dataType {
	case schemapb.DataType_Float16Vector:
		// fp16 data requires fp16 refine, adjust if refine_type is bf16/fp32
		if refineTypeLower == "bf16" || refineTypeLower == "fp32" {
			requiredRefineType = "FP16"
		}
	case schemapb.DataType_BFloat16Vector:
		// bf16 data requires bf16 refine, adjust if refine_type is fp16/fp32
		if refineTypeLower == "fp16" || refineTypeLower == "fp32" {
			requiredRefineType = "BF16"
		}
	}

	if requiredRefineType == "" {
		return config
	}

	adjusted := make(map[string]string, len(config))
	for k, v := range config {
		adjusted[k] = v
	}
	adjusted[RefineTypeKey] = requiredRefineType
	return adjusted
}

// GetDenseFloatAutoIndexParams returns the autoindex build params for dense
// float vector fields. Large-topk params apply only when autoindex is enabled
// (cloud instance) and the collection is in large-topk query mode.
func GetDenseFloatAutoIndexParams(collectionProperties []*commonpb.KeyValuePair) map[string]string {
	autoIndexCfg := &paramtable.Get().AutoIndexConfig
	if autoIndexCfg.Enable.GetAsBool() && common.IsQueryModeLargeTopK(collectionProperties...) {
		return autoIndexCfg.LargeTopKIndexParams.GetAsJSONMap()
	}
	return autoIndexCfg.IndexParams.GetAsJSONMap()
}

// GetSparseAutoIndexParams returns the metric-specific sparse autoindex build
// params. BM25 function output fields select the BM25 config even when the
// request omits metric_type. Each metric-specific ParamItem falls back to the
// legacy autoIndex.params.sparse.build key when it is not configured.
func GetSparseAutoIndexParams(metricType string, functionType schemapb.FunctionType) map[string]string {
	autoIndexCfg := &paramtable.Get().AutoIndexConfig
	var config map[string]string
	if metricType == metric.BM25 || functionType == schemapb.FunctionType_BM25 {
		config = autoIndexCfg.SparseBM25IndexParams.GetAsJSONMap()
	} else {
		config = autoIndexCfg.SparseIPIndexParams.GetAsJSONMap()
	}
	if len(config) == 0 {
		return autoIndexCfg.SparseIndexParams.GetAsJSONMap()
	}
	return config
}

// PrepareFunctionOutputIndexParams expands the user-provided extra params of a
// function output field's bound index and produces its concrete build params.
// An explicit index_type passes through unchanged (function-type defaults
// applied). A missing or AUTOINDEX index_type is resolved from the AutoIndex
// config of the field's vector type under the create_index AUTOINDEX rules:
// besides index_type only metric_type may be supplied, and a user-specified
// metric wins over the config one. One deliberate divergence: for a BM25
// function the required metric is known authoritatively, so a config-injected
// (non-user) metric is forced to BM25 instead of failing the BM25 metric check.
// Likewise, a MinHash function requires MHJACCARD: an omitted metric selects
// the deduplicate config, while an explicitly conflicting metric is rejected.
// Returns resolvedByAutoIndex=true when the AutoIndex path was taken so callers
// persist the canonical AUTOINDEX user params (WrapUserIndexParams). Shared by
// proxy validation and rootcoord materialization so both operate on identical
// params.
func PrepareFunctionOutputIndexParams(functionType schemapb.FunctionType, field *schemapb.FieldSchema, collectionProperties, extraParams []*commonpb.KeyValuePair) (map[string]string, bool, error) {
	indexParamsMap, err := ExpandIndexParams(extraParams)
	if err != nil {
		return nil, false, err
	}
	// AutoIndex resolution triggers only when the index_type KEY is absent or its
	// value is exactly AUTOINDEX — same presence-based rule as create_index. A
	// present-but-empty value is a malformed request that stays on the explicit
	// path and is rejected downstream by the checker-existence validation.
	indexType, hasIndexType := indexParamsMap[common.IndexTypeKey]
	if hasIndexType && indexType != common.AutoIndexName {
		if err := FillFunctionOutputIndexParams(functionType, indexParamsMap); err != nil {
			return nil, false, err
		}
		return indexParamsMap, false, nil
	}

	allowed := 0
	if hasIndexType {
		allowed++
	}
	userMetric, userMetricSpecified := indexParamsMap[common.MetricTypeKey]
	if userMetricSpecified {
		allowed++
	}
	if len(indexParamsMap) > allowed {
		return nil, false, merr.WrapErrParameterInvalidMsg(
			"only metric type can be passed when use AutoIndex for the bound index of function output field %q", field.GetName())
	}
	if functionType == schemapb.FunctionType_MinHash && userMetricSpecified && userMetric != metric.MHJACCARD {
		return nil, false, merr.WrapErrParameterInvalidMsg(
			"index metric type of MinHash function output field must be MHJACCARD, got %s", userMetric)
	}

	autoIndexCfg := &paramtable.Get().AutoIndexConfig
	var config map[string]string
	switch {
	case typeutil.IsDenseFloatVectorType(field.GetDataType()):
		config = AdjustAutoIndexParamsByDataType(GetDenseFloatAutoIndexParams(collectionProperties), field.GetDataType())
	case typeutil.IsSparseFloatVectorType(field.GetDataType()):
		config = GetSparseAutoIndexParams(userMetric, functionType)
	case typeutil.IsBinaryVectorType(field.GetDataType()):
		// A MinHash output field with no user metric must resolve to the
		// deduplicate config (MINHASH_LSH/MHJACCARD): the generic binary config
		// would build an index that cannot serve MinHash searches. Same
		// function-knows-best rule as the BM25 metric forcing below.
		if (userMetricSpecified && funcutil.SliceContain(DeduplicateMetrics, userMetric)) ||
			(!userMetricSpecified && functionType == schemapb.FunctionType_MinHash) {
			// The cloud create_index path gates deduplicate autoindex behind
			// autoIndex.params.deduplicate.enable; mirror it. The OSS
			// create_index path ignores the gate, so OSS stays ungated here too.
			if autoIndexCfg.Enable.GetAsBool() && !autoIndexCfg.EnableDeduplicateIndex.GetAsBool() {
				return nil, false, merr.WrapErrParameterInvalidMsg(
					"Deduplicate index is not enabled, cannot resolve the bound index of function output field %q via AutoIndex", field.GetName())
			}
			config = autoIndexCfg.DeduplicateIndexParams.GetAsJSONMap()
		} else {
			config = autoIndexCfg.BinaryIndexParams.GetAsJSONMap()
		}
	case typeutil.IsIntVectorType(field.GetDataType()):
		config = autoIndexCfg.IntVectorIndexParams.GetAsJSONMap()
	default:
		return nil, false, merr.WrapErrParameterInvalidMsg(
			"AutoIndex for the bound index of function output field %q is not supported on data type %s",
			field.GetName(), field.GetDataType().String())
	}
	for k, v := range config {
		indexParamsMap[k] = v
	}
	if userMetricSpecified {
		// the user's metric type is first class citizen, same as create_index.
		indexParamsMap[common.MetricTypeKey] = userMetric
	} else if functionType == schemapb.FunctionType_BM25 {
		indexParamsMap[common.MetricTypeKey] = metric.BM25
	}
	if err := FillFunctionOutputIndexParams(functionType, indexParamsMap); err != nil {
		return nil, false, err
	}
	return indexParamsMap, true, nil
}

// Keep the original decimal tokens for integer limits. Converting through
// float64 would turn e.g. 2097152 into 2.097152e+06 before integer validation.
// Other parameters retain the conversions used by funcutil.JSONToMap.
func expandJSONIndexParams(input string) (map[string]string, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(input), &fields); err != nil {
		return nil, merr.Wrap(err, "unmarshal params failed")
	}
	params := make(map[string]string, len(fields))
	for key, raw := range fields {
		if (key == SortBlockRowsKey || key == SortBlockBytesKey || key == minHashLSHBandKey) && raw[0] != '"' {
			params[key] = string(raw)
			continue
		}
		var value any
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, merr.Wrap(err, "unmarshal params failed")
		}
		params[key] = fmt.Sprint(value)
	}
	return params, nil
}

// ExpandIndexParams flattens user-provided index extra params into a plain map,
// expanding the legacy JSON-encoded common.ParamsKey entry, and rejecting
// duplicated keys. Top-level keys take precedence over entries inside
// common.ParamsKey regardless of KeyValuePair slice order.
func ExpandIndexParams(extraParams []*commonpb.KeyValuePair) (map[string]string, error) {
	indexParamsMap := make(map[string]string, len(extraParams))
	keys := typeutil.NewSet[string]()
	var nestedParams map[string]string
	for _, kv := range extraParams {
		if keys.Contain(kv.GetKey()) {
			return nil, merr.WrapErrParameterInvalidMsg("duplicated index param (key=%s) (value=%s) found", kv.GetKey(), kv.GetValue())
		}
		keys.Insert(kv.GetKey())
		if kv.GetKey() == common.ParamsKey {
			params, err := expandJSONIndexParams(kv.GetValue())
			if err != nil {
				return nil, err
			}
			nestedParams = params
		} else {
			indexParamsMap[kv.GetKey()] = kv.GetValue()
		}
	}
	for k, v := range nestedParams {
		if _, exists := indexParamsMap[k]; !exists {
			indexParamsMap[k] = v
		}
	}
	return indexParamsMap, nil
}

// CheckIndexParamsSize rejects index params whose total size exceeds
// proxy.maxIndexParamsSize. Moved from proxy so every DDL boundary that
// accepts index params (create_index and the add-function-field bound index)
// enforces the same limit.
func CheckIndexParamsSize(size int) error {
	maxIndexParamsSize := paramtable.Get().ProxyCfg.MaxIndexParamsSize.GetAsInt()
	if size > maxIndexParamsSize {
		return merr.WrapErrParameterInvalidMsg("index params size exceeds limit: %d > %d", size, maxIndexParamsSize)
	}
	return nil
}

// ValidateIndexParamsSize checks the total size of a key-value pair list.
func ValidateIndexParamsSize(params ...*commonpb.KeyValuePair) error {
	size := 0
	for _, param := range params {
		size += len(param.GetKey()) + len(param.GetValue())
	}
	return CheckIndexParamsSize(size)
}

// ValidateIndexParamsMapSize checks the total size of an expanded params map.
func ValidateIndexParamsMapSize(params map[string]string) error {
	size := 0
	for k, v := range params {
		size += len(k) + len(v)
	}
	return CheckIndexParamsSize(size)
}

// FillDimension copies the dimension from the field schema into the index
// params (rejecting a mismatch), so index build always sees the field's real
// dimension. Moved from proxy for DDL-boundary reuse.
func FillDimension(field *schemapb.FieldSchema, indexParams map[string]string) error {
	if !typeutil.IsVectorType(field.GetDataType()) {
		return nil
	}
	params := make([]*commonpb.KeyValuePair, 0, len(field.GetTypeParams())+len(field.GetIndexParams()))
	params = append(params, field.GetTypeParams()...)
	params = append(params, field.GetIndexParams()...)
	dimensionInSchema, err := funcutil.GetAttrByKeyFromRepeatedKV(common.DimKey, params)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("dimension not found in schema")
	}
	dimension, exist := indexParams[common.DimKey]
	if exist {
		if dimensionInSchema != dimension {
			return merr.WrapErrParameterInvalidMsg("dimension mismatch, dimension in schema: %s, dimension: %s", dimensionInSchema, dimension)
		}
	} else {
		indexParams[common.DimKey] = dimensionInSchema
	}
	return nil
}

// ValidateArrayIndexField rejects ARRAY layouts unsupported by scalar indexes.
// Snapshot restore and index build dispatch bypass the full create-index checks.
func ValidateArrayIndexField(field *schemapb.FieldSchema) error {
	if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		return merr.WrapErrParameterInvalidMsg("indexing recursive ARRAY field %s is not supported", field.GetName())
	}
	if field.GetDataType() == schemapb.DataType_Array && field.GetElementNullable() && !typeutil.IsStructSubField(field.GetName()) {
		return merr.WrapErrParameterInvalidMsg("indexing element-nullable ARRAY field %s is not supported yet", field.GetName())
	}
	return nil
}

const minHashLSHBandKey = "mh_lsh_band"

func validateMinHashLSHBand(field *schemapb.FieldSchema, params map[string]string) error {
	raw, ok := params[minHashLSHBandKey]
	if !ok {
		return nil
	}
	band, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || band <= 0 {
		return merr.WrapErrParameterInvalidMsg("mh_lsh_band must be a positive integer, got %q", raw)
	}
	// ValidateMinHashFunction enforces 32 bits per hash, even when num_hashes
	// is inferred. User-supplied binary signatures can use other element widths.
	if field.GetIsFunctionOutput() && field.GetDataType() == schemapb.DataType_BinaryVector {
		dim, err := strconv.ParseInt(params[common.DimKey], 10, 64)
		if err != nil || dim <= 0 || dim%32 != 0 {
			return merr.WrapErrParameterInvalidMsg("invalid MinHash output dimension %q", params[common.DimKey])
		}
		if numHashes := dim / 32; band > numHashes {
			return merr.WrapErrParameterInvalidMsg("mh_lsh_band (%d) must not exceed num_hashes (%d)", band, numHashes)
		}
	}
	return nil
}

// ValidateFieldIndexParams runs the field-aware index validation that the
// create_index path applies (params size, checker existence, dimension
// fill+match, data-type compatibility, train-params validation), so the
// add-function-field bound-index path enforces identical rules at every DDL
// boundary, including callers that reach rootcoord directly.
func ValidateFieldIndexParams(field *schemapb.FieldSchema, indexParamsMap map[string]string) error {
	if err := ValidateArrayIndexField(field); err != nil {
		return err
	}
	if field.GetDataType() == schemapb.DataType_ArrayOfVector {
		metricType := indexParamsMap[common.MetricTypeKey]
		if err := ValidateArrayOfVectorMetricType(field.GetElementType(), field.GetElementNullable(), metricType); err != nil {
			return err
		}
	}

	if err := ValidateIndexParamsMapSize(indexParamsMap); err != nil {
		return err
	}
	if err := ValidateWarmupIndexParams(indexParamsMap); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid warmup params: %s", err.Error())
	}
	if err := ValidateVisibleIndexParams(typeutil.IsVectorType(field.GetDataType()), indexParamsMap); err != nil {
		return err
	}
	indexType := indexParamsMap[common.IndexTypeKey]
	if err := ValidateUniqueIndexParams(indexType, indexParamsMap); err != nil {
		return err
	}
	checker, err := GetIndexCheckerMgrInstance().GetChecker(indexType)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid index type: %s", indexType)
	}

	// For ArrayOfVector with non-EmbList metrics, each embedding in the array is
	// indexed independently as a regular vector; resolve the effective data type
	// used for compatibility checks (same rule as the create_index path).
	effectiveDataType := field.GetDataType()
	effectiveElementType := field.GetElementType()
	if typeutil.IsArrayOfVectorType(field.GetDataType()) &&
		!funcutil.SliceContain(EmbListMetrics, indexParamsMap[common.MetricTypeKey]) {
		effectiveDataType = field.GetElementType()
		effectiveElementType = schemapb.DataType_None
	}

	if typeutil.IsVectorType(field.GetDataType()) && !typeutil.IsSparseFloatVectorType(field.GetDataType()) {
		if err := FillDimension(field, indexParamsMap); err != nil {
			return err
		}
	}
	if indexType == "MINHASH_LSH" {
		if err := validateMinHashLSHBand(field, indexParamsMap); err != nil {
			return err
		}
	}

	effectiveField := field
	if effectiveDataType != field.GetDataType() {
		effectiveField = proto.Clone(field).(*schemapb.FieldSchema)
		effectiveField.DataType = effectiveDataType
		effectiveField.ElementType = effectiveElementType
	}

	if err := checker.CheckValidDataType(indexType, effectiveField); err != nil {
		return err
	}
	trainParams, err := prepareMRLTrainParams(field, indexParamsMap)
	if err != nil {
		return err
	}
	return checker.CheckTrain(effectiveDataType, effectiveElementType, trainParams)
}

func parseMRLParams(params map[string]string) (int64, bool, bool, error) {
	withRefine := false
	if value, ok := params[common.WithMRLRefineKey]; ok {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return -1, false, false, merr.WrapErrParameterInvalidMsg("%s must be a boolean", common.WithMRLRefineKey)
		}
		withRefine = parsed
	}

	mrlValue, exists := params[common.MRLDimKey]
	if !exists {
		if withRefine {
			return -1, false, false, merr.WrapErrParameterInvalidMsg("%s requires a valid %s", common.WithMRLRefineKey, common.MRLDimKey)
		}
		return -1, false, false, nil
	}
	mrlDim, err := strconv.ParseInt(mrlValue, 10, 64)
	if err != nil {
		return -1, false, false, merr.WrapErrParameterInvalidMsg("%s must be an integer", common.MRLDimKey)
	}
	if mrlDim == -1 {
		if withRefine {
			return -1, false, false, merr.WrapErrParameterInvalidMsg("%s requires a valid %s", common.WithMRLRefineKey, common.MRLDimKey)
		}
		return -1, false, false, nil
	}
	return mrlDim, withRefine, true, nil
}

func prepareMRLTrainParams(field *schemapb.FieldSchema, indexParams map[string]string) (map[string]string, error) {
	_, hasMRLDim := indexParams[common.MRLDimKey]
	_, hasWithRefine := indexParams[common.WithMRLRefineKey]
	if !hasMRLDim && !hasWithRefine {
		return indexParams, nil
	}

	mrlDim, withRefine, enabled, err := parseMRLParams(indexParams)
	if err != nil {
		return nil, err
	}
	if !enabled {
		delete(indexParams, common.MRLDimKey)
		delete(indexParams, common.WithMRLRefineKey)
		return indexParams, nil
	}

	if !typeutil.IsDenseFloatVectorType(field.GetDataType()) || typeutil.IsArrayOfVectorType(field.GetDataType()) {
		return nil, merr.WrapErrParameterInvalidMsg("MRL supports only dense FLOAT_VECTOR, FLOAT16_VECTOR, and BFLOAT16_VECTOR fields")
	}
	metricType := indexParams[common.MetricTypeKey]
	if metricType != metric.L2 && metricType != metric.IP && metricType != metric.COSINE {
		return nil, merr.WrapErrParameterInvalidMsg("MRL supports only L2, IP, and COSINE metrics")
	}
	sourceDim, err := strconv.ParseInt(indexParams[common.DimKey], 10, 64)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("invalid source dimension for MRL")
	}
	if mrlDim <= 0 || mrlDim >= sourceDim {
		return nil, merr.WrapErrParameterInvalidMsg("%s must satisfy 0 < %s < dim", common.MRLDimKey, common.MRLDimKey)
	}

	dimStr := strconv.FormatInt(mrlDim, 10)
	indexParams[common.MRLDimKey] = dimStr
	if withRefine {
		indexParams[common.WithMRLRefineKey] = "true"
	} else {
		delete(indexParams, common.WithMRLRefineKey)
	}

	trainParams := make(map[string]string, len(indexParams))
	for key, value := range indexParams {
		trainParams[key] = value
	}
	delete(trainParams, common.MRLDimKey)
	delete(trainParams, common.WithMRLRefineKey)
	trainParams[common.DimKey] = dimStr
	return trainParams, nil
}

// ValidateIndexName enforces the index-name format rules. Moved from proxy so
// rootcoord's bound-index prepare applies the same rule to callers that reach
// it directly.
func ValidateIndexName(indexName string) error {
	indexName = strings.TrimSpace(indexName)

	if indexName == "" {
		return nil
	}
	invalidMsg := "Invalid index name: " + indexName + ". "
	if len(indexName) > paramtable.Get().ProxyCfg.MaxNameLength.GetAsInt() {
		msg := invalidMsg + "The length of a index name must be less than " + paramtable.Get().ProxyCfg.MaxNameLength.GetValue() + " characters."
		return merr.WrapErrParameterInvalidMsg("%s", msg)
	}

	firstChar := indexName[0]
	if firstChar != '_' && !isIndexNameAlpha(firstChar) {
		msg := invalidMsg + "The first character of a index name must be an underscore or letter."
		return merr.WrapErrParameterInvalidMsg("%s", msg)
	}

	for i := 1; i < len(indexName); i++ {
		c := indexName[i]
		if !validCharInIndexName(c) {
			msg := invalidMsg + "Index name can only contain numbers, letters, and underscores."
			return merr.WrapErrParameterInvalidMsg("%s", msg)
		}
	}
	return nil
}

func isIndexNameAlpha(c uint8) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

func validCharInIndexName(c byte) bool {
	return c == '_' || c == '[' || c == ']' || isIndexNameAlpha(c) || (c >= '0' && c <= '9')
}
