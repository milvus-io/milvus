// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License.

package indexparamcheck

import (
	"strconv"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// IndexType string.
type IndexType = string

// IndexType definitions
const (
	IndexVector IndexType = "VECINDEX"

	// scalar index
	IndexSTLSORT  IndexType = "STL_SORT"
	IndexTRIE     IndexType = "TRIE"
	IndexTrie     IndexType = "Trie"
	IndexBitmap   IndexType = "BITMAP"
	IndexHybrid   IndexType = "HYBRID" // BITMAP + INVERTED
	IndexINVERTED IndexType = "INVERTED"
	IndexNGRAM    IndexType = "NGRAM"
	IndexFMINDEX  IndexType = "FMINDEX"
	IndexRTREE    IndexType = "RTREE"

	// IndexKV is the KV index type (unique=true on primary key acts as the primary key index).
	IndexKV IndexType = common.KVIndexType

	AutoIndex IndexType = "AUTOINDEX"
)

// NormalizeScalarIndexType maps scalar index_type aliases to their canonical names.
func NormalizeScalarIndexType(indexType IndexType) IndexType {
	if indexType == IndexTrie {
		return IndexTRIE
	}
	return indexType
}

func IsScalarIndexType(indexType IndexType) bool {
	switch NormalizeScalarIndexType(indexType) {
	case IndexSTLSORT, IndexTRIE, IndexBitmap, IndexHybrid, IndexINVERTED, IndexNGRAM, IndexFMINDEX, IndexRTREE:
		return true
	default:
		return false
	}
}

// IsSegmentLevelIndex reports whether an index of indexType has a build task
// and index files for each segment. Channel-level indexes such as KV
// have neither.
func IsSegmentLevelIndex(indexType IndexType) bool {
	return indexType != IndexKV
}

// RequiresNoRawDataANNIndex identifies fields that cannot serve from raw data.
func RequiresNoRawDataANNIndex(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	return typeutil.IsVectorType(field.GetDataType()) && typeutil.IsExternalCollectionNoRawDataMode(schema)
}

// NoRawDataRequiredArtifacts identifies the indexes needed to serve without source data.
// HasTTLField records the property even when its named field is missing.
type NoRawDataRequiredArtifacts struct {
	ANNFieldIDs       []int64
	ANNFields         []*schemapb.FieldSchema
	HasTTLField       bool
	TTLFieldID        int64
	TTLFieldName      string
	TTLField          *schemapb.FieldSchema
	JSONFieldIDs      []int64
	TextMatchFieldIDs []int64
	TextMatchFields   []*schemapb.FieldSchema
}

// ResolveNoRawDataRequiredArtifacts returns the serving requirements in schema order.
func ResolveNoRawDataRequiredArtifacts(schema *schemapb.CollectionSchema) NoRawDataRequiredArtifacts {
	var required NoRawDataRequiredArtifacts
	if !typeutil.IsExternalCollectionNoRawDataMode(schema) {
		return required
	}
	required.TTLFieldName, required.HasTTLField = common.GetStringValue(schema.GetProperties(), common.CollectionTTLFieldKey)
	if required.HasTTLField {
		for _, field := range schema.GetFields() {
			if field.GetName() == required.TTLFieldName {
				required.TTLField = field
				required.TTLFieldID = field.GetFieldID()
				break
			}
		}
	}
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if RequiresNoRawDataANNIndex(schema, field) {
			required.ANNFieldIDs = append(required.ANNFieldIDs, field.GetFieldID())
			required.ANNFields = append(required.ANNFields, field)
		}
		if typeutil.IsJSONType(field.GetDataType()) {
			required.JSONFieldIDs = append(required.JSONFieldIDs, field.GetFieldID())
		}
		if typeutil.IsTextMatchEnabled(field) {
			required.TextMatchFieldIDs = append(required.TextMatchFieldIDs, field.GetFieldID())
			required.TextMatchFields = append(required.TextMatchFields, field)
		}
	}
	return required
}

// IsNoRawDataANNIndexType admits registered, trained vector indexes that can
// serve persisted artifacts without the external vector column.
func IsNoRawDataANNIndexType(indexType IndexType) bool {
	if indexType == "" || indexType == AutoIndex || IsScalarIndexType(indexType) {
		return false
	}
	if indexType == "FLAT" || indexType == "BIN_FLAT" ||
		indexType == "GPU_BRUTE_FORCE" || indexType == "GPU_CUVS_BRUTE_FORCE" ||
		indexType == "SCANN_DVR" || strings.HasSuffix(indexType, "_CC") {
		return false
	}
	feature, registered := vecindexmgr.GetVecIndexMgrInstance().GetFeature(indexType)
	return registered && feature&vecindexmgr.NOTrainFlag == 0
}

// IsNoRawDataTTLScalarIndexType reports whether indexType can evaluate Entity
// TTL filters (`ttl_field IS NULL OR ttl_field > now`) purely from the
// persisted scalar index without reading deleted external source Parquet data.
func IsNoRawDataTTLScalarIndexType(indexType IndexType) bool {
	return NormalizeScalarIndexType(indexType) == IndexSTLSORT
}

// IsEligibleNoRawDataTTLIndex reports whether an index definition on a
// no-raw-data collection's ttl_field is visible, unambiguous, and supported
// for index-only Entity TTL evaluation after Freeze.
func IsEligibleNoRawDataTTLIndex(indexParams, typeParams []*commonpb.KeyValuePair) bool {
	indexType := common.GetIndexType(indexParams)
	if !IsNoRawDataTTLScalarIndexType(indexType) {
		return false
	}
	if _, conflicting := ConflictingIndexType(indexType, indexParams, typeParams); conflicting {
		return false
	}
	visible, _ := common.IsIndexVisible(indexParams...)
	return visible
}

// validateNoRawDataIndexType checks whether indexType is admitted for a
// no-raw-data vector field (enforced at CreateIndex, Freeze admission, and
// QueryNode load).
func validateNoRawDataIndexType(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, indexType IndexType) error {
	if RequiresNoRawDataANNIndex(schema, field) && !IsNoRawDataANNIndexType(indexType) {
		return merr.WrapErrParameterInvalidMsg("index type %q is unsupported for no-raw-data vector field %q", indexType, field.GetName())
	}
	return nil
}

// ValidateNoRawDataPersistedIndexDefinition validates explicit IndexParams,
// explicit override_index_type, and TypeParams for an already-persisted
// no-raw-data vector index without applying local KnowhereConfig BuildStage
// overrides (which only affect new builds, not loading frozen collections).
func ValidateNoRawDataPersistedIndexDefinition(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, indexParams, typeParams []*commonpb.KeyValuePair) error {
	return validateNoRawDataIndexDefinition(schema, field, indexParams, typeParams, false)
}

// ValidateNoRawDataIndexDefinition is the canonical build-time validator for a
// no-raw-data vector index definition across explicit IndexParams,
// override_index_type, TypeParams, and build-stage KnowhereConfig overrides. It
// clones IndexParams before invoking KnowhereConfig.UpdateIndexParams so
// caller-owned metadata is never mutated in place.
func ValidateNoRawDataIndexDefinition(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, indexParams, typeParams []*commonpb.KeyValuePair) error {
	return validateNoRawDataIndexDefinition(schema, field, indexParams, typeParams, true)
}

func validateNoRawDataIndexDefinition(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, indexParams, typeParams []*commonpb.KeyValuePair, applyBuildConfig bool) error {
	if !RequiresNoRawDataANNIndex(schema, field) {
		return nil
	}
	baseType := common.GetIndexType(indexParams)
	if err := validateNoRawDataIndexType(schema, field, baseType); err != nil {
		return err
	}
	if conflicting, ok := ConflictingIndexType(baseType, indexParams); ok {
		return merr.WrapErrParameterInvalidMsg("no-raw-data index type %q conflicts with index type %q", baseType, conflicting)
	}
	effectiveType := baseType
	if override := paramtable.GetKeyFromSlice(indexParams, paramtable.OverrideIndexTypeKey); override != "" {
		if err := validateNoRawDataIndexType(schema, field, override); err != nil {
			return err
		}
		effectiveType = override
	}
	if applyBuildConfig {
		if pt := paramtable.Get(); pt != nil && pt.KnowhereConfig.Enable.GetAsBool() {
			cloned := common.CloneKeyValuePairs(indexParams)
			updated, err := pt.KnowhereConfig.UpdateIndexParams(baseType, paramtable.BuildStage, cloned)
			if err != nil {
				return merr.Wrap(err, "failed to resolve knowhere build index params")
			}
			if updatedType := common.GetIndexType(updated); updatedType != "" {
				if err := validateNoRawDataIndexType(schema, field, updatedType); err != nil {
					return err
				}
				if conflicting, ok := ConflictingIndexType(updatedType, updated); ok {
					return merr.WrapErrParameterInvalidMsg("no-raw-data effective index type %q conflicts with updated index type %q", updatedType, conflicting)
				}
				effectiveType = updatedType
			}
		}
	}
	if conflicting, ok := ConflictingIndexType(effectiveType, typeParams); ok {
		return merr.WrapErrParameterInvalidMsg("no-raw-data effective index type %q conflicts with type param index type %q", effectiveType, conflicting)
	}
	return nil
}

// ConflictingIndexType detects a rewrite by a later IndexParams entry or by
// TypeParams, which the native builder applies after IndexParams.
func ConflictingIndexType(indexType IndexType, params ...[]*commonpb.KeyValuePair) (IndexType, bool) {
	for _, bag := range params {
		for _, pair := range bag {
			if pair.GetKey() == common.IndexTypeKey && pair.GetValue() != indexType {
				return pair.GetValue(), true
			}
		}
	}
	return "", false
}

func IsGpuIndex(indexType IndexType) bool {
	return vecindexmgr.GetVecIndexMgrInstance().IsGPUVecIndex(indexType)
}

// IsVectorMmapIndex check if the vector index can be mmaped
func IsVectorMmapIndex(indexType IndexType) bool {
	return vecindexmgr.GetVecIndexMgrInstance().IsMMapSupported(indexType)
}

func IsOffsetCacheSupported(indexType IndexType) bool {
	return indexType == IndexBitmap
}

func IsDiskIndex(indexType IndexType) bool {
	return vecindexmgr.GetVecIndexMgrInstance().IsDiskANN(indexType)
}

func IsScalarMmapIndex(indexType IndexType) bool {
	switch NormalizeScalarIndexType(indexType) {
	case IndexSTLSORT, IndexINVERTED, IndexBitmap, IndexHybrid, IndexTRIE, IndexNGRAM, IndexFMINDEX:
		return true
	default:
		return false
	}
}

func ValidateMmapIndexParams(indexType IndexType, indexParams map[string]string) error {
	mmapEnable, ok := indexParams[common.MmapEnabledKey]
	if !ok {
		return nil
	}
	enable, err := strconv.ParseBool(mmapEnable)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid %s value: %s, expected: true, false", common.MmapEnabledKey, mmapEnable)
	}
	mmapSupport := indexType == AutoIndex || IsVectorMmapIndex(indexType) || IsScalarMmapIndex(indexType)
	if enable && !mmapSupport {
		return merr.WrapErrParameterInvalidMsg("index type %s does not support mmap", indexType)
	}
	return nil
}

func ValidateOffsetCacheIndexParams(indexType IndexType, indexParams map[string]string) error {
	offsetCacheEnable, ok := indexParams[common.IndexOffsetCacheEnabledKey]
	if !ok {
		return nil
	}
	enable, err := strconv.ParseBool(offsetCacheEnable)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid %s value: %s, expected: true, false", common.IndexOffsetCacheEnabledKey, offsetCacheEnable)
	}
	if enable && !IsOffsetCacheSupported(indexType) {
		return merr.WrapErrParameterInvalidMsg("only bitmap index support %s now", common.IndexOffsetCacheEnabledKey)
	}
	return nil
}

func ValidateWarmupIndexParams(indexParams map[string]string) error {
	warmupPolicy, ok := indexParams[common.WarmupKey]
	if !ok {
		return nil
	}
	if err := common.ValidateWarmupPolicy(warmupPolicy); err != nil {
		return err
	}
	return nil
}

func ValidateVisibleIndexParams(isVectorField bool, indexParams map[string]string) error {
	raw, ok := indexParams[common.IndexVisibleKey]
	if !ok {
		return nil
	}
	visible, err := strconv.ParseBool(raw)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid %s value: %s, expected: true, false", common.IndexVisibleKey, raw)
	}
	if isVectorField && !visible {
		return merr.WrapErrParameterInvalidMsg("hiding vector index via %s=false is not supported", common.IndexVisibleKey)
	}
	return nil
}

// ValidateUniqueIndexParams validates the "unique" index parameter.
// KV index requires unique=true; non-KV index types do not support unique.
func ValidateUniqueIndexParams(indexType IndexType, indexParams map[string]string) error {
	raw, ok := indexParams[common.IndexUniqueKey]
	if indexType == IndexKV {
		if !ok {
			return merr.WrapErrParameterInvalidMsg(
				"%s index requires %s=true; %s index currently only supports %s=true on the primary key field",
				IndexKV, common.IndexUniqueKey, IndexKV, common.IndexUniqueKey)
		}
		unique, err := strconv.ParseBool(raw)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("invalid %s value: %s, expected: true, false", common.IndexUniqueKey, raw)
		}
		if !unique {
			return merr.WrapErrParameterInvalidMsg(
				"%s index currently only supports %s=true on the primary key field, got %s=%s",
				IndexKV, common.IndexUniqueKey, common.IndexUniqueKey, raw)
		}
		return nil
	}
	if ok {
		if indexType == "" {
			return merr.WrapErrParameterInvalidMsg("%s parameter is only supported for %s index", common.IndexUniqueKey, IndexKV)
		}
		return merr.WrapErrParameterInvalidMsg("index type %s does not support %s parameter", indexType, common.IndexUniqueKey)
	}
	return nil
}
