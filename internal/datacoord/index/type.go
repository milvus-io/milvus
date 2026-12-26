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

package index

import (
	stdjson "encoding/json"
	"io"
	"strings"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func isNoTrainIndex(indexType string) bool {
	return vecindexmgr.GetVecIndexMgrInstance().IsNoTrainIndex(indexType)
}

func isMvSupported(indexType string) bool {
	return vecindexmgr.GetVecIndexMgrInstance().IsMvSupported(indexType)
}

func isDiskANNIndex(indexType string) bool {
	return vecindexmgr.GetVecIndexMgrInstance().IsDiskANN(indexType)
}

func GetIndexParam(indexParams []*commonpb.KeyValuePair, key string) (string, error) {
	for _, p := range indexParams {
		if p.Key == key {
			return p.Value, nil
		}
	}
	return "", merr.WrapErrParameterInvalidMsg("%s not found", key)
}

func isTypedJSONArrayIndex(indexType, castType string) bool {
	if indexType != indexparamcheck.IndexHybrid && indexType != indexparamcheck.IndexSTLSORT {
		return false
	}
	return indexparamcheck.IsJSONArrayCastType(strings.ToUpper(strings.TrimSpace(castType)))
}

func CheckJSONArrayIndexEnabled(indexType, castType string) error {
	if isTypedJSONArrayIndex(indexType, castType) &&
		!Params.DataCoordCfg.EnableArraySortIndex.GetAsBool() {
		return merr.WrapErrServiceNotReadyMsg("JSON ARRAY HYBRID and STL_SORT are disabled by the cluster software upgrade gate")
	}
	return nil
}

// Explicit SORT on ordinary ARRAY is a new logical index type for old readers.
// Nested ARRAY SORT retains its existing admission rules.
func CheckOrdinaryArraySortIndex(field *schemapb.FieldSchema, indexType string, versions IndexEngineVersionManager) error {
	if field == nil || indexType != indexparamcheck.IndexSTLSORT || field.GetDataType() != schemapb.DataType_Array || typeutil.IsStructSubField(field.GetName()) {
		return nil
	}
	if !Params.DataCoordCfg.EnableArraySortIndex.GetAsBool() {
		return merr.WrapErrServiceNotReadyMsg("ARRAY STL_SORT is disabled by the cluster software upgrade gate")
	}
	resolvedVersion := int32(0)
	if versions != nil {
		resolvedVersion = versions.ResolveScalarIndexVersion()
	}
	if resolvedVersion < 3 {
		return merr.WrapErrParameterInvalidMsg("ARRAY STL_SORT requires the existing packed scalar index format (version >= 3)")
	}
	return nil
}

func RequiredJSONPathIndexVersion(indexType, castType string) int32 {
	if isTypedJSONArrayIndex(indexType, castType) {
		return 3 // Existing packed scalar index format; no new engine version.
	}
	return common.MinScalarIndexVersionForJsonPathMultiType
}

// checkFMIndexEngineVersion rejects FMINDEX creation when the cluster's resolved
// scalar index engine version is below MinScalarIndexVersionForFMINDEX. FMINDEX
// (scalar engine v5) is a new capability older nodes cannot handle:
// `ResolveScalarIndexVersion` aggregates QueryNode sessions, so passing here
// means no old QueryNode will be asked to LOAD a freshly built FMINDEX segment.
//
// This is shared by BOTH Server.CreateIndex and snapshotManager.RestoreIndexes:
// restore broadcasts the same CreateIndex DDL directly, so without this it could
// bypass the gate and create an FMINDEX index in a mixed-version cluster.
// FMINDEX is opt-in (never an AutoIndex-resolved type), so reject, don't downgrade.
//
// Caveat (unchanged): this gates the loaders, not the build workers
// (DataNode/IndexNode), which must be upgraded no later than the QueryNodes; the
// bundled upgrade script orders IndexNode/DataNode first. Gating build workers on
// scalar capability is a follow-up.
func CheckFMIndexEngineVersion(indexParams []*commonpb.KeyValuePair, resolvedScalarVersion int32) error {
	if common.GetIndexType(indexParams) != indexparamcheck.IndexFMINDEX {
		return nil
	}
	if resolvedScalarVersion < common.MinScalarIndexVersionForFMINDEX {
		return merr.WrapErrServiceNotReadyMsg(
			"FMINDEX requires scalar index engine version >= %d, current resolved version: %d (a rolling upgrade may still be in progress)",
			common.MinScalarIndexVersionForFMINDEX, resolvedScalarVersion)
	}
	return nil
}

// CheckArrayIndexSupport validates the array layout and resolved QueryNode
// version at creation, restore and build dispatch.
func CheckArrayIndexSupport(field *schemapb.FieldSchema, resolvedScalarVersion int32) error {
	if field.GetDataType() != schemapb.DataType_Array {
		return nil
	}
	if err := indexparamcheck.ValidateArrayIndexField(field); err != nil {
		return err
	}
	if !field.GetElementNullable() {
		return nil
	}
	if resolvedScalarVersion < common.MinScalarIndexVersionForElementNullable {
		return merr.WrapErrServiceNotReadyMsg(
			"scalar index on element-nullable field %s requires scalar index engine version >= %d, current resolved version: %d (a rolling upgrade may still be in progress)",
			field.GetName(), common.MinScalarIndexVersionForElementNullable, resolvedScalarVersion)
	}
	return nil
}

// updateBuildIndexParams applies the knowhere build-stage params for
// indexType to params. KnowhereConfig.UpdateIndexParams writes the elements
// of its input in place, and params usually are IndexMeta's shared,
// read-only list, so it gets a copy.
func updateBuildIndexParams(indexType string, params []*commonpb.KeyValuePair) ([]*commonpb.KeyValuePair, error) {
	return Params.KnowhereConfig.UpdateIndexParams(indexType, paramtable.BuildStage, common.CloneKeyValuePairs(params))
}

// transformIndexParams filters and canonicalizes entries from top-level KVs
// and nested "params" JSON objects, re-encoding surviving JSON objects canonically.
func transformIndexParams(params []*commonpb.KeyValuePair, transform func(key string, val any) (any, bool)) []*commonpb.KeyValuePair {
	out := make([]*commonpb.KeyValuePair, 0, len(params))
	for _, p := range params {
		k, v := p.GetKey(), p.GetValue()
		newVal, exclude := transform(k, v)
		if exclude {
			continue
		}
		if k == common.ParamsKey {
			// Decode a single JSON object (UseNumber preserves numeric literals) and transform nested keys.
			dec := stdjson.NewDecoder(strings.NewReader(v))
			dec.UseNumber()
			var nested map[string]any
			var trailing any
			if err := dec.Decode(&nested); err == nil && nested != nil && dec.Decode(&trailing) == io.EOF {
				for nk, nv := range nested {
					newNestedVal, drop := transform(nk, nv)
					if drop {
						delete(nested, nk)
					} else {
						nested[nk] = newNestedVal
					}
				}
				// Drop the whole "params" entry if no nested keys remain.
				if len(nested) == 0 {
					continue
				}
				if encoded, err := stdjson.Marshal(nested); err == nil {
					out = append(out, &commonpb.KeyValuePair{Key: k, Value: string(encoded)})
					continue
				}
			}
		}
		if s, ok := newVal.(string); ok && s != v {
			out = append(out, &commonpb.KeyValuePair{Key: k, Value: s})
		} else {
			out = append(out, p)
		}
	}
	return out
}

// filterIndexParams excludes matching entries from top-level KVs and nested
// "params" JSON objects, re-encoding surviving JSON objects canonically.
func filterIndexParams(params []*commonpb.KeyValuePair, exclude func(key string, val any) bool) []*commonpb.KeyValuePair {
	return transformIndexParams(params, func(key string, val any) (any, bool) {
		return val, exclude(key, val)
	})
}

func DeleteParams(from []*commonpb.KeyValuePair, deletes []string) []*commonpb.KeyValuePair {
	filtered := from
	if len(deletes) > 0 {
		deleteSet := typeutil.NewSet(deletes...)
		filtered = filterIndexParams(from, func(k string, _ any) bool {
			return deleteSet.Contain(k)
		})
	}
	params := make(map[string]string, len(filtered))
	for _, param := range filtered {
		params[param.GetKey()] = param.GetValue()
	}
	return lo.MapToSlice(params, func(k string, v string) *commonpb.KeyValuePair {
		return &commonpb.KeyValuePair{
			Key:   k,
			Value: v,
		}
	})
}

func UpdateParams(from []*commonpb.KeyValuePair, updates []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
	updateKeys := make([]string, 0, len(updates))
	for _, param := range updates {
		updateKeys = append(updateKeys, param.GetKey())
	}
	cleaned := DeleteParams(from, updateKeys)
	params := make(map[string]string, len(cleaned)+len(updates))
	for _, param := range cleaned {
		params[param.GetKey()] = param.GetValue()
	}

	for _, param := range updates {
		params[param.GetKey()] = param.GetValue()
	}

	return lo.MapToSlice(params, func(k string, v string) *commonpb.KeyValuePair {
		return &commonpb.KeyValuePair{
			Key:   k,
			Value: v,
		}
	})
}
