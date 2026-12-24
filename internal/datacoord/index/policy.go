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
	"context"
	stdjson "encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func checkIdenticalJSON(index *model.Index, req *indexpb.CreateIndexRequest) bool {
	// Compare JSON path.
	jsonPath1, _ := GetIndexParam(index.IndexParams, common.JSONPathKey)
	jsonPath2, _ := GetIndexParam(req.GetIndexParams(), common.JSONPathKey)
	if jsonPath1 != jsonPath2 {
		return false
	}
	// Compare JSON cast type (case-insensitive).
	castType1, _ := GetIndexParam(index.IndexParams, common.JSONCastTypeKey)
	castType2, _ := GetIndexParam(req.GetIndexParams(), common.JSONCastTypeKey)
	if !strings.EqualFold(strings.TrimSpace(castType1), strings.TrimSpace(castType2)) {
		return false
	}
	// Compare JSON cast function (case-insensitive).
	castFunc1, _ := GetIndexParam(index.IndexParams, common.JSONCastFunctionKey)
	castFunc2, _ := GetIndexParam(req.GetIndexParams(), common.JSONCastFunctionKey)
	return strings.EqualFold(strings.TrimSpace(castFunc1), strings.TrimSpace(castFunc2))
}

func sameKeyValuePairs(a, b []*commonpb.KeyValuePair) bool {
	if len(a) != len(b) {
		return false
	}
	for _, p1 := range a {
		found := false
		for _, p2 := range b {
			if p2.Key == p1.Key && p2.Value == p1.Value {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

type scalarBuildKey struct {
	indexType      string
	jsonPath       string
	jsonCastType   string
	jsonCastFunc   string
	minGram        string
	maxGram        string
	fmSaSampleRate string
	fmBlockBytes   string
	bitmapLimit    string
	hybridLowType  string
	hybridHighType string
}

func normalizeScalarBuildKey(params []*commonpb.KeyValuePair, isJSON bool) (scalarBuildKey, bool) {
	normalizeInt := func(raw string) string {
		if n, err := strconv.Atoi(raw); err == nil {
			return strconv.Itoa(n)
		}
		return raw
	}
	// NGRAM native parsing uses std::from_chars<uint64_t>, which accepts leading
	// zeros but rejects leading '+' or whitespace.
	normalizeUnsignedInt := func(raw string) string {
		if n, err := strconv.ParseUint(raw, 10, 64); err == nil {
			return strconv.FormatUint(n, 10)
		}
		return raw
	}
	var (
		rawType        string
		jsonPath       string
		jsonCastType   string
		jsonCastFunc   string
		minGram        string
		maxGram        string
		fmSaSampleRate string
		hasFmSample    bool
		fmBlockBytes   string
		hasFmBlock     bool
		bitmapLimit    string
		hybridLowType  string
		hybridHighType string
	)
	for _, p := range params {
		switch p.GetKey() {
		case common.IndexTypeKey:
			rawType = p.GetValue()
		case common.JSONPathKey:
			jsonPath = p.GetValue()
		case common.JSONCastTypeKey:
			jsonCastType = p.GetValue()
		case common.JSONCastFunctionKey:
			jsonCastFunc = p.GetValue()
		case indexparamcheck.MinGramKey:
			minGram = p.GetValue()
		case indexparamcheck.MaxGramKey:
			maxGram = p.GetValue()
		case indexparamcheck.FmSaSampleRateKey:
			fmSaSampleRate = p.GetValue()
			hasFmSample = true
		case indexparamcheck.FmBlockBytesKey:
			fmBlockBytes = p.GetValue()
			hasFmBlock = true
		case common.BitmapCardinalityLimitKey:
			bitmapLimit = p.GetValue()
		case common.HybridLowCardinalityIndexTypeKey:
			hybridLowType = p.GetValue()
		case common.HybridHighCardinalityIndexTypeKey:
			hybridHighType = p.GetValue()
		}
	}
	if !indexparamcheck.IsScalarIndexType(rawType) {
		return scalarBuildKey{}, false
	}
	normType := indexparamcheck.NormalizeScalarIndexType(rawType)
	key := scalarBuildKey{
		indexType: normType,
	}
	if isJSON {
		key.jsonPath = jsonPath
		key.jsonCastType = strings.ToUpper(strings.TrimSpace(jsonCastType))
		// NGRAM, flat JSON, and JSON array projections never apply json_cast_function.
		if normType != indexparamcheck.IndexNGRAM &&
			key.jsonCastType != "JSON" &&
			!indexparamcheck.IsJSONArrayCastType(key.jsonCastType) {
			key.jsonCastFunc = strings.ToUpper(strings.TrimSpace(jsonCastFunc))
		}
	}
	switch normType {
	case indexparamcheck.IndexNGRAM:
		key.minGram = normalizeUnsignedInt(minGram)
		key.maxGram = normalizeUnsignedInt(maxGram)
	case indexparamcheck.IndexFMINDEX:
		if hasFmSample {
			key.fmSaSampleRate = normalizeInt(fmSaSampleRate)
		} else {
			key.fmSaSampleRate = strconv.Itoa(indexparamcheck.FmSaSampleRateDefault)
		}
		if hasFmBlock {
			key.fmBlockBytes = normalizeInt(fmBlockBytes)
		} else {
			key.fmBlockBytes = strconv.Itoa(indexparamcheck.FmBlockBytesDefault)
		}
	case indexparamcheck.IndexHybrid:
		key.bitmapLimit = normalizeInt(bitmapLimit)
		if hybridLowType != "" {
			key.hybridLowType = indexparamcheck.NormalizeScalarIndexType(hybridLowType)
		}
		if hybridHighType != "" {
			key.hybridHighType = indexparamcheck.NormalizeScalarIndexType(hybridHighType)
		}
	}
	return key, true
}

// findScalarAutoIndexDrift matches an existing scalar AutoIndex when the server's
// default AutoIndex type drifted after creation. Kept self-contained so it can be
// removed cleanly once scalar AutoIndex is deprecated.
func findScalarAutoIndexDrift(candidates []*model.Index, req *indexpb.CreateIndexRequest) *model.Index {
	reqType, _ := GetIndexParam(req.GetUserIndexParams(), common.IndexTypeKey)
	if !req.GetIsAutoIndex() && reqType != common.AutoIndexName {
		return nil
	}
	ignoreDrift := func(k string, v any) bool {
		if indexparams.IsConfigableIndexParam(k) {
			return true
		}
		switch k {
		case common.JSONPathKey, common.JSONCastTypeKey, common.JSONCastFunctionKey:
			return true
		case common.IndexTypeKey:
			s, ok := v.(string)
			return ok && s == common.AutoIndexName
		default:
			return false
		}
	}
	reqFiltered := filterIndexParams(req.GetUserIndexParams(), ignoreDrift)
	matches := func(idx *model.Index) bool {
		idxType, _ := GetIndexParam(idx.UserIndexParams, common.IndexTypeKey)
		if !idx.IsAutoIndex && idxType != common.AutoIndexName {
			return false
		}
		return checkIdenticalJSON(idx, req) &&
			sameKeyValuePairs(filterIndexParams(idx.UserIndexParams, ignoreDrift), reqFiltered)
	}
	if reqName := req.GetIndexName(); reqName != "" {
		idx, ok := lo.Find(candidates, func(idx *model.Index) bool {
			return idx.IndexName == reqName && matches(idx)
		})
		return lo.Ternary(ok, idx, nil)
	}
	driftMatches := lo.Filter(candidates, func(idx *model.Index, _ int) bool {
		return matches(idx)
	})
	if len(driftMatches) == 1 {
		return driftMatches[0]
	}
	return nil
}

func canonicalizeMRLParam(k string, v any) (any, bool) {
	switch k {
	case common.MRLDimKey:
		switch val := v.(type) {
		case string:
			if dim, err := strconv.ParseInt(val, 10, 64); err == nil {
				if dim == -1 {
					return nil, true
				}
				return strconv.FormatInt(dim, 10), false
			}
		case stdjson.Number:
			if dim, err := val.Int64(); err == nil {
				if dim == -1 {
					return nil, true
				}
				return strconv.FormatInt(dim, 10), false
			}
		}
	case common.WithMRLRefineKey:
		switch val := v.(type) {
		case bool:
			if !val {
				return nil, true
			}
			return "true", false
		case string:
			if b, err := strconv.ParseBool(val); err == nil {
				if !b {
					return nil, true
				}
				return "true", false
			}
		}
	}
	return v, false
}

func effectiveMRLParams(params []*commonpb.KeyValuePair) (dim int64, withRefine bool, hasAny bool) {
	dim = -1
	for _, p := range params {
		switch p.GetKey() {
		case common.MRLDimKey:
			if parsed, err := strconv.ParseInt(p.GetValue(), 10, 64); err == nil && parsed > 0 {
				dim = parsed
				hasAny = true
			}
		case common.WithMRLRefineKey:
			if parsed, err := strconv.ParseBool(p.GetValue()); err == nil && parsed {
				withRefine = true
				hasAny = true
			}
		}
	}
	if dim <= 0 {
		withRefine = false
	}
	return dim, withRefine, hasAny
}

func checkParams(ctx context.Context, fieldIndex *model.Index, req *indexpb.CreateIndexRequest) bool {
	metaTypeParams := DeleteParams(fieldIndex.TypeParams, []string{common.MmapEnabledKey, common.WarmupKey})
	reqTypeParams := DeleteParams(req.GetTypeParams(), []string{common.MmapEnabledKey, common.WarmupKey})
	if !sameKeyValuePairs(metaTypeParams, reqTypeParams) {
		return false
	}

	idxType, _ := GetIndexParam(fieldIndex.UserIndexParams, common.IndexTypeKey)
	useAutoIndex := fieldIndex.IsAutoIndex || idxType == common.AutoIndexName
	if useAutoIndex {
		metaDim, metaRefine, metaHas := effectiveMRLParams(fieldIndex.IndexParams)
		reqDim, reqRefine, reqHas := effectiveMRLParams(req.GetIndexParams())
		if (metaHas || reqHas) && (metaDim != reqDim || metaRefine != reqRefine) {
			return false
		}
	}
	normalizeForCompare := func(k string, v any) (any, bool) {
		if indexparams.IsConfigableIndexParam(k) {
			return nil, true
		}
		return canonicalizeMRLParam(k, v)
	}
	metaUserParams := transformIndexParams(fieldIndex.UserIndexParams, normalizeForCompare)
	reqUserParams := transformIndexParams(req.GetUserIndexParams(), normalizeForCompare)
	if len(metaUserParams) != len(reqUserParams) {
		return false
	}
	for _, param1 := range metaUserParams {
		exist := false
		for _, param2 := range reqUserParams {
			if param2.Key == param1.Key && param2.Value == param1.Value {
				exist = true
				break
			}
			if param1.Key == common.MetricTypeKey &&
				param2.Key == param1.Key &&
				useAutoIndex &&
				!req.GetUserAutoindexMetricTypeSpecified() {
				mlog.Warn(ctx, "user not specify autoindex metric type, autoindex config has changed, use old metric for compatibility",
					mlog.String("old metric type", param1.Value), mlog.String("new metric type", param2.Value))
				exist = true
				break
			}
		}
		if !exist {
			return false
		}
	}
	return true
}

// PlanCreateIndex validates index creation policy, resolves unnamed index names,
// and checks collection-wide name uniqueness and idempotency in a single read-locked pass.
func (m *IndexMeta) PlanCreateIndex(
	ctx context.Context,
	req *indexpb.CreateIndexRequest,
	defaultBaseName string,
	isVector bool,
	isJSON bool,
) (UniqueID, string, error) {
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()

	reqName := req.GetIndexName()
	reqPath, _ := GetIndexParam(req.GetIndexParams(), common.JSONPathKey)
	targetName := lo.Ternary(reqName != "", reqName, defaultBaseName)

	// Collect active indexes on the target field (scoped by json_path for JSON) and any name collision.
	var candidates []*model.Index
	var collidingIndex *model.Index
	for _, idx := range m.Indexes[req.GetCollectionID()] {
		if idx.IsDeleted {
			continue
		}
		if (targetName == idx.IndexName || req.GetFieldID() == idx.FieldID) &&
			IsPKIndex(idx) && idx.State == commonpb.IndexState_Failed {
			// The index inspector drops a failed primary key index without
			// user action, so the create can succeed once the drop is done.
			return 0, "", merr.WrapErrServiceNotReadyMsg("the failed %s index %s of collection %d is being dropped, retry later",
				common.KVIndexType, idx.IndexName, req.GetCollectionID())
		}
		if idx.FieldID == req.GetFieldID() {
			idxPath, _ := GetIndexParam(idx.IndexParams, common.JSONPathKey)
			if isVector || !isJSON || idxPath == reqPath {
				candidates = append(candidates, idx)
			}
		}
		if idx.IndexName == targetName && (collidingIndex == nil || idx.IndexID < collidingIndex.IndexID) {
			collidingIndex = idx
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].IndexID < candidates[j].IndexID
	})

	reqKey, hasReqKey := normalizeScalarBuildKey(req.GetIndexParams(), isJSON)
	sameBuildKey := func(idx *model.Index) bool {
		idxKey, ok := normalizeScalarBuildKey(idx.IndexParams, isJSON)
		return hasReqKey && ok && idxKey == reqKey
	}

	reqIsPKIndex := common.GetIndexType(req.GetIndexParams()) == common.KVIndexType
	// 1. Idempotency check (PK index, vector index, normalized build key first, then legacy scalar AutoIndex drift fallback).
	var matchedIdx *model.Index
	if reqIsPKIndex {
		reqUnique, reqHasUnique := common.IsIndexUnique(req.GetIndexParams()...)
		matchedIdx, _ = lo.Find(candidates, func(idx *model.Index) bool {
			if reqName != "" && idx.IndexName != reqName {
				return false
			}
			if !IsPKIndex(idx) {
				return false
			}
			idxUnique, idxHasUnique := common.IsIndexUnique(idx.IndexParams...)
			return reqHasUnique && idxHasUnique && reqUnique == idxUnique
		})
	} else if isVector {
		matchedIdx, _ = lo.Find(candidates, func(idx *model.Index) bool {
			return (reqName == "" || idx.IndexName == reqName) && checkParams(ctx, idx, req)
		})
	} else if !hasReqKey {
		// Fallback for scalar/JSON indexes without a recognized index_type.
		matchedIdx, _ = lo.Find(candidates, func(idx *model.Index) bool {
			return (reqName == "" || idx.IndexName == reqName) && checkParams(ctx, idx, req) && (!isJSON || checkIdenticalJSON(idx, req))
		})
	} else if reqName != "" {
		if idx, ok := lo.Find(candidates, func(idx *model.Index) bool {
			return idx.IndexName == reqName && sameBuildKey(idx)
		}); ok {
			matchedIdx = idx
		} else {
			matchedIdx = findScalarAutoIndexDrift(candidates, req)
		}
	} else if idx, ok := lo.Find(candidates, func(idx *model.Index) bool {
		return idx.IndexName == defaultBaseName && sameBuildKey(idx)
	}); ok {
		matchedIdx = idx
	} else if idx := findScalarAutoIndexDrift(candidates, req); idx != nil {
		matchedIdx = idx
	} else if idx, ok := lo.Find(candidates, sameBuildKey); ok {
		matchedIdx = idx
	}

	if matchedIdx != nil {
		if reqVisible, reqHasVisible := common.IsIndexVisible(req.GetIndexParams()...); reqHasVisible {
			existingVisible, _ := common.IsIndexVisible(matchedIdx.IndexParams...)
			if reqVisible != existingVisible {
				return 0, "", merr.WrapErrParameterInvalidMsg(
					"index %q already exists with %s=%t; use AlterIndex to change %s",
					matchedIdx.IndexName,
					common.IndexVisibleKey,
					existingVisible,
					common.IndexVisibleKey)
			}
		}
		return matchedIdx.IndexID, matchedIdx.IndexName, ErrIndexOperationIgnored
	}

	// 2. Permanent InputError validations (single vector index, primary key index exclusivity, scalar dedup, per-field cap,
	// and explicit collection-wide index name collision).
	if reqIsPKIndex || slices.ContainsFunc(candidates, IsPKIndex) {
		if len(candidates) > 0 {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"creating multiple indexes alongside a %s index on field %d is not supported",
				common.KVIndexType, req.GetFieldID())
		}
	}
	if isVector {
		if len(candidates) > 0 {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"creating multiple indexes on a vector field is not supported")
		}
	} else {
		if dup, ok := lo.Find(candidates, sameBuildKey); ok {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"field %d already has index %q with the same definition",
				req.GetFieldID(),
				dup.IndexName)
		}
		maxScalarIndexes := paramtable.Get().DataCoordCfg.MultiScalarIndexMaxNumPerField.GetAsInt()
		if len(candidates) >= maxScalarIndexes {
			return 0, "", merr.WrapErrParameterInvalidMsg(
				"field %d already has %d indexes, the limit is %d",
				req.GetFieldID(),
				len(candidates),
				maxScalarIndexes)
		}
	}

	if collidingIndex != nil && reqName != "" {
		mlog.Warn(ctx, "index name is already used by another index in this collection",
			mlog.String("source index", fmt.Sprintf("{index_name: %s, field_id: %d, index_params: %v, user_params: %v, type_params: %v}",
				collidingIndex.IndexName, collidingIndex.FieldID, collidingIndex.IndexParams, collidingIndex.UserIndexParams, collidingIndex.TypeParams)),
			mlog.String("current index", fmt.Sprintf("{index_name: %s, field_id: %d, index_params: %v, user_params: %v, type_params: %v}",
				req.GetIndexName(), req.GetFieldID(), req.GetIndexParams(), req.GetUserIndexParams(), req.GetTypeParams())))
		return 0, "", merr.WrapErrParameterInvalidMsg("index name is already used by another index in this collection")
	}

	// 3. Multi-scalar software-upgrade / operator gate.
	// Evaluated before derived-name collision so creating a second unnamed scalar index
	// while the gate is closed reports the gate error directly instead of prompting
	// the user to specify index_name explicitly only to fail on retry.
	if !isVector && len(candidates) > 0 {
		if err := checkMultiScalarIndex(); err != nil {
			return 0, "", err
		}
	}

	// 4. Derived (unnamed) index name collision check.
	if collidingIndex != nil {
		return 0, "", merr.WrapErrParameterInvalidMsg(
			"index name %q derived for field %d is already used by an index with a different definition; specify index_name explicitly",
			targetName,
			req.GetFieldID())
	}

	return 0, targetName, nil
}

// checkMultiScalarIndex rejects creating a second scalar index on a field while
// dataCoord.index.multiScalarIndex.enable is not enabled.
func checkMultiScalarIndex() error {
	if paramtable.Get().DataCoordCfg.MultiScalarIndexEnable.GetAsBool() {
		return nil
	}
	return merr.WrapErrParameterInvalidMsg("creating multiple indexes on same field is not supported")
}

// ValidateRestoredIndexes checks restored snapshot indexes against vector
// single-index, scalar per-field cap, duplicate definition, and multi-scalar rules.
func ValidateRestoredIndexes(
	schema *schemapb.CollectionSchema,
	indexes []*indexpb.IndexInfo,
) error {
	if len(indexes) == 0 {
		return nil
	}
	type indexIdentity struct {
		fieldID  int64
		jsonPath string
	}
	type scalarIdentityBuildKey struct {
		id       indexIdentity
		buildKey scalarBuildKey
	}

	maxScalarIndexes := paramtable.Get().DataCoordCfg.MultiScalarIndexMaxNumPerField.GetAsInt()
	seenNames := make(map[string]struct{}, len(indexes))
	indexesPerIdentity := make(map[indexIdentity]int, len(indexes))
	seenBuildKeys := make(map[scalarIdentityBuildKey]string, len(indexes))
	var multiScalarFieldIDs []int64

	for _, indexInfo := range indexes {
		if name := indexInfo.GetIndexName(); name != "" {
			if _, dup := seenNames[name]; dup {
				return merr.WrapErrParameterInvalidMsg(
					"duplicate index name %q", name)
			}
			seenNames[name] = struct{}{}
		}
		fid := indexInfo.GetFieldID()
		field := typeutil.GetField(schema, fid)
		isJSON := field != nil && typeutil.IsJSONType(field.GetDataType())
		var path string
		if isJSON {
			path, _ = funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, indexInfo.GetIndexParams())
		}
		id := indexIdentity{fid, path}
		count := indexesPerIdentity[id] + 1
		indexesPerIdentity[id] = count

		if field != nil && typeutil.IsVectorType(field.GetDataType()) {
			if count > 1 {
				return merr.WrapErrParameterInvalidMsg(
					"creating multiple indexes on vector field %d is not supported",
					fid)
			}
			continue
		}
		if count > maxScalarIndexes {
			return merr.WrapErrParameterInvalidMsg(
				"field %d has %d indexes, the limit is %d",
				fid, count, maxScalarIndexes)
		}
		if buildKey, ok := normalizeScalarBuildKey(indexInfo.GetIndexParams(), isJSON); ok {
			gk := scalarIdentityBuildKey{id: id, buildKey: buildKey}
			if prevName, dup := seenBuildKeys[gk]; dup {
				return merr.WrapErrParameterInvalidMsg(
					"field %d has duplicate scalar index definition (%q and %q)",
					fid, prevName, indexInfo.GetIndexName())
			}
			seenBuildKeys[gk] = indexInfo.GetIndexName()
		}
		if count == 2 {
			multiScalarFieldIDs = append(multiScalarFieldIDs, fid)
		}
	}

	for _, fid := range multiScalarFieldIDs {
		if err := checkMultiScalarIndex(); err != nil {
			return merr.Wrapf(err, "failed to validate indexes on field %d", fid)
		}
	}
	return nil
}
