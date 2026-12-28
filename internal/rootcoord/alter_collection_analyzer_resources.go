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

package rootcoord

import (
	"context"
	"reflect"
	"strconv"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore/model"
	streamingbroadcaster "github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (c *Core) prepareAlterCollectionAnalyzerFileResources(ctx context.Context, coll *model.Collection, schema *schemapb.CollectionSchema) ([]int64, error) {
	fileResourceIds, err := c.rebuildSchemaAnalyzers(ctx, coll, schema)
	if err != nil {
		return nil, err
	}
	schema.FileResourceIds = fileResourceIds

	addedFileResourceIds, _ := diffFileResourceIDs(coll.FileResourceIds, schema.FileResourceIds)
	if err := reserveAlterCollectionFileResourceRefs(c.meta, coll.CollectionID, addedFileResourceIds); err != nil {
		return nil, err
	}
	return addedFileResourceIds, nil
}

func rollbackAlterCollectionAnalyzerFileResourceReservation(ctx context.Context, meta IMetaTable, collectionID int64, ids []int64, broadcastErr error) {
	if streamingbroadcaster.IsBroadcastTaskNotCreated(broadcastErr) {
		rollbackAlterCollectionFileResourceRefs(ctx, meta, collectionID, ids)
	}
}

// Compare decoded JSON without converting integer parameters through float64.
func sameJSONParams(a, b string) bool {
	if a == b {
		return true
	}
	// Decoding would equate malformed escapes with a literal replacement character.
	var left, right any
	return !typeutil.HasLoneSurrogate(a) && !typeutil.HasLoneSurrogate(b) &&
		json.UnmarshalUseNumber([]byte(a), &left) == nil &&
		json.UnmarshalUseNumber([]byte(b), &right) == nil &&
		reflect.DeepEqual(left, right)
}

// Duplicate creates must preserve the functions that select analyzer inputs.
type analyzerFunctionInput struct {
	function, declaredField, boundField string
	position                            int
}

func analyzerFunctionInputs(schema *schemapb.CollectionSchema) map[analyzerFunctionInput]schemapb.FunctionType {
	inputs := make(map[analyzerFunctionInput]schemapb.FunctionType)
	for _, fn := range schema.GetFunctions() {
		if fn.GetType() != schemapb.FunctionType_BM25 && fn.GetType() != schemapb.FunctionType_MinHash {
			continue
		}
		names, ids := fn.GetInputFieldNames(), fn.GetInputFieldIds()
		for i := range max(len(names), len(ids)) {
			input := analyzerFunctionInput{function: fn.GetName(), position: i}
			if i < len(names) {
				input.declaredField = names[i]
				input.boundField = names[i]
			}
			// Preserved-ID creates keep the supplied bindings; field runners consume those IDs.
			if i < len(ids) {
				input.boundField = typeutil.GetFieldByID(schema, ids[i]).GetName()
				if input.boundField == "" {
					input.boundField = "#" + strconv.FormatInt(ids[i], 10)
				}
				if input.declaredField == "" {
					input.declaredField = input.boundField
				}
			}
			inputs[input] = fn.GetType()
		}
	}
	return inputs
}

// Expand only user input. Dormant definitions are pinned before their first use.
func expandFieldAnalyzers(fields ...*schemapb.FieldSchema) error {
	for _, field := range fields {
		for _, kv := range field.GetTypeParams() {
			if kv.GetKey() != common.AnalyzerParamKey && kv.GetKey() != common.MultiAnalyzerParamKey {
				continue
			}
			value, err := typeutil.ExpandBuiltinAnalyzer(kv.Value, kv.Key == common.MultiAnalyzerParamKey)
			if err != nil {
				return err
			}
			kv.Value = value
		}
	}
	return nil
}

func resolveSchemaAnalyzerParams(schema, previous *schemapb.CollectionSchema) error {
	oldFields := lo.KeyBy(typeutil.GetAllFieldSchemas(previous), (*schemapb.FieldSchema).GetName)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if err := resolveFieldAnalyzerParams(schema, field, previous, oldFields[field.GetName()], analyzerCreateRetry); err != nil {
			return err
		}
	}
	return nil
}

type analyzerParamMode int

const (
	analyzerAdmission   analyzerParamMode = iota // Only resolve active definitions.
	analyzerCreateRetry                          // Compare all submitted definitions.
	analyzerAlterRetry                           // Keep dormant edits unless they repeat a legacy preset.
)

func resolveFieldAnalyzerParams(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, previous *schemapb.CollectionSchema, old *schemapb.FieldSchema, mode analyzerParamMode) error {
	active := typeutil.CreateFieldSchemaHelper(field).EnableAnalyzer() || typeutil.IsMinHashFunctionInputField(schema, field)
	if !active && (old == nil || mode == analyzerAdmission) {
		return nil
	}
	cfg := paramtable.Get()
	resolve := func(value, before string) (string, error) {
		if sameJSONParams(value, before) {
			return before, nil
		}
		return analyzer.ResolveLocalPaths(value, cfg.FunctionCfg.LocalResourcePath.GetValue(), cfg.TLSAllowedPath.GetValue())
	}
	named := usesNamedAnalyzers(schema, field)
	var oldParams map[string]string
	if old != nil && named == usesNamedAnalyzers(previous, old) {
		wasActive := typeutil.CreateFieldSchemaHelper(old).EnableAnalyzer() || typeutil.IsMinHashFunctionInputField(previous, old)
		if active == wasActive {
			oldParams = common.KeyValuePairs(old.GetTypeParams()).ToMap()
		}
	}
	for _, kv := range field.GetTypeParams() {
		isMulti := kv.GetKey() == common.MultiAnalyzerParamKey
		if !isMulti && kv.GetKey() != common.AnalyzerParamKey {
			continue
		}
		inUse := active && isMulti == named
		if !inUse && mode == analyzerAdmission {
			continue
		}
		stored, had := oldParams[kv.Key]
		if had && kv.Value == stored {
			continue
		}
		// Compare the effective definition but keep its stored spelling on retries.
		before, err := typeutil.ExpandLegacyAnalyzer(stored, isMulti)
		if err != nil {
			return err
		}
		if !inUse && mode == analyzerAlterRetry && before == stored {
			continue
		}
		equal := sameJSONParams
		if isMulti {
			equal = typeutil.EqualMultiAnalyzerParams
		}
		if had && equal(kv.Value, before) {
			kv.Value = stored
			continue
		}
		if !inUse {
			continue
		}
		if !isMulti {
			value, err := analyzer.ResolveLocalPaths(kv.Value, cfg.FunctionCfg.LocalResourcePath.GetValue(), cfg.TLSAllowedPath.GetValue())
			if err != nil {
				return err
			}
			kv.Value = value
		} else {
			// A change to one named analyzer must not retarget unchanged legacy paths.
			var multi, oldMulti map[string]json.RawMessage
			var analyzers, oldAnalyzers map[string]json.RawMessage
			if json.Unmarshal([]byte(kv.Value), &multi) != nil || json.Unmarshal(multi["analyzers"], &analyzers) != nil {
				return merr.WrapErrParameterInvalidMsg("invalid multi analyzer parameters")
			}
			_ = json.Unmarshal([]byte(before), &oldMulti)
			_ = json.Unmarshal(oldMulti["analyzers"], &oldAnalyzers)
			for name, raw := range analyzers {
				value, err := resolve(string(raw), string(oldAnalyzers[name]))
				if err != nil {
					return err
				}
				analyzers[name] = json.RawMessage(value)
			}
			multi["analyzers"], _ = json.Marshal(analyzers)
			data, _ := json.Marshal(multi)
			kv.Value = string(data)
		}
		if had && equal(kv.Value, before) {
			kv.Value = stored
		}
	}
	return nil
}

// Named analyzers are selected only by a BM25 runner. Ordinary field analysis uses the scalar.
func usesNamedAnalyzers(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	_, configured := typeutil.CreateFieldSchemaHelper(field).GetMultiAnalyzerParams()
	return configured && typeutil.IsBm25FunctionInputField(schema, field)
}

func (c *Core) rebuildSchemaAnalyzers(ctx context.Context, coll *model.Collection, schema *schemapb.CollectionSchema) ([]int64, error) {
	previous := coll.ToCollectionSchemaPB()
	oldFields := lo.KeyBy(previous.GetFields(), (*schemapb.FieldSchema).GetName)
	oldChildren := make(map[string]*schemapb.FieldSchema)
	for _, parent := range previous.GetStructArrayFields() {
		for _, child := range parent.GetFields() {
			oldChildren[child.GetName()] = child
		}
	}
	topLevel := typeutil.NewSet(schema.GetFields()...)
	var changed []*querypb.AnalyzerInfo
	var retained []*querypb.AnalyzerInfo
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		before := oldFields[field.GetName()]
		if !topLevel.Contain(field) {
			before = oldChildren[field.GetName()]
		}
		// Check new fields and BM25/match conflicts before resolving paths.
		// Existing dormant definitions can remain in unrelated schema updates.
		if before == nil || (typeutil.IsBm25FunctionInputField(schema, field) && typeutil.IsTextMatchEnabled(field)) {
			if err := validateMultiAnalyzerAdmission(schema, field, false); err != nil {
				return nil, err
			}
		}
		var oldInfos, infos []*querypb.AnalyzerInfo
		if before != nil && usesNamedAnalyzers(previous, before) == usesNamedAnalyzers(schema, field) {
			if err := validateAnalyzer(previous, before, &oldInfos); err != nil {
				before, oldInfos = nil, nil
			}
		}
		if err := resolveFieldAnalyzerParams(schema, field, previous, before, analyzerAdmission); err != nil {
			return nil, err
		}
		if err := validateAnalyzer(schema, field, &infos); err != nil {
			return nil, err
		}
		old := lo.KeyBy(oldInfos, (*querypb.AnalyzerInfo).GetName)
		for _, info := range infos {
			if prior := old[info.Name]; prior != nil && sameJSONParams(prior.Params, info.Params) {
				retained = append(retained, info)
			} else {
				changed = append(changed, info)
			}
		}
	}
	// Resolve candidates for reconstruction. Only Rust determines which IDs are used.
	names := fileresource.AnalyzerResourceNames(lo.Map(retained, func(info *querypb.AnalyzerInfo, _ int) string { return info.Params }))
	var bindings, unbound []*internalpb.FileResourceInfo
	recorded := typeutil.NewSet(coll.FileResourceIds...)
	for name := range names {
		resource := c.meta.FindFileResource(ctx, name)
		if resource == nil {
			continue
		}
		binding := &internalpb.FileResourceInfo{Name: name, Id: resource.GetId()}
		if len(recorded) == 0 || recorded.Contain(binding.Id) {
			bindings = append(bindings, binding)
		} else {
			unbound = append(unbound, binding)
		}
	}
	// Old schemas can omit an ID. A missing recorded ID could belong to a recreated name.
	if len(unbound) != 0 {
		if _, err := c.meta.GetFileResources(ctx, coll.FileResourceIds...); err == nil {
			bindings = append(bindings, unbound...)
		}
	}
	return c.validateAnalyzerInfos(ctx, changed, retained, bindings)
}
