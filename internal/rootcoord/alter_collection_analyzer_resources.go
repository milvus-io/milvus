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
	"bytes"
	"context"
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
func sameAnalyzerParams(a, b string) bool {
	if a == b {
		return true
	}
	if !json.Valid([]byte(a)) || !json.Valid([]byte(b)) {
		return false
	}
	var left, right any
	decode := func(raw string, value *any) error {
		d := json.NewDecoder(bytes.NewBufferString(raw))
		d.UseNumber()
		return d.Decode(value)
	}
	if decode(a, &left) != nil || decode(b, &right) != nil {
		return false
	}
	x, _ := json.Marshal(left)
	y, _ := json.Marshal(right)
	return bytes.Equal(x, y)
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

func resolveSchemaAnalyzerPaths(schema, previous *schemapb.CollectionSchema) error {
	oldFields := lo.KeyBy(typeutil.GetAllFieldSchemas(previous), (*schemapb.FieldSchema).GetName)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		old := oldFields[field.GetName()]
		// Duplicate CREATE compares dormant definitions as JSON. Schema updates
		// use resolveFieldAnalyzerPaths directly and preserve their original bytes.
		if old != nil && !usesNamedAnalyzers(schema, field) && !usesNamedAnalyzers(previous, old) {
			if before, present := common.GetStringValue(old.GetTypeParams(), common.MultiAnalyzerParamKey); present {
				for _, kv := range field.GetTypeParams() {
					if kv.GetKey() == common.MultiAnalyzerParamKey && sameAnalyzerParams(kv.GetValue(), before) {
						kv.Value = before
					}
				}
			}
		}
		if err := resolveFieldAnalyzerPaths(schema, field, previous, old); err != nil {
			return err
		}
	}
	return nil
}

func resolveFieldAnalyzerPaths(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, previous *schemapb.CollectionSchema, old *schemapb.FieldSchema) error {
	enabled := typeutil.CreateFieldSchemaHelper(field).EnableAnalyzer()
	if !enabled && !typeutil.IsMinHashFunctionInputField(schema, field) {
		return nil
	}
	if previous != nil {
		// In 3.0, ToCollectionSchemaPB shares type parameters with the stored schema.
		field.TypeParams = common.CloneKeyValuePairs(field.GetTypeParams())
	}
	cfg := paramtable.Get()
	resolve := func(value, before string) (string, error) {
		if sameAnalyzerParams(value, before) {
			return before, nil
		}
		return analyzer.ResolveLocalPaths(value, cfg.FunctionCfg.LocalResourcePath.GetValue(), cfg.TLSAllowedPath.GetValue())
	}
	named := usesNamedAnalyzers(schema, field)
	var oldParams map[string]string
	if old != nil && named == usesNamedAnalyzers(previous, old) && (typeutil.CreateFieldSchemaHelper(old).EnableAnalyzer() || typeutil.IsMinHashFunctionInputField(previous, old)) {
		oldParams = common.KeyValuePairs(old.GetTypeParams()).ToMap()
	}
	for _, kv := range field.GetTypeParams() {
		switch kv.Key {
		case common.MultiAnalyzerParamKey:
			if !named {
				continue
			}
		case common.AnalyzerParamKey:
		default:
			continue
		}
		before, had := oldParams[kv.Key]
		if had && sameAnalyzerParams(kv.Value, before) {
			kv.Value = before
			continue
		}
		if kv.Key == common.AnalyzerParamKey && named {
			continue
		}
		if kv.Key == common.AnalyzerParamKey {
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
		if had && sameAnalyzerParams(kv.Value, before) {
			kv.Value = before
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
		if err := resolveFieldAnalyzerPaths(schema, field, previous, before); err != nil {
			return nil, err
		}
		if err := validateAnalyzer(schema, field, &infos); err != nil {
			return nil, err
		}
		old := lo.KeyBy(oldInfos, (*querypb.AnalyzerInfo).GetName)
		for _, info := range infos {
			if prior := old[info.Name]; prior != nil && sameAnalyzerParams(prior.Params, info.Params) {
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
