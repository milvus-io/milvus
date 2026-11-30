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
	"slices"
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
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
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
	oldFields := lo.KeyBy(previous.GetFields(), (*schemapb.FieldSchema).GetName)
	for _, field := range schema.GetFields() {
		if err := resolveFieldAnalyzerPaths(schema, field, previous, oldFields[field.GetName()]); err != nil {
			return err
		}
	}
	return nil
}

func resolveFieldAnalyzerPaths(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, previous *schemapb.CollectionSchema, old *schemapb.FieldSchema) error {
	enabled := typeutil.CreateFieldSchemaHelper(field).EnableAnalyzer()
	if !enabled && !isMinHashAnalyzerInput(schema, field) {
		return nil
	}
	cfg := paramtable.Get()
	resolve := func(value, before string) (string, error) {
		if sameAnalyzerParams(value, before) {
			return before, nil
		}
		return analyzer.ResolveLocalPaths(value, cfg.FunctionCfg.LocalResourcePath.GetValue(), cfg.TLSAllowedPath.GetValue())
	}
	var oldParams map[string]string
	if old != nil && (typeutil.CreateFieldSchemaHelper(old).EnableAnalyzer() || isMinHashAnalyzerInput(previous, old)) {
		oldParams = common.KeyValuePairs(old.GetTypeParams()).ToMap()
	}
	for _, kv := range field.GetTypeParams() {
		if kv.Key != "analyzer_params" && (kv.Key != "multi_analyzer_params" || !enabled) {
			continue
		}
		before, had := oldParams[kv.Key]
		if had && sameAnalyzerParams(kv.Value, before) {
			kv.Value = before
			continue
		}
		if kv.Key == "analyzer_params" {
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

// Older versions ignored malformed analyzer options on fields without a consumer.
func dormantAnalyzerUnchanged(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, previous *schemapb.CollectionSchema, before *schemapb.FieldSchema) bool {
	dormant := func(s *schemapb.CollectionSchema, f *schemapb.FieldSchema) bool {
		return typeutil.CreateFieldSchemaHelper(f).EnableAnalyzer() && !typeutil.CreateFieldSchemaHelper(f).EnableMatch() &&
			!typeutil.IsBm25FunctionInputField(s, f) && !isMinHashAnalyzerInput(s, f)
	}
	if !dormant(previous, before) || !dormant(schema, field) {
		return false
	}
	oldParams, params := common.KeyValuePairs(before.GetTypeParams()).ToMap(), common.KeyValuePairs(field.GetTypeParams()).ToMap()
	for _, key := range []string{"analyzer_params", "multi_analyzer_params"} {
		old, had := oldParams[key]
		value, has := params[key]
		if had != has || !sameAnalyzerParams(value, old) {
			return false
		}
	}
	return true
}

func (c *Core) rebuildSchemaAnalyzers(ctx context.Context, coll *model.Collection, schema *schemapb.CollectionSchema) ([]int64, error) {
	previous := coll.ToCollectionSchemaPB()
	oldFields := lo.KeyBy(previous.GetFields(), (*schemapb.FieldSchema).GetName)
	var changed []*querypb.AnalyzerInfo
	var retained []*querypb.AnalyzerInfo
	for _, field := range schema.GetFields() {
		before := oldFields[field.GetName()]
		var oldInfos, infos []*querypb.AnalyzerInfo
		if before != nil && validateAnalyzer(previous, before, &oldInfos) != nil {
			// A routing field added by this DDL can make a formerly invalid definition usable.
			if dormantAnalyzerUnchanged(schema, field, previous, before) && validateAnalyzer(schema, field, &infos) != nil {
				// Ordinary field RunAnalyzer still consumes the scalar definition.
				if scalar, ok := funcutil.TryGetAttrByKeyFromRepeatedKV("analyzer_params", before.GetTypeParams()); ok {
					retained = append(retained, &querypb.AnalyzerInfo{Field: field.GetName(), Params: scalar})
				}
				continue
			}
			before, oldInfos, infos = nil, nil, nil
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
	// Old bindings select files for reconstruction. Only native validation determines usage.
	var bindings []*internalpb.FileResourceInfo
	names := fileresource.AnalyzerResourceNames(lo.Map(retained, func(info *querypb.AnalyzerInfo, _ int) string { return info.Params }))
	if len(names) != 0 {
		var resources []*internalpb.FileResourceInfo
		// Old schemas without ID bindings retain their existing name lookup behavior.
		if len(coll.FileResourceIds) == 0 {
			for name := range names {
				if resource := c.meta.FindFileResource(ctx, name); resource != nil {
					resources = append(resources, resource)
				}
			}
		} else {
			var err error
			resources, err = c.meta.GetFileResources(ctx, coll.FileResourceIds...)
			if err != nil {
				return nil, err
			}
		}
		for _, resource := range resources {
			if _, mentioned := names[resource.GetName()]; mentioned {
				bindings = append(bindings, &internalpb.FileResourceInfo{Name: resource.GetName(), Id: resource.GetId()})
			}
		}
	}
	return c.validateAnalyzerInfos(ctx, changed, retained, bindings)
}

// Admission precedes ID assignment, so supplied IDs cannot hide a named input.
func isMinHashAnalyzerInput(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	for _, fn := range schema.GetFunctions() {
		if fn.GetType() == schemapb.FunctionType_MinHash &&
			(slices.Contains(fn.GetInputFieldNames(), field.GetName()) ||
				(field.GetFieldID() != 0 && slices.Contains(fn.GetInputFieldIds(), field.GetFieldID()))) {
			return true
		}
	}
	return false
}
