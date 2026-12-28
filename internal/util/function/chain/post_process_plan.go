// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package chain

import (
	"slices"
	"strings"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// RetrieveProjection describes the dynamic keys visible in the Query page.
// An empty DynamicFields with HasDynamic set exposes all returned keys.
type RetrieveProjection struct {
	HasDynamic    bool
	DynamicFields []string
}

func (p RetrieveProjection) allowsDynamicKey(key string) bool {
	return p.HasDynamic && (len(p.DynamicFields) == 0 || slices.Contains(p.DynamicFields, key))
}

// QueryPostProcessPlan owns the static inputs for one Proxy-side chain.
// Callers must treat the prepared plan as immutable. User output projection,
// cross-chain conflicts, and runtime availability belong to Query preparation.
type QueryPostProcessPlan struct {
	Repr          *ChainRepr
	Chain         *FuncChain
	OutputColumns []string
	Projection    RetrieveProjection
}

// PrepareQueryPostProcessChain validates a row-preserving Query chain without
// executing expressions or fetching data. Empty exports still undergo full
// validation provided by the existing constructors. Execution-only checks remain
// deferred. The plan never borrows mutable data from the request.
func PrepareQueryPostProcessChain(pb *schemapb.FunctionChain, schema *schemapb.CollectionSchema, proj RetrieveProjection) (*QueryPostProcessPlan, error) {
	if pb == nil {
		return nil, merr.WrapErrParameterInvalidMsg("PostProcess chain is nil")
	}
	if pb.GetStage() != schemapb.FunctionChainStage_FunctionChainStagePostProcess {
		return nil, merr.WrapErrParameterInvalidMsg("expected PostProcess chain stage")
	}
	if schema == nil {
		return nil, merr.WrapErrServiceInternalMsg("PostProcess schema is nil")
	}
	if len(pb.GetOps()) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("PostProcess requires at least one operator")
	}
	if len(pb.GetOutputColumns()) > 0 && strings.TrimSpace(pb.GetName()) == "" {
		return nil, merr.WrapErrParameterInvalidMsg("PostProcess with output_columns requires a name")
	}
	fields := map[string]struct{}{
		common.RowIDFieldName: {}, common.TimeStampFieldName: {}, common.MetaFieldName: {},
	}
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		fields[field.GetName()] = struct{}{}
	}
	for _, field := range schema.GetStructArrayFields() {
		fields[field.GetName()] = struct{}{}
	}
	for _, name := range proj.DynamicFields {
		fields[name] = struct{}{}
	}
	validateName := func(name string) error {
		if name == "" || strings.TrimSpace(name) != name {
			return merr.WrapErrParameterInvalidMsg("PostProcess output name %q must be nonempty and trimmed", name)
		}
		if strings.Contains(name, "[") {
			return merr.WrapErrParameterInvalidMsg("PostProcess output %q cannot contain '['", name)
		}
		if IsFunctionChainSystemName(name) {
			return merr.WrapErrParameterInvalidMsg("PostProcess cannot write system column %q", name)
		}
		if _, exists := fields[name]; exists {
			return merr.WrapErrParameterInvalidMsg("PostProcess output %q conflicts with a schema, dynamic or reserved field", name)
		}
		return nil
	}
	produced := make(map[string]struct{})
	// Validate raw names before ProtoOpToRepr can normalize them or replace Inputs.
	for i, op := range pb.GetOps() {
		switch op.GetOp() {
		case types.OpTypeMap:
			if op.GetExpr() == nil || len(op.GetInputs()) != 0 {
				return nil, merr.WrapErrParameterInvalidMsg("PostProcess op[%d] requires map with expr and no op.inputs", i)
			}
		case types.OpTypeSort:
			if op.GetExpr() != nil || len(op.GetOutputs()) != 0 || (len(op.GetInputs()) != 1 && len(op.GetInputs()) != 2) {
				return nil, merr.WrapErrParameterInvalidMsg("PostProcess op[%d] requires sort with one or two inputs and no expr or outputs", i)
			}
		default:
			return nil, merr.WrapErrParameterInvalidMsg("PostProcess op[%d] supports only map and sort", i)
		}
		seen := make(map[string]struct{})
		for _, name := range op.GetOutputs() {
			if err := validateName(name); err != nil {
				return nil, merr.Wrapf(err, "op[%d]", i)
			}
			if _, exists := seen[name]; exists {
				return nil, merr.WrapErrParameterInvalidMsg("duplicate PostProcess op[%d] output %q", i, name)
			}
			seen[name] = struct{}{}
			produced[name] = struct{}{}
		}
	}
	exported := make(map[string]struct{})
	for _, name := range pb.GetOutputColumns() {
		if _, exists := produced[name]; !exists {
			return nil, merr.WrapErrParameterInvalidMsg("PostProcess output %q is not produced", name)
		}
		if _, exists := exported[name]; exists {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate PostProcess output_columns name %q", name)
		}
		exported[name] = struct{}{}
	}
	owned := proto.Clone(pb).(*schemapb.FunctionChain)
	repr, err := ProtoChainToRepr(owned)
	if err != nil {
		return nil, err
	}
	for _, name := range repr.Info.RequiredInputs {
		hint := repr.Info.InputHints[name]
		if name == common.MetaFieldName {
			return nil, merr.WrapErrParameterInvalidMsg("complete JSON root input %q is not supported; specify a JSON path", name)
		}
		if IsFunctionChainSystemName(name) {
			if name != types.IDFieldName {
				return nil, merr.WrapErrParameterInvalidMsg("invalid PostProcess system input %q", name)
			}
			if hint != schemapb.DataType_None {
				return nil, merr.WrapErrParameterInvalidMsg("system input %q does not accept data type hint %s", name, hint.String())
			}
			continue
		}
		if strings.Contains(name, "[") {
			input, err := retrieveJSONPath(name, hint)
			if err != nil {
				return nil, err
			}
			if repr.Info.ParsedJSONPaths == nil {
				repr.Info.ParsedJSONPaths = make(map[string][]string)
			}
			repr.Info.ParsedJSONPaths[name] = input.NestedPath
			if input.FieldName == common.MetaFieldName && !proj.allowsDynamicKey(input.NestedPath[0]) {
				return nil, merr.WrapErrParameterInvalidMsg("input %q is outside the dynamic field projection", name)
			}
		}
	}
	fc, err := FuncChainFromRepr(repr, memory.DefaultAllocator)
	if err != nil {
		return nil, err
	}
	return &QueryPostProcessPlan{
		Repr: repr, Chain: fc, OutputColumns: append([]string(nil), repr.OutputColumns...),
		Projection: RetrieveProjection{HasDynamic: proj.HasDynamic, DynamicFields: slices.Clone(proj.DynamicFields)},
	}, nil
}

// retrieveJSONPath parses a logical path independently of the collection schema.
// The root may be a JSON column produced by an earlier Query stage.
func retrieveJSONPath(name string, hint schemapb.DataType) (*ResolvedChainInput, error) {
	root, _, _ := strings.Cut(name, "[")
	jsonRoot := &schemapb.FieldSchema{Name: strings.TrimSpace(root), DataType: schemapb.DataType_JSON}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{jsonRoot}})
	if err != nil {
		return nil, err
	}
	return resolveSchemaChainInput(helper, name, hint)
}
