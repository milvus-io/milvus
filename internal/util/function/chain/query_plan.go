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
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryChainPlan is static preparation only. Grep argument parsing and matcher
// compilation belong to the execution entry, not to this schema-aware planner.
type QueryChainPlan struct {
	Chain     *schemapb.FunctionChain
	InputPlan *DataFrameInputPlan
	// OutputSchema describes the final projection, including zero-row results.
	OutputSchema *arrow.Schema
}

// PrepareQueryChain validates the phase-one Query chain subset and returns an
// owned copy for the distributed plan. It never parses arguments or compiles a
// regex. Unknown/conflicting operator fields are rejected rather than ignored.
func PrepareQueryChain(chains []*schemapb.FunctionChain, schema *schemapb.CollectionSchema) (*QueryChainPlan, error) {
	if len(chains) == 0 {
		return nil, nil
	}
	if len(chains) != 1 {
		return nil, merr.WrapErrParameterInvalidMsg("Query accepts at most one function chain")
	}
	pb := chains[0]
	if pb == nil {
		return nil, merr.WrapErrParameterInvalidMsg("Query function chain is nil")
	}
	if pb.GetStage() != schemapb.FunctionChainStage_FunctionChainStageQueryScan {
		return nil, merr.WrapErrParameterInvalidMsg("Query requires the QueryScan function chain stage")
	}
	if schema == nil {
		return nil, merr.WrapErrServiceInternalMsg("Query chain schema is nil")
	}
	if len(pb.GetOps()) != 1 {
		return nil, merr.WrapErrParameterInvalidMsg("QueryScan requires exactly one grep operator")
	}

	if len(pb.GetOutputColumns()) > 0 && strings.TrimSpace(pb.GetName()) == "" {
		return nil, merr.WrapErrParameterInvalidMsg("Query chain with output_columns requires a name")
	}
	schemaHelper, err := NewSchemaHelper(schema)
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "create schema helper for Query chain")
	}
	produced := make(map[string]arrow.Field)
	inputs := &DataFrameInputPlan{}
	for index, op := range pb.GetOps() {
		if err := prepareQueryOp(op, schemaHelper, produced, inputs); err != nil {
			return nil, merr.Wrapf(err, "Query chain op[%d]", index)
		}
	}
	exports := make(map[string]struct{})
	outputFields := make([]arrow.Field, 0, len(pb.GetOutputColumns()))
	for _, name := range pb.GetOutputColumns() {
		if _, ok := produced[name]; !ok {
			return nil, merr.WrapErrParameterInvalidMsg("Query chain output %q is not produced", name)
		}
		if _, ok := exports[name]; ok {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate Query chain output %q", name)
		}
		exports[name] = struct{}{}
		outputFields = append(outputFields, produced[name])
	}
	return &QueryChainPlan{Chain: proto.Clone(pb).(*schemapb.FunctionChain), InputPlan: inputs, OutputSchema: arrow.NewSchema(outputFields, nil)}, nil
}

func prepareQueryOp(op *schemapb.FunctionChainOp,
	schemaHelper *typeutil.SchemaHelper, produced map[string]arrow.Field, inputs *DataFrameInputPlan,
) error {
	if op == nil || op.GetExpr() != nil {
		return merr.WrapErrParameterInvalidMsg("QueryScan requires an independent grep operator without an expression")
	}
	repr := &OperatorRepr{Type: op.GetOp(), Inputs: op.GetInputs(), Outputs: op.GetOutputs(), Params: op.GetParams()}
	_, useInvertedIndex, err := validateGrepRepr(repr)
	if err != nil {
		return err
	}
	input, output := repr.Inputs[0], repr.Outputs[0]
	if _, err := schemaHelper.GetFieldFromName(output); err == nil ||
		schemaHelper.GetStructArrayFieldFromName(output) != nil ||
		output == common.RowIDFieldName || output == common.TimeStampFieldName {
		return merr.WrapErrParameterInvalidMsg("grep output %q conflicts with a schema field", output)
	}
	if err := validateChainOutputName(schemaHelper, output); err != nil {
		return err
	}
	resolved, err := resolveQueryGrepInput(input, schemaHelper)
	if err != nil {
		return err
	}
	if useInvertedIndex {
		if resolved.DataType != schemapb.DataType_VarChar && resolved.DataType != schemapb.DataType_Text {
			return merr.WrapErrParameterInvalidMsg("grep use_inverted_index requires a VarChar or Text field")
		}
		if !schemaHelper.IsFieldTextMatchEnabled(resolved.SourceFieldID) {
			return merr.WrapErrParameterInvalidMsg("grep use_inverted_index requires enable_match=true on field %q", input)
		}
	}
	// Grep reads the source natively. Only offsets enter the candidate DataFrame.
	inputs.Inputs = append(inputs.Inputs, resolved)
	declared, err := grepOutputFields(repr)
	if err != nil {
		return err
	}
	for _, field := range declared {
		produced[field.Name] = field
	}
	return nil
}

// PrepareQueryPlanChainExecution validates and prepares the supported worker-side QueryScan subset.
func PrepareQueryPlanChainExecution(plan *planpb.PlanNode, schema *schemapb.CollectionSchema, isIterator bool) (*QueryChainPlan, error) {
	if len(plan.GetQuerynodeFunctionChains()) == 0 {
		return nil, nil
	}
	query := plan.GetQuery()
	if query == nil {
		return nil, merr.WrapErrServiceInternalMsg("Query chains require a QueryPlanNode")
	}
	if query.GetIsCount() || len(query.GetAggregates()) > 0 || len(query.GetGroupByFieldIds()) > 0 ||
		len(query.GetOrderByFields()) > 0 || isIterator || query.GetQueryIteratorCursor() != nil {
		return nil, merr.WrapErrParameterInvalidMsg("Query chains do not support count, aggregation, group-by, order-by or iterator")
	}
	return PrepareQueryChain(plan.GetQuerynodeFunctionChains(), schema)
}

func resolveQueryGrepInput(input string, schemaHelper *typeutil.SchemaHelper) (ResolvedChainInput, error) {
	resolved, err := resolveSchemaField(schemaHelper, input, true)
	if err != nil {
		if errors.Is(err, merr.ErrServiceInternal) {
			return ResolvedChainInput{}, err
		}
		return ResolvedChainInput{}, merr.WrapErrParameterInvalidErr(err, "invalid grep input %q", input)
	}
	field, nestedPath := resolved.field, resolved.nestedPath
	if field.GetIsDynamic() {
		return ResolvedChainInput{}, merr.WrapErrParameterInvalidMsg("invalid dynamic grep input %q", input)
	}
	if resolved.bare {
		if field.GetDataType() != schemapb.DataType_JSON &&
			field.GetDataType() != schemapb.DataType_VarChar && field.GetDataType() != schemapb.DataType_Text {
			return ResolvedChainInput{}, merr.WrapErrParameterInvalidMsg("grep input %q must be a VarChar, Text or JSON field", input)
		}
	} else {
		if field.GetDataType() != schemapb.DataType_JSON || len(nestedPath) == 0 {
			return ResolvedChainInput{}, merr.WrapErrParameterInvalidMsg("grep input %q must be a JSON path", input)
		}
		for _, token := range nestedPath {
			if strings.IndexByte(token, 0) >= 0 {
				return ResolvedChainInput{}, merr.WrapErrParameterInvalidMsg("invalid grep input %q", input)
			}
		}
	}
	return ResolvedChainInput{
		LogicalName: input, SourceFieldID: field.GetFieldID(), FieldName: field.GetName(),
		DataType: field.GetDataType(), Nullable: field.GetNullable(),
		NestedPath: append([]string(nil), nestedPath...),
	}, nil
}
